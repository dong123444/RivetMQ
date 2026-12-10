package partition

import (
	"context"
	"crypto/sha256"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"github.com/dong123444/RivetMQ/internal/apicontract"
	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/storage"
	"google.golang.org/protobuf/proto"
)

func TestClaimRF1ReturnsPublishedTask(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	r, err := openAuthorizedOwnerFixture(t, Options{DataDir: t.TempDir(), Identity: runnerIdentity([]uint64{1}, 1), ManualTicks: true})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close(ctx)
	if err = r.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	proposal, err := proposeFixtureCommand(r, ctx, runnerPublish())
	if err != nil {
		t.Fatal(err)
	}
	select {
	case outcome := <-proposal.Done:
		if outcome.Err != nil || outcome.Result.Code != queue.CodeApplied {
			t.Fatalf("RF1 Publish 未提交应用: %+v", outcome)
		}
	case <-ctx.Done():
		t.Fatal("RF1 Publish 未完成")
	}
	request, err := apicontract.NormalizeClaim(&apiv1.ClaimRequest{
		Target:      &apiv1.QueueTarget{ClusterUid: "c", QueueUid: "q", PartitionUid: "p", PlacementEpoch: 1},
		MaxMessages: 1, WaitTimeoutMs: 0, MaxResponseBytes: 4 << 20,
	})
	if err != nil {
		t.Fatal(err)
	}
	claimed, err := claimFixture(r, ctx, request)
	if err != nil {
		t.Fatalf("已发布ready任务未能领取: %v", err)
	}
	if claimed.Empty || len(claimed.Deliveries) != 1 || claimed.Deliveries[0].Result().Code != queue.CodeApplied {
		t.Fatalf("Claim没有返回已领取投递: %+v", claimed)
	}
}

func TestClaim32BatchUsesOneIndexAndReturnsExactDeliveries(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	r, err := openAuthorizedOwnerFixture(t, Options{DataDir: t.TempDir(), Identity: runnerIdentity([]uint64{1}, 1), ManualTicks: true})
	if err != nil {
		t.Fatal(err)
	}
	defer closeBatchTestRunner(t, r)
	if err := r.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	ids := make([]string, 32)
	for i := range ids {
		ids[i] = fmt.Sprintf("claim-batch-%02d", i)
	}
	publish, err := proposeFixtureBatch(r, ctx, testBatchPublish(ids...))
	if err != nil {
		t.Fatal(err)
	}
	var published BatchOutcome
	select {
	case published = <-publish.Done:
	case <-ctx.Done():
		t.Fatal("32项 PublishBatch 未完成")
	}
	if published.Err != nil || len(published.Result.Items) != len(ids) {
		t.Fatalf("32项 PublishBatch 结果不完整：%+v", published)
	}
	request, err := apicontract.NormalizeClaim(&apiv1.ClaimRequest{Target: &apiv1.QueueTarget{ClusterUid: "c", QueueUid: "q", PartitionUid: "p", PlacementEpoch: 1}, MaxMessages: 32, MaxResponseBytes: 4 << 20})
	if err != nil {
		t.Fatal(err)
	}
	outcome, err := claimFixture(r, ctx, request)
	if err != nil || outcome.Empty || len(outcome.Deliveries) != 32 {
		t.Fatalf("32项 Claim 没有返回完整结果：count=%d err=%v", len(outcome.Deliveries), err)
	}
	index := outcome.Result.AppliedPosition.Index
	sourceIndex := published.Result.Items[0].EntryID.Position.Index
	if index == 0 || outcome.Result.AppliedPosition.Ordinal != 0 {
		t.Fatalf("Claim 整体位置必须是非零 index/ordinal 0：%+v", outcome.Result.AppliedPosition)
	}
	seenTokens := make(map[[32]byte]struct{}, len(ids))
	for i, delivery := range outcome.Deliveries {
		result := delivery.Result()
		wantEntry := queue.Position{Index: sourceIndex, Ordinal: uint32(i)}
		wantApplied := queue.Position{Index: index, Ordinal: uint32(i)}
		if result.Code != queue.CodeApplied || result.EntryID.Position != wantEntry || result.AppliedPosition != wantApplied {
			t.Fatalf("第%d项EntryID与Claim applied index/ordinal不符：%+v wantEntry=%+v wantApplied=%+v", i, result, wantEntry, wantApplied)
		}
		envelope := delivery.Envelope()
		if envelope.Metadata.MessageID != ids[i] || string(envelope.Body) != ids[i] {
			t.Fatalf("第%d项正文或metadata错位：%+v body=%q", i, envelope.Metadata, envelope.Body)
		}
		raw := delivery.RawToken()
		if len(raw) != 32 {
			t.Fatalf("第%d项RawToken长度=%d", i, len(raw))
		}
		var rawKey [32]byte
		copy(rawKey[:], raw)
		if _, exists := seenTokens[rawKey]; exists {
			t.Fatalf("第%d项与之前投递复用了RawToken", i)
		}
		seenTokens[rawKey] = struct{}{}
		var task queue.TaskRecord
		found := false
		if err := r.Read(ctx, func(view queue.ReadView) error { task, found = view.Task(result.EntryID); return nil }); err != nil {
			t.Fatal(err)
		}
		if !found || task.State != queue.StateLeased || !task.HasActiveToken || task.ActiveTokenHash != queue.TokenHash(sha256.Sum256(raw)) || task.Generation != result.Generation || task.DeliveryCount != result.DeliveryCount || task.LeaseRevision != result.LeaseRevision || task.LeaseDuration != result.LeaseDuration {
			t.Fatalf("第%d项状态未与返回投递对应：found=%v task=%+v result=%+v", i, found, task, result)
		}
	}
	wire, err := apicontract.MapClaimOutcome(request.Target(), outcome)
	if err != nil {
		t.Fatalf("完整Claim结果不能映射到protobuf：%v", err)
	}
	encoded, err := proto.Marshal(wire)
	if err != nil {
		t.Fatal(err)
	}
	if len(encoded) > 4<<20 || len(wire.Deliveries) != 32 {
		t.Fatalf("完整protobuf响应越界或项数错误：bytes=%d deliveries=%d", len(encoded), len(wire.Deliveries))
	}
}

func TestClaimRequiredBytesDoesNotReadOrSkipAndPartialPrefixStopsAtOversize(t *testing.T) {
	newRunner := func(t *testing.T, bodyHook *atomic.Int32, armed *atomic.Bool) (*Runner, context.Context, context.CancelFunc) {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		r, err := openAuthorizedOwnerFixture(t, Options{DataDir: t.TempDir(), Identity: runnerIdentity([]uint64{1}, 1), ManualTicks: true, Hook: func(point storage.Point) error {
			if armed.Load() && point == claimBeforeBodyReadPoint {
				bodyHook.Add(1)
			}
			return nil
		}})
		if err != nil {
			cancel()
			t.Fatal(err)
		}
		if err := r.Campaign(ctx); err != nil {
			_ = r.Close(ctx)
			cancel()
			t.Fatal(err)
		}
		return r, ctx, cancel
	}
	publish := func(t *testing.T, ctx context.Context, r *Runner, ids []string, bodies [][]byte) []queue.Result {
		t.Helper()
		envelopes := make([]queue.MessageEnvelope, len(ids))
		for i := range ids {
			envelopes[i] = queue.MessageEnvelope{Metadata: queue.EnvelopeMetadata{MessageID: ids[i]}, Body: bodies[i]}
		}
		proposal, err := proposeFixtureBatch(r, ctx, queue.BatchCommand{Kind: queue.CmdPublishBatch, QueueUID: "q", PartitionUID: "p", Publish: &queue.PublishBatchInput{Policy: queue.DefaultTaskPolicy(1), Envelopes: envelopes}})
		if err != nil {
			t.Fatal(err)
		}
		select {
		case outcome := <-proposal.Done:
			if outcome.Err != nil || len(outcome.Result.Items) != len(ids) {
				t.Fatalf("准备Claim候选失败：%+v", outcome)
			}
			return outcome.Result.Items
		case <-ctx.Done():
			t.Fatal("准备Claim候选超时")
			return nil
		}
	}
	loadTask := func(t *testing.T, ctx context.Context, r *Runner, id queue.EntryID) queue.TaskRecord {
		t.Helper()
		var task queue.TaskRecord
		found := false
		if err := r.Read(ctx, func(view queue.ReadView) error { task, found = view.Task(id); return nil }); err != nil {
			t.Fatal(err)
		}
		if !found {
			t.Fatalf("task %v不存在", id)
		}
		return task
	}
	shape := func(task queue.TaskRecord, bodyBytes uint64) apicontract.ClaimItemShape {
		return apicontract.ClaimItemShape{EntryID: task.ID, Metadata: task.Metadata, BodyBytes: bodyBytes, Generation: task.Generation, DeliveryCount: task.DeliveryCount + 1, LeaseDuration: task.Policy.LeaseDuration}
	}
	makeRequest := func(t *testing.T, maxMessages, maxBytes uint32) apicontract.ClaimRequest {
		t.Helper()
		request, err := apicontract.NormalizeClaim(&apiv1.ClaimRequest{Target: &apiv1.QueueTarget{ClusterUid: "c", QueueUid: "q", PartitionUid: "p", PlacementEpoch: 1}, MaxMessages: maxMessages, MaxResponseBytes: maxBytes})
		if err != nil {
			t.Fatal(err)
		}
		return request
	}

	t.Run("队头放不下返回精确大小且不读正文不提议", func(t *testing.T) {
		var bodyReads atomic.Int32
		var armed atomic.Bool
		r, ctx, cancel := newRunner(t, &bodyReads, &armed)
		defer cancel()
		defer closeBatchTestRunner(t, r)
		largeBody := []byte(strings.Repeat("L", 128<<10))
		items := publish(t, ctx, r, []string{"large-head", "small-tail"}, [][]byte{largeBody, []byte("small")})
		task := loadTask(t, ctx, r, items[0].EntryID)
		index := r.Status().Commit + 1
		required, err := apicontract.ClaimSuccessSize(apicontract.Target{ClusterUID: "c", QueueUID: "q", PartitionUID: "p", PlacementEpoch: 1}, index, []apicontract.ClaimItemShape{shape(task, uint64(len(largeBody)))})
		if err != nil || required < 2 {
			t.Fatalf("精确success大小计算失败：required=%d err=%v", required, err)
		}
		before := r.Status()
		armed.Store(true)
		request := makeRequest(t, 2, required-1)
		outcome, err := claimFixture(r, ctx, request)
		if err != nil || outcome.RequiredBytes != required || outcome.Empty || len(outcome.Deliveries) != 0 || outcome.Result != (queue.Result{}) {
			t.Fatalf("队头超预算必须返回精确RequiredBytes，不能跳过队头：outcome=%+v err=%v required=%d", outcome, err, required)
		}
		if bodyReads.Load() != 0 {
			t.Fatalf("放不下队头时发生正文读取：%d", bodyReads.Load())
		}
		after := r.Status()
		if after.Commit != before.Commit || after.Applied != before.Applied || after.PendingProposals != before.PendingProposals {
			t.Fatalf("放不下队头仍产生Raft写入：before=%+v after=%+v", before, after)
		}
		for _, item := range items {
			if got := loadTask(t, ctx, r, item.EntryID); got.State != queue.StateAvailable || got.HasActiveToken {
				t.Fatalf("零lease合同失败，task状态=%+v", got)
			}
		}
	})

	t.Run("部分前缀不跨过中间大项", func(t *testing.T) {
		var bodyReads atomic.Int32
		var armed atomic.Bool
		r, ctx, cancel := newRunner(t, &bodyReads, &armed)
		defer cancel()
		defer closeBatchTestRunner(t, r)
		bodies := [][]byte{[]byte("first"), []byte(strings.Repeat("M", 128<<10)), []byte("third")}
		items := publish(t, ctx, r, []string{"prefix-first", "prefix-large-middle", "prefix-third"}, bodies)
		first := loadTask(t, ctx, r, items[0].EntryID)
		index := r.Status().Commit + 1
		firstSize, err := apicontract.ClaimSuccessSize(apicontract.Target{ClusterUID: "c", QueueUID: "q", PartitionUID: "p", PlacementEpoch: 1}, index, []apicontract.ClaimItemShape{shape(first, uint64(len(bodies[0])))})
		if err != nil {
			t.Fatal(err)
		}
		request := makeRequest(t, 3, firstSize)
		armed.Store(true)
		outcome, err := claimFixture(r, ctx, request)
		if err != nil || len(outcome.Deliveries) != 1 || outcome.Deliveries[0].Result().EntryID != items[0].EntryID {
			t.Fatalf("partial Claim必须只领取队首前缀：outcome=%+v err=%v", outcome, err)
		}
		if bodyReads.Load() != 1 {
			t.Fatalf("只应读取已适配前缀正文一次，实际=%d", bodyReads.Load())
		}
		for i := 1; i < len(items); i++ {
			if got := loadTask(t, ctx, r, items[i].EntryID); got.State != queue.StateAvailable || got.HasActiveToken {
				t.Fatalf("不能跳过中间大项领取后续任务，ordinal=%d task=%+v", i, got)
			}
		}
	})
}
