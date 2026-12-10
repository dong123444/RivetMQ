package partition

import (
	"context"
	"crypto/sha256"
	"testing"
	"time"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"github.com/dong123444/RivetMQ/internal/apicontract"
	"github.com/dong123444/RivetMQ/internal/queue"
)

func TestClaimRecoveryKeepsAppliedLease(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	root := t.TempDir()
	id := runnerIdentity([]uint64{1}, 1)
	r, err := openAuthorizedOwnerFixture(t, Options{DataDir: root, Identity: id, ManualTicks: true})
	if err != nil {
		t.Fatal(err)
	}
	closed := false
	defer func() {
		if !closed {
			closeCtx, closeCancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer closeCancel()
			_ = r.Close(closeCtx)
		}
	}()
	if err = r.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	p, err := proposeFixtureCommand(r, ctx, runnerPublish())
	if err != nil {
		t.Fatal(err)
	}
	if result := <-p.Done; result.Err != nil {
		t.Fatal(result.Err)
	}
	request, err := apicontract.NormalizeClaim(&apiv1.ClaimRequest{Target: &apiv1.QueueTarget{ClusterUid: "c", QueueUid: "q", PartitionUid: "p", PlacementEpoch: 1}, MaxMessages: 1, MaxResponseBytes: 4 << 20})
	if err != nil {
		t.Fatal(err)
	}
	outcome, err := claimFixture(r, ctx, request)
	if err != nil || len(outcome.Deliveries) != 1 {
		t.Fatalf("Claim 未完成：%v %+v", err, outcome)
	}
	idOfTask := outcome.Deliveries[0].Result().EntryID
	deliveryResult := outcome.Deliveries[0].Result()
	rawToken := outcome.Deliveries[0].RawToken()
	if len(rawToken) != 32 {
		t.Fatalf("领取返回的RawToken长度=%d", len(rawToken))
	}
	if deliveryResult.Code != queue.CodeApplied || deliveryResult.DeliveryCount != 1 || deliveryResult.LeaseRevision != 1 || deliveryResult.LeaseDuration != queue.DefaultTaskPolicy(1).LeaseDuration {
		t.Fatalf("领取返回的lease事实不完整：%+v", deliveryResult)
	}
	if err = r.Close(ctx); err != nil {
		t.Fatal(err)
	}
	closed = true
	r, err = openAuthorizedOwnerFixture(t, Options{DataDir: root, Identity: id, ManualTicks: true})
	if err != nil {
		t.Fatal(err)
	}
	closed = false
	defer func() {
		if !closed {
			closeCtx, closeCancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer closeCancel()
			_ = r.Close(closeCtx)
		}
	}()
	var task queue.TaskRecord
	found := false
	err = r.Read(ctx, func(view queue.ReadView) error { task, found = view.Task(idOfTask); return nil })
	if err != nil {
		t.Fatal(err)
	}
	if !found {
		t.Fatal("恢复后缺少已领取 task")
	}
	if task.State != queue.StateLeased || !task.HasActiveToken || task.ActiveTokenHash != queue.TokenHash(sha256.Sum256(rawToken)) || task.Generation != deliveryResult.Generation || task.DeliveryCount != deliveryResult.DeliveryCount || task.LeaseRevision != deliveryResult.LeaseRevision || task.LeaseDuration != deliveryResult.LeaseDuration {
		t.Fatalf("恢复后 Claim lease 不完整：%+v", task)
	}
	body, err := r.ReadBody(ctx, idOfTask)
	if err != nil || string(body) != "abc" || task.Body.SizeBytes != uint64(len(body)) || task.Body.Checksum != sha256.Sum256(body) {
		t.Fatalf("恢复后 BodyRef 正文与校验和不匹配：body=%q task=%+v err=%v", body, task, err)
	}
	if r.Status().Applied < outcome.Result.AppliedPosition.Index {
		t.Fatalf("恢复后的applied未覆盖Claim index：status=%+v claim=%+v", r.Status(), outcome.Result.AppliedPosition)
	}
	if err = r.Close(ctx); err != nil {
		t.Fatal(err)
	}
	closed = true
}

func TestClaimSnapshotAndV3SuffixRecoverExactTokenAndBodyFacts(t *testing.T) {
	r, root, identity, ctx, cancel := snapshotSingleNode(t, nil)
	active := r
	defer func() {
		if active != nil {
			closeCtx, closeCancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer closeCancel()
			_ = active.Close(closeCtx)
		}
		cancel()
	}()
	seed := snapshotCommit(t, r, ctx, runnerPublish())
	if seed.Code != queue.CodeApplied {
		t.Fatalf("准备Genesis与snapshot seed失败：%+v", seed)
	}
	seedRequest, err := apicontract.NormalizeClaim(&apiv1.ClaimRequest{Target: &apiv1.QueueTarget{ClusterUid: "c", QueueUid: "q", PartitionUid: "p", PlacementEpoch: 1}, MaxMessages: 1, MaxResponseBytes: 4 << 20})
	if err != nil {
		t.Fatal(err)
	}
	if seedClaim, claimErr := claimFixture(r, ctx, seedRequest); claimErr != nil || len(seedClaim.Deliveries) != 1 {
		t.Fatalf("准备snapshot seed lease失败：outcome=%+v err=%v", seedClaim, claimErr)
	}
	snapshot, err := r.CreateSnapshot(ctx, DefaultSnapshotCandidateLimits())
	if err != nil {
		t.Fatalf("Claim suffix 前建立旧代snapshot失败：%v", err)
	}
	publish, err := proposeFixtureBatch(r, ctx, testBatchPublish("claim-v3-suffix"))
	if err != nil {
		t.Fatal(err)
	}
	var published BatchOutcome
	select {
	case published = <-publish.Done:
	case <-ctx.Done():
		t.Fatal("snapshot 后 PublishBatch 超时")
	}
	if published.Err != nil || len(published.Result.Items) != 1 {
		t.Fatalf("snapshot 后 PublishBatch 结果错误：%+v", published)
	}
	request, err := apicontract.NormalizeClaim(&apiv1.ClaimRequest{Target: &apiv1.QueueTarget{ClusterUid: "c", QueueUid: "q", PartitionUid: "p", PlacementEpoch: 1}, MaxMessages: 1, MaxResponseBytes: 4 << 20})
	if err != nil {
		t.Fatal(err)
	}
	outcome, err := claimFixture(r, ctx, request)
	if err != nil || len(outcome.Deliveries) != 1 {
		t.Fatalf("snapshot之后的CLAIM_BATCH v3没有完成：outcome=%+v err=%v", outcome, err)
	}
	if outcome.Result.AppliedPosition.Index <= snapshot.Index {
		t.Fatalf("Claim没有落在snapshot之后的WAL suffix：snapshot=%d claim=%+v", snapshot.Index, outcome.Result.AppliedPosition)
	}
	delivery := outcome.Deliveries[0]
	deliveryResult := delivery.Result()
	rawToken := delivery.RawToken()
	if len(rawToken) != 32 {
		t.Fatalf("snapshot suffix投递RawToken长度=%d", len(rawToken))
	}
	taskID := deliveryResult.EntryID
	if err := r.Close(ctx); err != nil {
		t.Fatal(err)
	}
	active = nil
	reopened, err := openAuthorizedOwnerFixture(t, Options{DataDir: root, Identity: identity, ManualTicks: true})
	if err != nil {
		t.Fatalf("从旧代snapshot+CLAIM_BATCH v3 suffix恢复失败：%v", err)
	}
	active = reopened
	var task queue.TaskRecord
	found := false
	if err := reopened.Read(ctx, func(view queue.ReadView) error { task, found = view.Task(taskID); return nil }); err != nil {
		t.Fatal(err)
	}
	if !found || task.State != queue.StateLeased || !task.HasActiveToken || task.ActiveTokenHash != queue.TokenHash(sha256.Sum256(rawToken)) || task.Generation != deliveryResult.Generation || task.DeliveryCount != deliveryResult.DeliveryCount || task.LeaseRevision != deliveryResult.LeaseRevision || task.LeaseDuration != deliveryResult.LeaseDuration {
		t.Fatalf("v3 suffix恢复后的lease与投递事实不匹配：found=%v task=%+v delivery=%+v", found, task, deliveryResult)
	}
	body, err := reopened.ReadBody(ctx, taskID)
	if err != nil || string(body) != "claim-v3-suffix" || task.Body.SizeBytes != uint64(len(body)) || task.Body.Checksum != sha256.Sum256(body) {
		t.Fatalf("v3 suffix恢复后BodyRef/正文事实错误：body=%q task=%+v err=%v", body, task, err)
	}
	if reopened.Status().Applied < outcome.Result.AppliedPosition.Index {
		t.Fatalf("v3 suffix恢复后applied未覆盖Claim index：status=%+v claim=%+v", reopened.Status(), outcome.Result.AppliedPosition)
	}
}
