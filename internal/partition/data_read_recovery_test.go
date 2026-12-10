package partition

import (
	"context"
	"crypto/sha256"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/dataquery"
	"github.com/dong123444/RivetMQ/internal/queue"
)

func TestDataReadAfterOwnerReopenUsesRecoveredAppliedState(t *testing.T) {
	dataDir := t.TempDir()
	identity := runnerIdentity([]uint64{1}, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	r, err := openAuthorizedOwnerFixture(t, Options{DataDir: dataDir, Identity: identity, ManualTicks: true})
	if err != nil {
		t.Fatal(err)
	}
	if err = r.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	proposal, err := proposeFixtureCommand(r, ctx, runnerPublish())
	if err != nil {
		t.Fatal(err)
	}
	var applied Outcome
	select {
	case applied = <-proposal.Done:
	case <-ctx.Done():
		t.Fatal("Publish未完成")
	}
	if applied.Err != nil || applied.Result.Code != queue.CodeApplied {
		t.Fatalf("Publish未应用: %+v", applied)
	}
	if err = r.Close(ctx); err != nil {
		t.Fatal(err)
	}
	r, err = openAuthorizedOwnerFixture(t, Options{DataDir: dataDir, Identity: identity, ManualTicks: true})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close(ctx)
	if err = r.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	proof, err := r.ReadData(ctx, dataquery.Query{Kind: dataquery.KindTask, Consistency: dataquery.ConsistencyLinearizable, EntryID: applied.Result.EntryID})
	if err != nil {
		t.Fatalf("重开后线性查询失败: %v", err)
	}
	if proof.Value.Task == nil || proof.Value.Task.EntryID != applied.Result.EntryID || proof.AppliedIndex < proof.ReadIndex {
		t.Fatalf("重开后的查询没有绑定已恢复任务: %+v", proof)
	}
}

func TestDataReadSnapshotAndBatchSuffixSurviveReopen(t *testing.T) {
	r, root, identity, ctx, cancel := snapshotSingleNode(t, nil)
	active := r
	defer func() {
		if active != nil {
			closeCtx, stop := context.WithTimeout(context.Background(), 10*time.Second)
			defer stop()
			if err := active.Close(closeCtx); err != nil {
				t.Errorf("关闭runner失败: %v", err)
			}
		}
		cancel()
	}()
	if _, err := r.CreateSnapshot(ctx, DefaultSnapshotCandidateLimits()); err != nil {
		t.Fatalf("创建批次前snapshot失败: %v", err)
	}
	proposal, err := proposeFixtureBatch(r, ctx, testBatchPublish("read-suffix-a", "read-suffix-b"))
	if err != nil {
		t.Fatal(err)
	}
	var published BatchOutcome
	select {
	case published = <-proposal.Done:
	case <-ctx.Done():
		t.Fatal("BATCH suffix没有完成")
	}
	if published.Err != nil || len(published.Result.Items) != 2 {
		t.Fatalf("BATCH suffix结果不完整: %+v", published)
	}
	taskID := published.Result.Items[1].EntryID
	rawToken := [32]byte{9}
	token := queue.TokenHash(sha256.Sum256(rawToken[:]))
	claim := snapshotCommit(t, r, ctx, queue.Command{Kind: queue.CmdClaim, QueueUID: "q", PartitionUID: "p", EntryID: taskID, Claim: &queue.ClaimInput{ExpectedReadySequence: taskID.Position, TokenHash: token, LeaseDuration: queue.DefaultTaskPolicy(1).LeaseDuration}})
	if claim.Code != queue.CodeApplied {
		t.Fatalf("Claim提交失败: %+v", claim)
	}
	ack, err := proposeFixtureBatch(r, ctx, queue.BatchCommand{Kind: queue.CmdACKBatch, QueueUID: "q", PartitionUID: "p", ACK: &queue.ACKBatchInput{Items: []queue.ACKBatchItem{{EntryID: taskID, Generation: claim.Generation, TokenHash: token}}}})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case settled := <-ack.Done:
		if settled.Err != nil || len(settled.Result.Items) != 1 || settled.Result.Items[0].Code != queue.CodeApplied {
			t.Fatalf("ACKBatch提交失败: %+v", settled)
		}
	case <-ctx.Done():
		t.Fatal("ACKBatch没有完成")
	}
	if err = r.Close(ctx); err != nil {
		t.Fatal(err)
	}
	active = nil
	r, err = openAuthorizedOwnerFixture(t, Options{DataDir: root, Identity: identity, ManualTicks: true})
	if err != nil {
		t.Fatalf("BATCH suffix重开失败: %v", err)
	}
	active = r
	if err = r.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	proof, err := r.ReadData(ctx, dataquery.Query{Kind: dataquery.KindTask, Consistency: dataquery.ConsistencyLinearizable, EntryID: taskID})
	if err != nil || proof.Value.Task == nil || proof.Value.Task.State != queue.StateCompleted || proof.Value.Task.Generation != claim.Generation {
		t.Fatalf("重开后ReadIndex任务查询与BATCH suffix不一致: %+v %v", proof, err)
	}
	deliveryRequest, err := dataquery.NewDeliveryRequest(taskID, claim.Generation, rawToken[:])
	if err != nil {
		t.Fatal(err)
	}
	deliveryProof, err := r.ReadData(ctx, deliveryRequest.Query())
	if err != nil || deliveryProof.Value.Delivery == nil || deliveryProof.Value.Delivery.Receipts.Completion == nil {
		t.Fatalf("重开后Delivery查询缺少匹配首次回执: %+v %v", deliveryProof.Value, err)
	}
}
