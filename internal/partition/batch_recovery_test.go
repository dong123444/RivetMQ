package partition

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/queue"
)

func TestBatchSnapshotSuffixAndReceiptsSurviveFullReopen(t *testing.T) {
	r, root, identity, ctx, cancel := snapshotSingleNode(t, nil)
	active := r
	defer func() {
		if active != nil {
			closeCtx, stop := context.WithTimeout(context.Background(), 10*time.Second)
			defer stop()
			if err := active.Close(closeCtx); err != nil {
				t.Errorf("关闭runner：%v", err)
			}
		}
		cancel()
	}()
	firstSnapshot, err := r.CreateSnapshot(ctx, DefaultSnapshotCandidateLimits())
	if err != nil {
		t.Fatalf("批次前创建snapshot：%v", err)
	}

	proposal, err := proposeFixtureBatch(r, ctx, testBatchPublish("suffix-a", "suffix-b"))
	if err != nil {
		t.Fatal(err)
	}
	var published BatchOutcome
	select {
	case published = <-proposal.Done:
	case <-ctx.Done():
		t.Fatal("snapshot suffix 批次未完成")
	}
	if published.Err != nil || len(published.Result.Items) != 2 || published.Result.Items[1].EntryID.Position.Ordinal != 1 {
		t.Fatalf("批次没有产生ordinal 1的任务：%+v", published)
	}
	secondID := published.Result.Items[1].EntryID
	token := queue.TokenHash{9}
	claim := queue.Command{
		Kind: queue.CmdClaim, QueueUID: "q", PartitionUID: "p", EntryID: secondID,
		Claim: &queue.ClaimInput{ExpectedReadySequence: secondID.Position, TokenHash: token, LeaseDuration: queue.DefaultTaskPolicy(1).LeaseDuration},
	}
	claimed, err := proposeFixtureCommand(r, ctx, claim)
	if err != nil {
		t.Fatal(err)
	}
	var claimOutcome Outcome
	select {
	case claimOutcome = <-claimed.Done:
	case <-ctx.Done():
		t.Fatal("Claim 未完成")
	}
	if claimOutcome.Err != nil || claimOutcome.Result.Code != queue.CodeApplied {
		t.Fatalf("Claim 失败：%+v", claimOutcome)
	}
	ack := queue.BatchCommand{Kind: queue.CmdACKBatch, QueueUID: "q", PartitionUID: "p", ACK: &queue.ACKBatchInput{Items: []queue.ACKBatchItem{{EntryID: secondID, Generation: claimOutcome.Result.Generation, TokenHash: token}}}}
	settled, err := proposeFixtureBatch(r, ctx, ack)
	if err != nil {
		t.Fatal(err)
	}
	var settlement BatchOutcome
	select {
	case settlement = <-settled.Done:
	case <-ctx.Done():
		t.Fatal("ACKBatch 未完成")
	}
	if settlement.Err != nil || len(settlement.Result.Items) != 1 || settlement.Result.Items[0].Code != queue.CodeApplied {
		t.Fatalf("ACKBatch 未生成完整完成结果：%+v", settlement)
	}
	if err := r.Close(ctx); err != nil {
		t.Fatal(err)
	}
	active = nil

	// 第一次重开必须从首个普通snapshot和后续BATCH WAL suffix恢复。
	reopened, err := openAuthorizedOwnerFixture(t, Options{DataDir: root, Identity: identity, ManualTicks: true})
	if err != nil {
		t.Fatalf("从首snapshot和BATCH suffix重放：%v", err)
	}
	active = reopened
	verifyBatchRecovery := func(runner *Runner, phase string) {
		t.Helper()
		if body, readErr := runner.ReadBody(ctx, published.Result.Items[0].EntryID); readErr != nil || string(body) != "suffix-a" {
			t.Errorf("%s ordinal 0正文错误：%q %v", phase, body, readErr)
		}
		if body, readErr := runner.ReadBody(ctx, secondID); readErr != nil || string(body) != "suffix-b" {
			t.Errorf("%s ordinal 1正文错误：%q %v", phase, body, readErr)
		}
		if err := runner.Read(ctx, func(view queue.ReadView) error {
			task, ok := view.Task(secondID)
			if !ok || task.State != queue.StateCompleted {
				return errors.New("批次任务状态缺失")
			}
			receipt, ok := view.CompletionReceipt(secondID)
			if !ok || receipt.FirstResult.AppliedPosition != settlement.Result.Items[0].AppliedPosition || receipt.FirstResult.EntryID != secondID {
				return errors.New("ACK完成回执缺失或不一致")
			}
			return nil
		}); err != nil {
			t.Errorf("%s：%v", phase, err)
		}
	}
	verifyBatchRecovery(reopened, "BATCH suffix重放")
	latest, err := reopened.CreateSnapshot(ctx, DefaultSnapshotCandidateLimits())
	if err != nil {
		t.Fatalf("从suffix重建runner发布后续snapshot：%v", err)
	}
	if latest.Index <= firstSnapshot.Index || latest.Index != settlement.Result.Items[0].AppliedPosition.Index {
		t.Fatalf("后续快照没有覆盖批次suffix与回执：before=%d latest=%d ack=%+v", firstSnapshot.Index, latest.Index, settlement.Result.Items[0])
	}
	if err := reopened.Close(ctx); err != nil {
		t.Fatalf("关闭suffix重建runner：%v", err)
	}
	active = nil

	// 第二次全重开验证新snapshot包含了suffix重放后的任务和回执。
	final, err := openAuthorizedOwnerFixture(t, Options{DataDir: root, Identity: identity, ManualTicks: true})
	if err != nil {
		t.Fatalf("从重建runner生成的snapshot全重开：%v", err)
	}
	active = final
	verifyBatchRecovery(final, "后续snapshot全重开")
	if err := final.Close(ctx); err != nil {
		t.Fatalf("关闭snapshot全重开runner：%v", err)
	}
	active = nil
}
