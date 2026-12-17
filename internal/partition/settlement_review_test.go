package partition

import (
	"context"
	"errors"
	"testing"
	"time"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"github.com/dong123444/RivetMQ/internal/apicontract"
	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/queue"
)

// 公共批次与已有队列批次保持相同的有序重复语义。
func TestReviewAuthorizedSettlementBatchPreservesDuplicateFenceOrder(t *testing.T) {
	for _, renew := range []bool{false, true} {
		name := "nack"
		if renew {
			name = "renew"
		}
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			identity := runnerIdentity([]uint64{1}, 1)
			targetBinding := capabilityWALInput(identity).Target
			targetBinding.PlacementEpoch = 2
			r, err := openAuthorizedOwnerFixture(t, Options{DataDir: t.TempDir(), Identity: identity, ManualTicks: true, DataTarget: targetBinding})
			if err != nil {
				t.Fatal(err)
			}
			defer closeBatchTestRunner(t, r)
			if err := r.Campaign(ctx); err != nil {
				t.Fatal(err)
			}
			p, err := proposeFixtureCommand(r, ctx, runnerPublish())
			if err != nil {
				t.Fatal(err)
			}
			if out := <-p.Done; out.Err != nil {
				t.Fatal(out.Err)
			}
			target := &apiv1.QueueTarget{ClusterUid: "c", QueueUid: "q", PartitionUid: "p", PlacementEpoch: 2}
			claim, err := apicontract.NormalizeClaim(&apiv1.ClaimRequest{Target: target, MaxMessages: 1, MaxResponseBytes: 4 << 20})
			if err != nil {
				t.Fatal(err)
			}
			claimed, err := claimFixture(r, ctx, claim)
			if err != nil || len(claimed.Deliveries) != 1 {
				t.Fatalf("领取夹具失败：%v", err)
			}
			d := claimed.Deliveries[0]
			result := d.Result()
			entry := &apiv1.EntryID{PartitionUid: "p", Position: &apiv1.Position{Index: result.EntryID.Position.Index, Ordinal: result.EntryID.Position.Ordinal}}
			session, err := ownerFixtureSession(r)
			if err != nil {
				t.Fatal(err)
			}
			propose := func(epoch uint64) (BatchProposal, error) {
				target := &apiv1.QueueTarget{ClusterUid: "c", QueueUid: "q", PartitionUid: "p", PlacementEpoch: epoch}
				submit := r.ProposeNACKBatchAuthorized
				var settlement apicontract.Settlement
				var err error
				if renew {
					submit = r.ProposeRenewBatchAuthorized
					settlement, err = apicontract.NormalizeRenew(&apiv1.RenewRequest{Target: target, EntryId: entry, Generation: result.Generation, RawToken: d.RawToken(), ExpectedRevision: result.LeaseRevision})
				} else {
					settlement, err = apicontract.NormalizeNACK(&apiv1.NACKRequest{Target: target, EntryId: entry, Generation: result.Generation, RawToken: d.RawToken(), ExpectedRevision: result.LeaseRevision, Disposition: apiv1.Disposition_DISPOSITION_RETRYABLE, Reason: "ordered retry"})
				}
				if err != nil {
					t.Fatal(err)
				}
				return submit(ctx, session, []apicontract.Settlement{settlement, settlement})
			}
			if _, err := propose(1); !errors.Is(err, auth.ErrPermissionDenied) {
				t.Fatalf("旧布局应拒绝，实际为 %v", err)
			}
			proposal, err := propose(targetBinding.PlacementEpoch)
			if err != nil {
				t.Fatalf("合法同fence重复项不能整批拒绝：%v", err)
			}
			out := finishNACKAdmissionBatch(t, ctx, proposal)
			if out.Err != nil || len(out.Result.Items) != 2 {
				t.Fatalf("批次结果缺失：%+v", out)
			}
			first, second := out.Result.Items[0], out.Result.Items[1]
			if first.Code != queue.CodeApplied || second.Code != queue.CodeAlreadyApplied || first.EntryID != second.EntryID || first.AppliedPosition != second.AppliedPosition || first.LeaseRevision != second.LeaseRevision || first.RetryDelay != second.RetryDelay {
				t.Fatalf("重复fence未返回原有序回执：first=%+v second=%+v", first, second)
			}
		})
	}
}
