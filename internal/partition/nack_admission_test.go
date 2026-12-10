package partition

import (
	"context"
	"crypto/sha256"
	"errors"
	"testing"
	"time"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"github.com/dong123444/RivetMQ/internal/apicontract"
	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/queue"
)

func nackAdmissionConsumerFixture(t *testing.T) (*auth.Gate, auth.Session) {
	t.Helper()
	gate, session, _ := authorizationFixtureWithPermissions(t, nil, []meta.Permission{meta.PermissionQueuePublish, meta.PermissionQueueConsume, meta.PermissionQueueInspect})
	return gate, session
}

func nackAdmissionSettlement(t *testing.T, index uint64, generation uint64, token []byte, disposition apiv1.Disposition, revision uint64) apicontract.Settlement {
	t.Helper()
	settlement, err := apicontract.NormalizeNACK(&apiv1.NACKRequest{
		Target:     &apiv1.QueueTarget{ClusterUid: "c", QueueUid: "q", PartitionUid: "p", PlacementEpoch: 1},
		EntryId:    &apiv1.EntryID{PartitionUid: "p", Position: &apiv1.Position{Index: index}},
		Generation: generation, RawToken: append([]byte(nil), token...), ExpectedRevision: revision,
		Disposition: disposition, Reason: "test-retry",
	})
	if err != nil {
		t.Fatal(err)
	}
	return settlement
}

func finishNACKAdmissionBatch(t *testing.T, ctx context.Context, proposal BatchProposal) BatchOutcome {
	t.Helper()
	if proposal.Origin.Sequence == 0 || proposal.Done == nil {
		t.Fatalf("NACK batch proposal missing completion: %+v", proposal)
	}
	select {
	case outcome := <-proposal.Done:
		return outcome
	case <-ctx.Done():
		t.Fatal("NACK batch did not complete")
		return BatchOutcome{}
	}
}

func TestNACKBatchAuthorizedUsesFrozenRetryAndHistoricalFenceReceipt(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	gate, session := nackAdmissionConsumerFixture(t)
	r, err := openAuthorizationRunner(t, Options{DataDir: t.TempDir(), Identity: runnerIdentity([]uint64{1}, 1), ManualTicks: true, AuthGate: gate}, session)
	if err != nil {
		t.Fatal(err)
	}
	defer closeBatchTestRunner(t, r)
	if err := r.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	policy := queue.DefaultTaskPolicy(9)
	policy.RetryBaseDelay = 20 * time.Second
	policy.RetryMaxDelay = 10 * time.Minute
	publication := runnerPublish()
	publication.Publish.Policy = policy
	published, err := proposeFixtureCommand(r, ctx, publication)
	if err != nil {
		t.Fatal(err)
	}
	created := <-published.Done
	if created.Err != nil {
		t.Fatal(created.Err)
	}
	request, err := apicontract.NormalizeClaim(&apiv1.ClaimRequest{Target: &apiv1.QueueTarget{ClusterUid: "c", QueueUid: "q", PartitionUid: "p", PlacementEpoch: 1}, MaxMessages: 1, MaxResponseBytes: 4 << 20})
	if err != nil {
		t.Fatal(err)
	}
	claimed, err := claimFixture(r, ctx, request)
	if err != nil || len(claimed.Deliveries) != 1 {
		t.Fatalf("claim: deliveries=%d err=%v", len(claimed.Deliveries), err)
	}
	delivery := claimed.Deliveries[0]
	result := delivery.Result()
	settlement := nackAdmissionSettlement(t, result.EntryID.Position.Index, result.Generation, delivery.RawToken(), apiv1.Disposition_DISPOSITION_RETRYABLE, result.LeaseRevision)
	proposal, err := r.ProposeNACKBatchAuthorized(ctx, session, []apicontract.Settlement{settlement})
	if err != nil {
		t.Fatal(err)
	}
	first := finishNACKAdmissionBatch(t, ctx, proposal)
	if first.Err != nil || len(first.Result.Items) != 1 {
		t.Fatalf("first NACK result: %+v", first)
	}
	var afterFirst queue.TaskRecord
	if err := r.Read(ctx, func(view queue.ReadView) error { afterFirst, _ = view.Task(result.EntryID); return nil }); err != nil {
		t.Fatal(err)
	}
	if afterFirst.Policy != policy || afterFirst.State != queue.StateRetryPending || afterFirst.RetryDelay < 10*time.Second || afterFirst.RetryDelay >= 20*time.Second || afterFirst.RetryGeneration != 1 {
		t.Fatalf("retry did not use frozen policy/equal-jitter bounds: %+v", afterFirst)
	}
	replay, err := r.ProposeNACKBatchAuthorized(ctx, session, []apicontract.Settlement{settlement})
	if err != nil {
		t.Fatal(err)
	}
	second := finishNACKAdmissionBatch(t, ctx, replay)
	expectedReplay := first.Result.Items[0]
	expectedReplay.Code = queue.CodeAlreadyApplied
	if second.Err != nil || len(second.Result.Items) != 1 || second.Result.Items[0] != expectedReplay {
		t.Fatalf("historical NACK receipt changed: first=%+v replay=%+v", first, second)
	}
	var afterReplay queue.TaskRecord
	if err := r.Read(ctx, func(view queue.ReadView) error { afterReplay, _ = view.Task(result.EntryID); return nil }); err != nil {
		t.Fatal(err)
	}
	if afterReplay.RetryDelay != afterFirst.RetryDelay || afterReplay.RetryGeneration != afterFirst.RetryGeneration {
		t.Fatalf("same fence replay replaced the original retry choice: before=%+v after=%+v", afterFirst, afterReplay)
	}
}

func TestNACKBatchAuthorizedRequiresConsumePermission(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	gate, session, _ := authorizationFixtureWithPermissions(t, nil, []meta.Permission{meta.PermissionQueuePublish})
	r, err := openAuthorizationRunner(t, Options{DataDir: t.TempDir(), Identity: runnerIdentity([]uint64{1}, 1), ManualTicks: true, AuthGate: gate}, session)
	if err != nil {
		t.Fatal(err)
	}
	defer closeBatchTestRunner(t, r)
	if err := r.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	settlement := nackAdmissionSettlement(t, 1, 1, make([]byte, 32), apiv1.Disposition_DISPOSITION_RETRYABLE, 1)
	_, err = r.ProposeNACKBatchAuthorized(ctx, session, []apicontract.Settlement{settlement})
	if !errors.Is(err, auth.ErrPermissionDenied) {
		t.Fatalf("publish-only session must not NACK a queue: %v", err)
	}
}

func TestNACKBatchAuthorizedAcceptsThirtyTwoSameScopeItems(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	gate, session := nackAdmissionConsumerFixture(t)
	r, err := openAuthorizationRunner(t, Options{DataDir: t.TempDir(), Identity: runnerIdentity([]uint64{1}, 1), ManualTicks: true, AuthGate: gate}, session)
	if err != nil {
		t.Fatal(err)
	}
	defer closeBatchTestRunner(t, r)
	if err := r.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	items := make([]*apiv1.NACKRequest, 32)
	for i := range items {
		disposition := apiv1.Disposition_DISPOSITION_PERMANENT
		if i%2 == 0 {
			disposition = apiv1.Disposition_DISPOSITION_RETRYABLE
		}
		items[i] = &apiv1.NACKRequest{
			Target:     &apiv1.QueueTarget{ClusterUid: "c", QueueUid: "q", PartitionUid: "p", PlacementEpoch: 1},
			EntryId:    &apiv1.EntryID{PartitionUid: "p", Position: &apiv1.Position{Index: uint64(i + 1)}},
			Generation: 1, RawToken: make([]byte, 32), ExpectedRevision: 1,
			Disposition: disposition, Reason: "done",
		}
	}
	settlements, err := apicontract.NormalizeNACKBatch(&apiv1.NACKBatchRequest{Items: items})
	if err != nil {
		t.Fatal(err)
	}
	proposal, err := r.ProposeNACKBatchAuthorized(ctx, session, settlements)
	if err != nil {
		t.Fatal(err)
	}
	outcome := finishNACKAdmissionBatch(t, ctx, proposal)
	if outcome.Err != nil || len(outcome.Result.Items) != len(items) {
		t.Fatalf("32-item NACK result: %+v", outcome)
	}
}

func TestRenewBatchAuthorizedUsesTaskFrozenLeasePolicy(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	gate, session := nackAdmissionConsumerFixture(t)
	r, err := openAuthorizationRunner(t, Options{DataDir: t.TempDir(), Identity: runnerIdentity([]uint64{1}, 1), ManualTicks: true, AuthGate: gate}, session)
	if err != nil {
		t.Fatal(err)
	}
	defer closeBatchTestRunner(t, r)
	if err := r.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	policy := queue.DefaultTaskPolicy(3)
	policy.LeaseDuration = 8 * time.Second
	publication := runnerPublish()
	publication.Publish.Policy = policy
	published, err := proposeFixtureCommand(r, ctx, publication)
	if err != nil {
		t.Fatal(err)
	}
	created := <-published.Done
	if created.Err != nil {
		t.Fatal(created.Err)
	}
	request, err := apicontract.NormalizeClaim(&apiv1.ClaimRequest{Target: &apiv1.QueueTarget{ClusterUid: "c", QueueUid: "q", PartitionUid: "p", PlacementEpoch: 1}, MaxMessages: 1, MaxResponseBytes: 4 << 20})
	if err != nil {
		t.Fatal(err)
	}
	claimed, err := claimFixture(r, ctx, request)
	if err != nil || len(claimed.Deliveries) != 1 {
		t.Fatalf("claim: deliveries=%d err=%v", len(claimed.Deliveries), err)
	}
	delivery := claimed.Deliveries[0]
	result := delivery.Result()
	// 之后安装不同的候选策略，活动任务续租仍必须使用任务自己的冻结策略。
	newPolicy := queue.DefaultTaskPolicy(4)
	newPolicy.LeaseDuration = 45 * time.Second
	installBatchTestPolicy(t, r, newPolicy)
	renew, err := apicontract.NormalizeRenew(&apiv1.RenewRequest{
		Target:     &apiv1.QueueTarget{ClusterUid: "c", QueueUid: "q", PartitionUid: "p", PlacementEpoch: 1},
		EntryId:    &apiv1.EntryID{PartitionUid: "p", Position: &apiv1.Position{Index: result.EntryID.Position.Index, Ordinal: result.EntryID.Position.Ordinal}},
		Generation: result.Generation, RawToken: delivery.RawToken(), ExpectedRevision: result.LeaseRevision,
	})
	if err != nil {
		t.Fatal(err)
	}
	proposal, err := r.ProposeRenewBatchAuthorized(ctx, session, []apicontract.Settlement{renew})
	if err != nil {
		t.Fatal(err)
	}
	outcome := finishNACKAdmissionBatch(t, ctx, proposal)
	if outcome.Err != nil || len(outcome.Result.Items) != 1 {
		t.Fatalf("renew result: %+v", outcome)
	}
	var task queue.TaskRecord
	if err := r.Read(ctx, func(view queue.ReadView) error { task, _ = view.Task(result.EntryID); return nil }); err != nil {
		t.Fatal(err)
	}
	if task.LeaseDuration != policy.LeaseDuration || task.Policy != policy || task.LeaseDuration == newPolicy.LeaseDuration {
		t.Fatalf("renew used current instead of frozen lease policy: %+v", task)
	}
	if got := sha256.Sum256(delivery.RawToken()); got != [32]byte(task.ActiveTokenHash) {
		t.Fatal("fixture raw token no longer matches active token hash")
	}
}
