package partition

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"github.com/dong123444/RivetMQ/internal/apicontract"
	"github.com/dong123444/RivetMQ/internal/storage"
)

func TestClaimRF3CommitAndCanceledReservationReleaseOnLeaderReset(t *testing.T) {
	h := newAuthorizedHarness(t, []uint64{1, 2, 3}, nil)
	defer func() {
		if h.cancel != nil {
			h.close(t)
		}
	}()
	leader := h.leader(t)
	first, err := proposeFixtureCommand(leader, h.ctx, runnerPublish())
	if err != nil {
		t.Fatal(err)
	}
	h.pump(t)
	if result := <-first.Done; result.Err != nil {
		t.Fatal(result.Err)
	}
	makeRequest := func() apicontract.ClaimRequest {
		request, requestErr := apicontract.NormalizeClaim(&apiv1.ClaimRequest{Target: &apiv1.QueueTarget{ClusterUid: "c", QueueUid: "q", PartitionUid: "p", PlacementEpoch: 1}, MaxMessages: 1, MaxResponseBytes: 4 << 20})
		if requestErr != nil {
			t.Fatal(requestErr)
		}
		return request
	}
	type claimAnswer struct {
		outcome apicontract.ClaimOutcome
		err     error
	}
	claimResult := make(chan claimAnswer, 1)
	go func() {
		outcome, claimErr := claimFixture(leader, h.ctx, makeRequest())
		claimResult <- claimAnswer{outcome: outcome, err: claimErr}
	}()
	for i := 0; i < 500; i++ {
		h.pump(t)
		select {
		case answer := <-claimResult:
			if answer.err != nil || answer.outcome.Empty || len(answer.outcome.Deliveries) != 1 {
				t.Fatalf("RF3 Claim 未返回真实交付：outcome=%+v err=%v", answer.outcome, answer.err)
			}
			return
		default:
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("RF3 Claim 未在多数派应用后完成")
}

func TestClaimRF3CancellationRetainsProposalUntilLeaderReset(t *testing.T) {
	h := newAuthorizedHarness(t, []uint64{1, 2, 3}, nil)
	defer func() {
		if h.cancel != nil {
			h.close(t)
		}
	}()
	leader := h.leader(t)
	for _, label := range []string{"first", "second"} {
		command := runnerPublish()
		command.Publish.Envelope.Metadata.MessageID = label
		proposal, err := proposeFixtureCommand(leader, h.ctx, command)
		if err != nil {
			t.Fatal(err)
		}
		h.pump(t)
		if result := <-proposal.Done; result.Err != nil {
			t.Fatal(result.Err)
		}
	}
	oldID := leader.identity.ReplicaID
	for id := range h.nodes {
		if id != oldID {
			h.setLink(oldID, id, false)
			h.setLink(id, oldID, false)
		}
	}
	request, err := apicontract.NormalizeClaim(&apiv1.ClaimRequest{Target: &apiv1.QueueTarget{ClusterUid: "c", QueueUid: "q", PartitionUid: "p", PlacementEpoch: 1}, MaxMessages: 1, WaitTimeoutMs: 5000, MaxResponseBytes: 4 << 20})
	if err != nil {
		t.Fatal(err)
	}
	claimCtx, cancelClaim := context.WithCancel(h.ctx)
	answer := make(chan error, 1)
	go func() { _, claimErr := claimFixture(leader, claimCtx, request); answer <- claimErr }()
	deadline := time.Now().Add(2 * time.Second)
	for leader.Status().PendingProposals == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if leader.Status().PendingProposals == 0 {
		cancelClaim()
		t.Fatal("隔离leader没有接纳唯一 Claim proposal")
	}
	cancelClaim()
	select {
	case claimErr := <-answer:
		if !errors.Is(claimErr, ErrUnknown) {
			t.Fatalf("已接纳取消应返回 UNKNOWN：%v", claimErr)
		}
	case <-h.ctx.Done():
		t.Fatal("取消未收敛")
	}
	if leader.Status().PendingProposals == 0 {
		t.Fatal("caller取消提前释放了 Raft proposal reservation")
	}
	for i := 0; i < 80; i++ {
		for id, node := range h.nodes {
			if id != oldID {
				if err := node.Tick(h.ctx); err != nil {
					t.Fatal(err)
				}
			}
		}
		h.pump(t)
		if err := leader.Tick(h.ctx); err != nil {
			t.Fatal(err)
		}
		h.pump(t)
		if !leader.Status().Leader {
			break
		}
	}
	if leader.Status().Leader {
		t.Fatal("多数派切主后旧RawNode仍处于leader")
	}
	if leader.Status().PendingProposals != 0 {
		t.Fatal("真实Raft角色重置后Claim pending未释放")
	}
}

func TestClaimRF3ReadyPersistenceFailureRepliesUnknownAndDropsSensitiveBudget(t *testing.T) {
	var armed atomic.Bool
	var target atomic.Uint64
	var injected atomic.Bool
	injectedFailure := errors.New("真实外部Step的Ready持久化故障")
	hooks := make(map[uint64]storage.Hook)
	for _, id := range []uint64{1, 2, 3} {
		rID := id
		hooks[id] = func(point storage.Point) error {
			if point == storage.AfterWALSync && armed.Load() && target.Load() == rID && injected.CompareAndSwap(false, true) {
				return injectedFailure
			}
			return nil
		}
	}
	h := newAuthorizedHarness(t, []uint64{1, 2, 3}, hooks)
	defer func() {
		if h.cancel != nil {
			h.close(t)
		}
	}()
	oldLeader := h.leader(t)
	published, err := proposeFixtureCommand(oldLeader, h.ctx, runnerPublish())
	if err != nil {
		t.Fatal(err)
	}
	h.pump(t)
	if outcome := <-published.Done; outcome.Err != nil || outcome.Result.Code != "APPLIED" {
		t.Fatalf("领取候选未在 RF3 多数派真实提交：%+v", outcome)
	}

	oldID := oldLeader.identity.ReplicaID
	for id := range h.nodes {
		if id != oldID {
			h.setLink(oldID, id, false)
			h.setLink(id, oldID, false)
		}
	}
	request, err := apicontract.NormalizeClaim(&apiv1.ClaimRequest{
		Target:      &apiv1.QueueTarget{ClusterUid: "c", QueueUid: "q", PartitionUid: "p", PlacementEpoch: 1},
		MaxMessages: 1, MaxResponseBytes: 4 << 20,
	})
	if err != nil {
		t.Fatal(err)
	}
	answer := make(chan struct {
		outcome apicontract.ClaimOutcome
		err     error
	}, 1)
	go func() {
		outcome, claimErr := claimFixture(oldLeader, h.ctx, request)
		answer <- struct {
			outcome apicontract.ClaimOutcome
			err     error
		}{outcome: outcome, err: claimErr}
	}()
	deadline := time.Now().Add(2 * time.Second)
	for (oldLeader.Status().PendingProposals == 0 || claimBudgetBytes(oldLeader.options.ClaimBudget) == 0) && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if oldLeader.Status().PendingProposals == 0 || claimBudgetBytes(oldLeader.options.ClaimBudget) == 0 {
		t.Fatal("隔离的旧leader未接纳 Claim，或未登记敏感活动预算")
	}

	var newLeader *Runner
	for i := 0; i < 80 && newLeader == nil; i++ {
		for id, runner := range h.nodes {
			if id != oldID {
				if err := runner.Tick(h.ctx); err != nil {
					t.Fatal(err)
				}
			}
		}
		h.pump(t)
		for id, runner := range h.nodes {
			if id != oldID && runner.Status().Leader {
				newLeader = runner
				break
			}
		}
	}
	if newLeader == nil {
		t.Fatal("其余两副本未在 RF3 多数派上选出新leader")
	}
	target.Store(oldID)
	armed.Store(true)
	for id := range h.nodes {
		if id != oldID {
			h.setLink(oldID, id, true)
			h.setLink(id, oldID, true)
		}
	}
	for i := 0; i < 20 && oldLeader.Status().Enabled; i++ {
		if err := newLeader.Tick(h.ctx); err != nil {
			t.Fatal(err)
		}
		h.pumpAllowedFault(t, oldID)
		time.Sleep(time.Millisecond)
	}
	if !injected.Load() || oldLeader.Status().Enabled {
		t.Fatalf("没有由真实外部Step触发Ready WAL同步故障：hook=%t status=%+v", injected.Load(), oldLeader.Status())
	}
	select {
	case got := <-answer:
		if !errors.Is(got.err, ErrUnknown) || len(got.outcome.Deliveries) != 0 {
			t.Fatalf("Ready持久化失败后已接纳 Claim 应及时返回 UNKNOWN 且不交付：outcome=%+v err=%v", got.outcome, got.err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Ready持久化失败后 Claim caller 未在有界时间内收到 UNKNOWN")
	}
	if oldLeader.Status().PendingProposals == 0 {
		t.Fatal("Ready故障时尚无真实 Raft 持久化结论，不应伪称 pending 已完成")
	}
	if bytes := claimBudgetBytes(oldLeader.options.ClaimBudget); bytes != 0 {
		t.Fatalf("真实I/O退出且caller已UNKNOWN后仍占用敏感活动预算：%d", bytes)
	}
	if count := len(oldLeader.claimReservations); count != 1 {
		t.Fatalf("未提交proposal仍有真实Raft不确定性时应保留唯一 EntryID reservation：got=%d", count)
	}
}

func claimBudgetBytes(budget *ClaimBudget) uint64 {
	budget.mu.Lock()
	defer budget.mu.Unlock()
	return budget.activeBytes
}
