package partition

import (
	"errors"
	"testing"
)

func TestPublishBudgetShares64MiBAndPreventsUnderflow(t *testing.T) {
	budget := NewPublishBudget()
	if !budget.TryAcquire(48<<20) || !budget.TryAcquire(16<<20) {
		t.Fatal("budget should accept exactly 64MiB")
	}
	if budget.TryAcquire(1) || budget.InFlightBytes() != 64<<20 {
		t.Fatalf("budget exceeded 64MiB: %d", budget.InFlightBytes())
	}
	budget.Release(48 << 20)
	budget.Release(16 << 20)
	budget.Release(16 << 20)
	if budget.InFlightBytes() != 0 {
		t.Fatalf("release underflowed: %d", budget.InFlightBytes())
	}
}

func TestPublicOwnerUsesInjectedSharedPublishBudget(t *testing.T) {
	limits := PublicAdmissionLimits()
	budget := NewPublishBudget()
	h := newAdmissionHarness(t, []uint64{1, 2, 3}, &limits, budget)
	defer func() {
		if h.cancel != nil {
			h.close(t)
		}
	}()
	leader := h.leader(t)
	for id := range h.nodes {
		if id != leader.identity.ReplicaID {
			h.setLink(leader.identity.ReplicaID, id, false)
			h.setLink(id, leader.identity.ReplicaID, false)
		}
	}
	if !budget.TryAcquire(maxNodePublishBytes - 1) {
		t.Fatal("failed to prepare shared-node saturation fixture")
	}
	if _, err := proposeFixtureBatch(leader, h.ctx, testBatchPublish("shared-budget-overflow")); !errors.Is(err, ErrNotAdmitted) {
		t.Fatalf("owner must reject P2 while injected shared node budget is full: %v", err)
	}
	if got := budget.InFlightBytes(); got != maxNodePublishBytes-1 {
		t.Fatalf("failed proposal changed another partition's reservation: %d", got)
	}
	budget.Release(maxNodePublishBytes - 1)
	proposal, err := proposeFixtureBatch(leader, h.ctx, testBatchPublish("shared-budget-accepted"))
	if err != nil {
		t.Fatalf("owner should accept after shared capacity is released: %v", err)
	}
	if got := budget.InFlightBytes(); got == 0 {
		t.Fatal("accepted P2 proposal did not reserve shared node bytes")
	}
	_ = proposal
}
