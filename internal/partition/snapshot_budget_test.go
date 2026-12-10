package partition

import (
	"context"
	"testing"
	"time"
)

func TestSnapshotBudgetAllowsTwoWorkersAndPreventsUnderflow(t *testing.T) {
	budget := NewSnapshotBudget()
	if !budget.TryAcquire() || !budget.TryAcquire() || budget.TryAcquire() {
		t.Fatalf("snapshot worker limit should be exactly two: %d", budget.InFlight())
	}
	budget.Release()
	budget.Release()
	budget.Release()
	if budget.InFlight() != 0 {
		t.Fatalf("release underflowed: %d", budget.InFlight())
	}
}

func TestPublicRunnersAcquireSharedSnapshotBudgetBeforeWork(t *testing.T) {
	shared := NewSnapshotBudget()
	limits := PublicAdmissionLimits()
	ids := []uint64{1}
	runners := make([]*Runner, 0, 3)
	for i := 0; i < 3; i++ {
		runner, err := Open(Options{DataDir: t.TempDir(), Identity: runnerIdentity(ids, 1), ManualTicks: true, AdmissionLimits: &limits, SnapshotBudget: shared})
		if err != nil {
			for _, opened := range runners {
				closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				_ = opened.Close(closeCtx)
				cancel()
			}
			t.Fatal(err)
		}
		runners = append(runners, runner)
	}
	defer func() {
		for _, runner := range runners {
			closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			if err := runner.Close(closeCtx); err != nil {
				t.Errorf("runner close: %v", err)
			}
			cancel()
		}
	}()
	if !runners[0].beginSnapshotWorker() || !runners[1].beginSnapshotWorker() || runners[2].beginSnapshotWorker() {
		t.Fatalf("public runners must share the two-worker cap: inFlight=%d", shared.InFlight())
	}
	runners[0].endSnapshotWorker()
	if !runners[2].beginSnapshotWorker() {
		t.Fatal("a completed worker must release its shared node slot")
	}
	runners[1].endSnapshotWorker()
	runners[2].endSnapshotWorker()
}
