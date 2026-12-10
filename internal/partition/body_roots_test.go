package partition

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/storage"
)

func checkRunnerBodyRoots(t *testing.T, r *Runner) []storage.BodyRef {
	t.Helper()
	if r.catalog == nil {
		t.Fatal("实际Runner未绑定Catalog")
	}
	var refs []storage.BodyRef
	if err := r.Read(context.Background(), func(_ queue.ReadView) error {
		return r.state.VisitTasks(func(_ queue.TaskRecord, ref storage.BodyRef) error {
			view, err := r.catalog.View(ref.SegmentID)
			if err != nil || view.References == 0 {
				return errors.Join(err, errors.New("真实DB引用没有根"))
			}
			refs = append(refs, ref)
			return nil
		})
	}); err != nil {
		t.Fatal(err)
	}
	if stats := r.catalog.Stats(); stats.Rebuilding || stats.Blocked || stats.Protections != 2 {
		t.Fatal(stats)
	}
	return refs
}

func TestRunnerBodyRootsRF1Reopen(t *testing.T) {
	root := t.TempDir()
	options := Options{DataDir: root, Identity: runnerIdentity([]uint64{1}, 1), ManualTicks: true}
	r, err := openAuthorizedOwnerFixture(t, options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		if err := r.Close(ctx); err != nil {
			t.Error(err)
		}
	})
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := r.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	proposal, err := proposeFixtureCommand(r, ctx, runnerPublish())
	if err != nil {
		t.Fatal(err)
	}
	var outcome Outcome
	select {
	case outcome = <-proposal.Done:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if outcome.Err != nil || outcome.Result.Code != queue.CodeApplied {
		t.Fatal(outcome)
	}
	refs := checkRunnerBodyRoots(t, r)
	if len(refs) != 1 {
		t.Fatal(refs)
	}
	oldCatalog, oldRun := r.catalog, r.Status().RunID
	if err := r.Close(ctx); err != nil {
		t.Fatal(err)
	}
	reopened, err := openAuthorizedOwnerFixture(t, options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		closeCtx, closeCancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer closeCancel()
		if err := reopened.Close(closeCtx); err != nil {
			t.Error(err)
		}
	})
	refs = checkRunnerBodyRoots(t, reopened)
	if len(refs) != 1 || reopened.catalog == oldCatalog || reopened.Status().RunID == oldRun {
		t.Fatal("重开未建立独立根", refs)
	}
	readCtx, readCancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer readCancel()
	body, err := reopened.ReadBody(readCtx, outcome.Result.EntryID)
	if err != nil || string(body) != "abc" {
		t.Fatal(body, err)
	}
}

func TestRunnerBodyRootsRF3(t *testing.T) {
	h := newAuthorizedHarness(t, []uint64{1, 2, 3}, nil)
	defer h.close(t)
	leader := h.leader(t)
	proposal, err := proposeFixtureCommand(leader, h.ctx, runnerPublish())
	if err != nil {
		t.Fatal(err)
	}
	h.pump(t)
	select {
	case outcome := <-proposal.Done:
		if outcome.Err != nil || outcome.Result.Code != queue.CodeApplied {
			t.Fatal(outcome)
		}
	case <-h.ctx.Done():
		t.Fatal(h.ctx.Err())
	}
	for id, r := range h.nodes {
		refs := checkRunnerBodyRoots(t, r)
		if len(refs) != 1 {
			t.Fatal("副本任务数错误", id, refs)
		}
	}
}
