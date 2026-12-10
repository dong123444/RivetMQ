package partition

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/storage"
	"go.etcd.io/raft/v3/raftpb"
)

func snapshotPublish(t *testing.T, r *Runner, ctx context.Context, cmd queue.Command) queue.Result {
	t.Helper()
	proposal, err := proposeFixtureCommand(r, ctx, cmd)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case out := <-proposal.Done:
		if out.Err != nil || out.Result.Code != queue.CodeApplied {
			t.Fatal(out)
		}
		return out.Result
	case <-ctx.Done():
		t.Fatal(ctx.Err())
		return queue.Result{}
	}
}
func snapshotRunner(t *testing.T, ops snapshotBarrierOps, closeCauses ...error) (*Runner, context.Context) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	r, err := openAuthorizedOwnerFixture(t, Options{DataDir: t.TempDir(), Identity: runnerIdentity([]uint64{1}, 1), ManualTicks: true, Clock: &testMonoClock{}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		closeCtx, stop := context.WithTimeout(context.Background(), 15*time.Second)
		defer stop()
		err := r.Close(closeCtx)
		if len(closeCauses) == 0 {
			if err != nil {
				t.Error(err)
			}
		} else {
			for _, cause := range closeCauses {
				if !errors.Is(err, cause) {
					t.Error("关闭cause未保留", err, cause)
				}
			}
		}
	})
	if err := r.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	snapshotPublish(t, r, ctx, runnerPublish())
	if err := r.Read(ctx, func(queue.ReadView) error { r.snapshotOps = ops; return nil }); err != nil {
		t.Fatal(err)
	}
	return r, ctx
}

func snapshotRunnerWithBudget(t *testing.T, ops snapshotBarrierOps, budget *SnapshotBudget) (*Runner, context.Context) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	limits := PublicAdmissionLimits()
	r, err := openAuthorizedOwnerFixture(t, Options{DataDir: t.TempDir(), Identity: runnerIdentity([]uint64{1}, 1), ManualTicks: true, Clock: &testMonoClock{}, AdmissionLimits: &limits, SnapshotBudget: budget})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		closeCtx, stop := context.WithTimeout(context.Background(), 15*time.Second)
		defer stop()
		if err := r.Close(closeCtx); err != nil {
			t.Error(err)
		}
	})
	if err := r.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	snapshotPublish(t, r, ctx, runnerPublish())
	if err := r.Read(ctx, func(queue.ReadView) error { r.snapshotOps = ops; return nil }); err != nil {
		t.Fatal(err)
	}
	return r, ctx
}
func snapshotBigMetadata() queue.Command {
	cmd := runnerPublish()
	for _, key := range []string{"a", "b", "c", "d"} {
		cmd.Publish.Envelope.Metadata.Headers = append(cmd.Publish.Envelope.Metadata.Headers, queue.Header{Key: key, Value: strings.Repeat("v", 4095)})
	}
	return cmd
}
func snapshotReservePages(t *testing.T, r *Runner, ctx context.Context) {
	t.Helper()
	for i := 0; i < 16; i++ {
		id := snapshotPublish(t, r, ctx, snapshotBigMetadata()).EntryID
		claim := queue.Command{Kind: queue.CmdClaim, QueueUID: "q", PartitionUID: "p", EntryID: id,
			Claim: &queue.ClaimInput{ExpectedReadySequence: id.Position, TokenHash: queue.TokenHash{byte(i + 1)}, LeaseDuration: queue.DefaultTaskPolicy(1).LeaseDuration}}
		snapshotPublish(t, r, ctx, claim)
		ack := queue.Command{Kind: queue.CmdACK, QueueUID: "q", PartitionUID: "p", EntryID: id, ACK: &queue.ACKInput{TokenHash: queue.TokenHash{byte(i + 1)}}}
		snapshotPublish(t, r, ctx, ack)
	}
	prune := queue.Command{Kind: queue.CmdPruneTerminalReceipts, QueueUID: "q", PartitionUID: "p", Prune: &queue.PruneInput{Through: 16}}
	snapshotPublish(t, r, ctx, prune)
}
func snapshotGuardHeld(t *testing.T, r *Runner) {
	t.Helper()
	if d, err := storage.OpenDirectory(r.options.DataDir, r.identity); err == nil {
		_ = d.Close()
		t.Fatal("旧worker未退出即释放Directory")
	}
}

func TestSnapshotBarrierRF1Capture(t *testing.T) {
	r, ctx := snapshotRunner(t, snapshotBarrierOps{})
	snapshotReservePages(t, r, ctx)
	// 真正配置日志经过Ready/WAL/ApplyConfChange/State同序应用。
	if err := r.Read(ctx, func(queue.ReadView) error {
		return r.runtime.run(r.runtime.epoch(), func() error {
			return r.node.ProposeConfChange(raftpb.ConfChangeV2{Changes: []raftpb.ConfChangeSingle{{Type: raftpb.ConfChangeAddLearnerNode, NodeID: 2}}})
		})
	}); err != nil {
		t.Fatal(err)
	}
	before := r.Status()
	b, err := r.BeginSnapshotBuild(ctx, storage.DefaultStateSnapshotReadLimits())
	if err != nil || b == nil {
		t.Fatal("实际owner未捕获", b, err)
	}
	defer b.Close()
	info, err := b.Info()
	refs, refsErr := b.BodyRefs()
	term, termErr := r.memory.Term(info.State.Meta.AppliedIndex)
	if err != nil || refsErr != nil || termErr != nil || len(refs) != 1 || info.RunID != before.RunID || info.Epoch != before.Epoch || info.State.Meta.AppliedIndex != before.Applied || info.State.Meta.AppliedTerm != term || len(info.State.Meta.ConfState.Learners) != 1 || info.State.Meta.ConfState.Learners[0] != 2 {
		t.Fatal(info, refs, err, refsErr, termErr)
	}
	info.State.Meta.ConfState.Voters[0] = 999
	info.State.Meta.ConfState.Learners[0] = 999
	copyInfo, err := b.Info()
	if err != nil || copyInfo.State.Meta.ConfState.Voters[0] != 1 || copyInfo.State.Meta.ConfState.Learners[0] != 2 {
		t.Fatal(copyInfo, err)
	}
	old := refs[0]
	next := snapshotPublish(t, r, ctx, runnerPublish())
	fixed, err := b.BodyRefs()
	if err != nil || len(fixed) != 1 || fixed[0] != old {
		t.Fatal(fixed, err)
	}
	var newer storage.BodyRef
	if err := r.Read(ctx, func(queue.ReadView) error {
		return r.state.VisitTasks(func(task queue.TaskRecord, ref storage.BodyRef) error {
			if task.ID == next.EntryID {
				newer = ref
			}
			return nil
		})
	}); err != nil {
		t.Fatal(err)
	}
	if newer.SegmentID == old.SegmentID || newer.SegmentID == ([16]byte{}) {
		t.Fatal("Cut未导致下一新段", newer)
	}
	claim := queue.Command{Kind: queue.CmdClaim, QueueUID: "q", PartitionUID: "p", EntryID: old.EntryID, Claim: &queue.ClaimInput{ExpectedReadySequence: old.EntryID.Position, TokenHash: queue.TokenHash{99}, LeaseDuration: queue.DefaultTaskPolicy(1).LeaseDuration}}
	snapshotPublish(t, r, ctx, claim)
	snapshotPublish(t, r, ctx, queue.Command{Kind: queue.CmdACK, QueueUID: "q", PartitionUID: "p", EntryID: old.EntryID, ACK: &queue.ACKInput{TokenHash: queue.TokenHash{99}}})
	snapshotPublish(t, r, ctx, queue.Command{Kind: queue.CmdPruneTerminalReceipts, QueueUID: "q", PartitionUID: "p", Prune: &queue.PruneInput{ExpectedWatermark: 16, Through: 17}})
	view, err := r.catalog.View(old.SegmentID)
	if err != nil || view.References != 1 {
		t.Fatal("prune撤了旧build根", view, err)
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	view, err = r.catalog.View(old.SegmentID)
	if err != nil || view.References != 0 {
		t.Fatal(view, err)
	}
	if stats := r.catalog.Stats(); stats.Rebuilding || stats.Blocked || stats.Protections != 2 {
		t.Fatal(stats)
	}
	oldRun := r.Status().RunID
	if err := r.Close(ctx); err != nil {
		t.Fatal(err)
	}
	reopened, err := openAuthorizedOwnerFixture(t, Options{DataDir: r.options.DataDir, Identity: r.identity, ManualTicks: true, Clock: &testMonoClock{}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		if err := reopened.Close(closeCtx); err != nil {
			t.Error(err)
		}
	})
	fresh, err := reopened.BeginSnapshotBuild(ctx, storage.DefaultStateSnapshotReadLimits())
	if err != nil {
		t.Fatal(err)
	}
	defer fresh.Close()
	freshInfo, err := fresh.Info()
	if err != nil || freshInfo.RunID == oldRun {
		t.Fatal(freshInfo, err)
	}
	if _, err := b.Info(); err == nil {
		t.Fatal("旧Run句柄继续可用")
	}
}

func TestSnapshotBarrierRF3(t *testing.T) {
	h := newAuthorizedHarness(t, []uint64{1, 2, 3}, nil)
	defer h.close(t)
	leader := h.leader(t)
	proposal, err := proposeFixtureCommand(leader, h.ctx, runnerPublish())
	if err != nil {
		t.Fatal(err)
	}
	h.pump(t)
	out := snapshotRecv(t, proposal.Done)
	if out.Err != nil || out.Result.Code != queue.CodeApplied {
		t.Fatal(out)
	}
	for _, r := range h.nodes {
		b, err := r.BeginSnapshotBuild(h.ctx, storage.DefaultStateSnapshotReadLimits())
		if err != nil || b == nil {
			t.Fatal("副本不能捕获本地S", r.identity.ReplicaID, err)
		}
		defer b.Close()
		info, err := b.Info()
		refs, refsErr := b.BodyRefs()
		if err != nil || refsErr != nil || len(refs) != 1 || info.RunID != r.Status().RunID || info.State.Meta.AppliedIndex != r.Status().Applied || len(info.State.Meta.ConfState.Voters) != 3 {
			t.Fatal(info, refs, err, refsErr)
		}
		view, err := r.catalog.View(refs[0].SegmentID)
		if err != nil || view.References != 3 || r.catalog.Stats().Rebuilding {
			t.Fatal(view, err)
		}
	}
}

func TestSnapshotBarrierPinBeforeApply(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	r, ctx := snapshotRunner(t, snapshotBarrierOps{pin: func(c *storage.BodyCatalog) (storage.BodyProtection, error) {
		close(entered)
		<-release
		return c.PinAllBuild()
	}})
	t.Cleanup(unblock)
	snapshotReservePages(t, r, ctx)
	type answer struct {
		build *SnapshotBuild
		err   error
	}
	building, publishing := make(chan answer, 1), make(chan error, 1)
	go func() {
		b, err := r.BeginSnapshotBuild(ctx, storage.DefaultStateSnapshotReadLimits())
		building <- answer{b, err}
	}()
	snapshotRecv(t, entered)
	go func() {
		p, err := proposeFixtureCommand(r, ctx, runnerPublish())
		if err == nil {
			select {
			case out := <-p.Done:
				err = out.Err
				if err == nil && out.Result.Code != queue.CodeApplied {
					err = errors.New("屏障后的Publish未应用")
				}
			case <-ctx.Done():
				err = ctx.Err()
			}
		}
		publishing <- err
	}()
	snapshotPending(t, publishing)
	if snapshotRegistered(r) != 1 {
		t.Fatal("在建捕获未登记")
	}
	// pin窗口内短runtime gate仍能取得，不被native等待锁住。
	gate := make(chan error, 1)
	go func() { gate <- r.runtime.run(r.runtime.epoch(), func() error { return nil }) }()
	if err := snapshotRecv(t, gate); err != nil {
		t.Fatal(err)
	}
	unblock()
	got := snapshotRecv(t, building)
	if got.err != nil || got.build == nil {
		t.Fatal(got)
	}
	defer got.build.Close()
	if err := snapshotRecv(t, publishing); err != nil {
		t.Fatal(err)
	}
	refs, err := got.build.BodyRefs()
	if err != nil || len(refs) != 1 {
		t.Fatal("释放屏障前未固定旧S", refs, err)
	}
	view, err := r.catalog.View(refs[0].SegmentID)
	if err != nil || view.References != 2 {
		t.Fatal(view, err)
	}
}

func TestSnapshotBarrierCancelInNative(t *testing.T) {
	for _, pinWindow := range []bool{false, true} {
		t.Run(map[bool]string{false: "after-native-begin", true: "after-native-pin"}[pinWindow], func(t *testing.T) {
			entered, release := make(chan struct{}), make(chan struct{})
			var once sync.Once
			unblock := func() { once.Do(func() { close(release) }) }
			ops := snapshotBarrierOps{}
			if pinWindow {
				ops.pin = func(c *storage.BodyCatalog) (storage.BodyProtection, error) {
					pin, err := c.PinAllBuild()
					close(entered)
					<-release
					return pin, err
				}
			} else {
				ops.begin = func(s *storage.StateStore, l storage.StateSnapshotReadLimits) (*storage.StateSnapshotRead, error) {
					v, err := s.BeginSnapshotRead(l)
					close(entered)
					<-release
					return v, err
				}
			}
			r, parent := snapshotRunner(t, ops)
			t.Cleanup(unblock)
			ctx, cancel := context.WithCancel(parent)
			defer cancel()
			done := make(chan error, 1)
			go func() {
				b, err := r.BeginSnapshotBuild(ctx, storage.DefaultStateSnapshotReadLimits())
				if b != nil {
					_ = b.Close()
					done <- errors.New("取消后交付句柄")
					return
				}
				done <- err
			}()
			snapshotRecv(t, entered)
			cancel()
			if err := snapshotRecv(t, done); !errors.Is(err, context.Canceled) {
				t.Fatal(err)
			}
			if snapshotRegistered(r) != 1 {
				t.Fatal("native未返回就注销")
			}
			snapshotGuardHeld(t, r)
			unblock()
			snapshotWaitEmpty(t, r)
			if stats := r.catalog.Stats(); stats.Protections != 2 || stats.Blocked || !r.Status().Enabled {
				t.Fatal(stats, r.Status())
			}
			snapshotPublish(t, r, parent, runnerPublish())
		})
	}
}

func TestSnapshotBarrierLimitsAndArguments(t *testing.T) {
	t.Run("invalid", func(t *testing.T) {
		var cuts atomic.Int32
		r, ctx := snapshotRunner(t, snapshotBarrierOps{cut: func(b *storage.BodyStore) ([16]byte, error) { cuts.Add(1); return b.CutForSnapshot() }})
		for _, l := range []storage.StateSnapshotReadLimits{
			{},
			{MaxReferences: 1<<20 + 1, MaxRowBytes: 1 << 20, MaxScanBytes: 64 << 20},
			{MaxReferences: 1, MaxRowBytes: 8<<20 + 1, MaxScanBytes: 1 << 30},
			{MaxReferences: 1, MaxRowBytes: 1, MaxScanBytes: 1<<30 + 1},
		} {
			if b, err := r.BeginSnapshotBuild(ctx, l); b != nil || !errors.Is(err, ErrSnapshotBuildArgument) {
				t.Fatal(b, err)
			}
		}
		if b, err := r.BeginSnapshotBuild(nil, storage.DefaultStateSnapshotReadLimits()); b != nil || !errors.Is(err, ErrSnapshotBuildArgument) {
			t.Fatal(b, err)
		}
		if cuts.Load() != 0 || snapshotRegistered(r) != 0 {
			t.Fatal("非法参数进入Cut")
		}
	})
	t.Run("state-budget", func(t *testing.T) {
		r, ctx := snapshotRunner(t, snapshotBarrierOps{})
		l := storage.DefaultStateSnapshotReadLimits()
		l.MaxScanBytes = 1
		if b, err := r.BeginSnapshotBuild(ctx, l); b != nil || !errors.Is(err, storage.ErrStateSnapshotLimit) {
			t.Fatal(b, err)
		}
		snapshotWaitEmpty(t, r)
		if !r.Status().Enabled || r.catalog.Stats().Blocked {
			t.Fatal(r.Status(), r.catalog.Stats())
		}
		snapshotPublish(t, r, ctx, runnerPublish())
	})
	t.Run("pin-budget", func(t *testing.T) {
		r, ctx := snapshotRunner(t, snapshotBarrierOps{pin: func(*storage.BodyCatalog) (storage.BodyProtection, error) {
			return storage.BodyProtection{}, storage.ErrBodyCatalogLimit
		}})
		if b, err := r.BeginSnapshotBuild(ctx, storage.DefaultStateSnapshotReadLimits()); b != nil || !errors.Is(err, storage.ErrBodyCatalogLimit) {
			t.Fatal(b, err)
		}
		snapshotWaitEmpty(t, r)
		if !r.Status().Enabled || r.catalog.Stats().Blocked || r.catalog.Stats().Protections != 2 {
			t.Fatal(r.Status(), r.catalog.Stats())
		}
		snapshotPublish(t, r, ctx, runnerPublish())
	})
	t.Run("four-real-views", func(t *testing.T) {
		r, ctx := snapshotRunner(t, snapshotBarrierOps{})
		var builds []*SnapshotBuild
		t.Cleanup(func() {
			for _, b := range builds {
				if err := b.Close(); err != nil {
					t.Error(err)
				}
			}
		})
		for i := 0; i < 4; i++ {
			b, err := r.BeginSnapshotBuild(ctx, storage.DefaultStateSnapshotReadLimits())
			if err != nil {
				t.Fatal(err)
			}
			builds = append(builds, b)
		}
		if b, err := r.BeginSnapshotBuild(ctx, storage.DefaultStateSnapshotReadLimits()); b != nil || !errors.Is(err, ErrSnapshotBuildLimit) {
			t.Fatal(b, err)
		}
		if snapshotRegistered(r) != 4 || r.catalog.Stats().Protections != 6 {
			t.Fatal(r.catalog.Stats())
		}
	})
}

func TestSnapshotBuildSharedBudgetTracksRealReadViewThroughCancelAndClose(t *testing.T) {
	budget := NewSnapshotBudget()
	closeEntered, allowReadClose := make(chan struct{}), make(chan struct{})
	var unblockOnce sync.Once
	unblock := func() { unblockOnce.Do(func() { close(allowReadClose) }) }
	defer unblock()
	ops := snapshotBarrierOps{closeRead: func(v *storage.StateSnapshotRead) error {
		close(closeEntered)
		<-allowReadClose
		return v.Close()
	}}
	r1, ctx1 := snapshotRunnerWithBudget(t, ops, budget)
	r2, ctx2 := snapshotRunnerWithBudget(t, snapshotBarrierOps{}, budget)
	r3, ctx3 := snapshotRunnerWithBudget(t, snapshotBarrierOps{}, budget)

	buildCtx, cancelBuild := context.WithCancel(ctx1)
	b1, err := r1.BeginSnapshotBuild(buildCtx, storage.DefaultStateSnapshotReadLimits())
	if err != nil {
		cancelBuild()
		t.Fatal(err)
	}
	t.Cleanup(func() { unblock(); _ = b1.Close() })
	b2, err := r2.BeginSnapshotBuild(ctx2, storage.DefaultStateSnapshotReadLimits())
	if err != nil {
		cancelBuild()
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = b2.Close() })
	if b1.view == nil || b2.view == nil {
		t.Fatal("预算槽未对应真实StateSnapshotRead事务")
	}
	if got := budget.InFlight(); got != 2 {
		t.Errorf("两个真实read view应占满共享快照预算，got=%d", got)
	}
	if extra, err := r3.BeginSnapshotBuild(ctx3, storage.DefaultStateSnapshotReadLimits()); extra != nil || !errors.Is(err, ErrSnapshotBuildLimit) {
		if extra != nil {
			_ = extra.Close()
		}
		t.Errorf("第三个分区不应超出节点read-view预算：build=%v err=%v", extra, err)
	}

	// 取消触发的Close卡在真实read view的Close接缝前；槽位必须持续占用。
	cancelBuild()
	snapshotRecv(t, closeEntered)
	if got := budget.InFlight(); got != 2 {
		t.Errorf("read view尚未实际关闭时取消不能归还共享槽，got=%d", got)
	}
	if extra, err := r3.BeginSnapshotBuild(ctx3, storage.DefaultStateSnapshotReadLimits()); extra != nil || !errors.Is(err, ErrSnapshotBuildLimit) {
		if extra != nil {
			_ = extra.Close()
		}
		t.Errorf("取消但read view仍存活时第三个分区不应获配额：build=%v err=%v", extra, err)
	}
	unblock()
	snapshotRecv(t, b1.done)
	if got := budget.InFlight(); got != 1 {
		t.Errorf("实际关闭第一个read view后仅应释放一个槽，got=%d", got)
	}
	if err := b2.Close(); err != nil {
		t.Errorf("关闭第二个真实read view：%v", err)
	}
	if got := budget.InFlight(); got != 0 {
		t.Errorf("所有read view退出后共享额度应归零，got=%d", got)
	}
	last, err := r3.BeginSnapshotBuild(ctx3, storage.DefaultStateSnapshotReadLimits())
	if err != nil {
		t.Fatal("额度在read view退出后未释放", err)
	}
	if err := last.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestSnapshotBarrierPreGenesisAndScope(t *testing.T) {
	t.Run("pre-genesis", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		r, err := openFreshAuthorizedOwnerFixture(t, Options{DataDir: t.TempDir(), Identity: runnerIdentity([]uint64{1}, 1), ManualTicks: true, Clock: &testMonoClock{}})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			closeCtx, stop := context.WithTimeout(context.Background(), 15*time.Second)
			defer stop()
			if err := r.Close(closeCtx); err != nil {
				t.Error(err)
			}
		})
		if b, err := r.BeginSnapshotBuild(ctx, storage.DefaultStateSnapshotReadLimits()); b != nil || !errors.Is(err, ErrNotReady) {
			t.Fatal(b, err)
		}
		snapshotWaitEmpty(t, r)
		if !r.Status().Enabled || r.catalog.Stats().Blocked {
			t.Fatal(r.Status())
		}
		if err := r.Campaign(ctx); err != nil {
			t.Fatal(err)
		}
		if err := installFixtureOwnerCapability(ctx, r); err != nil {
			t.Fatal(err)
		}
		snapshotPublish(t, r, ctx, runnerPublish())
	})
	t.Run("full-scope", func(t *testing.T) {
		identity := runnerIdentity([]uint64{1}, 1)
		identity.Scope.QueueUID = "foreign-q"
		foreign, err := storage.OpenFreshState(filepath.Join(t.TempDir(), "foreign.db"), identity, nil)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := foreign.Close(); err != nil {
				t.Error(err)
			}
		})
		r, ctx := snapshotRunner(t, snapshotBarrierOps{begin: func(_ *storage.StateStore, l storage.StateSnapshotReadLimits) (*storage.StateSnapshotRead, error) {
			return foreign.BeginSnapshotRead(l)
		}})
		b, err := r.BeginSnapshotBuild(ctx, storage.DefaultStateSnapshotReadLimits())
		var fault *storage.Fault
		if b != nil || !errors.As(err, &fault) || fault.Code != storage.FaultCorrupt || r.Status().Enabled || !r.catalog.Stats().Blocked {
			t.Fatal(b, err, r.Status())
		}
		snapshotWaitEmpty(t, r)
	})
}

func TestSnapshotBarrierStopWaitsNative(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	r, parent := snapshotRunner(t, snapshotBarrierOps{begin: func(s *storage.StateStore, l storage.StateSnapshotReadLimits) (*storage.StateSnapshotRead, error) {
		v, err := s.BeginSnapshotRead(l)
		close(entered)
		<-release
		return v, err
	}})
	t.Cleanup(unblock)
	done := make(chan error, 1)
	go func() {
		b, err := r.BeginSnapshotBuild(parent, storage.DefaultStateSnapshotReadLimits())
		if b != nil {
			_ = b.Close()
			err = errors.Join(err, errors.New("停用后交付build"))
		}
		done <- err
	}()
	snapshotRecv(t, entered)
	old := r.Status().Epoch
	short, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := r.Close(short); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("native未退出就关闭成功", err)
	}
	if r.Status().Enabled || r.Status().Epoch == old || snapshotRegistered(r) != 1 {
		t.Fatal(r.Status())
	}
	snapshotGuardHeld(t, r)
	unblock()
	if err := snapshotRecv(t, done); !errors.Is(err, ErrStopped) && !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if err := r.Close(parent); err != nil {
		t.Fatal(err)
	}
	if snapshotRegistered(r) != 0 || r.catalog.Stats().Protections != 2 {
		t.Fatal(r.catalog.Stats())
	}
	d, err := storage.OpenDirectory(r.options.DataDir, r.identity)
	if err != nil {
		t.Fatal("native退出后仍无关闭确认", err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestSnapshotBarrierStopDiscardsScan(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	r, parent := snapshotRunner(t, snapshotBarrierOps{refs: func(v *storage.StateSnapshotRead) ([]storage.BodyRef, error) {
		close(entered)
		<-release
		return v.BodyRefs()
	}})
	t.Cleanup(unblock)
	b, err := r.BeginSnapshotBuild(parent, storage.DefaultStateSnapshotReadLimits())
	if err != nil {
		t.Fatal(err)
	}
	type answer struct {
		refs []storage.BodyRef
		err  error
	}
	done := make(chan answer, 1)
	go func() { refs, err := b.BodyRefs(); done <- answer{refs, err} }()
	snapshotRecv(t, entered)
	short, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := r.Close(short); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	snapshotGuardHeld(t, r)
	if r.catalog.Stats().Protections != 3 {
		t.Fatal("扫描未退出就撤pin")
	}
	unblock()
	got := snapshotRecv(t, done)
	if got.refs != nil || got.err == nil {
		t.Fatal("停用后泄露扫描", got)
	}
	if err := r.Close(parent); err != nil {
		t.Fatal(err)
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestSnapshotBarrierCloseErrorKeepsGuard(t *testing.T) {
	causeA, causeB := errors.New("nativeRollback后测试错A"), errors.New("nativeRollback后测试错B")
	r, ctx := snapshotRunner(t, snapshotBarrierOps{closeRead: func(v *storage.StateSnapshotRead) error { return errors.Join(v.Close(), causeA, causeB) }}, causeA, causeB)
	b, err := r.BeginSnapshotBuild(ctx, storage.DefaultStateSnapshotReadLimits())
	if err != nil {
		t.Fatal(err)
	}
	refs, err := b.BodyRefs()
	if err != nil || len(refs) != 1 {
		t.Fatal(refs, err)
	}
	closeErr := b.Close()
	if !errors.Is(closeErr, causeA) || !errors.Is(closeErr, causeB) || b.Close() != closeErr {
		t.Fatal(closeErr)
	}
	runnerErr := r.Close(ctx)
	if !errors.Is(runnerErr, causeA) || !errors.Is(runnerErr, causeB) || r.Close(ctx) != runnerErr {
		t.Fatal(runnerErr)
	}
	view, err := r.catalog.View(refs[0].SegmentID)
	if err != nil || view.References != 3 || !r.catalog.Stats().Blocked || r.Status().Enabled {
		t.Fatal(view, err, r.Status())
	}
	snapshotGuardHeld(t, r)
	// 本例已执行真实Rollback，原资源Close已退出；只释放本例自有guard供TempDir清理。
	t.Cleanup(func() {
		if err := r.directory.Close(); err != nil {
			t.Error(err)
		}
	})
}

func TestSnapshotBarrierReplyCancelCompetition(t *testing.T) {
	r, parent := snapshotRunner(t, snapshotBarrierOps{})
	for i := 0; i < 32; i++ {
		ctx, cancel := context.WithCancel(parent)
		go func() { runtime.Gosched(); cancel() }()
		b, err := r.BeginSnapshotBuild(ctx, storage.DefaultStateSnapshotReadLimits())
		cancel()
		if b != nil {
			if err != nil {
				t.Fatal("同时交付句柄和error", err)
			}
			if err := b.Close(); err != nil {
				t.Fatal(err)
			}
		} else if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		snapshotWaitEmpty(t, r)
	}
	if !r.Status().Enabled || r.catalog.Stats().Protections != 2 {
		t.Fatal(r.Status(), r.catalog.Stats())
	}
}

func TestSnapshotBarrierRealGrowthCloseOutsideOwner(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var beforeCommit atomic.Uint64
	r, err := openAuthorizedOwnerFixture(t, Options{DataDir: t.TempDir(), Identity: runnerIdentity([]uint64{1}, 1), ManualTicks: true, Clock: &testMonoClock{}, Hook: func(p storage.Point) error {
		if p == storage.BeforeDBCommit {
			beforeCommit.Add(1)
		}
		return nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		closeCtx, stop := context.WithTimeout(context.Background(), 15*time.Second)
		defer stop()
		if err := r.Close(closeCtx); err != nil {
			t.Error(err)
		}
	})
	if err := r.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	snapshotPublish(t, r, ctx, runnerPublish())
	physical, err := os.Stat(filepath.Join(r.directory.RunDir(), "state.db"))
	if err != nil || physical.Size() > 1<<20 {
		t.Fatal("新DB增长夹具不符合映射边界", physical, err)
	}
	b, err := r.BeginSnapshotBuild(ctx, storage.DefaultStateSnapshotReadLimits())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := b.Close(); err != nil {
			t.Error(err)
		}
	})
	baseline := beforeCommit.Load()
	results, finished := make(chan error, 128), make(chan struct{})
	var stop atomic.Bool
	go func() {
		defer close(finished)
		for i := 0; i < 128; i++ {
			cmd := snapshotBigMetadata()
			cmd.Publish.Envelope.Metadata.MessageID = fmt.Sprintf("growth-%d", i)
			proposal, err := proposeFixtureCommand(r, ctx, cmd)
			if err == nil {
				select {
				case out := <-proposal.Done:
					err = out.Err
					if err == nil && out.Result.Code != queue.CodeApplied {
						err = errors.New("增长Publish未实际应用")
					}
				case <-ctx.Done():
					err = ctx.Err()
				}
			}
			results <- err
			if err != nil || stop.Load() {
				return
			}
		}
	}()
	completed := uint64(0)
	blocked := false
	deadline := time.After(10 * time.Second)
	for !blocked {
		select {
		case err := <-results:
			if err != nil {
				t.Fatal(err)
			}
			completed++
			if completed == 128 {
				t.Fatal("超过原映射的数据增长仍未产生读写等待")
			}
		case <-time.After(100 * time.Millisecond):
			if beforeCommit.Load() <= baseline+completed || r.runtime.progress.Load().pending == 0 {
				continue
			}
			// 时间窗口只触发观察；同一owner调用栈实际停在mmap才确认这条回归条件。
			stack := make([]byte, 1<<20)
			n := runtime.Stack(stack, true)
			if n == len(stack) {
				t.Fatal("goroutine栈预算不足，不能证明remap窗口")
			}
			for _, goroutine := range strings.Split(string(stack[:n]), "\n\n") {
				if strings.Contains(goroutine, "go.etcd.io/bbolt.(*DB).mmap(") && strings.Contains(goroutine, "github.com/dong123444/RivetMQ/internal/partition.(*Runner).drainReady(") {
					blocked = true
					break
				}
			}
		case <-deadline:
			t.Fatal("未进入真实增长Apply")
		}
	}
	refs, err := b.BodyRefs()
	if err != nil || len(refs) != 1 {
		t.Fatal(refs, err)
	}
	stop.Store(true)
	// 若Close排入owner队列，正在Update的owner无法处理它，下面会超时。
	closeDone := make(chan error, 1)
	go func() { closeDone <- b.Close() }()
	if err := snapshotRecv(t, closeDone); err != nil {
		t.Fatal(err)
	}
	if err := snapshotRecv(t, results); err != nil {
		t.Fatal("关固定读后writer未继续", err)
	}
	snapshotRecv(t, finished)
	if !r.Status().Enabled {
		t.Fatal(r.Status())
	}
}
