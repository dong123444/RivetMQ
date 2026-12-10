package partition

import (
	"context"
	"errors"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/storage"
	"go.etcd.io/raft/v3/raftpb"
)

func snapshotRecv[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case value := <-ch:
		return value
	case <-time.After(5 * time.Second):
		t.Fatal("等待快照阶段超时")
		var zero T
		return zero
	}
}
func snapshotPending[T any](t *testing.T, ch <-chan T) {
	t.Helper()
	select {
	case value := <-ch:
		t.Fatal("资源未确认退出即返回", value)
	case <-time.After(30 * time.Millisecond):
	}
}
func snapshotRegistered(r *Runner) int {
	r.snapshots.mu.Lock()
	defer r.snapshots.mu.Unlock()
	return len(r.snapshots.builds)
}
func snapshotWaitEmpty(t *testing.T, r *Runner) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if snapshotRegistered(r) == 0 {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("构建槽未退出")
}
func snapshotBuildFixture(t *testing.T, ops snapshotBarrierOps, contexts ...func(context.Context) context.Context) (*Runner, *SnapshotBuild, storage.BodyRef) {
	t.Helper()
	id := runnerIdentity([]uint64{1, 2, 3}, 1)
	root := t.TempDir()
	stores, err := storage.OpenFreshCatalogStores(filepath.Join(root, "state.db"), filepath.Join(root, "body"), id, storage.DefaultBodyCatalogLimits(), nil)
	if err != nil {
		if stores.State != nil {
			_ = stores.State.Close()
		}
		if stores.Body != nil {
			_ = stores.Body.Close()
		}
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := stores.State.Close(); err != nil {
			t.Error(err)
		}
		if err := stores.Body.Close(); err != nil {
			t.Error(err)
		}
	})
	if err := stores.State.ApplyGenesis(raftpb.Entry{Index: 1, Term: 1}, logcodec.Genesis{Scope: id.Scope, InitialPeers: id.InitialPeers}); err != nil {
		t.Fatal(err)
	}
	// 单元夹具以真实State API保存合法joint集合；RawNode配置来源由Task B另验证。
	conf := raftpb.ConfState{Voters: []uint64{1, 2, 4}, VotersOutgoing: []uint64{1, 2, 3}, Learners: []uint64{5}, LearnersNext: []uint64{3}}
	if err := stores.State.ApplyConfState(raftpb.Entry{Index: 2, Term: 1, Type: raftpb.EntryConfChangeV2}, conf); err != nil {
		t.Fatal(err)
	}
	source := installPartitionTestCapability(t, stores.State, id, 3)
	result, err := stores.State.ApplyCommand(raftpb.Entry{Index: 4, Term: 1}, runnerPublish(), stores.Body, source)
	if err != nil || result.Result.Code != "APPLIED" {
		t.Fatal(result, err)
	}
	if _, err := stores.Body.CutForSnapshot(); err != nil {
		t.Fatal(err)
	}
	read, err := stores.State.BeginSnapshotRead(storage.DefaultStateSnapshotReadLimits())
	if err != nil {
		t.Fatal(err)
	}
	pin, err := stores.Catalog.PinAllBuild()
	if err != nil {
		_ = read.Close()
		t.Fatal(err)
	}
	info, err := read.Info()
	refs, refsErr := read.BodyRefs()
	if err != nil || refsErr != nil || len(refs) != 1 {
		_ = read.Close()
		_ = stores.Catalog.Release(pin)
		t.Fatal(info, refs, err, refsErr)
	}
	r := &Runner{identity: id, state: stores.State, body: stores.Body, catalog: stores.Catalog,
		runtime: newRuntimeGuard(&testMonoClock{}, time.Second), snapshots: newSnapshotRegistry(), snapshotOps: ops}
	ctx, cancel := context.WithCancel(context.Background())
	if len(contexts) > 0 {
		ctx = contexts[0](ctx)
	}
	b, err := r.reserveSnapshot(&snapshotAttempt{ctx: ctx, cancel: cancel, limits: storage.DefaultStateSnapshotReadLimits()}, r.runtime.epoch())
	if err != nil {
		cancel()
		_ = read.Close()
		_ = stores.Catalog.Release(pin)
		t.Fatal(err)
	}
	b.mu.Lock()
	b.view, b.pin, b.pinned, b.ready = read, pin, true, true
	b.info = SnapshotBuildInfo{RunID: [16]byte{1}, Epoch: b.epoch, State: info}
	b.mu.Unlock()
	t.Cleanup(func() {
		cancel()
		_ = b.Close()
		// 原始对象由fixture保留，初次stub red也不遗留真实事务。
		_ = read.Close()
		_ = stores.Catalog.Release(pin)
		r.snapshots.watchers.Wait()
	})
	return r, b, refs[0]
}

func TestSnapshotBuildStopSignal(t *testing.T) {
	for _, watchdog := range []bool{false, true} {
		t.Run(map[bool]string{false: "disable", true: "watchdog"}[watchdog], func(t *testing.T) {
			clock := &testMonoClock{}
			g := newRuntimeGuard(clock, time.Second)
			select {
			case <-g.stopped:
				t.Fatal("idle已通知停用")
			default:
			}
			epoch := g.epoch()
			if watchdog {
				g.pending(1)
				clock.tick.Store(int64(time.Second))
				g.check()
			} else {
				g.disable(storage.FaultStopped)
			}
			select {
			case <-g.stopped:
			default:
				t.Fatal("已停用却未通知独立清理")
			}
			g.check()
			g.disable(storage.FaultIO)
			if g.epoch() != epoch+1 {
				t.Fatal("重复停用改变epoch", g.epoch())
			}
		})
	}
}

func TestSnapshotBuildCloseRetainsPinUntilRollback(t *testing.T) {
	for _, fail := range []bool{false, true} {
		t.Run(map[bool]string{false: "success", true: "unknown"}[fail], func(t *testing.T) {
			entered, release := make(chan struct{}), make(chan struct{})
			var once sync.Once
			unblock := func() { once.Do(func() { close(release) }) }
			causeA, causeB := errors.New("真实Rollback后人为错A"), errors.New("真实Rollback后人为错B")
			r, b, ref := snapshotBuildFixture(t, snapshotBarrierOps{closeRead: func(v *storage.StateSnapshotRead) error {
				err := v.Close()
				close(entered)
				<-release
				if fail {
					return errors.Join(err, causeA, causeB)
				}
				return err
			}})
			t.Cleanup(unblock)
			first, second := make(chan error, 1), make(chan error, 1)
			go func() { first <- b.Close() }()
			// 壳会直接返回，不能以等待超时冒充第一条行为断言。
			select {
			case err := <-first:
				t.Fatal("未调用真实Rollback便返回", err)
			case <-entered:
			case <-time.After(5 * time.Second):
				t.Fatal("未进入真实Rollback")
			}
			go func() { second <- b.Close() }()
			snapshotPending(t, first)
			snapshotPending(t, second)
			view, err := r.catalog.View(ref.SegmentID)
			if err != nil || view.References != 3 || snapshotRegistered(r) != 1 {
				t.Fatal(view, err)
			}
			unblock()
			firstErr, secondErr := snapshotRecv(t, first), snapshotRecv(t, second)
			if firstErr != secondErr || b.Close() != firstErr {
				t.Fatal("Close结果不稳定", firstErr, secondErr)
			}
			view, err = r.catalog.View(ref.SegmentID)
			if fail {
				if !errors.Is(firstErr, causeA) || !errors.Is(firstErr, causeB) || err != nil || view.References != 3 || !r.catalog.Stats().Blocked || r.runtime.enabled.Load() {
					t.Fatal(firstErr, view, err)
				}
				if !errors.Is(r.snapshotCloseError(), causeA) || !errors.Is(r.snapshotCloseError(), causeB) {
					t.Fatal(r.snapshotCloseError())
				}
			} else if firstErr != nil || err != nil || view.References != 2 {
				t.Fatal(firstErr, view, err)
			}
			if _, err := b.Info(); !errors.Is(err, ErrSnapshotBuildState) {
				t.Fatal(err)
			}
		})
	}
}

func TestSnapshotBuildCloneAndEpoch(t *testing.T) {
	r, b, _ := snapshotBuildFixture(t, snapshotBarrierOps{})
	first, err := b.Info()
	if err != nil {
		t.Fatal(err)
	}
	first.State.Meta.ConfState.Voters[0] = 999
	first.State.Meta.ConfState.VotersOutgoing[0] = 999
	first.State.Meta.ConfState.Learners[0] = 999
	first.State.Meta.ConfState.LearnersNext[0] = 999
	next, err := b.Info()
	if err != nil || next.State.Meta.ConfState.Voters[0] != 1 || next.State.Meta.ConfState.VotersOutgoing[0] != 1 || next.State.Meta.ConfState.Learners[0] != 5 || next.State.Meta.ConfState.LearnersNext[0] != 3 {
		t.Fatal(next, err)
	}
	if refs, err := b.BodyRefs(); err != nil || len(refs) != 1 {
		t.Fatal(refs, err)
	}
	r.runtime.disable(storage.FaultStopped)
	if info, err := b.Info(); err == nil || info.Epoch != 0 {
		t.Fatal("停用后释放info", info, err)
	}
	if refs, err := b.BodyRefs(); err == nil || refs != nil {
		t.Fatal("停用后释放refs", refs, err)
	}
}

// 只观察真实ctx.Err的调用窗口，不伪造取消结果。
type snapshotErrObserver struct {
	context.Context
	armed   atomic.Bool
	checked chan struct{}
}

func (c *snapshotErrObserver) Err() error {
	err := c.Context.Err()
	if c.armed.Swap(false) {
		close(c.checked)
	}
	return err
}

func TestSnapshotBuildCancelAtReturnGate(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	var observed *snapshotErrObserver
	r, b, _ := snapshotBuildFixture(t, snapshotBarrierOps{refs: func(v *storage.StateSnapshotRead) ([]storage.BodyRef, error) {
		refs, err := v.BodyRefs()
		close(entered)
		<-release
		return refs, err
	}}, func(ctx context.Context) context.Context {
		observed = &snapshotErrObserver{Context: ctx, checked: make(chan struct{})}
		return observed
	})
	t.Cleanup(unblock)
	type answer struct {
		refs []storage.BodyRef
		err  error
	}
	done := make(chan answer, 1)
	go func() { refs, err := b.BodyRefs(); done <- answer{refs, err} }()
	snapshotRecv(t, entered)
	r.runtime.gate.Lock()
	var unlockOnce sync.Once
	unlock := func() { unlockOnce.Do(func() { r.runtime.gate.Unlock() }) }
	t.Cleanup(unlock)
	observed.armed.Store(true)
	unblock()
	// 最后一次gate外Err已取得nil，但gate仍由本测试持有；随后真实取消。
	snapshotRecv(t, observed.checked)
	b.cancel()
	unlock()
	got := snapshotRecv(t, done)
	if got.refs != nil || !errors.Is(got.err, context.Canceled) {
		t.Fatal("进入最终gate前已取消仍交付内容", got)
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestSnapshotBuildFourSlotsAndCancel(t *testing.T) {
	r, _, _ := snapshotBuildFixture(t, snapshotBarrierOps{})
	for i := 0; i < 3; i++ {
		ctx, cancel := context.WithCancel(context.Background())
		b, err := r.reserveSnapshot(&snapshotAttempt{ctx: ctx, cancel: cancel}, r.runtime.epoch())
		if err != nil {
			cancel()
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = b.Close() })
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if b, err := r.reserveSnapshot(&snapshotAttempt{ctx: ctx, cancel: cancel}, r.runtime.epoch()); b != nil || !errors.Is(err, ErrSnapshotBuildLimit) {
		t.Fatal(b, err)
	}
	if snapshotRegistered(r) != 4 {
		t.Fatal(snapshotRegistered(r))
	}
	r.runtime.disable(storage.FaultStopped)
	snapshotWaitEmpty(t, r)
}

func TestSnapshotBuildScanCloseRace(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	var rolled atomic.Bool
	r, b, ref := snapshotBuildFixture(t, snapshotBarrierOps{
		refs: func(v *storage.StateSnapshotRead) ([]storage.BodyRef, error) {
			close(entered)
			<-release
			return v.BodyRefs()
		},
		closeRead: func(v *storage.StateSnapshotRead) error { err := v.Close(); rolled.Store(true); return err },
	})
	t.Cleanup(unblock)
	type answer struct {
		refs []storage.BodyRef
		err  error
	}
	scanning, closing := make(chan answer, 1), make(chan error, 1)
	go func() { refs, err := b.BodyRefs(); scanning <- answer{refs, err} }()
	snapshotRecv(t, entered)
	go func() { closing <- b.Close() }()
	snapshotPending(t, closing)
	if rolled.Load() {
		t.Fatal("扫描未停就Rollback")
	}
	view, _ := r.catalog.View(ref.SegmentID)
	if view.References != 3 {
		t.Fatal(view)
	}
	unblock()
	got := snapshotRecv(t, scanning)
	if got.refs != nil || !errors.Is(got.err, context.Canceled) {
		t.Fatal("取消后泄露迟到扫描", got)
	}
	if err := snapshotRecv(t, closing); err != nil {
		t.Fatal(err)
	}
	view, _ = r.catalog.View(ref.SegmentID)
	if !rolled.Load() || view.References != 2 {
		t.Fatal(view)
	}
}
