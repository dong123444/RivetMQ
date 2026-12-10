package partition

import (
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

type testMonoClock struct{ tick atomic.Int64 }

func (c *testMonoClock) Now() time.Duration { return time.Duration(c.tick.Load()) }
func TestWatchdogIdleThenStallFencesEpoch(t *testing.T) {
	clock := &testMonoClock{}
	g := newRuntimeGuard(clock, 2*time.Second)
	epoch := g.epoch()
	clock.tick.Store(int64(time.Hour))
	g.check()
	if err := g.run(epoch, func() error { return nil }); err != nil {
		t.Fatal("idle被停用", err)
	}
	g.pending(1)
	clock.tick.Store(int64(time.Hour + 2*time.Second))
	g.check()
	called := false
	if err := g.run(epoch, func() error { called = true; return nil }); !errors.Is(err, ErrStopped) || called || epoch == g.epoch() {
		t.Fatalf("旧epoch仍有资格: %v %v", err, called)
	}
	g.check()
	if g.epoch() != epoch+1 {
		t.Fatal("停用重复增加epoch")
	}
}
func TestWatchdogOnlyActualProgressRenewsDeadline(t *testing.T) {
	c := &testMonoClock{}
	g := newRuntimeGuard(c, time.Second)
	g.pending(2)
	c.tick.Store(int64(900 * time.Millisecond))
	g.applied(1)
	c.tick.Store(int64(1500 * time.Millisecond))
	g.check()
	if !g.enabled.Load() {
		t.Fatal("真实进度没有续期")
	}
	g.pending(1)
	c.tick.Store(int64(1900 * time.Millisecond))
	g.check()
	if g.enabled.Load() {
		t.Fatal("pending数量变化被当成进度")
	}
}

func TestSnapshotWatchdogOverlappingOperationRemainsMonitored(t *testing.T) {
	clock := &testMonoClock{}
	g := newRuntimeGuard(clock, time.Second)
	epoch := g.epoch()
	if err := errors.Join(g.snapshotBegin(epoch), g.snapshotBegin(epoch), g.snapshotProgress(epoch), g.snapshotDone(epoch)); err != nil {
		t.Fatal(err)
	}
	clock.tick.Store(int64(2 * time.Second))
	g.check()
	if g.enabled.Load() {
		t.Fatal("一个快照退出清掉了另一个仍等待真实I/O的watchdog资格")
	}
}

func TestSnapshotWatchdogAllOperationsExitAllowsIdle(t *testing.T) {
	clock := &testMonoClock{}
	g := newRuntimeGuard(clock, time.Second)
	epoch := g.epoch()
	if err := errors.Join(g.snapshotBegin(epoch), g.snapshotBegin(epoch), g.snapshotProgress(epoch), g.snapshotDone(epoch), g.snapshotDone(epoch)); err != nil {
		t.Fatal(err)
	}
	clock.tick.Store(int64(time.Hour))
	g.check()
	if !g.enabled.Load() {
		t.Fatal("所有快照真正退出后空闲副本仍被watchdog停用")
	}
}

func TestSnapshotWatchdogEpochAdvanceDiscardsOldScopes(t *testing.T) {
	clock := &testMonoClock{}
	g := newRuntimeGuard(clock, time.Second)
	epoch := g.epoch()
	if err := errors.Join(g.snapshotBegin(epoch), g.snapshotProgress(epoch)); err != nil {
		t.Fatal(err)
	}
	next, err := g.advance(epoch)
	if err != nil || next != epoch+1 {
		t.Fatal(next, err)
	}
	if err = g.snapshotDone(epoch); !errors.Is(err, ErrStopped) {
		t.Fatal("旧scope退出未受epoch围栏", err)
	}
	clock.tick.Store(int64(time.Hour))
	g.check()
	if !g.enabled.Load() {
		t.Fatal("旧epoch的快照scope继续监控了新epoch空闲状态")
	}
}

func TestSnapshotWatchdogMonitorsBeforeFirstNativeProgress(t *testing.T) {
	clock := &testMonoClock{}
	g := newRuntimeGuard(clock, time.Second)
	if err := g.snapshotBegin(g.epoch()); err != nil {
		t.Fatal(err)
	}
	clock.tick.Store(int64(time.Second))
	g.check()
	if g.enabled.Load() {
		t.Fatal("首次native调用尚无进度时未受watchdog监控")
	}
}
