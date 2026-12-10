package partition

import (
	"errors"
	"github.com/dong123444/RivetMQ/internal/storage"
	"sync"
	"sync/atomic"
	"time"
)

type MonoClock interface{ Now() time.Duration }
type defaultClock struct{ start time.Time }

func (c *defaultClock) Now() time.Duration { return time.Since(c.start) }

var ErrStopped = errors.New("当前运行已停用")

type progressSnapshot struct {
	pending, index uint64
	snapshot       uint64
	lastProgress   time.Duration
}
type runtimeGuard struct {
	clock      MonoClock
	stallLimit time.Duration
	gate       sync.Mutex
	stopped    chan struct{}
	enabled    atomic.Bool
	version    atomic.Uint64
	fault      atomic.Pointer[storage.FaultCode]
	progress   atomic.Pointer[progressSnapshot]
}

func newRuntimeGuard(clock MonoClock, stallLimit time.Duration) *runtimeGuard {
	g := &runtimeGuard{clock: clock, stallLimit: stallLimit, stopped: make(chan struct{})}
	g.enabled.Store(true)
	g.version.Store(1)
	g.progress.Store(&progressSnapshot{lastProgress: clock.Now()})
	return g
}
func (g *runtimeGuard) epoch() uint64 { return g.version.Load() }
func (g *runtimeGuard) advance(epoch uint64) (uint64, error) {
	g.gate.Lock()
	defer g.gate.Unlock()
	if !g.enabled.Load() || epoch != g.version.Load() {
		return 0, ErrStopped
	}
	nextEpoch := g.version.Add(1)
	for {
		old := g.progress.Load()
		next := *old
		next.snapshot = 0
		next.lastProgress = g.clock.Now()
		if g.progress.CompareAndSwap(old, &next) {
			return nextEpoch, nil
		}
	}
}
func (g *runtimeGuard) run(epoch uint64, fn func() error) error {
	g.gate.Lock()
	defer g.gate.Unlock()
	if !g.enabled.Load() || epoch != g.version.Load() {
		return ErrStopped
	}
	return fn()
}
func (g *runtimeGuard) disable(code storage.FaultCode) {
	g.gate.Lock()
	defer g.gate.Unlock()
	if !g.enabled.Swap(false) {
		return
	}
	g.fault.Store(&code)
	g.version.Add(1)
	close(g.stopped)
}
func (g *runtimeGuard) pending(count uint64) {
	for {
		old := g.progress.Load()
		next := *old
		if old.pending == 0 && count > 0 {
			next.lastProgress = g.clock.Now()
		}
		next.pending = count
		if g.progress.CompareAndSwap(old, &next) {
			return
		}
	}
}
func (g *runtimeGuard) applied(index uint64) {
	for {
		old := g.progress.Load()
		if index <= old.index {
			return
		}
		next := *old
		next.index = index
		next.lastProgress = g.clock.Now()
		if g.progress.CompareAndSwap(old, &next) {
			return
		}
	}
}

// snapshotBegin在首次native调用前登记独立工作；同epoch并发退出不能互相撤销。
func (g *runtimeGuard) snapshotBegin(epoch uint64) error {
	return g.run(epoch, func() error {
		for {
			old := g.progress.Load()
			if old.snapshot == ^uint64(0) {
				return ErrSnapshotBuildLimit
			}
			next := *old
			if next.snapshot == 0 && next.pending == 0 {
				next.lastProgress = g.clock.Now()
			}
			next.snapshot++
			if g.progress.CompareAndSwap(old, &next) {
				return nil
			}
		}
	})
}

// snapshotProgress只记录确有快照阶段完成，不推进Raft applied位置或新增工作。
func (g *runtimeGuard) snapshotProgress(epoch uint64) error {
	return g.run(epoch, func() error {
		for {
			old := g.progress.Load()
			if old.snapshot == 0 {
				return ErrSnapshotBuildState
			}
			next := *old
			next.lastProgress = g.clock.Now()
			if g.progress.CompareAndSwap(old, &next) {
				return nil
			}
		}
	})
}

func (g *runtimeGuard) snapshotDone(epoch uint64) error {
	return g.run(epoch, func() error {
		for {
			old := g.progress.Load()
			if old.snapshot == 0 {
				return ErrSnapshotBuildState
			}
			next := *old
			next.snapshot--
			if g.progress.CompareAndSwap(old, &next) {
				return nil
			}
		}
	})
}

func stalled(now, lastProgress, limit time.Duration, pending uint64) bool {
	return pending > 0 && now >= lastProgress && now-lastProgress >= limit
}
func (g *runtimeGuard) check() {
	g.gate.Lock()
	defer g.gate.Unlock()
	p := g.progress.Load()
	workPending := p.pending
	if p.snapshot != 0 {
		workPending = 1
	}
	if g.enabled.Load() && stalled(g.clock.Now(), p.lastProgress, g.stallLimit, workPending) {
		code := storage.FaultApply
		g.enabled.Store(false)
		g.fault.Store(&code)
		g.version.Add(1)
		close(g.stopped)
	}
}
func (g *runtimeGuard) code() storage.FaultCode {
	if p := g.fault.Load(); p != nil {
		return *p
	}
	return ""
}
