package partition

import (
	"context"
	"errors"
	"slices"
	"sync"

	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/storage"
)

var (
	ErrSnapshotBuildArgument = errors.New("快照构建参数无效")
	ErrSnapshotBuildLimit    = errors.New("快照构建并发预算不足")
	ErrSnapshotBuildState    = errors.New("快照构建句柄不可用")
)

const snapshotBuildMaxInFlight = 4

type SnapshotBuildInfo struct {
	RunID [16]byte
	Epoch uint64
	State storage.StateSnapshotInfo
}

func cloneSnapshotBuildInfo(info SnapshotBuildInfo) SnapshotBuildInfo {
	info.State.Meta.ConfState.Voters = slices.Clone(info.State.Meta.ConfState.Voters)
	info.State.Meta.ConfState.Learners = slices.Clone(info.State.Meta.ConfState.Learners)
	info.State.Meta.ConfState.VotersOutgoing = slices.Clone(info.State.Meta.ConfState.VotersOutgoing)
	info.State.Meta.ConfState.LearnersNext = slices.Clone(info.State.Meta.ConfState.LearnersNext)
	return info
}

type snapshotAttempt struct {
	ctx    context.Context
	cancel context.CancelFunc
	limits storage.StateSnapshotReadLimits
}

// snapshotRegistry在短锁下登记；Close/native/watcher等待均在锁外。
type snapshotRegistry struct {
	mu       sync.Mutex
	closed   bool
	builds   map[*SnapshotBuild]struct{}
	watchers sync.WaitGroup
	err      error
	done     chan struct{}
}

func newSnapshotRegistry() *snapshotRegistry {
	return &snapshotRegistry{builds: make(map[*SnapshotBuild]struct{}), done: make(chan struct{})}
}

// SnapshotBuild在发布之前持有固定事务，正文保护保留到发布结果确认或失败收敛。
type SnapshotBuild struct {
	mu                 sync.Mutex
	publishWG          sync.WaitGroup
	publishSealed      bool
	runner             *Runner
	ctx                context.Context
	cancel             context.CancelFunc
	epoch              uint64
	view               *storage.StateSnapshotRead
	pin                storage.BodyProtection
	pinned             bool
	info               SnapshotBuildInfo
	readLimits         storage.StateSnapshotReadLimits
	sourceBodyDir      string
	ready, closed      bool
	closeErr           error
	done               chan struct{}
	ops                snapshotBarrierOps
	snapshotBudget     *SnapshotBudget
	snapshotBudgetHeld bool
	operationSpan      *guardedOperationSpan
	operationResult    ObservationResult
	operationIndex     uint64
	operationTerm      uint64
}

// reserveSnapshot只由owner调用；placeholder在进入native前登记并启动watcher。
func (r *Runner) reserveSnapshot(a *snapshotAttempt, epoch uint64) (*SnapshotBuild, error) {
	if r == nil || r.runtime == nil || r.snapshots == nil || a == nil || a.ctx == nil || a.cancel == nil {
		return nil, ErrSnapshotBuildArgument
	}
	b := &SnapshotBuild{runner: r, ctx: a.ctx, cancel: a.cancel, epoch: epoch,
		done: make(chan struct{}), ops: r.snapshotOperations(), readLimits: a.limits, sourceBodyDir: r.body.Directory(), operationResult: ObserveUnknown}
	err := r.runtime.run(epoch, func() error {
		if err := a.ctx.Err(); err != nil {
			return err
		}
		r.snapshots.mu.Lock()
		defer r.snapshots.mu.Unlock()
		if r.snapshots.closed {
			return ErrStopped
		}
		if r.options.SnapshotBudget != nil {
			if !r.options.SnapshotBudget.TryAcquire() {
				return ErrSnapshotBuildLimit
			}
			b.snapshotBudget = r.options.SnapshotBudget
			b.snapshotBudgetHeld = true
		}
		if len(r.snapshots.builds) >= snapshotBuildMaxInFlight {
			b.releaseSnapshotBudget()
			return ErrSnapshotBuildLimit
		}
		r.snapshots.builds[b] = struct{}{}
		r.snapshots.watchers.Add(1)
		return nil
	})
	if err != nil {
		return nil, err
	}
	_, b.operationSpan = startOperationObserver(r.options.OperationObserver, a.ctx, ObserveSnapshot, r.identity.Scope)
	go func() {
		defer r.snapshots.watchers.Done()
		select {
		case <-b.ctx.Done():
			_ = b.Close()
		case <-r.runtime.stopped:
			_ = b.Close()
		case <-b.done:
		}
	}()
	return b, nil
}

// releaseSnapshotBudget只在未发布初始化阶段，或持有b.mu且read view已退出时调用。
func (b *SnapshotBuild) releaseSnapshotBudget() {
	if b == nil || !b.snapshotBudgetHeld {
		return
	}
	b.snapshotBudgetHeld = false
	b.snapshotBudget.Release()
}

func (b *SnapshotBuild) markSnapshotPublished(index, term uint64) {
	if b == nil {
		return
	}
	b.mu.Lock()
	if !b.closed {
		b.operationResult = ObserveApplied
		b.operationIndex = index
		b.operationTerm = term
	}
	b.mu.Unlock()
}

// snapshotReaper不访问RawNode或owner队列；封登记后等待全部真实退出。
func (r *Runner) snapshotReaper() {
	defer close(r.snapshots.done)
	<-r.runtime.stopped
	r.snapshots.mu.Lock()
	r.snapshots.closed = true
	builds := make([]*SnapshotBuild, 0, len(r.snapshots.builds))
	for b := range r.snapshots.builds {
		builds = append(builds, b)
	}
	r.snapshots.mu.Unlock()
	for _, b := range builds {
		_ = b.Close()
	}
	r.snapshots.watchers.Wait()
}

func (r *Runner) snapshotCloseError() error {
	r.snapshots.mu.Lock()
	defer r.snapshots.mu.Unlock()
	return r.snapshots.err
}

func (b *SnapshotBuild) checkLocked() error {
	if b.closed || !b.ready {
		return errors.Join(ErrSnapshotBuildState, b.closeErr)
	}
	if err := b.ctx.Err(); err != nil {
		return err
	}
	return b.runner.runtime.run(b.epoch, func() error { return b.ctx.Err() })
}

func (b *SnapshotBuild) Info() (SnapshotBuildInfo, error) {
	if b == nil || b.runner == nil {
		return SnapshotBuildInfo{}, ErrSnapshotBuildArgument
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if err := b.checkLocked(); err != nil {
		return SnapshotBuildInfo{}, err
	}
	result := cloneSnapshotBuildInfo(b.info)
	// 短gate内不读取事务，只重新检查返回资格。
	if err := b.checkLocked(); err != nil {
		return SnapshotBuildInfo{}, err
	}
	return result, nil
}

func (b *SnapshotBuild) BodyRefs() ([]storage.BodyRef, error) {
	if b == nil || b.runner == nil {
		return nil, ErrSnapshotBuildArgument
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if err := b.checkLocked(); err != nil {
		return nil, err
	}
	if b.view == nil {
		return nil, ErrSnapshotBuildState
	}
	refs, err := b.ops.refs(b.view)
	if err != nil {
		if errors.Is(err, storage.ErrStateSnapshotFormat) || errors.Is(err, storage.ErrStateSnapshotIO) {
			_ = b.runner.catalog.BlockGC()
			code := storage.FaultIO
			if errors.Is(err, storage.ErrStateSnapshotFormat) {
				code = storage.FaultCorrupt
			}
			b.runner.fail(&storage.Fault{Code: code, Cause: err})
		}
		return nil, err
	}
	if err := b.checkLocked(); err != nil {
		return nil, err
	}
	return refs, nil
}

// 不经过owner/gate执行Rollback；不等待自己的watcher。
// b.mu等待扫描结束，Close结果确认后才撤pin，最后才注销槽并发出done。
func (b *SnapshotBuild) Close() error {
	if b == nil {
		return nil
	}
	if b.runner == nil || b.cancel == nil {
		return ErrSnapshotBuildArgument
	}
	b.cancel()
	b.mu.Lock()
	b.publishSealed = true
	b.mu.Unlock()
	b.publishWG.Wait()
	return b.closeNow()
}

// 调用者持有 b.mu。读事务结束时保留正文 pin 与构建预算。
func (b *SnapshotBuild) closeReadLocked() error {
	if b.view != nil {
		b.closeErr = b.ops.closeRead(b.view)
		b.view = nil
	}
	return b.closeErr
}

func (b *SnapshotBuild) closeNow() error {
	if b == nil {
		return nil
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return b.closeErr
	}
	b.closed, b.ready = true, false
	err := b.closeReadLocked()
	if err != nil {
		b.operationResult = ObserveFailed
	}
	if b.operationSpan != nil {
		b.operationSpan.end(b.operationResult, queue.Position{Index: b.operationIndex}, b.operationTerm)
		b.operationSpan = nil
	}
	// 预算槽覆盖完整native事务；只有closeRead返回后才允许另一个分区启动。
	b.releaseSnapshotBudget()
	if b.pinned {
		if err == nil {
			err = b.runner.catalog.Release(b.pin)
		}
		if err != nil {
			err = errors.Join(err, b.runner.catalog.Freeze(b.pin), b.runner.catalog.BlockGC())
		}
	} else if err != nil {
		err = errors.Join(err, b.runner.catalog.BlockGC())
	}
	b.closeErr = err
	if err != nil {
		b.runner.fail(&storage.Fault{Code: storage.FaultApply, Cause: err})
	}
	b.runner.snapshots.mu.Lock()
	delete(b.runner.snapshots.builds, b)
	if err != nil {
		b.runner.snapshots.err = errors.Join(b.runner.snapshots.err, err)
	}
	b.runner.snapshots.mu.Unlock()
	close(b.done)
	return b.closeErr
}
