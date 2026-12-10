package partition

import (
	"context"
	"errors"

	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/storage"
)

// 接缝只在首个build前通过同步owner事件配置，之后复制到每个句柄。
type snapshotBarrierOps struct {
	cut            func(*storage.BodyStore) ([16]byte, error)
	begin          func(*storage.StateStore, storage.StateSnapshotReadLimits) (*storage.StateSnapshotRead, error)
	pin            func(*storage.BodyCatalog) (storage.BodyProtection, error)
	closeRead      func(*storage.StateSnapshotRead) error
	refs           func(*storage.StateSnapshotRead) ([]storage.BodyRef, error)
	rows           func(*storage.StateSnapshotRead, context.Context, storage.StateSnapshotRowsLimits) (storage.StateSnapshotRows, error)
	writeStateFile func(context.Context, string, storage.Identity, storage.StateSnapshotRows, storage.StateSnapshotFileLimits) (storage.StateSnapshotFileCheck, error)
	sealBody       func(*storage.BodyStore, logcodec.Scope, [16]byte, []storage.BodyRef, storage.BodyVerifyLimits) (storage.BodySegmentCheck, error)
	catalogSeal    func(*storage.BodyCatalog, storage.SnapshotBody) error
}

func (r *Runner) snapshotOperations() snapshotBarrierOps {
	ops := r.snapshotOps
	if ops.cut == nil {
		ops.cut = func(b *storage.BodyStore) ([16]byte, error) { return b.CutForSnapshot() }
	}
	if ops.begin == nil {
		ops.begin = func(s *storage.StateStore, l storage.StateSnapshotReadLimits) (*storage.StateSnapshotRead, error) {
			return s.BeginSnapshotRead(l)
		}
	}
	if ops.pin == nil {
		ops.pin = func(c *storage.BodyCatalog) (storage.BodyProtection, error) { return c.PinAllBuild() }
	}
	if ops.closeRead == nil {
		ops.closeRead = func(v *storage.StateSnapshotRead) error { return v.Close() }
	}
	if ops.refs == nil {
		ops.refs = func(v *storage.StateSnapshotRead) ([]storage.BodyRef, error) { return v.BodyRefs() }
	}
	if ops.rows == nil {
		ops.rows = func(v *storage.StateSnapshotRead, ctx context.Context, l storage.StateSnapshotRowsLimits) (storage.StateSnapshotRows, error) {
			return v.Rows(ctx, l)
		}
	}
	if ops.writeStateFile == nil {
		ops.writeStateFile = storage.WriteStateSnapshotFile
	}
	if ops.sealBody == nil {
		ops.sealBody = func(b *storage.BodyStore, scope logcodec.Scope, id [16]byte, refs []storage.BodyRef, l storage.BodyVerifyLimits) (storage.BodySegmentCheck, error) {
			return b.SealSegment(scope, id, refs, l)
		}
	}
	if ops.catalogSeal == nil {
		ops.catalogSeal = func(c *storage.BodyCatalog, body storage.SnapshotBody) error { return c.Seal(body) }
	}
	return ops
}

func validSnapshotBuildLimits(l storage.StateSnapshotReadLimits) bool {
	return l.MaxReferences >= 1 && l.MaxReferences <= 1<<20 && l.MaxRowBytes >= 1 && l.MaxRowBytes <= 8<<20 && l.MaxScanBytes >= 1 && l.MaxScanBytes <= 1<<30
}

// ctx直到Close之前覆盖整个build；error分支cancel不等待native退出。
func (r *Runner) BeginSnapshotBuild(ctx context.Context, l storage.StateSnapshotReadLimits) (*SnapshotBuild, error) {
	if r == nil || r.runtime == nil || ctx == nil || !validSnapshotBuildLimits(l) {
		return nil, ErrSnapshotBuildArgument
	}
	buildCtx, cancel := context.WithCancel(ctx)
	a := &snapshotAttempt{ctx: buildCtx, cancel: cancel, limits: l}
	// owner在错误清理时会取消buildCtx；请求等待必须仍监听调用者ctx，
	// 避免内部清理取消与已就绪reply竞争并吞掉真实错误。
	reply, err := r.call(ownerRequest{kind: requestSnapshotBuild, ctx: ctx, snapshot: a})
	if err != nil {
		cancel()
		return nil, err
	}
	if reply.snapshot == nil {
		cancel()
		return nil, ErrSnapshotBuildState
	}
	err = r.runtime.run(reply.snapshot.epoch, func() error { return buildCtx.Err() })
	if err != nil {
		cancel()
		return nil, err
	}
	return reply.snapshot, nil
}

func (r *Runner) snapshotCaptureCheck(a *snapshotAttempt, epoch uint64) error {
	return r.runtime.run(epoch, func() error { return a.ctx.Err() })
}

func snapshotCaptureRecoverable(err error) bool {
	var fault *storage.Fault
	if errors.As(err, &fault) || errors.Is(err, storage.ErrStateSnapshotIO) || errors.Is(err, storage.ErrStateSnapshotFormat) || errors.Is(err, storage.ErrBodyVerifyIO) || errors.Is(err, storage.ErrBodyVerifyFormat) {
		return false
	}
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, ErrStopped) || errors.Is(err, ErrNotReady) || errors.Is(err, ErrSnapshotBuildLimit) || errors.Is(err, storage.ErrStateSnapshotLimit) || errors.Is(err, storage.ErrBodyCatalogLimit)
}

// 只由原owner调用：初始化mu外没有Apply迁移，全部native均在gate外。
func (r *Runner) captureSnapshot(a *snapshotAttempt, epoch uint64) (out *SnapshotBuild, err error) {
	if a == nil || a.ctx == nil || a.cancel == nil || !validSnapshotBuildLimits(a.limits) {
		return nil, ErrSnapshotBuildArgument
	}
	b, reserveErr := r.reserveSnapshot(a, epoch)
	if reserveErr != nil {
		return nil, reserveErr
	}
	b.mu.Lock()
	// 先释放初始化锁，再清理；不能持锁递归Close。
	defer func() {
		b.mu.Unlock()
		if err == nil {
			return
		}
		cleanupErr := b.Close()
		err = errors.Join(err, cleanupErr)
		if cleanupErr != nil || !snapshotCaptureRecoverable(err) {
			_ = r.catalog.BlockGC()
			code := storage.FaultIO
			if errors.Is(err, storage.ErrStateSnapshotFormat) {
				code = storage.FaultCorrupt
			}
			var fault *storage.Fault
			if errors.As(err, &fault) {
				r.fail(err)
			} else {
				r.fail(&storage.Fault{Code: code, Cause: err})
			}
		}
		out = nil
	}()
	if b.closed {
		return nil, errors.Join(ErrSnapshotBuildState, b.ctx.Err(), b.closeErr)
	}
	if err = r.snapshotCaptureCheck(a, epoch); err != nil {
		return nil, err
	}
	if _, err = b.ops.cut(r.body); err != nil {
		return nil, err
	}
	if err = r.snapshotCaptureCheck(a, epoch); err != nil {
		return nil, err
	}
	// 先接管返回指针再判断error，测试接缝也不能把部分读事务藏掉。
	b.view, err = b.ops.begin(r.state, a.limits)
	if err != nil {
		return nil, err
	}
	if b.view == nil {
		return nil, &storage.Fault{Code: storage.FaultIO, Cause: errors.New("固定事务返回nil")}
	}
	if err = r.snapshotCaptureCheck(a, epoch); err != nil {
		return nil, err
	}
	var state storage.StateSnapshotInfo
	state, err = b.view.Info()
	if err != nil {
		return nil, err
	}
	if state.Scope != r.identity.Scope {
		return nil, &storage.Fault{Code: storage.FaultCorrupt, Cause: errors.New("固定事务Scope不一致")}
	}
	if state.Meta.GenesisPosition.Index == 0 {
		return nil, ErrNotReady
	}
	s := state.Meta.AppliedIndex
	if s == 0 || state.Meta.AppliedTerm == 0 || s > r.node.Status().Commit || s > r.persisted || s != r.runtime.progress.Load().index {
		return nil, &storage.Fault{Code: storage.FaultCorrupt, LastTrustedIndex: s, Cause: errors.New("固定状态不等于真实已应用位置")}
	}
	term, termErr := r.memory.Term(s)
	if termErr != nil || term != state.Meta.AppliedTerm {
		return nil, &storage.Fault{Code: storage.FaultCorrupt, LastTrustedIndex: s, Cause: errors.Join(termErr, errors.New("S的日志term与状态不一致"))}
	}
	if err = r.snapshotCaptureCheck(a, epoch); err != nil {
		return nil, err
	}
	var pin storage.BodyProtection
	pin, err = b.ops.pin(r.catalog)
	b.pin, b.pinned = pin, pin != (storage.BodyProtection{})
	if err != nil {
		return nil, err
	}
	if !b.pinned {
		return nil, &storage.Fault{Code: storage.FaultApply, Cause: errors.New("build保护返回空句柄")}
	}
	b.info = cloneSnapshotBuildInfo(SnapshotBuildInfo{RunID: r.directory.RunID(), Epoch: epoch, State: state})
	if err = r.snapshotCaptureCheck(a, epoch); err != nil {
		return nil, err
	}
	b.ready = true
	return b, nil
}
