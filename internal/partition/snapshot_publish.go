package partition

import (
	"context"
	"crypto/rand"
	"errors"
	"path/filepath"
	"slices"

	"github.com/dong123444/RivetMQ/internal/storage"
	"go.etcd.io/etcd/server/v3/storage/wal/walpb"
)

var (
	ErrSnapshotPublishUnsupported = errors.New("分区快照发布尚未实现")
	errSnapshotPublishSuperseded  = errors.New("快照构建位置已被更高的快照锚点覆盖")
)

// Publish将固定build发布为不可变generation，并在owner确认持久marker后返回。
func (b *SnapshotBuild) Publish(ctx context.Context, limits SnapshotCandidateLimits) (storage.SnapshotManifest, error) {
	if b == nil || b.runner == nil || ctx == nil {
		return storage.SnapshotManifest{}, ErrSnapshotBuildArgument
	}
	if err := ctx.Err(); err != nil {
		return storage.SnapshotManifest{}, err
	}
	if !validSnapshotCandidateLimits(b, filepath.Join(b.runner.directory.SnapshotDir(), "states", "candidate.state"), limits) {
		return storage.SnapshotManifest{}, ErrSnapshotCandidateArgument
	}
	r := b.runner
	b.mu.Lock()
	if b.publishSealed {
		b.mu.Unlock()
		return storage.SnapshotManifest{}, ErrSnapshotBuildState
	}
	if err := b.checkLocked(); err != nil {
		b.mu.Unlock()
		return storage.SnapshotManifest{}, err
	}
	b.publishSealed = true
	b.publishWG.Add(1)
	// 同步发布依赖 owner。先复制有界状态并回滚读事务，避免扩容的 owner 等待 bbolt mmap 读锁。
	rows, rowsErr := b.stateRowsLocked(limits.State.Rows)
	readErr := b.closeReadLocked()
	b.mu.Unlock()
	defer b.publishWG.Done()
	if rowsErr != nil || readErr != nil {
		return storage.SnapshotManifest{}, errors.Join(rowsErr, b.closeNow())
	}
	r.snapshotPublishMu.Lock()
	defer r.snapshotPublishMu.Unlock()
	return b.publishLocked(ctx, limits, rows)
}

// CreateSnapshot 在owner中捕获并发布一个完整generation。
func (r *Runner) CreateSnapshot(ctx context.Context, limits SnapshotCandidateLimits) (storage.SnapshotManifest, error) {
	if r == nil || ctx == nil || r.runtime == nil {
		return storage.SnapshotManifest{}, ErrSnapshotBuildArgument
	}
	if err := ctx.Err(); err != nil {
		return storage.SnapshotManifest{}, err
	}
	b, err := r.BeginSnapshotBuild(ctx, limits.State.Read)
	if err != nil {
		return storage.SnapshotManifest{}, err
	}
	return b.Publish(ctx, limits)
}

func snapshotManifestForCandidate(info SnapshotBuildInfo, generation [16]byte, check SnapshotCandidateCheck) storage.SnapshotManifest {
	manifest := storage.SnapshotManifest{
		FormatVersion: 1,
		Scope:         info.State.Scope,
		Generation:    generation,
		Index:         info.State.Meta.AppliedIndex,
		Term:          info.State.Meta.AppliedTerm,
		ConfState:     info.State.Meta.ConfState,
		State: storage.SnapshotFile{
			Name: storage.SnapshotStateName(generation), Size: check.State.File.Size, Checksum: check.State.File.Checksum,
		},
		Bodies: make([]storage.SnapshotBody, len(check.Bodies)),
	}
	for i, body := range check.Bodies {
		manifest.Bodies[i] = body.Descriptor
	}
	return manifest
}

func snapshotRootIDs(manifest storage.SnapshotManifest) [][16]byte {
	ids := make([][16]byte, len(manifest.Bodies))
	for i, body := range manifest.Bodies {
		ids[i] = body.SegmentID
	}
	slices.SortFunc(ids, func(a, b [16]byte) int {
		for i := range a {
			if a[i] < b[i] {
				return -1
			}
			if a[i] > b[i] {
				return 1
			}
		}
		return 0
	})
	return slices.Compact(ids)
}

func snapshotOperationUnknown(err error) bool {
	return errors.Is(err, storage.ErrWALSnapshotUnknown) || errors.Is(err, storage.ErrSnapshotRepositoryUnknown) || errors.Is(err, storage.ErrDurableFileUnknown) || errors.Is(err, storage.ErrStateSnapshotIO) || errors.Is(err, storage.ErrBodyGCUnknown)
}

func (b *SnapshotBuild) preserveAfterUnknown(operation *storage.DirectoryOperation, cause error) error {
	if b == nil || b.runner == nil {
		return cause
	}
	if b.pinned {
		cause = errors.Join(cause, b.runner.catalog.Freeze(b.pin))
	}
	cause = errors.Join(cause, b.runner.catalog.BlockGC())
	if operation != nil {
		cause = errors.Join(cause, operation.Freeze(cause))
	}
	code := storage.FaultIO
	if errors.Is(cause, storage.ErrSnapshotFormat) || errors.Is(cause, storage.ErrSnapshotRepositoryFormat) {
		code = storage.FaultCorrupt
	}
	b.runner.fail(&storage.Fault{Code: code, Cause: cause})
	// runtime.disable会唤醒snapshotReaper；先冻结catalog，再关闭view才能防止竞态释放pin。
	return errors.Join(cause, b.closeNow())
}

func (b *SnapshotBuild) publishLocked(ctx context.Context, limits SnapshotCandidateLimits, rows storage.StateSnapshotRows) (result storage.SnapshotManifest, retErr error) {
	r := b.runner
	defer func() {
		if retErr != nil {
			retErr = errors.Join(retErr, b.closeNow())
		}
	}()
	if err := ctx.Err(); err != nil {
		return storage.SnapshotManifest{}, err
	}
	if err := r.runtime.snapshotBegin(b.epoch); err != nil {
		return storage.SnapshotManifest{}, err
	}
	defer r.runtime.snapshotDone(b.epoch)
	info, err := b.Info()
	if err != nil {
		_ = b.closeNow()
		return storage.SnapshotManifest{}, err
	}
	if info.RunID != r.directory.RunID() || info.Epoch != r.runtime.epoch() {
		_ = b.closeNow()
		return storage.SnapshotManifest{}, ErrStopped
	}
	repo, err := storage.OpenSnapshotRepository(r.directory, storage.DefaultSnapshotRepositoryLimits())
	if err != nil {
		_ = b.closeNow()
		return storage.SnapshotManifest{}, err
	}
	operation, err := r.directory.AcquireOperation()
	if err != nil {
		_ = b.closeNow()
		return storage.SnapshotManifest{}, err
	}
	operationClosed := false
	closeOperation := func() error {
		if operationClosed {
			return nil
		}
		operationClosed = true
		return operation.Close()
	}
	var freezeErr error
	operationFinished := false
	defer func() {
		if !operationFinished {
			if snapshotOperationUnknown(freezeErr) {
				freezeErr = errors.Join(freezeErr, operation.Freeze(freezeErr))
				retErr = errors.Join(retErr, freezeErr)
			} else {
				closeErr := closeOperation()
				freezeErr = errors.Join(freezeErr, closeErr)
				retErr = errors.Join(retErr, closeErr)
			}
		}
	}()
	if err = b.checkPublishContext(ctx); err != nil {
		_ = b.closeNow()
		return storage.SnapshotManifest{}, err
	}
	term := info.State.Meta.AppliedTerm
	index := info.State.Meta.AppliedIndex
	var manifest storage.SnapshotManifest
	var candidatePath string
	var candidate SnapshotCandidateCheck
	operationCtx, operationCancel := context.WithCancel(ctx)
	stopBuildCancel := context.AfterFunc(b.ctx, operationCancel)
	defer func() {
		stopBuildCancel()
		operationCancel()
	}()
	ctxProgress := storage.WithSnapshotProgress(operationCtx, func(string) error {
		return r.runtime.snapshotProgress(info.Epoch)
	})
	if existing, lookupErr := repo.Lookup(ctxProgress, index, term, info.State.Meta.ConfState); lookupErr == nil && existing != nil {
		generation, readErr := repo.ReadGeneration(ctxProgress, *existing)
		if readErr != nil {
			freezeErr = readErr
			if snapshotOperationUnknown(readErr) {
				readErr = errors.Join(readErr, b.preserveAfterUnknown(operation, readErr))
			} else {
				readErr = errors.Join(readErr, b.closeNow())
			}
			return storage.SnapshotManifest{}, readErr
		}
		manifest = generation.Manifest
	} else {
		if lookupErr != nil && !errors.Is(lookupErr, storage.ErrSnapshotMissing) {
			if snapshotOperationUnknown(lookupErr) {
				freezeErr = lookupErr
				lookupErr = errors.Join(lookupErr, b.preserveAfterUnknown(operation, lookupErr))
			} else {
				lookupErr = errors.Join(lookupErr, b.closeNow())
			}
			return storage.SnapshotManifest{}, lookupErr
		}
		var generation [16]byte
		if _, err = rand.Read(generation[:]); err != nil {
			_ = b.closeNow()
			return storage.SnapshotManifest{}, err
		}
		candidatePath, err = repo.StateCandidatePath(generation)
		if err != nil {
			_ = b.closeNow()
			return storage.SnapshotManifest{}, err
		}
		b.mu.Lock()
		candidate, err = b.writeSnapshotCandidateLocked(candidatePath, limits, rows)
		b.mu.Unlock()
		if err != nil {
			if snapshotOperationUnknown(err) {
				freezeErr = err
				err = errors.Join(err, b.preserveAfterUnknown(operation, err))
			} else {
				err = errors.Join(err, b.closeNow())
			}
			return storage.SnapshotManifest{}, err
		}
		manifest = snapshotManifestForCandidate(info, generation, candidate)
		manifest, err = repo.Publish(ctxProgress, manifest, candidatePath, b.sourceBodyDir)
		if err == nil {
			var generationRead storage.SnapshotGeneration
			generationRead, err = repo.ReadGeneration(ctxProgress, manifest)
			if err == nil {
				manifest = generationRead.Manifest
			}
		}
		if err != nil {
			freezeErr = err
			if snapshotOperationUnknown(err) {
				err = errors.Join(err, b.preserveAfterUnknown(operation, err))
			} else {
				err = errors.Join(err, b.closeNow())
			}
			return storage.SnapshotManifest{}, err
		}
	}
	if err = b.checkPublishContext(ctx); err != nil {
		_ = b.closeNow()
		return storage.SnapshotManifest{}, err
	}
	request := ownerRequest{kind: requestSnapshotPublish, ctx: ctx, epoch: info.Epoch, snapshotManifest: manifest, snapshotBuild: b, directoryOperation: operation}
	committed, ownerErr := r.callSynchronous(request)
	if ownerErr != nil {
		freezeErr = ownerErr
		if snapshotOperationUnknown(ownerErr) || committed.committed && !committed.snapshotRootRetained {
			ownerErr = errors.Join(ownerErr, b.preserveAfterUnknown(operation, ownerErr))
		} else {
			ownerErr = errors.Join(ownerErr, b.closeNow())
		}
		return committed.manifest, ownerErr
	}
	if !committed.committed {
		_ = b.closeNow()
		return storage.SnapshotManifest{}, ErrSnapshotPublishUnsupported
	}
	if err = b.closeNow(); err != nil {
		freezeErr = err
		err = errors.Join(err, b.preserveAfterUnknown(operation, err))
		return storage.SnapshotManifest{}, err
	}
	// 压缩已在 owner 中完成。耗时的恢复材料核对和文件清理留给快照工作线程。
	// 调用方取消时保留尚未处理的前缀，不能据此撤销已成功的发布。
	if err = committed.walPrefix.Reclaim(ctx, repo); err != nil {
		if snapshotOperationUnknown(err) {
			_ = committed.catalog.BlockGC()
			freezeErr = err
			r.fail(&storage.Fault{Code: storage.FaultIO, Cause: err})
			return manifest, err
		}
		if !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
			return manifest, err
		}
	}
	if err = closeOperation(); err != nil {
		freezeErr = err
		freezeErr = errors.Join(freezeErr, operation.Freeze(err))
		_ = committed.catalog.BlockGC()
		r.fail(&storage.Fault{Code: storage.FaultIO, Cause: err})
		return manifest, err
	}
	operationFinished = true
	return manifest, nil
}

func (b *SnapshotBuild) checkPublishContext(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	_, err := b.Info()
	return err
}

func (r *Runner) commitSnapshotPublication(request ownerRequest, epoch uint64) ownerReply {
	manifest, build := request.snapshotManifest, request.snapshotBuild
	if build == nil || request.directoryOperation == nil {
		return ownerReply{err: ErrSnapshotPublishUnsupported}
	}
	if err := r.runtime.run(epoch, func() error { return nil }); err != nil {
		return ownerReply{err: err}
	}
	info, err := build.Info()
	if err != nil {
		return ownerReply{err: err}
	}
	if info.RunID != r.directory.RunID() || info.Epoch != epoch || info.Epoch != request.epoch ||
		manifest.Scope != r.identity.Scope || manifest.Index != info.State.Meta.AppliedIndex || manifest.Term != info.State.Meta.AppliedTerm ||
		manifest.ConfState.Equivalent(info.State.Meta.ConfState) != nil {
		return ownerReply{err: &storage.Fault{Code: storage.FaultCorrupt, Cause: errors.New("快照发布身份、epoch、位置或ConfState已变化")}}
	}
	if manifest.Index < r.snapshotAnchor.Index {
		return ownerReply{err: errSnapshotPublishSuperseded}
	}
	meta, err := r.state.Meta()
	if err != nil {
		return ownerReply{err: err}
	}
	status := r.node.Status()
	term, termErr := r.memory.Term(manifest.Index)
	if termErr != nil || term != manifest.Term || manifest.Index > meta.AppliedIndex || manifest.Index > status.Commit || manifest.Index > r.persisted {
		return ownerReply{err: &storage.Fault{Code: storage.FaultCorrupt, Cause: errors.Join(termErr, errors.New("快照位置尚未真实持久提交及应用"))}}
	}
	log, ok := r.log.(storage.SnapshotLogStore)
	ids := snapshotRootIDs(manifest)
	r.snapshotRootsMu.Lock()
	if _, exists := r.snapshotRoots[manifest.Generation]; !exists {
		root, rootErr := r.catalog.Protect(storage.BodyRootGeneration, ids)
		if rootErr == nil {
			r.snapshotRoots[manifest.Generation] = root
			r.snapshotRootManifests[manifest.Generation] = manifest
		}
		r.snapshotRootsMu.Unlock()
		if rootErr != nil {
			_ = r.catalog.Freeze(build.pin)
			_ = r.catalog.BlockGC()
			_ = request.directoryOperation.Freeze(rootErr)
			r.fail(&storage.Fault{Code: storage.FaultApply, Cause: rootErr})
			return ownerReply{committed: true, err: rootErr}
		}
	} else {
		r.snapshotRootManifests[manifest.Generation] = manifest
		r.snapshotRootsMu.Unlock()
	}
	if !ok {
		return ownerReply{committed: true, snapshotRootRetained: true, err: &storage.Fault{Code: storage.FaultUnsupported}}
	}
	if err := r.runtime.run(epoch, func() error { return nil }); err != nil {
		return ownerReply{committed: true, snapshotRootRetained: true, err: err}
	}
	marker := walpb.Snapshot{Index: manifest.Index, Term: manifest.Term, ConfState: &manifest.ConfState}
	if err := log.SaveSnapshot(marker); err != nil {
		if errors.Is(err, storage.ErrWALSnapshotUnknown) {
			_ = r.catalog.Freeze(build.pin)
			_ = r.catalog.BlockGC()
			_ = request.directoryOperation.Freeze(err)
			r.fail(&storage.Fault{Code: storage.FaultIO, Cause: err})
			return ownerReply{committed: true, snapshotRootRetained: true, err: err}
		}
		return ownerReply{committed: true, snapshotRootRetained: true, err: err}
	}
	r.snapshotAnchor = marker
	build.markSnapshotPublished(manifest.Index, manifest.Term)
	// marker 已同步，压缩属于本次提交的收尾。继续由同一个 owner 处理，
	// 避免原请求取消或收件箱满导致已提交的锚点漏压缩、误停用副本。
	err = r.compactPublishedSnapshot(manifest.Index, epoch)
	if err != nil && !errors.Is(err, ErrStopped) {
		r.fail(err)
	}
	return ownerReply{manifest: manifest, committed: true, snapshotRootRetained: true, catalog: r.catalog, walPrefix: storage.ReleasedWALPrefix(r.log), err: err}
}
