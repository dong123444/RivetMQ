package partition

import (
	"context"
	"errors"
	"fmt"

	"github.com/dong123444/RivetMQ/internal/storage"
	"go.etcd.io/etcd/server/v3/storage/wal/walpb"
	"go.etcd.io/raft/v3"
)

var ErrSnapshotMaintenanceUnsupported = errors.New("分区快照维护尚未实现")

// Compact压缩至已同步快照锚点并释放对应WAL锁。
func (r *Runner) Compact(ctx context.Context, index uint64) error {
	if r == nil || ctx == nil || r.runtime == nil || index == 0 {
		return ErrSnapshotMaintenanceUnsupported
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	_, err := r.callSynchronous(ownerRequest{kind: requestSnapshotCompact, ctx: ctx, compactIndex: index})
	return err
}

// ReleaseSnapshotLogLock将显式WAL锁释放委托给Compact维护步骤。
func (r *Runner) ReleaseSnapshotLogLock(ctx context.Context, index uint64) error {
	return r.Compact(ctx, index)
}

// CollectBody只针对当前Run的派生body store做精确回收。
func (r *Runner) CollectBody(ctx context.Context, id [16]byte) error {
	if r == nil || ctx == nil || id == ([16]byte{}) {
		return storage.ErrBodyGCArgument
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	reply, err := r.callSynchronous(ownerRequest{kind: requestCollectBody, ctx: ctx, epoch: r.runtime.epoch(), bodyID: id})
	if err != nil {
		return err
	}
	defer r.bodyStoreMu.RUnlock()
	defer r.endSnapshotWorker()
	if reply.bodyStore == nil {
		return storage.ErrBodyGCArgument
	}
	err = reply.bodyStore.CollectBody(ctx, id)
	if errors.Is(err, storage.ErrBodyGCUnknown) {
		_ = reply.catalog.BlockGC()
		r.fail(&storage.Fault{Code: storage.FaultIO, Cause: err})
	}
	return err
}

// RetireSnapshotGeneration先检查运行期保护，再委托仓库执行代际退休。
func (r *Runner) RetireSnapshotGeneration(ctx context.Context, generation [16]byte) error {
	if r == nil || ctx == nil || generation == ([16]byte{}) {
		return storage.ErrSnapshotRetirementArgument
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	request, err := r.callSynchronous(ownerRequest{kind: requestRetireSnapshot, ctx: ctx, epoch: r.runtime.epoch(), generation: generation})
	if err != nil {
		return err
	}
	defer r.bodyStoreMu.RUnlock()
	defer r.endSnapshotWorker()
	manifest, anchor, root := request.manifest, request.snapshotManifest, request.root
	if !r.reserveSnapshotRetirement(generation, root) {
		return storage.ErrBodyCatalogHeld
	}
	defer r.endSnapshotRetirement(generation)
	if len(manifest.Bodies) == 0 {
		r.snapshots.mu.Lock()
		building := len(r.snapshots.builds) != 0
		r.snapshots.mu.Unlock()
		if building {
			return storage.ErrBodyCatalogHeld
		}
	}
	if err := request.catalog.CheckGenerationRetirement(root); err != nil {
		return err
	}
	repo, err := storage.OpenSnapshotRepository(r.directory, storage.DefaultSnapshotRepositoryLimits())
	if err != nil {
		return err
	}
	if err = repo.RetireGeneration(ctx, manifest, walpb.Snapshot{Index: anchor.Index, Term: anchor.Term, ConfState: &anchor.ConfState}); err != nil {
		return err
	}
	// 文件删除与根释放共用 owner 捕获的 catalog 和 bodyStoreMu 读锁。
	// 否则安装新快照可能在两步之间换掉根表，使清理操作落在新一轮运行上。
	retired := r.retireSnapshotRoot(generation)
	if retired != (storage.BodyProtection{}) {
		return request.catalog.ReleaseGenerationRoot(retired)
	}
	return nil
}

// 与读者在同一短锁下互斥登记，避免检查后、文件删除前出现新的导出。
// 负值只表示退役操作持有独占权，磁盘操作和等待 owner 均不持此锁。
const snapshotRetirementReserved = -1

func (r *Runner) reserveSnapshotRetirement(generation [16]byte, root storage.BodyProtection) bool {
	r.snapshotRootsMu.Lock()
	defer r.snapshotRootsMu.Unlock()
	if current, ok := r.snapshotRoots[generation]; !ok || current != root || r.snapshotGenerationPins[generation] != 0 {
		return false
	}
	r.snapshotGenerationPins[generation] = snapshotRetirementReserved
	return true
}

func (r *Runner) endSnapshotRetirement(generation [16]byte) {
	r.snapshotRootsMu.Lock()
	defer r.snapshotRootsMu.Unlock()
	if r.snapshotGenerationPins[generation] == snapshotRetirementReserved {
		delete(r.snapshotGenerationPins, generation)
	}
}

func (r *Runner) captureSnapshotRetirement(epoch uint64, generation [16]byte) ownerReply {
	if err := r.runtime.run(epoch, func() error { return nil }); err != nil {
		return ownerReply{err: err}
	}
	r.snapshotRootsMu.Lock()
	manifest, found := r.snapshotRootManifests[generation]
	root, hasRoot := r.snapshotRoots[generation]
	marker := r.snapshotAnchor
	r.snapshotRootsMu.Unlock()
	if !found || !hasRoot {
		return ownerReply{err: storage.ErrSnapshotMissing}
	}
	if marker.Index == 0 || marker.ConfState == nil {
		return ownerReply{err: storage.ErrSnapshotMissing}
	}
	if manifest.Index >= marker.Index {
		return ownerReply{err: storage.ErrSnapshotRetirementCurrent}
	}
	anchor := storage.SnapshotManifest{Scope: r.identity.Scope, Index: marker.Index, Term: marker.Term, ConfState: *marker.ConfState}
	if !r.beginSnapshotWorker() {
		return ownerReply{err: ErrStopped}
	}
	r.bodyStoreMu.RLock()
	return ownerReply{manifest: manifest, snapshotManifest: anchor, catalog: r.catalog, root: root}
}

func (r *Runner) compactPublishedSnapshot(index, epoch uint64) error {
	if index == 0 {
		return ErrSnapshotMaintenanceUnsupported
	}
	if err := r.runtime.run(epoch, func() error { return nil }); err != nil {
		return err
	}
	r.snapshotRootsMu.Lock()
	var manifest storage.SnapshotManifest
	for _, candidate := range r.snapshotRootManifests {
		if candidate.Index == r.snapshotAnchor.Index && candidate.Term == r.snapshotAnchor.Term && r.snapshotAnchor.ConfState != nil && candidate.ConfState.Equivalent(*r.snapshotAnchor.ConfState) == nil {
			manifest = candidate
			break
		}
	}
	r.snapshotRootsMu.Unlock()
	if r.snapshotAnchor.Index == 0 || r.snapshotAnchor.ConfState == nil || index > r.snapshotAnchor.Index || manifest.Index != r.snapshotAnchor.Index {
		return ErrSnapshotMaintenanceUnsupported
	}
	meta, err := r.state.Meta()
	if err != nil {
		return err
	}
	status := r.node.Status()
	if manifest.Index > meta.AppliedIndex || manifest.Index > status.Commit || manifest.Index > r.persisted {
		return fmt.Errorf("快照generation位置%d尚未完整应用提交", manifest.Index)
	}
	log, ok := r.log.(storage.SnapshotLogStore)
	if !ok {
		return &storage.Fault{Code: storage.FaultUnsupported}
	}
	first, err := r.memory.FirstIndex()
	if err != nil {
		return err
	}
	if manifest.Index >= first {
		key, keyErr := storage.SnapshotLookupKey(manifest.Scope, manifest.Index, manifest.Term, manifest.ConfState)
		if keyErr != nil {
			return keyErr
		}
		_, err = r.memory.CreateSnapshot(manifest.Index, &manifest.ConfState, []byte(key))
		if err != nil && !errors.Is(err, raft.ErrSnapOutOfDate) {
			return err
		}
		if err == nil {
			if err = r.memory.Compact(manifest.Index); err != nil && !errors.Is(err, raft.ErrCompacted) {
				return err
			}
		}
	}
	if err = log.ReleaseLockTo(manifest.Index); err != nil {
		if !errors.Is(err, storage.ErrWALSnapshotUnknown) {
			var fault *storage.Fault
			if errors.As(err, &fault) && fault.Code == storage.FaultUnsupported {
				return err
			}
		}
		r.catalog.BlockGC()
		r.fail(err)
		return err
	}
	return nil
}
