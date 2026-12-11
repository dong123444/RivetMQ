package partition

import (
	"context"
	"errors"
	"sort"

	"github.com/dong123444/RivetMQ/internal/storage"
)

// RetireAnchoredSnapshotGenerations导出退休入口，供节点级周期维护goroutine调用。
// 语义与内部retireAnchoredSnapshotGenerations一致。
func (r *Runner) RetireAnchoredSnapshotGenerations(ctx context.Context, maxRetire int) error {
	return r.retireAnchoredSnapshotGenerations(ctx, maxRetire)
}

// retireAnchoredSnapshotGenerations在空闲时退休严格早于当前快照锚点的旧代，
// 每轮每分区最多maxRetire代。复用既有RetireSnapshotGeneration的owner/worker管线做
// 校验+耐久删除；成功后从snapshotRoots/snapshotRootManifests摘除并释放catalog代际根。
//
// 退休路径绝不触发BlockGC/Freeze/Runner.fail：未知或耐久错误只缓存到本分区维护状态并
// 停止后续维护，可重试错误（被pin/预算不足/拒绝）仅记录后继续下一候选。
func (r *Runner) retireAnchoredSnapshotGenerations(ctx context.Context, maxRetire int) error {
	if r == nil || ctx == nil || maxRetire <= 0 {
		return nil
	}
	// 同一分区同时只允许一个退休pass。
	if !r.snapshotRetiring.CompareAndSwap(false, true) {
		return nil
	}
	defer r.snapshotRetiring.Store(false)

	// 此前已因未知/耐久错误停用维护，则不再重试。
	if stopped := r.snapshotRetireStopped(); stopped != nil {
		return stopped
	}

	// 复制候选：仅取严格早于锚点且当前未被pin的代际，按index升序稳定退休顺序。
	type candidate struct {
		generation [16]byte
		index      uint64
	}
	var candidates []candidate
	r.snapshotRetireMu.Lock()
	r.snapshotRootsMu.Lock()
	anchor := r.snapshotAnchor
	for generation, manifest := range r.snapshotRootManifests {
		if manifest.Index >= anchor.Index {
			continue
		}
		if r.snapshotGenerationPins[generation] != 0 {
			continue
		}
		candidates = append(candidates, candidate{generation: generation, index: manifest.Index})
	}
	r.snapshotRootsMu.Unlock()
	r.snapshotRetireMu.Unlock()
	sort.Slice(candidates, func(i, j int) bool {
		if candidates[i].index != candidates[j].index {
			return candidates[i].index < candidates[j].index
		}
		return bytesLess(candidates[i].generation[:], candidates[j].generation[:])
	})

	retired := 0
	for _, entry := range candidates {
		if retired >= maxRetire {
			break
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		// RetireSnapshotGeneration内部重查pin/预算并执行仓库耐久退休；返回nil即文件已耐久删除。
		if err := r.RetireSnapshotGeneration(ctx, entry.generation); err != nil {
			if isRetireTerminalError(err) {
				r.stopSnapshotMaintenance(err)
				return err
			}
			// 被pin/预算不足/退休拒绝等：本轮跳过，下轮再试。
			r.recordRetireRetry(err)
			continue
		}
		// 退休成功：摘除本分区索引并按固定锁序释放catalog代际根。
		root := r.retireSnapshotRoot(entry.generation)
		if err := r.releaseRetiredGenerationRoot(root); err != nil {
			// 文件已耐久删除，仅catalog根引用残留：记录但不重开退休（map已摘除）。
			r.recordRetireRetry(err)
		}
		retired++
	}
	return nil
}

// retireSnapshotRoot按"retireMu→snapshotRootsMu"固定锁序摘除某代的根句柄与manifest索引。
func (r *Runner) retireSnapshotRoot(generation [16]byte) storage.BodyProtection {
	r.snapshotRetireMu.Lock()
	defer r.snapshotRetireMu.Unlock()
	r.snapshotRootsMu.Lock()
	defer r.snapshotRootsMu.Unlock()
	root := r.snapshotRoots[generation]
	delete(r.snapshotRoots, generation)
	delete(r.snapshotRootManifests, generation)
	return root
}

// releaseRetiredGenerationRoot释放已退休代的catalog根；句柄缺失视为幂等成功。
func (r *Runner) releaseRetiredGenerationRoot(root storage.BodyProtection) error {
	if root == (storage.BodyProtection{}) {
		return nil
	}
	r.bodyStoreMu.RLock()
	catalog := r.catalog
	r.bodyStoreMu.RUnlock()
	if catalog == nil {
		return nil
	}
	if err := catalog.ReleaseGenerationRoot(root); err != nil && !errors.Is(err, storage.ErrBodyCatalogHandle) {
		return err
	}
	return nil
}

// isRetireTerminalError判定退休错误是否为必须停用本分区维护的未知/耐久错误。
func isRetireTerminalError(err error) bool {
	return snapshotOperationUnknown(err) || errors.Is(err, storage.ErrSnapshotRetirementArgument)
}

// stopSnapshotMaintenance缓存停用本分区维护的原因（未知/耐久错误）。
func (r *Runner) stopSnapshotMaintenance(err error) {
	r.snapshotRetireStopMu.Lock()
	defer r.snapshotRetireStopMu.Unlock()
	if r.snapshotRetireStop == nil {
		r.snapshotRetireStop = err
	}
}

// snapshotRetireStopped返回停用维护的缓存原因，未停用返回nil。
func (r *Runner) snapshotRetireStopped() error {
	r.snapshotRetireStopMu.Lock()
	defer r.snapshotRetireStopMu.Unlock()
	return r.snapshotRetireStop
}

// recordRetireRetry记录一次可重试的退休失败。仓库无文本日志通道，且分区观测使用固定
// StorageFailure标签集合（新增标签会牵动telemetry cardinality），故对预期内的可重试错误
// （被pin/预算不足/拒绝）保持静默——退休幂等，下一维护轮会再试。真正的耐久/未知错误
// 由stopSnapshotMaintenance缓存并通过Status.SnapshotMaintenanceStopped暴露。
func (r *Runner) recordRetireRetry(err error) {}

func bytesLess(a, b []byte) bool {
	for i := range a {
		if a[i] != b[i] {
			return a[i] < b[i]
		}
	}
	return false
}
