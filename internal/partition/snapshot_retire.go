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

// retireAnchoredSnapshotGenerations退休严格早于当前快照锚点的旧代，
// 每轮每分区最多maxRetire代。复用既有RetireSnapshotGeneration的owner/worker管线做
// 校验+耐久删除；成功后从snapshotRoots/snapshotRootManifests摘除并释放catalog代际根。
//
// 退休路径绝不触发BlockGC/Freeze/Runner.fail：未知或耐久错误只缓存到本分区维护状态并
// 停止后续维护。读者占用时继续下一候选，预算或仓库错误交给节点记录。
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

	// snapshotAnchor 只由 owner 读写。这里用已发布的位点初筛，
	// 实际退休前由 owner 重新核对当时的锚点与根表。
	index := r.Status().SnapshotIndex
	if index == 0 {
		return nil
	}
	type candidate struct {
		generation [16]byte
		index      uint64
	}
	var candidates []candidate
	r.snapshotRetireMu.Lock()
	r.snapshotRootsMu.Lock()
	for generation, manifest := range r.snapshotRootManifests {
		if manifest.Index >= index {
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
			if errors.Is(err, storage.ErrBodyCatalogHeld) || errors.Is(err, storage.ErrSnapshotRetirementCurrent) {
				continue
			}
			// 预算、取消和仓库校验错误都交给上层记录，避免末项失败被当成成功。
			return err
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

func bytesLess(a, b []byte) bool {
	for i := range a {
		if a[i] != b[i] {
			return a[i] < b[i]
		}
	}
	return false
}
