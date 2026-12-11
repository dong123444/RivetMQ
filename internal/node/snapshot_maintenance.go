package node

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/dong123444/RivetMQ/internal/logcodec"
)

// snapshotTickState记录某分区上一轮的apply位点与连续空闲轮数，用于"两轮不变"门控。
type snapshotTickState struct {
	applied         uint64
	unchangedRounds int
}

const (
	// defaultSnapshotMaintenanceInterval为开关置位但未指定间隔时的兜底节拍。
	defaultSnapshotMaintenanceInterval = 12 * time.Second
	// defaultGenesisSnapshotFloor是创世补齐（SnapshotIndex==0）时要求的最小apply位点。
	defaultGenesisSnapshotFloor = uint64(2048)
	// snapshotRetirePerPass每轮每分区最多退休的旧代数。
	snapshotRetirePerPass = 4
)

// snapshotMaintenance周期驱动各本地分区副本的"空闲→CreateSnapshot(含Compact)→代际退休"。
// 生命周期与coordinator一致：仅由r.ctx取消退出，不额外持有done通道（best-effort后台维护）。
func (r *Runtime) snapshotMaintenance() {
	if r == nil {
		return
	}
	interval := r.options.SnapshotMaintenanceInterval
	threshold := r.options.SnapshotMaintenanceThreshold
	if interval <= 0 || threshold == 0 {
		return // 关闭：默认不运行，由bootstrap/options显式开启。
	}
	if interval < time.Second {
		interval = defaultSnapshotMaintenanceInterval
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-r.ctx.Done():
			return
		case <-ticker.C:
			r.runSnapshotMaintenancePass(threshold)
		}
	}
}

// runSnapshotMaintenancePass逐分区门控并触发一次快照维护；任何单分区错误只影响该分区，下轮重试。
func (r *Runtime) runSnapshotMaintenancePass(threshold uint64) {
	if r.closing.Load() {
		return
	}
	r.groupsMu.RLock()
	groups := make([]*managedGroup, 0, len(r.groups))
	for _, g := range r.groups {
		groups = append(groups, g)
	}
	r.groupsMu.RUnlock()
	for _, g := range groups {
		if r.closing.Load() || r.ctx.Err() != nil {
			return
		}
		scope := g.plan.scope
		status := g.runner.Status()
		// 跟随副本可以压缩已持久、已提交且已应用的本地前缀，业务就绪条件仍由 Ready 表示。
		followingCaughtUp := status.FollowingLeader && status.Applied != 0 && status.Applied == status.Commit && status.Applied <= status.PersistedIndex
		if !status.Enabled || status.ResourceBlocked || g.retiring.Load() || (!status.Ready && !followingCaughtUp) {
			r.resetSnapshotTick(scope)
			continue
		}
		if status.SnapshotMaintenanceStopped {
			continue
		}
		// 空闲判定：无在途快照worker、无pending proposal。
		if status.SnapshotWorkers != 0 || status.PendingProposals != 0 {
			r.resetSnapshotTick(scope)
			continue
		}
		// 空闲判定：apply位点连续两轮不变。
		if !r.snapshotTickIdle(scope, status.Applied) {
			continue
		}
		// 触发阈值：Applied-SnapshotIndex>=threshold；或SnapshotIndex==0时创世补齐一次。
		build := status.SnapshotIndex != 0 && status.Applied >= status.SnapshotIndex && status.Applied-status.SnapshotIndex >= threshold
		genesis := status.SnapshotIndex == 0 && status.Applied > defaultGenesisSnapshotFloor
		if status.SnapshotIndex == 0 && !genesis {
			continue
		}
		// node级共享额度软门控：拿不到说明本节点快照饱和，本轮跳过；
		// CreateSnapshot/Compact自身仍按beginSnapshotWorker真实预留并释放额度。
		if !r.probeSnapshotCapacity() {
			continue
		}
		ctx, cancel := context.WithTimeout(r.ctx, intervalOfPass(r))
		// 先退休已有锚点以前的快照。即使不再写入或仓库已满，
		// 下一空闲轮也能清理积压及刚解除读取保护的快照。
		var err error
		if status.SnapshotIndex != 0 {
			err = g.runner.RetireAnchoredSnapshotGenerations(ctx, snapshotRetirePerPass)
		}
		if err == nil && (build || genesis) {
			if _, err = r.CreateSnapshot(ctx, scope); err == nil {
				r.resetSnapshotTick(scope)
			}
		}
		if err != nil && r.noteMaintenanceError(scope, err) {
			fmt.Fprintf(os.Stderr, "snapshot maintenance failed scope=%s err=%v\n", scope.PartitionUID, err)
		}
		cancel()
	}
}

// noteMaintenanceError 记录某分区最近一次维护错误；返回是否发生变化（变化才应打印）。
func (r *Runtime) noteMaintenanceError(scope logcodec.Scope, err error) bool {
	r.snapshotMaintainMu.Lock()
	defer r.snapshotMaintainMu.Unlock()
	key := string(scope.QueueUID) + "/" + string(scope.PartitionUID)
	if r.snapshotLastMaintErr == nil {
		r.snapshotLastMaintErr = make(map[string]string)
	}
	msg := err.Error()
	if r.snapshotLastMaintErr[key] == msg {
		return false
	}
	r.snapshotLastMaintErr[key] = msg
	return true
}

// probeSnapshotCapacity在不长期占用额度的前提下探测节点快照预算是否有余量。
// 真正额度由CreateSnapshot/Compact内部获取，此处仅避免在饱和时反复发起。
func (r *Runtime) probeSnapshotCapacity() bool {
	if r.snapshotBudget == nil {
		return true
	}
	if !r.snapshotBudget.TryAcquire() {
		return false
	}
	r.snapshotBudget.Release()
	return true
}

// snapshotTickIdle在apply位点连续两轮相同时返回true；位点变化则重置计数。
func (r *Runtime) snapshotTickIdle(scope logcodec.Scope, applied uint64) bool {
	r.snapshotMaintainMu.Lock()
	defer r.snapshotMaintainMu.Unlock()
	state := r.snapshotLastTick[scope]
	if state.applied != applied {
		r.snapshotLastTick[scope] = snapshotTickState{applied: applied, unchangedRounds: 0}
		return false
	}
	state.unchangedRounds++
	r.snapshotLastTick[scope] = state
	return state.unchangedRounds >= 1
}

// resetSnapshotTick清除某分区的空闲计数（不适用维护或被唤醒时重新观察）。
func (r *Runtime) resetSnapshotTick(scope logcodec.Scope) {
	r.snapshotMaintainMu.Lock()
	defer r.snapshotMaintainMu.Unlock()
	delete(r.snapshotLastTick, scope)
}

// intervalOfPass给单轮CreateSnapshot+退休一个有界超时，避免慢盘维护拖住tick。
func intervalOfPass(r *Runtime) time.Duration {
	interval := r.options.SnapshotMaintenanceInterval
	if interval <= 0 {
		interval = defaultSnapshotMaintenanceInterval
	}
	return interval
}
