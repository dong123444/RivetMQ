package node

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sort"
	"time"

	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/partition"
)

// 连续两轮在同一轮运行、同一任期内可用，才开始周期维护。
type snapshotTickState struct {
	runID                [16]byte
	epoch, term, applied uint64
	leader               bool
	anchor               uint64
	dueRounds            int
}

const (
	// defaultSnapshotMaintenanceInterval为开关置位但未指定间隔时的兜底节拍。
	defaultSnapshotMaintenanceInterval = 12 * time.Second
	// defaultGenesisSnapshotFloor是创世补齐（SnapshotIndex==0）时要求的最小apply位点。
	defaultGenesisSnapshotFloor = uint64(2048)
	// snapshotRetirePerPass每轮每分区最多退休的旧代数。
	snapshotRetirePerPass = 4
	// 观察间隔不是磁盘操作时限。退役和构建单独计时，慢盘仍受取消及进度监测约束。
	snapshotMaintenanceTimeout = time.Minute
	// 连续四轮达到构建阈值仍未推进，仅在同一锚点上告警一次。
	snapshotDelayWarningRounds = 4
)

// snapshotMaintenance周期驱动各本地分区副本的旧代退役与快照构建。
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
	// 同机三个进程共用磁盘和 CPU。按同一时钟和固定成员顺序错开，
	// 慢轮结束后从当前时间重新排期，不补跑已经错过的轮次。
	rank, slots := snapshotHostSlot(r.options)
	if slots == 1 {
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
	cursor := 0
	for {
		delay := interval - time.Duration(time.Now().UnixNano()%int64(interval))
		timer := time.NewTimer(delay)
		select {
		case <-r.ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
			if time.Now().UnixNano()/int64(interval)%slots == rank {
				r.runSnapshotMaintenanceTurn(threshold, &cursor)
			}
		}
	}
}

// Meta 成员按 ReplicaID 严格递增。独立主机和数据专用节点沿用本机节拍。
func snapshotHostSlot(o Options) (rank, slots int64) {
	if o.DevelopmentSingleHost && len(o.MetaPeers) == 3 {
		for i, peer := range o.MetaPeers {
			if peer.NodeUID == o.NodeUID {
				return int64(i), int64(len(o.MetaPeers))
			}
		}
	}
	return 0, 1
}

// runSnapshotMaintenancePass逐分区门控并触发一次快照维护；任何单分区错误只影响该分区，下轮重试。
func (r *Runtime) runSnapshotMaintenancePass(threshold uint64) {
	r.runSnapshotMaintenanceTurn(threshold, nil)
}

// 同机轮转时按稳定顺序选择本轮起点，避免热点分区一直抢先。
func snapshotTurnStart(groups []*managedGroup, cursor *int) int {
	if cursor == nil || len(groups) == 0 {
		return 0
	}
	sort.Slice(groups, func(i, j int) bool {
		a, b := groups[i].plan.scope, groups[j].plan.scope
		if a.QueueUID != b.QueueUID {
			return a.QueueUID < b.QueueUID
		}
		return a.PartitionUID < b.PartitionUID
	})
	return *cursor % len(groups)
}

func (r *Runtime) runSnapshotMaintenanceTurn(threshold uint64, cursor *int) {
	if r.closing.Load() {
		return
	}
	r.groupsMu.RLock()
	groups := make([]*managedGroup, 0, len(r.groups))
	for _, g := range r.groups {
		groups = append(groups, g)
	}
	r.groupsMu.RUnlock()
	start := snapshotTurnStart(groups, cursor)
	canBuild := true
	for offset := range groups {
		index := (start + offset) % len(groups)
		g := groups[index]
		if r.closing.Load() || r.ctx.Err() != nil {
			return
		}
		scope := g.plan.scope
		status := g.runner.Status()
		if g.retiring.Load() {
			r.resetSnapshotTick(scope)
			continue
		}
		due := snapshotBuildDue(status, threshold)
		// 本轮构建名额已用完时仍观察运行身份、清理旧代，不累计延迟告警。
		ready, warn := r.snapshotTickReady(scope, status, due && canBuild)
		if warn {
			fmt.Fprintf(os.Stderr, "snapshot maintenance delayed scope=%s applied=%d snapshot=%d workers=%d\n",
				scope.PartitionUID, status.Applied, status.SnapshotIndex, status.SnapshotWorkers)
		}
		if !ready || status.SnapshotWorkers != 0 || (status.SnapshotIndex == 0 && !due) {
			continue
		}
		if !r.probeSnapshotCapacity() {
			continue
		}
		// 即使没有新写入，仍分轮清理积压或刚解除读取保护的旧代。
		var retireErr, buildErr error
		if status.SnapshotIndex != 0 {
			ctx, cancel := context.WithTimeout(r.ctx, snapshotMaintenanceTimeout)
			retireErr = g.runner.RetireAnchoredSnapshotGenerations(ctx, snapshotRetirePerPass)
			cancel()
		}
		// 只对单纯超时继续构建。混有耐久错误的组合错误不得按超时放行。
		if due && canBuild && (retireErr == nil || retireErr == context.DeadlineExceeded) {
			if cursor != nil {
				*cursor = index + 1
				canBuild = false
			}
			ctx, cancel := context.WithTimeout(r.ctx, snapshotMaintenanceTimeout)
			buildErr = r.buildMaintenanceSnapshot(ctx, g, status)
			cancel()
			if buildErr != nil {
				buildErr = fmt.Errorf("构建快照: %w", buildErr)
			}
		}
		if retireErr != nil {
			retireErr = fmt.Errorf("退役旧代: %w", retireErr)
		}
		if err := errors.Join(retireErr, buildErr); r.noteMaintenanceError(scope, err) {
			fmt.Fprintf(os.Stderr, "snapshot maintenance failed scope=%s err=%v\n", scope.PartitionUID, err)
		}
	}
}

func snapshotBuildDue(s partition.Status, threshold uint64) bool {
	if s.SnapshotIndex == 0 {
		return s.Applied > defaultGenesisSnapshotFloor
	}
	return s.Applied >= s.SnapshotIndex && s.Applied-s.SnapshotIndex >= threshold
}

func (r *Runtime) buildMaintenanceSnapshot(ctx context.Context, g *managedGroup, observed partition.Status) error {
	done, err := r.beginOperation(ctx)
	if err != nil {
		return err
	}
	defer done()
	// 慢盘退役期间分区可能已被替换、换主或安装快照。只操作原先观察的副本。
	s := g.runner.Status()
	if g.retiring.Load() || r.group(g.plan.scope) != g || !snapshotStatusReady(s) ||
		s.RunID != observed.RunID || s.Epoch != observed.Epoch || s.Term != observed.Term ||
		s.Leader != observed.Leader || s.SnapshotIndex != observed.SnapshotIndex {
		return nil
	}
	_, err = g.runner.CreateSnapshot(ctx, partition.DefaultSnapshotCandidateLimits())
	return err
}

// noteMaintenanceError 记录某分区最近一次维护错误；返回是否发生变化（变化才应打印）。
func (r *Runtime) noteMaintenanceError(scope logcodec.Scope, err error) bool {
	r.snapshotMaintainMu.Lock()
	defer r.snapshotMaintainMu.Unlock()
	key := string(scope.QueueUID) + "/" + string(scope.PartitionUID)
	if err == nil {
		delete(r.snapshotLastMaintErr, key)
		return false
	}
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
// 真正额度由构建和退役内部获取，此处仅避免在饱和时反复发起。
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

func snapshotStatusReady(s partition.Status) bool {
	return s.Enabled && !s.ResourceBlocked && !s.SnapshotMaintenanceStopped && (s.Ready || s.FollowingLeader) &&
		s.Applied != 0 && s.Applied == s.Commit && s.Applied <= s.PersistedIndex
}

// 冷启动、换主或安装快照后重新观察。owner 固定已提交且持久的状态，
// 新提议及已应用位置前进都不影响捕获该前缀，持续写入时无需等待空闲。
func (r *Runtime) snapshotTickReady(scope logcodec.Scope, s partition.Status, due bool) (ready, warn bool) {
	r.snapshotMaintainMu.Lock()
	defer r.snapshotMaintainMu.Unlock()
	if !snapshotStatusReady(s) {
		delete(r.snapshotLastTick, scope)
		return false, false
	}
	prev, seen := r.snapshotLastTick[scope]
	next := snapshotTickState{runID: s.RunID, epoch: s.Epoch, term: s.Term, applied: s.Applied, leader: s.Leader, anchor: s.SnapshotIndex}
	ready = seen && prev.runID == s.RunID && prev.epoch == s.Epoch &&
		prev.term == s.Term && prev.leader == s.Leader && prev.applied <= s.Applied
	if due {
		next.dueRounds = 1
		if ready && prev.anchor == s.SnapshotIndex {
			next.dueRounds = min(prev.dueRounds+1, snapshotDelayWarningRounds+1)
		}
		warn = next.dueRounds == snapshotDelayWarningRounds
	}
	r.snapshotLastTick[scope] = next
	return ready, warn
}

// resetSnapshotTick清除即将退出的分区观测。
func (r *Runtime) resetSnapshotTick(scope logcodec.Scope) {
	r.snapshotMaintainMu.Lock()
	defer r.snapshotMaintainMu.Unlock()
	delete(r.snapshotLastTick, scope)
}
