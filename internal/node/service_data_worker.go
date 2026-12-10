package node

import (
	"context"
	"sort"
	"time"

	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metaraft"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/queue"
)

type serviceTargetCursor struct {
	grant  meta.ActionID
	offset int
}

// serviceDataCoordinationWorker单任务有界运行，不在Meta或Data owner回调内等待网络。
// 目标扫描游标由本worker独占；每轮至多处理一个subject的一个当前target。
func (r *Runtime) serviceDataCoordinationWorker() {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	var lastNode meta.NodeUID
	cursors := make(map[meta.NodeUID]serviceTargetCursor)
	for {
		select {
		case <-r.externalCtx.Done():
			return
		case <-r.ctx.Done():
			return
		case <-ticker.C:
		}
		if r.externalSealed.Load() || r.closing.Load() {
			return
		}
		if r.serviceDataPausedForTest.Load() || !r.registered.Load() {
			continue
		}
		_ = r.reconcileLocalDataAuthority(r.externalCtx)
		// 自身授权读写慢或失败时，仍给全局目标一个独立的有界机会。
		if runner := r.meta.Load(); runner != nil && runner.Status().Leader && !r.closing.Load() {
			ctx, cancel := context.WithTimeout(r.externalCtx, 4*time.Second)
			_ = r.reconcileNextServiceDataTarget(ctx, &lastNode, cursors)
			cancel()
		}
	}
}

func (r *Runtime) reconcileLocalDataAuthority(ctx context.Context) error {
	queues, err := r.dataAuthorityQueueUIDs()
	if err != nil || len(queues) == 0 {
		return err
	}
	if _, err := r.reconcileOwnDataGrant(ctx, queues); err != nil {
		return err
	}
	return r.refreshDataAuthority(ctx, queues)
}

func (r *Runtime) reconcileNextServiceDataTarget(ctx context.Context, last *meta.NodeUID, cursors map[meta.NodeUID]serviceTargetCursor) error {
	runner := r.meta.Load()
	if runner == nil {
		return metaraft.ErrClosed
	}
	status := runner.Status()
	if !status.Ready || !status.Leader {
		return metaraft.ErrNotLeader
	}
	directory, err := runner.ReadLinearizable(ctx, metaraft.ReadRequest{RequestID: randomNonce(), Query: metastore.Query{Kind: metastore.QueryClusterNodes}})
	if err != nil {
		return err
	}
	nodes := directory.Value.Nodes
	if !directory.Value.Found || len(nodes) > metastore.MaxClusterNodes {
		return auth.ErrAuthorityUnavailable
	}
	active := make(map[meta.NodeUID]bool, len(nodes))
	for _, node := range nodes {
		active[node.UID] = true
	}
	for node := range cursors {
		if !active[node] {
			delete(cursors, node)
		}
	}
	if len(nodes) == 0 {
		return nil
	}
	i := sort.Search(len(nodes), func(i int) bool { return nodes[i].UID > *last })
	if i == len(nodes) {
		i = 0
	}
	node := nodes[i]
	*last = node.UID // 先推进，单节点失败不能永久饿死其他节点。
	if node.State != meta.NodeActive {
		return nil
	}
	session, err := runner.ReadLinearizable(ctx, metaraft.ReadRequest{RequestID: randomNonce(), Query: metastore.Query{Kind: metastore.QueryServiceSession, NodeUID: node.UID}})
	if err != nil {
		return err
	}
	if !session.Value.Found || session.Value.ServiceSession == nil {
		return nil
	}
	planProof, err := runner.ReadLinearizable(ctx, metaraft.ReadRequest{RequestID: randomNonce(), Query: metastore.Query{Kind: metastore.QueryServiceDataPlan, Instance: session.Value.ServiceSession.Instance}})
	if err != nil {
		return err
	}
	plan := planProof.Value.ServiceDataPlan
	if !planProof.Value.Found || plan == nil || plan.Grant == nil {
		return nil
	}
	grant := plan.Grant
	cursor := cursors[node.UID]
	if cursor.grant != grant.ActionID {
		cursor = serviceTargetCursor{grant: grant.ActionID}
	}
	observed := make(map[queue.ServiceTarget]bool, len(plan.Ledger.Targets))
	for i, target := range plan.Ledger.Targets {
		observed[target] = len(plan.Ledger.ObservedPositions) == len(plan.Ledger.Targets) && plan.Ledger.ObservedPositions[i] != (queue.Position{})
	}
	for checked := 0; checked < len(grant.Targets); checked++ {
		index := (cursor.offset + checked) % len(grant.Targets)
		target := grant.Targets[index]
		if observed[target] {
			continue
		}
		cursor.offset = (index + 1) % len(grant.Targets)
		cursors[node.UID] = cursor
		return r.reconcileServiceDataTarget(ctx, *grant, target)
	}
	cursors[node.UID] = cursor
	return nil
}
