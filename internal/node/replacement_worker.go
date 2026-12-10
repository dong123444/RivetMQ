package node

import (
	"context"
	"errors"
	"path/filepath"
	"sort"

	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metaraft"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/partition"
	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/raftplane"
)

// 分配页唤醒本机执行者。每轮最多处理一个已提交的原意图，用分区游标轮转，
// 使不可达目标不阻塞其他队列，并让慢网络调用独立于正常授权和路由刷新。
func (r *Runtime) scheduleReplacementWork(work []metastore.ReplacementWork) {
	if len(work) == 0 || r.ctx == nil || r.serviceClaim.Load() == nil || r.externalSealed.Load() || r.replacementPausedForTest.Load() || !r.replacementWorking.CompareAndSwap(false, true) {
		return
	}
	done, err := r.beginOperation(r.ctx)
	if err != nil {
		r.replacementWorking.Store(false)
		return
	}
	i := sort.Search(len(work), func(i int) bool { return work[i].PartitionUID > r.replacementCursor })
	if i == len(work) {
		i = 0
	}
	item := work[i]
	r.replacementCursor = item.PartitionUID
	go func() {
		defer done()
		defer r.replacementWorking.Store(false)
		ctx, cancel := context.WithTimeout(r.ctx, creationProofTTL)
		defer cancel()
		// 下轮重新读取原动作和真实持久步骤；本地接纳与未知结果均不能计作完成。
		_ = r.advanceLocalReplacement(ctx, item)
	}()
}

func (r *Runtime) advanceLocalReplacement(ctx context.Context, w metastore.ReplacementWork) error {
	if w.NodeUID != r.options.NodeUID || w.ActionID == "" {
		return partition.ErrPeerRejected
	}
	if w.Retiring {
		return r.retireLocalReplica(ctx, w)
	}
	g := r.groupForQueuePart(w.QueueUID, w.PartitionUID)
	if w.Joining {
		if g == nil {
			_, err := r.openReplicaJoin(ctx, w.ActionID)
			return err
		}
		if g.plan.identity.Join == nil || g.plan.identity.Join.OperationID != string(w.ActionID) {
			return partition.ErrPeerRejected
		}
		_, record, err := g.runner.ObserveReplicaMembership(ctx, g.plan.joinContract)
		if err != nil {
			return err
		}
		if record.Phase == queue.ReplicaMembershipSwitched {
			q, report, err := r.readReplicaCatchUp(ctx, w.ActionID, g, record.Phase)
			if err != nil {
				return err
			}
			return r.recordReplicaProgress(ctx, q, report)
		}
		if record.Phase == queue.ReplicaMembershipJoint && g.runner.Status().Leader {
			return r.promoteReplacement(ctx, w, g, queue.ReplicaMembershipSwitched)
		}
		return nil
	}
	if g == nil {
		return partition.ErrNotReady
	}
	routing := g.membershipRouting.Load()
	if routing != nil && routing.plan.OperationID == string(w.ActionID) && !g.runner.Status().Leader {
		return nil
	}
	plan, gate, err := r.loadReplicaMembershipPreparation(ctx, w.ActionID, g)
	if err != nil {
		return err
	}
	defer gate.stop()
	if !g.runner.Status().Leader {
		return nil
	}
	_, record, err := g.runner.ObserveReplicaMembership(ctx, plan)
	var next queue.ReplicaMembershipPhase
	switch {
	case errors.Is(err, partition.ErrNotReady):
		next = queue.ReplicaMembershipPrepared
	case err != nil:
		return err
	case record.Phase == queue.ReplicaMembershipPrepared:
		next = queue.ReplicaMembershipLearner
	case record.Phase == queue.ReplicaMembershipLearner || record.Phase == queue.ReplicaMembershipJoint:
		return r.promoteReplacement(ctx, w, g, record.Phase+1)
	default:
		return nil
	}
	_, err = g.runner.ProposeReplicaMembership(ctx, plan, next, gate)
	return err
}

// 待退役目录由已应用的正式切换提示纳入库存，任何路径均不因此被打开。
func (r *Runtime) includeRetiringInventory(work []metastore.ReplacementWork, known map[string]struct{}) {
	for _, w := range work {
		if !w.Retiring || w.NodeUID != r.options.NodeUID || w.OwnerGroupUID == "" {
			continue
		}
		scope := logcodec.Scope{ClusterUID: string(r.options.ClusterUID), QueueUID: w.QueueUID, PartitionUID: w.PartitionUID, OwnerGroupUID: w.OwnerGroupUID}
		directory := partitionDirectory(r.options.DataDir, scope)
		if w.RetiringJoinedReplicaID != 0 {
			directory = partitionDirectoryForReplicaID(r.options.DataDir, scope, w.RetiringJoinedReplicaID)
		}
		known[filepath.Base(directory)] = struct{}{}
	}
}

func (r *Runtime) promoteReplacement(ctx context.Context, w metastore.ReplacementWork, g *managedGroup, phase queue.ReplicaMembershipPhase) error {
	plan, gate, err := r.loadReplicaPromotionGate(ctx, w.ActionID, g, phase)
	if err != nil {
		return err
	}
	proof := gate.(*replicaPromotionGate)
	if err := r.recordReplicaProgress(ctx, proof.q, proof.report); err != nil {
		return err
	}
	_, err = g.runner.ProposeReplicaMembership(ctx, plan, phase, gate)
	return err
}

// 持久进度由固定 Meta leader 接纳，回包不提供业务资格。提交结果丢失后，下一轮
// 只根据仍活动的原意图和重新观察到的持久阶段进行协调。
func (r *Runtime) recordReplicaProgress(ctx context.Context, q meta.ReplicaCatchUpRequest, report meta.ReplicaCatchUpReport) error {
	return r.sendReplicaExecution(ctx, q.Nonce, meta.AdvanceReplicaReplacementInput{Request: q, Report: report})
}

func (r *Runtime) sendReplicaExecution(ctx context.Context, nonce [16]byte, input meta.AdvanceReplicaReplacementInput) error {
	var replica uint64
	var leader string
	if runner := r.meta.Load(); runner != nil {
		replica = runner.Status().LeaderID
		leader = r.peerForReplica(replica)
	} else {
		p, err := r.ReadNodeBootstrap(ctx)
		if err != nil {
			return err
		}
		if p.Proof == nil {
			return metaraft.ErrNotLeader
		}
		replica, leader = p.Proof.ReplicaID, p.FromNodeUID
	}
	if replica == 0 || r.metaReplica(meta.NodeUID(leader)) != replica {
		return metaraft.ErrNotLeader
	}
	req := raftplane.ServiceLifecycleRequest{Kind: raftplane.ServiceLifecycleReplicaProgress, ReplicaProgress: &input, Bootstrap: raftplane.BootstrapRequest{ClusterUID: string(r.options.ClusterUID), MetaGroupUID: string(r.options.MetaGroupUID), FromNodeUID: string(r.options.NodeUID), FromBootID: r.bootID, ToNodeUID: leader, ControllerReplicaID: replica, Nonce: nonce, MetaBootstrapDigest: r.options.metaBootstrapDigest()}}
	if leader == string(r.options.NodeUID) {
		peer, ok := r.trustedPeer(leader)
		if !ok {
			return partition.ErrPeerRejected
		}
		_, err := r.HandleServiceLifecycle(ctx, peer, req)
		return err
	}
	_, err := r.client.ServiceLifecycle(ctx, req)
	return err
}
