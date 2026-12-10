package node

import (
	"context"
	"errors"
	"path/filepath"

	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/partition"
)

// 旧副本先封口并持久化本机独立记录，真实退出进程内 owner 后才可上报退役。
func (r *Runtime) retireLocalReplica(ctx context.Context, work metastore.ReplacementWork) error {
	claim := r.serviceClaim.Load()
	if claim == nil || r.nodeState == nil {
		return auth.ErrAuthorityUnavailable
	}
	proof, err := r.readOwnDataProof(ctx, metastore.Query{Kind: metastore.QueryOwnReplicaRetirement, ActionID: work.ActionID}, randomNonce())
	if err != nil {
		return err
	}
	view := proof.Value.ReplicaRetirement
	if view == nil || view.Validate(work.ActionID, r.options.NodeUID, proof.ReadIndex) != nil {
		return auth.ErrAuthorityUnavailable
	}
	intent := view.Cutover.Intent
	if intent.PartitionUID != work.PartitionUID || intent.OwnerGroupUID != work.OwnerGroupUID || intent.QueueUID != work.QueueUID {
		return partition.ErrPeerRejected
	}
	scope := logcodec.Scope{ClusterUID: string(intent.ClusterUID), QueueUID: intent.QueueUID, PartitionUID: intent.PartitionUID, OwnerGroupUID: intent.OwnerGroupUID}
	directory, err := replicaRetirementDirectory(r.options.DataDir, scope, intent.OldNodeUID, intent.OldReplicaID, view.Genesis)
	if err != nil {
		return errors.Join(partition.ErrPeerRejected, err)
	}
	marker := replicaRetirement{Scope: scope, NodeUID: intent.OldNodeUID, ActionID: intent.ActionID, ReplicaID: intent.OldReplicaID, PlacementEpoch: intent.SourcePlacementEpoch, Directory: filepath.Base(directory), PlanDigest: intent.PlanDigest, Cutover: view.Cutover.Execution.Position}
	lock := r.replicaLifecycleLock(directory)
	lock.Lock()
	defer lock.Unlock()
	if !r.replicaResumeCurrent(*claim) {
		return auth.ErrAuthorityUnavailable
	}
	existing, err := r.nodeState.findReplicaRetirement(scope, intent.OldReplicaID)
	if err != nil {
		return err
	}
	if existing != "" && existing != marker.Directory {
		return errors.New("已有退役标记指向不同的物理副本目录")
	}
	r.groupsMu.RLock()
	g := r.groups[scope]
	r.groupsMu.RUnlock()
	if g != nil {
		if g.plan.identity.ReplicaID != intent.OldReplicaID || partitionDirectoryForIdentity(r.options.DataDir, scope, g.plan.identity) != directory {
			return partition.ErrPeerRejected
		}
		g.retiring.Store(true)
		g.gate.stop()
		if g.joinGate != nil {
			g.joinGate.stop()
		}
	}
	if err := r.nodeState.persistReplicaRetirement(marker); err != nil {
		return err
	}
	if g != nil {
		if err := g.runner.Close(ctx); err != nil {
			return err
		}
		r.groupsMu.Lock()
		g.closed = true
		delete(r.groups, scope)
		r.groupsMu.Unlock()
	}
	r.routeRefreshMu.Lock()
	r.routes.remove(groupRouteScope(scope))
	r.routeRefreshMu.Unlock()
	if !r.replicaResumeCurrent(*claim) {
		return auth.ErrAuthorityUnavailable
	}
	receipt, err := r.sessionSigner.SignReplicaFenced(meta.ReplicaFencedReceipt{Claim: *claim, ActionID: intent.ActionID, AttemptID: intent.AttemptID, PlanDigest: intent.PlanDigest, OldReplicaID: intent.OldReplicaID, Cutover: marker.Cutover, Nonce: randomNonce()})
	if err != nil {
		return err
	}
	return r.sendReplicaExecution(ctx, receipt.Nonce, meta.AdvanceReplicaReplacementInput{Fenced: &receipt})
}

// replicaRetirementDirectory 从已验证的原始 Genesis 精确推导物理出生路径。
// Genesis 身份保留历史基础目录；之后出生的副本按自身 ReplicaID 隔离。
func replicaRetirementDirectory(root string, scope logcodec.Scope, node meta.NodeUID, replicaID uint64, genesis meta.DataGenesisOrigin) (string, error) {
	if replicaID == 0 || genesis.Validate() != nil || genesis.Scope != scope {
		return "", errors.New("退役目录缺少匹配的原始 Genesis 身份")
	}
	genesisIdentity := false
	for _, member := range genesis.Replicas {
		if member.ReplicaID != replicaID {
			continue
		}
		if member.NodeUID != node {
			return "", errors.New("退役 ReplicaID 属于不同的原始 Genesis 节点")
		}
		genesisIdentity = true
		break
	}
	if genesisIdentity {
		return partitionDirectory(root, scope), nil
	}
	return partitionDirectoryForReplicaID(root, scope, replicaID), nil
}
