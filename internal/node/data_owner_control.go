package node

import (
	"context"
	"slices"

	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/raftplane"
)

// 纯DATA owner只读取当前签名控制所需的单目标投影，不具有一般Meta查询入口。
func (r *Runtime) resolveDataOwnerTargetControl(ctx context.Context, peer raftplane.Peer, c meta.ServiceTargetControl, updateTarget bool) (localServiceCapabilityBinding, error) {
	if c.Owner != r.options.NodeUID || r.metaReplica(c.Coordinator.Instance.NodeUID) == 0 || c.Coordinator.Instance.NodeUID != meta.NodeUID(peer.NodeUID) {
		return localServiceCapabilityBinding{}, auth.ErrPermissionDenied
	}
	fixed, ok := r.trustedPeer(peer.NodeUID)
	if !ok || peer.Endpoint != fixed.Endpoint || peer.SAN != fixed.SAN || peer.Fingerprint != fixed.Fingerprint {
		return localServiceCapabilityBinding{}, auth.ErrPermissionDenied
	}
	q := metastore.Query{Kind: metastore.QueryOwnDataControl, OwnDataControl: &metastore.OwnDataControlQuery{Coordinator: c.Coordinator, QueueUID: c.Target.QueueUID, PartitionUID: c.Target.PartitionUID, Target: &c}}
	proof, err := r.readOwnDataProof(ctx, q, randomNonce())
	if err != nil {
		return localServiceCapabilityBinding{}, err
	}
	v := proof.Value
	if v.OwnDataControl == nil || v.Topology == nil || validateTopologyMembers(*v.Topology) != nil || v.OwnDataControl.CoordinatorNode.Endpoints.Raft != peer.Endpoint || v.OwnDataControl.CoordinatorNode.Binding.SAN != peer.SAN || v.OwnDataControl.CoordinatorNode.Binding.Fingerprint != peer.Fingerprint {
		return localServiceCapabilityBinding{}, auth.ErrAuthorityUnavailable
	}
	part := findPartition(v.Topology.Partitions, c.Target.PartitionUID)
	if part == nil {
		return localServiceCapabilityBinding{}, auth.ErrAuthorityUnavailable
	}
	plan, err := buildPartitionPlan(string(r.options.ClusterUID), string(r.options.NodeUID), v.Topology.Definition, *part, v.Topology.Nodes)
	if err != nil || plan.identity.ReplicaID != c.OwnerReplicaID {
		return localServiceCapabilityBinding{}, auth.ErrAuthorityUnavailable
	}
	r.groupsMu.RLock()
	g := r.groups[plan.scope]
	valid := g != nil && !g.closed && g.runner != nil && g.plan.identity.ReplicaID == plan.identity.ReplicaID
	r.groupsMu.RUnlock()
	if !valid || !groupConfigurationServes(g.runner.Status(), c.Target, plan.identity.InitialPeers, c.OwnerReplicaID) {
		return localServiceCapabilityBinding{}, auth.ErrAuthorityUnavailable
	}
	if updateTarget {
		if err := r.syncGroupDataTarget(ctx, g, proof); err != nil {
			return localServiceCapabilityBinding{}, err
		}
	}
	claim := c.Grant.Claim
	input := queue.ServiceCapabilityInput{Fence: queue.ServiceFenceInput{Token: queue.ServiceToken{ClusterUID: string(claim.ClusterUID), MetaGroupUID: string(claim.MetaGroupUID), NodeUID: string(claim.Instance.NodeUID), Epoch: claim.Instance.ServiceEpoch, BootID: claim.Instance.BootID, PublicKey: claim.PublicKey}, ClaimActionID: string(claim.ActionID), ClaimPosition: claim.Position}, GrantActionID: string(c.Grant.ActionID), GrantPosition: c.Grant.Position, Target: c.Target}
	return localServiceCapabilityBinding{group: g, input: input, peers: slices.Clone(plan.identity.InitialPeers)}, nil
}
