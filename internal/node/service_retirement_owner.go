package node

import (
	"context"
	"slices"

	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/raftplane"
)

// resolveServiceRetirementOwner 只在同一个 Meta 线性读取中验证当前承载、历史闭包和更高代来源。
func (r *Runtime) resolveServiceRetirementOwner(ctx context.Context, peer raftplane.Peer, c meta.ServiceRetirementControl) (*managedGroup, []uint64, error) {
	if c.Owner != r.options.NodeUID || c.BootstrapDigest != r.options.metaBootstrapDigest() || peer.NodeUID != string(c.Coordinator.Instance.NodeUID) || r.metaReplica(c.Coordinator.Instance.NodeUID) == 0 || c.Verify() != nil {
		return nil, nil, auth.ErrPermissionDenied
	}
	fixed, ok := r.trustedPeer(peer.NodeUID)
	if !ok || peer.Endpoint != fixed.Endpoint || peer.SAN != fixed.SAN || peer.Fingerprint != fixed.Fingerprint {
		return nil, nil, auth.ErrPermissionDenied
	}
	g := r.groupForQueuePart(c.Target.QueueUID, c.Target.PartitionUID)
	if g == nil || !r.isGroupOpen(g) || g.plan.scope.OwnerGroupUID != c.Target.OwnerGroupUID || g.plan.identity.ReplicaID != c.ReplicaID {
		return nil, nil, auth.ErrAuthorityUnavailable
	}
	status := g.runner.Status()
	if !status.Ready || !status.Leader || status.ConfState.AutoLeave || len(status.ConfState.VotersOutgoing)+len(status.ConfState.LearnersNext)+len(status.ConfState.Learners) != 0 {
		return nil, nil, auth.ErrAuthorityUnavailable
	}
	q := metastore.OwnDataControlQuery{Coordinator: c.Coordinator, QueueUID: c.Target.QueueUID, PartitionUID: c.Target.PartitionUID, Retirement: &c}
	proof, err := r.readOwnDataProof(ctx, metastore.Query{Kind: metastore.QueryOwnDataControl, OwnDataControl: &q}, randomNonce())
	if err != nil {
		return nil, nil, err
	}
	claim := r.serviceClaim.Load()
	if claim == nil || proof.Value.OwnDataControl == nil || !proof.Value.Found || proof.Value.Topology == nil || proof.Value.Meta.BootstrapDigest != c.BootstrapDigest ||
		proof.ReadIndex < max(c.Coordinator.Position.Index, c.Marker.Position.Index, claim.Position.Index) {
		return nil, nil, auth.ErrAuthorityUnavailable
	}
	bound := proof.Value.OwnDataControl
	digest, err := metastore.OwnDataControlDigest(*claim, q)
	if err != nil || bound.RequestDigest != digest || bound.CoordinatorNode.UID != c.Coordinator.Instance.NodeUID || bound.CoordinatorNode.Endpoints.Raft != peer.Endpoint || bound.CoordinatorNode.Binding.SAN != peer.SAN || bound.CoordinatorNode.Binding.Fingerprint != peer.Fingerprint {
		return nil, nil, auth.ErrAuthorityUnavailable
	}
	part := findPartition(proof.Value.Topology.Partitions, c.Target.PartitionUID)
	if part == nil {
		return nil, nil, auth.ErrAuthorityUnavailable
	}
	plan, err := buildPartitionPlan(c.Target.ClusterUID, string(r.options.NodeUID), proof.Value.Topology.Definition, *part, proof.Value.Topology.Nodes)
	if err != nil || plan.scope != g.plan.scope || plan.identity.ReplicaID != c.ReplicaID || !slices.Equal(status.ConfState.Voters, plan.identity.InitialPeers) {
		return nil, nil, auth.ErrAuthorityUnavailable
	}
	if err := r.syncGroupDataTarget(ctx, g, proof); err != nil {
		return nil, nil, err
	}
	return g, plan.identity.InitialPeers, nil
}
