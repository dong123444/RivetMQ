package node

import (
	"context"
	"slices"

	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metaraft"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/partition"
	"github.com/dong123444/RivetMQ/internal/queue"
	"go.etcd.io/raft/v3/raftpb"
)

// syncGroupDataTarget仅接收受信线性Meta读取，不接受来自业务RPC的target或索引。
// 配置不一致必须等待真实成员调整；不能只替换摘要便声称本机配置已经就绪。
func (r *Runtime) syncGroupDataTarget(ctx context.Context, group *managedGroup, proof metaraft.ReadProof) error {
	if group == nil || !r.isGroupOpen(group) {
		return auth.ErrAuthorityUnavailable
	}
	query := metastore.Query{Kind: metastore.QueryQueueTopology, QueueUID: group.queueUID}
	verified, err := validateReadProof(proof, proof.RequestID, r.options.MetaIdentity(), query)
	if err != nil {
		return err
	}
	topology := verified.Value.Topology
	if !verified.Value.Found || topology == nil || validateTopologyMembers(*topology) != nil {
		return auth.ErrAuthorityUnavailable
	}
	part := findPartition(topology.Partitions, group.plan.scope.PartitionUID)
	if part == nil {
		return auth.ErrAuthorityUnavailable
	}
	plan, err := buildPartitionPlan(string(r.options.ClusterUID), string(r.options.NodeUID), topology.Definition, *part, topology.Nodes)
	if err != nil || plan.scope != group.plan.scope || plan.identity.ReplicaID != group.plan.identity.ReplicaID || plan.identity.DevelopmentSingleNode != group.plan.identity.DevelopmentSingleNode {
		return auth.ErrAuthorityUnavailable
	}
	for _, peer := range plan.peers {
		actual, err := r.routes.dataPeer(groupRouteScope(plan.scope), peer.NodeUID)
		if err != nil || actual.Endpoint != peer.Endpoint || actual.SAN != peer.SAN || actual.Fingerprint != peer.Fingerprint {
			return auth.ErrAuthorityUnavailable
		}
	}
	digest, err := meta.ServiceTargetPlacementDigest(*part)
	if err != nil {
		return err
	}
	target := queue.ServiceTarget{ClusterUID: string(r.options.ClusterUID), MetaGroupUID: string(r.options.MetaGroupUID), QueueUID: topology.Definition.UID, PartitionUID: part.UID, OwnerGroupUID: part.OwnerGroupUID, LifecycleEpoch: topology.Definition.LifecycleEpoch, PlacementEpoch: part.PlacementEpoch, PlacementDigest: digest}
	if !groupConfigurationServes(group.runner.Status(), target, plan.identity.InitialPeers, plan.identity.ReplicaID) {
		return auth.ErrAuthorityUnavailable
	}
	return group.runner.UpdateDataTarget(ctx, target, verified.ReadIndex)
}

func groupConfigurationServes(s partition.Status, target queue.ServiceTarget, voters []uint64, local uint64) bool {
	return s.Enabled && s.Fault == "" && !s.ResourceBlocked && configurationServes(s.ConfState, s.Membership, target, voters, local)
}

// 正式放置的业务接纳可跨 learner 和 joint；目标 floor 生效后只接受稳定新放置。
func configurationServes(c raftpb.ConfState, m queue.ReplicaMembershipRecord, target queue.ServiceTarget, voters []uint64, local uint64) bool {
	if c.AutoLeave || len(c.LearnersNext) != 0 || !slices.Contains(voters, local) {
		return false
	}
	stable := slices.Equal(c.Voters, voters) && len(c.Learners)+len(c.VotersOutgoing) == 0
	if m.Phase == 0 {
		return stable
	}
	if m.Floor.PlacementEpoch != target.PlacementEpoch || m.Floor.PlacementDigest != target.PlacementDigest || m.Floor.ClusterUID != target.ClusterUID || m.Floor.MetaGroupUID != target.MetaGroupUID || m.Floor.QueueUID != target.QueueUID || m.Floor.PartitionUID != target.PartitionUID || m.Floor.OwnerGroupUID != target.OwnerGroupUID {
		return false
	}
	if m.Phase == queue.ReplicaMembershipPrepared || m.Phase == queue.ReplicaMembershipSwitched {
		return stable
	}
	if m.Phase == queue.ReplicaMembershipLearner {
		return slices.Equal(c.Voters, voters) && len(c.VotersOutgoing) == 0 && slices.Equal(c.Learners, []uint64{m.Plan.NewReplicaID})
	}
	return m.Phase == queue.ReplicaMembershipJoint && slices.Equal(c.VotersOutgoing, voters) && len(c.Learners) == 0 && len(c.Voters) == 3 &&
		c.Voters[0] == m.Plan.Target[0].ReplicaID && c.Voters[1] == m.Plan.Target[1].ReplicaID && c.Voters[2] == m.Plan.Target[2].ReplicaID
}
