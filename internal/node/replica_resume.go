package node

import (
	"context"
	"slices"

	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/partition"
	"github.com/dong123444/RivetMQ/internal/storage"
)

// resumePartitionPlan取当前正式放置和切换证据，同时保留磁盘所需的原始成员身份。
func (r *Runtime) resumePartitionPlan(ctx context.Context, part meta.PartitionDefinition, initial partitionPlan) (partitionPlan, *replicaMembershipRouting, partition.ReplicaJoinGate, error) {
	claim := r.serviceClaim.Load()
	if claim == nil || claim.Instance.BootID != r.bootID {
		return partitionPlan{}, nil, nil, auth.ErrAuthorityUnavailable
	}
	proof, err := r.readMetaWithID(ctx, metastore.Query{Kind: metastore.QueryQueueTopology, QueueUID: part.QueueUID}, randomNonce())
	if err != nil {
		return partitionPlan{}, nil, nil, err
	}
	t := proof.Value.Topology
	if !proof.Value.Found || t == nil {
		return partitionPlan{}, nil, nil, auth.ErrAuthorityUnavailable
	}
	current := findPartition(t.Partitions, part.UID)
	if current == nil || current.PlacementEpoch != part.PlacementEpoch || current.OwnerGroupUID != part.OwnerGroupUID || !slices.Equal(current.Replicas, part.Replicas) || t.Creation == nil {
		return partitionPlan{}, nil, nil, auth.ErrAuthorityUnavailable
	}
	var original []meta.ReplicaReadiness
	for _, receipt := range t.Receipts {
		if receipt.Scope == initial.scope {
			original = append(original, receipt)
		}
	}
	genesis, err := meta.DataGenesisFromReadiness(initial.scope, t.Creation.AttemptID, original)
	if err != nil {
		return partitionPlan{}, nil, nil, err
	}
	var cut *metastore.ReplicaCutoverView
	for i := range t.Cutovers {
		if t.Cutovers[i].Intent.PartitionUID == part.UID {
			cut = &t.Cutovers[i]
			break
		}
	}
	if cut == nil || cut.Validate(*current, genesis) != nil || cut.Execution.Position.Index > proof.AppliedIndex {
		return partitionPlan{}, nil, nil, auth.ErrAuthorityUnavailable
	}
	p := cut.Execution.Evidence.Report.Record.Plan
	id := initial.identity
	id.InitialPeers = slices.Clone(p.GenesisPeers[:])
	routing := &replicaMembershipRouting{plan: p, bindings: slices.Clone(initial.bindings), peers: slices.Clone(initial.peers)}
	oldUID := cut.Intent.OldNodeUID
	if old, ok := r.trustedPeer(string(oldUID)); ok {
		routing.peers = append(routing.peers, old)
		routing.bindings = append(routing.bindings, partition.PeerBinding{NodeUID: old.NodeUID, ReplicaID: p.OldReplicaID})
	} else if cut.OldNode.UID == oldUID {
		if old, err := r.trustedTopologyPeer(cut.OldNode); err == nil {
			routing.peers = append(routing.peers, old)
			routing.bindings = append(routing.bindings, partition.PeerBinding{NodeUID: old.NodeUID, ReplicaID: p.OldReplicaID})
		}
	}
	plan := initial
	plan.identity = id
	plan.bindings = nil
	var gate partition.ReplicaJoinGate
	if !slices.Contains(id.InitialPeers, id.ReplicaID) {
		var birth *meta.ReplicaReplacementRecord
		for i := range t.Births {
			b := &t.Births[i]
			if b.TargetReplicaID != id.ReplicaID {
				continue
			}
			if birth != nil || b.Validate() != nil || b.ClusterUID != r.options.ClusterUID || b.MetaGroupUID != r.options.MetaGroupUID || b.QueueUID != part.QueueUID || b.PartitionUID != part.UID || b.OwnerGroupUID != part.OwnerGroupUID || b.TargetNodeUID != r.options.NodeUID || b.TargetPlacementEpoch > part.PlacementEpoch {
				return partitionPlan{}, nil, nil, auth.ErrAuthorityUnavailable
			}
			birth = b
		}
		if birth == nil {
			return partitionPlan{}, nil, nil, auth.ErrAuthorityUnavailable
		}
		plan.identity.Join = &storage.ReplicaJoinOrigin{OperationID: string(birth.ActionID), AttemptID: [16]byte(birth.AttemptID), PlanDigest: birth.PlanDigest, NodeUID: string(r.options.NodeUID), SourcePlacementEpoch: birth.SourcePlacementEpoch, GenesisIndex: p.GenesisPosition.Index}
		for _, m := range birth.SourceReplicas {
			plan.bindings = append(plan.bindings, partition.PeerBinding{NodeUID: string(m.NodeUID), ReplicaID: m.ReplicaID})
		}
		expected := partition.ReplicaJoinAdmission{Scope: initial.scope, ReplicaID: id.ReplicaID, InitialPeers: id.InitialPeers, SourceBindings: plan.bindings, Origin: *plan.identity.Join}
		gate = &replicaResumeGate{expected: expected, current: func() bool { return r.replicaResumeCurrent(*claim) }}
		plan.joinContract = p
	} else {
		for _, m := range genesis.Replicas {
			plan.bindings = append(plan.bindings, partition.PeerBinding{NodeUID: string(m.NodeUID), ReplicaID: m.ReplicaID})
		}
	}
	path := partitionDirectoryForIdentity(r.options.DataDir, plan.scope, plan.identity)
	hasWAL, err := hasAuthoritativeWAL(path)
	if err != nil {
		return partitionPlan{}, nil, nil, err
	}
	if !hasWAL {
		return partitionPlan{}, nil, nil, partition.ErrNotReady
	}
	if !r.replicaResumeCurrent(*claim) || plan.identity.Validate() != nil {
		return partitionPlan{}, nil, nil, auth.ErrAuthorityUnavailable
	}
	// 原目录不在静态信任表时先恢复已稳定的正式集合；加入者绝不借此重新开放空状态复制。
	return plan, routing, gate, nil
}

func (r *Runtime) replicaResumeCurrent(expected meta.ServiceClaim) bool {
	claim := r.serviceClaim.Load()
	return claim != nil && *claim == expected && claim.Instance.BootID == r.bootID && !r.closing.Load() && !r.externalSealed.Load()
}

type replicaResumeGate struct {
	expected partition.ReplicaJoinAdmission
	current  func() bool
}

func (g *replicaResumeGate) AdmitReplicaJoin(a partition.ReplicaJoinAdmission, open func() error) error {
	e := g.expected
	if open == nil || !g.current() || a.Scope != e.Scope || a.ReplicaID != e.ReplicaID || a.Origin != e.Origin || !slices.Equal(a.InitialPeers, e.InitialPeers) || !slices.Equal(a.SourceBindings, e.SourceBindings) {
		return partition.ErrPeerRejected
	}
	if err := open(); err != nil {
		return err
	}
	if !g.current() {
		return partition.ErrPeerRejected
	}
	return nil
}
