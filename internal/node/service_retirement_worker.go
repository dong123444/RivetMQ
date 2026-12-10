package node

import (
	"context"
	"time"

	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metaraft"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/queue"
)

func (r *Runtime) serviceRetirementWorker() {
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	var after meta.ServiceInstanceID
	var round uint64
	var emptyAt uint64
	for {
		select {
		case <-r.externalCtx.Done():
			return
		case <-r.ctx.Done():
			return
		case <-ticker.C:
		}
		runner, claim := r.meta.Load(), r.serviceClaim.Load()
		if runner == nil || claim == nil || r.closing.Load() || r.externalSealed.Load() {
			continue
		}
		s := runner.Status()
		if !s.Ready || !s.Leader || after == (meta.ServiceInstanceID{}) && emptyAt == s.AppliedIndex {
			continue
		}
		ctx, cancel := context.WithTimeout(r.externalCtx, 5*time.Second)
		emptyAt = r.reconcileNextServiceRetirement(ctx, runner, *claim, &after, &round)
		cancel()
	}
}

func (r *Runtime) reconcileNextServiceRetirement(ctx context.Context, runner *metaraft.Runner, claim meta.ServiceClaim, after *meta.ServiceInstanceID, round *uint64) uint64 {
	q := metastore.Query{Kind: metastore.QueryPendingServiceRetirement, Instance: *after}
	p, err := runner.ReadLinearizable(ctx, metaraft.ReadRequest{RequestID: randomNonce(), Query: q})
	if err != nil {
		return 0
	}
	s := p.Value.ServiceRetirement
	if s == nil {
		empty := *after == (meta.ServiceInstanceID{})
		*after = meta.ServiceInstanceID{}
		(*round)++
		if empty {
			return p.AppliedIndex
		}
		return 0
	}
	*after = s.Record.Subject.Instance
	if len(s.Missing) == 0 || s.Marker.Validate() != nil || s.Marker.Position.Index > p.ReadIndex || s.Record.Successor.Position.Index > p.ReadIndex {
		return 0
	}
	original := s.Missing[*round%uint64(len(s.Missing))]
	_ = r.reconcileServiceRetirementTarget(ctx, claim, *s, original, *round)
	return 0
}

func (r *Runtime) reconcileServiceRetirementTarget(ctx context.Context, coordinator meta.ServiceClaim, status metastore.ServiceRetirementStatus, original queue.ServiceTarget, round uint64) error {
	p, err := r.readServiceCapabilityMeta(ctx, metastore.Query{Kind: metastore.QueryQueueTopology, QueueUID: original.QueueUID})
	if err != nil {
		return err
	}
	t := p.Value.Topology
	if !p.Value.Found || t == nil || t.Definition.LifecycleEpoch != original.LifecycleEpoch || t.Definition.Mode == queue.ModeCreating || t.Definition.Mode == queue.ModeDeleted {
		return auth.ErrAuthorityUnavailable
	}
	part := findPartition(t.Partitions, original.PartitionUID)
	if part == nil || part.OwnerGroupUID != original.OwnerGroupUID || part.PlacementEpoch < original.PlacementEpoch || part.State != meta.PartitionActive || len(part.Replicas) == 0 {
		return auth.ErrAuthorityUnavailable
	}
	digest, err := meta.ServiceTargetPlacementDigest(*part)
	if err != nil {
		return err
	}
	target := original
	target.PlacementEpoch, target.PlacementDigest = part.PlacementEpoch, digest
	for i := range part.Replicas {
		placement := part.Replicas[(round+uint64(i))%uint64(len(part.Replicas))]
		if err := ctx.Err(); err != nil {
			return err
		}
		node := findNode(t.Nodes, placement.NodeUID)
		if node == nil {
			continue
		}
		peer, err := r.trustedTopologyPeer(*node)
		if err != nil {
			continue
		}
		control, err := r.sessionSigner.SignServiceRetirementControl(meta.ServiceRetirementControl{
			Coordinator: coordinator, Subject: status.Record.Subject, Marker: status.Marker, RetirementDigest: status.Record.Digest,
			OriginalTarget: original, Target: target, Owner: placement.NodeUID, ReplicaID: placement.ReplicaID,
			BootstrapDigest: r.options.metaBootstrapDigest(), Nonce: randomNonce(),
		})
		if err != nil {
			return err
		}
		evidence, err := r.callServiceRetirementTarget(ctx, peer, control)
		if err != nil {
			continue
		}
		cmd := meta.Command{Kind: meta.CmdRecordServiceRetirement, ClusterUID: coordinator.ClusterUID, MetaGroupUID: coordinator.MetaGroupUID, RecordServiceRetirement: &evidence}
		result, err := r.proposeMetaResult(ctx, cmd)
		if err != nil {
			return err
		}
		if result.Code == meta.CodeApplied || result.Code == meta.CodeAlreadyApplied {
			return nil
		}
		return auth.ErrAuthorityUnavailable
	}
	return auth.ErrAuthorityUnavailable
}
