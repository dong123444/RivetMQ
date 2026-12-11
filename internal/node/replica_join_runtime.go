package node

import (
	"context"
	"errors"
	"path/filepath"
	"slices"
	"time"

	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/partition"
	"github.com/dong123444/RivetMQ/internal/raftplane"
	"github.com/dong123444/RivetMQ/internal/storage"
)

// includeReplicaJoinInventory只将受控打开的join group或当前权威Joining work对应的出生目录纳入库存。
// 目录名本身不授予open、路由或DATA资格；未知目录仍由原检查拒绝。
func (r *Runtime) includeReplicaJoinInventory(ctx context.Context, known map[string]struct{}, work []metastore.ReplacementWork) error {
	r.groupsMu.RLock()
	groups := make([]*managedGroup, 0)
	for _, group := range r.groups {
		if !group.closed && group.joinGate != nil {
			groups = append(groups, group)
		}
	}
	r.groupsMu.RUnlock()
	for _, group := range groups {
		name := filepath.Base(partitionDirectoryForIdentity(r.options.DataDir, group.plan.scope, group.plan.identity))
		if _, formal := known[name]; formal {
			continue
		}
		fresh, next, err := r.loadReplicaJoinPlan(ctx, meta.ActionID(group.plan.identity.Join.OperationID))
		if err != nil {
			return err
		}
		if fresh.scope != group.plan.scope || fresh.identity.ReplicaID != group.plan.identity.ReplicaID || fresh.identity.Join == nil || *fresh.identity.Join != *group.plan.identity.Join || fresh.joinContract != group.plan.joinContract || !r.isGroupOpen(group) {
			return partition.ErrPeerRejected
		}
		if !group.joinedMember.Load() {
			if err := group.joinGate.refreshBirth(next); err != nil {
				return err
			}
		}
		known[name] = struct{}{}
	}
	for _, item := range work {
		if !item.Joining || item.NodeUID != r.options.NodeUID {
			continue
		}
		claim := r.serviceClaim.Load()
		if claim == nil || claim.Instance.BootID != r.bootID {
			return auth.ErrAuthorityUnavailable
		}
		proof, err := r.readOwnDataProof(ctx, metastore.Query{Kind: metastore.QueryOwnReplicaReplacement, ActionID: item.ActionID}, randomNonce())
		if err != nil {
			return err
		}
		v := proof.Value
		if v.ReplicaJoin == nil || v.Topology == nil || v.Node == nil || v.ServiceSession == nil || v.Node.UID != r.options.NodeUID || *v.Node != v.ReplicaJoin.Target || v.ServiceSession.Instance != claim.Instance || v.ServiceSession.PublicKey != claim.PublicKey || v.ServiceSession.ClaimActionID != claim.ActionID || v.ServiceSession.ClaimPosition != claim.Position || !slices.Contains(v.ReplicaJoin.CurrentClaims, *claim) || v.ReplicaJoin.Validate(*v.Topology, r.options.NodeUID) != nil {
			return errors.Join(partition.ErrPeerRejected, errors.New("pending join库存缺少当前完整自身Meta证明"))
		}
		record := v.ReplicaJoin.Replacement
		if record.ActionID != item.ActionID || record.TargetNodeUID != r.options.NodeUID || record.QueueUID != item.QueueUID || record.PartitionUID != item.PartitionUID || record.OwnerGroupUID != item.OwnerGroupUID {
			return partition.ErrPeerRejected
		}
		identity := storage.Identity{FormatVersion: 1, Scope: v.ReplicaJoin.Genesis.Scope, ReplicaID: record.TargetReplicaID, InitialPeers: make([]uint64, len(v.ReplicaJoin.Genesis.Replicas)), Join: &storage.ReplicaJoinOrigin{OperationID: string(record.ActionID), AttemptID: [16]byte(record.AttemptID), PlanDigest: record.PlanDigest, NodeUID: string(record.TargetNodeUID), SourcePlacementEpoch: record.SourcePlacementEpoch, GenesisIndex: v.ReplicaJoin.Genesis.Position.Index}}
		for i, member := range v.ReplicaJoin.Genesis.Replicas {
			identity.InitialPeers[i] = member.ReplicaID
		}
		if identity.Validate() != nil {
			return partition.ErrPeerRejected
		}
		known[filepath.Base(partitionDirectoryForIdentity(r.options.DataDir, identity.Scope, identity))] = struct{}{}
	}
	return nil
}

// openReplicaJoin把受控出生、正式托管与Close join放在同一Runtime生命周期内。
// 此入口仍只针对当前原意图PREPARE；正式放置切换后的RESUME不能借用此条件。
func (r *Runtime) openReplicaJoin(ctx context.Context, action meta.ActionID) (*managedGroup, error) {
	if r == nil || ctx == nil {
		return nil, partition.ErrPeerRejected
	}
	done, err := r.beginOperation(ctx)
	if err != nil {
		return nil, err
	}
	defer done()
	ctx, cancel := r.runtimeContext(ctx)
	defer cancel()
	plan, joinGate, err := r.loadReplicaJoinPlan(ctx, action)
	if err != nil {
		return nil, err
	}
	directory := partitionDirectoryForIdentity(r.options.DataDir, plan.scope, plan.identity)
	unlock, err := r.lockReplicaOpen(directory)
	if err != nil {
		return nil, err
	}
	defer unlock()
	r.groupsMu.RLock()
	existing, count := r.groups[plan.scope], len(r.groups)
	r.groupsMu.RUnlock()
	if existing != nil {
		if existing.plan.identity.Join == nil || *existing.plan.identity.Join != *plan.identity.Join || !r.isGroupOpen(existing) {
			return nil, partition.ErrPeerRejected
		}
		return existing, nil
	}
	if count >= maxManagedGroups {
		return nil, auth.ErrResourceLimit
	}
	select {
	case r.openSlots <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-r.ctx.Done():
		return nil, partition.ErrStopped
	}
	defer func() { <-r.openSlots }()
	dataGate := r.dataGate.Load()
	if dataGate == nil {
		return nil, auth.ErrAuthorityUnavailable
	}
	creation := newCreationGate(plan.scope, r.options.MetaGroupUID, r.options.NodeUID, plan.identity.ReplicaID, r.bootID, time.Now)
	owner, err := openPartition(partition.Options{DataDir: directory, Identity: plan.identity, Transport: r.transport.Data(), SnapshotTransport: r.transport.Snapshots(), PeerBindings: plan.bindings, JoinGate: joinGate, AuthGate: dataGate, PlacementEpoch: plan.joinContract.SourceTarget.PlacementEpoch, DataTarget: plan.joinContract.SourceTarget, ClaimBudget: r.claimBudget, AdmissionLimits: r.admissionLimits, PublishBudget: r.publishBudget, SnapshotBudget: r.snapshotBudget, EventSink: r.publicPartitionEventSink(), OperationObserver: r.publicOperationObserver(), ElectionTick: r.options.RaftElectionTick})
	if err != nil {
		joinGate.stop()
		return nil, err
	}
	closeOwner := func(cause error) (*managedGroup, error) {
		joinGate.stop()
		creation.stop()
		closeErr := owner.Close(context.Background())
		if closeErr != nil {
			r.operationMu.Lock()
			r.operationErr = errors.Join(r.operationErr, closeErr)
			r.orphanRunners = append(r.orphanRunners, owner)
			r.operationMu.Unlock()
		}
		return nil, errors.Join(cause, closeErr)
	}
	if r.closing.Load() || r.externalSealed.Load() || ctx.Err() != nil || r.ctx.Err() != nil {
		return closeOwner(errors.Join(partition.ErrStopped, ctx.Err(), r.ctx.Err()))
	}
	group := &managedGroup{plan: plan, runner: owner, gate: creation, joinGate: joinGate, queueUID: plan.scope.QueueUID}
	routing := &replicaMembershipRouting{plan: plan.joinContract, bindings: append([]partition.PeerBinding(nil), plan.bindings...), peers: append([]raftplane.Peer(nil), plan.peers...)}
	routing.bindings = append(routing.bindings, partition.PeerBinding{NodeUID: string(r.options.NodeUID), ReplicaID: plan.identity.ReplicaID})
	routing.peers = append(routing.peers, plan.joinPeer)
	group.membershipRouting.Store(routing)
	r.groupsMu.Lock()
	if r.groups[plan.scope] != nil || len(r.groups) >= maxManagedGroups {
		r.groupsMu.Unlock()
		return closeOwner(auth.ErrResourceLimit)
	}
	r.groups[plan.scope] = group
	r.groupsMu.Unlock()
	status := owner.Status()
	bindings := make(map[uint64]string, 4)
	for _, binding := range routing.bindings {
		bindings[binding.ReplicaID] = binding.NodeUID
	}
	err = r.routes.publishJoining(groupRouteScope(plan.scope), bindings, status.RunID, status.Epoch, routing.peers, func() bool {
		actual := owner.Status()
		return !group.joinedMember.Load() && !r.closing.Load() && !r.externalSealed.Load() && r.isGroupOpen(group) && actual.Enabled && actual.RunID == status.RunID && actual.Epoch == status.Epoch && joinGate.routeFresh()
	})
	if err != nil {
		r.groupsMu.Lock()
		if r.groups[plan.scope] == group {
			delete(r.groups, plan.scope)
		}
		group.closed = true
		r.groupsMu.Unlock()
		return closeOwner(err)
	}
	r.refreshRoutes()
	return group, nil
}
