package node

import (
	"context"
	"errors"

	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/raftplane"
)

// trustedTopologyPeer的动态输入必须来自受信Meta拓扑，固定节点永不降级到目录pin。
func (r *Runtime) trustedTopologyPeer(node meta.NodeRecord) (raftplane.Peer, error) {
	if node.Validate() != nil || node.State != meta.NodeActive {
		return raftplane.Peer{}, auth.ErrAuthorityUnavailable
	}
	peer := raftplane.Peer{NodeUID: string(node.UID), Endpoint: node.Endpoints.Raft, SAN: node.Binding.SAN, Fingerprint: node.Binding.Fingerprint}
	if fixed, ok := r.trustedPeer(peer.NodeUID); ok {
		if peer.Endpoint != fixed.Endpoint || peer.SAN != fixed.SAN || peer.Fingerprint != fixed.Fingerprint {
			return raftplane.Peer{}, auth.ErrAuthorityUnavailable
		}
		return fixed, nil
	}
	if r.metaReplica(node.UID) != 0 {
		return raftplane.Peer{}, auth.ErrPermissionDenied
	}
	return peer, nil
}

func (r *Runtime) topologyPlacementPeers(ctx context.Context, t metastore.QueueTopology) ([]raftplane.Peer, error) {
	proof, err := r.readMetaWithID(ctx, metastore.Query{Kind: metastore.QueryClusterNodes}, randomNonce())
	if err != nil {
		return nil, err
	}
	if err := r.validateServiceStartDirectory(proof); err != nil {
		return nil, err
	}
	peers := make([]raftplane.Peer, 0, len(t.Nodes))
	for _, node := range t.Nodes {
		i := directoryNodeIndex(proof.Value, node.UID)
		if i < 0 || proof.Value.Nodes[i] != node || proof.Value.NodeAttributes[i].Attributes.Roles&meta.NodeRoleData == 0 {
			return nil, auth.ErrAuthorityUnavailable
		}
		peer, err := r.trustedTopologyPeer(node)
		if err != nil {
			return nil, err
		}
		peer.FaultDomain = proof.Value.NodeAttributes[i].Attributes.FaultDomain
		peers = append(peers, peer)
	}
	return peers, nil
}

// HandleReplicaControl只接受固定协调者，使用本机受限同事务证明后打开或读取实际副本。
func (r *Runtime) HandleReplicaControl(ctx context.Context, peer raftplane.Peer, request raftplane.ReplicaControlRequest) (raftplane.ReplicaControlResponse, error) {
	if request.Validate() != nil || localMetaReplica(r.options) != 0 || r.metaReplica(request.Coordinator.Instance.NodeUID) == 0 || request.ToNodeUID != string(r.options.NodeUID) || request.Coordinator.Instance.NodeUID != meta.NodeUID(peer.NodeUID) || request.Coordinator.ClusterUID != r.options.ClusterUID || request.Coordinator.MetaGroupUID != r.options.MetaGroupUID || request.MetaBootstrapDigest != r.options.metaBootstrapDigest() || r.externalSealed.Load() {
		return raftplane.ReplicaControlResponse{}, auth.ErrPermissionDenied
	}
	fixed, ok := r.trustedPeer(peer.NodeUID)
	if !ok || fixed.Endpoint != peer.Endpoint || fixed.SAN != peer.SAN || fixed.Fingerprint != peer.Fingerprint {
		return raftplane.ReplicaControlResponse{}, auth.ErrPermissionDenied
	}
	done, err := r.beginOperation(ctx)
	if err != nil {
		return raftplane.ReplicaControlResponse{}, err
	}
	defer done()
	ctx, cancel := r.runtimeContext(ctx)
	defer cancel()
	budget := r.options.Limits.RequestTimeout
	if budget == 0 {
		budget = raftplane.DefaultLimits().RequestTimeout
	}
	ctx, stop := context.WithTimeout(ctx, budget)
	defer stop()
	select {
	case r.metaCapabilitySlots <- struct{}{}:
		defer func() { <-r.metaCapabilitySlots }()
	default:
		return raftplane.ReplicaControlResponse{}, auth.ErrResourceLimit
	}
	query := metastore.Query{Kind: metastore.QueryOwnDataControl, OwnDataControl: &metastore.OwnDataControlQuery{Coordinator: request.Coordinator, QueueUID: queue.QueueUID(request.Scope.QueueUID), PartitionUID: queue.PartitionUID(request.Scope.PartitionUID), AttemptID: request.AttemptID}}
	proof, err := r.readOwnDataProof(ctx, query, request.Nonce)
	if err != nil {
		return raftplane.ReplicaControlResponse{}, err
	}
	value := proof.Value
	if value.OwnDataControl == nil || value.OwnDataControl.CoordinatorNode.Binding.SAN != peer.SAN || value.OwnDataControl.CoordinatorNode.Binding.Fingerprint != peer.Fingerprint || value.OwnDataControl.CoordinatorNode.Endpoints.Raft != peer.Endpoint || value.Topology == nil || validateTopologyMembers(*value.Topology) != nil {
		return raftplane.ReplicaControlResponse{}, auth.ErrAuthorityUnavailable
	}
	part := findPartition(value.Topology.Partitions, queue.PartitionUID(request.Scope.PartitionUID))
	if part == nil || part.OwnerGroupUID != request.Scope.OwnerGroupUID || part.PlacementEpoch != request.PlacementEpoch {
		return raftplane.ReplicaControlResponse{}, auth.ErrAuthorityUnavailable
	}
	group, err := r.openLocalPartition(ctx, *value.Topology, *part)
	if err != nil {
		return raftplane.ReplicaControlResponse{}, err
	}
	if group.plan.identity.ReplicaID != request.ReplicaID {
		return raftplane.ReplicaControlResponse{}, auth.ErrPermissionDenied
	}
	response := raftplane.ReplicaControlResponse{Request: request, BootID: r.bootID}
	if request.Kind == raftplane.ControlReplicaReady {
		facts, err := group.runner.ReplicaFacts(ctx)
		if err != nil {
			return raftplane.ReplicaControlResponse{}, err
		}
		response.Readiness = readinessFromFacts(request.AttemptID, r.options.NodeUID, request.ReplicaID, request.PlacementEpoch, r.bootID, request.Nonce, facts)
	}
	if err := request.ValidateResponse(response); err != nil {
		return raftplane.ReplicaControlResponse{}, err
	}
	if r.externalSealed.Load() || !r.isGroupOpen(group) {
		return raftplane.ReplicaControlResponse{}, errors.New("DATA副本在响应前已关闭")
	}
	return response, nil
}
