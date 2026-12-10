package node

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"slices"

	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/partition"
	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/raftplane"
	"github.com/dong123444/RivetMQ/internal/storage"
)

type partitionPlan struct {
	joinContract queue.ReplicaMembershipPlan
	joinPeer     raftplane.Peer
	scope        logcodec.Scope
	identity     storage.Identity
	bindings     []partition.PeerBinding
	peers        []raftplane.Peer
}

func buildPartitionPlan(cluster, localNode string, definition meta.QueueDefinition, part meta.PartitionDefinition, nodes []meta.NodeRecord) (partitionPlan, error) {
	if cluster == "" || localNode == "" || definition.Validate() != nil || part.ValidateFor(definition) != nil {
		return partitionPlan{}, errors.New("partition/queue topology无效")
	}
	byNode := make(map[meta.NodeUID]meta.NodeRecord, len(nodes))
	for _, node := range nodes {
		if node.Validate() != nil {
			return partitionPlan{}, errors.New("topology包含无效NodeRecord")
		}
		if _, exists := byNode[node.UID]; exists {
			return partitionPlan{}, errors.New("topology包含重复NodeUID")
		}
		byNode[node.UID] = node
	}
	identity := storage.Identity{FormatVersion: 1, Scope: partitionScope(cluster, part), DevelopmentSingleNode: definition.DevelopmentSingleNode}
	bindings := make([]partition.PeerBinding, len(part.Replicas))
	peers := make([]raftplane.Peer, len(part.Replicas))
	identity.InitialPeers = make([]uint64, len(part.Replicas))
	var localReplica uint64
	for index, placement := range part.Replicas {
		node, ok := byNode[placement.NodeUID]
		if !ok || node.State != meta.NodeActive {
			return partitionPlan{}, errors.New("ACTIVE partition placement缺少ACTIVE NodeRecord")
		}
		identity.InitialPeers[index] = placement.ReplicaID
		bindings[index] = partition.PeerBinding{NodeUID: string(placement.NodeUID), ReplicaID: placement.ReplicaID}
		peers[index] = raftplane.Peer{NodeUID: string(node.UID), Endpoint: node.Endpoints.Raft, SAN: node.Binding.SAN, Fingerprint: node.Binding.Fingerprint}
		if placement.NodeUID == meta.NodeUID(localNode) {
			localReplica = placement.ReplicaID
		}
	}
	if localReplica == 0 {
		return partitionPlan{}, errors.New("本机不是当前partition placement成员")
	}
	if !slices.IsSorted(identity.InitialPeers) {
		return partitionPlan{}, errors.New("partition ReplicaID未严格升序")
	}
	identity.ReplicaID = localReplica
	if err := identity.Validate(); err != nil {
		return partitionPlan{}, err
	}
	return partitionPlan{scope: identity.Scope, identity: identity, bindings: bindings, peers: peers}, nil
}

func partitionScope(cluster string, definition meta.PartitionDefinition) logcodec.Scope {
	return logcodec.Scope{ClusterUID: cluster, QueueUID: definition.QueueUID, PartitionUID: definition.UID, OwnerGroupUID: definition.OwnerGroupUID}
}

func partitionDirectory(root string, scope logcodec.Scope) string {
	encoded, err := json.Marshal(scope)
	if err != nil {
		return ""
	}
	digest := sha256.Sum256(encoded)
	return filepath.Join(root, "data", "p-"+fmt.Sprintf("%x", digest[:16]))
}

// partitionDirectoryForIdentity 保留Genesis物理路径；后续出生的物理副本按精确ReplicaID分目录。
func partitionDirectoryForIdentity(root string, scope logcodec.Scope, identity storage.Identity) string {
	base := partitionDirectory(root, scope)
	if identity.Join == nil {
		return base
	}
	return filepath.Join(filepath.Dir(base), filepath.Base(base)+fmt.Sprintf("-r-%020d", identity.ReplicaID))
}

func partitionDirectoryForReplicaID(root string, scope logcodec.Scope, replicaID uint64) string {
	base := partitionDirectory(root, scope)
	return filepath.Join(filepath.Dir(base), filepath.Base(base)+fmt.Sprintf("-r-%020d", replicaID))
}

func partitionDirectoryForPlacement(root string, scope logcodec.Scope, part meta.PartitionDefinition, topology metastore.QueueTopology, node meta.NodeUID) string {
	for _, placement := range part.Replicas {
		if placement.NodeUID != node {
			continue
		}
		for _, birth := range topology.Births {
			if birth.TargetNodeUID == node && birth.PartitionUID == part.UID && birth.TargetReplicaID == placement.ReplicaID {
				return partitionDirectoryForReplicaID(root, scope, placement.ReplicaID)
			}
		}
		return partitionDirectory(root, scope)
	}
	return partitionDirectory(root, scope)
}
