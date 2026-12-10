package apicontract

import (
	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/queue"
)

// Observation 描述来自单一、显式 Raft 观测的来源与位置。
// MetaGroupUID 与 OwnerGroupUID 必须恰选其一。
type Observation struct {
	OwnerGroupUID queue.OwnerGroupUID
	MetaGroupUID  meta.MetaGroupUID
	SourceNodeUID meta.NodeUID
	Term          uint64
	Commit        uint64
	Applied       uint64
	ReadIndex     uint64
	Consistency   apiv1.Consistency
}

// PartitionObservation 是调用方显式提供的实际成员与分区观测投影。
type PartitionObservation struct {
	PartitionUID         queue.PartitionUID
	OwnerGroupUID        queue.OwnerGroupUID
	PlacementEpoch       uint64
	ActualVoters         []meta.ReplicaPlacement
	ActualOutgoingVoters []meta.ReplicaPlacement
	ActualLearners       []meta.ReplicaPlacement
	Observation          Observation
	LeaderHint           *apiv1.LeaderHint
}

// DescribeCluster 构造只包含公共节点端点与观测位置的集群发现响应。
func DescribeCluster(cluster meta.ClusterUID, group meta.MetaGroupUID, nodes []meta.NodeRecord, observation Observation) (*apiv1.DescribeClusterResponse, error) {
	if !validDiscoveryText(string(cluster)) || !validDiscoveryText(string(group)) {
		return nil, newError(ErrorKindInvalidArgument, "cluster")
	}
	nodeList, byUID, err := projectNodes(nodes)
	if err != nil {
		return nil, err
	}
	if err := validateObservation(observation, byUID, "meta", group, ""); err != nil {
		return nil, err
	}
	return &apiv1.DescribeClusterResponse{
		ClusterUid:   string(cluster),
		MetaGroupUid: string(group),
		Nodes:        nodeList,
		Observation:  observationProto(observation),
	}, nil
}

// DescribeClusterDirectory 在基础集群发现响应上投影同一读证明中的目录属性。
func DescribeClusterDirectory(cluster meta.ClusterUID, group meta.MetaGroupUID, nodes []meta.NodeRecord, attributes []meta.NodeDirectoryAttributes, observation Observation) (*apiv1.DescribeClusterResponse, error) {
	response, err := DescribeCluster(cluster, group, nodes, observation)
	if err != nil {
		return nil, err
	}
	byUID := make(map[meta.NodeUID]*apiv1.NodeEndpoint, len(response.Nodes))
	for _, node := range response.Nodes {
		byUID[meta.NodeUID(node.GetNodeUid())] = node
	}
	seen := make(map[meta.NodeUID]struct{}, len(attributes))
	for _, directory := range attributes {
		if directory.Validate() != nil {
			return nil, newError(ErrorKindProtocol, "node_attributes")
		}
		value := directory.Attributes
		endpoint, exists := byUID[value.NodeUID]
		if !exists || endpoint.GetRevision() != value.NodeRevision {
			return nil, newError(ErrorKindProtocol, "node_attributes")
		}
		if _, duplicate := seen[value.NodeUID]; duplicate {
			return nil, newError(ErrorKindProtocol, "node_attributes")
		}
		seen[value.NodeUID] = struct{}{}
		endpoint.Attributes = &apiv1.NodeAttributes{
			Controller:  value.Roles&meta.NodeRoleController != 0,
			Data:        value.Roles&meta.NodeRoleData != 0,
			FaultDomain: value.FaultDomain,
			Source:      string(directory.Source),
		}
	}
	return response, nil
}

// DescribeQueue 构造队列发现响应；desired 与显式 actual 投影始终分开。
func DescribeQueue(cluster meta.ClusterUID, definition meta.QueueDefinition, partitions []meta.PartitionDefinition, nodes []meta.NodeRecord, observation Observation, actual []PartitionObservation) (*apiv1.DescribeQueueResponse, error) {
	if !validDiscoveryText(string(cluster)) || definition.Validate() != nil {
		return nil, newError(ErrorKindInvalidArgument, "queue")
	}
	if len(partitions) != len(definition.Partitions) {
		return nil, newError(ErrorKindProtocol, "partitions")
	}
	for i, partition := range partitions {
		if partition.ValidateFor(definition) != nil || partition.UID != definition.Partitions[i] {
			return nil, newError(ErrorKindProtocol, "partitions")
		}
	}
	nodeList, byUID, err := projectNodes(nodes)
	if err != nil {
		return nil, err
	}
	if err := validateObservation(observation, byUID, "meta", "", ""); err != nil {
		return nil, err
	}
	actualByPartition := make(map[queue.PartitionUID]PartitionObservation, len(actual))
	for _, proof := range actual {
		if _, exists := actualByPartition[proof.PartitionUID]; exists {
			return nil, newError(ErrorKindProtocol, "actual.partition_uid")
		}
		actualByPartition[proof.PartitionUID] = proof
	}
	response := &apiv1.DescribeQueueResponse{
		ClusterUid:         string(cluster),
		QueueUid:           string(definition.UID),
		Name:               definition.Name,
		DefinitionRevision: definition.Revision,
		LifecycleEpoch:     definition.LifecycleEpoch,
		DeclaredMode:       string(definition.Mode),
		Rf:                 uint32(definition.RF),
		Nodes:              nodeList,
		Observation:        observationProto(observation),
		Partitions:         make([]*apiv1.PartitionDescription, 0, len(partitions)),
	}
	for index, partition := range partitions {
		for _, desired := range partition.Replicas {
			if _, known := byUID[desired.NodeUID]; !known {
				return nil, newError(ErrorKindProtocol, "desired.membership")
			}
		}
		item := &apiv1.PartitionDescription{
			PartitionUid:    string(partition.UID),
			PartitionIndex:  uint32(index),
			OwnerGroupUid:   string(partition.OwnerGroupUID),
			PlacementEpoch:  partition.PlacementEpoch,
			DesiredState:    string(partition.State),
			DesiredReplicas: replicasProto(partition.Replicas),
		}
		proof, hasActual := actualByPartition[partition.UID]
		if hasActual {
			if err := validatePartitionObservation(partition, proof, byUID); err != nil {
				return nil, err
			}
			item.ActualVoters = replicasProto(proof.ActualVoters)
			item.ActualOutgoingVoters = replicasProto(proof.ActualOutgoingVoters)
			item.ActualLearners = replicasProto(proof.ActualLearners)
			item.Observation = observationProto(proof.Observation)
			if proof.LeaderHint != nil {
				item.LeaderHint = &apiv1.LeaderHint{
					NodeUid:        proof.LeaderHint.GetNodeUid(),
					ClientEndpoint: proof.LeaderHint.GetClientEndpoint(),
					ObservedTerm:   proof.LeaderHint.GetObservedTerm(),
				}
			}
		}
		response.Partitions = append(response.Partitions, item)
	}
	for uid := range actualByPartition {
		if _, exists := partitionIndex(partitions, uid); !exists {
			return nil, newError(ErrorKindProtocol, "actual.partition_uid")
		}
	}
	return response, nil
}

// NormalizeDescribeClusterRequest 验证并复制集群发现查询的身份。
func NormalizeDescribeClusterRequest(wire *apiv1.DescribeClusterRequest) (meta.ClusterUID, error) {
	if wire == nil {
		return "", newError(ErrorKindInvalidArgument, "cluster_uid")
	}
	if err := rejectUnknown(wire); err != nil {
		return "", err
	}
	if !validDiscoveryText(wire.GetClusterUid()) {
		return "", newError(ErrorKindInvalidArgument, "cluster_uid")
	}
	return meta.ClusterUID(wire.GetClusterUid()), nil
}

// NormalizeDescribeQueueRequest 验证并复制队列 UID 或名称查询。
func NormalizeDescribeQueueRequest(wire *apiv1.DescribeQueueRequest) (meta.ClusterUID, queue.QueueUID, string, error) {
	if wire == nil {
		return "", "", "", newError(ErrorKindInvalidArgument, "queue")
	}
	if err := rejectUnknown(wire); err != nil {
		return "", "", "", err
	}
	cluster := wire.GetClusterUid()
	uid, name := wire.GetQueueUid(), wire.GetName()
	if !validDiscoveryText(cluster) || (uid == "") == (name == "") {
		return "", "", "", newError(ErrorKindInvalidArgument, "queue")
	}
	if uid != "" && !validDiscoveryText(uid) || name != "" && !validDiscoveryText(name) {
		return "", "", "", newError(ErrorKindInvalidArgument, "queue")
	}
	return meta.ClusterUID(cluster), queue.QueueUID(uid), name, nil
}

func validatePartitionObservation(definition meta.PartitionDefinition, proof PartitionObservation, nodes map[meta.NodeUID]meta.NodeRecord) error {
	if proof.PartitionUID != definition.UID || proof.OwnerGroupUID != definition.OwnerGroupUID || proof.PlacementEpoch != definition.PlacementEpoch {
		return newError(ErrorKindProtocol, "actual.identity")
	}
	if len(proof.ActualVoters) == 0 {
		return newError(ErrorKindProtocol, "actual.voters")
	}
	if err := validateObservation(proof.Observation, nodes, "owner", "", definition.OwnerGroupUID); err != nil {
		return err
	}
	seenNodes := make(map[meta.NodeUID]struct{}, len(proof.ActualVoters)+len(proof.ActualOutgoingVoters)+len(proof.ActualLearners))
	seenIDs := make(map[uint64]struct{}, len(proof.ActualVoters)+len(proof.ActualOutgoingVoters)+len(proof.ActualLearners))
	containsSource := false
	for groupIndex, group := range [][]meta.ReplicaPlacement{proof.ActualVoters, proof.ActualOutgoingVoters, proof.ActualLearners} {
		groupNodes, groupIDs := make(map[meta.NodeUID]struct{}, len(group)), make(map[uint64]struct{}, len(group))
		for _, replica := range group {
			if _, known := nodes[replica.NodeUID]; !known || replica.ReplicaID == 0 {
				return newError(ErrorKindProtocol, "actual.membership")
			}
			if _, duplicate := groupNodes[replica.NodeUID]; duplicate {
				return newError(ErrorKindProtocol, "actual.membership")
			}
			if _, duplicate := groupIDs[replica.ReplicaID]; duplicate {
				return newError(ErrorKindProtocol, "actual.membership")
			}
			if groupIndex != 1 {
				if _, duplicate := seenNodes[replica.NodeUID]; duplicate {
					return newError(ErrorKindProtocol, "actual.membership")
				}
				if _, duplicate := seenIDs[replica.ReplicaID]; duplicate {
					return newError(ErrorKindProtocol, "actual.membership")
				}
			}
			groupNodes[replica.NodeUID], groupIDs[replica.ReplicaID] = struct{}{}, struct{}{}
			seenNodes[replica.NodeUID] = struct{}{}
			seenIDs[replica.ReplicaID] = struct{}{}
			if replica.NodeUID == proof.Observation.SourceNodeUID {
				containsSource = true
			}
		}
	}
	if !containsSource {
		return newError(ErrorKindProtocol, "observation.source_node_uid")
	}
	if err := validateMembershipTransition(definition.Replicas, proof, nodes); err != nil {
		return err
	}
	if hint := proof.LeaderHint; hint != nil {
		if err := rejectUnknown(hint); err != nil {
			return err
		}
		if hint.GetNodeUid() == "" || hint.GetClientEndpoint() == "" || hint.GetObservedTerm() == 0 || hint.GetObservedTerm() != proof.Observation.Term {
			return newError(ErrorKindProtocol, "leader_hint")
		}
		nodeUID := meta.NodeUID(hint.GetNodeUid())
		node, known := nodes[nodeUID]
		_, voter := replicaByNode(proof.ActualVoters, nodeUID)
		_, outgoing := replicaByNode(proof.ActualOutgoingVoters, nodeUID)
		_, formal := replicaByNode(definition.Replicas, nodeUID)
		if !known || (!voter && !outgoing) || !formal || node.Endpoints.Client == "" || hint.GetClientEndpoint() != node.Endpoints.Client {
			return newError(ErrorKindProtocol, "leader_hint")
		}
	}
	return nil
}

// validateMembershipTransition仅表达单副本替换的原生Learner/Joint形态；
// 持久计划与peer pin仍由Runtime核验，联合配置不改变正式放置floor。
func validateMembershipTransition(formal []meta.ReplicaPlacement, proof PartitionObservation, nodes map[meta.NodeUID]meta.NodeRecord) error {
	formalIDs := make(map[uint64]meta.NodeUID, len(formal))
	for _, member := range formal {
		formalIDs[member.ReplicaID] = member.NodeUID
	}
	if len(proof.ActualOutgoingVoters) == 0 {
		if len(proof.ActualVoters) != len(formal) {
			return newError(ErrorKindProtocol, "actual.transition")
		}
		for id, uid := range formalIDs {
			found := false
			for _, voter := range proof.ActualVoters {
				found = found || voter.ReplicaID == id && voter.NodeUID == uid
			}
			if !found {
				return newError(ErrorKindProtocol, "actual.transition")
			}
		}
		extraLearners := 0
		for _, learner := range proof.ActualLearners {
			if _, formal := formalIDs[learner.ReplicaID]; formal {
				return newError(ErrorKindProtocol, "actual.transition")
			}
			extraLearners++
		}
		if extraLearners > 1 {
			return newError(ErrorKindProtocol, "actual.transition")
		}
		return nil
	}
	if len(proof.ActualOutgoingVoters) != len(formal) || len(proof.ActualVoters) != len(formal) || len(proof.ActualLearners) != 0 {
		return newError(ErrorKindProtocol, "actual.transition")
	}
	for id, uid := range formalIDs {
		found := false
		for _, voter := range proof.ActualOutgoingVoters {
			found = found || voter.ReplicaID == id && voter.NodeUID == uid
		}
		if !found {
			return newError(ErrorKindProtocol, "actual.transition")
		}
	}
	shared := 0
	for _, voter := range proof.ActualVoters {
		if formalIDs[voter.ReplicaID] == voter.NodeUID {
			shared++
		}
	}
	if shared != len(formal)-1 {
		return newError(ErrorKindProtocol, "actual.transition")
	}
	for _, voter := range proof.ActualVoters {
		if _, old := formalIDs[voter.ReplicaID]; old {
			continue
		}
		if _, known := nodes[voter.NodeUID]; !known {
			return newError(ErrorKindProtocol, "actual.transition")
		}
	}
	return nil
}

func validateObservation(value Observation, nodes map[meta.NodeUID]meta.NodeRecord, scope string, metaGroup meta.MetaGroupUID, owner queue.OwnerGroupUID) error {
	if value.SourceNodeUID == "" || value.Term == 0 || value.Commit < value.Applied || value.Applied == 0 {
		return newError(ErrorKindProtocol, "observation.position")
	}
	if _, exists := nodes[value.SourceNodeUID]; !exists {
		return newError(ErrorKindProtocol, "observation.source_node_uid")
	}
	switch value.Consistency {
	case apiv1.Consistency_CONSISTENCY_EVENTUAL:
		if value.ReadIndex != 0 {
			return newError(ErrorKindProtocol, "observation.read_index")
		}
	case apiv1.Consistency_CONSISTENCY_LINEARIZABLE:
		if value.ReadIndex == 0 || value.ReadIndex > value.Applied {
			return newError(ErrorKindProtocol, "observation.read_index")
		}
	default:
		return newError(ErrorKindProtocol, "observation.consistency")
	}
	switch scope {
	case "meta":
		if value.MetaGroupUID == "" || (metaGroup != "" && value.MetaGroupUID != metaGroup) || value.OwnerGroupUID != "" {
			return newError(ErrorKindProtocol, "observation.scope")
		}
	case "owner":
		if value.OwnerGroupUID == "" || value.OwnerGroupUID != owner || value.MetaGroupUID != "" {
			return newError(ErrorKindProtocol, "observation.scope")
		}
	default:
		return newError(ErrorKindProtocol, "observation.scope")
	}
	return nil
}

func projectNodes(nodes []meta.NodeRecord) ([]*apiv1.NodeEndpoint, map[meta.NodeUID]meta.NodeRecord, error) {
	result := make([]*apiv1.NodeEndpoint, 0, len(nodes))
	byUID := make(map[meta.NodeUID]meta.NodeRecord, len(nodes))
	for _, node := range nodes {
		if node.Validate() != nil {
			return nil, nil, newError(ErrorKindProtocol, "nodes")
		}
		if _, duplicate := byUID[node.UID]; duplicate {
			return nil, nil, newError(ErrorKindProtocol, "nodes")
		}
		byUID[node.UID] = node
		result = append(result, &apiv1.NodeEndpoint{
			NodeUid:       string(node.UID),
			Client:        node.Endpoints.Client,
			Admin:         node.Endpoints.Admin,
			Raft:          node.Endpoints.Raft,
			DeclaredState: string(node.State),
			Revision:      node.Revision,
		})
	}
	return result, byUID, nil
}

func observationProto(value Observation) *apiv1.Observation {
	return &apiv1.Observation{
		OwnerGroupUid: string(value.OwnerGroupUID),
		MetaGroupUid:  string(value.MetaGroupUID),
		SourceNodeUid: string(value.SourceNodeUID),
		ObservedTerm:  value.Term,
		CommitIndex:   value.Commit,
		AppliedIndex:  value.Applied,
		ReadIndex:     value.ReadIndex,
		Consistency:   value.Consistency,
	}
}

func replicasProto(values []meta.ReplicaPlacement) []*apiv1.Replica {
	if values == nil {
		return nil
	}
	result := make([]*apiv1.Replica, 0, len(values))
	for _, value := range values {
		result = append(result, &apiv1.Replica{NodeUid: string(value.NodeUID), ReplicaId: value.ReplicaID})
	}
	return result
}

func validDiscoveryText(value string) bool {
	return validIdentity(value)
}

func partitionIndex(partitions []meta.PartitionDefinition, uid queue.PartitionUID) (int, bool) {
	for i, partition := range partitions {
		if partition.UID == uid {
			return i, true
		}
	}
	return 0, false
}

func replicaByNode(values []meta.ReplicaPlacement, uid meta.NodeUID) (meta.ReplicaPlacement, bool) {
	for _, value := range values {
		if value.NodeUID == uid {
			return value, true
		}
	}
	return meta.ReplicaPlacement{}, false
}
