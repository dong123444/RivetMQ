package client

import (
	"context"
	"errors"
	"fmt"
	"sort"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// QueueRef 以永久 QueueUID 为主身份，Name 仅用于首次发现。
type QueueRef struct{ UID, Name string }

type PartitionRoute struct {
	Index                                              uint32
	PartitionUID, OwnerGroupUID                        string
	PlacementEpoch                                     uint64
	Ready                                              bool
	LeaderEndpoint, LeaderAdminEndpoint, LeaderNodeUID string
	LeaderTerm                                         uint64
}

type QueueDescription struct {
	ClusterUID, QueueUID, Name string
	DefinitionRevision         uint64
	LifecycleEpoch             uint64
	Partitions                 []PartitionRoute
}

type NodeDescription struct {
	NodeUID, ClientEndpoint, AdminEndpoint, RaftEndpoint, DeclaredState string
	Revision                                                            uint64
	// Attributes 为空表示缺乏权威属性，不能据此推断节点角色。
	Attributes *NodeAttributes
}

// NodeAttributesSource 描述节点属性的权威目录来源。
type NodeAttributesSource string

const (
	NodeAttributesInitialCatalog NodeAttributesSource = "INITIAL_CATALOG"
	NodeAttributesControlCatalog NodeAttributesSource = "CONTROL_CATALOG"
)

// NodeAttributes 是节点声明的角色和故障域属性，不代表节点存活或服务资格。
type NodeAttributes struct {
	Controller, Data bool
	FaultDomain      string
	Source           NodeAttributesSource
}
type ClusterDescription struct {
	ClusterUID, MetaGroupUID, MetaLeaderNodeUID, MetaLeaderAdminEndpoint string
	MetaLeaderTerm                                                       uint64
	Observation                                                          Observation
	Nodes                                                                []NodeDescription
}

func (c *Client) discoverQueue(ctx context.Context, ref QueueRef) (QueueDescription, error) {
	if ref.UID == "" && ref.Name == "" {
		return QueueDescription{}, ErrInvalidArgument
	}
	request := &apiv1.DescribeQueueRequest{ClusterUid: c.config.ClusterUID}
	if ref.UID != "" {
		request.QueueUid = ref.UID
	} else {
		request.Name = ref.Name
	}
	if ctx == nil {
		return QueueDescription{}, ErrInvalidArgument
	}
	discoveryCtx, cancel := context.WithTimeout(ctx, c.config.DiscoveryTimeout)
	defer cancel()
	endpoints := make([]string, 0, len(c.config.Seeds))
	seenEndpoints := make(map[string]struct{}, 64)
	for _, seed := range c.config.Seeds {
		endpoint, err := normalizeEndpoint(seed.Admin)
		if err != nil {
			return QueueDescription{}, ErrInvalidArgument
		}
		if _, exists := seenEndpoints[endpoint]; !exists {
			seenEndpoints[endpoint] = struct{}{}
			endpoints = append(endpoints, endpoint)
		}
	}
	var best *QueueDescription
	var lastErr error
	for next := 0; next < len(endpoints) && next < 64; next++ {
		if err := discoveryCtx.Err(); err != nil {
			lastErr = discoveryStatusUnknown(err)
			break
		}
		response, callErr := c.describeQueueFromEndpoint(discoveryCtx, endpoints[next], request)
		if callErr != nil {
			if errors.Is(callErr, ErrClientClosed) {
				return QueueDescription{}, ErrClientClosed
			}
			if ctxErr := ctx.Err(); ctxErr != nil {
				return QueueDescription{}, ctxErr
			}
			lastErr = discoveryStatusUnknown(callErr)
			continue
		}
		q, parseErr := queueDescriptionFromProto(response)
		if parseErr != nil {
			return QueueDescription{}, ErrInvalidArgument
		}
		if q.ClusterUID != c.config.ClusterUID || ref.UID != "" && q.QueueUID != ref.UID || ref.Name != "" && q.Name != ref.Name {
			return QueueDescription{}, errors.New("discovery identity mismatch")
		}
		if best == nil || q.DefinitionRevision > best.DefinitionRevision {
			copy := cloneQueueDescription(q)
			best = &copy
		} else if q.DefinitionRevision == best.DefinitionRevision {
			merged, mergeErr := mergeQueueObservations(*best, q)
			if mergeErr != nil {
				return QueueDescription{}, ErrInvalidArgument
			}
			best = &merged
		}
		for _, node := range response.GetNodes() {
			if node.GetDeclaredState() != "ACTIVE" || node.GetAdmin() == "" {
				continue
			}
			endpoint, endpointErr := normalizeEndpoint(node.GetAdmin())
			if endpointErr != nil {
				return QueueDescription{}, ErrInvalidArgument
			}
			if _, exists := seenEndpoints[endpoint]; exists {
				continue
			}
			if len(seenEndpoints) >= 64 {
				return QueueDescription{}, ErrInvalidArgument
			}
			seenEndpoints[endpoint] = struct{}{}
			endpoints = append(endpoints, endpoint)
		}
		if best != nil && queueDescriptionReady(*best) {
			break
		}
	}
	if best == nil {
		if lastErr != nil {
			return QueueDescription{}, lastErr
		}
		return QueueDescription{}, &OutcomeError{Outcome: OutcomeNotSent}
	}
	cache, cacheErr := c.queueCache(best.QueueUID)
	if cacheErr != nil {
		return QueueDescription{}, cacheErr
	}
	if cached, ok := cache.Load(); ok && cached.DefinitionRevision == best.DefinitionRevision {
		merged, mergeErr := mergeQueueObservations(cached, *best)
		if mergeErr != nil {
			return QueueDescription{}, ErrInvalidArgument
		}
		best = &merged
	}
	if _, cacheErr = cache.StoreIfNewer(*best); cacheErr != nil {
		return QueueDescription{}, cacheErr
	}
	if latest, ok := cache.Load(); ok {
		return latest, nil
	}
	return *best, nil
}

func (c *Client) describeQueueFromEndpoint(ctx context.Context, endpoint string, request *apiv1.DescribeQueueRequest) (*apiv1.DescribeQueueResponse, error) {
	callCtx, done, err := c.beginCall(ctx)
	if err != nil {
		return nil, err
	}
	defer done()
	if c.rpc != nil {
		return c.rpc.DescribeQueue(callCtx, request)
	}
	remote, err := c.ensureRemote(endpoint)
	if err != nil {
		return nil, err
	}
	return remote.admin.DescribeQueue(callCtx, request)
}

func queueDescriptionReady(q QueueDescription) bool {
	if len(q.Partitions) == 0 {
		return false
	}
	for _, partition := range q.Partitions {
		if !partition.Ready {
			return false
		}
	}
	return true
}

func mergeQueueObservations(current, next QueueDescription) (QueueDescription, error) {
	if current.ClusterUID != next.ClusterUID || current.QueueUID != next.QueueUID || current.DefinitionRevision != next.DefinitionRevision || current.LifecycleEpoch != next.LifecycleEpoch || !sameTopology(current, next) {
		return QueueDescription{}, errors.New("queue topology changed during discovery")
	}
	merged := cloneQueueDescription(current)
	byIndex := make(map[uint32]int, len(merged.Partitions))
	for i := range merged.Partitions {
		byIndex[merged.Partitions[i].Index] = i
	}
	for _, observation := range next.Partitions {
		index, ok := byIndex[observation.Index]
		if !ok {
			return QueueDescription{}, errors.New("partition index changed during discovery")
		}
		previous := merged.Partitions[index]
		switch {
		case observation.PlacementEpoch > previous.PlacementEpoch:
			merged.Partitions[index] = observation
		case observation.PlacementEpoch < previous.PlacementEpoch:
			continue
		case observation.LeaderTerm > previous.LeaderTerm:
			merged.Partitions[index] = observation
		case observation.LeaderTerm == previous.LeaderTerm && observation.Ready:
			if previous.Ready && (observation.LeaderNodeUID != previous.LeaderNodeUID || observation.LeaderEndpoint != previous.LeaderEndpoint) {
				return QueueDescription{}, errors.New("conflicting leader observations at the same term")
			}
			if observation.LeaderAdminEndpoint == "" && previous.LeaderNodeUID == observation.LeaderNodeUID {
				observation.LeaderAdminEndpoint = previous.LeaderAdminEndpoint
			}
			merged.Partitions[index] = observation
		case observation.LeaderTerm == previous.LeaderTerm && !observation.Ready && !previous.Ready:
			merged.Partitions[index] = observation
		}
	}
	return merged, nil
}

func queueDescriptionFromProto(response *apiv1.DescribeQueueResponse) (QueueDescription, error) {
	if response == nil || proto.Size(response) > 4<<20 || response.GetClusterUid() == "" || response.GetQueueUid() == "" || response.GetDefinitionRevision() == 0 || response.GetLifecycleEpoch() == 0 || len(response.GetPartitions()) == 0 || len(response.GetPartitions()) > 1024 || len(response.GetNodes()) == 0 || len(response.GetNodes()) > 64 || response.GetObservation() == nil {
		return QueueDescription{}, errors.New("invalid queue discovery response")
	}
	nodes := make(map[string]*apiv1.NodeEndpoint, len(response.GetNodes()))
	for _, node := range response.GetNodes() {
		if node == nil || node.GetNodeUid() == "" {
			return QueueDescription{}, errors.New("invalid discovery node")
		}
		if _, exists := nodes[node.GetNodeUid()]; exists {
			return QueueDescription{}, errors.New("duplicate discovery node")
		}
		nodes[node.GetNodeUid()] = node
	}
	if nodes[response.GetObservation().GetSourceNodeUid()] == nil {
		return QueueDescription{}, errors.New("discovery observer identity mismatch")
	}
	q := QueueDescription{ClusterUID: response.GetClusterUid(), QueueUID: response.GetQueueUid(), Name: response.GetName(), DefinitionRevision: response.GetDefinitionRevision(), LifecycleEpoch: response.GetLifecycleEpoch(), Partitions: make([]PartitionRoute, 0, len(response.GetPartitions()))}
	for _, partition := range response.GetPartitions() {
		if partition == nil {
			return QueueDescription{}, errors.New("invalid partition description")
		}
		route := PartitionRoute{Index: partition.GetPartitionIndex(), PartitionUID: partition.GetPartitionUid(), OwnerGroupUID: partition.GetOwnerGroupUid(), PlacementEpoch: partition.GetPlacementEpoch()}
		if err := validateDiscoveredMembership(partition, nodes); err != nil {
			return QueueDescription{}, err
		}
		observation := partition.GetObservation()
		if observation != nil {
			if observation.GetOwnerGroupUid() != route.OwnerGroupUID || observation.GetMetaGroupUid() != "" || observation.GetSourceNodeUid() == "" || observation.GetObservedTerm() == 0 || observation.GetAppliedIndex() == 0 || observation.GetCommitIndex() < observation.GetAppliedIndex() || observation.GetReadIndex() != 0 || observation.GetConsistency() != apiv1.Consistency_CONSISTENCY_EVENTUAL {
				return QueueDescription{}, errors.New("invalid partition observation")
			}
			source := nodes[observation.GetSourceNodeUid()]
			if source == nil || !containsReplica(partition.GetActualVoters(), observation.GetSourceNodeUid()) && !containsReplica(partition.GetActualOutgoingVoters(), observation.GetSourceNodeUid()) && !containsReplica(partition.GetActualLearners(), observation.GetSourceNodeUid()) {
				return QueueDescription{}, errors.New("partition observer identity mismatch")
			}
			route.LeaderTerm = observation.GetObservedTerm()
		}
		if hint := partition.GetLeaderHint(); hint != nil {
			route.LeaderNodeUID = hint.GetNodeUid()
			route.LeaderEndpoint = hint.GetClientEndpoint()
			route.LeaderTerm = hint.GetObservedTerm()
			node := nodes[hint.GetNodeUid()]
			if observation == nil || observation.GetSourceNodeUid() != hint.GetNodeUid() || observation.GetObservedTerm() != hint.GetObservedTerm() {
				return QueueDescription{}, errors.New("leader hint observation mismatch")
			}
			formal := replicaForNode(partition.GetDesiredReplicas(), hint.GetNodeUid())
			actual := replicaForNode(partition.GetActualVoters(), hint.GetNodeUid())
			if actual == nil {
				actual = replicaForNode(partition.GetActualOutgoingVoters(), hint.GetNodeUid())
			}
			if node != nil && formal != nil && actual != nil && formal.GetReplicaId() == actual.GetReplicaId() && node.GetDeclaredState() == "ACTIVE" && node.GetClient() == hint.GetClientEndpoint() && partition.GetDesiredState() == "ACTIVE" {
				route.Ready = true
				if node.GetAdmin() != "" {
					adminEndpoint, endpointErr := normalizeEndpoint(node.GetAdmin())
					if endpointErr != nil {
						return QueueDescription{}, errors.New("invalid verified leader admin endpoint")
					}
					route.LeaderAdminEndpoint = adminEndpoint
				}
			}
		}
		q.Partitions = append(q.Partitions, route)
	}
	sort.Slice(q.Partitions, func(i, j int) bool { return q.Partitions[i].Index < q.Partitions[j].Index })
	if err := validateQueueDescription(q); err != nil {
		return QueueDescription{}, err
	}
	return q, nil
}

func validateDiscoveredMembership(partition *apiv1.PartitionDescription, nodes map[string]*apiv1.NodeEndpoint) error {
	formal := make(map[uint64]string, len(partition.GetDesiredReplicas()))
	formalNodes := make(map[string]struct{}, len(partition.GetDesiredReplicas()))
	for _, replica := range partition.GetDesiredReplicas() {
		if replica == nil || replica.GetReplicaId() == 0 || replica.GetNodeUid() == "" || nodes[replica.GetNodeUid()] == nil {
			return errors.New("invalid desired membership")
		}
		if _, duplicate := formal[replica.GetReplicaId()]; duplicate {
			return errors.New("duplicate desired replica id")
		}
		if _, duplicate := formalNodes[replica.GetNodeUid()]; duplicate {
			return errors.New("duplicate desired replica node")
		}
		formal[replica.GetReplicaId()] = replica.GetNodeUid()
		formalNodes[replica.GetNodeUid()] = struct{}{}
	}
	if len(partition.GetActualVoters()) == 0 && len(partition.GetActualOutgoingVoters()) == 0 && len(partition.GetActualLearners()) == 0 {
		if partition.GetObservation() != nil || partition.GetLeaderHint() != nil {
			return errors.New("partition observation lacks native membership")
		}
		return nil
	}
	if len(partition.GetActualVoters()) == 0 {
		return errors.New("actual membership lacks current voters")
	}
	seenIDs := make(map[uint64]struct{})
	seenNodes := make(map[string]struct{})
	for groupIndex, group := range [][]*apiv1.Replica{partition.GetActualVoters(), partition.GetActualOutgoingVoters(), partition.GetActualLearners()} {
		groupIDs, groupNodes := make(map[uint64]struct{}, len(group)), make(map[string]struct{}, len(group))
		for _, replica := range group {
			if replica == nil || replica.GetReplicaId() == 0 || replica.GetNodeUid() == "" || nodes[replica.GetNodeUid()] == nil {
				return errors.New("invalid actual membership")
			}
			if _, duplicate := groupIDs[replica.GetReplicaId()]; duplicate {
				return errors.New("duplicate actual replica id")
			}
			if _, duplicate := groupNodes[replica.GetNodeUid()]; duplicate {
				return errors.New("duplicate actual replica node")
			}
			if groupIndex != 1 {
				if _, duplicate := seenIDs[replica.GetReplicaId()]; duplicate {
					return errors.New("duplicate actual replica id")
				}
				if _, duplicate := seenNodes[replica.GetNodeUid()]; duplicate {
					return errors.New("duplicate actual replica node")
				}
			}
			groupIDs[replica.GetReplicaId()], groupNodes[replica.GetNodeUid()] = struct{}{}, struct{}{}
			seenIDs[replica.GetReplicaId()] = struct{}{}
			seenNodes[replica.GetNodeUid()] = struct{}{}
		}
	}
	if len(partition.GetActualOutgoingVoters()) == 0 {
		if len(partition.GetActualVoters()) != len(formal) || len(partition.GetActualLearners()) > 1 {
			return errors.New("invalid learner transition membership")
		}
		for id, uid := range formal {
			if replicaForID(partition.GetActualVoters(), id, uid) == nil {
				return errors.New("actual voter differs from formal placement")
			}
		}
		for _, learner := range partition.GetActualLearners() {
			if formal[learner.GetReplicaId()] == learner.GetNodeUid() {
				return errors.New("formal voter reported as learner")
			}
		}
		return nil
	}
	if len(partition.GetActualOutgoingVoters()) != len(formal) || len(partition.GetActualVoters()) != len(formal) || len(partition.GetActualLearners()) != 0 {
		return errors.New("invalid joint membership")
	}
	for id, uid := range formal {
		if replicaForID(partition.GetActualOutgoingVoters(), id, uid) == nil {
			return errors.New("outgoing voters differ from formal placement")
		}
	}
	shared := 0
	for _, voter := range partition.GetActualVoters() {
		if formal[voter.GetReplicaId()] == voter.GetNodeUid() {
			shared++
			continue
		}
		_, reusedID := formal[voter.GetReplicaId()]
		_, reusedNode := formalNodes[voter.GetNodeUid()]
		if reusedID || reusedNode {
			return errors.New("joint membership reuses an identity from the outgoing configuration")
		}
	}
	if shared != len(formal)-1 {
		return errors.New("joint voters are not a single replacement")
	}
	return nil
}

func replicaForNode(replicas []*apiv1.Replica, nodeUID string) *apiv1.Replica {
	for _, replica := range replicas {
		if replica != nil && replica.GetNodeUid() == nodeUID {
			return replica
		}
	}
	return nil
}

func replicaForID(replicas []*apiv1.Replica, id uint64, nodeUID string) *apiv1.Replica {
	for _, replica := range replicas {
		if replica != nil && replica.GetReplicaId() == id && replica.GetNodeUid() == nodeUID {
			return replica
		}
	}
	return nil
}

func containsVoter(voters []*apiv1.Replica, nodeUID string) bool {
	for _, v := range voters {
		if v != nil && v.GetNodeUid() == nodeUID {
			return true
		}
	}
	return false
}

func containsReplica(replicas []*apiv1.Replica, nodeUID string) bool {
	for _, replica := range replicas {
		if replica != nil && replica.GetNodeUid() == nodeUID {
			return true
		}
	}
	return false
}

// discoveryStatusUnknown 只保留安全状态码，不把远端文本、凭据或metadata放入错误链。
func discoveryStatusUnknown(cause error) error {
	return fmt.Errorf("discovery incomplete: %w: %w", &OutcomeError{Outcome: OutcomeUnknown}, status.Error(queryDiagnosticCode(cause), "discovery response incomplete"))
}
