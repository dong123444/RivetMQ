package client

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"testing"
	"time"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/publicapi"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"
)

type queueDiscoveryBackend struct {
	nodeUID string
	queue   func() *apiv1.DescribeQueueResponse
}

func (b *queueDiscoveryBackend) AuthenticateAPIKeyForUse(raw string, use meta.AuthorityUse) (auth.Session, error) {
	if use != meta.AuthorityManagement {
		return auth.Session{}, auth.ErrPermissionDenied
	}
	return b.AuthenticateAPIKey(raw)
}

func (b *queueDiscoveryBackend) AuthenticateAPIKey(raw string) (auth.Session, error) {
	if raw != "discovery-test-key" {
		return auth.Session{}, auth.ErrUnauthenticated
	}
	return auth.Session{}, nil
}

func (b *queueDiscoveryBackend) ClientRPC(context.Context, auth.Session, string, proto.Message) (proto.Message, error) {
	return nil, fmt.Errorf("unexpected Client RPC")
}

func (b *queueDiscoveryBackend) AdminRPC(_ context.Context, _ auth.Session, method string, request proto.Message) (proto.Message, error) {
	if method != apiv1.Admin_DescribeQueue_FullMethodName {
		return nil, fmt.Errorf("unexpected Admin RPC %s", method)
	}
	if _, ok := request.(*apiv1.DescribeQueueRequest); !ok {
		return nil, fmt.Errorf("unexpected request type %T", request)
	}
	return proto.Clone(b.queue()).(*apiv1.DescribeQueueResponse), nil
}

type queueDiscoveryNode struct {
	nodeUID, admin, client string
	server                 *publicapi.Server
}

func startQueueDiscoveryNode(t *testing.T, cert tls.Certificate, nodeUID string, response func() *apiv1.DescribeQueueResponse) queueDiscoveryNode {
	t.Helper()
	address := func() string { return remoteFreeAddress(t, "127.0.0.1") }
	clientAddress, adminAddress, httpAddress := address(), address(), address()
	endpoint := func(address string) string { return "https://" + address }
	clientEndpoint, adminEndpoint, httpEndpoint := endpoint(clientAddress), endpoint(adminAddress), endpoint(httpAddress)
	backend := &queueDiscoveryBackend{nodeUID: nodeUID, queue: response}
	listener := func(bind, advertised string) publicapi.ListenerOptions {
		return publicapi.ListenerOptions{ListenAddress: bind, AdvertiseEndpoint: advertised, TLS: &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS13}}
	}
	server, err := publicapi.New(publicapi.Options{
		Client: listener(clientAddress, clientEndpoint), Admin: listener(adminAddress, adminEndpoint), HTTP: listener(httpAddress, httpEndpoint), Backend: backend,
		Ready: func() bool { return true },
	})
	if err != nil {
		t.Fatalf("create discovery public server %s: %v", nodeUID, err)
	}
	if err := server.Start(context.Background()); err != nil {
		t.Fatalf("start discovery public server %s: %v", nodeUID, err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if err := server.Close(ctx); err != nil {
			t.Errorf("close discovery public server %s: %v", nodeUID, err)
		}
	})
	return queueDiscoveryNode{nodeUID: nodeUID, admin: adminEndpoint, client: clientEndpoint, server: server}
}

func newQueueDiscoveryClient(t *testing.T, seeds []Endpoint, roots *x509.CertPool) *Client {
	t.Helper()
	client, err := New(Config{Seeds: seeds, ClusterUID: "discovery-cluster", APIKey: "discovery-test-key", TLS: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS13},
		MaxInflight: 4, ClaimSlots: 1, ExecutionSlots: 1, RPCTimeout: time.Second, DiscoveryTimeout: 2 * time.Second, ResolveTimeout: time.Second,
		Tracer: trace.NewNoopTracerProvider().Tracer("discovery-test")})
	if err != nil {
		t.Fatalf("create discovery SDK: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if err := client.Close(ctx); err != nil {
			t.Errorf("close discovery SDK: %v", err)
		}
	})
	return client
}

func queueDiscoveryResponse(observer queueDiscoveryNode, nodes []queueDiscoveryNode, ready map[uint32]queueDiscoveryNode, partitions int) *apiv1.DescribeQueueResponse {
	response := &apiv1.DescribeQueueResponse{ClusterUid: "discovery-cluster", QueueUid: "discovery-queue", Name: "discovery-queue", DefinitionRevision: 9, LifecycleEpoch: 1, Rf: uint32(len(nodes)),
		Observation: &apiv1.Observation{SourceNodeUid: observer.nodeUID, MetaGroupUid: "meta-group", ObservedTerm: 3, CommitIndex: 8, AppliedIndex: 8, ReadIndex: 8, Consistency: apiv1.Consistency_CONSISTENCY_LINEARIZABLE}}
	for _, node := range nodes {
		response.Nodes = append(response.Nodes, &apiv1.NodeEndpoint{NodeUid: node.nodeUID, Client: node.client, Admin: node.admin, DeclaredState: "ACTIVE", Revision: 1})
	}
	for index := 0; index < partitions; index++ {
		owner := fmt.Sprintf("owner-%d", index)
		partition := &apiv1.PartitionDescription{PartitionUid: fmt.Sprintf("partition-%d", index), OwnerGroupUid: owner, PlacementEpoch: 1, DesiredState: "ACTIVE", PartitionIndex: uint32(index),
			Observation: &apiv1.Observation{OwnerGroupUid: owner, SourceNodeUid: observer.nodeUID, ObservedTerm: 4, CommitIndex: 8, AppliedIndex: 8, Consistency: apiv1.Consistency_CONSISTENCY_EVENTUAL}}
		for i, node := range nodes {
			partition.DesiredReplicas = append(partition.DesiredReplicas, &apiv1.Replica{NodeUid: node.nodeUID, ReplicaId: uint64(i + 1)})
			partition.ActualVoters = append(partition.ActualVoters, &apiv1.Replica{NodeUid: node.nodeUID, ReplicaId: uint64(i + 1)})
		}
		if leader, ok := ready[uint32(index)]; ok {
			partition.LeaderHint = &apiv1.LeaderHint{NodeUid: leader.nodeUID, ClientEndpoint: leader.client, ObservedTerm: 4}
		}
		response.Partitions = append(response.Partitions, partition)
	}
	return response
}

func TestQueueDescriptionPreservesJointMembershipButNeverRoutesExternalTarget(t *testing.T) {
	nodes := []*apiv1.NodeEndpoint{
		{NodeUid: "a", Client: "a:9000", Admin: "a:9100", DeclaredState: "ACTIVE", Revision: 1},
		{NodeUid: "b", Client: "b:9000", Admin: "b:9100", DeclaredState: "ACTIVE", Revision: 1},
		{NodeUid: "c", Client: "c:9000", Admin: "c:9100", DeclaredState: "ACTIVE", Revision: 1},
		{NodeUid: "d", Client: "d:9000", Admin: "d:9100", DeclaredState: "ACTIVE", Revision: 1},
	}
	base := &apiv1.DescribeQueueResponse{ClusterUid: "cluster", QueueUid: "q", Name: "q", DefinitionRevision: 2, LifecycleEpoch: 1, Nodes: nodes,
		Observation: &apiv1.Observation{SourceNodeUid: "a", MetaGroupUid: "meta", ObservedTerm: 3, CommitIndex: 9, AppliedIndex: 9, ReadIndex: 9, Consistency: apiv1.Consistency_CONSISTENCY_LINEARIZABLE}}
	part := &apiv1.PartitionDescription{PartitionUid: "p", OwnerGroupUid: "owner", PartitionIndex: 0, PlacementEpoch: 5, DesiredState: "ACTIVE",
		DesiredReplicas:      []*apiv1.Replica{{NodeUid: "a", ReplicaId: 1}, {NodeUid: "b", ReplicaId: 2}, {NodeUid: "c", ReplicaId: 3}},
		ActualVoters:         []*apiv1.Replica{{NodeUid: "a", ReplicaId: 1}, {NodeUid: "b", ReplicaId: 2}, {NodeUid: "d", ReplicaId: 4}},
		ActualOutgoingVoters: []*apiv1.Replica{{NodeUid: "a", ReplicaId: 1}, {NodeUid: "b", ReplicaId: 2}, {NodeUid: "c", ReplicaId: 3}},
		Observation:          &apiv1.Observation{OwnerGroupUid: "owner", SourceNodeUid: "a", ObservedTerm: 4, CommitIndex: 9, AppliedIndex: 9, Consistency: apiv1.Consistency_CONSISTENCY_EVENTUAL},
		LeaderHint:           &apiv1.LeaderHint{NodeUid: "a", ClientEndpoint: "a:9000", ObservedTerm: 4}}
	base.Partitions = []*apiv1.PartitionDescription{part}
	got, err := queueDescriptionFromProto(base)
	if err != nil {
		t.Fatalf("合法 joint 投影被拒绝：%v", err)
	}
	if len(got.Partitions) != 1 || !got.Partitions[0].Ready || got.Partitions[0].LeaderNodeUID != "a" {
		t.Fatalf("正式旧leader在joint期间未保留：%+v", got)
	}
	part.LeaderHint = &apiv1.LeaderHint{NodeUid: "d", ClientEndpoint: "d:9000", ObservedTerm: 4}
	part.Observation.SourceNodeUid = "d"
	got, err = queueDescriptionFromProto(base)
	if err != nil {
		t.Fatalf("joint中候选D hint应保留为非Ready观测：%v", err)
	}
	if got.Partitions[0].Ready || got.Partitions[0].LeaderNodeUID != "d" {
		t.Fatalf("未正式放置D被SDK选为业务目标：%+v", got.Partitions[0])
	}
	part.ActualVoters[2].ReplicaId = 3
	if _, err := queueDescriptionFromProto(base); err == nil {
		t.Fatal("联合配置不允许目标节点复用正在移除的副本 ID")
	}
	part.ActualVoters[2].ReplicaId = 4
	part.ActualVoters = append(part.ActualVoters, &apiv1.Replica{NodeUid: "c", ReplicaId: 3})
	if _, err := queueDescriptionFromProto(base); err == nil {
		t.Fatal("伪joint配置中的多余 voter 被接受")
	}
}

func queueDiscoveryConfigSeed(node queueDiscoveryNode) Endpoint {
	return Endpoint{Admin: node.admin, Client: node.client}
}

func TestDiscoverQueueContinuesFromEmptyFollowerToTopologyLeader(t *testing.T) {
	cert, roots := remoteIntegrationCertificate(t)
	var follower, leader queueDiscoveryNode
	nodes := func() []queueDiscoveryNode { return []queueDiscoveryNode{follower, leader} }
	follower = startQueueDiscoveryNode(t, cert, "discovery-follower", func() *apiv1.DescribeQueueResponse {
		return queueDiscoveryResponse(follower, nodes(), nil, 1)
	})
	leader = startQueueDiscoveryNode(t, cert, "discovery-leader", func() *apiv1.DescribeQueueResponse {
		return queueDiscoveryResponse(leader, nodes(), map[uint32]queueDiscoveryNode{0: leader}, 1)
	})
	client := newQueueDiscoveryClient(t, []Endpoint{queueDiscoveryConfigSeed(follower)}, roots)
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()
	description, err := client.discoverQueue(ctx, QueueRef{UID: "discovery-queue"})
	if err != nil {
		t.Fatalf("follower route 不完整时应继续通过 topology 到 leader 查询: %v", err)
	}
	if len(description.Partitions) != 1 || !description.Partitions[0].Ready || description.Partitions[0].LeaderNodeUID != leader.nodeUID || description.Partitions[0].LeaderEndpoint != leader.client {
		t.Fatalf("discoverQueue 没有采用拓扑中 leader 的 Ready observation: %+v", description)
	}
}

func TestDiscoverQueueMergesPartialPartitionLeaderObservations(t *testing.T) {
	cert, roots := remoteIntegrationCertificate(t)
	var follower, leader queueDiscoveryNode
	nodes := func() []queueDiscoveryNode { return []queueDiscoveryNode{follower, leader} }
	follower = startQueueDiscoveryNode(t, cert, "partition-follower", func() *apiv1.DescribeQueueResponse {
		return queueDiscoveryResponse(follower, nodes(), map[uint32]queueDiscoveryNode{0: follower}, 2)
	})
	leader = startQueueDiscoveryNode(t, cert, "partition-leader", func() *apiv1.DescribeQueueResponse {
		return queueDiscoveryResponse(leader, nodes(), map[uint32]queueDiscoveryNode{1: leader}, 2)
	})
	client := newQueueDiscoveryClient(t, []Endpoint{queueDiscoveryConfigSeed(follower)}, roots)
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()
	description, err := client.discoverQueue(ctx, QueueRef{UID: "discovery-queue"})
	if err != nil {
		t.Fatalf("跨 seed topology 合并分区 leader observations 失败: %v", err)
	}
	if len(description.Partitions) != 2 || !description.Partitions[0].Ready || !description.Partitions[1].Ready || description.Partitions[0].LeaderNodeUID != follower.nodeUID || description.Partitions[1].LeaderNodeUID != leader.nodeUID {
		t.Fatalf("有效分区 observations 未按 index 合并: %+v", description.Partitions)
	}
}

func TestQueueDescriptionRejectsDuplicateMissingAndOutOfRangeIndexes(t *testing.T) {
	base := QueueDescription{ClusterUID: "c", QueueUID: "q", DefinitionRevision: 7, Partitions: []PartitionRoute{
		{Index: 0, PartitionUID: "p0", OwnerGroupUID: "o0", PlacementEpoch: 1, Ready: true, LeaderEndpoint: "127.0.0.1:1", LeaderNodeUID: "n0", LeaderTerm: 1},
		{Index: 1, PartitionUID: "p1", OwnerGroupUID: "o1", PlacementEpoch: 1, Ready: true, LeaderEndpoint: "127.0.0.1:2", LeaderNodeUID: "n1", LeaderTerm: 1},
	}}
	if err := validateQueueDescription(base); err != nil {
		t.Fatalf("valid description: %v", err)
	}
	bad := cloneQueueDescription(base)
	bad.Partitions[1].Index = 0
	if err := validateQueueDescription(bad); err == nil {
		t.Fatal("duplicate authoritative partition index accepted")
	}
	bad = cloneQueueDescription(base)
	bad.Partitions[1].Index = 2
	if err := validateQueueDescription(bad); err == nil {
		t.Fatal("non-contiguous index accepted")
	}
}

func TestDiscoveryUsesAuthoritativeIndexInsteadOfRepeatedOrder(t *testing.T) {
	// 本例模拟 Proto repeated 顺序与权威 index 相反，cache 映射必须仍按 index。
	q := QueueDescription{ClusterUID: "c", QueueUID: "q", DefinitionRevision: 9, Partitions: []PartitionRoute{
		{Index: 1, PartitionUID: "p1", OwnerGroupUID: "o1", PlacementEpoch: 2, Ready: true, LeaderEndpoint: "127.0.0.1:2", LeaderNodeUID: "n1", LeaderTerm: 1},
		{Index: 0, PartitionUID: "p0", OwnerGroupUID: "o0", PlacementEpoch: 2, Ready: true, LeaderEndpoint: "127.0.0.1:1", LeaderNodeUID: "n0", LeaderTerm: 1},
	}}
	if err := validateQueueDescription(q); err != nil {
		t.Fatalf("unordered repeated field must be accepted by authoritative index: %v", err)
	}
	cache := NewRouteCache()
	if _, err := cache.StoreIfNewer(q); err != nil {
		t.Fatal(err)
	}
	got, ok := cache.Load()
	if !ok {
		t.Fatal("missing cache snapshot")
	}
	if got.Partitions[0].Index != 0 || got.Partitions[0].PartitionUID != "p0" {
		t.Fatalf("cache was not normalized by authoritative index: %+v", got.Partitions)
	}
}
