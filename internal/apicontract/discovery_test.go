package apicontract

import (
	"errors"
	"testing"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/queue"
)

func TestDescribeQueueDoesNotInferActualMembershipFromDesired(t *testing.T) {
	cluster, definition, partitions, nodes, metaObservation := discoveryFixture(false)
	got, err := DescribeQueue(cluster, definition, partitions, nodes, metaObservation, nil)
	if err != nil {
		t.Fatal(err)
	}
	item := got.GetPartitions()[0]
	if len(item.GetDesiredReplicas()) != 1 || item.GetDesiredReplicas()[0].GetNodeUid() != "node-a" {
		t.Fatalf("desired 副本未保留: %v", item.GetDesiredReplicas())
	}
	if item.GetActualVoters() != nil || item.GetActualLearners() != nil || item.GetObservation() != nil || item.GetLeaderHint() != nil {
		t.Fatalf("无 actual 投影时不得从 desired 生成 actual/hint: %v", item)
	}
}

func TestDescribeQueueAssignsPartitionIndexFromAuthoritativeDefinitionOrder(t *testing.T) {
	cluster, definition, partitions, nodes, metaObservation := discoveryFixture(false)
	definition.Partitions = []queue.PartitionUID{"partition-a", "partition-b"}
	definition.Revision = 9
	second := partitions[0].Clone()
	second.UID = "partition-b"
	second.OwnerGroupUID = "owner-b"
	second.Replicas = []meta.ReplicaPlacement{{NodeUID: "node-a", ReplicaID: 1}}
	partitions = append(partitions, second)
	got, err := DescribeQueue(cluster, definition, partitions, nodes, metaObservation, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got.GetDefinitionRevision() != 9 || len(got.GetPartitions()) != 2 {
		t.Fatalf("index 必须绑定当前 definition revision 且覆盖完整集合：%v", got)
	}
	for i, partition := range got.GetPartitions() {
		if partition.GetPartitionIndex() != uint32(i) || partition.GetPartitionUid() != string(definition.Partitions[i]) {
			t.Fatalf("分区 index 不匹配权威有序定义：index=%d uid=%s", partition.GetPartitionIndex(), partition.GetPartitionUid())
		}
	}
	partitions[0], partitions[1] = partitions[1], partitions[0]
	if _, err := DescribeQueue(cluster, definition, partitions, nodes, metaObservation, nil); !errors.Is(err, ErrProtocol) {
		t.Fatalf("实际分区定义乱序时必须拒绝：%v", err)
	}
}

func TestDescribeQueueRejectsDesiredReplicaWithoutNodeRecord(t *testing.T) {
	cluster, definition, partitions, nodes, metaObservation := discoveryFixture(false)
	partitions[0].Replicas[0].NodeUID = "n-missing"
	if _, err := DescribeQueue(cluster, definition, partitions, nodes, metaObservation, nil); !errors.Is(err, ErrProtocol) {
		t.Fatalf("未登记节点的 desired replica 应拒绝: %v", err)
	}
}

func TestDescribeQueueValidatesActualIdentityMembershipAndSource(t *testing.T) {
	cluster, definition, partitions, nodes, metaObservation := discoveryFixture(true)
	proof := PartitionObservation{
		PartitionUID: "partition-a", OwnerGroupUID: "owner-a", PlacementEpoch: 1,
		ActualVoters: []meta.ReplicaPlacement{{NodeUID: "node-a", ReplicaID: 1}},
		Observation:  Observation{OwnerGroupUID: "owner-a", SourceNodeUID: "node-a", Term: 3, Commit: 9, Applied: 9, Consistency: apiv1.Consistency_CONSISTENCY_EVENTUAL},
	}
	if _, err := DescribeQueue(cluster, definition, partitions, nodes, metaObservation, []PartitionObservation{proof}); err != nil {
		t.Fatalf("合法 actual 投影被拒绝: %v", err)
	}
	wrongMember := proof
	wrongMember.ActualVoters = []meta.ReplicaPlacement{{NodeUID: "node-b", ReplicaID: 1}}
	if _, err := DescribeQueue(cluster, definition, partitions, nodes, metaObservation, []PartitionObservation{wrongMember}); !errors.Is(err, ErrProtocol) {
		t.Fatalf("desired 成员外的 actual voter 应拒绝: %v", err)
	}
	wrongSource := proof
	wrongSource.Observation.SourceNodeUID = "unknown"
	if _, err := DescribeQueue(cluster, definition, partitions, nodes, metaObservation, []PartitionObservation{wrongSource}); !errors.Is(err, ErrProtocol) {
		t.Fatalf("未知 observation 来源应拒绝: %v", err)
	}
}

func TestDescribeQueueLeaderHintNeedsActualVoterClientEndpoint(t *testing.T) {
	cluster, definition, partitions, nodes, metaObservation := discoveryFixture(false)
	proof := PartitionObservation{
		PartitionUID: "partition-a", OwnerGroupUID: "owner-a", PlacementEpoch: 1,
		ActualVoters: []meta.ReplicaPlacement{{NodeUID: "node-a", ReplicaID: 1}},
		Observation:  Observation{OwnerGroupUID: "owner-a", SourceNodeUID: "node-a", Term: 3, Commit: 9, Applied: 9, Consistency: apiv1.Consistency_CONSISTENCY_EVENTUAL},
		LeaderHint:   &apiv1.LeaderHint{NodeUid: "node-a", ClientEndpoint: "127.0.0.1:9000", ObservedTerm: 3},
	}
	if _, err := DescribeQueue(cluster, definition, partitions, nodes, metaObservation, []PartitionObservation{proof}); !errors.Is(err, ErrProtocol) {
		t.Fatalf("Raft endpoint 不得回退为 Client endpoint: %v", err)
	}
}

func TestDescribeQueueActualProjectionRequiresVoter(t *testing.T) {
	cluster, definition, partitions, nodes, metaObservation := discoveryFixture(false)
	proof := PartitionObservation{
		PartitionUID: "partition-a", OwnerGroupUID: "owner-a", PlacementEpoch: 1,
		ActualLearners: []meta.ReplicaPlacement{{NodeUID: "node-a", ReplicaID: 1}},
		Observation:    Observation{OwnerGroupUID: "owner-a", SourceNodeUID: "node-a", Term: 3, Commit: 9, Applied: 9, Consistency: apiv1.Consistency_CONSISTENCY_EVENTUAL},
	}
	if _, err := DescribeQueue(cluster, definition, partitions, nodes, metaObservation, []PartitionObservation{proof}); !errors.Is(err, ErrProtocol) {
		t.Fatalf("actual 投影没有 voter 时应拒绝: %v", err)
	}
}

func TestDescribeQueuePreservesLearnerAndJointOutgoingWithoutPromotingTarget(t *testing.T) {
	cluster, definition, partitions, nodes, observation := discoveryFixture(true)
	definition.RF = 3
	definition.DevelopmentSingleNode = false
	definition.Partitions = []queue.PartitionUID{"partition-a"}
	partitions[0].State = meta.PartitionActive
	partitions[0].Replicas = []meta.ReplicaPlacement{{NodeUID: "node-a", ReplicaID: 1}, {NodeUID: "node-b", ReplicaID: 2}, {NodeUID: "node-c", ReplicaID: 3}}
	nodes = append(nodes, discoveryNode("node-b", "127.0.0.1:9002", "127.0.0.1:9102"), discoveryNode("node-c", "127.0.0.1:9003", "127.0.0.1:9103"), discoveryNode("node-d", "127.0.0.1:9004", "127.0.0.1:9104"))
	observation.MetaGroupUID = "meta-a"
	learner := PartitionObservation{PartitionUID: "partition-a", OwnerGroupUID: "owner-a", PlacementEpoch: 1,
		ActualVoters:   []meta.ReplicaPlacement{{NodeUID: "node-a", ReplicaID: 1}, {NodeUID: "node-b", ReplicaID: 2}, {NodeUID: "node-c", ReplicaID: 3}},
		ActualLearners: []meta.ReplicaPlacement{{NodeUID: "node-d", ReplicaID: 4}},
		Observation:    Observation{OwnerGroupUID: "owner-a", SourceNodeUID: "node-a", Term: 3, Commit: 9, Applied: 9, Consistency: apiv1.Consistency_CONSISTENCY_EVENTUAL},
		LeaderHint:     &apiv1.LeaderHint{NodeUid: "node-a", ClientEndpoint: "127.0.0.1:9000", ObservedTerm: 3}}
	got, err := DescribeQueue(cluster, definition, partitions, nodes, observation, []PartitionObservation{learner})
	if err != nil {
		t.Fatalf("合法learner配置被丢弃: %v", err)
	}
	if len(got.GetPartitions()[0].GetActualVoters()) != 3 || len(got.GetPartitions()[0].GetActualLearners()) != 1 || len(got.GetPartitions()[0].GetActualOutgoingVoters()) != 0 {
		t.Fatalf("learner ConfState投影错误: %v", got.GetPartitions()[0])
	}
	joint := learner
	joint.ActualLearners = nil
	joint.ActualVoters = []meta.ReplicaPlacement{{NodeUID: "node-a", ReplicaID: 1}, {NodeUID: "node-b", ReplicaID: 2}, {NodeUID: "node-d", ReplicaID: 4}}
	joint.ActualOutgoingVoters = []meta.ReplicaPlacement{{NodeUID: "node-a", ReplicaID: 1}, {NodeUID: "node-b", ReplicaID: 2}, {NodeUID: "node-c", ReplicaID: 3}}
	got, err = DescribeQueue(cluster, definition, partitions, nodes, observation, []PartitionObservation{joint})
	if err != nil {
		t.Fatalf("合法joint配置被丢弃: %v", err)
	}
	item := got.GetPartitions()[0]
	if len(item.GetActualVoters()) != 3 || item.GetActualVoters()[2].GetNodeUid() != "node-d" || len(item.GetActualOutgoingVoters()) != 3 || item.GetLeaderHint().GetNodeUid() != "node-a" {
		t.Fatalf("joint不得被压成stable union: %v", item)
	}
	joint.LeaderHint = &apiv1.LeaderHint{NodeUid: "node-d", ClientEndpoint: "127.0.0.1:9004", ObservedTerm: 3}
	if _, err := DescribeQueue(cluster, definition, partitions, nodes, observation, []PartitionObservation{joint}); !errors.Is(err, ErrProtocol) {
		t.Fatalf("非正式placement的D不得取得leader hint: %v", err)
	}
	joint.LeaderHint = nil
	joint.ActualVoters = append(joint.ActualVoters, meta.ReplicaPlacement{NodeUID: "node-c", ReplicaID: 3})
	if _, err := DescribeQueue(cluster, definition, partitions, nodes, observation, []PartitionObservation{joint}); !errors.Is(err, ErrProtocol) {
		t.Fatalf("伪joint配置不得接受: %v", err)
	}
}

func TestDescribeQueueRejectsUnknownLeaderHintFields(t *testing.T) {
	cluster, definition, partitions, nodes, metaObservation := discoveryFixture(true)
	hint := &apiv1.LeaderHint{NodeUid: "node-a", ClientEndpoint: "127.0.0.1:9000", ObservedTerm: 3}
	hint.ProtoReflect().SetUnknown([]byte{0x98, 0x06, 0x01})
	proof := PartitionObservation{
		PartitionUID: "partition-a", OwnerGroupUID: "owner-a", PlacementEpoch: 1,
		ActualVoters: []meta.ReplicaPlacement{{NodeUID: "node-a", ReplicaID: 1}},
		Observation:  Observation{OwnerGroupUID: "owner-a", SourceNodeUID: "node-a", Term: 3, Commit: 9, Applied: 9, Consistency: apiv1.Consistency_CONSISTENCY_EVENTUAL},
		LeaderHint:   hint,
	}
	if _, err := DescribeQueue(cluster, definition, partitions, nodes, metaObservation, []PartitionObservation{proof}); !errors.Is(err, ErrProtocol) {
		t.Fatalf("包含未知字段的 leader hint 应拒绝: %v", err)
	}
}

func TestDescribeClusterRequiresUniqueValidatedNodesAndMatchingMetaObservation(t *testing.T) {
	observation := Observation{MetaGroupUID: "meta-a", SourceNodeUID: "node-a", Term: 2, Commit: 7, Applied: 7, Consistency: apiv1.Consistency_CONSISTENCY_EVENTUAL}
	nodes := []meta.NodeRecord{discoveryNode("node-a", "", "127.0.0.1:9001")}
	got, err := DescribeCluster("cluster-a", "meta-a", nodes, observation)
	if err != nil || got.GetNodes()[0].GetClient() != "" || got.GetNodes()[0].GetRaft() != "127.0.0.1:9001" {
		t.Fatalf("节点端点投影失败: response=%v err=%v", got, err)
	}
	if _, err := DescribeCluster("cluster-a", "meta-other", nodes, observation); !errors.Is(err, ErrProtocol) {
		t.Fatalf("不匹配的 meta group 应拒绝: %v", err)
	}
	if _, err := DescribeCluster("cluster-a", "meta-a", append(nodes, nodes[0]), observation); !errors.Is(err, ErrProtocol) {
		t.Fatalf("重复节点应拒绝: %v", err)
	}
}

func TestDescribeClusterDirectoryProjectsValidatedCurrentAttributes(t *testing.T) {
	observation := Observation{MetaGroupUID: "meta-a", SourceNodeUID: "node-a", Term: 2, Commit: 7, Applied: 7, ReadIndex: 7, Consistency: apiv1.Consistency_CONSISTENCY_LINEARIZABLE}
	nodes := []meta.NodeRecord{
		discoveryNode("node-a", "127.0.0.1:9000", "127.0.0.1:9001"),
		discoveryNode("node-b", "127.0.0.1:9010", "127.0.0.1:9011"),
	}
	attributes := []meta.NodeDirectoryAttributes{{Attributes: meta.NodeAttributes{NodeUID: "node-a", NodeRevision: 1, Roles: meta.NodeRoleController | meta.NodeRoleData, FaultDomain: "fd-a"}, Source: meta.NodeAttributesInitialCatalog}}
	got, err := DescribeClusterDirectory("cluster-a", "meta-a", nodes, attributes, observation)
	if err != nil {
		t.Fatalf("目录属性投影失败: %v", err)
	}
	endpoint := got.GetNodes()[0]
	if endpoint.GetRevision() != attributes[0].Attributes.NodeRevision {
		t.Fatalf("属性未绑定当前节点revision: %+v", endpoint)
	}
	// 已知属性必须完整映射，无权威属性的节点继续保留在清单中。
	value := endpoint.GetAttributes()
	if value == nil || value.GetSource() != "INITIAL_CATALOG" || value.GetFaultDomain() != "fd-a" || !value.GetController() || !value.GetData() {
		t.Fatalf("投影目录属性不匹配: %+v", value)
	}
	if len(got.GetNodes()) != 2 || got.GetNodes()[1].GetAttributes() != nil {
		t.Fatalf("无属性节点应保留且 Attributes 为空: %+v", got.GetNodes())
	}
	for _, bad := range [][]meta.NodeDirectoryAttributes{
		append(attributes, attributes[0]),
		{{Attributes: meta.NodeAttributes{NodeUID: "orphan", NodeRevision: 1, Roles: meta.NodeRoleData, FaultDomain: "fd-a"}, Source: meta.NodeAttributesInitialCatalog}},
		{{Attributes: meta.NodeAttributes{NodeUID: "node-a", NodeRevision: 2, Roles: meta.NodeRoleData, FaultDomain: "fd-a"}, Source: meta.NodeAttributesInitialCatalog}},
		{{Attributes: attributes[0].Attributes, Source: "UNKNOWN"}},
	} {
		if _, err := DescribeClusterDirectory("cluster-a", "meta-a", nodes, bad, observation); !errors.Is(err, ErrProtocol) {
			t.Errorf("无效目录属性应拒绝: %+v err=%v", bad, err)
		}
	}
}

func TestNormalizeDescribeQueueRequestRequiresExactlyOneSelector(t *testing.T) {
	for _, wire := range []*apiv1.DescribeQueueRequest{
		{},
		{ClusterUid: "cluster-a"},
		{ClusterUid: "cluster-a", QueueUid: "queue-a", Name: "queue-name"},
	} {
		if _, _, _, err := NormalizeDescribeQueueRequest(wire); !errors.Is(err, ErrInvalidArgument) {
			t.Errorf("selector不满足恰选其一应拒绝: request=%v err=%v", wire, err)
		}
	}
	cluster, uid, name, err := NormalizeDescribeQueueRequest(&apiv1.DescribeQueueRequest{ClusterUid: "cluster-a", QueueUid: "queue-a"})
	if err != nil || cluster != "cluster-a" || uid != "queue-a" || name != "" {
		t.Fatalf("UID 查询规范化错误: cluster=%q uid=%q name=%q err=%v", cluster, uid, name, err)
	}
	if _, _, _, err := NormalizeDescribeQueueRequest(&apiv1.DescribeQueueRequest{ClusterUid: "cluster-a", Name: "queue\x00name"}); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("含控制字符的队列名称应拒绝: %v", err)
	}
}

func discoveryFixture(client bool) (meta.ClusterUID, meta.QueueDefinition, []meta.PartitionDefinition, []meta.NodeRecord, Observation) {
	node := discoveryNode("node-a", "", "127.0.0.1:9001")
	if client {
		node.Endpoints.Client = "127.0.0.1:9000"
	}
	definition := meta.QueueDefinition{
		UID: "queue-a", Name: "jobs", Revision: 4, Policy: queue.DefaultTaskPolicy(1),
		RF: 1, DevelopmentSingleNode: true, LifecycleEpoch: 2, Mode: queue.ModeActive,
		Partitions: []queue.PartitionUID{"partition-a"},
	}
	partition := meta.PartitionDefinition{
		UID: "partition-a", QueueUID: "queue-a", OwnerGroupUID: "owner-a", PlacementEpoch: 1,
		State: meta.PartitionCreating, Replicas: []meta.ReplicaPlacement{{NodeUID: "node-a", ReplicaID: 1}},
	}
	metaObservation := Observation{MetaGroupUID: "meta-a", SourceNodeUID: "node-a", Term: 3, Commit: 9, Applied: 9, Consistency: apiv1.Consistency_CONSISTENCY_EVENTUAL}
	return "cluster-a", definition, []meta.PartitionDefinition{partition}, []meta.NodeRecord{node}, metaObservation
}

func discoveryNode(uid meta.NodeUID, client, raft string) meta.NodeRecord {
	var fingerprint [32]byte
	fingerprint[0] = 1
	return meta.NodeRecord{
		UID: uid, Revision: 1,
		Endpoints: meta.EndpointSet{Client: client, Raft: raft},
		Binding:   meta.CertificateBinding{SAN: string(uid), Fingerprint: fingerprint},
		State:     meta.NodeActive,
	}
}
