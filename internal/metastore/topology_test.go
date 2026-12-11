package metastore

import (
	"path/filepath"
	"reflect"
	"testing"

	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/queue"
)

func openQueueTopologyTestStore(t testing.TB, parts []queue.PartitionUID) (*StateStore, meta.QueueDefinition) {
	t.Helper()
	store, err := OpenFreshState(filepath.Join(t.TempDir(), "state.db"), testMetaIdentity(1), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Error(err)
		}
	})
	if _, err := store.ApplyCommand(1, 1, stateTestGenesis()); err != nil {
		t.Fatal(err)
	}
	stateTestPrepareNodes(t, store, 2)
	definition := meta.QueueDefinition{UID: "queue-pages", Name: "pages", Revision: 1, Policy: queue.DefaultTaskPolicy(1), RF: 3, LifecycleEpoch: 1, Mode: queue.ModeCreating, Partitions: parts}
	partitions := make([]meta.PartitionDefinition, 0, len(parts))
	for i, uid := range parts {
		firstReplica := uint64(10*(i+1) + 1)
		partitions = append(partitions, meta.PartitionDefinition{
			UID: uid, QueueUID: definition.UID, OwnerGroupUID: "owner-" + queue.OwnerGroupUID(uid), PlacementEpoch: 1, State: meta.PartitionCreating,
			Replicas: []meta.ReplicaPlacement{{NodeUID: "node-a", ReplicaID: firstReplica}, {NodeUID: "node-b", ReplicaID: firstReplica + 1}, {NodeUID: "node-c", ReplicaID: firstReplica + 2}},
		})
	}
	command := meta.Command{Kind: meta.CmdCreateQueue, ClusterUID: "cluster", MetaGroupUID: "meta", Admin: &meta.AdminContext{ActionID: "create-pages", Principal: "operator", Reason: "topology test"}, CreateQueue: &meta.CreateQueueInput{Definition: definition, Partitions: partitions}}
	if _, err := store.ApplyCommand(5, 1, command); err != nil {
		t.Fatal(err)
	}
	return store, definition
}

func TestQueueTopologyAndNodeAssignmentsUseStablePaginationAndCopies(t *testing.T) {
	store, definition := openQueueTopologyTestStore(t, []queue.PartitionUID{"partition-a", "partition-b"})
	_, catalog, catalogErr := store.Query(Query{Kind: QueryKind("PARTITION_CATALOG"), Limit: 1})
	if catalogErr != nil || !catalog.Found || catalog.Assignments == nil || len(catalog.Assignments.Partitions) != 1 || catalog.Assignments.Next == nil {
		t.Fatal("全局分区目录必须有界并返回续页", catalogErr)
	}
	_, rest, catalogErr := store.Query(Query{Kind: QueryKind("PARTITION_CATALOG"), Limit: 1, Cursor: catalog.Assignments.Next})
	if catalogErr != nil || rest.Assignments == nil || len(rest.Assignments.Partitions) != 1 || rest.Assignments.Partitions[0].UID != "partition-b" || rest.Assignments.Next != nil {
		t.Fatal("全局分区目录续页不完整", catalogErr)
	}
	_, value, err := store.Query(Query{Kind: QueryQueueTopology, QueueUID: definition.UID})
	if err != nil || !value.Found || value.Topology == nil {
		t.Fatalf("QueueTopology query failed: found=%v err=%v", value.Found, err)
	}
	if !reflect.DeepEqual(value.Topology.Definition.Partitions, definition.Partitions) || len(value.Topology.Partitions) != 2 || len(value.Topology.Nodes) != 3 {
		t.Fatalf("QueueTopology 未返回单view完整图: %+v", value.Topology)
	}
	if value.Topology.Nodes[0].UID != "node-a" || value.Topology.Nodes[1].UID != "node-b" || value.Topology.Nodes[2].UID != "node-c" {
		t.Fatalf("去重Node未按UID字节序返回: %+v", value.Topology.Nodes)
	}
	value.Topology.Partitions[0].Replicas[0].NodeUID = "mutated"
	value.Topology.Definition.Partitions[0] = "mutated"
	_, fresh, err := store.Query(Query{Kind: QueryQueueTopology, QueueUID: definition.UID})
	if err != nil || fresh.Topology.Partitions[0].Replicas[0].NodeUID != "node-a" || fresh.Topology.Definition.Partitions[0] != "partition-a" {
		t.Fatalf("QueueTopology 返回值共享了持久视图内存: value=%+v err=%v", fresh.Topology, err)
	}

	_, first, err := store.Query(Query{Kind: QueryNodeAssignments, NodeUID: "node-a", Limit: 1})
	if err != nil || !first.Found || first.Assignments == nil || len(first.Assignments.Partitions) != 1 || first.Assignments.Partitions[0].UID != "partition-a" || first.Assignments.Next == nil || first.Assignments.Next.PartitionUID != "partition-a" {
		t.Fatalf("第一页分配排序/游标无效: result=%+v err=%v", first.Assignments, err)
	}
	_, second, err := store.Query(Query{Kind: QueryNodeAssignments, NodeUID: "node-a", Limit: 1, Cursor: first.Assignments.Next})
	if err != nil || !second.Found || second.Assignments == nil || len(second.Assignments.Partitions) != 1 || second.Assignments.Partitions[0].UID != "partition-b" || second.Assignments.Next != nil {
		t.Fatalf("第二页分配排序/游标无效: result=%+v err=%v", second.Assignments, err)
	}
	if _, _, err := store.Query(Query{Kind: QueryNodeAssignments, NodeUID: "node-a", Limit: 0}); err == nil {
		t.Fatal("NodeAssignments limit=0 必须在访问视图前拒绝")
	}
}

func BenchmarkQueueTopologyThreePartitions(b *testing.B) {
	benchmarkQueueTopologyThreePartitions(b, QueryQueueTopology)
}

func TestQueueDataRouteReturnsOnlyCurrentRoutingFacts(t *testing.T) {
	store, definition := openQueueTopologyTestStore(t, []queue.PartitionUID{"partition-a", "partition-b", "partition-c"})
	routeQuery := Query{Kind: QueryQueueDataRoute, QueueUID: definition.UID}
	routeState, route, err := store.Query(routeQuery)
	if err != nil || !route.Found || route.Topology == nil {
		t.Fatalf("读取数据路由失败: found=%v err=%v", route.Found, err)
	}
	geometry := route.Topology
	fullState, full, err := store.Query(Query{Kind: QueryQueueTopology, QueueUID: definition.UID})
	if err != nil || !full.Found || full.Topology == nil || len(full.Topology.Nodes) != 3 {
		t.Fatalf("管理拓扑不完整: found=%v err=%v", full.Found, err)
	}
	if routeState.AppliedIndex != fullState.AppliedIndex || !reflect.DeepEqual(geometry.Definition, full.Topology.Definition) || !reflect.DeepEqual(geometry.Partitions, full.Topology.Partitions) {
		t.Fatalf("数据路由未返回相同提交位点的队列和分区: route=%+v", geometry)
	}
	if len(geometry.Nodes) != 0 || geometry.Creation != nil || len(geometry.Receipts) != 0 || len(geometry.Cutovers) != 0 || len(geometry.Births) != 0 || route.Node != nil {
		t.Fatalf("数据路由携带了管理查询字段: route=%+v", geometry)
	}
	geometry.Partitions[0].Replicas[0].NodeUID = "mutated"
	_, fresh, err := store.Query(routeQuery)
	if err != nil || fresh.Topology == nil || fresh.Topology.Partitions[0].Replicas[0].NodeUID != "node-a" {
		t.Fatalf("修改响应影响了后续数据路由: found=%v err=%v", fresh.Found, err)
	}
	routeQuery.QueueUID = "missing"
	_, missing, err := store.Query(routeQuery)
	if err != nil || missing.Found || missing.Topology != nil {
		t.Fatalf("不存在的队列返回了数据路由: found=%v err=%v", missing.Found, err)
	}
}

func BenchmarkQueueDataRouteThreePartitions(b *testing.B) {
	benchmarkQueueTopologyThreePartitions(b, QueryQueueDataRoute)
}

func benchmarkQueueTopologyThreePartitions(b *testing.B, kind QueryKind) {
	b.Helper()
	store, definition := openQueueTopologyTestStore(b, []queue.PartitionUID{"partition-a", "partition-b", "partition-c"})
	query := Query{Kind: kind, QueueUID: definition.UID}
	_, value, err := store.Query(query)
	if err != nil || value.Topology == nil || len(value.Topology.Partitions) != 3 {
		b.Fatalf("三分区拓扑的基准数据不完整: %v", err)
	}
	b.ReportAllocs()
	for b.Loop() {
		if _, _, err := store.Query(query); err != nil {
			b.Fatal(err)
		}
	}
}
