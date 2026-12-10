package metastore

import (
	"errors"
	"path/filepath"
	"testing"

	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/queue"
	"go.etcd.io/raft/v3/raftpb"
)

func TestCreationAttemptBinaryKeysWithZeroBytesSurviveStateValidation(t *testing.T) {
	store, err := OpenFreshState(filepath.Join(t.TempDir(), "state.db"), testMetaIdentity(1), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if _, err := store.ApplyCommand(1, 1, stateTestGenesis()); err != nil {
		t.Fatal(err)
	}
	stateTestPrepareNodes(t, store, 2)
	create := stateTestQueueCommand("create", "jobs")
	if _, err := store.ApplyCommand(5, 1, create); err != nil {
		t.Fatal(err)
	}
	plan, err := meta.PlanDigest(create.CreateQueue.Definition, create.CreateQueue.Partitions)
	if err != nil {
		t.Fatal(err)
	}
	attempts := []meta.AttemptID{
		{1, 0, 2, 0, 3, 0, 4, 0, 5, 0, 6, 0, 7, 0, 8, 9},
		{9, 8, 7, 6, 5, 4, 3, 2, 1, 0, 0, 0, 0, 0, 0, 0},
		{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16},
	}
	for i, attempt := range attempts {
		command := meta.Command{Kind: meta.CmdBeginQueueCreation, ClusterUID: "cluster", MetaGroupUID: "meta", Admin: &meta.AdminContext{ActionID: meta.ActionID("begin-" + string(rune('a'+i))), Principal: "operator", Reason: "binary attempt key"}, BeginQueueCreation: &meta.BeginQueueCreationInput{QueueUID: "queue-a", ExpectedRevision: 1, AttemptID: attempt, PlanDigest: plan}}
		if _, err := store.ApplyCommand(uint64(6+i), 1, command); err != nil {
			t.Fatalf("含零字节 attempt[%d] 的真实store写入失败: %x: %v", i, attempt, err)
		}
	}
	_, value, err := store.Query(Query{Kind: QueryQueueTopology, QueueUID: "queue-a"})
	if err != nil || !value.Found || value.Topology == nil || value.Topology.Creation == nil {
		t.Fatalf("当前attempt查询失败: found=%v topology=%+v err=%v", value.Found, value.Topology, err)
	}
	if value.Topology.Creation.AttemptID != attempts[len(attempts)-1] || value.Topology.Creation.Number != uint64(len(attempts)) {
		t.Fatalf("current索引未指向最新attempt: %+v", value.Topology.Creation)
	}
}

func TestActivateQueueCreationCommitFailureIsAtomic(t *testing.T) {
	failCommit := false
	store, err := OpenFreshState(filepath.Join(t.TempDir(), "state.db"), testMetaIdentity(1), func(point Point) error {
		if point == BeforeDBCommit && failCommit {
			return errors.New("inject activation commit failure")
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if _, err := store.ApplyCommand(1, 1, stateTestGenesis()); err != nil {
		t.Fatal(err)
	}
	stateTestPrepareNodes(t, store, 2)
	create := stateTestQueueCommand("create", "jobs")
	if _, err := store.ApplyCommand(5, 1, create); err != nil {
		t.Fatal(err)
	}
	plan, err := meta.PlanDigest(create.CreateQueue.Definition, create.CreateQueue.Partitions)
	if err != nil {
		t.Fatal(err)
	}
	attempt := meta.AttemptID{1, 0, 2, 0, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 0}
	begin := meta.Command{Kind: meta.CmdBeginQueueCreation, ClusterUID: "cluster", MetaGroupUID: "meta", Admin: &meta.AdminContext{ActionID: "begin", Principal: "operator", Reason: "test"}, BeginQueueCreation: &meta.BeginQueueCreationInput{QueueUID: "queue-a", ExpectedRevision: 1, AttemptID: attempt, PlanDigest: plan}}
	if result, err := store.ApplyCommand(6, 1, begin); err != nil || result.Code != meta.CodeApplied {
		t.Fatalf("BeginQueueCreation failed: result=%+v err=%v", result, err)
	}
	scope := logcodec.Scope{ClusterUID: "cluster", QueueUID: "queue-a", OwnerGroupUID: "owner-a", PartitionUID: "partition-a"}
	genesis, err := meta.GenesisDigest(scope, []uint64{11, 12, 13})
	if err != nil {
		t.Fatal(err)
	}
	var receipts []meta.ReplicaReadiness
	for i, placement := range create.CreateQueue.Partitions[0].Replicas {
		receipt := meta.ReplicaReadiness{AttemptID: attempt, Scope: scope, NodeUID: placement.NodeUID, ReplicaID: placement.ReplicaID, PlacementEpoch: 1, BootID: [16]byte{byte(i + 1)}, RunID: [16]byte{byte(i + 4)}, Nonce: [16]byte{byte(i + 7)}, RuntimeEpoch: 1, CommitIndex: 4, AppliedIndex: 3, PersistedIndex: 3, GenesisPosition: queue.Position{Index: 2}, AppliedTerm: 1, GenesisDigest: genesis, ConfState: raftpb.ConfState{Voters: []uint64{11, 12, 13}}, Enabled: true, RebuildComplete: true}
		receipts = append(receipts, receipt)
		command := meta.Command{Kind: meta.CmdRecordReplicaReady, ClusterUID: "cluster", MetaGroupUID: "meta", Admin: &meta.AdminContext{ActionID: meta.ActionID("ready-" + string(rune('a'+i))), Principal: "operator", Reason: "test"}, RecordReplicaReady: &meta.RecordReplicaReadyInput{Receipt: receipt}}
		if result, err := store.ApplyCommand(uint64(7+i), 1, command); err != nil || result.Code != meta.CodeApplied {
			t.Fatalf("RecordReplicaReady failed: result=%+v err=%v", result, err)
		}
	}
	digest, err := meta.ReadinessDigest(receipts)
	if err != nil {
		t.Fatal(err)
	}
	activate := meta.Command{Kind: meta.CmdActivateQueueCreation, ClusterUID: "cluster", MetaGroupUID: "meta", Admin: &meta.AdminContext{ActionID: "activate", Principal: "operator", Reason: "test"}, ActivateQueueCreation: &meta.ActivateQueueCreationInput{QueueUID: "queue-a", AttemptID: attempt, ExpectedRevision: 1, ReceiptDigest: digest}}
	failCommit = true
	if _, err := store.ApplyCommand(10, 1, activate); err == nil {
		t.Fatal("注入DB commit故障时 activation 必须失败")
	}
	failCommit = false
	if current, err := store.Meta(); err != nil || current.AppliedIndex != 9 {
		t.Fatalf("失败 activation 推进了 applied: state=%+v err=%v", current, err)
	}
	_, queueValue, err := store.Query(Query{Kind: QueryQueue, QueueUID: "queue-a"})
	if err != nil || !queueValue.Found || queueValue.Queue.Mode != queue.ModeCreating || queueValue.Queue.Revision != 1 {
		t.Fatalf("失败 activation 留下 Queue 部分写入: value=%+v err=%v", queueValue.Queue, err)
	}
	_, partValue, err := store.Query(Query{Kind: QueryPartition, PartitionUID: "partition-a"})
	if err != nil || !partValue.Found || partValue.Partition.State != meta.PartitionCreating {
		t.Fatalf("失败 activation 留下 Partition 部分写入: value=%+v err=%v", partValue.Partition, err)
	}
	_, action, err := store.Query(Query{Kind: QueryAction, ActionID: "activate"})
	if err != nil || action.Found {
		t.Fatalf("失败 activation 留下 ActionReceipt: %+v err=%v", action, err)
	}
	if result, err := store.ApplyCommand(10, 1, activate); err != nil || result.Code != meta.CodeApplied {
		t.Fatalf("事务失败后的合法 activation 重试失败: result=%+v err=%v", result, err)
	}
	_, topology, err := store.Query(Query{Kind: QueryQueueTopology, QueueUID: "queue-a"})
	if err != nil || !topology.Found || topology.Topology.Definition.Mode != queue.ModeActive || topology.Topology.Partitions[0].State != meta.PartitionActive || topology.Topology.Definition.LifecycleEpoch != 1 {
		t.Fatalf("成功重试未原子激活完整拓扑: topology=%+v err=%v", topology.Topology, err)
	}
}
