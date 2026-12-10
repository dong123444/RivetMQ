package metastore

import (
	"encoding/json"
	"errors"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/queue"
	bolt "go.etcd.io/bbolt"
	"go.etcd.io/raft/v3/raftpb"
)

var stateBucketNames = [][]byte{
	[]byte("store_meta"), []byte("logical_meta"), []byte("nodes"), []byte("queues"),
	[]byte("partitions"), []byte("names"), []byte("used_ids"), []byte("owner_partitions"),
	[]byte("replica_partitions"), []byte("actions"), []byte("audits"), []byte("creation_attempts"), []byte("replica_readiness"), []byte("initial_catalog"),
}

func stateTestGenesis() meta.Command {
	return meta.Command{Kind: meta.CmdGenesis, ClusterUID: "cluster", MetaGroupUID: "meta", Genesis: &meta.GenesisInput{FormatVersion: 1}}
}

func stateTestQueueCommand(action meta.ActionID, name string) meta.Command {
	definition := meta.QueueDefinition{
		UID: "queue-a", Name: name, Revision: 1, Policy: queue.DefaultTaskPolicy(1),
		RF: 3, LifecycleEpoch: 1, Mode: queue.ModeCreating,
		Partitions: []queue.PartitionUID{"partition-a"},
	}
	partition := meta.PartitionDefinition{
		UID: "partition-a", QueueUID: definition.UID, OwnerGroupUID: "owner-a",
		PlacementEpoch: 1, State: meta.PartitionCreating,
		Replicas: []meta.ReplicaPlacement{
			{NodeUID: "node-a", ReplicaID: 11},
			{NodeUID: "node-b", ReplicaID: 12},
			{NodeUID: "node-c", ReplicaID: 13},
		},
	}
	return meta.Command{
		Kind: meta.CmdCreateQueue, ClusterUID: "cluster", MetaGroupUID: "meta",
		Admin:       &meta.AdminContext{ActionID: action, Principal: "operator", Reason: "test"},
		CreateQueue: &meta.CreateQueueInput{Definition: definition, Partitions: []meta.PartitionDefinition{partition}},
	}
}

func stateTestRegisterNode(action meta.ActionID, nodeUID meta.NodeUID) meta.Command {
	var fingerprint [32]byte
	fingerprint[0] = 1
	return meta.Command{
		Kind: meta.CmdRegisterNode, ClusterUID: "cluster", MetaGroupUID: "meta",
		Admin: &meta.AdminContext{ActionID: action, Principal: "operator", Reason: "test"},
		RegisterNode: &meta.RegisterNodeInput{Node: meta.NodeRecord{
			UID: nodeUID, Revision: 1,
			Endpoints: meta.EndpointSet{Raft: string(nodeUID) + ".example:9000"},
			Binding:   meta.CertificateBinding{SAN: string(nodeUID) + ".example", Fingerprint: fingerprint},
			State:     meta.NodeJoining,
		}},
	}
}

func stateTestPrepareNodes(t *testing.T, store *StateStore, firstIndex uint64) uint64 {
	t.Helper()
	for i, node := range []meta.NodeUID{"node-a", "node-b", "node-c"} {
		index := firstIndex + uint64(i)
		if _, err := store.ApplyCommand(index, 1, stateTestRegisterNode(meta.ActionID("register-"+string(node)), node)); err != nil {
			t.Fatalf("登记节点 %s 失败: %v", node, err)
		}
	}
	return firstIndex + 2
}

func TestMetaStateCreatesFreshBoltDBWithFixedBuckets(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.db")
	store, err := OpenFreshState(path, testMetaIdentity(1), nil)
	if err != nil {
		t.Fatalf("打开新状态库失败: %v", err)
	}
	if store == nil || store.db == nil {
		t.Fatal("OpenFreshState 未返回真实 bbolt 数据库")
	}
	if err := store.db.View(func(tx *bolt.Tx) error {
		for _, name := range stateBucketNames {
			if tx.Bucket(name) == nil {
				return errors.New("固定状态 bucket 缺失: " + string(name))
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("固定 13 个状态 bucket 不完整: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("关闭状态库失败: %v", err)
	}
	if _, err := OpenFreshState(path, testMetaIdentity(1), nil); err == nil {
		t.Fatal("OpenFreshState 覆盖了已存在的数据库")
	}
}

func TestMetaStateCreateQueueIsAtomicAcrossAllAssociations(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.db")
	failCommit := false
	hook := func(point Point) error {
		if point == BeforeDBCommit && failCommit {
			return errors.New("注入事务提交前故障")
		}
		return nil
	}
	store, err := OpenFreshState(path, testMetaIdentity(1), hook)
	if err != nil {
		t.Fatalf("打开状态库失败: %v", err)
	}
	defer store.Close()
	if _, err := store.ApplyCommand(1, 1, stateTestGenesis()); err != nil {
		t.Fatalf("应用 Genesis 失败: %v", err)
	}
	before := stateTestPrepareNodes(t, store, 2)
	cmd := stateTestQueueCommand("action-a", "jobs")
	failCommit = true
	if _, err := store.ApplyCommand(before+1, 1, cmd); err == nil {
		t.Fatal("事务提交前故障未阻止 CreateQueue")
	}
	failCommit = false
	metaAfterFailure, err := store.Meta()
	if err != nil {
		t.Fatalf("读取事务失败后的 header: %v", err)
	}
	if metaAfterFailure.AppliedIndex != before {
		t.Fatalf("事务失败仍推进 applied: before=%d after=%+v", before, metaAfterFailure)
	}
	for _, query := range []Query{
		{Kind: QueryQueue, QueueUID: "queue-a"},
		{Kind: QueryPartition, PartitionUID: "partition-a"},
		{Kind: QueryQueueName, Name: "jobs"},
		{Kind: QueryAction, ActionID: "action-a"},
		{Kind: QueryAudit, AuditSequence: 4},
	} {
		_, value, queryErr := store.Query(query)
		if queryErr != nil || value.Found {
			t.Fatalf("失败事务留下部分关联，query=%+v value=%+v err=%v", query, value, queryErr)
		}
	}
	failCommit = false
	if result, err := store.ApplyCommand(before+1, 1, cmd); err != nil || result.Code != meta.CodeApplied {
		t.Fatalf("重试 CreateQueue 失败: result=%+v err=%v", result, err)
	}
	for _, query := range []Query{
		{Kind: QueryQueue, QueueUID: "queue-a"},
		{Kind: QueryPartition, PartitionUID: "partition-a"},
		{Kind: QueryQueueName, Name: "jobs"},
		{Kind: QueryAction, ActionID: "action-a"},
		{Kind: QueryAudit, AuditSequence: 4},
	} {
		_, value, queryErr := store.Query(query)
		if queryErr != nil || !value.Found {
			t.Fatalf("成功事务未保存完整关联，query=%+v value=%+v err=%v", query, value, queryErr)
		}
	}
	if err := store.db.View(func(tx *bolt.Tx) error {
		for _, id := range []meta.UsedID{
			{Kind: meta.IDQueue, Value: "queue-a"},
			{Kind: meta.IDPartition, Value: "partition-a"},
			{Kind: meta.IDOwnerGroup, Value: "owner-a"},
			{Kind: meta.IDReplica, Value: "11"},
			{Kind: meta.IDReplica, Value: "12"},
			{Kind: meta.IDReplica, Value: "13"},
		} {
			key, err := encodeUsedID(id)
			if err != nil || !reflect.DeepEqual(tx.Bucket(bucketUsedIDs).Get(key), []byte{1}) {
				return errors.New("成功创建缺少永久 ID: " + string(id.Kind) + "/" + id.Value)
			}
		}
		if got := tx.Bucket(bucketOwnerPartitions).Get([]byte("owner-a")); !reflect.DeepEqual(got, []byte("partition-a")) {
			return errors.New("OwnerGroup 反查缺失")
		}
		for _, replica := range []uint64{11, 12, 13} {
			if got := tx.Bucket(bucketReplicaParts).Get(encodeReplicaID(replica)); !reflect.DeepEqual(got, []byte("partition-a")) {
				return errors.New("Replica 反查缺失")
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("成功 CreateQueue 的永久 ID 或反查关系不完整: %v", err)
	}
}

func TestMetaStateReplayKeepsFirstResultAndAdvancesCurrentPosition(t *testing.T) {
	store, err := OpenFreshState(filepath.Join(t.TempDir(), "state.db"), testMetaIdentity(1), nil)
	if err != nil {
		t.Fatalf("打开状态库失败: %v", err)
	}
	defer store.Close()
	if _, err := store.ApplyCommand(1, 1, stateTestGenesis()); err != nil {
		t.Fatal(err)
	}
	stateTestPrepareNodes(t, store, 2)
	first, err := store.ApplyCommand(5, 1, stateTestQueueCommand("action-a", "jobs"))
	if err != nil || first.Code != meta.CodeApplied {
		t.Fatalf("首次命令失败: result=%+v err=%v", first, err)
	}
	replay, err := store.ApplyCommand(6, 1, stateTestQueueCommand("action-a", "jobs"))
	if err != nil || replay.Code != meta.CodeAlreadyApplied || replay.AppliedPosition != first.AppliedPosition || replay.ActionID != first.ActionID || replay.QueueUID != first.QueueUID {
		t.Fatalf("重放未返回首次回执: first=%+v replay=%+v err=%v", first, replay, err)
	}
	current, err := store.Meta()
	if err != nil || current.AppliedIndex != 6 || current.AppliedTerm != 1 {
		t.Fatalf("历史回执位置阻止本次 applied 前进: meta=%+v err=%v", current, err)
	}
	conflict, err := store.ApplyCommand(7, 1, stateTestQueueCommand("action-a", "other-name"))
	if err != nil || conflict.Code != meta.CodeConflict {
		t.Fatalf("冲突重放未被记录: result=%+v err=%v", conflict, err)
	}
	_, action, err := store.Query(Query{Kind: QueryAction, ActionID: "action-a"})
	if err != nil || !action.Found || action.Action == nil || action.Action.FirstResult != first {
		t.Fatalf("冲突覆盖了首次 action 回执: value=%+v err=%v", action, err)
	}
	_, audit, err := store.Query(Query{Kind: QueryAudit, AuditSequence: 5})
	if err != nil || !audit.Found || audit.Audit == nil || audit.Audit.Result.Code != meta.CodeConflict {
		t.Fatalf("冲突没有新增审计: value=%+v err=%v", audit, err)
	}
}

func TestMetaStateRejectedFirstActionKeepsReceiptAndConflictOnlyAddsAudit(t *testing.T) {
	store, err := OpenFreshState(filepath.Join(t.TempDir(), "state.db"), testMetaIdentity(1), nil)
	if err != nil {
		t.Fatalf("打开状态库失败: %v", err)
	}
	defer store.Close()
	if _, err := store.ApplyCommand(1, 1, stateTestGenesis()); err != nil {
		t.Fatal(err)
	}
	stateTestPrepareNodes(t, store, 2)
	if _, err := store.ApplyCommand(5, 1, stateTestQueueCommand("action-success", "jobs")); err != nil {
		t.Fatal(err)
	}
	rejectedCommand := stateTestQueueCommand("action-rejected", "jobs")
	rejectedCommand.CreateQueue.Definition.UID = "queue-b"
	rejectedCommand.CreateQueue.Definition.Partitions[0] = "partition-b"
	rejectedCommand.CreateQueue.Partitions[0].UID = "partition-b"
	rejectedCommand.CreateQueue.Partitions[0].QueueUID = "queue-b"
	rejectedCommand.CreateQueue.Partitions[0].OwnerGroupUID = "owner-b"
	for i := range rejectedCommand.CreateQueue.Partitions[0].Replicas {
		rejectedCommand.CreateQueue.Partitions[0].Replicas[i].ReplicaID += 10
	}
	first, err := store.ApplyCommand(6, 1, rejectedCommand)
	if err != nil || first.Code != meta.CodeConflict || first.AppliedPosition.Index != 6 {
		t.Fatalf("首次拒绝没有得到 action 回执: result=%+v err=%v", first, err)
	}
	replay, err := store.ApplyCommand(7, 1, rejectedCommand)
	if err != nil || replay != first {
		t.Fatalf("首次拒绝的 action 重放不一致: first=%+v replay=%+v err=%v", first, replay, err)
	}
	conflictingCommand := rejectedCommand.Clone()
	conflictingCommand.CreateQueue.Definition.Name = "different-name"
	conflict, err := store.ApplyCommand(8, 1, conflictingCommand)
	if err != nil || conflict.Code != meta.CodeConflict || conflict.AppliedPosition.Index != 8 {
		t.Fatalf("同 action 冲突未产生拒绝审计: result=%+v err=%v", conflict, err)
	}
	_, receipt, err := store.Query(Query{Kind: QueryAction, ActionID: "action-rejected"})
	if err != nil || !receipt.Found || receipt.Action == nil || receipt.Action.FirstResult != first {
		t.Fatalf("同 action 冲突覆盖了首次拒绝回执: value=%+v err=%v", receipt, err)
	}
	_, audit, err := store.Query(Query{Kind: QueryAudit, AuditSequence: 6})
	if err != nil || !audit.Found || audit.Audit == nil || audit.Audit.Result.Code != meta.CodeConflict || audit.Audit.Context.ActionID != "action-rejected" {
		t.Fatalf("冲突未追加独立审计: value=%+v err=%v", audit, err)
	}
	current, err := store.Meta()
	if err != nil || current.AppliedIndex != 8 {
		t.Fatalf("审计冲突后 store applied 未推进: meta=%+v err=%v", current, err)
	}
}

func TestMetaStateRejectsGapsAndTermRegression(t *testing.T) {
	store, err := OpenFreshState(filepath.Join(t.TempDir(), "state.db"), testMetaIdentity(1), nil)
	if err != nil {
		t.Fatalf("打开状态库失败: %v", err)
	}
	defer store.Close()
	if _, err := store.ApplyCommand(1, 2, stateTestGenesis()); err != nil {
		t.Fatal(err)
	}
	if err := store.Advance(2, 2, &raftpb.ConfState{Voters: []uint64{1}}); err != nil {
		t.Fatalf("连续位置推进失败: %v", err)
	}
	if err := store.Advance(4, 2, nil); err == nil {
		t.Fatal("存储接受了 applied index 缺口")
	}
	if err := store.Advance(3, 1, nil); err == nil {
		t.Fatal("存储接受了 term 回退")
	}
	current, err := store.Meta()
	if err != nil || current.AppliedIndex != 2 || current.AppliedTerm != 2 || !reflect.DeepEqual(current.ConfState.Voters, []uint64{1}) {
		t.Fatalf("拒绝非法推进后状态被部分修改: meta=%+v err=%v", current, err)
	}
	current.ConfState.Voters[0] = 9
	again, err := store.Meta()
	if err != nil || !reflect.DeepEqual(again.ConfState.Voters, []uint64{1}) {
		t.Fatalf("Meta 返回的 ConfState 可修改存储状态: meta=%+v err=%v", again, err)
	}
}

func TestMetaStateQueryReportsCorruptionInsteadOfMissingObject(t *testing.T) {
	store, err := OpenFreshState(filepath.Join(t.TempDir(), "state.db"), testMetaIdentity(1), nil)
	if err != nil {
		t.Fatalf("打开状态库失败: %v", err)
	}
	defer store.Close()
	if _, err := store.ApplyCommand(1, 1, stateTestGenesis()); err != nil {
		t.Fatal(err)
	}
	if err := store.db.Update(func(tx *bolt.Tx) error {
		bucket := tx.Bucket([]byte("nodes"))
		if bucket == nil {
			return errors.New("nodes bucket 缺失")
		}
		return bucket.Put([]byte("node-corrupt"), []byte("{"))
	}); err != nil {
		t.Fatalf("注入损坏对象失败: %v", err)
	}
	_, value, err := store.Query(Query{Kind: QueryNode, NodeUID: "node-corrupt"})
	if err == nil || value.Found {
		t.Fatalf("损坏对象被伪装成缺失或成功: value=%+v err=%v", value, err)
	}
}

func TestMetaStateRejectsBusinessRowsBeforeGenesis(t *testing.T) {
	for _, entry := range []string{"Query", "Meta", "ApplyCommand", "Advance"} {
		t.Run(entry, func(t *testing.T) {
			store, err := OpenFreshState(filepath.Join(t.TempDir(), "state.db"), testMetaIdentity(1), nil)
			if err != nil {
				t.Fatalf("打开状态库失败: %v", err)
			}
			defer store.Close()
			orphan := stateTestRegisterNode("orphan-action", "orphan-node").RegisterNode.Node
			if err := store.db.Update(func(tx *bolt.Tx) error {
				return putStateValue(tx.Bucket(bucketNodes), []byte(orphan.UID), orphan)
			}); err != nil {
				t.Fatalf("注入 Genesis 前业务行失败: %v", err)
			}
			switch entry {
			case "Query":
				if _, value, err := store.Query(Query{Kind: QueryNode, NodeUID: orphan.UID}); err == nil || value.Found {
					t.Fatalf("Query 接受 Genesis 前孤立 Node: value=%+v err=%v", value, err)
				}
			case "Meta":
				if _, err := store.Meta(); err == nil {
					t.Fatal("Meta 接受 Genesis 前孤立 Node")
				}
			case "ApplyCommand":
				if _, err := store.ApplyCommand(1, 1, stateTestGenesis()); err == nil {
					t.Fatal("ApplyCommand 接受 Genesis 前孤立 Node")
				}
			case "Advance":
				if err := store.Advance(1, 1, nil); err == nil {
					t.Fatal("Advance 接受 Genesis 前孤立 Node")
				}
			}
			if _, err := store.ApplyCommand(1, 1, stateTestGenesis()); err == nil {
				t.Fatal("非法业务残留未阻止 Genesis 初始化")
			}
		})
	}
}

func TestMetaStateQueriesRejectCanonicalButSemanticallyInvalidAudits(t *testing.T) {
	tests := []struct {
		name     string
		sequence uint64
		action   meta.ActionID
		mutate   func(*meta.AuditRecord)
	}{
		{name: "未知结果码", sequence: 4, action: "action-a", mutate: func(a *meta.AuditRecord) { a.Result.Code = "ALIEN" }},
		{name: "未知命令种类", sequence: 4, action: "action-a", mutate: func(a *meta.AuditRecord) { a.Kind = "UNKNOWN" }},
		{name: "缺少目标 UID", sequence: 4, action: "action-a", mutate: func(a *meta.AuditRecord) { a.Result.QueueUID = "" }},
		{name: "目标 UID 错配", sequence: 4, action: "action-a", mutate: func(a *meta.AuditRecord) { a.Result.QueueUID = "queue-other" }},
		{name: "成功摘要无效", sequence: 4, action: "action-a", mutate: func(a *meta.AuditRecord) { a.AfterQueue.Revision = 0 }},
		{name: "拒绝摘要不等", sequence: 5, action: "action-rejected", mutate: func(a *meta.AuditRecord) { a.AfterQueue.Name = "different" }},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			store, err := OpenFreshState(filepath.Join(t.TempDir(), "state.db"), testMetaIdentity(1), nil)
			if err != nil {
				t.Fatalf("打开状态库失败: %v", err)
			}
			defer store.Close()
			if _, err := store.ApplyCommand(1, 1, stateTestGenesis()); err != nil {
				t.Fatal(err)
			}
			stateTestPrepareNodes(t, store, 2)
			if _, err := store.ApplyCommand(5, 1, stateTestQueueCommand("action-a", "jobs")); err != nil {
				t.Fatal(err)
			}
			if test.sequence == 5 {
				cmd := meta.Command{
					Kind: meta.CmdUpdateQueuePolicy, ClusterUID: "cluster", MetaGroupUID: "meta",
					Admin:             &meta.AdminContext{ActionID: "action-rejected", Principal: "operator", Reason: "test"},
					UpdateQueuePolicy: &meta.UpdateQueuePolicyInput{QueueUID: "queue-a", ExpectedRevision: 2, Policy: queue.DefaultTaskPolicy(1)},
				}
				if _, err := store.ApplyCommand(6, 1, cmd); err != nil {
					t.Fatal(err)
				}
			}
			key, _ := encodeAuditSequence(test.sequence)
			if err := store.db.Update(func(tx *bolt.Tx) error {
				bucket := tx.Bucket(bucketAudits)
				var audit meta.AuditRecord
				if found, err := readStateValue(bucket, key, &audit); err != nil || !found {
					return errors.New("测试用 Audit 缺失或损坏")
				}
				test.mutate(&audit)
				data, err := json.Marshal(audit)
				if err != nil {
					return err
				}
				return bucket.Put(key, data)
			}); err != nil {
				t.Fatalf("写入规范 JSON 测试损坏记录失败: %v", err)
			}
			if _, value, err := store.Query(Query{Kind: QueryAudit, AuditSequence: test.sequence}); err == nil || value.Found {
				t.Fatalf("QueryAudit 接受语义损坏但规范编码的 Audit: value=%+v err=%v", value, err)
			}
			if _, value, err := store.Query(Query{Kind: QueryAction, ActionID: test.action}); err == nil || value.Found {
				t.Fatalf("QueryAction 接受语义损坏的首次 Audit: value=%+v err=%v", value, err)
			}
		})
	}
}

func TestReadValidationReusesOnlyExactCommittedTransaction(t *testing.T) {
	count := 0
	store, err := OpenFreshState(filepath.Join(t.TempDir(), "state.db"), testMetaIdentity(1), func(point Point) error {
		if point == Point("BEFORE_READ_VALIDATION") {
			count++
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	for i := 0; i < 2; i++ {
		if _, _, err := store.Query(Query{Kind: QueryMeta}); err != nil {
			t.Fatal(err)
		}
	}
	if count != 1 {
		t.Fatal("相同原生提交事务重复进行全局历史校验", count)
	}
	// 即使逻辑applied没有变化，另一原生写事务也必须撤销校验复用。
	if err := store.db.Update(func(*bolt.Tx) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.Query(Query{Kind: QueryMeta}); err != nil {
		t.Fatal(err)
	}
	if count != 2 {
		t.Fatal("只按applied复用而忽略原生事务变化", count)
	}
	if err := store.db.Update(func(tx *bolt.Tx) error {
		return tx.Bucket(bucketUsedIDs).Put([]byte("bad"), []byte("bad"))
	}); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		if _, _, err := store.Query(Query{Kind: QueryMeta}); err == nil {
			t.Fatal("新事务损坏被旧校验资格掩盖")
		}
	}
	if count != 4 {
		t.Fatal("校验失败仍发布了复用资格", count)
	}
}
