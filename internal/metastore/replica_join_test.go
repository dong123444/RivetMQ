package metastore

import (
	"reflect"
	"testing"

	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/queue"
	bolt "go.etcd.io/bbolt"
)

func TestOwnReplicaJoinQueryShape(t *testing.T) {
	q := Query{Kind: QueryKind("OWN_REPLICA_REPLACEMENT"), ActionID: "replace", Authority: authSnapshotQuery(authSnapshotTestClaim())}
	if err := q.Validate(); err != nil {
		t.Fatal("固定自身替换查询被拒绝", err)
	}
	for name, change := range map[string]func(*Query){
		"general target": func(q *Query) { q.QueueUID = "q" },
		"missing action": func(q *Query) { q.ActionID = "" },
		"data use":       func(q *Query) { q.Authority.Use = meta.AuthorityData },
		"no authority":   func(q *Query) { q.Authority = nil },
		"limit":          func(q *Query) { q.Limit = 1 },
		"cursor":         func(q *Query) { q.Cursor = &AssignmentCursor{PartitionUID: "p"} },
	} {
		t.Run(name, func(t *testing.T) {
			copy := q.Clone()
			change(&copy)
			if copy.Validate() == nil {
				t.Fatal("扩大自身加入读取范围")
			}
		})
	}
}

func TestReplicaJoinProjectionUsesCommittedIntentAndOriginalGenesis(t *testing.T) {
	f := newMembershipFixture(t, nil)
	cmd := membershipReplacementCommand("prepare-d", "partition-a", "owner-a", [2]uint64{11, 12}, "node-d", 14)
	if result, err := f.store.ApplyCommand(f.index+1, 1, cmd); err != nil || result.Code != meta.CodeApplied {
		t.Fatal("缺少实际持久意图", result, err)
	}
	_, v, err := f.store.Query(Query{Kind: QueryMeta})
	if err != nil {
		t.Fatal(err)
	}
	if err := f.store.db.View(func(tx *bolt.Tx) error {
		for _, uid := range []meta.NodeUID{"node-a", "node-d", "node-e"} {
			projection, topology, err := readReplicaJoinProjection(tx, v.Meta, uid, cmd.Admin.ActionID)
			if err != nil {
				return err
			}
			if uid == "node-e" {
				if projection != nil || topology != nil {
					t.Fatal("外部节点读到替换来源")
				}
				continue
			}
			if projection == nil || topology == nil || projection.Replacement.ActionID != cmd.Admin.ActionID || projection.Target.UID != "node-d" || len(projection.Genesis.Replicas) != 3 || projection.Genesis.Replicas[0].ReplicaID != 11 {
				t.Fatal("加入投影缺少原始来源", uid)
			}
			if err := projection.Validate(*topology, uid); err != nil {
				t.Fatal(err)
			}
			copy := projection.Clone()
			copy.Genesis.Replicas[0].ReplicaID = 14
			if copy.Validate(*topology, uid) == nil {
				t.Fatal("把新D放入原Genesis仍通过")
			}
			missingNode := topology.Clone()
			missingNode.Nodes = missingNode.Nodes[:len(missingNode.Nodes)-1]
			if projection.Validate(missingNode, uid) == nil {
				t.Fatal("缺少源成员目录仍可生成加入映射")
			}
			duplicateNode := topology.Clone()
			duplicateNode.Nodes[1] = duplicateNode.Nodes[0]
			if projection.Validate(duplicateNode, uid) == nil {
				t.Fatal("重复源目录仍可生成加入映射")
			}
			staleTopology := topology.Clone()
			staleTopology.Partitions[0].PlacementEpoch++
			if projection.Validate(staleTopology, uid) == nil {
				t.Fatal("旧源放置已改变仍允许准备")
			}
			changedTarget := projection.Clone()
			changedTarget.Target.Revision++
			if changedTarget.Validate(*topology, uid) == nil {
				t.Fatal("目标目录变化仍允许准备")
			}
			incomplete := projection.Clone()
			incomplete.OriginalReadiness = incomplete.OriginalReadiness[:2]
			if incomplete.Validate(*topology, uid) == nil {
				t.Fatal("部分原回执仍形成加入来源")
			}
		}
		if projection, topology, err := readReplicaJoinProjection(tx, v.Meta, "node-d", "absent-action"); err != nil || projection != nil || topology != nil {
			t.Fatal("不存在意图泄漏来源", err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestDataGenesisReadsImmutableNativeHistory(t *testing.T) {
	f := newMembershipFixture(t, nil)
	_, value, err := f.store.Query(Query{Kind: QueryQueueTopology, QueueUID: "queue-a"})
	if err != nil || value.Topology == nil || len(value.Topology.Receipts) != 6 {
		t.Fatal("缺少真实原始回执", err)
	}
	scope, attempt := value.Topology.Receipts[0].Scope, value.Topology.Creation.AttemptID
	var baseline meta.DataGenesisOrigin
	if err := f.store.db.View(func(tx *bolt.Tx) error { var e error; baseline, _, e = readDataGenesis(tx, scope, attempt); return e }); err != nil {
		t.Fatal(err)
	}
	if baseline.Validate() != nil || len(baseline.Replicas) != 3 {
		t.Fatal("原组来源不完整", baseline)
	}
	// 只在回滚写事务内模拟后续放置，检验原Genesis读取不依赖当前成员；不是cutover验收。
	tx, err := f.store.db.Begin(true)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	part := value.Topology.Partitions[0].Clone()
	part.PlacementEpoch++
	part.Replicas[2] = meta.ReplicaPlacement{NodeUID: "node-d", ReplicaID: 14}
	if err := putStateValue(tx.Bucket(bucketPartitions), []byte(part.UID), part); err != nil {
		t.Fatal(err)
	}
	origin, receipts, err := readDataGenesis(tx, scope, attempt)
	if err != nil || !reflect.DeepEqual(origin, baseline) || len(receipts) != 3 {
		t.Fatal("当前放置改写原始Genesis", err)
	}
	receipts[0].ConfState.Voters[0] = 999
	again, _, err := readDataGenesis(tx, scope, attempt)
	if err != nil || !reflect.DeepEqual(again, baseline) {
		t.Fatal("返回值改写持久来源", err)
	}
	key := readinessRecordKey(attempt, queue.PartitionUID(scope.PartitionUID), baseline.Replicas[0].ReplicaID)
	if err := tx.Bucket(bucketReplicaReadiness).Delete(key); err != nil {
		t.Fatal(err)
	}
	if _, _, err := readDataGenesis(tx, scope, attempt); err == nil {
		t.Fatal("缺失原回执仍生成加入Genesis")
	}
}
