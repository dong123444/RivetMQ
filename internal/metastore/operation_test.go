package metastore

import (
	"errors"
	"testing"

	"github.com/dong123444/RivetMQ/internal/meta"
	bolt "go.etcd.io/bbolt"
)

func TestOperationQueryReturnsLegacyReceiptAndPlannedExecution(t *testing.T) {
	fixture := newMembershipFixture(t, nil)
	store := fixture.store
	command := membershipReplacementCommand("operation-query-existing", "partition-a", "owner-a", [2]uint64{11, 12}, "node-d", 14)
	if _, err := store.ApplyCommand(fixture.index+1, 1, command); err != nil {
		t.Fatalf("提交 replacement fixture 失败: %v", err)
	}
	before, err := store.Meta()
	if err != nil {
		t.Fatal(err)
	}
	_, got, err := store.Query(Query{Kind: QueryOperation, ActionID: command.Admin.ActionID})
	if err != nil {
		t.Fatalf("查询已提交的 legacy action 应成功: %v", err)
	}
	if !got.Found || got.Operation == nil {
		t.Fatalf("已提交操作应存在: %+v", got)
	}
	if got.Action != nil || got.Audit != nil || got.Credential != nil || got.Role != nil || got.Service != nil {
		t.Fatalf("操作读取不得旁路暴露 Action/Audit 或其他管理对象: %+v", got)
	}
	operation := got.Operation
	if operation.OperationID != command.Admin.ActionID || operation.Kind != meta.CmdBeginReplicaReplacement || operation.Source != meta.OperationSourceLegacyMeta || operation.ClusterUID != "cluster" || operation.MetaGroupUID != "meta" {
		t.Fatalf("操作身份或来源不正确: %+v", operation)
	}
	if operation.FirstResult.Code != meta.CodeApplied || operation.FirstResult.ActionID != command.Admin.ActionID || operation.FirstResult.AuditSequence == 0 || operation.FirstResult.AppliedPosition.Index != fixture.index+1 {
		t.Fatalf("操作没有保留首次回执: %+v", operation.FirstResult)
	}
	if operation.Execution == nil || operation.Execution.Revision != 1 || operation.Execution.Phase != "PLANNED" || operation.Execution.Completed {
		t.Fatalf("legacy replacement 执行视图不正确: %+v", operation.Execution)
	}
	got.Operation.Execution.Phase = "caller mutation"
	_, repeated, err := store.Query(Query{Kind: QueryOperation, ActionID: command.Admin.ActionID})
	if err != nil || repeated.Operation == nil || repeated.Operation.Execution.Phase != "PLANNED" {
		t.Fatalf("返回对象修改泄漏到后续存储读取: operation=%+v err=%v", repeated.Operation, err)
	}
	after, err := store.Meta()
	if err != nil || before.AppliedIndex != after.AppliedIndex || before.AppliedTerm != after.AppliedTerm {
		t.Fatalf("只读操作查询改变了 Meta 状态: before=%+v after=%+v err=%v", before, after, err)
	}
	_, active, err := store.Query(Query{Kind: QueryActiveReplicaReplacement, PartitionUID: "partition-a"})
	if err != nil || !active.Found || active.ReplicaReplacement == nil || active.ReplicaReplacement.ActionID != command.Admin.ActionID {
		t.Fatalf("只读操作查询改变了 active replacement: %+v err=%v", active.ReplicaReplacement, err)
	}
}

func TestOperationQueryMissingIDIsNotFound(t *testing.T) {
	fixture := newMembershipFixture(t, nil)
	_, got, err := fixture.store.Query(Query{Kind: QueryOperation, ActionID: "operation-does-not-exist"})
	if err != nil {
		t.Fatalf("缺失操作应返回正常的未找到结果: %v", err)
	}
	if got.Found || got.Operation != nil {
		t.Fatalf("缺失操作不得伪造结果: %+v", got)
	}
}

func TestOperationQueryDoesNotInventExecutionForOtherMetaAction(t *testing.T) {
	fixture := newMembershipFixture(t, nil)
	_, got, err := fixture.store.Query(Query{Kind: QueryOperation, ActionID: "membership-register-node-a"})
	if err != nil || !got.Found || got.Operation == nil {
		t.Fatalf("查询既有普通 Meta action 失败: operation=%+v err=%v", got.Operation, err)
	}
	if got.Operation.Execution != nil {
		t.Fatalf("未持久化执行状态的普通 Meta action 必须明确不提供 execution: %+v", got.Operation.Execution)
	}
}

func TestOperationQueryRejectsUnexpectedShape(t *testing.T) {
	fixture := newMembershipFixture(t, nil)
	for _, query := range []Query{
		{Kind: QueryOperation},
		{Kind: QueryOperation, ActionID: "operation-shape", Limit: 1},
		{Kind: QueryOperation, ActionID: "operation-shape", Cursor: &AssignmentCursor{}},
		{Kind: QueryOperation, ActionID: "operation-shape", AuditSequence: 1},
		{Kind: QueryOperation, ActionID: "operation-shape", Authority: &AuthorityQuery{}},
	} {
		if _, _, err := fixture.store.Query(query); err == nil {
			t.Fatalf("必须拒绝错误 QueryOperation 形状: %+v", query)
		}
	}
}

func TestOperationQueryRejectsCorruptReceiptAndOrphanReplacement(t *testing.T) {
	t.Run("receipt audit mismatch", func(t *testing.T) {
		fixture := newMembershipFixture(t, nil)
		store := fixture.store
		command := membershipReplacementCommand("operation-corrupt-receipt", "partition-a", "owner-a", [2]uint64{11, 12}, "node-d", 14)
		if _, err := store.ApplyCommand(fixture.index+1, 1, command); err != nil {
			t.Fatal(err)
		}
		if err := store.db.Update(func(tx *bolt.Tx) error {
			var receipt meta.ActionReceipt
			found, err := readStateValue(tx.Bucket(bucketActions), []byte(command.Admin.ActionID), &receipt)
			if err != nil || !found {
				return errors.New("测试 ActionReceipt 缺失")
			}
			receipt.Fingerprint[0]++
			return putStateValue(tx.Bucket(bucketActions), []byte(command.Admin.ActionID), receipt)
		}); err != nil {
			t.Fatal(err)
		}
		if _, _, err := store.Query(Query{Kind: QueryOperation, ActionID: command.Admin.ActionID}); err == nil {
			t.Fatal("损坏的 receipt/audit 绑定不得伪装成有效操作")
		}
	})
	t.Run("orphan replacement", func(t *testing.T) {
		fixture := newMembershipFixture(t, nil)
		store := fixture.store
		command := membershipReplacementCommand("operation-orphan-replacement", "partition-a", "owner-a", [2]uint64{11, 12}, "node-d", 14)
		if _, err := store.ApplyCommand(fixture.index+1, 1, command); err != nil {
			t.Fatal(err)
		}
		if err := store.db.Update(func(tx *bolt.Tx) error {
			return tx.Bucket(bucketActions).Delete([]byte(command.Admin.ActionID))
		}); err != nil {
			t.Fatal(err)
		}
		if _, _, err := store.Query(Query{Kind: QueryOperation, ActionID: command.Admin.ActionID}); err == nil {
			t.Fatal("replacement 记录存在但 receipt 缺失时必须报告损坏")
		}
	})
	t.Run("missing audit", func(t *testing.T) {
		fixture := newMembershipFixture(t, nil)
		store := fixture.store
		command := membershipReplacementCommand("operation-missing-audit", "partition-a", "owner-a", [2]uint64{11, 12}, "node-d", 14)
		if _, err := store.ApplyCommand(fixture.index+1, 1, command); err != nil {
			t.Fatal(err)
		}
		var receipt meta.ActionReceipt
		if err := store.db.View(func(tx *bolt.Tx) error {
			_, err := readStateValue(tx.Bucket(bucketActions), []byte(command.Admin.ActionID), &receipt)
			return err
		}); err != nil {
			t.Fatal(err)
		}
		auditKey, err := encodeAuditSequence(receipt.AuditSequence)
		if err != nil {
			t.Fatal(err)
		}
		if err := store.db.Update(func(tx *bolt.Tx) error { return tx.Bucket(bucketAudits).Delete(auditKey) }); err != nil {
			t.Fatal(err)
		}
		if _, _, err := store.Query(Query{Kind: QueryOperation, ActionID: command.Admin.ActionID}); err == nil {
			t.Fatal("replacement/receipt 存在但对应 audit 缺失时必须报告损坏")
		}
	})
}
