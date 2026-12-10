package metastore

import (
	"testing"

	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/queue"
)

func TestServiceSessionQueryUsesOnlyNodeUID(t *testing.T) {
	query := Query{Kind: QueryKind("SERVICE_SESSION"), NodeUID: "node-d"}
	if err := query.Validate(); err != nil {
		t.Fatalf("当前服务会话查询应接受唯一NodeUID目标: %v", err)
	}
	query.Limit = 1
	if err := query.Validate(); err == nil {
		t.Fatal("服务会话查询不允许分页或混合目标字段")
	}
}

func TestMetaQueryRequiresExactlyItsTarget(t *testing.T) {
	valid := []Query{
		{Kind: QueryMeta},
		{Kind: QueryNode, NodeUID: "node-a"},
		{Kind: QueryQueue, QueueUID: "queue-a"},
		{Kind: QueryPartition, PartitionUID: "partition-a"},
		{Kind: QueryQueueName, Name: "jobs"},
		{Kind: QueryAction, ActionID: "action-a"},
		{Kind: QueryAudit, AuditSequence: 1},
	}
	for _, query := range valid {
		if err := query.Validate(); err != nil {
			t.Errorf("合法查询被拒绝: query=%+v err=%v", query, err)
		}
	}
	invalid := []Query{
		{Kind: QueryMeta, QueueUID: "queue-a"},
		{Kind: QueryNode},
		{Kind: QueryNode, NodeUID: "node-a", Name: "extra"},
		{Kind: QueryQueue},
		{Kind: QueryPartition},
		{Kind: QueryQueueName},
		{Kind: QueryAction},
		{Kind: QueryAudit},
		{Kind: "UNKNOWN"},
	}
	for _, query := range invalid {
		if err := query.Validate(); err == nil {
			t.Errorf("非法或有额外目标字段的查询被接受: %+v", query)
		}
	}
}

func TestMetaReadValueCloneDoesNotAliasNestedObjects(t *testing.T) {
	value := ReadValue{
		Found: true,
		Meta:  meta.StateMeta{ClusterUID: "cluster", AuditSequence: 2},
		Queue: &meta.QueueDefinition{UID: "queue-a", Partitions: []queue.PartitionUID{"partition-a"}},
		Partition: &meta.PartitionDefinition{
			UID: "partition-a", Replicas: []meta.ReplicaPlacement{{NodeUID: "node-a", ReplicaID: 7}},
		},
		Action: &meta.ActionReceipt{ActionID: "action-a", FirstResult: meta.Result{Code: meta.CodeApplied}},
		Audit: &meta.AuditRecord{
			Sequence: 2, AfterQueue: &meta.QueueDefinition{UID: "queue-a", Partitions: []queue.PartitionUID{"partition-a"}},
		},
	}
	clone := value.Clone()
	if clone.Queue == value.Queue || clone.Partition == value.Partition || clone.Action == value.Action || clone.Audit == value.Audit {
		t.Fatal("ReadValue.Clone 返回了共享对象指针")
	}
	clone.Queue.Partitions[0] = "changed"
	clone.Partition.Replicas[0].ReplicaID = 99
	clone.Action.FirstResult.Code = meta.CodeConflict
	clone.Audit.AfterQueue.Partitions[0] = "changed"
	if value.Queue.Partitions[0] != "partition-a" || value.Partition.Replicas[0].ReplicaID != 7 || value.Action.FirstResult.Code != meta.CodeApplied || value.Audit.AfterQueue.Partitions[0] != "partition-a" {
		t.Fatal("修改 ReadValue.Clone 结果影响了原始对象")
	}
}
