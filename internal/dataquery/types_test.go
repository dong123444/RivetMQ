package dataquery

import (
	"testing"

	"github.com/dong123444/RivetMQ/internal/queue"
)

func TestQueryCloneCopiesCursorAndCapability(t *testing.T) {
	q := Query{Kind: KindMessageIDs, Consistency: ConsistencyEventual, MessageID: "m", Limit: 2, Cursor: []byte{1, 2, 3}}
	clone := q.Clone()
	if len(clone.Cursor) != len(q.Cursor) {
		t.Fatal("Clone 未保留cursor")
	}
	q.Cursor[0] = 9
	if clone.Cursor[0] == q.Cursor[0] {
		t.Fatal("Clone 与原查询共享 cursor 内存")
	}
	capability := Query{Kind: KindDeliveryStatus, Consistency: ConsistencyLinearizable, EntryID: queue.EntryID{PartitionUID: "p", Position: queue.Position{Index: 1}}, deliveryHash: queue.TokenHash{7}, hasDeliveryHash: true}
	capabilityClone := capability.Clone()
	if capabilityClone.deliveryHash != capability.deliveryHash || !capabilityClone.hasDeliveryHash {
		t.Fatal("Clone 未保留私有能力摘要")
	}
}

func TestValueCloneCopiesNestedMetadataAndPage(t *testing.T) {
	value := Value{
		Task:   &TaskSummary{Metadata: queue.EnvelopeMetadata{Headers: []queue.Header{{Key: "k", Value: "v"}}}},
		Page:   Page{Cursor: []byte{4, 5}},
		Audits: []AuditSummary{{Principal: "principal"}},
	}
	clone := value.Clone()
	if clone.Task == nil || len(clone.Task.Metadata.Headers) != 1 || len(clone.Page.Cursor) != 2 {
		t.Fatal("Clone 未保留Value内容")
	}
	value.Task.Metadata.Headers[0].Value = "changed"
	value.Page.Cursor[0] = 8
	value.Audits[0].Principal = "changed"
	if clone.Task.Metadata.Headers[0].Value != "v" || clone.Page.Cursor[0] != 4 || clone.Audits[0].Principal != "principal" {
		t.Fatal("Clone 与原Value共享可变数据")
	}
}

func TestValueCloneCopiesEveryResultBranch(t *testing.T) {
	value := Value{
		Task:      &TaskSummary{Metadata: queue.EnvelopeMetadata{Headers: []queue.Header{{Key: "task", Value: "before"}}}},
		Messages:  []TaskSummary{{Metadata: queue.EnvelopeMetadata{Headers: []queue.Header{{Key: "message", Value: "before"}}}}},
		Terminals: []TerminalSummary{{Sequence: 1}},
		Audits:    []AuditSummary{{Principal: "before"}},
		Action:    &ActionSummary{ActionID: "action-before"},
		Delivery: &DeliveryView{Receipts: MatchingReceipts{
			Renew:       &MatchingRenew{FromRevision: 1},
			Completion:  resultPointer(queue.Result{Generation: 1}),
			Disposition: &MatchingDisposition{FromRevision: 1},
		}},
		Page: Page{Cursor: []byte{1, 2}},
	}
	clone := value.Clone()
	value.Task.Metadata.Headers[0].Value = "after"
	value.Messages[0].Metadata.Headers[0].Value = "after"
	value.Terminals[0].Sequence = 2
	value.Audits[0].Principal = "after"
	value.Action.ActionID = "action-after"
	value.Delivery.Receipts.Renew.FromRevision = 2
	value.Delivery.Receipts.Completion.Generation = 2
	value.Delivery.Receipts.Disposition.FromRevision = 2
	value.Page.Cursor[0] = 9
	if clone.Task.Metadata.Headers[0].Value != "before" || clone.Messages[0].Metadata.Headers[0].Value != "before" || clone.Terminals[0].Sequence != 1 || clone.Audits[0].Principal != "before" || clone.Action.ActionID != "action-before" || clone.Delivery.Receipts.Renew.FromRevision != 1 || clone.Delivery.Receipts.Completion.Generation != 1 || clone.Delivery.Receipts.Disposition.FromRevision != 1 || clone.Page.Cursor[0] != 1 {
		t.Fatal("Value.Clone没有独立复制全部结果分支")
	}
}

func resultPointer(result queue.Result) *queue.Result { return &result }

func TestProjectTaskCopiesOnlyTheApprovedSummary(t *testing.T) {
	task := queue.TaskRecord{
		ID:            queue.EntryID{PartitionUID: "partition-a", Position: queue.Position{Index: 3}},
		Metadata:      queue.EnvelopeMetadata{MessageID: "message-a", Headers: []queue.Header{{Key: "header", Value: "value"}}},
		Body:          queue.BodyIdentity{SizeBytes: 42},
		State:         queue.StateAvailable,
		Generation:    0,
		DeliveryCount: 0,
	}
	got := ProjectTask(task)
	if got.EntryID != task.ID || got.Metadata.MessageID != task.Metadata.MessageID || got.BodySize != task.Body.SizeBytes || got.Generation != 0 {
		t.Fatalf("任务摘要字段未按白名单投影：%#v", got)
	}
	task.Metadata.Headers[0].Value = "changed"
	if got.Metadata.Headers[0].Value != "value" {
		t.Fatal("任务摘要与源记录共享metadata内存")
	}
}

func TestProjectTerminalAuditAndActionUseApprovedFields(t *testing.T) {
	id := queue.EntryID{PartitionUID: "partition-a", Position: queue.Position{Index: 4}}
	result := queue.Result{Code: queue.CodeApplied, EntryID: id, Generation: 3}
	terminal := ProjectTerminal(queue.TerminalReceipt{OwnerGroupUID: "owner-a", Sequence: 7, EntryID: id, Generation: 3, State: queue.StateCompleted, SourcePosition: queue.Position{Index: 9}, FirstResult: result})
	if terminal.OwnerGroupUID != "owner-a" || terminal.Sequence != 7 || terminal.EntryID != id || terminal.FirstResult != result {
		t.Fatalf("终态摘要投影字段错误：%#v", terminal)
	}
	audit := ProjectAudit(queue.AuditRecord{ID: queue.AuditID{OwnerGroupUID: "owner-a", Position: queue.Position{Index: 10}}, Sequence: 8, Context: queue.AuditContext{Principal: "principal", Reason: "reason", Operation: queue.CmdDiscard, Target: queue.AdminTarget{EntryID: id, Generation: 3}}, BeforeState: queue.StateAvailable, AfterState: queue.StateDiscarded, TargetFound: true, Result: result})
	if audit.ID.OwnerGroupUID != "owner-a" || audit.Sequence != 8 || audit.Principal != "principal" || audit.Reason != "reason" || audit.EntryID != id || audit.Generation != 3 || audit.BeforeState != queue.StateAvailable || audit.AfterState != queue.StateDiscarded || !audit.TargetFound {
		t.Fatalf("审计摘要投影字段错误：%#v", audit)
	}
	action := ProjectAction(queue.AdminActionReceipt{OwnerGroupUID: "owner-a", ActionID: "action-a", Sequence: 9, AuditID: audit.ID, AuditSequence: audit.Sequence, FirstResult: result})
	if action.OwnerGroupUID != "owner-a" || action.ActionID != "action-a" || action.Sequence != 9 || action.AuditID != audit.ID || action.AuditSequence != 8 || action.FirstResult != result {
		t.Fatalf("管理动作摘要投影字段错误：%#v", action)
	}
}
