package dataquery

import (
	"encoding/json"
	"fmt"

	"github.com/dong123444/RivetMQ/internal/queue"
)

func (q Query) String() string { return "dataquery.Query<redacted>" }

func (q Query) GoString() string { return "dataquery.Query<redacted>" }

func (q Query) MarshalJSON() ([]byte, error) { return json.Marshal("dataquery.Query<redacted>") }

func (r DeliveryRequest) String() string { return "dataquery.DeliveryRequest<redacted>" }

func (r DeliveryRequest) GoString() string { return "dataquery.DeliveryRequest<redacted>" }

func (r DeliveryRequest) MarshalJSON() ([]byte, error) {
	return json.Marshal("dataquery.DeliveryRequest<redacted>")
}

func (s TaskSummary) String() string {
	return fmt.Sprintf("dataquery.TaskSummary{entry:%v generation:%d state:%s metadata:<redacted>}", s.EntryID, s.Generation, s.State)
}

func (s TaskSummary) GoString() string { return s.String() }

func (s TaskSummary) MarshalJSON() ([]byte, error) {
	type taskSummaryJSON TaskSummary
	safe := s
	safe.Metadata = redactMetadata(s.Metadata)
	return json.Marshal(taskSummaryJSON(safe))
}

func (s AuditSummary) String() string {
	return fmt.Sprintf("dataquery.AuditSummary{sequence:%d operation:%s details:<redacted>}", s.Sequence, s.Operation)
}

func (s AuditSummary) GoString() string { return s.String() }

func (s AuditSummary) MarshalJSON() ([]byte, error) {
	type auditSummaryJSON AuditSummary
	safe := s
	safe.Principal = "<redacted>"
	safe.Reason = "<redacted>"
	return json.Marshal(auditSummaryJSON(safe))
}

func (s TerminalSummary) String() string {
	return fmt.Sprintf("dataquery.TerminalSummary{sequence:%d state:%s}", s.Sequence, s.State)
}

func (s TerminalSummary) GoString() string { return s.String() }

func (s ActionSummary) String() string {
	return fmt.Sprintf("dataquery.ActionSummary{sequence:%d details:<redacted>}", s.Sequence)
}

func (s ActionSummary) GoString() string { return s.String() }

func (v Value) MarshalJSON() ([]byte, error) {
	type valueJSON Value
	return json.Marshal(valueJSON(v))
}

func redactMetadata(metadata queue.EnvelopeMetadata) queue.EnvelopeMetadata {
	metadata = metadata.Clone()
	metadata.MessageID = "<redacted>"
	metadata.RoutingKey = "<redacted>"
	metadata.ContentType = "<redacted>"
	metadata.CorrelationID = "<redacted>"
	metadata.ProducedAt = "<redacted>"
	metadata.TraceParent = "<redacted>"
	metadata.TraceState = "<redacted>"
	if metadata.Headers != nil {
		for index := range metadata.Headers {
			metadata.Headers[index] = queue.Header{Key: "<redacted>", Value: "<redacted>"}
		}
	}
	return metadata
}

func (v Value) Clone() Value {
	if v.Task != nil {
		clone := *v.Task
		clone.Metadata = clone.Metadata.Clone()
		v.Task = &clone
	}
	if v.Messages != nil {
		messages := append([]TaskSummary{}, v.Messages...)
		for index := range messages {
			messages[index].Metadata = messages[index].Metadata.Clone()
		}
		v.Messages = messages
	}
	if v.Terminals != nil {
		v.Terminals = append([]TerminalSummary{}, v.Terminals...)
	}
	if v.Audits != nil {
		v.Audits = append([]AuditSummary{}, v.Audits...)
	}
	if v.Action != nil {
		clone := *v.Action
		v.Action = &clone
	}
	if v.Delivery != nil {
		clone := *v.Delivery
		if clone.Receipts.Renew != nil {
			receipt := *clone.Receipts.Renew
			clone.Receipts.Renew = &receipt
		}
		if clone.Receipts.Completion != nil {
			result := *clone.Receipts.Completion
			clone.Receipts.Completion = &result
		}
		if clone.Receipts.Disposition != nil {
			receipt := *clone.Receipts.Disposition
			clone.Receipts.Disposition = &receipt
		}
		v.Delivery = &clone
	}
	if v.Page.Cursor != nil {
		v.Page.Cursor = append([]byte{}, v.Page.Cursor...)
	}
	return v
}

func ProjectTask(task queue.TaskRecord) TaskSummary {
	return TaskSummary{
		EntryID:          task.ID,
		Metadata:         task.Metadata.Clone(),
		BodySize:         task.Body.SizeBytes,
		State:            task.State,
		Generation:       task.Generation,
		DeliveryCount:    task.DeliveryCount,
		ReadySequence:    task.ReadySequence,
		LeaseRevision:    task.LeaseRevision,
		LeaseDuration:    task.LeaseDuration,
		RetryGeneration:  task.RetryGeneration,
		RetryDelay:       task.RetryDelay,
		TerminalSequence: task.TerminalSequence,
	}
}

func ProjectTerminal(receipt queue.TerminalReceipt) TerminalSummary {
	return TerminalSummary{
		OwnerGroupUID:  receipt.OwnerGroupUID,
		Sequence:       receipt.Sequence,
		EntryID:        receipt.EntryID,
		Generation:     receipt.Generation,
		State:          receipt.State,
		SourcePosition: receipt.SourcePosition,
		FirstResult:    receipt.FirstResult,
	}
}

func ProjectAudit(record queue.AuditRecord) AuditSummary {
	return AuditSummary{
		ID:          record.ID,
		Sequence:    record.Sequence,
		Principal:   record.Context.Principal,
		Reason:      record.Context.Reason,
		Operation:   record.Context.Operation,
		EntryID:     record.Context.Target.EntryID,
		Generation:  record.Context.Target.Generation,
		BeforeState: record.BeforeState,
		AfterState:  record.AfterState,
		TargetFound: record.TargetFound,
		Result:      record.Result,
	}
}

func ProjectAction(receipt queue.AdminActionReceipt) ActionSummary {
	return ActionSummary{
		OwnerGroupUID: receipt.OwnerGroupUID,
		ActionID:      receipt.ActionID,
		Sequence:      receipt.Sequence,
		AuditID:       receipt.AuditID,
		AuditSequence: receipt.AuditSequence,
		FirstResult:   receipt.FirstResult,
	}
}
