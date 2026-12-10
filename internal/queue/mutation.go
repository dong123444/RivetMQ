package queue

import (
	"errors"
	"time"
)

type ResultCode string

const (
	CodeApplied         ResultCode = "APPLIED"
	CodeAlreadyApplied  ResultCode = "ALREADY_APPLIED"
	CodeStaleFence      ResultCode = "STALE_FENCE"
	CodeConflict        ResultCode = "CONFLICT"
	CodeInvalidState    ResultCode = "INVALID_STATE"
	CodeNotFound        ResultCode = "NOT_FOUND"
	CodeQueueIDMismatch ResultCode = "QUEUE_ID_MISMATCH"
	CodeQueueDeleted    ResultCode = "QUEUE_DELETED"
	CodeInvalidCommand  ResultCode = "INVALID_COMMAND"
)

type Result struct {
	Code            ResultCode
	EntryID         EntryID
	Generation      uint64
	DeliveryCount   uint32
	LeaseRevision   uint64
	LeaseDuration   time.Duration
	RetryGeneration uint64
	RetryDelay      time.Duration
	AppliedPosition Position
	ActionID        ActionID
	AuditID         AuditID
}
type RenewReceipt struct {
	EntryID                  EntryID
	Generation               uint64
	TokenHash                TokenHash
	FromRevision, ToRevision uint64
	Duration                 time.Duration
	Fingerprint              [32]byte
	FirstResult              Result
}
type CompletionReceipt struct {
	EntryID     EntryID
	Generation  uint64
	TokenHash   TokenHash
	FirstResult Result
}
type DispositionReceipt struct {
	EntryID      EntryID
	Generation   uint64
	TokenHash    TokenHash
	FromRevision uint64
	Kind         CommandKind
	Fingerprint  [32]byte
	FirstResult  Result
}

type ApplyContext struct {
	QueueUID     QueueUID
	PartitionUID PartitionUID
	Position     Position
}

func (c ApplyContext) Validate() error {
	if c.QueueUID == "" || c.PartitionUID == "" {
		return errors.New("apply context 的 Queue UID 和 Partition UID 不能为空")
	}
	return c.Position.Validate()
}

type ReadView interface {
	Queue() QueueState
	Task(id EntryID) (TaskRecord, bool)
	RenewReceipt(id EntryID) (RenewReceipt, bool)
	CompletionReceipt(id EntryID) (CompletionReceipt, bool)
	DispositionReceipt(id EntryID) (DispositionReceipt, bool)
	Retention() RetentionState
	TerminalReceipt(sequence RetentionSequence) (TerminalReceipt, bool)
	AuditRecord(sequence RetentionSequence) (AuditRecord, bool)
	AdminAction(id ActionID) (AdminActionReceipt, bool)
	AdminActionBySequence(sequence RetentionSequence) (AdminActionReceipt, bool)
}

type MutationBatch struct {
	TaskWrites               []TaskRecord
	FenceWrite               *QueueFence
	RenewReceiptWrites       []RenewReceipt
	CompletionReceiptWrites  []CompletionReceipt
	DispositionReceiptWrites []DispositionReceipt
	RetentionWrite           *RetentionState
	TerminalWrites           []TerminalReceipt
	AuditWrites              []AuditRecord
	AdminActionWrites        []AdminActionReceipt
	TaskDeletes              []EntryID
	LeaseReceiptDeletes      []EntryID
	TerminalDeletes          []RetentionSequence
	AuditDeletes             []RetentionSequence
	AdminActionDeletes       []ActionID
}

func (b MutationBatch) Empty() bool {
	return len(b.TaskWrites) == 0 && b.FenceWrite == nil && len(b.RenewReceiptWrites) == 0 && len(b.CompletionReceiptWrites) == 0 && len(b.DispositionReceiptWrites) == 0 && b.RetentionWrite == nil && len(b.TerminalWrites) == 0 && len(b.AuditWrites) == 0 && len(b.AdminActionWrites) == 0 && len(b.TaskDeletes) == 0 && len(b.LeaseReceiptDeletes) == 0 && len(b.TerminalDeletes) == 0 && len(b.AuditDeletes) == 0 && len(b.AdminActionDeletes) == 0
}

type TimerKind string

const (
	TimerStartLease            TimerKind = "START_LEASE"
	TimerCancelLease           TimerKind = "CANCEL_LEASE"
	TimerStartRetry            TimerKind = "START_RETRY"
	TimerCancelRetry           TimerKind = "CANCEL_RETRY"
	TimerStartRedriveCooldown  TimerKind = "START_REDRIVE_COOLDOWN"
	TimerCancelRedriveCooldown TimerKind = "CANCEL_REDRIVE_COOLDOWN"
)

type TimerEffect struct {
	Kind                           TimerKind
	EntryID                        EntryID
	Generation                     uint64
	TokenHash                      TokenHash
	LeaseRevision, RetryGeneration uint64
	Duration                       time.Duration
	OriginPosition                 Position
}
type TransitionEvent struct {
	QueueUID           QueueUID
	PartitionUID       PartitionUID
	EntryID            EntryID
	Generation         uint64
	Position           Position
	Command            CommandKind
	FromState, ToState TaskState
	DeliveryCount      uint32
	LeaseRevision      uint64
	Code               ResultCode
}
type Effects struct {
	Timers      []TimerEffect
	NotifyReady []EntryID
	Events      []TransitionEvent
}

func (e Effects) Empty() bool {
	return len(e.Timers) == 0 && len(e.NotifyReady) == 0 && len(e.Events) == 0
}
