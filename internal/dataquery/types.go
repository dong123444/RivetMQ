package dataquery

import (
	"time"

	"github.com/dong123444/RivetMQ/internal/queue"
)

type Consistency uint8

const (
	ConsistencyUnspecified Consistency = iota
	ConsistencyEventual
	ConsistencyLinearizable
)

type Kind uint8

const (
	KindUnspecified Kind = iota
	KindTask
	KindMessageIDs
	KindTerminal
	KindAudit
	KindAdminAction
	KindDeliveryStatus
	KindPartitionStatus
)

type Outcome uint8

const (
	OutcomeUnspecified Outcome = iota
	OutcomeOK
	OutcomeNotFound
	OutcomeResultNotRetained
	OutcomeBudgetExceeded
)

type DeliveryState uint8

const (
	DeliveryUnspecified DeliveryState = iota
	DeliveryActive
	DeliveryLateACKAllowed
	DeliveryInactiveOrResultNotRetained
)

type Query struct {
	Kind            Kind
	Consistency     Consistency
	EntryID         queue.EntryID
	Generation      uint64
	MessageID       string
	ActionID        queue.ActionID
	AfterSequence   queue.RetentionSequence
	Limit           uint32
	Cursor          []byte
	deliveryHash    queue.TokenHash
	hasDeliveryHash bool
}

type Binding struct {
	ClusterUID    string
	QueueUID      queue.QueueUID
	PartitionUID  queue.PartitionUID
	OwnerGroupUID queue.OwnerGroupUID
}

type CursorPosition struct {
	EntryPosition queue.Position
	Sequence      queue.RetentionSequence
}

type DeliveryRequest struct {
	entryID    queue.EntryID
	generation uint64
	rawToken   [32]byte
}

type TaskSummary struct {
	EntryID          queue.EntryID
	Metadata         queue.EnvelopeMetadata
	BodySize         uint64
	State            queue.TaskState
	Generation       uint64
	DeliveryCount    uint32
	ReadySequence    queue.Position
	LeaseRevision    uint64
	LeaseDuration    time.Duration
	RetryGeneration  uint64
	RetryDelay       time.Duration
	TerminalSequence queue.RetentionSequence
}

type TerminalSummary struct {
	OwnerGroupUID  queue.OwnerGroupUID
	Sequence       queue.RetentionSequence
	EntryID        queue.EntryID
	Generation     uint64
	State          queue.TaskState
	SourcePosition queue.Position
	FirstResult    queue.Result
}

type AuditSummary struct {
	ID          queue.AuditID
	Sequence    queue.RetentionSequence
	Principal   string
	Reason      string
	Operation   queue.CommandKind
	EntryID     queue.EntryID
	Generation  uint64
	BeforeState queue.TaskState
	AfterState  queue.TaskState
	TargetFound bool
	Result      queue.Result
}

type ActionSummary struct {
	OwnerGroupUID queue.OwnerGroupUID
	ActionID      queue.ActionID
	Sequence      queue.RetentionSequence
	AuditID       queue.AuditID
	AuditSequence queue.RetentionSequence
	FirstResult   queue.Result
}

type MatchingRenew struct {
	FromRevision uint64
	ToRevision   uint64
	Duration     time.Duration
	FirstResult  queue.Result
}

type MatchingDisposition struct {
	Kind         queue.CommandKind
	FromRevision uint64
	FirstResult  queue.Result
}

type MatchingReceipts struct {
	Renew       *MatchingRenew
	Completion  *queue.Result
	Disposition *MatchingDisposition
}

type DeliveryView struct {
	State         DeliveryState
	Receipts      MatchingReceipts
	LeaseRevision uint64
	LeaseDuration time.Duration
	DeliveryCount uint32
}

// PartitionCounts 是由单个 storage 查询事务生成的六类任务状态计数。
type PartitionCounts struct {
	Available    uint64
	Leased       uint64
	RetryPending uint64
	DLQ          uint64
	Completed    uint64
	Discarded    uint64
}

type Page struct {
	Cursor        []byte
	LastSequence  queue.RetentionSequence
	PrunedThrough queue.RetentionSequence
	PrunedAt      queue.Position
	HasMore       bool
}

type Value struct {
	Outcome         Outcome
	Task            *TaskSummary
	Messages        []TaskSummary
	Terminals       []TerminalSummary
	Audits          []AuditSummary
	Action          *ActionSummary
	Delivery        *DeliveryView
	PartitionCounts PartitionCounts
	ReadyHead       queue.Position `json:"-"`
	ReadyHeadKnown  bool           `json:"-"`
	Page            Page
}
