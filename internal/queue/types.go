package queue

import (
	"errors"
	"time"
	"unicode/utf8"
)

type QueueUID string
type PartitionUID string
type OwnerGroupUID string

type Position struct {
	Index   uint64
	Ordinal uint32
}

func (p Position) Compare(other Position) int {
	if p.Index < other.Index {
		return -1
	}
	if p.Index > other.Index {
		return 1
	}
	if p.Ordinal < other.Ordinal {
		return -1
	}
	if p.Ordinal > other.Ordinal {
		return 1
	}
	return 0
}

func (p Position) Validate() error {
	if p.Index == 0 {
		return errors.New("应用位置索引必须大于零")
	}
	return nil
}

type EntryID struct {
	PartitionUID PartitionUID
	Position     Position
}

func (id EntryID) Validate() error {
	if id.PartitionUID == "" {
		return errors.New("分区 UID 不能为空")
	}
	return id.Position.Validate()
}

func ValidateMessageID(messageID string) error {
	if !utf8.ValidString(messageID) {
		return errors.New("MessageID 必须是合法 UTF-8")
	}
	if len(messageID) == 0 || len(messageID) > 128 {
		return errors.New("MessageID 长度必须为 1 到 128 个字节")
	}
	return nil
}

type TokenHash [32]byte

type TaskState string

const (
	StateAvailable    TaskState = "AVAILABLE"
	StateLeased       TaskState = "LEASED"
	StateRetryPending TaskState = "RETRY_PENDING"
	StateDLQ          TaskState = "DLQ"
	StateCompleted    TaskState = "COMPLETED"
	StateDiscarded    TaskState = "DISCARDED"
)

type QueueMode string

const (
	ModeActive        QueueMode = "ACTIVE"
	ModePausedPublish QueueMode = "PAUSED_PUBLISH"
	ModePausedClaim   QueueMode = "PAUSED_CLAIM"
	ModePausedAll     QueueMode = "PAUSED_ALL"
	ModeDraining      QueueMode = "DRAINING"
	ModeCreating      QueueMode = "CREATING"
	ModeDeleted       QueueMode = "DELETED"
)

type OwnerGroupState string

const (
	OwnerActive   OwnerGroupState = "ACTIVE"
	OwnerArchived OwnerGroupState = "ARCHIVED"
)

type QueueFence struct {
	Epoch    uint64
	Mode     QueueMode
	Position Position
}

type QueueState struct {
	QueueUID      QueueUID
	PartitionUID  PartitionUID
	OwnerGroupUID OwnerGroupUID
	Fence         QueueFence
	OwnerState    OwnerGroupState
}

func (s QueueState) Validate() error {
	if s.QueueUID == "" || s.PartitionUID == "" || s.OwnerGroupUID == "" {
		return errors.New("Queue UID、Partition UID 和 OwnerGroup UID 不能为空")
	}
	if s.Fence.Epoch == 0 {
		return errors.New("Queue fence epoch 必须大于零")
	}
	if err := s.Fence.Position.Validate(); err != nil {
		return err
	}
	switch s.Fence.Mode {
	case ModeActive, ModePausedPublish, ModePausedClaim, ModePausedAll, ModeDraining, ModeCreating, ModeDeleted:
	default:
		return errors.New("未知 Queue mode")
	}
	switch s.OwnerState {
	case OwnerActive, OwnerArchived:
	default:
		return errors.New("未知 owner group 状态")
	}
	return nil
}

type Header struct {
	Key   string
	Value string
}

type EnvelopeMetadata struct {
	MessageID       string
	RoutingKey      string
	ContentType     string
	CorrelationID   string
	BusinessVersion uint64
	Headers         []Header
	ProducedAt      string
	TraceParent     string
	TraceState      string
}

func (m EnvelopeMetadata) Clone() EnvelopeMetadata {
	m.Headers = append([]Header(nil), m.Headers...)
	return m
}

type MessageEnvelope struct {
	Metadata EnvelopeMetadata
	Body     []byte
}

func (m MessageEnvelope) Clone() MessageEnvelope {
	m.Metadata = m.Metadata.Clone()
	m.Body = append([]byte(nil), m.Body...)
	return m
}

type BodyIdentity struct {
	Checksum  [32]byte
	SizeBytes uint64
}

type TaskRecord struct {
	QueueUID                QueueUID
	ID                      EntryID
	Metadata                EnvelopeMetadata
	Body                    BodyIdentity
	State                   TaskState
	Generation              uint64
	Policy                  TaskPolicySnapshot
	DeliveryCount           uint32
	ReadySequence           Position
	HasActiveToken          bool
	ActiveTokenHash         TokenHash
	LeaseDuration           time.Duration
	LeaseRevision           uint64
	HasLateAckToken         bool
	LateAckTokenHash        TokenHash
	RetryGeneration         uint64
	RetryDelay              time.Duration
	DLQPosition             Position
	RedriveEligible         bool
	RedriveEligiblePosition Position
	TerminalSequence        RetentionSequence
}

func (r TaskRecord) Clone() TaskRecord {
	r.Metadata = r.Metadata.Clone()
	return r
}

func (r TaskRecord) Validate() error {
	if r.QueueUID == "" {
		return errors.New("Queue UID 不能为空")
	}
	if err := r.ID.Validate(); err != nil {
		return err
	}
	if err := ValidateMessageID(r.Metadata.MessageID); err != nil {
		return err
	}
	if err := r.Policy.Validate(); err != nil {
		return err
	}
	if r.DeliveryCount > r.Policy.MaxDeliveryAttempts {
		return errors.New("投递次数超过冻结策略上限")
	}
	if r.State != StateAvailable && r.DeliveryCount == 0 {
		return errors.New("Claim 后的任务投递次数必须大于零")
	}
	switch r.State {
	case StateAvailable, StateLeased, StateRetryPending, StateDLQ, StateCompleted, StateDiscarded:
	default:
		return errors.New("未知任务状态")
	}

	if r.State == StateLeased {
		if !r.HasActiveToken || r.DeliveryCount == 0 || r.LeaseRevision == 0 || r.LeaseDuration != r.Policy.LeaseDuration {
			return errors.New("租约任务必须具有活动 token、已投递次数、revision 和冻结租约时长")
		}
	} else if r.HasActiveToken || r.ActiveTokenHash != (TokenHash{}) || r.LeaseRevision != 0 || r.LeaseDuration != 0 {
		return errors.New("非租约任务不能保留活动 token 或租约字段")
	}

	if r.HasLateAckToken {
		if r.DeliveryCount == 0 || r.DeliveryCount >= r.Policy.MaxDeliveryAttempts {
			return errors.New("迟到 ACK 权利必须来自已投递且仍有剩余机会的任务")
		}
		if r.State != StateAvailable && r.State != StateRetryPending {
			return errors.New("迟到 ACK token 仅允许存在于等待态任务")
		}
		if r.HasActiveToken {
			return errors.New("活动租约不能同时保留迟到 ACK token")
		}
	} else if r.LateAckTokenHash != (TokenHash{}) {
		return errors.New("未设置迟到 ACK 标志时 hash 必须为零")
	}

	if r.State == StateAvailable {
		if err := r.ReadySequence.Validate(); err != nil {
			return err
		}
	} else if r.ReadySequence != (Position{}) {
		return errors.New("非 AVAILABLE 任务不能保留 ready 序号")
	}

	if r.State == StateRetryPending {
		if r.DeliveryCount >= r.Policy.MaxDeliveryAttempts {
			return errors.New("待重试任务必须仍有剩余投递机会")
		}
		if r.RetryGeneration == 0 {
			return errors.New("待重试任务的 retry generation 必须大于零")
		}
		if r.RetryDelay < 0 || r.RetryDelay > r.Policy.RetryMaxDelay {
			return errors.New("重试延迟必须非负且不超过冻结策略上限")
		}
	} else if r.RetryDelay != 0 {
		return errors.New("非待重试任务不能保留重试延迟")
	}
	if r.State == StateDLQ {
		if err := r.DLQPosition.Validate(); err != nil {
			return errors.New("DLQ 任务缺少合法来源位置")
		}
	} else if r.DLQPosition != (Position{}) {
		return errors.New("非 DLQ 任务不能保留 DLQ 来源位置")
	}
	if r.RedriveEligible {
		if r.State != StateDLQ || r.RedriveEligiblePosition.Validate() != nil {
			return errors.New("仅 DLQ 任务可在合法位置标记为可重投")
		}
	} else if r.RedriveEligiblePosition != (Position{}) {
		return errors.New("未标记可重投时位置必须为零")
	}
	if r.State == StateCompleted || r.State == StateDiscarded {
		if r.TerminalSequence == 0 {
			return errors.New("终态任务必须关联终态保留序号")
		}
	} else if r.TerminalSequence != 0 {
		return errors.New("非终态任务不能保留终态保留序号")
	}
	return nil
}
