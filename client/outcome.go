package client

import (
	"errors"
	"fmt"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
)

// Outcome 表示客户端对业务结果拥有的证据等级。
type Outcome uint8

const (
	OutcomeNotSent Outcome = iota
	OutcomeKnownApplied
	OutcomeKnownRejected
	OutcomeUnknown
)

// Position 是公开日志位置。
type Position struct {
	Index   uint64
	Ordinal uint32
}

// EntryID 是稳定的分区内消息身份。
type EntryID struct {
	PartitionUID string
	Position     Position
}

// QueueTarget 是所有外部操作的目标身份。
type QueueTarget struct {
	ClusterUID, QueueUID, PartitionUID string
	PlacementEpoch                     uint64
}

// Target 是 QueueTarget 的便捷别名。
type Target = QueueTarget

// Header 保存消息头。
type Header struct{ Key, Value string }

// Disposition 表示 Handler 对任务的结论。
type Disposition uint8

const (
	DispositionRetryable Disposition = iota + 1
	DispositionPermanent
)

// Result 是已验证的业务回执。
type Result struct {
	Outcome       Outcome
	Code          apiv1.ResultCode
	Target        QueueTarget
	Entry         EntryID
	Generation    uint64
	LeaseRevision uint64
	Position      Position
}

// PublishItemResult 将批次结果映射回原输入序号。
type PublishItemResult struct {
	InputIndex int
	Result     Result
	Err        error
}

// OutcomeError 保留结果确定性，但不保留底层传输错误文本。
type OutcomeError struct{ Outcome Outcome }

func (e *OutcomeError) Error() string {
	if e == nil {
		return "operation failed"
	}
	switch e.Outcome {
	case OutcomeNotSent:
		return "operation was not sent"
	case OutcomeKnownRejected:
		return "operation was rejected"
	case OutcomeUnknown:
		return "operation outcome unknown"
	default:
		return fmt.Sprintf("operation failed (%d)", e.Outcome)
	}
}

func classifyTransportOutcome(started bool, _ any, err error) Result {
	if !started {
		return Result{Outcome: OutcomeNotSent}
	}
	if err != nil {
		return Result{Outcome: OutcomeUnknown}
	}
	return Result{Outcome: OutcomeUnknown}
}

var (
	ErrNotSent         = errors.New("operation was not sent")
	ErrInvalidArgument = errors.New("invalid argument")
	ErrOutcomeUnknown  = errors.New("operation outcome unknown")
	ErrClientClosed    = errors.New("client closed")
)
