package apicontract

import (
	"math"
	"unicode/utf8"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"github.com/dong123444/RivetMQ/internal/queue"
	"google.golang.org/protobuf/proto"
)

// MapQueueResult 将已完成的 queue 裁决映射为公共结果。
func MapQueueResult(target Target, result queue.Result) (*apiv1.OperationResult, error) {
	if err := validateTargetValue(target); err != nil {
		return nil, err
	}
	code, ok := queueResultCode(result.Code)
	if !ok {
		return nil, newError(ErrorKindProtocol, "result.code")
	}
	if result.LeaseDuration < 0 || result.RetryDelay < 0 {
		return nil, newError(ErrorKindProtocol, "result.duration")
	}
	if result.AppliedPosition != (queue.Position{}) && result.AppliedPosition.Validate() != nil {
		return nil, newError(ErrorKindProtocol, "result.applied_position")
	}
	if result.EntryID != (queue.EntryID{}) {
		if err := result.EntryID.Validate(); err != nil || result.EntryID.PartitionUID != target.PartitionUID {
			return nil, newError(ErrorKindProtocol, "result.entry_id")
		}
		if result.AppliedPosition.Validate() != nil || result.EntryID.Position.Compare(result.AppliedPosition) > 0 {
			return nil, newError(ErrorKindProtocol, "result.entry_id")
		}
	}
	if (result.Code == queue.CodeApplied || result.Code == queue.CodeAlreadyApplied) && result.AppliedPosition.Validate() != nil {
		return nil, newError(ErrorKindProtocol, "result.applied_position")
	}
	if !validResultIdentifier(string(result.ActionID), 128) || (result.ActionID != "") != (result.AuditID != (queue.AuditID{})) {
		return nil, newError(ErrorKindProtocol, "result.audit")
	}
	if result.AuditID != (queue.AuditID{}) {
		if result.AuditID.OwnerGroupUID == "" || !validResultIdentifier(string(result.AuditID.OwnerGroupUID), 128) || result.AuditID.Position.Validate() != nil || result.AuditID.Position != result.AppliedPosition {
			return nil, newError(ErrorKindProtocol, "result.audit")
		}
	}
	out := &apiv1.OperationResult{
		Code:               code,
		Target:             targetProto(target),
		Generation:         result.Generation,
		DeliveryCount:      result.DeliveryCount,
		LeaseRevision:      result.LeaseRevision,
		LeaseDurationNanos: uint64(result.LeaseDuration),
		RetryGeneration:    result.RetryGeneration,
		RetryDelayNanos:    uint64(result.RetryDelay),
		ActionId:           string(result.ActionID),
	}
	if result.EntryID != (queue.EntryID{}) {
		out.EntryId = &apiv1.EntryID{
			PartitionUid: string(result.EntryID.PartitionUID),
			Position:     positionProto(result.EntryID.Position),
		}
	}
	if result.AppliedPosition != (queue.Position{}) {
		out.AppliedPosition = positionProto(result.AppliedPosition)
	}
	if result.AuditID != (queue.AuditID{}) {
		out.AuditId = &apiv1.AuditID{
			OwnerGroupUid: string(result.AuditID.OwnerGroupUID),
			Position:      positionProto(result.AuditID.Position),
		}
	}
	return out, nil
}

// NormalizeOperationResult 校验并复制一份与预期目标完全匹配的业务结果。
func NormalizeOperationResult(expected Target, wire *apiv1.OperationResult) (*apiv1.OperationResult, error) {
	if err := validateTargetValue(expected); err != nil {
		return nil, err
	}
	if wire == nil {
		return nil, newError(ErrorKindProtocol, "result")
	}
	if err := rejectUnknown(wire); err != nil {
		return nil, err
	}
	got, err := validateTarget(wire.GetTarget())
	if err != nil || got != expected {
		return nil, newError(ErrorKindProtocol, "result.target")
	}
	if _, ok := resultCodeValid(wire.GetCode()); !ok {
		return nil, newError(ErrorKindProtocol, "result.code")
	}
	if wire.GetLeaseDurationNanos() > math.MaxInt64 || wire.GetRetryDelayNanos() > math.MaxInt64 {
		return nil, newError(ErrorKindProtocol, "result.duration")
	}
	if wire.GetAppliedPosition() != nil && wire.GetAppliedPosition().GetIndex() == 0 {
		return nil, newError(ErrorKindProtocol, "result.applied_position")
	}
	if !validResultIdentifier(wire.GetActionId(), 128) || (wire.GetActionId() != "") != (wire.GetAuditId() != nil) {
		return nil, newError(ErrorKindProtocol, "result.audit")
	}
	if audit := wire.GetAuditId(); audit != nil {
		if audit.GetOwnerGroupUid() == "" || !validResultIdentifier(audit.GetOwnerGroupUid(), 128) || audit.GetPosition() == nil || audit.GetPosition().GetIndex() == 0 ||
			wire.GetAppliedPosition() == nil || protoPosition(audit.GetPosition()) != protoPosition(wire.GetAppliedPosition()) {
			return nil, newError(ErrorKindProtocol, "result.audit")
		}
	}
	if wire.GetEntryId() != nil {
		entry := wire.GetEntryId()
		if entry.GetPartitionUid() != string(expected.PartitionUID) || entry.GetPosition() == nil || entry.GetPosition().GetIndex() == 0 {
			return nil, newError(ErrorKindProtocol, "result.entry_id")
		}
		applied := wire.GetAppliedPosition()
		if applied == nil || applied.GetIndex() == 0 || protoPosition(entry.GetPosition()).Compare(protoPosition(applied)) > 0 {
			return nil, newError(ErrorKindProtocol, "result.entry_id")
		}
	}
	if (wire.GetCode() == apiv1.ResultCode_RESULT_CODE_APPLIED || wire.GetCode() == apiv1.ResultCode_RESULT_CODE_ALREADY_APPLIED) &&
		(wire.GetAppliedPosition() == nil || wire.GetAppliedPosition().GetIndex() == 0) {
		return nil, newError(ErrorKindProtocol, "result.applied_position")
	}
	return proto.Clone(wire).(*apiv1.OperationResult), nil
}

// UnknownAfterCall 固定将调用开始后的传输失败归为 UNKNOWN，cause 不进入结果或错误。
func UnknownAfterCall(target Target, cause error) (*apiv1.OperationResult, error) {
	_ = cause
	if err := validateTargetValue(target); err != nil {
		return nil, err
	}
	return &apiv1.OperationResult{
		Code:   apiv1.ResultCode_RESULT_CODE_OUTCOME_UNKNOWN,
		Target: targetProto(target),
	}, nil
}

// LocalRejection 只接受可在业务命令发出前确定的拒绝类别。
func LocalRejection(target Target, code apiv1.ResultCode) (*apiv1.OperationResult, error) {
	if err := validateTargetValue(target); err != nil {
		return nil, err
	}
	switch code {
	case apiv1.ResultCode_RESULT_CODE_RATE_LIMITED,
		apiv1.ResultCode_RESULT_CODE_NODE_OVERLOADED,
		apiv1.ResultCode_RESULT_CODE_APPLY_BACKPRESSURE,
		apiv1.ResultCode_RESULT_CODE_TOO_MANY_WAITERS,
		apiv1.ResultCode_RESULT_CODE_CLAIM_BUFFER_TOO_SMALL,
		apiv1.ResultCode_RESULT_CODE_INSUFFICIENT_DURABLE_CAPACITY,
		apiv1.ResultCode_RESULT_CODE_LOCAL_STORAGE_PRESSURE,
		apiv1.ResultCode_RESULT_CODE_STORAGE_IO_FAULT,
		apiv1.ResultCode_RESULT_CODE_METADATA_UNAVAILABLE,
		apiv1.ResultCode_RESULT_CODE_AUTHORITY_UNAVAILABLE,
		apiv1.ResultCode_RESULT_CODE_UNAUTHENTICATED,
		apiv1.ResultCode_RESULT_CODE_PERMISSION_DENIED:
		return &apiv1.OperationResult{Code: code, Target: targetProto(target)}, nil
	default:
		return nil, newError(ErrorKindInvalidArgument, "result.local_rejection")
	}
}

func queueResultCode(code queue.ResultCode) (apiv1.ResultCode, bool) {
	switch code {
	case queue.CodeApplied:
		return apiv1.ResultCode_RESULT_CODE_APPLIED, true
	case queue.CodeAlreadyApplied:
		return apiv1.ResultCode_RESULT_CODE_ALREADY_APPLIED, true
	case queue.CodeStaleFence:
		return apiv1.ResultCode_RESULT_CODE_STALE_FENCE, true
	case queue.CodeConflict:
		return apiv1.ResultCode_RESULT_CODE_CONFLICT, true
	case queue.CodeInvalidState:
		return apiv1.ResultCode_RESULT_CODE_INVALID_STATE, true
	case queue.CodeNotFound:
		return apiv1.ResultCode_RESULT_CODE_NOT_FOUND, true
	case queue.CodeQueueIDMismatch:
		return apiv1.ResultCode_RESULT_CODE_QUEUE_ID_MISMATCH, true
	case queue.CodeQueueDeleted:
		return apiv1.ResultCode_RESULT_CODE_QUEUE_DELETED, true
	case queue.CodeInvalidCommand:
		return apiv1.ResultCode_RESULT_CODE_INVALID_COMMAND, true
	default:
		return apiv1.ResultCode_RESULT_CODE_UNSPECIFIED, false
	}
}

func resultCodeValid(code apiv1.ResultCode) (apiv1.ResultCode, bool) {
	switch code {
	case apiv1.ResultCode_RESULT_CODE_APPLIED,
		apiv1.ResultCode_RESULT_CODE_ALREADY_APPLIED,
		apiv1.ResultCode_RESULT_CODE_STALE_FENCE,
		apiv1.ResultCode_RESULT_CODE_CONFLICT,
		apiv1.ResultCode_RESULT_CODE_INVALID_STATE,
		apiv1.ResultCode_RESULT_CODE_NOT_FOUND,
		apiv1.ResultCode_RESULT_CODE_QUEUE_ID_MISMATCH,
		apiv1.ResultCode_RESULT_CODE_QUEUE_DELETED,
		apiv1.ResultCode_RESULT_CODE_INVALID_COMMAND,
		apiv1.ResultCode_RESULT_CODE_RESULT_NOT_RETAINED,
		apiv1.ResultCode_RESULT_CODE_NOT_LEADER,
		apiv1.ResultCode_RESULT_CODE_RATE_LIMITED,
		apiv1.ResultCode_RESULT_CODE_NODE_OVERLOADED,
		apiv1.ResultCode_RESULT_CODE_APPLY_BACKPRESSURE,
		apiv1.ResultCode_RESULT_CODE_TOO_MANY_WAITERS,
		apiv1.ResultCode_RESULT_CODE_CLAIM_BUFFER_TOO_SMALL,
		apiv1.ResultCode_RESULT_CODE_INSUFFICIENT_DURABLE_CAPACITY,
		apiv1.ResultCode_RESULT_CODE_LOCAL_STORAGE_PRESSURE,
		apiv1.ResultCode_RESULT_CODE_STORAGE_IO_FAULT,
		apiv1.ResultCode_RESULT_CODE_METADATA_UNAVAILABLE,
		apiv1.ResultCode_RESULT_CODE_AUTHORITY_UNAVAILABLE,
		apiv1.ResultCode_RESULT_CODE_OUTCOME_UNKNOWN,
		apiv1.ResultCode_RESULT_CODE_UNAUTHENTICATED,
		apiv1.ResultCode_RESULT_CODE_PERMISSION_DENIED,
		apiv1.ResultCode_RESULT_CODE_EMPTY:
		return code, true
	default:
		return apiv1.ResultCode_RESULT_CODE_UNSPECIFIED, false
	}
}

func positionProto(position queue.Position) *apiv1.Position {
	return &apiv1.Position{Index: position.Index, Ordinal: position.Ordinal}
}

func protoPosition(position *apiv1.Position) queue.Position {
	if position == nil {
		return queue.Position{}
	}
	return queue.Position{Index: position.GetIndex(), Ordinal: position.GetOrdinal()}
}

func validateTargetValue(target Target) error {
	if _, err := validateTarget(targetProto(target)); err != nil {
		return newError(ErrorKindProtocol, "result.target")
	}
	return nil
}

func validResultIdentifier(value string, maxBytes int) bool {
	return value == "" || (len(value) <= maxBytes && utf8.ValidString(value))
}
