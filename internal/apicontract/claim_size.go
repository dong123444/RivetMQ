package apicontract

import (
	"math"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"github.com/dong123444/RivetMQ/internal/queue"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

// ClaimSuccessSize 精确计算成功 ClaimResponse 的完整 protobuf wire 长度。
func ClaimSuccessSize(target Target, index uint64, items []ClaimItemShape) (uint32, error) {
	if err := validateTargetValue(target); err != nil || index == 0 || len(items) == 0 || len(items) > MaxBatchMessages {
		return 0, newError(ErrorKindInvalidArgument, "claim.size")
	}
	applyPosition := queue.Position{Index: index}
	response := &apiv1.ClaimResponse{
		Result: &apiv1.OperationResult{
			Code: apiv1.ResultCode_RESULT_CODE_APPLIED, Target: targetProto(target),
			AppliedPosition: positionProto(applyPosition),
		},
		Deliveries: make([]*apiv1.Delivery, len(items)),
	}
	var bodyDelta uint64
	seen := make(map[queue.EntryID]struct{}, len(items))
	for i, item := range items {
		if item.EntryID.Validate() != nil || item.EntryID.PartitionUID != target.PartitionUID || item.EntryID.Position.Index >= index ||
			item.DeliveryCount == 0 || !validClaimLeaseDuration(item.LeaseDuration) {
			return 0, newError(ErrorKindInvalidArgument, "claim.size.item")
		}
		if _, exists := seen[item.EntryID]; exists {
			return 0, newError(ErrorKindInvalidArgument, "claim.size.item")
		}
		seen[item.EntryID] = struct{}{}
		normalized, err := normalizeClaimMetadata(item.Metadata)
		if err != nil {
			return 0, err
		}
		envelope := claimEnvelopeProto(queue.MessageEnvelope{Metadata: normalized}, nil)
		delivery := &apiv1.Delivery{
			EntryId:  &apiv1.EntryID{PartitionUid: string(item.EntryID.PartitionUID), Position: positionProto(item.EntryID.Position)},
			Envelope: envelope, Generation: item.Generation, DeliveryCount: item.DeliveryCount,
			RawToken: make([]byte, 32), LeaseRevision: 1, LeaseDurationNanos: uint64(item.LeaseDuration),
		}
		response.Deliveries[i] = delivery
		baseEnvelopeSize := uint64(proto.Size(envelope))
		bodyFieldSize, ok := claimBytesFieldSize(7, item.BodyBytes)
		if !ok {
			return 0, newError(ErrorKindInvalidArgument, "claim.size.body")
		}
		actualEnvelopeSize, ok := addClaimSize(baseEnvelopeSize, bodyFieldSize)
		if !ok {
			return 0, newError(ErrorKindInvalidArgument, "claim.size.body")
		}
		baseDeliverySize := uint64(proto.Size(delivery))
		baseEnvelopeField, ok := claimBytesFieldSize(2, baseEnvelopeSize)
		if !ok || baseDeliverySize < baseEnvelopeField {
			return 0, newError(ErrorKindProtocol, "claim.size")
		}
		actualEnvelopeField, ok := claimBytesFieldSize(2, actualEnvelopeSize)
		if !ok {
			return 0, newError(ErrorKindInvalidArgument, "claim.size.body")
		}
		actualDeliverySize, ok := addClaimSize(baseDeliverySize-baseEnvelopeField, actualEnvelopeField)
		if !ok {
			return 0, newError(ErrorKindInvalidArgument, "claim.size.body")
		}
		baseDeliveryField, ok := claimBytesFieldSize(2, baseDeliverySize)
		if !ok {
			return 0, newError(ErrorKindProtocol, "claim.size")
		}
		actualDeliveryField, ok := claimBytesFieldSize(2, actualDeliverySize)
		if !ok {
			return 0, newError(ErrorKindInvalidArgument, "claim.size.body")
		}
		delta := actualDeliveryField - baseDeliveryField
		bodyDelta, ok = addClaimSize(bodyDelta, delta)
		if !ok {
			return 0, newError(ErrorKindInvalidArgument, "claim.size.body")
		}
	}
	baseResponseSize := uint64(proto.Size(response))
	total, ok := addClaimSize(baseResponseSize, bodyDelta)
	if !ok || total > math.MaxUint32 {
		return 0, newError(ErrorKindInvalidArgument, "claim.size")
	}
	return uint32(total), nil
}

// MapClaimOutcome 将内部 Claim 结果映射为公共 protobuf 响应。
func MapClaimOutcome(target Target, outcome ClaimOutcome) (*apiv1.ClaimResponse, error) {
	if err := validateTargetValue(target); err != nil {
		return nil, err
	}
	if outcome.Empty {
		if outcome.RequiredBytes != 0 || len(outcome.Deliveries) != 0 || outcome.Result != (queue.Result{}) {
			return nil, newError(ErrorKindProtocol, "claim.empty")
		}
		return &apiv1.ClaimResponse{Result: &apiv1.OperationResult{
			Code: apiv1.ResultCode_RESULT_CODE_EMPTY, Target: targetProto(target),
		}}, nil
	}
	if outcome.RequiredBytes != 0 {
		if len(outcome.Deliveries) != 0 || outcome.Result != (queue.Result{}) {
			return nil, newError(ErrorKindProtocol, "claim.required_bytes")
		}
		return &apiv1.ClaimResponse{
			Result:        &apiv1.OperationResult{Code: apiv1.ResultCode_RESULT_CODE_CLAIM_BUFFER_TOO_SMALL, Target: targetProto(target)},
			RequiredBytes: outcome.RequiredBytes,
		}, nil
	}
	if outcome.Result.Code == queue.CodeApplied {
		if err := validateClaimOverallSuccess(outcome.Result); err != nil || len(outcome.Deliveries) == 0 || len(outcome.Deliveries) > MaxBatchMessages {
			return nil, newError(ErrorKindProtocol, "claim.result")
		}
		shapes := make([]ClaimItemShape, len(outcome.Deliveries))
		metadata := make([]queue.EnvelopeMetadata, len(outcome.Deliveries))
		seen := make(map[queue.EntryID]struct{}, len(outcome.Deliveries))
		var previousOrdinal uint32
		for i, delivery := range outcome.Deliveries {
			result := delivery.result
			if !validClaimDeliveryResult(result) || result.EntryID.PartitionUID != target.PartitionUID ||
				result.AppliedPosition.Index != outcome.Result.AppliedPosition.Index || result.AppliedPosition.Ordinal >= MaxBatchMessages ||
				(i > 0 && result.AppliedPosition.Ordinal <= previousOrdinal) {
				return nil, newError(ErrorKindProtocol, "claim.delivery")
			}
			previousOrdinal = result.AppliedPosition.Ordinal
			if _, exists := seen[result.EntryID]; exists {
				return nil, newError(ErrorKindProtocol, "claim.delivery.entry_id")
			}
			seen[result.EntryID] = struct{}{}
			if len(delivery.rawToken) != 32 {
				return nil, newError(ErrorKindProtocol, "claim.delivery.token")
			}
			normalized, err := normalizeClaimMetadata(delivery.envelope.Metadata)
			if err != nil {
				return nil, newError(ErrorKindProtocol, "claim.delivery.envelope")
			}
			metadata[i] = normalized
			shapes[i] = ClaimItemShape{
				EntryID: result.EntryID, Metadata: normalized, BodyBytes: uint64(len(delivery.envelope.Body)),
				Generation: result.Generation, DeliveryCount: result.DeliveryCount, LeaseDuration: result.LeaseDuration,
			}
		}
		size, err := ClaimSuccessSize(target, outcome.Result.AppliedPosition.Index, shapes)
		if err != nil || size > MaxClaimResponseBytes {
			return nil, newError(ErrorKindProtocol, "claim.response_size")
		}
		response := &apiv1.ClaimResponse{Deliveries: make([]*apiv1.Delivery, len(outcome.Deliveries))}
		for i, delivery := range outcome.Deliveries {
			result := delivery.result
			response.Deliveries[i] = &apiv1.Delivery{
				EntryId:    &apiv1.EntryID{PartitionUid: string(result.EntryID.PartitionUID), Position: positionProto(result.EntryID.Position)},
				Envelope:   claimEnvelopeProto(queue.MessageEnvelope{Metadata: metadata[i]}, append([]byte(nil), delivery.envelope.Body...)),
				Generation: result.Generation, DeliveryCount: result.DeliveryCount,
				RawToken: append([]byte(nil), delivery.rawToken...), LeaseRevision: result.LeaseRevision,
				LeaseDurationNanos: uint64(result.LeaseDuration),
			}
		}
		mapped, err := MapQueueResult(target, outcome.Result)
		if err != nil {
			return nil, newError(ErrorKindProtocol, "claim.result")
		}
		response.Result = mapped
		if uint64(proto.Size(response)) > MaxClaimResponseBytes {
			return nil, newError(ErrorKindProtocol, "claim.response_size")
		}
		return response, nil
	}
	if len(outcome.Deliveries) != 0 || !claimFailureOverallValid(outcome.Result) {
		return nil, newError(ErrorKindProtocol, "claim.result")
	}
	mapped, err := MapQueueResult(target, outcome.Result)
	if err != nil {
		return nil, newError(ErrorKindProtocol, "claim.result")
	}
	return &apiv1.ClaimResponse{Result: mapped}, nil
}

func validateClaimOverallSuccess(result queue.Result) error {
	if result.Code != queue.CodeApplied || result.AppliedPosition.Validate() != nil || result.AppliedPosition.Ordinal != 0 ||
		result.EntryID != (queue.EntryID{}) || result.Generation != 0 || result.DeliveryCount != 0 || result.LeaseRevision != 0 ||
		result.LeaseDuration != 0 || result.RetryGeneration != 0 || result.RetryDelay != 0 || result.ActionID != "" || result.AuditID != (queue.AuditID{}) {
		return newError(ErrorKindProtocol, "claim.result")
	}
	return nil
}

func claimFailureOverallValid(result queue.Result) bool {
	if result.Code == "" || result.Code == queue.CodeApplied || result.EntryID != (queue.EntryID{}) || result.Generation != 0 ||
		result.DeliveryCount != 0 || result.LeaseRevision != 0 || result.LeaseDuration != 0 || result.RetryGeneration != 0 ||
		result.RetryDelay != 0 || result.ActionID != "" || result.AuditID != (queue.AuditID{}) {
		return false
	}
	return result.AppliedPosition == (queue.Position{}) || result.AppliedPosition.Validate() == nil && result.AppliedPosition.Ordinal == 0
}

func addClaimSize(left, right uint64) (uint64, bool) {
	if math.MaxUint64-left < right {
		return 0, false
	}
	return left + right, true
}

func claimBytesFieldSize(field protowire.Number, payload uint64) (uint64, bool) {
	if payload == 0 {
		return 0, true
	}
	tagSize := uint64(protowire.SizeTag(field))
	lengthSize := uint64(protowire.SizeVarint(payload))
	return addClaimSize(tagSize+lengthSize, payload)
}
