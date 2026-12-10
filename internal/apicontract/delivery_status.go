package apicontract

import (
	"github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"github.com/dong123444/RivetMQ/internal/dataquery"
	"github.com/dong123444/RivetMQ/internal/queue"
	"google.golang.org/protobuf/proto"
)

func NormalizeDeliveryStatusRequest(message *apiv1.GetDeliveryStatusRequest) (Target, dataquery.DeliveryRequest, error) {
	if message == nil {
		return Target{}, dataquery.DeliveryRequest{}, newError(ErrorKindInvalidArgument, "delivery_status.request")
	}
	size := uint64(proto.Size(message))
	if size > MaxDataQueryRequestBytes {
		return Target{}, dataquery.DeliveryRequest{}, budgetError("delivery_status.request", size, MaxDataQueryRequestBytes)
	}
	if err := rejectUnknown(message); err != nil {
		return Target{}, dataquery.DeliveryRequest{}, err
	}
	target, err := validateTarget(message.GetTarget())
	if err != nil {
		return Target{}, dataquery.DeliveryRequest{}, err
	}
	entryID, err := normalizeEntryID(message.GetEntryId())
	if err != nil || entryID.PartitionUID != target.PartitionUID {
		return Target{}, dataquery.DeliveryRequest{}, newError(ErrorKindInvalidArgument, "delivery_status.entry_id")
	}
	request, err := dataquery.NewDeliveryRequest(entryID, message.GetGeneration(), append([]byte(nil), message.GetRawToken()...))
	if err != nil {
		return Target{}, dataquery.DeliveryRequest{}, newError(ErrorKindInvalidArgument, "delivery_status.raw_token")
	}
	return target, request, nil
}

func MapDeliveryStatusResponse(target Target, observation QueryObservation, value dataquery.DeliveryView) (*apiv1.GetDeliveryStatusResponse, error) {
	if err := validateTargetValue(target); err != nil {
		return nil, err
	}
	if err := validateQueryObservation(target, observation, dataquery.ConsistencyLinearizable); err != nil {
		return nil, err
	}
	if value.LeaseDuration < 0 || !validDeliveryState(value.State) {
		return nil, newError(ErrorKindProtocol, "delivery_status.view")
	}
	switch value.State {
	case dataquery.DeliveryActive:
		if value.LeaseRevision == 0 || value.LeaseDuration == 0 || value.DeliveryCount == 0 {
			return nil, newError(ErrorKindProtocol, "delivery_status.active")
		}
	case dataquery.DeliveryLateACKAllowed, dataquery.DeliveryInactiveOrResultNotRetained:
		if value.LeaseRevision != 0 || value.LeaseDuration != 0 || value.DeliveryCount != 0 {
			return nil, newError(ErrorKindProtocol, "delivery_status.inactive_lease")
		}
	}
	receipts, err := mapMatchingReceipts(target, observation, value.Receipts)
	if err != nil {
		return nil, err
	}
	response := &apiv1.GetDeliveryStatusResponse{
		Target: targetProto(target), Observation: queryObservationProto(observation), State: deliveryStateProto(value.State),
		MatchingReceipts: receipts, LeaseRevision: value.LeaseRevision,
		LeaseDurationNanos: uint64(value.LeaseDuration), DeliveryCount: value.DeliveryCount,
	}
	encoded, err := proto.Marshal(response)
	if err != nil || uint64(len(encoded)) > MaxDataQueryResponseBytes {
		return nil, dataquery.ErrQueryUnavailable
	}
	return response, nil
}

func validDeliveryState(value dataquery.DeliveryState) bool {
	return value == dataquery.DeliveryActive || value == dataquery.DeliveryLateACKAllowed || value == dataquery.DeliveryInactiveOrResultNotRetained
}

func deliveryStateProto(value dataquery.DeliveryState) apiv1.DeliveryState {
	switch value {
	case dataquery.DeliveryActive:
		return apiv1.DeliveryState_DELIVERY_STATE_ACTIVE
	case dataquery.DeliveryLateACKAllowed:
		return apiv1.DeliveryState_DELIVERY_STATE_LATE_ACK_ALLOWED
	case dataquery.DeliveryInactiveOrResultNotRetained:
		return apiv1.DeliveryState_DELIVERY_STATE_INACTIVE_OR_RESULT_NOT_RETAINED
	default:
		return apiv1.DeliveryState_DELIVERY_STATE_UNSPECIFIED
	}
}

func mapMatchingReceipts(target Target, observation QueryObservation, value dataquery.MatchingReceipts) (*apiv1.MatchingReceipts, error) {
	result := &apiv1.MatchingReceipts{}
	if value.Renew != nil {
		renew := value.Renew
		if renew.FromRevision == 0 || renew.ToRevision <= renew.FromRevision || renew.Duration <= 0 {
			return nil, newError(ErrorKindProtocol, "delivery_status.renew")
		}
		first, err := mapOperationResult(target, observation, renew.FirstResult)
		if err != nil || renew.FirstResult.Code != queue.CodeApplied || renew.FirstResult.LeaseRevision != renew.ToRevision || renew.FirstResult.LeaseDuration != renew.Duration {
			return nil, newError(ErrorKindProtocol, "delivery_status.renew.result")
		}
		result.Renew = &apiv1.MatchingRenewReceipt{
			FromRevision: renew.FromRevision, ToRevision: renew.ToRevision,
			DurationNanos: uint64(renew.Duration), FirstResult: first,
		}
	}
	if value.Completion != nil {
		first, err := mapOperationResult(target, observation, *value.Completion)
		if err != nil || value.Completion.Code != queue.CodeApplied {
			return nil, newError(ErrorKindProtocol, "delivery_status.completion")
		}
		result.Completion = &apiv1.MatchingCompletionReceipt{FirstResult: first}
	}
	if value.Disposition != nil {
		disposition := value.Disposition
		if disposition.FromRevision == 0 || (disposition.Kind != queue.CmdRetryableNACK && disposition.Kind != queue.CmdPermanentNACK) {
			return nil, newError(ErrorKindProtocol, "delivery_status.disposition")
		}
		first, err := mapOperationResult(target, observation, disposition.FirstResult)
		if err != nil || disposition.FirstResult.Code != queue.CodeApplied || disposition.FirstResult.LeaseRevision != 0 || disposition.FirstResult.LeaseDuration != 0 {
			return nil, newError(ErrorKindProtocol, "delivery_status.disposition.result")
		}
		result.Disposition = &apiv1.MatchingDispositionReceipt{
			Kind: string(disposition.Kind), FromRevision: disposition.FromRevision, FirstResult: first,
		}
	}
	return result, nil
}
