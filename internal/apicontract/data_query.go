package apicontract

import (
	"unicode/utf8"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"github.com/dong123444/RivetMQ/internal/dataquery"
	"github.com/dong123444/RivetMQ/internal/queue"
	"google.golang.org/protobuf/proto"
)

const (
	MaxDataQueryRequestBytes  = 8 << 10
	MaxDataQueryResponseBytes = 1 << 20
)

type QueryObservation struct {
	OwnerGroupUID queue.OwnerGroupUID
	SourceNodeUID string
	ObservedTerm  uint64
	CommitIndex   uint64
	AppliedIndex  uint64
	ReadIndex     uint64
	Consistency   dataquery.Consistency
}

func NormalizeDataQueryRequest(message proto.Message) (Target, dataquery.Query, error) {
	if message == nil {
		return Target{}, dataquery.Query{}, newError(ErrorKindInvalidArgument, "data_query.request")
	}
	size := uint64(proto.Size(message))
	if size > MaxDataQueryRequestBytes {
		return Target{}, dataquery.Query{}, budgetError("data_query.request", size, MaxDataQueryRequestBytes)
	}
	if err := rejectUnknown(message); err != nil {
		return Target{}, dataquery.Query{}, err
	}

	var wireTarget *apiv1.QueueTarget
	var query dataquery.Query
	switch wire := message.(type) {
	case *apiv1.GetTaskRequest:
		wireTarget = wire.GetTarget()
		query.Kind = dataquery.KindTask
		query.Consistency = normalizeConsistency(wire.GetConsistency())
		id, err := normalizeEntryID(wire.GetEntryId())
		if err != nil {
			return Target{}, dataquery.Query{}, err
		}
		query.EntryID = id
	case *apiv1.LookupMessageIDsRequest:
		wireTarget = wire.GetTarget()
		query.Kind = dataquery.KindMessageIDs
		query.Consistency = normalizeConsistency(wire.GetConsistency())
		query.MessageID = wire.GetMessageId()
		query.Limit = wire.GetLimit()
		query.Cursor = append([]byte(nil), wire.GetCursor()...)
	case *apiv1.ListTerminalRequest:
		wireTarget = wire.GetTarget()
		query.Kind = dataquery.KindTerminal
		query.Consistency = normalizeConsistency(wire.GetConsistency())
		query.AfterSequence = queue.RetentionSequence(wire.GetAfterSequence())
		query.Limit = wire.GetLimit()
		query.Cursor = append([]byte(nil), wire.GetCursor()...)
	case *apiv1.ListAuditRequest:
		wireTarget = wire.GetTarget()
		query.Kind = dataquery.KindAudit
		query.Consistency = normalizeConsistency(wire.GetConsistency())
		query.AfterSequence = queue.RetentionSequence(wire.GetAfterSequence())
		query.Limit = wire.GetLimit()
		query.Cursor = append([]byte(nil), wire.GetCursor()...)
	case *apiv1.GetAdminActionRequest:
		wireTarget = wire.GetTarget()
		query.Kind = dataquery.KindAdminAction
		query.Consistency = normalizeConsistency(wire.GetConsistency())
		query.ActionID = queue.ActionID(wire.GetActionId())
	default:
		return Target{}, dataquery.Query{}, newError(ErrorKindInvalidArgument, "data_query.request_type")
	}
	target, err := validateTarget(wireTarget)
	if err != nil {
		return Target{}, dataquery.Query{}, err
	}
	if query.Kind != dataquery.KindUnspecified && query.EntryID != (queue.EntryID{}) && query.EntryID.PartitionUID != target.PartitionUID {
		return Target{}, dataquery.Query{}, newError(ErrorKindInvalidArgument, "data_query.entry_id")
	}
	if err := query.Validate(); err != nil {
		return Target{}, dataquery.Query{}, newError(ErrorKindInvalidArgument, "data_query.query")
	}
	return target, query.Clone(), nil
}

func MapDataQueryResponse(target Target, observation QueryObservation, q dataquery.Query, value dataquery.Value) (proto.Message, error) {
	if err := q.Validate(); err != nil || q.Kind == dataquery.KindDeliveryStatus {
		return nil, newError(ErrorKindInvalidArgument, "data_query.query")
	}
	if err := validateTargetValue(target); err != nil {
		return nil, err
	}
	if err := validateQueryObservation(target, observation, q.Consistency); err != nil {
		return nil, err
	}
	binding := queryBinding(target, observation)
	var queryPosition dataquery.CursorPosition
	if len(q.Cursor) != 0 {
		var err error
		queryPosition, err = dataquery.DecodeCursor(binding, q)
		if err != nil {
			return nil, newError(ErrorKindProtocol, "data_query.cursor")
		}
	}
	if err := validateQueryPage(value, q, observation, binding, queryPosition); err != nil {
		return nil, err
	}
	if err := validateValueUnion(value, target, observation, q); err != nil {
		return nil, err
	}

	response, err := mapDataQueryValue(target, observation, q, value)
	if err != nil {
		return nil, err
	}
	if err := preparePage(response, target, observation, q, value, itemCount(value, q.Kind)); err != nil {
		return nil, err
	}
	encoded, err := proto.Marshal(response)
	if err != nil {
		return nil, newError(ErrorKindProtocol, "data_query.response")
	}
	if uint64(len(encoded)) <= MaxDataQueryResponseBytes {
		return response, nil
	}
	if !isPagedKind(q.Kind) {
		required := uint64(len(encoded))
		return budgetResponse(response, q.Kind, required)
	}

	count := itemCount(value, q.Kind)
	for prefix := count - 1; prefix >= 1; prefix-- {
		candidate := cloneDataQueryResponse(response)
		truncateItems(candidate, prefix)
		if err := preparePage(candidate, target, observation, q, value, prefix); err != nil {
			return nil, err
		}
		candidateBytes, err := proto.Marshal(candidate)
		if err != nil {
			return nil, newError(ErrorKindProtocol, "data_query.response")
		}
		if uint64(len(candidateBytes)) <= MaxDataQueryResponseBytes {
			return candidate, nil
		}
	}

	first := cloneDataQueryResponse(response)
	truncateItems(first, 1)
	if err := preparePage(first, target, observation, q, value, 1); err != nil {
		return nil, err
	}
	firstBytes, err := proto.Marshal(first)
	if err != nil {
		return nil, newError(ErrorKindProtocol, "data_query.response")
	}
	required := uint64(len(firstBytes))
	return budgetResponse(response, q.Kind, required)
}

func normalizeConsistency(value apiv1.Consistency) dataquery.Consistency {
	switch value {
	case apiv1.Consistency_CONSISTENCY_EVENTUAL:
		return dataquery.ConsistencyEventual
	case apiv1.Consistency_CONSISTENCY_LINEARIZABLE:
		return dataquery.ConsistencyLinearizable
	default:
		return dataquery.ConsistencyUnspecified
	}
}

func normalizeEntryID(wire *apiv1.EntryID) (queue.EntryID, error) {
	if wire == nil || wire.GetPosition() == nil {
		return queue.EntryID{}, newError(ErrorKindInvalidArgument, "data_query.entry_id")
	}
	id := queue.EntryID{
		PartitionUID: queue.PartitionUID(wire.GetPartitionUid()),
		Position:     queue.Position{Index: wire.GetPosition().GetIndex(), Ordinal: wire.GetPosition().GetOrdinal()},
	}
	if id.Validate() != nil {
		return queue.EntryID{}, newError(ErrorKindInvalidArgument, "data_query.entry_id")
	}
	return id, nil
}

func queryBinding(target Target, observation QueryObservation) dataquery.Binding {
	return dataquery.Binding{
		ClusterUID: string(target.ClusterUID), QueueUID: target.QueueUID,
		PartitionUID: target.PartitionUID, OwnerGroupUID: observation.OwnerGroupUID,
	}
}

func validateQueryObservation(target Target, observation QueryObservation, consistency dataquery.Consistency) error {
	if !validIdentity(string(observation.OwnerGroupUID)) || !validIdentity(observation.SourceNodeUID) ||
		observation.ObservedTerm == 0 || observation.AppliedIndex == 0 || observation.CommitIndex < observation.AppliedIndex ||
		observation.Consistency != consistency {
		return newError(ErrorKindProtocol, "data_query.observation")
	}
	switch observation.Consistency {
	case dataquery.ConsistencyEventual:
		if observation.ReadIndex != 0 {
			return newError(ErrorKindProtocol, "data_query.observation.read_index")
		}
	case dataquery.ConsistencyLinearizable:
		if observation.ReadIndex == 0 || observation.ReadIndex > observation.AppliedIndex {
			return newError(ErrorKindProtocol, "data_query.observation.read_index")
		}
	default:
		return newError(ErrorKindProtocol, "data_query.observation.consistency")
	}
	if target.PartitionUID == "" {
		return newError(ErrorKindProtocol, "data_query.target")
	}
	return nil
}

func validateQueryPage(value dataquery.Value, q dataquery.Query, observation QueryObservation, binding dataquery.Binding, queryPosition dataquery.CursorPosition) error {
	if !isPagedKind(q.Kind) {
		return nil
	}
	page := value.Page
	if q.Kind == dataquery.KindMessageIDs {
		if page.PrunedThrough != 0 || page.PrunedAt != (queue.Position{}) {
			return newError(ErrorKindProtocol, "data_query.page.message_ids")
		}
		for i := range value.Messages {
			position := value.Messages[i].EntryID.Position
			if len(q.Cursor) != 0 && position.Compare(queryPosition.EntryPosition) <= 0 {
				return newError(ErrorKindProtocol, "data_query.page.message_cursor")
			}
		}
	} else {
		if page.PrunedThrough > page.LastSequence || page.LastSequence > queue.RetentionSequence(observation.AppliedIndex) {
			return newError(ErrorKindProtocol, "data_query.page.watermark")
		}
		if page.PrunedThrough == 0 {
			if page.PrunedAt != (queue.Position{}) {
				return newError(ErrorKindProtocol, "data_query.page.pruned_at")
			}
		} else if page.PrunedAt.Validate() != nil || page.PrunedAt.Index > observation.AppliedIndex {
			return newError(ErrorKindProtocol, "data_query.page.pruned_at")
		}
		if q.Kind == dataquery.KindTerminal {
			for i := range value.Terminals {
				sequence := value.Terminals[i].Sequence
				if sequence > page.LastSequence || sequence <= page.PrunedThrough || len(q.Cursor) != 0 && sequence <= queryPosition.Sequence {
					return newError(ErrorKindProtocol, "data_query.page.terminal_range")
				}
			}
		} else {
			for i := range value.Audits {
				sequence := value.Audits[i].Sequence
				if sequence > page.LastSequence || sequence <= page.PrunedThrough || len(q.Cursor) != 0 && sequence <= queryPosition.Sequence {
					return newError(ErrorKindProtocol, "data_query.page.audit_range")
				}
			}
		}
	}

	count := itemCount(value, q.Kind)
	if page.HasMore {
		if count == 0 {
			return newError(ErrorKindProtocol, "data_query.page.cursor")
		}
		var last dataquery.CursorPosition
		switch q.Kind {
		case dataquery.KindMessageIDs:
			last.EntryPosition = value.Messages[count-1].EntryID.Position
		case dataquery.KindTerminal:
			last.Sequence = value.Terminals[count-1].Sequence
		case dataquery.KindAudit:
			last.Sequence = value.Audits[count-1].Sequence
		}
		if len(page.Cursor) != 0 {
			cursorQuery := q.Clone()
			cursorQuery.Cursor = append([]byte(nil), page.Cursor...)
			position, err := dataquery.DecodeCursor(binding, cursorQuery)
			if err != nil || position != last {
				return newError(ErrorKindProtocol, "data_query.page.cursor_position")
			}
		}
		if (q.Kind == dataquery.KindTerminal || q.Kind == dataquery.KindAudit) && last.Sequence >= page.LastSequence {
			return newError(ErrorKindProtocol, "data_query.page.cursor_watermark")
		}
	} else if len(page.Cursor) != 0 {
		return newError(ErrorKindProtocol, "data_query.page.cursor_without_more")
	}
	return nil
}

func queryObservationProto(value QueryObservation) *apiv1.Observation {
	return &apiv1.Observation{
		OwnerGroupUid: string(value.OwnerGroupUID), SourceNodeUid: value.SourceNodeUID,
		ObservedTerm: value.ObservedTerm, CommitIndex: value.CommitIndex,
		AppliedIndex: value.AppliedIndex, ReadIndex: value.ReadIndex,
		Consistency: consistencyProto(value.Consistency),
	}
}

func consistencyProto(value dataquery.Consistency) apiv1.Consistency {
	switch value {
	case dataquery.ConsistencyEventual:
		return apiv1.Consistency_CONSISTENCY_EVENTUAL
	case dataquery.ConsistencyLinearizable:
		return apiv1.Consistency_CONSISTENCY_LINEARIZABLE
	default:
		return apiv1.Consistency_CONSISTENCY_UNSPECIFIED
	}
}

func validateValueUnion(value dataquery.Value, target Target, observation QueryObservation, q dataquery.Query) error {
	if value.Outcome < dataquery.OutcomeOK || value.Outcome > dataquery.OutcomeResultNotRetained {
		return newError(ErrorKindProtocol, "data_query.outcome")
	}
	if value.Delivery != nil {
		return newError(ErrorKindProtocol, "data_query.value")
	}
	zeroPage := pageIsZero(value.Page)
	switch q.Kind {
	case dataquery.KindTask:
		if q.EntryID.PartitionUID != target.PartitionUID || value.Messages != nil || value.Terminals != nil || value.Audits != nil || value.Action != nil || !zeroPage ||
			(value.Outcome == dataquery.OutcomeOK) != (value.Task != nil) || value.Outcome == dataquery.OutcomeResultNotRetained {
			return newError(ErrorKindProtocol, "data_query.task")
		}
		if value.Task != nil {
			if err := validateTaskSummary(*value.Task, observation, q.EntryID.PartitionUID); err != nil || value.Task.EntryID != q.EntryID {
				return newError(ErrorKindProtocol, "data_query.task")
			}
		}
	case dataquery.KindMessageIDs:
		if value.Task != nil || value.Terminals != nil || value.Audits != nil || value.Action != nil || value.Outcome != dataquery.OutcomeOK || len(value.Messages) > int(q.Limit) || len(value.Messages) == 0 && value.Page.HasMore {
			return newError(ErrorKindProtocol, "data_query.messages")
		}
		for i := range value.Messages {
			if err := validateTaskSummary(value.Messages[i], observation, target.PartitionUID); err != nil || value.Messages[i].Metadata.MessageID != q.MessageID {
				return newError(ErrorKindProtocol, "data_query.messages")
			}
			if i > 0 && value.Messages[i-1].EntryID.Position.Compare(value.Messages[i].EntryID.Position) >= 0 {
				return newError(ErrorKindProtocol, "data_query.messages.order")
			}
		}
	case dataquery.KindTerminal:
		if value.Task != nil || value.Messages != nil || value.Audits != nil || value.Action != nil || len(value.Terminals) > int(q.Limit) {
			return newError(ErrorKindProtocol, "data_query.terminals")
		}
		if value.Outcome == dataquery.OutcomeNotFound || (value.Outcome == dataquery.OutcomeResultNotRetained && len(value.Terminals) != 0) || len(value.Terminals) == 0 && value.Page.HasMore {
			return newError(ErrorKindProtocol, "data_query.terminals")
		}
		for i := range value.Terminals {
			if value.Terminals[i].Sequence <= q.AfterSequence || i > 0 && value.Terminals[i-1].Sequence >= value.Terminals[i].Sequence {
				return newError(ErrorKindProtocol, "data_query.terminals.order")
			}
		}
	case dataquery.KindAudit:
		if value.Task != nil || value.Messages != nil || value.Terminals != nil || value.Action != nil || len(value.Audits) > int(q.Limit) {
			return newError(ErrorKindProtocol, "data_query.audits")
		}
		if value.Outcome == dataquery.OutcomeNotFound || (value.Outcome == dataquery.OutcomeResultNotRetained && len(value.Audits) != 0) || len(value.Audits) == 0 && value.Page.HasMore {
			return newError(ErrorKindProtocol, "data_query.audits")
		}
		for i := range value.Audits {
			if value.Audits[i].Sequence <= q.AfterSequence || i > 0 && value.Audits[i-1].Sequence >= value.Audits[i].Sequence {
				return newError(ErrorKindProtocol, "data_query.audits.order")
			}
		}
	case dataquery.KindAdminAction:
		if value.Action == nil && value.Outcome != dataquery.OutcomeNotFound || value.Action != nil && value.Outcome != dataquery.OutcomeOK ||
			value.Task != nil || value.Messages != nil || value.Terminals != nil || value.Audits != nil || !zeroPage || value.Outcome == dataquery.OutcomeResultNotRetained {
			return newError(ErrorKindProtocol, "data_query.action")
		}
		if value.Action != nil && value.Action.ActionID != q.ActionID {
			return newError(ErrorKindProtocol, "data_query.action_id")
		}
	default:
		return newError(ErrorKindProtocol, "data_query.kind")
	}
	return nil
}

func validateTaskSummary(value dataquery.TaskSummary, observation QueryObservation, partition queue.PartitionUID) error {
	if value.EntryID.Validate() != nil || value.EntryID.PartitionUID != partition || value.EntryID.Position.Index > observation.AppliedIndex ||
		!validMetadata(value.Metadata) || !validTaskState(value.State) || value.LeaseDuration < 0 || value.RetryDelay < 0 {
		return newError(ErrorKindProtocol, "data_query.task_summary")
	}
	if value.ReadySequence != (queue.Position{}) && (value.ReadySequence.Validate() != nil || value.ReadySequence.Index > observation.AppliedIndex) {
		return newError(ErrorKindProtocol, "data_query.ready_sequence")
	}
	return nil
}

func validMetadata(value queue.EnvelopeMetadata) bool {
	if !utf8.ValidString(value.MessageID) || !utf8.ValidString(value.RoutingKey) || !utf8.ValidString(value.ContentType) ||
		!utf8.ValidString(value.CorrelationID) || !utf8.ValidString(value.ProducedAt) || !utf8.ValidString(value.TraceParent) || !utf8.ValidString(value.TraceState) {
		return false
	}
	for _, header := range value.Headers {
		if !utf8.ValidString(header.Key) || !utf8.ValidString(header.Value) {
			return false
		}
	}
	return true
}

func validTaskState(value queue.TaskState) bool {
	switch value {
	case queue.StateAvailable, queue.StateLeased, queue.StateRetryPending, queue.StateDLQ, queue.StateCompleted, queue.StateDiscarded:
		return true
	default:
		return false
	}
}

func taskStateProto(value queue.TaskState) apiv1.TaskState {
	switch value {
	case queue.StateAvailable:
		return apiv1.TaskState_TASK_STATE_AVAILABLE
	case queue.StateLeased:
		return apiv1.TaskState_TASK_STATE_LEASED
	case queue.StateRetryPending:
		return apiv1.TaskState_TASK_STATE_RETRY_PENDING
	case queue.StateDLQ:
		return apiv1.TaskState_TASK_STATE_DLQ
	case queue.StateCompleted:
		return apiv1.TaskState_TASK_STATE_COMPLETED
	case queue.StateDiscarded:
		return apiv1.TaskState_TASK_STATE_DISCARDED
	default:
		return apiv1.TaskState_TASK_STATE_UNSPECIFIED
	}
}

func outcomeProto(value dataquery.Outcome) apiv1.QueryOutcome {
	switch value {
	case dataquery.OutcomeOK:
		return apiv1.QueryOutcome_QUERY_OUTCOME_OK
	case dataquery.OutcomeNotFound:
		return apiv1.QueryOutcome_QUERY_OUTCOME_NOT_FOUND
	case dataquery.OutcomeResultNotRetained:
		return apiv1.QueryOutcome_QUERY_OUTCOME_RESULT_NOT_RETAINED
	case dataquery.OutcomeBudgetExceeded:
		return apiv1.QueryOutcome_QUERY_OUTCOME_BUDGET_EXCEEDED
	default:
		return apiv1.QueryOutcome_QUERY_OUTCOME_UNSPECIFIED
	}
}

func mapMetadata(value queue.EnvelopeMetadata) *apiv1.MessageMetadata {
	metadata := &apiv1.MessageMetadata{
		MessageId: value.MessageID, RoutingKey: value.RoutingKey, ContentType: value.ContentType,
		CorrelationId: value.CorrelationID, BusinessVersion: value.BusinessVersion,
		ProducedAt: value.ProducedAt, TraceParent: value.TraceParent, TraceState: value.TraceState,
	}
	if value.Headers != nil {
		metadata.Headers = make([]*apiv1.Header, len(value.Headers))
		for i, header := range value.Headers {
			metadata.Headers[i] = &apiv1.Header{Key: header.Key, Value: header.Value}
		}
	}
	return metadata
}

func mapTaskSummary(value dataquery.TaskSummary) *apiv1.TaskSummary {
	return &apiv1.TaskSummary{
		EntryId: entryIDProto(value.EntryID), Metadata: mapMetadata(value.Metadata), BodySize: value.BodySize,
		State: taskStateProto(value.State), Generation: value.Generation, DeliveryCount: value.DeliveryCount,
		ReadySequence: positionProto(value.ReadySequence), LeaseRevision: value.LeaseRevision,
		LeaseDurationNanos: uint64(value.LeaseDuration), RetryGeneration: value.RetryGeneration,
		RetryDelayNanos: uint64(value.RetryDelay), TerminalSequence: uint64(value.TerminalSequence),
	}
}

func entryIDProto(value queue.EntryID) *apiv1.EntryID {
	return &apiv1.EntryID{PartitionUid: string(value.PartitionUID), Position: positionProto(value.Position)}
}

func mapOperationResult(target Target, observation QueryObservation, value queue.Result) (*apiv1.OperationResult, error) {
	if value.Code == "" || value.AppliedPosition.Validate() != nil || value.AppliedPosition.Index > observation.AppliedIndex {
		return nil, newError(ErrorKindProtocol, "data_query.result.position")
	}
	if value.EntryID != (queue.EntryID{}) && (value.EntryID.Validate() != nil || value.EntryID.PartitionUID != target.PartitionUID || value.EntryID.Position.Index > observation.AppliedIndex) {
		return nil, newError(ErrorKindProtocol, "data_query.result.entry_id")
	}
	result, err := MapQueueResult(target, value)
	if err != nil {
		return nil, newError(ErrorKindProtocol, "data_query.result")
	}
	if value.AuditID != (queue.AuditID{}) && (value.AuditID.OwnerGroupUID != observation.OwnerGroupUID || value.AuditID.Position.Index > observation.AppliedIndex) {
		return nil, newError(ErrorKindProtocol, "data_query.result.audit_id")
	}
	return result, nil
}

func mapTerminalSummary(target Target, observation QueryObservation, value dataquery.TerminalSummary) (*apiv1.TerminalSummary, error) {
	if value.OwnerGroupUID != observation.OwnerGroupUID || value.Sequence == 0 || value.EntryID.Validate() != nil ||
		value.EntryID.PartitionUID != target.PartitionUID || value.EntryID.Position.Index > observation.AppliedIndex ||
		!validTaskState(value.State) || (value.State != queue.StateCompleted && value.State != queue.StateDiscarded) ||
		value.SourcePosition.Validate() != nil || value.SourcePosition.Index > observation.AppliedIndex {
		return nil, newError(ErrorKindProtocol, "data_query.terminal")
	}
	result, err := mapOperationResult(target, observation, value.FirstResult)
	if err != nil || value.FirstResult.EntryID != value.EntryID || value.FirstResult.Generation != value.Generation || value.FirstResult.AppliedPosition != value.SourcePosition {
		return nil, newError(ErrorKindProtocol, "data_query.terminal.result")
	}
	return &apiv1.TerminalSummary{
		OwnerGroupUid: string(value.OwnerGroupUID), Sequence: uint64(value.Sequence), EntryId: entryIDProto(value.EntryID),
		Generation: value.Generation, State: taskStateProto(value.State), SourcePosition: positionProto(value.SourcePosition), FirstResult: result,
	}, nil
}

func mapAuditSummary(target Target, observation QueryObservation, value dataquery.AuditSummary) (*apiv1.AuditSummary, error) {
	if value.ID.OwnerGroupUID != observation.OwnerGroupUID || value.ID.Position.Validate() != nil ||
		value.ID.Position.Index > observation.AppliedIndex || value.Sequence == 0 || value.EntryID.Validate() != nil ||
		value.EntryID.PartitionUID != target.PartitionUID || value.TargetFound && value.EntryID.Position.Index > observation.AppliedIndex ||
		!validTextLength(value.Principal, 1, 256) || !validTextLength(value.Reason, 1, 1024) || !validCommandKind(value.Operation) {
		return nil, newError(ErrorKindProtocol, "data_query.audit")
	}
	if value.TargetFound {
		if !validTaskState(value.BeforeState) || !validTaskState(value.AfterState) {
			return nil, newError(ErrorKindProtocol, "data_query.audit.state")
		}
	} else if value.BeforeState != "" || value.AfterState != "" {
		return nil, newError(ErrorKindProtocol, "data_query.audit.state")
	}
	expectedResultGeneration := value.Generation
	if value.Result.Code == queue.CodeApplied && value.Operation != queue.CmdDiscard {
		if expectedResultGeneration == ^uint64(0) {
			return nil, newError(ErrorKindProtocol, "data_query.audit.generation")
		}
		expectedResultGeneration++
	}
	if value.Result.EntryID != value.EntryID || value.Result.Generation != expectedResultGeneration ||
		value.Result.ActionID == "" || value.Result.AuditID != value.ID || value.Result.AppliedPosition != value.ID.Position {
		return nil, newError(ErrorKindProtocol, "data_query.audit.result")
	}
	resultValue := value.Result
	allowFutureTarget := !value.TargetFound && resultValue.EntryID.Position.Index > observation.AppliedIndex
	if allowFutureTarget {
		resultValue.EntryID = queue.EntryID{}
	}
	result, err := mapOperationResult(target, observation, resultValue)
	if err != nil {
		return nil, newError(ErrorKindProtocol, "data_query.audit.result")
	}
	if allowFutureTarget {
		result.EntryId = entryIDProto(value.Result.EntryID)
	}
	return &apiv1.AuditSummary{
		AuditId:  &apiv1.AuditID{OwnerGroupUid: string(value.ID.OwnerGroupUID), Position: positionProto(value.ID.Position)},
		Sequence: uint64(value.Sequence), Principal: value.Principal, Reason: value.Reason, Operation: string(value.Operation),
		EntryId: entryIDProto(value.EntryID), Generation: value.Generation, BeforeState: taskStateProto(value.BeforeState),
		AfterState: taskStateProto(value.AfterState), TargetFound: value.TargetFound, Result: result,
	}, nil
}

func mapActionSummary(target Target, observation QueryObservation, value dataquery.ActionSummary) (*apiv1.AdminActionSummary, error) {
	if value.OwnerGroupUID != observation.OwnerGroupUID || !validIdentity(string(value.ActionID)) || value.Sequence == 0 ||
		value.AuditID.OwnerGroupUID != observation.OwnerGroupUID || value.AuditID.Position.Validate() != nil ||
		value.AuditID.Position.Index > observation.AppliedIndex || value.AuditSequence == 0 {
		return nil, newError(ErrorKindProtocol, "data_query.action")
	}
	result, err := mapOperationResult(target, observation, value.FirstResult)
	if err != nil || value.FirstResult.ActionID != value.ActionID || value.FirstResult.AuditID != value.AuditID || value.FirstResult.AppliedPosition != value.AuditID.Position {
		return nil, newError(ErrorKindProtocol, "data_query.action.result")
	}
	return &apiv1.AdminActionSummary{
		OwnerGroupUid: string(value.OwnerGroupUID), ActionId: string(value.ActionID), Sequence: uint64(value.Sequence),
		AuditId:       &apiv1.AuditID{OwnerGroupUid: string(value.AuditID.OwnerGroupUID), Position: positionProto(value.AuditID.Position)},
		AuditSequence: uint64(value.AuditSequence), FirstResult: result,
	}, nil
}

func validCommandKind(value queue.CommandKind) bool {
	return value == queue.CmdRedrive || value == queue.CmdForceRedrive || value == queue.CmdDiscard
}

func validTextLength(value string, minBytes, maxBytes int) bool {
	return len(value) >= minBytes && len(value) <= maxBytes && utf8.ValidString(value)
}

func isPagedKind(kind dataquery.Kind) bool {
	return kind == dataquery.KindMessageIDs || kind == dataquery.KindTerminal || kind == dataquery.KindAudit
}

func itemCount(value dataquery.Value, kind dataquery.Kind) int {
	switch kind {
	case dataquery.KindMessageIDs:
		return len(value.Messages)
	case dataquery.KindTerminal:
		return len(value.Terminals)
	case dataquery.KindAudit:
		return len(value.Audits)
	default:
		return 0
	}
}

func mapDataQueryValue(target Target, observation QueryObservation, q dataquery.Query, value dataquery.Value) (proto.Message, error) {
	base := func(outcome dataquery.Outcome) (*apiv1.GetTaskResponse, *apiv1.LookupMessageIDsResponse, *apiv1.ListTerminalResponse, *apiv1.ListAuditResponse, *apiv1.GetAdminActionResponse) {
		return &apiv1.GetTaskResponse{Target: targetProto(target), Observation: queryObservationProto(observation), Outcome: outcomeProto(outcome)},
			&apiv1.LookupMessageIDsResponse{Target: targetProto(target), Observation: queryObservationProto(observation), Outcome: outcomeProto(outcome)},
			&apiv1.ListTerminalResponse{Target: targetProto(target), Observation: queryObservationProto(observation), Outcome: outcomeProto(outcome)},
			&apiv1.ListAuditResponse{Target: targetProto(target), Observation: queryObservationProto(observation), Outcome: outcomeProto(outcome)},
			&apiv1.GetAdminActionResponse{Target: targetProto(target), Observation: queryObservationProto(observation), Outcome: outcomeProto(outcome)}
	}
	task, messages, terminals, audits, action := base(value.Outcome)
	switch q.Kind {
	case dataquery.KindTask:
		if value.Task != nil {
			task.Task = mapTaskSummary(*value.Task)
		}
		return task, nil
	case dataquery.KindMessageIDs:
		if value.Messages != nil {
			messages.Items = make([]*apiv1.TaskSummary, len(value.Messages))
			for i := range value.Messages {
				messages.Items[i] = mapTaskSummary(value.Messages[i])
			}
		}
		messages.Page = queryPageProto(value.Page)
		return messages, nil
	case dataquery.KindTerminal:
		if value.Terminals != nil {
			terminals.Items = make([]*apiv1.TerminalSummary, len(value.Terminals))
			for i := range value.Terminals {
				mapped, err := mapTerminalSummary(target, observation, value.Terminals[i])
				if err != nil {
					return nil, err
				}
				terminals.Items[i] = mapped
			}
		}
		terminals.Page = queryPageProto(value.Page)
		return terminals, nil
	case dataquery.KindAudit:
		if value.Audits != nil {
			audits.Items = make([]*apiv1.AuditSummary, len(value.Audits))
			for i := range value.Audits {
				mapped, err := mapAuditSummary(target, observation, value.Audits[i])
				if err != nil {
					return nil, err
				}
				audits.Items[i] = mapped
			}
		}
		audits.Page = queryPageProto(value.Page)
		return audits, nil
	case dataquery.KindAdminAction:
		if value.Action != nil {
			mapped, err := mapActionSummary(target, observation, *value.Action)
			if err != nil {
				return nil, err
			}
			action.Action = mapped
		}
		return action, nil
	default:
		return nil, newError(ErrorKindInvalidArgument, "data_query.kind")
	}
}

func queryPageProto(value dataquery.Page) *apiv1.QueryPage {
	page := &apiv1.QueryPage{Cursor: append([]byte(nil), value.Cursor...), LastSequence: uint64(value.LastSequence), PrunedThrough: uint64(value.PrunedThrough), HasMore: value.HasMore}
	if value.PrunedAt != (queue.Position{}) {
		page.PrunedAt = positionProto(value.PrunedAt)
	}
	return page
}

func preparePage(response proto.Message, target Target, observation QueryObservation, q dataquery.Query, value dataquery.Value, count int) error {
	if !isPagedKind(q.Kind) {
		return nil
	}
	page := responsePage(response)
	if page == nil {
		return newError(ErrorKindProtocol, "data_query.page")
	}
	hasMore := value.Page.HasMore || count < itemCount(value, q.Kind)
	page.HasMore = hasMore
	page.Cursor = nil
	if hasMore {
		position := dataquery.CursorPosition{}
		switch q.Kind {
		case dataquery.KindMessageIDs:
			position.EntryPosition = value.Messages[count-1].EntryID.Position
		case dataquery.KindTerminal, dataquery.KindAudit:
			position.Sequence = lastSequence(value, q.Kind, count)
		}
		cursorQuery := q.Clone()
		cursorQuery.Cursor = nil
		cursor, err := dataquery.EncodeCursor(queryBinding(target, observation), cursorQuery, position)
		if err != nil {
			return newError(ErrorKindProtocol, "data_query.page.cursor")
		}
		page.Cursor = cursor
	}
	return nil
}

func lastSequence(value dataquery.Value, kind dataquery.Kind, count int) queue.RetentionSequence {
	switch kind {
	case dataquery.KindTerminal:
		return value.Terminals[count-1].Sequence
	case dataquery.KindAudit:
		return value.Audits[count-1].Sequence
	default:
		return value.Page.LastSequence
	}
}

func responsePage(response proto.Message) *apiv1.QueryPage {
	switch value := response.(type) {
	case *apiv1.LookupMessageIDsResponse:
		return value.Page
	case *apiv1.ListTerminalResponse:
		return value.Page
	case *apiv1.ListAuditResponse:
		return value.Page
	default:
		return nil
	}
}

func truncateItems(response proto.Message, count int) {
	switch value := response.(type) {
	case *apiv1.LookupMessageIDsResponse:
		value.Items = value.Items[:count]
	case *apiv1.ListTerminalResponse:
		value.Items = value.Items[:count]
	case *apiv1.ListAuditResponse:
		value.Items = value.Items[:count]
	}
}

func cloneDataQueryResponse(response proto.Message) proto.Message { return proto.Clone(response) }

func budgetResponse(response proto.Message, kind dataquery.Kind, required uint64) (proto.Message, error) {
	result := cloneDataQueryResponse(response)
	switch value := result.(type) {
	case *apiv1.GetTaskResponse:
		value.Task = nil
		value.Outcome = apiv1.QueryOutcome_QUERY_OUTCOME_BUDGET_EXCEEDED
		value.RequiredBytes = required
	case *apiv1.LookupMessageIDsResponse:
		value.Items = nil
		value.Outcome = apiv1.QueryOutcome_QUERY_OUTCOME_BUDGET_EXCEEDED
		value.RequiredBytes = required
		clearPage(value.Page)
	case *apiv1.ListTerminalResponse:
		value.Items = nil
		value.Outcome = apiv1.QueryOutcome_QUERY_OUTCOME_BUDGET_EXCEEDED
		value.RequiredBytes = required
		clearPage(value.Page)
	case *apiv1.ListAuditResponse:
		value.Items = nil
		value.Outcome = apiv1.QueryOutcome_QUERY_OUTCOME_BUDGET_EXCEEDED
		value.RequiredBytes = required
		clearPage(value.Page)
	case *apiv1.GetAdminActionResponse:
		value.Action = nil
		value.Outcome = apiv1.QueryOutcome_QUERY_OUTCOME_BUDGET_EXCEEDED
		value.RequiredBytes = required
	}
	encoded, err := proto.Marshal(result)
	if err != nil || uint64(len(encoded)) > MaxDataQueryResponseBytes {
		return nil, newError(ErrorKindProtocol, "data_query.budget_response")
	}
	return result, nil
}

func clearPage(page *apiv1.QueryPage) {
	if page == nil {
		return
	}
	page.Cursor = nil
	page.HasMore = false
}

func pageIsZero(value dataquery.Page) bool {
	return len(value.Cursor) == 0 && value.LastSequence == 0 && value.PrunedThrough == 0 && value.PrunedAt == (queue.Position{}) && !value.HasMore
}
