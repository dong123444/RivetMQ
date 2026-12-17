package client

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"github.com/dong123444/RivetMQ/internal/apicontract"
	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/queue"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"
)

// Message 是 SDK 的独立消息值，Body/Headers 在边界处深复制。
type Message struct {
	ID, RoutingKey, ContentType, CorrelationID string
	BusinessVersion                            uint64
	Headers                                    []Header
	Body                                       []byte
	ProducedAt, TraceParent, TraceState        string
}

func (m Message) String() string   { return "client.Message{<body redacted>}" }
func (m Message) GoString() string { return m.String() }
func (m Message) MarshalJSON() ([]byte, error) {
	return json.Marshal(struct {
		ID         string `json:"id"`
		RoutingKey string `json:"routing_key,omitempty"`
		Body       string `json:"body"`
	}{m.ID, m.RoutingKey, "<redacted>"})
}

type Producer struct{ client *Client }

func (m Message) clone() Message {
	m.Body = append([]byte(nil), m.Body...)
	m.Headers = append([]Header(nil), m.Headers...)
	return m
}

// Publish 将单条消息发送到指定队列。若队列不存在或不可用，返回错误。
func (p *Producer) Publish(ctx context.Context, queue QueueRef, message Message) (Result, error) {
	items, err := p.PublishBatch(ctx, queue, []Message{message})
	if err != nil {
		return Result{Outcome: OutcomeNotSent}, err
	}
	return items[0].Result, items[0].Err
}

// PublishBatch 将多条消息发送到指定队列。若队列不存在或不可用，返回错误。
func (p *Producer) PublishBatch(ctx context.Context, queue QueueRef, messages []Message) ([]PublishItemResult, error) {
	if p == nil || p.client == nil {
		return notSentResults(len(messages), ErrInvalidArgument), ErrInvalidArgument
	}
	if ctx == nil {
		return notSentResults(len(messages), ErrInvalidArgument), ErrInvalidArgument
	}
	tracer := p.client.config.Tracer
	if tracer == nil {
		tracer = otel.GetTracerProvider().Tracer("github.com/dong123444/RivetMQ/client")
	}
	ctx, span := tracer.Start(ctx, "publish", trace.WithSpanKind(trace.SpanKindProducer))
	defer span.End()
	messages = messagesWithTraceContext(messages, span.SpanContext())
	if err := validateMessages(messages); err != nil {
		results := make([]PublishItemResult, len(messages))
		for i := range results {
			results[i] = PublishItemResult{InputIndex: i, Result: Result{Outcome: OutcomeNotSent}, Err: err}
		}
		return results, err
	}
	return p.publishBatch(ctx, queue, messages)
}

// messagesWithTraceContext 为每条消息复制SDK值后写入当前Producer span的W3C上下文。
// 只传递traceparent/tracestate，不复制baggage，也不改调用方持有的消息或切片。
func messagesWithTraceContext(messages []Message, spanContext trace.SpanContext) []Message {
	if !spanContext.IsValid() || len(messages) == 0 {
		return messages
	}
	carrier := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(trace.ContextWithSpanContext(context.Background(), spanContext), carrier)
	if carrier.Get("traceparent") == "" {
		return messages
	}
	cloned := make([]Message, len(messages))
	for i, message := range messages {
		cloned[i] = message.clone()
		cloned[i].TraceParent = carrier.Get("traceparent")
		cloned[i].TraceState = carrier.Get("tracestate")
	}
	return cloned
}

type publishEnvelope struct {
	wire      *apiv1.MessageEnvelope
	jsonBytes int
}

// splitPublish 将消息分组为按分区索引排序的批次。每个批次的消息都属于同一个分区。
// 若消息无法分组或超过限制，返回错误。
func splitPublish(description QueueDescription, messages []publishEnvelope) ([][]int, error) {
	if err := validateQueueDescription(description); err != nil {
		return nil, err
	}
	buckets := make(map[uint32][]int)
	for i, msg := range messages {
		index := partitionIndex(msg.wire.GetMessageId(), msg.wire.GetRoutingKey(), uint32(len(description.Partitions)))
		if index >= uint32(len(description.Partitions)) {
			return nil, ErrInvalidArgument
		}
		buckets[index] = append(buckets[index], i)
	}
	indices := make([]int, 0, len(buckets))
	for index := range buckets {
		indices = append(indices, int(index))
	}
	sort.Ints(indices)
	var batches [][]int
	routes := make(map[uint32]PartitionRoute, len(description.Partitions))
	for _, route := range description.Partitions {
		routes[route.Index] = route
	}
	for _, index := range indices {
		group := buckets[uint32(index)]
		route := routes[uint32(index)]
		target := targetProto(QueueTarget{ClusterUID: description.ClusterUID, QueueUID: description.QueueUID, PartitionUID: route.PartitionUID, PlacementEpoch: route.PlacementEpoch})
		jsonBudget, err := logcodec.PublishBatchEnvelopeBudget(queue.QueueUID(description.QueueUID), queue.PartitionUID(route.PartitionUID))
		if err != nil {
			return nil, ErrInvalidArgument
		}
		var current []int
		var jsonBytes, wireBytes int
		for _, inputIndex := range group {
			message := messages[inputIndex]
			itemBytes := proto.Size(&apiv1.PublishBatchRequest{Items: []*apiv1.PublishRequest{{Target: target, Envelope: message.wire}}})
			if message.jsonBytes > jsonBudget || itemBytes > apicontract.MaxInternalCommandBytes {
				return nil, ErrInvalidArgument
			}
			// 每条 protobuf 项独立计入长度。JSON 数组的项之间还需一个逗号。
			if len(current) > 0 && (len(current) == apicontract.MaxBatchMessages || jsonBytes+1+message.jsonBytes > jsonBudget || wireBytes+itemBytes > apicontract.MaxInternalCommandBytes) {
				batches = append(batches, current)
				current = nil
				jsonBytes, wireBytes = 0, 0
			}
			if len(current) > 0 {
				jsonBytes++
			}
			current = append(current, inputIndex)
			jsonBytes += message.jsonBytes
			wireBytes += itemBytes
		}
		if len(current) > 0 {
			batches = append(batches, current)
		}
	}
	return batches, nil
}

func (p *Producer) publishBatch(ctx context.Context, ref QueueRef, messages []Message) ([]PublishItemResult, error) {
	if p == nil || p.client == nil {
		return notSentResults(len(messages), ErrInvalidArgument), ErrInvalidArgument
	}
	if err := validateMessages(messages); err != nil {
		return notSentResults(len(messages), err), err
	}
	if ref.UID == "" && ref.Name == "" {
		return notSentResults(len(messages), ErrInvalidArgument), ErrInvalidArgument
	}
	envelopes := make([]publishEnvelope, len(messages))
	for i, message := range messages {
		normalized, err := normalizeMessage(message)
		if err != nil {
			return notSentResults(len(messages), err), err
		}
		envelopes[i] = normalized
	}
	description, err := p.client.queueDescription(ctx, ref)
	if err != nil {
		return notSentResults(len(messages), err), err
	}
	results := make([]PublishItemResult, len(messages))
	for i := range results {
		results[i] = PublishItemResult{InputIndex: i, Result: Result{Outcome: OutcomeNotSent}}
	}
	originals := make([]int, len(messages))
	for i := range originals {
		originals[i] = i
	}
	for attempt := 0; attempt < 2 && len(originals) > 0; attempt++ {
		passMessages := make([]publishEnvelope, len(originals))
		for i, original := range originals {
			passMessages[i] = envelopes[original]
		}
		passBatches, splitErr := splitPublish(description, passMessages)
		if splitErr != nil {
			if attempt == 0 {
				return notSentResults(len(messages), splitErr), splitErr
			}
			for _, i := range originals {
				results[i] = PublishItemResult{InputIndex: i, Result: Result{Outcome: OutcomeNotSent}, Err: ErrInvalidArgument}
			}
			break
		}
		partitionByIndex := make(map[uint32]PartitionRoute, len(description.Partitions))
		for _, route := range description.Partitions {
			partitionByIndex[route.Index] = route
		}
		var retry []int
		for _, localIndices := range passBatches {
			if len(localIndices) == 0 {
				continue
			}
			first := passMessages[localIndices[0]].wire
			index := partitionIndex(first.GetMessageId(), first.GetRoutingKey(), uint32(len(description.Partitions)))
			route, ok := partitionByIndex[index]
			if !ok {
				for _, local := range localIndices {
					original := originals[local]
					results[original] = PublishItemResult{InputIndex: original, Result: Result{Outcome: OutcomeNotSent}, Err: ErrInvalidArgument}
				}
				continue
			}
			originalIndices := make([]int, len(localIndices))
			for j, local := range localIndices {
				originalIndices[j] = originals[local]
			}
			target := QueueTarget{ClusterUID: description.ClusterUID, QueueUID: description.QueueUID, PartitionUID: route.PartitionUID, PlacementEpoch: route.PlacementEpoch}
			if !route.Ready {
				for _, original := range originalIndices {
					results[original] = PublishItemResult{InputIndex: original, Result: Result{Outcome: OutcomeKnownRejected, Target: target}, Err: ErrNotLeader}
					if attempt == 0 {
						retry = append(retry, original)
					}
				}
				continue
			}
			request := &apiv1.PublishBatchRequest{Items: make([]*apiv1.PublishRequest, len(localIndices))}
			for j, local := range localIndices {
				request.Items[j] = &apiv1.PublishRequest{Target: targetProto(target), Envelope: passMessages[local].wire}
			}
			response, started, callErr := p.client.callPublishBatch(ctx, route.LeaderEndpoint, request)
			if callErr != nil || !started || response == nil || len(response.GetResults()) != len(localIndices) {
				outcome := OutcomeUnknown
				if !started {
					outcome = OutcomeNotSent
				}
				e := &OutcomeError{Outcome: outcome}
				// 仅保留固定阶段和状态码，底层错误文本可能包含凭据或内部端点。
				stage := "response"
				if callErr != nil {
					stage = "rpc"
				}
				if !started {
					stage = "call_begin"
				}
				diagnostic := fmt.Errorf("publish stage=%s code=%s: %w", stage, queryDiagnosticCode(callErr), e)
				for _, original := range originalIndices {
					results[original] = PublishItemResult{InputIndex: original, Result: Result{Outcome: outcome, Target: target}, Err: diagnostic}
				}
				continue
			}
			for j, op := range response.GetResults() {
				original := originalIndices[j]
				item := resultFromOperation(target, op)
				// 未接纳的 NOT_LEADER 只能包含目标和错误码，不能同时声称已经应用。
				if item.Code == apiv1.ResultCode_RESULT_CODE_NOT_LEADER && !proto.Equal(op, &apiv1.OperationResult{Code: item.Code, Target: op.GetTarget()}) {
					item = Result{Outcome: OutcomeUnknown, Target: target}
				}
				if item.Outcome == OutcomeKnownApplied && item.Entry.Position != item.Position {
					item = Result{Outcome: OutcomeUnknown, Code: item.Code, Target: target}
				}
				results[original] = PublishItemResult{InputIndex: original, Result: item, Err: resultError(item)}
				if attempt == 0 && item.Outcome == OutcomeKnownRejected && item.Code == apiv1.ResultCode_RESULT_CODE_NOT_LEADER {
					retry = append(retry, original)
				}
			}
		}
		if attempt == 0 && len(retry) > 0 {
			refreshed, refreshErr := p.client.refreshQueue(ctx, QueueRef{UID: description.QueueUID})
			if refreshErr == nil {
				description = refreshed
				originals = retry
				continue
			}
		}
		break
	}
	return results, nil
}

// validateMessages 验证消息切片是否为空、是否超过客户端限制，以及每条消息的 ID 和 Body 是否符合要求。
func validateMessages(messages []Message) error {
	if len(messages) < 1 {
		return errors.New("empty publish batch")
	}
	if len(messages) > 1024 {
		return errors.New("publish input exceeds client bound")
	}
	for _, message := range messages {
		if message.ID == "" {
			return errors.New("empty message id")
		}
		if len(message.Body) > 256*1024 {
			return errors.New("message exceeds local bound")
		}
	}
	return nil
}

// partitionIndex 计算给定消息 ID 和路由键的分区索引。若计算失败，返回 ^uint32(0)。
func partitionIndex(messageID, routingKey string, count uint32) uint32 {
	index, err := apicontract.PartitionIndex(messageID, routingKey, count)
	if err != nil {
		return ^uint32(0)
	}
	return index
}

// normalizeMessage 将消息转换为可发送的规范化格式。若消息不合法，返回错误。
func normalizeMessage(message Message) (publishEnvelope, error) {
	headers := make([]*apiv1.Header, len(message.Headers))
	for i, h := range message.Headers {
		headers[i] = &apiv1.Header{Key: h.Key, Value: h.Value}
	}
	wire := &apiv1.MessageEnvelope{MessageId: message.ID, RoutingKey: message.RoutingKey, ContentType: message.ContentType, CorrelationId: message.CorrelationID, BusinessVersion: message.BusinessVersion, Headers: headers, Body: message.Body, ProducedAt: message.ProducedAt, TraceParent: message.TraceParent, TraceState: message.TraceState}
	value, err := apicontract.NormalizeEnvelope(wire, 256<<10)
	if err != nil {
		return publishEnvelope{}, ErrInvalidArgument
	}
	normalized := value.Envelope()
	jsonBytes, err := logcodec.PublishEnvelopeJSONSize(normalized)
	if err != nil {
		return publishEnvelope{}, ErrInvalidArgument
	}
	metadata := normalized.Metadata
	canonical := &apiv1.MessageEnvelope{MessageId: metadata.MessageID, RoutingKey: metadata.RoutingKey, ContentType: metadata.ContentType, CorrelationId: metadata.CorrelationID, BusinessVersion: metadata.BusinessVersion, ProducedAt: metadata.ProducedAt, TraceParent: metadata.TraceParent, TraceState: metadata.TraceState, Body: normalized.Body}
	canonical.Headers = make([]*apiv1.Header, len(metadata.Headers))
	for i, h := range metadata.Headers {
		canonical.Headers[i] = &apiv1.Header{Key: h.Key, Value: h.Value}
	}
	return publishEnvelope{wire: canonical, jsonBytes: jsonBytes}, nil
}

func notSentResults(count int, err error) []PublishItemResult {
	results := make([]PublishItemResult, count)
	for i := range results {
		results[i] = PublishItemResult{InputIndex: i, Result: Result{Outcome: OutcomeNotSent}, Err: err}
	}
	return results
}

func targetProto(target QueueTarget) *apiv1.QueueTarget {
	return &apiv1.QueueTarget{ClusterUid: target.ClusterUID, QueueUid: target.QueueUID, PartitionUid: target.PartitionUID, PlacementEpoch: target.PlacementEpoch}
}

func resultFromOperation(target QueueTarget, result *apiv1.OperationResult) Result {
	if result == nil || !sameTarget(targetFromProto(result.GetTarget()), target) {
		return Result{Outcome: OutcomeUnknown, Target: target}
	}
	expected := apicontract.Target{
		ClusterUID:     meta.ClusterUID(target.ClusterUID),
		QueueUID:       queue.QueueUID(target.QueueUID),
		PartitionUID:   queue.PartitionUID(target.PartitionUID),
		PlacementEpoch: target.PlacementEpoch,
	}
	validated, err := apicontract.NormalizeOperationResult(expected, result)
	if err != nil {
		return Result{Outcome: OutcomeUnknown, Target: target}
	}
	result = validated
	out := Result{Outcome: OutcomeKnownRejected, Code: result.GetCode(), Target: target}
	switch result.GetCode() {
	case apiv1.ResultCode_RESULT_CODE_APPLIED, apiv1.ResultCode_RESULT_CODE_ALREADY_APPLIED:
		position := result.GetAppliedPosition()
		entry := result.GetEntryId()
		if position == nil || entry == nil || entry.GetPosition() == nil || entry.GetPartitionUid() != target.PartitionUID {
			out.Outcome = OutcomeUnknown
			return out
		}
		out.Outcome = OutcomeKnownApplied
		out.Position = Position{Index: position.GetIndex(), Ordinal: position.GetOrdinal()}
		out.Entry = EntryID{PartitionUID: entry.GetPartitionUid(), Position: Position{Index: entry.GetPosition().GetIndex(), Ordinal: entry.GetPosition().GetOrdinal()}}
		out.Generation = result.GetGeneration()
		out.LeaseRevision = result.GetLeaseRevision()
	case apiv1.ResultCode_RESULT_CODE_OUTCOME_UNKNOWN, apiv1.ResultCode_RESULT_CODE_UNSPECIFIED:
		out.Outcome = OutcomeUnknown
	}
	return out
}

func targetFromProto(target *apiv1.QueueTarget) QueueTarget {
	if target == nil {
		return QueueTarget{}
	}
	return QueueTarget{ClusterUID: target.GetClusterUid(), QueueUID: target.GetQueueUid(), PartitionUID: target.GetPartitionUid(), PlacementEpoch: target.GetPlacementEpoch()}
}

func sameTarget(a, b QueueTarget) bool { return a == b }

var ErrNotLeader = errors.New("partition leader rejected request")
