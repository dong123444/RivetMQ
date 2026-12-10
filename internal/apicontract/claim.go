package apicontract

import (
	"encoding/json"
	"time"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"github.com/dong123444/RivetMQ/internal/queue"
)

// ClaimItemShape 描述成功 Claim 响应中单个投递的 wire 字段长度与数值。
type ClaimItemShape struct {
	EntryID       queue.EntryID
	Metadata      queue.EnvelopeMetadata
	BodyBytes     uint64
	Generation    uint64
	DeliveryCount uint32
	LeaseDuration time.Duration
}

// ClaimDelivery 持有单个投递的内部结果、信封与原始租约令牌。
type ClaimDelivery struct {
	result   queue.Result
	envelope queue.MessageEnvelope
	rawToken []byte
}

// ClaimOutcome 保存一批领取的整体结果及成功投递。
type ClaimOutcome struct {
	Empty         bool
	RequiredBytes uint32
	Result        queue.Result
	Deliveries    []ClaimDelivery
}

// NewClaimDelivery 创建独立副本；原始租约令牌必须为固定 32 字节。
func NewClaimDelivery(result queue.Result, envelope queue.MessageEnvelope, rawToken []byte) (ClaimDelivery, error) {
	if !validClaimDeliveryResult(result) || len(rawToken) != 32 {
		return ClaimDelivery{}, newError(ErrorKindInvalidArgument, "claim.delivery")
	}
	validatedEnvelope, err := normalizeClaimEnvelope(envelope)
	if err != nil {
		return ClaimDelivery{}, err
	}
	return ClaimDelivery{
		result: result, envelope: validatedEnvelope, rawToken: append([]byte(nil), rawToken...),
	}, nil
}

func validClaimDeliveryResult(result queue.Result) bool {
	if result.Code != queue.CodeApplied || result.EntryID.Validate() != nil || result.AppliedPosition.Validate() != nil ||
		result.EntryID.Position.Index >= result.AppliedPosition.Index || result.AppliedPosition.Ordinal >= MaxBatchMessages ||
		result.DeliveryCount == 0 || result.LeaseRevision != 1 || !validClaimLeaseDuration(result.LeaseDuration) ||
		result.RetryDelay != 0 || result.ActionID != "" ||
		result.AuditID != (queue.AuditID{}) {
		return false
	}
	return true
}

func validClaimLeaseDuration(duration time.Duration) bool {
	return duration >= 5*time.Second && duration <= time.Hour
}

func normalizeClaimEnvelope(envelope queue.MessageEnvelope) (queue.MessageEnvelope, error) {
	size, err := queue.EnvelopeEncodedSize(envelope)
	if err != nil || size > MaxClaimResponseBytes {
		return queue.MessageEnvelope{}, newError(ErrorKindProtocol, "claim.envelope")
	}
	metadata, err := normalizeClaimMetadata(envelope.Metadata)
	if err != nil {
		return queue.MessageEnvelope{}, err
	}
	result := queue.MessageEnvelope{Metadata: metadata}
	result.Body = append([]byte(nil), envelope.Body...)
	return result, nil
}

func normalizeClaimMetadata(metadata queue.EnvelopeMetadata) (queue.EnvelopeMetadata, error) {
	wire := claimEnvelopeProto(queue.MessageEnvelope{Metadata: metadata}, nil)
	validated, err := NormalizeEnvelope(wire, MaxClaimResponseBytes)
	if err != nil {
		return queue.EnvelopeMetadata{}, newError(ErrorKindProtocol, "claim.envelope")
	}
	return validated.Envelope().Metadata, nil
}

func claimEnvelopeProto(envelope queue.MessageEnvelope, body []byte) *apiv1.MessageEnvelope {
	metadata := envelope.Metadata
	headers := make([]*apiv1.Header, len(metadata.Headers))
	for i, header := range metadata.Headers {
		headers[i] = &apiv1.Header{Key: header.Key, Value: header.Value}
	}
	return &apiv1.MessageEnvelope{
		MessageId: metadata.MessageID, RoutingKey: metadata.RoutingKey, ContentType: metadata.ContentType,
		CorrelationId: metadata.CorrelationID, BusinessVersion: metadata.BusinessVersion,
		Headers: headers, Body: body, ProducedAt: metadata.ProducedAt,
		TraceParent: metadata.TraceParent, TraceState: metadata.TraceState,
	}
}

// Result 返回投递裁决的独立值。
func (d ClaimDelivery) Result() queue.Result { return d.result }

// Envelope 返回深复制的信封。
func (d ClaimDelivery) Envelope() queue.MessageEnvelope { return d.envelope.Clone() }

// RawToken 返回原始令牌的独立副本。
func (d ClaimDelivery) RawToken() []byte { return append([]byte(nil), d.rawToken...) }

// Clone 深复制投递中的敏感切片。
func (d ClaimDelivery) Clone() ClaimDelivery {
	return ClaimDelivery{result: d.result, envelope: d.envelope.Clone(), rawToken: append([]byte(nil), d.rawToken...)}
}

// Clone 深复制所有投递。
func (o ClaimOutcome) Clone() ClaimOutcome {
	o.Deliveries = append([]ClaimDelivery(nil), o.Deliveries...)
	for i := range o.Deliveries {
		o.Deliveries[i] = o.Deliveries[i].Clone()
	}
	return o
}

func (ClaimDelivery) String() string     { return "ClaimDelivery{[REDACTED]}" }
func (d ClaimDelivery) GoString() string { return d.String() }
func (ClaimDelivery) MarshalJSON() ([]byte, error) {
	return json.Marshal(struct {
		Redacted bool `json:"redacted"`
	}{Redacted: true})
}

func (ClaimOutcome) String() string     { return "ClaimOutcome{[REDACTED]}" }
func (o ClaimOutcome) GoString() string { return o.String() }
func (ClaimOutcome) MarshalJSON() ([]byte, error) {
	return json.Marshal(struct {
		Redacted bool `json:"redacted"`
	}{Redacted: true})
}

func (ClaimItemShape) String() string     { return "ClaimItemShape{[REDACTED]}" }
func (s ClaimItemShape) GoString() string { return s.String() }
func (ClaimItemShape) MarshalJSON() ([]byte, error) {
	return json.Marshal(struct {
		Redacted bool `json:"redacted"`
	}{Redacted: true})
}
