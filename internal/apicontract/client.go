package apicontract

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/queue"
)

// Target 固定请求所属的集群、队列、分区与 placement epoch。
type Target struct {
	ClusterUID     meta.ClusterUID
	QueueUID       queue.QueueUID
	PartitionUID   queue.PartitionUID
	PlacementEpoch uint64
}

// PublishRequest 保存已规范化的目标与信封。
type PublishRequest struct {
	target   Target
	envelope Envelope
}

// ClaimRequest 保存已验证的领取参数。
type ClaimRequest struct {
	target           Target
	maxMessages      uint32
	waitTimeout      time.Duration
	maxResponseBytes uint32
}

// SettlementKind 标识 ACK、续租或 NACK。
type SettlementKind uint8

const (
	SettlementACK SettlementKind = iota + 1
	SettlementRenew
	SettlementNACKRetryable
	SettlementNACKPermanent
)

// Settlement 保存 settlement 请求；原始令牌仅在私有字段中保留。
type Settlement struct {
	target           Target
	entryID          queue.EntryID
	generation       uint64
	rawToken         []byte
	expectedRevision uint64
	kind             SettlementKind
	reason           string
}

// validateTarget 校验显式目标身份。
func validateTarget(wire *apiv1.QueueTarget) (Target, error) {
	if wire == nil {
		return Target{}, newError(ErrorKindInvalidArgument, "target")
	}
	if err := rejectUnknown(wire); err != nil {
		return Target{}, err
	}
	for _, field := range []struct {
		name  string
		value string
	}{
		{"target.cluster_uid", wire.GetClusterUid()},
		{"target.queue_uid", wire.GetQueueUid()},
		{"target.partition_uid", wire.GetPartitionUid()},
	} {
		if !validIdentity(field.value) {
			return Target{}, newError(ErrorKindInvalidArgument, field.name)
		}
	}
	if wire.GetPlacementEpoch() == 0 {
		return Target{}, newError(ErrorKindInvalidArgument, "target.placement_epoch")
	}
	return Target{
		ClusterUID:     meta.ClusterUID(wire.GetClusterUid()),
		QueueUID:       queue.QueueUID(wire.GetQueueUid()),
		PartitionUID:   queue.PartitionUID(wire.GetPartitionUid()),
		PlacementEpoch: wire.GetPlacementEpoch(),
	}, nil
}

// NormalizeQueueTarget 校验并复制显式公共队列目标。
func NormalizeQueueTarget(wire *apiv1.QueueTarget) (Target, error) {
	return validateTarget(wire)
}

func validIdentity(value string) bool {
	if len(value) == 0 || len(value) > 128 || !utf8.ValidString(value) || strings.TrimSpace(value) != value {
		return false
	}
	for _, r := range value {
		if unicode.IsControl(r) {
			return false
		}
	}
	return true
}

// targetProto 将目标转换为独立 protobuf 值。
func targetProto(target Target) *apiv1.QueueTarget {
	return &apiv1.QueueTarget{
		ClusterUid:     string(target.ClusterUID),
		QueueUid:       string(target.QueueUID),
		PartitionUid:   string(target.PartitionUID),
		PlacementEpoch: target.PlacementEpoch,
	}
}

func NormalizePublish(wire *apiv1.PublishRequest, maxMessageBytes uint32) (PublishRequest, error) {
	if wire == nil {
		return PublishRequest{}, newError(ErrorKindInvalidArgument, "publish")
	}
	if err := rejectUnknown(wire); err != nil {
		return PublishRequest{}, err
	}
	target, err := validateTarget(wire.GetTarget())
	if err != nil {
		return PublishRequest{}, err
	}
	envelope, err := NormalizeEnvelope(wire.GetEnvelope(), maxMessageBytes)
	if err != nil {
		return PublishRequest{}, err
	}
	return PublishRequest{target: target, envelope: envelope}, nil
}
func NormalizePublishBatch(wire *apiv1.PublishBatchRequest, maxMessageBytes uint32) ([]PublishRequest, error) {
	if wire == nil {
		return nil, newError(ErrorKindInvalidArgument, "publish_batch")
	}
	if err := rejectUnknown(wire); err != nil {
		return nil, err
	}
	items := wire.GetItems()
	if len(items) < 1 || len(items) > MaxBatchMessages {
		return nil, newError(ErrorKindInvalidArgument, "publish_batch.items")
	}
	result := make([]PublishRequest, 0, len(items))
	var first Target
	for i, item := range items {
		request, err := NormalizePublish(item, maxMessageBytes)
		if err != nil {
			return nil, err
		}
		if i == 0 {
			first = request.target
		} else if request.target != first {
			return nil, newError(ErrorKindInvalidArgument, "publish_batch.target")
		}
		result = append(result, request)
	}
	return result, nil
}
func NormalizeClaim(wire *apiv1.ClaimRequest) (ClaimRequest, error) {
	if wire == nil {
		return ClaimRequest{}, newError(ErrorKindInvalidArgument, "claim")
	}
	if err := rejectUnknown(wire); err != nil {
		return ClaimRequest{}, err
	}
	target, err := validateTarget(wire.GetTarget())
	if err != nil {
		return ClaimRequest{}, err
	}
	if wire.GetMaxMessages() < 1 || wire.GetMaxMessages() > MaxBatchMessages {
		return ClaimRequest{}, newError(ErrorKindInvalidArgument, "claim.max_messages")
	}
	if wire.GetWaitTimeoutMs() > 30_000 {
		return ClaimRequest{}, newError(ErrorKindInvalidArgument, "claim.wait_timeout_ms")
	}
	maxResponseBytes := wire.GetMaxResponseBytes()
	if maxResponseBytes < 1 || maxResponseBytes > MaxClaimResponseBytes {
		return ClaimRequest{}, newError(ErrorKindInvalidArgument, "claim.max_response_bytes")
	}
	return ClaimRequest{
		target: target, maxMessages: wire.GetMaxMessages(),
		waitTimeout:      time.Duration(wire.GetWaitTimeoutMs()) * time.Millisecond,
		maxResponseBytes: maxResponseBytes,
	}, nil
}
func NormalizeACK(wire *apiv1.ACKRequest) (Settlement, error) {
	if wire == nil {
		return Settlement{}, newError(ErrorKindInvalidArgument, "ack")
	}
	if err := rejectUnknown(wire); err != nil {
		return Settlement{}, err
	}
	target, err := validateTarget(wire.GetTarget())
	if err != nil {
		return Settlement{}, err
	}
	return normalizeSettlement(target, wire.GetEntryId(), wire.GetGeneration(), wire.GetRawToken(), 0, SettlementACK, "")
}
func NormalizeRenew(wire *apiv1.RenewRequest) (Settlement, error) {
	if wire == nil {
		return Settlement{}, newError(ErrorKindInvalidArgument, "renew")
	}
	if err := rejectUnknown(wire); err != nil {
		return Settlement{}, err
	}
	target, err := validateTarget(wire.GetTarget())
	if err != nil {
		return Settlement{}, err
	}
	return normalizeSettlement(target, wire.GetEntryId(), wire.GetGeneration(), wire.GetRawToken(), wire.GetExpectedRevision(), SettlementRenew, "")
}
func NormalizeNACK(wire *apiv1.NACKRequest) (Settlement, error) {
	if wire == nil {
		return Settlement{}, newError(ErrorKindInvalidArgument, "nack")
	}
	if err := rejectUnknown(wire); err != nil {
		return Settlement{}, err
	}
	target, err := validateTarget(wire.GetTarget())
	if err != nil {
		return Settlement{}, err
	}
	var kind SettlementKind
	switch wire.GetDisposition() {
	case apiv1.Disposition_DISPOSITION_RETRYABLE:
		kind = SettlementNACKRetryable
	case apiv1.Disposition_DISPOSITION_PERMANENT:
		kind = SettlementNACKPermanent
	default:
		return Settlement{}, newError(ErrorKindInvalidArgument, "nack.disposition")
	}
	return normalizeSettlement(target, wire.GetEntryId(), wire.GetGeneration(), wire.GetRawToken(), wire.GetExpectedRevision(), kind, wire.GetReason())
}
func NormalizeACKBatch(wire *apiv1.ACKBatchRequest) ([]Settlement, error) {
	if wire == nil {
		return nil, newError(ErrorKindInvalidArgument, "ack_batch")
	}
	if err := rejectUnknown(wire); err != nil {
		return nil, err
	}
	items := wire.GetItems()
	if len(items) < 1 || len(items) > MaxBatchMessages {
		return nil, newError(ErrorKindInvalidArgument, "ack_batch.items")
	}
	result := make([]Settlement, 0, len(items))
	var first Target
	for i, item := range items {
		settlement, err := NormalizeACK(item)
		if err != nil {
			return nil, err
		}
		if i == 0 {
			first = settlement.target
		} else if settlement.target != first {
			return nil, newError(ErrorKindInvalidArgument, "ack_batch.target")
		}
		result = append(result, settlement)
	}
	return result, nil
}
func NormalizeRenewBatch(wire *apiv1.RenewBatchRequest) ([]Settlement, error) {
	if wire == nil {
		return nil, newError(ErrorKindInvalidArgument, "renew_batch")
	}
	if err := rejectUnknown(wire); err != nil {
		return nil, err
	}
	items := wire.GetItems()
	if len(items) < 1 || len(items) > MaxBatchMessages {
		return nil, newError(ErrorKindInvalidArgument, "renew_batch.items")
	}
	result := make([]Settlement, 0, len(items))
	var first Target
	for i, item := range items {
		settlement, err := NormalizeRenew(item)
		if err != nil {
			return nil, err
		}
		if i == 0 {
			first = settlement.target
		} else if settlement.target != first {
			return nil, newError(ErrorKindInvalidArgument, "renew_batch.target")
		}
		result = append(result, settlement)
	}
	return result, nil
}
func NormalizeNACKBatch(wire *apiv1.NACKBatchRequest) ([]Settlement, error) {
	if wire == nil {
		return nil, newError(ErrorKindInvalidArgument, "nack_batch")
	}
	if err := rejectUnknown(wire); err != nil {
		return nil, err
	}
	items := wire.GetItems()
	if len(items) < 1 || len(items) > MaxBatchMessages {
		return nil, newError(ErrorKindInvalidArgument, "nack_batch.items")
	}
	result := make([]Settlement, 0, len(items))
	var first Target
	for i, item := range items {
		settlement, err := NormalizeNACK(item)
		if err != nil {
			return nil, err
		}
		if i == 0 {
			first = settlement.target
		} else if settlement.target != first {
			return nil, newError(ErrorKindInvalidArgument, "nack_batch.target")
		}
		result = append(result, settlement)
	}
	return result, nil
}

func normalizeSettlement(target Target, wireID *apiv1.EntryID, generation uint64, token []byte, revision uint64, kind SettlementKind, reason string) (Settlement, error) {
	if wireID == nil || wireID.GetPosition() == nil || wireID.GetPartitionUid() != string(target.PartitionUID) {
		return Settlement{}, newError(ErrorKindInvalidArgument, "settlement.entry_id")
	}
	entryID := queue.EntryID{
		PartitionUID: queue.PartitionUID(wireID.GetPartitionUid()),
		Position:     queue.Position{Index: wireID.GetPosition().GetIndex(), Ordinal: wireID.GetPosition().GetOrdinal()},
	}
	if err := entryID.Validate(); err != nil {
		return Settlement{}, newError(ErrorKindInvalidArgument, "settlement.entry_id")
	}
	if len(token) != 32 {
		return Settlement{}, newError(ErrorKindInvalidArgument, "settlement.raw_token")
	}
	if kind != SettlementACK && revision == 0 {
		return Settlement{}, newError(ErrorKindInvalidArgument, "settlement.expected_revision")
	}
	if len(reason) > 1<<10 || !utf8.ValidString(reason) {
		return Settlement{}, newError(ErrorKindInvalidArgument, "settlement.reason")
	}
	return Settlement{
		target: target, entryID: entryID, generation: generation,
		rawToken: append([]byte(nil), token...), expectedRevision: revision,
		kind: kind, reason: reason,
	}, nil
}

func (p PublishRequest) Target() Target     { return p.target }
func (p PublishRequest) Envelope() Envelope { return p.envelope.clone() }
func (p PublishRequest) String() string     { return "PublishRequest{[REDACTED]}" }
func (p PublishRequest) GoString() string   { return p.String() }
func (p PublishRequest) MarshalJSON() ([]byte, error) {
	return json.Marshal(struct {
		Redacted bool `json:"redacted"`
	}{true})
}

func (c ClaimRequest) Target() Target             { return c.target }
func (c ClaimRequest) MaxMessages() uint32        { return c.maxMessages }
func (c ClaimRequest) WaitTimeout() time.Duration { return c.waitTimeout }
func (c ClaimRequest) MaxResponseBytes() uint32   { return c.maxResponseBytes }

func (s Settlement) Target() Target           { return s.target }
func (s Settlement) EntryID() queue.EntryID   { return s.entryID }
func (s Settlement) Generation() uint64       { return s.generation }
func (s Settlement) Token() []byte            { return append([]byte(nil), s.rawToken...) }
func (s Settlement) ExpectedRevision() uint64 { return s.expectedRevision }
func (s Settlement) Kind() SettlementKind     { return s.kind }
func (s Settlement) Reason() string           { return s.reason }
func (s Settlement) String() string           { return "Settlement{token=[REDACTED], reason=[REDACTED]}" }
func (s Settlement) GoString() string         { return s.String() }
func (s Settlement) MarshalJSON() ([]byte, error) {
	return json.Marshal(struct {
		Redacted bool `json:"redacted"`
	}{true})
}

func (e Envelope) clone() Envelope {
	e.headers = append(e.headers[:0:0], e.headers...)
	e.body = append([]byte(nil), e.body...)
	return e
}

func (t Target) String() string {
	return fmt.Sprintf("Target{%s/%s/%s@%d}", t.ClusterUID, t.QueueUID, t.PartitionUID, t.PlacementEpoch)
}
