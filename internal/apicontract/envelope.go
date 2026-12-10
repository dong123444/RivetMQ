package apicontract

import (
	"encoding/json"
	"sort"
	"strings"
	"time"
	"unicode/utf8"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	raftcmdv1 "github.com/dong123444/RivetMQ/api/rivetmq/raftcmd/v1"
	"github.com/dong123444/RivetMQ/internal/queue"
	"google.golang.org/protobuf/proto"
)

// Envelope 是经过边界校验的消息信封；字段私有，避免调用者别名修改。
type Envelope struct {
	messageID       string
	routingKey      string
	contentType     string
	correlationID   string
	businessVersion uint64
	headers         []queue.Header
	body            []byte
	producedAt      string
	traceParent     string
	traceState      string
}

// NormalizeEnvelope 校验并深复制公共信封，生成内部规范编码投影。
func NormalizeEnvelope(wire *apiv1.MessageEnvelope, maxBytes uint32) (Envelope, error) {
	if wire == nil {
		return Envelope{}, envelopeError("envelope")
	}
	if err := rejectUnknown(wire); err != nil {
		return Envelope{}, err
	}
	if maxBytes == 0 {
		return Envelope{}, envelopeError("max_message_bytes")
	}
	for _, field := range []struct {
		name string
		text string
		min  int
		max  int
	}{
		{"message_id", wire.GetMessageId(), 1, 128},
		{"routing_key", wire.GetRoutingKey(), 0, 256},
		{"content_type", wire.GetContentType(), 0, 128},
		{"correlation_id", wire.GetCorrelationId(), 0, 128},
	} {
		if !utf8.ValidString(field.text) || len(field.text) < field.min || len(field.text) > field.max {
			return Envelope{}, envelopeError("envelope." + field.name)
		}
	}
	if len(wire.GetHeaders()) > 64 {
		return Envelope{}, envelopeError("envelope.headers")
	}
	headers := make([]queue.Header, 0, len(wire.GetHeaders()))
	var headerBytes uint64
	for _, header := range wire.GetHeaders() {
		if header == nil {
			return Envelope{}, envelopeError("envelope.headers")
		}
		key, value := header.GetKey(), header.GetValue()
		if !validHeaderKey(key) || !utf8.ValidString(value) || len(value) > 4<<10 {
			return Envelope{}, envelopeError("envelope.headers")
		}
		headerBytes += uint64(len(key) + len(value))
		headers = append(headers, queue.Header{Key: key, Value: value})
	}
	sort.Slice(headers, func(i, j int) bool { return headers[i].Key < headers[j].Key })
	if headerBytes > 16<<10 {
		return Envelope{}, envelopeError("envelope.headers")
	}
	for i := 1; i < len(headers); i++ {
		if headers[i-1].Key == headers[i].Key {
			return Envelope{}, envelopeError("envelope.headers")
		}
	}
	producedAt, err := normalizeProducedAt(wire.GetProducedAt())
	if err != nil {
		return Envelope{}, err
	}
	traceParent, traceState := wire.GetTraceParent(), wire.GetTraceState()
	if traceParent != "" && !validTraceParent(traceParent) {
		return Envelope{}, envelopeError("envelope.trace_parent")
	}
	if traceState != "" {
		if traceParent == "" || !validTraceState(traceState) {
			return Envelope{}, envelopeError("envelope.trace_state")
		}
	}
	result := Envelope{
		messageID:       wire.GetMessageId(),
		routingKey:      wire.GetRoutingKey(),
		contentType:     wire.GetContentType(),
		correlationID:   wire.GetCorrelationId(),
		businessVersion: wire.GetBusinessVersion(),
		headers:         headers,
		producedAt:      producedAt,
		traceParent:     traceParent,
		traceState:      traceState,
	}
	encoded := envelopeProto(result, wire.GetBody())
	required := uint64(proto.Size(encoded))
	if required > uint64(maxBytes) {
		return Envelope{}, envelopeBudgetError("envelope", required, uint64(maxBytes))
	}
	result.body = append([]byte(nil), wire.GetBody()...)
	return result, nil
}

// Envelope 返回独立的内部值副本。
func (e Envelope) Envelope() queue.MessageEnvelope {
	headers := make([]queue.Header, len(e.headers))
	copy(headers, e.headers)
	return queue.MessageEnvelope{
		Metadata: queue.EnvelopeMetadata{
			MessageID: e.messageID, RoutingKey: e.routingKey, ContentType: e.contentType,
			CorrelationID: e.correlationID, BusinessVersion: e.businessVersion,
			Headers: headers, ProducedAt: e.producedAt, TraceParent: e.traceParent, TraceState: e.traceState,
		},
		Body: append([]byte(nil), e.body...),
	}
}

// Proto 返回独立的内部 protobuf 投影副本。
func (e Envelope) Proto() *raftcmdv1.MessageEnvelope {
	return envelopeProto(e, append([]byte(nil), e.body...))
}

func envelopeProto(e Envelope, body []byte) *raftcmdv1.MessageEnvelope {
	headers := make([]*raftcmdv1.Header, len(e.headers))
	for i, header := range e.headers {
		headers[i] = &raftcmdv1.Header{Key: header.Key, Value: header.Value}
	}
	return &raftcmdv1.MessageEnvelope{
		MessageId: e.messageID, RoutingKey: e.routingKey, ContentType: e.contentType,
		CorrelationId: e.correlationID, BusinessVersion: e.businessVersion,
		Headers: headers, Body: body, ProducedAt: e.producedAt,
		TraceParent: e.traceParent, TraceState: e.traceState,
	}
}

func (e Envelope) String() string   { return "Envelope{[REDACTED]}" }
func (e Envelope) GoString() string { return e.String() }
func (e Envelope) MarshalJSON() ([]byte, error) {
	return json.Marshal(struct {
		Redacted bool `json:"redacted"`
	}{Redacted: true})
}

func validHeaderKey(key string) bool {
	if len(key) < 1 || len(key) > 64 || strings.HasPrefix(key, "rivetmq.") {
		return false
	}
	for i := 0; i < len(key); i++ {
		c := key[i]
		if !(c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '-' || c == '_' || c == '.') {
			return false
		}
	}
	return true
}

func validTraceParent(value string) bool {
	if len(value) != 55 || value[2] != '-' || value[35] != '-' || value[52] != '-' || value[:2] != "00" {
		return false
	}
	traceID, spanID, flags := value[3:35], value[36:52], value[53:55]
	if !lowerHex(traceID) || !lowerHex(spanID) || !lowerHex(flags) || allZero(traceID) || allZero(spanID) {
		return false
	}
	return true
}

func lowerHex(value string) bool {
	for i := 0; i < len(value); i++ {
		c := value[i]
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return false
		}
	}
	return true
}

func allZero(value string) bool {
	for i := 0; i < len(value); i++ {
		if value[i] != '0' {
			return false
		}
	}
	return true
}

func validTraceState(value string) bool {
	if len(value) > 512 || !utf8.ValidString(value) {
		return false
	}
	parts := strings.Split(value, ",")
	if len(parts) < 1 || len(parts) > 32 {
		return false
	}
	seen := make(map[string]struct{}, len(parts))
	for _, part := range parts {
		member := strings.Trim(part, " \t")
		if member == "" {
			continue
		}
		if strings.Count(member, "=") != 1 {
			return false
		}
		pair := strings.SplitN(member, "=", 2)
		key, value := pair[0], pair[1]
		if key == "" && value == "" {
			return false
		}
		if !validTraceStateKey(key) || !validTraceStateValue(value) {
			return false
		}
		if _, exists := seen[key]; exists {
			return false
		}
		seen[key] = struct{}{}
	}
	return true
}

func validTraceStateKey(key string) bool {
	if len(key) == 0 || len(key) > 256 || strings.Count(key, "@") > 1 {
		return false
	}
	multiTenant := false
	if strings.Contains(key, "@") {
		multiTenant = true
		parts := strings.SplitN(key, "@", 2)
		if len(parts[0]) == 0 || len(parts[0]) > 241 || !asciiAlphaNumeric(parts[0][0]) || len(parts[1]) == 0 || len(parts[1]) > 14 || parts[1][0] < 'a' || parts[1][0] > 'z' {
			return false
		}
		for i := 1; i < len(parts[1]); i++ {
			if !asciiAlphaNumeric(parts[1][i]) && parts[1][i] != '_' && parts[1][i] != '-' && parts[1][i] != '*' && parts[1][i] != '/' {
				return false
			}
		}
		key = parts[0]
	}
	if multiTenant {
		if !asciiAlphaNumeric(key[0]) {
			return false
		}
	} else if key[0] < 'a' || key[0] > 'z' {
		return false
	}
	for i := 1; i < len(key); i++ {
		c := key[i]
		if !(c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '_' || c == '-' || c == '*' || c == '/') {
			return false
		}
	}
	return true
}

func asciiAlphaNumeric(c byte) bool { return c >= 'a' && c <= 'z' || c >= '0' && c <= '9' }

func validTraceStateValue(value string) bool {
	if len(value) == 0 || len(value) > 256 || value[len(value)-1] == ' ' {
		return false
	}
	for i := 0; i < len(value); i++ {
		c := value[i]
		if c < 0x20 || c > 0x7e || c == ',' || c == '=' {
			return false
		}
	}
	return true
}

func normalizeProducedAt(value string) (string, error) {
	if value == "" {
		return "", nil
	}
	parsed, err := time.Parse(time.RFC3339Nano, value)
	if err != nil {
		return "", newError(ErrorKindInvalidArgument, "envelope.produced_at")
	}
	return parsed.UTC().Format(time.RFC3339Nano), nil
}

func envelopeError(field string) error { return newError(ErrorKindInvalidArgument, field) }

func envelopeBudgetError(field string, required, limit uint64) error {
	return budgetError(field, required, limit)
}
