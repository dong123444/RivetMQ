package telemetry

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

var (
	errExporterClosed = errors.New("telemetry exporter closed")
	errExportFailed   = errors.New("telemetry export failed")
)

type otlpHTTPExporter struct {
	endpoint string
	client   *http.Client
	identity Identity
	closed   atomic.Bool
	drop     func(string)
	resource *resource.Resource
}

func validOTLPEndpoint(raw string) bool {
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || (u.Scheme != "http" && u.Scheme != "https") {
		return false
	}
	return u.Path == "" || u.Path == "/" || u.Path == "/v1/traces"
}

func newOTLPHTTPExporter(identity Identity, endpoint string, timeout time.Duration, drop func(string)) (*otlpHTTPExporter, error) {
	if !validIdentity(identity) || !validOTLPEndpoint(endpoint) || timeout < time.Millisecond || timeout > time.Minute {
		return nil, ErrInvalidOption
	}
	u, _ := url.Parse(endpoint)
	if u.Path == "" || u.Path == "/" {
		u.Path = "/v1/traces"
	}
	res := resource.NewSchemaless(
		attribute.String("service.name", identity.Component),
		attribute.String("service.instance.id", identity.NodeUID),
		attribute.String("deployment.environment.name", identity.Environment),
		attribute.String("rivetmq.cluster.uid", identity.ClusterUID),
	)
	client := &http.Client{
		Timeout: timeout,
		// 只向配置的采集器导出，重定向由 ExportSpans 按非成功响应处理。
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	return &otlpHTTPExporter{endpoint: u.String(), client: client, identity: identity, drop: drop, resource: res}, nil
}

func (e *otlpHTTPExporter) ExportSpans(ctx context.Context, spans []sdktrace.ReadOnlySpan) error {
	if e == nil || e.closed.Load() {
		return errExporterClosed
	}
	wireSpans := make([]otlpSpan, 0, len(spans))
	for _, span := range spans {
		if wire, ok := sanitizeSpan(span); ok {
			wireSpans = append(wireSpans, wire)
		} else if e.drop != nil {
			e.drop("trace")
		}
	}
	if len(wireSpans) == 0 {
		return nil
	}
	resourceAttrs := make([]otlpKeyValue, 0, len(e.resource.Attributes()))
	for _, attr := range e.resource.Attributes() {
		if value, ok := allowResourceAttribute(attr); ok {
			resourceAttrs = append(resourceAttrs, value)
		}
	}
	payload := otlpRequest{ResourceSpans: []otlpResourceSpans{{Resource: otlpResource{Attributes: resourceAttrs}, ScopeSpans: []otlpScopeSpans{{Scope: otlpScope{Name: "rivetmq.telemetry", Version: "1"}, Spans: wireSpans}}}}}
	body, err := json.Marshal(payload)
	if err != nil {
		return errExportFailed
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, e.endpoint, bytes.NewReader(body))
	if err != nil {
		return errExportFailed
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	resp, err := e.client.Do(req)
	if err != nil {
		return errExportFailed
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return errExportFailed
	}
	return nil
}

func (e *otlpHTTPExporter) Shutdown(context.Context) error {
	if e != nil {
		e.closed.Store(true)
		e.client.CloseIdleConnections()
	}
	return nil
}

type otlpRequest struct {
	ResourceSpans []otlpResourceSpans `json:"resourceSpans"`
}
type otlpResourceSpans struct {
	Resource   otlpResource     `json:"resource"`
	ScopeSpans []otlpScopeSpans `json:"scopeSpans"`
}
type otlpResource struct {
	Attributes []otlpKeyValue `json:"attributes,omitempty"`
}
type otlpScopeSpans struct {
	Scope otlpScope  `json:"scope"`
	Spans []otlpSpan `json:"spans"`
}
type otlpScope struct {
	Name    string `json:"name"`
	Version string `json:"version,omitempty"`
}
type otlpSpan struct {
	TraceID                string         `json:"traceId"`
	SpanID                 string         `json:"spanId"`
	TraceState             string         `json:"traceState,omitempty"`
	ParentSpanID           string         `json:"parentSpanId,omitempty"`
	Name                   string         `json:"name"`
	Kind                   int            `json:"kind"`
	StartTimeUnixNano      string         `json:"startTimeUnixNano"`
	EndTimeUnixNano        string         `json:"endTimeUnixNano"`
	Attributes             []otlpKeyValue `json:"attributes,omitempty"`
	DroppedAttributesCount uint32         `json:"droppedAttributesCount,omitempty"`
	Events                 []any          `json:"events,omitempty"`
	Links                  []otlpLink     `json:"links,omitempty"`
	DroppedLinksCount      uint32         `json:"droppedLinksCount,omitempty"`
	Status                 otlpStatus     `json:"status"`
	Flags                  uint32         `json:"flags"`
}
type otlpLink struct {
	TraceID                string         `json:"traceId"`
	SpanID                 string         `json:"spanId"`
	TraceState             string         `json:"traceState,omitempty"`
	Attributes             []otlpKeyValue `json:"attributes,omitempty"`
	DroppedAttributesCount uint32         `json:"droppedAttributesCount,omitempty"`
	Flags                  uint32         `json:"flags"`
}
type otlpStatus struct {
	Code int `json:"code,omitempty"`
}
type otlpKeyValue struct {
	Key   string       `json:"key"`
	Value otlpAnyValue `json:"value"`
}
type otlpAnyValue struct {
	StringValue *string `json:"stringValue,omitempty"`
	IntValue    *string `json:"intValue,omitempty"`
	BoolValue   *bool   `json:"boolValue,omitempty"`
}

func sanitizeSpan(span sdktrace.ReadOnlySpan) (otlpSpan, bool) {
	if span == nil {
		return otlpSpan{}, false
	}
	name, ok := fixedOperationSpanName(span.Name())
	if !ok {
		return otlpSpan{}, false
	}
	sc := span.SpanContext()
	if !sc.IsValid() {
		return otlpSpan{}, false
	}
	start, end := span.StartTime().UnixNano(), span.EndTime().UnixNano()
	if start < 0 || end < 0 || end < start {
		return otlpSpan{}, false
	}
	parent := span.Parent()
	traceID, spanID := sc.TraceID(), sc.SpanID()
	result := otlpSpan{TraceID: hex.EncodeToString(traceID[:]), SpanID: hex.EncodeToString(spanID[:]), Name: name, Kind: otlpSpanKind(span.SpanKind()), StartTimeUnixNano: strconv.FormatUint(uint64(start), 10), EndTimeUnixNano: strconv.FormatUint(uint64(end), 10), Flags: uint32(sc.TraceFlags())}
	if parent.IsValid() {
		parentID := parent.SpanID()
		result.ParentSpanID = hex.EncodeToString(parentID[:])
	}
	attrs := span.Attributes()
	result.DroppedAttributesCount = uint32(span.DroppedAttributes())
	for _, attr := range attrs {
		if wire, allowed := allowSpanAttribute(attr); allowed {
			result.Attributes = append(result.Attributes, wire)
		}
	}
	links := span.Links()
	result.DroppedLinksCount = uint32(span.DroppedLinks())
	for _, link := range links {
		if !link.SpanContext.IsValid() {
			result.DroppedLinksCount++
			continue
		}
		linkTraceID, linkSpanID := link.SpanContext.TraceID(), link.SpanContext.SpanID()
		result.Links = append(result.Links, otlpLink{TraceID: hex.EncodeToString(linkTraceID[:]), SpanID: hex.EncodeToString(linkSpanID[:]), DroppedAttributesCount: uint32(link.DroppedAttributeCount), Flags: uint32(link.SpanContext.TraceFlags())})
	}
	switch span.Status().Code {
	case codes.Ok:
		result.Status.Code = 1
	case codes.Error:
		result.Status.Code = 2
	}
	return result, true
}

func allowSpanAttribute(attr attribute.KeyValue) (otlpKeyValue, bool) {
	switch string(attr.Key) {
	case "queue_uid", "partition_uid":
		if attr.Value.Type() != attribute.STRING || !validString(attr.Value.AsString(), maxEventStringBytes) {
			return otlpKeyValue{}, false
		}
		v := attr.Value.AsString()
		return otlpKeyValue{Key: string(attr.Key), Value: otlpAnyValue{StringValue: &v}}, true
	case "result":
		if attr.Value.Type() != attribute.STRING || !validResult(ResultCode(attr.Value.AsString())) {
			return otlpKeyValue{}, false
		}
		v := string(attr.Value.AsString())
		return otlpKeyValue{Key: "result", Value: otlpAnyValue{StringValue: &v}}, true
	case "raft.index", "raft.term", "raft.ordinal":
		if attr.Value.Type() != attribute.INT64 || attr.Value.AsInt64() < 0 {
			return otlpKeyValue{}, false
		}
		v := strconv.FormatInt(attr.Value.AsInt64(), 10)
		return otlpKeyValue{Key: string(attr.Key), Value: otlpAnyValue{IntValue: &v}}, true
	default:
		return otlpKeyValue{}, false
	}
}

func allowResourceAttribute(attr attribute.KeyValue) (otlpKeyValue, bool) {
	if attr.Value.Type() != attribute.STRING || len(attr.Value.AsString()) > maxIdentityBytes {
		return otlpKeyValue{}, false
	}
	key := string(attr.Key)
	switch key {
	case "service.name", "service.instance.id", "deployment.environment.name", "rivetmq.cluster.uid":
	default:
		return otlpKeyValue{}, false
	}
	v := attr.Value.AsString()
	return otlpKeyValue{Key: key, Value: otlpAnyValue{StringValue: &v}}, true
}

func otlpSpanKind(kind trace.SpanKind) int {
	switch kind {
	case trace.SpanKindInternal:
		return 1
	case trace.SpanKindServer:
		return 2
	case trace.SpanKindClient:
		return 3
	case trace.SpanKindProducer:
		return 4
	case trace.SpanKindConsumer:
		return 5
	default:
		return 0
	}
}

var _ prometheus.Collector = (*metricSet)(nil)
var _ sdktrace.SpanExporter = (*otlpHTTPExporter)(nil)
var _ sdktrace.SpanProcessor = (*boundedSpanProcessor)(nil)
