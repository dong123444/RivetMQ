package telemetry

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

func TestOTLPHTTPJSONStandardShape(t *testing.T) {
	var payload map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.Header.Get("Content-Type") != "application/json" {
			t.Errorf("content-type = %q", req.Header.Get("Content-Type"))
		}
		body, err := io.ReadAll(req.Body)
		if err != nil {
			t.Error(err)
		}
		if err := json.Unmarshal(body, &payload); err != nil {
			t.Error(err)
		}
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{}`)
	}))
	defer server.Close()
	o := validOptions(nil)
	o.OTLPHTTPEndpoint = server.URL
	o.HTTPTimeout = time.Second
	r, err := New(o)
	if err != nil {
		t.Fatal(err)
	}
	ctx, span := r.Tracer().Start(context.Background(), "claim")
	_ = ctx
	span.SetAttributes(attribute.String("queue_uid", "queue-a"), attribute.Int64("raft.index", 23), attribute.String("result", "applied"), attribute.String("body", "must-not-appear"))
	span.AddLink(trace.Link{SpanContext: testSpanContext()})
	span.End()
	closeCtx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := r.Close(closeCtx); err != nil {
		t.Fatal(err)
	}
	if payload == nil {
		t.Fatal("no OTLP payload received")
	}
	root, ok := payload["resourceSpans"].([]any)
	if !ok || len(root) != 1 {
		t.Fatalf("resourceSpans shape: %#v", payload["resourceSpans"])
	}
	resourceSpan := root[0].(map[string]any)
	scopes, ok := resourceSpan["scopeSpans"].([]any)
	if !ok || len(scopes) != 1 {
		t.Fatalf("scopeSpans shape: %#v", resourceSpan["scopeSpans"])
	}
	spans, ok := scopes[0].(map[string]any)["spans"].([]any)
	if !ok || len(spans) != 1 {
		t.Fatalf("spans shape: %#v", scopes[0])
	}
	spanWire := spans[0].(map[string]any)
	for _, key := range []string{"traceId", "spanId", "name", "startTimeUnixNano", "endTimeUnixNano", "attributes", "links", "flags"} {
		if _, ok := spanWire[key]; !ok {
			t.Errorf("missing OTLP field %q", key)
		}
	}
	if _, ok := spanWire["startTimeUnixNano"].(string); !ok {
		t.Errorf("OTLP timestamp must be uint64 JSON string: %T", spanWire["startTimeUnixNano"])
	}
	encoded, _ := json.Marshal(payload)
	if strings.Contains(string(encoded), "must-not-appear") {
		t.Fatal("filtered attribute appeared in OTLP payload")
	}
}
