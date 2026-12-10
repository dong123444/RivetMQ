package telemetry

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

func TestExtractMessageTraceContextAndConsumerLink(t *testing.T) {
	parent := "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	sc, ok := ExtractMessageSpanContext(context.Background(), parent, "vendor=value")
	if !ok || !sc.IsValid() {
		t.Fatal("valid W3C trace context was rejected")
	}
	link, ok := ConsumerLink(sc)
	if !ok || link.SpanContext.TraceID() != sc.TraceID() || link.SpanContext.SpanID() != sc.SpanID() {
		t.Fatal("consumer link lost producer context")
	}
	for _, tc := range []struct{ parent, state string }{{"00-00000000000000000000000000000000-00f067aa0ba902b7-01", ""}, {parent, "invalid,="}} {
		if _, ok := ExtractMessageSpanContext(context.Background(), tc.parent, tc.state); ok {
			t.Fatal("invalid message trace context accepted")
		}
	}
	if _, ok := ConsumerLink(trace.SpanContext{}); ok {
		t.Fatal("invalid span context linked")
	}
}

func TestSensitiveSpanAttributesAreFiltered(t *testing.T) {
	marker := "BODY_TOKEN_CREDENTIAL_HASH_SENTINEL_987"
	var got strings.Builder
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		defer req.Body.Close()
		b, _ := io.ReadAll(req.Body)
		got.Write(b)
		w.WriteHeader(200)
	}))
	defer server.Close()
	o := validOptions(nil)
	o.OTLPHTTPEndpoint = server.URL
	r, err := New(o)
	if err != nil {
		t.Fatal(err)
	}
	_, span := r.Tracer().Start(context.Background(), "publish "+marker)
	span.SetAttributes(attribute.String("body", marker), attribute.String("token", marker), attribute.String("credential", marker), attribute.String("token_hash", marker), attribute.String("queue_uid", "queue-a"), attribute.Int64("raft.index", 5))
	span.AddLink(trace.Link{SpanContext: testSpanContext()})
	span.End()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_ = r.Close(ctx)
	if strings.Contains(got.String(), marker) {
		t.Fatalf("sensitive span sentinel leaked into OTLP: %s", got.String())
	}
	if got.Len() == 0 {
		t.Fatal("OTLP exporter received no spans")
	}
}
