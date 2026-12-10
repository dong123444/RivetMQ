package client

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"github.com/dong123444/RivetMQ/telemetry"
	"go.opentelemetry.io/otel/propagation"
)

// 此替身只替换业务RPC，遥测仍穿过生产OTLP编码和脱敏器。
type reviewTraceRPC struct {
	recordingRPC
	envelope *apiv1.MessageEnvelope
}

func (r *reviewTraceRPC) PublishBatch(_ context.Context, request *apiv1.PublishBatchRequest) (*apiv1.PublishBatchResponse, error) {
	r.envelope = request.GetItems()[0].GetEnvelope()
	item := request.GetItems()[0]
	return &apiv1.PublishBatchResponse{Results: []*apiv1.OperationResult{{
		Code: apiv1.ResultCode_RESULT_CODE_APPLIED, Target: item.GetTarget(),
		EntryId: &apiv1.EntryID{PartitionUid: "p", Position: &apiv1.Position{Index: 3}}, AppliedPosition: &apiv1.Position{Index: 3},
	}}}, nil
}

type reviewOTLPSpan struct {
	TraceID string `json:"traceId"`
	SpanID  string `json:"spanId"`
	Name    string `json:"name"`
	Links   []struct {
		TraceID string `json:"traceId"`
		SpanID  string `json:"spanId"`
	} `json:"links"`
}

func reviewTraceRecorder(t *testing.T) (*telemetry.Recorder, func() []reviewOTLPSpan) {
	t.Helper()
	var mu sync.Mutex
	var spans []reviewOTLPSpan
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var payload struct {
			ResourceSpans []struct {
				ScopeSpans []struct {
					Spans []reviewOTLPSpan `json:"spans"`
				} `json:"scopeSpans"`
			} `json:"resourceSpans"`
		}
		if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&payload); err != nil {
			t.Error(err)
			w.WriteHeader(400)
			return
		}
		mu.Lock()
		for _, resource := range payload.ResourceSpans {
			for _, scope := range resource.ScopeSpans {
				spans = append(spans, scope.Spans...)
			}
		}
		mu.Unlock()
		_, _ = io.WriteString(w, "{}")
	}))
	t.Cleanup(server.Close)
	recorder, err := telemetry.New(telemetry.Options{Identity: telemetry.Identity{ClusterUID: "c", NodeUID: "sdk", Component: "client", Environment: "test"}, OTLPHTTPEndpoint: server.URL, HTTPTimeout: time.Second, SampleRatio: 1})
	if err != nil {
		t.Fatal(err)
	}
	return recorder, func() []reviewOTLPSpan {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if err := recorder.Close(ctx); err != nil {
			t.Fatal(err)
		}
		mu.Lock()
		defer mu.Unlock()
		return append([]reviewOTLPSpan(nil), spans...)
	}
}

func TestReviewProducerCreatesExportedSpanAndInjectsMessageContext(t *testing.T) {
	recorder, finish := reviewTraceRecorder(t)
	cfg := testConfig()
	cfg.ClusterUID = "c"
	cfg.Tracer = recorder.Tracer()
	c, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	q := QueueDescription{ClusterUID: "c", QueueUID: "q", DefinitionRevision: 1, Partitions: []PartitionRoute{{Index: 0, PartitionUID: "p", OwnerGroupUID: "o", PlacementEpoch: 1, Ready: true, LeaderEndpoint: "https://127.0.0.1:9001", LeaderNodeUID: "n", LeaderTerm: 1}}}
	if _, err := c.cache.StoreIfNewer(q); err != nil {
		t.Fatal(err)
	}
	rpc := &reviewTraceRPC{}
	c.rpc = rpc
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := c.Producer().Publish(ctx, QueueRef{UID: "q"}, Message{ID: "message", Body: []byte("private-body")}); err != nil {
		t.Fatal(err)
	}
	spans := finish()
	if rpc.envelope == nil || rpc.envelope.GetTraceParent() == "" {
		t.Fatal("Producer未注入消息traceparent")
	}
	messageContext := propagation.TraceContext{}.Extract(context.Background(), propagation.MapCarrier{"traceparent": rpc.envelope.GetTraceParent()})
	carrier := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(messageContext, carrier)
	if carrier.Get("traceparent") == "" {
		t.Fatal("Producer写入的traceparent无效")
	}
	if len(spans) != 1 || spans[0].Name != "publish" {
		t.Fatalf("真实OTLP未导出Producer span：%+v", spans)
	}
}

func TestReviewConsumerProcessingLinkSurvivesRealExporter(t *testing.T) {
	recorder, finish := reviewTraceRecorder(t)
	cfg := testConfig()
	cfg.Tracer = recorder.Tracer()
	c, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	consumer := &Consumer{client: c}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	d := &Delivery{client: c, consumer: consumer, leaseDuration: time.Minute, leaseDeadline: time.Now().Add(time.Minute), gate: newLeaseGate(1, time.Now().Add(time.Minute)), message: Message{ID: "m", TraceParent: "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"}}
	consumer.processDelivery(ctx, d, func(context.Context, *Delivery) error { cancel(); return context.Canceled })
	spans := finish()
	if len(spans) != 1 || len(spans[0].Links) != 1 || spans[0].Links[0].TraceID != "4bf92f3577b34da6a3ce929d0e0e4736" || spans[0].Links[0].SpanID != "00f067aa0ba902b7" {
		t.Fatalf("真实OTLP丢失处理span或Producer link：%+v", spans)
	}
}
