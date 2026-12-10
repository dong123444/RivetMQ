package telemetry

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"go.opentelemetry.io/otel/trace"
)

type gateWriter struct {
	entered chan struct{}
	release chan struct{}
	mu      sync.Mutex
	data    strings.Builder
	mode    string
	marker  string
}

const httpStatusSlow = 504

func (w *gateWriter) Write(p []byte) (int, error) {
	select {
	case w.entered <- struct{}{}:
	default:
	}
	if w.mode == "block" {
		<-w.release
	}
	if w.mode == "panic" {
		panic(w.marker)
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	w.data.Write(p)
	if w.mode == "error" {
		return 0, errors.New(w.marker)
	}
	return len(p), nil
}

func (w *gateWriter) String() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.data.String()
}

func validOptions(writer io.Writer) Options {
	return Options{Identity: Identity{ClusterUID: "cluster-a", NodeUID: "node-a", Component: "broker", Environment: "test"}, QueueCapacity: 1, SeriesLimit: 442, Writer: writer, HTTPTimeout: 100 * time.Millisecond, SampleRatio: 1}
}

func testEvent() Event {
	return Event{QueueUID: "queue-a", PartitionUID: "partition-a", Position: Position{Index: 7, Ordinal: 1}, Term: 2, Operation: OperationPublish, Code: ResultApplied, Duration: time.Millisecond}
}

func testSpanContext() trace.SpanContext {
	traceID, _ := trace.TraceIDFromHex("4bf92f3577b34da6a3ce929d0e0e4736")
	spanID, _ := trace.SpanIDFromHex("00f067aa0ba902b7")
	return trace.NewSpanContext(trace.SpanContextConfig{TraceID: traceID, SpanID: spanID, TraceFlags: trace.FlagsSampled})
}

func TestRecordNonBlockingWithBlockedWriter(t *testing.T) {
	w := &gateWriter{entered: make(chan struct{}, 1), release: make(chan struct{}), mode: "block"}
	r, err := New(validOptions(w))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { close(w.release); _ = r.Close(context.Background()) }()
	if !r.RegisterScope("queue-a", "partition-a") {
		t.Fatal("scope registration rejected")
	}
	start := time.Now()
	if !r.Record(testEvent()) || time.Since(start) > 50*time.Millisecond {
		t.Fatal("Record waited for the blocked writer or rejected the first event")
	}
	select {
	case <-w.entered:
	case <-time.After(time.Second):
		t.Fatal("writer was not invoked by its worker")
	}
	start = time.Now()
	if !r.Record(testEvent()) {
		t.Fatal("second event should fit in the empty capacity-one queue")
	}
	if time.Since(start) > 50*time.Millisecond {
		t.Fatal("Record waited while the writer was blocked")
	}
	start = time.Now()
	accepted := r.Record(testEvent())
	if time.Since(start) > 50*time.Millisecond {
		t.Fatal("Record waited while the writer was blocked")
	}
	if accepted {
		t.Fatal("full bounded queue accepted another event")
	}
	if got, ok := metricCounterValue(t, r, "event"); !ok || got != 1 {
		t.Fatalf("queue-full drop counter = %v (present=%v), want exactly one", got, ok)
	}
}

func TestWriterErrorAndPanicAreIsolated(t *testing.T) {
	for _, mode := range []string{"error", "panic"} {
		t.Run(mode, func(t *testing.T) {
			marker := "RAW_WRITER_FAILURE_SECRET_42"
			w := &gateWriter{entered: make(chan struct{}, 8), release: make(chan struct{}), mode: mode, marker: marker}
			r, err := New(validOptions(w))
			if err != nil {
				t.Fatal(err)
			}
			defer r.Close(context.Background())
			if !r.RegisterScope("queue-a", "partition-a") || !r.Record(testEvent()) {
				t.Fatal("failed to enqueue test event")
			}
			select {
			case <-w.entered:
			case <-time.After(time.Second):
				t.Fatal("writer worker did not process event")
			}
			if got := w.String(); strings.Contains(got, marker) {
				t.Fatalf("writer failure sentinel leaked: %q", got)
			}
			if !r.Record(testEvent()) {
				t.Fatal("writer failure prevented a later record")
			}
			if !metricEventuallyCounterAtLeast(t, r, "log", 1) {
				t.Fatal("writer failure was not counted")
			}
		})
	}
}

func TestTraceExportFailureAndQueueSaturation(t *testing.T) {
	for _, status := range []int{500, httpStatusSlow} {
		t.Run(string(rune('0'+status%10)), func(t *testing.T) {
			started := make(chan struct{}, 1)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				select {
				case started <- struct{}{}:
				default:
				}
				if status == httpStatusSlow {
					time.Sleep(250 * time.Millisecond)
				}
				w.WriteHeader(status)
			}))
			defer server.Close()
			o := validOptions(nil)
			o.OTLPHTTPEndpoint = server.URL
			o.HTTPTimeout = 20 * time.Millisecond
			o.QueueCapacity = 1
			r, err := New(o)
			if err != nil {
				t.Fatal(err)
			}
			tr := r.Tracer()
			ctx, span := tr.Start(context.Background(), "publish")
			_ = ctx
			start := time.Now()
			span.End()
			if time.Since(start) > 50*time.Millisecond {
				t.Fatal("Span.End waited for the OTLP endpoint")
			}
			for i := 0; i < 8; i++ {
				_, s := tr.Start(context.Background(), "claim")
				s.End()
			}
			select {
			case <-started:
			case <-time.After(time.Second):
				t.Fatal("OTLP exporter was not called")
			}
			if !metricEventuallyCounterAtLeast(t, r, "trace", 1) {
				t.Fatal("trace queue or exporter failure was not counted")
			}
			closeCtx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
			defer cancel()
			_ = r.Close(closeCtx)
		})
	}
}

func TestCloseHonorsDeadlineAndJoins(t *testing.T) {
	w := &gateWriter{entered: make(chan struct{}, 1), release: make(chan struct{}), mode: "block"}
	r, err := New(validOptions(w))
	if err != nil {
		t.Fatal(err)
	}
	if !r.RegisterScope("queue-a", "partition-a") || !r.Record(testEvent()) {
		t.Fatal("failed to enqueue")
	}
	select {
	case <-w.entered:
	case <-time.After(time.Second):
		t.Fatal("writer not entered")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := r.Close(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Close error = %v", err)
	}
	close(w.release)
	ctx2, cancel2 := context.WithTimeout(context.Background(), time.Second)
	defer cancel2()
	if err := r.Close(ctx2); err != nil {
		t.Fatalf("second Close did not join original worker: %v", err)
	}
}

func metricCounterValue(t *testing.T, r *Recorder, signal string) (float64, bool) {
	t.Helper()
	families, err := r.registry.Gather()
	if err != nil {
		return 0, false
	}
	for _, family := range families {
		if family.GetName() != "rivetmq_telemetry_dropped_total" {
			continue
		}
		for _, metric := range family.GetMetric() {
			for _, label := range metric.GetLabel() {
				if label.GetName() == "signal" && label.GetValue() == signal && metric.GetCounter() != nil {
					return metric.GetCounter().GetValue(), true
				}
			}
		}
	}
	return 0, false
}

func metricEventuallyCounterAtLeast(t *testing.T, r *Recorder, signal string, minimum float64) bool {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if value, ok := metricCounterValue(t, r, signal); ok && value >= minimum {
			return true
		}
		time.Sleep(10 * time.Millisecond)
	}
	return false
}
