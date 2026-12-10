package publicapi

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"net/http"
	"sync"
	"testing"
	"time"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"github.com/dong123444/RivetMQ/internal/auth"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
)

type metricsBackend struct {
	*testBackend
	allow bool
}

func (b *metricsBackend) AuthorizeMetrics(context.Context, auth.Session) error {
	if !b.allow {
		return auth.ErrPermissionDenied
	}
	return nil
}

func startWithOptions(t *testing.T, options Options) *Server {
	t.Helper()
	server, err := New(options)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := server.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { _ = server.Close(context.Background()) })
	return server
}

func testHTTPClient(t *testing.T, roots *x509.CertPool) *http.Client {
	t.Helper()
	transport := &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots, ServerName: "example.com", MinVersion: tls.VersionTLS13}}
	client := &http.Client{Transport: transport, Timeout: 3 * time.Second}
	t.Cleanup(transport.CloseIdleConnections)
	return client
}

func TestReviewReadyzUsesRuntimeReadiness(t *testing.T) {
	backend := &testBackend{}
	options, roots := testOptions(t, backend, testLimits())
	options.Ready = func() bool { return false }
	server := startWithOptions(t, options)
	client := testHTTPClient(t, roots)
	response, err := client.Get("https://" + server.listeners[2].Addr().String() + "/readyz")
	if err != nil {
		t.Fatalf("GET readyz: %v", err)
	}
	_ = response.Body.Close()
	if response.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("readyz status = %d, want %d", response.StatusCode, http.StatusServiceUnavailable)
	}
}

func TestReviewMetricsRequiresAuthenticationAndClusterInspect(t *testing.T) {
	for _, test := range []struct {
		name  string
		key   bool
		allow bool
		want  int
	}{
		{name: "missing key", want: http.StatusUnauthorized},
		{name: "without cluster inspect", key: true, want: http.StatusForbidden},
		{name: "authorized", key: true, allow: true, want: http.StatusOK},
	} {
		t.Run(test.name, func(t *testing.T) {
			backend := &metricsBackend{testBackend: &testBackend{}, allow: test.allow}
			options, roots := testOptions(t, backend, testLimits())
			options.MetricsHandler = http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
			server := startWithOptions(t, options)
			client := testHTTPClient(t, roots)
			request, err := http.NewRequest(http.MethodGet, "https://"+server.listeners[2].Addr().String()+"/metrics", nil)
			if err != nil {
				t.Fatal(err)
			}
			if test.key {
				request.Header.Set("Authorization", "Bearer test-key")
			}
			response, err := client.Do(request)
			if err != nil {
				t.Fatalf("GET metrics: %v", err)
			}
			_ = response.Body.Close()
			if response.StatusCode != test.want {
				t.Fatalf("metrics status = %d, want %d", response.StatusCode, test.want)
			}
		})
	}
}

func TestReviewHTTPServerCloseCancelsBaseContextAndJoinsHandler(t *testing.T) {
	backend := &metricsBackend{testBackend: &testBackend{}, allow: true}
	options, roots := testOptions(t, backend, testLimits())
	entered := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	defer unblock()
	options.MetricsHandler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(entered)
		<-r.Context().Done()
		<-release
	})
	server := startWithOptions(t, options)
	client := testHTTPClient(t, roots)
	request, err := http.NewRequest(http.MethodGet, "https://"+server.listeners[2].Addr().String()+"/metrics", nil)
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Authorization", "Bearer test-key")
	requestDone := make(chan struct{})
	go func() { defer close(requestDone); _, _ = client.Do(request) }()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("metrics handler did not start")
	}
	closeCtx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	err = server.Close(closeCtx)
	cancel()
	if err == nil {
		t.Fatal("Close returned while the metrics handler was blocked")
	}
	if server.httpBaseCtx == nil || server.httpBaseCtx.Err() == nil {
		t.Fatal("HTTP base context was not canceled by Close")
	}
	unblock()
	if err := server.Close(context.Background()); err != nil {
		t.Fatalf("Close after handler exit: %v", err)
	}
	<-requestDone
}

func TestReviewServerSpanUsesFixedOperationNameAndDiscardIsP2(t *testing.T) {
	exporter := tracetest.NewInMemoryExporter()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter))
	defer func() { _ = provider.Shutdown(context.Background()) }()
	backend := &testBackend{}
	options, roots := testOptions(t, backend, testLimits())
	options.TracerProvider = provider
	server := startWithOptions(t, options)
	address := server.listeners[0].Addr().String()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	connection, err := grpc.DialContext(ctx, address,
		grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{RootCAs: roots, ServerName: "example.com", MinVersion: tls.VersionTLS13})),
		grpc.WithBlock(),
	)
	if err != nil {
		t.Fatalf("DialContext: %v", err)
	}
	defer connection.Close()
	requestCtx := metadata.AppendToOutgoingContext(authenticated(ctx), "traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
	if _, err := apiv1.NewClientClient(connection).Publish(requestCtx, &apiv1.PublishRequest{Target: &apiv1.QueueTarget{}}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	spans := exporter.GetSpans()
	if len(spans) != 1 || spans[0].Name != "publish" {
		t.Fatalf("server spans = %#v, want one fixed publish span", spans)
	}
	class, ok := classifyMethod("/rivetmq.api.v1.Admin/Discard")
	if !ok || class != priorityP2 {
		t.Fatalf("Discard priority = %v, ok=%t, want P2", class, ok)
	}
}
