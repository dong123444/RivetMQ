package rpcclient

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
)

func testTLSConfig(server *httptest.Server) *tls.Config {
	roots := x509.NewCertPool()
	roots.AddCert(server.Certificate())
	return &tls.Config{MinVersion: tls.VersionTLS13, RootCAs: roots}
}

func TestInvokeUsesOneRealTLSHTTP2UnaryRequest(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		if r.ProtoMajor != 2 || r.Method != http.MethodPost || r.Header.Get("Content-Type") != grpcContentType {
			t.Errorf("请求不符合 gRPC HTTP/2 unary: protocol=%s method=%s content-type=%q", r.Proto, r.Method, r.Header.Get("Content-Type"))
		}
		if got := r.Header.Get("Authorization"); got != "Bearer secret-api-key" {
			t.Errorf("API Key 应只经 Authorization metadata 传递: %q", got)
		}
		w.Header().Set("Content-Type", grpcContentType)
		w.Header().Add("Trailer", "Grpc-Status")
		_, _ = w.Write([]byte{0, 0, 0, 0, 0})
		w.Header().Set("Grpc-Status", "0")
	}))
	server.EnableHTTP2 = true
	server.StartTLS()
	defer server.Close()

	conn, err := New(Config{Endpoint: server.URL, TLS: testTLSConfig(server), APIKey: "secret-api-key", MaxInflight: 1, Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	response := new(apiv1.DescribeClusterResponse)
	err = conn.Invoke(context.Background(), "/rivetmq.api.v1.Admin/DescribeCluster", &apiv1.DescribeClusterRequest{ClusterUid: "cluster"}, response)
	if err != nil {
		t.Fatalf("一次 unary 调用失败: %v", err)
	}
	if requests.Load() != 1 {
		t.Fatalf("一次 Invoke 应恰好发送一个 HTTP/2 请求，实际=%d", requests.Load())
	}
}

func TestInvokeTruncatedResponseIsUnknown(t *testing.T) {
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", grpcContentType)
		w.Header().Add("Trailer", "Grpc-Status")
		_, _ = w.Write([]byte{0, 0, 0, 0, 8, 0, 1})
		w.Header().Set("Grpc-Status", "0")
	}))
	server.EnableHTTP2 = true
	server.StartTLS()
	defer server.Close()
	conn, err := New(Config{Endpoint: server.URL, TLS: testTLSConfig(server), APIKey: "test-key", MaxInflight: 1, Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	err = conn.Invoke(context.Background(), "/rivetmq.api.v1.Admin/DescribeCluster", &apiv1.DescribeClusterRequest{ClusterUid: "c"}, new(apiv1.DescribeClusterResponse))
	if !errors.Is(err, ErrOutcomeUnknown) {
		t.Fatalf("截断的响应必须返回业务 UNKNOWN，实际=%v", err)
	}
}

func TestInvokeRejectsResponseMessageBudgetPlusOne(t *testing.T) {
	const limit = 128
	message := &apiv1.DescribeClusterResponse{ClusterUid: strings.Repeat("a", limit-1)}
	encoded, err := proto.Marshal(message)
	if err != nil || len(encoded) != limit+1 {
		t.Fatalf("响应消息必须恰好超过预算一字节：bytes=%d err=%v", len(encoded), err)
	}
	frame := marshalFrame(encoded)
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", grpcContentType)
		w.Header().Add("Trailer", "Grpc-Status")
		_, _ = w.Write(frame)
		w.Header().Set("Grpc-Status", "0")
	}))
	server.EnableHTTP2 = true
	server.StartTLS()
	defer server.Close()
	conn, err := New(Config{Endpoint: server.URL, TLS: testTLSConfig(server), APIKey: "test-key", MaxInflight: 1, Timeout: time.Second, MaxResponseBytes: limit})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	err = conn.Invoke(context.Background(), "/rivetmq.api.v1.Admin/DescribeCluster", &apiv1.DescribeClusterRequest{ClusterUid: "c"}, new(apiv1.DescribeClusterResponse))
	if !errors.Is(err, ErrOutcomeUnknown) {
		t.Fatalf("消息体超过配置预算一字节必须为 UNKNOWN：%v", err)
	}
}

func TestInvokeTreatsNonzeroGRPCStatusAsUnknown(t *testing.T) {
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", grpcContentType)
		w.Header().Add("Trailer", "Grpc-Status")
		w.Header().Add("Trailer", "Grpc-Message")
		w.WriteHeader(http.StatusOK)
		w.Header().Set("Grpc-Status", "7")
		w.Header().Set("Grpc-Message", "private remote detail")
	}))
	server.EnableHTTP2 = true
	server.StartTLS()
	defer server.Close()
	conn, err := New(Config{Endpoint: server.URL, TLS: testTLSConfig(server), APIKey: "test-key", MaxInflight: 1, Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	err = conn.Invoke(context.Background(), "/rivetmq.api.v1.Admin/DescribeCluster", &apiv1.DescribeClusterRequest{ClusterUid: "c"}, new(apiv1.DescribeClusterResponse))
	if !errors.Is(err, ErrOutcomeUnknown) || strings.Contains(fmt.Sprint(err), "private remote detail") {
		t.Fatalf("没有完整业务响应的非零 gRPC status 必须是脱敏 UNKNOWN：%v", err)
	}
}

func TestNewClonesTLSRootPool(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		w.Header().Set("Content-Type", grpcContentType)
		w.Header().Add("Trailer", "Grpc-Status")
		_, _ = w.Write([]byte{0, 0, 0, 0, 0})
		w.Header().Set("Grpc-Status", "0")
	}))
	server.EnableHTTP2 = true
	server.StartTLS()
	defer server.Close()
	roots := x509.NewCertPool()
	conn, err := New(Config{Endpoint: server.URL, TLS: &tls.Config{MinVersion: tls.VersionTLS13, RootCAs: roots}, APIKey: "test-key", MaxInflight: 1, Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	// 在构造完成后修改调用方池；已构造连接仍须使用独立的空池。
	roots.AddCert(server.Certificate())
	err = conn.Invoke(context.Background(), "/rivetmq.api.v1.Admin/DescribeCluster", &apiv1.DescribeClusterRequest{ClusterUid: "c"}, new(apiv1.DescribeClusterResponse))
	if !errors.Is(err, ErrNotSent) || requests.Load() != 0 {
		t.Fatalf("构造后的外部 RootCAs 变更不应影响连接信任：requests=%d err=%v", requests.Load(), err)
	}
}

func TestInvokeCountsW3CTraceMetadataInBudget(t *testing.T) {
	var accepted atomic.Int32
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	server.EnableHTTP2 = true
	server.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			accepted.Add(1)
		}
	}
	server.StartTLS()
	defer server.Close()
	target, err := parseEndpoint(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	baseMetadata := requestMetadataSize(target, "/rivetmq.api.v1.Admin/DescribeCluster", "test-key", context.Background())
	traceID, _ := trace.TraceIDFromHex("4bf92f3577b34da6a3ce929d0e0e4736")
	spanID, _ := trace.SpanIDFromHex("00f067aa0ba902b7")
	ctx := trace.ContextWithSpanContext(context.Background(), trace.NewSpanContext(trace.SpanContextConfig{TraceID: traceID, SpanID: spanID, TraceFlags: trace.FlagsSampled}))
	if got := requestMetadataSize(target, "/rivetmq.api.v1.Admin/DescribeCluster", "test-key", ctx); got <= baseMetadata {
		t.Fatalf("有效 trace context 必须增加 metadata 预算：base=%d traced=%d", baseMetadata, got)
	}
	conn, err := New(Config{Endpoint: server.URL, TLS: testTLSConfig(server), APIKey: "test-key", MaxInflight: 1, Timeout: time.Second, MaxMetadataBytes: baseMetadata})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	err = conn.Invoke(ctx, "/rivetmq.api.v1.Admin/DescribeCluster", &apiv1.DescribeClusterRequest{ClusterUid: "c"}, new(apiv1.DescribeClusterResponse))
	if !errors.Is(err, ErrInvalidArgument) || accepted.Load() != 0 {
		t.Fatalf("超限 trace headers 必须在拨号前拒绝：connections=%d err=%v", accepted.Load(), err)
	}
}

func TestInvokeRejectsMalformedAndCompressedFramesAsUnknown(t *testing.T) {
	valid := []byte{0, 0, 0, 0, 0}
	compressed := []byte{1, 0, 0, 0, 0}
	duplicate := append(append([]byte(nil), valid...), valid...)
	trailing := append(append([]byte(nil), valid...), 0)
	cases := []struct {
		name       string
		body       []byte
		status     string
		trailer    bool
		statusHead bool
		maxResp    int
	}{
		{name: "compression_flag", body: compressed, status: "0", trailer: true},
		{name: "two_messages", body: duplicate, status: "0", trailer: true},
		{name: "trailing_bytes", body: trailing, status: "0", trailer: true},
		{name: "bad_status", body: valid, status: "not-a-code", trailer: true},
		{name: "status_in_header_only", body: valid, status: "0", statusHead: true},
		{name: "duplicate_status_trailer", body: valid, status: "0", trailer: true, maxResp: 0},
		{name: "response_budget", body: make([]byte, 32), status: "0", trailer: true, maxResp: 16},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", grpcContentType)
				if test.trailer {
					w.Header().Add("Trailer", "Grpc-Status")
				}
				if test.statusHead {
					w.Header().Set("Grpc-Status", test.status)
				}
				if test.name == "duplicate_status_trailer" {
					w.Header().Add("Trailer", "Grpc-Status")
				}
				_, _ = w.Write(test.body)
				if test.trailer {
					w.Header().Add("Grpc-Status", test.status)
					if test.name == "duplicate_status_trailer" {
						w.Header().Add("Grpc-Status", test.status)
					}
				}
			}))
			server.EnableHTTP2 = true
			server.StartTLS()
			defer server.Close()
			config := Config{Endpoint: server.URL, TLS: testTLSConfig(server), APIKey: "test-key", MaxInflight: 1, Timeout: time.Second, MaxResponseBytes: test.maxResp}
			conn, err := New(config)
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			err = conn.Invoke(context.Background(), "/rivetmq.api.v1.Admin/DescribeCluster", &apiv1.DescribeClusterRequest{ClusterUid: "c"}, new(apiv1.DescribeClusterResponse))
			if !errors.Is(err, ErrOutcomeUnknown) {
				t.Fatalf("无效 %s 响应必须分类 UNKNOWN：%v", test.name, err)
			}
		})
	}
}

func TestInvokeRejectsOversizedRequestBeforeDial(t *testing.T) {
	var accepted atomic.Int32
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	server.EnableHTTP2 = true
	server.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			accepted.Add(1)
		}
	}
	server.StartTLS()
	defer server.Close()
	conn, err := New(Config{Endpoint: server.URL, TLS: testTLSConfig(server), APIKey: "test-key", MaxInflight: 1, Timeout: time.Second, MaxRequestBytes: 32})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	request := &apiv1.DescribeClusterRequest{ClusterUid: strings.Repeat("x", 64)}
	if err := conn.Invoke(context.Background(), "/rivetmq.api.v1.Admin/DescribeCluster", request, new(apiv1.DescribeClusterResponse)); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("超出完整 gRPC frame 预算的请求应在发送前拒绝：%v", err)
	}
	if accepted.Load() != 0 {
		t.Fatalf("超预算请求不得创建 TLS 连接：%d", accepted.Load())
	}
}

func TestInvokeMetadataBudgetIncludesAuthAndResponseMetadata(t *testing.T) {
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", grpcContentType)
		w.Header().Set("X-Large-Metadata", strings.Repeat("m", 1100))
		w.Header().Add("Trailer", "Grpc-Status")
		_, _ = w.Write([]byte{0, 0, 0, 0, 0})
		w.Header().Set("Grpc-Status", "0")
	}))
	server.EnableHTTP2 = true
	server.StartTLS()
	defer server.Close()
	conn, err := New(Config{Endpoint: server.URL, TLS: testTLSConfig(server), APIKey: strings.Repeat("k", 200), MaxInflight: 1, Timeout: time.Second, MaxMetadataBytes: 1024})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	err = conn.Invoke(context.Background(), "/rivetmq.api.v1.Admin/DescribeCluster", &apiv1.DescribeClusterRequest{ClusterUid: "c"}, new(apiv1.DescribeClusterResponse))
	if !errors.Is(err, ErrInvalidArgument) && !errors.Is(err, ErrOutcomeUnknown) {
		t.Fatalf("请求/响应 metadata 超预算必须在发送前拒绝或结果标 UNKNOWN：%v", err)
	}
}

func TestInvokeCancellationAfterRequestIsUnknown(t *testing.T) {
	entered := make(chan struct{})
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(entered)
		<-r.Context().Done()
	}))
	server.EnableHTTP2 = true
	server.StartTLS()
	defer server.Close()
	conn, err := New(Config{Endpoint: server.URL, TLS: testTLSConfig(server), APIKey: "test-key", MaxInflight: 1, Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- conn.Invoke(ctx, "/rivetmq.api.v1.Admin/DescribeCluster", &apiv1.DescribeClusterRequest{ClusterUid: "c"}, new(apiv1.DescribeClusterResponse))
	}()
	select {
	case <-entered:
		cancel()
	case <-time.After(time.Second):
		cancel()
		t.Fatal("调用未到达服务端")
	}
	if err := <-done; !errors.Is(err, ErrOutcomeUnknown) {
		t.Fatalf("请求发出后取消必须返回 UNKNOWN：%v", err)
	}
}

func TestInvokeReusesTLSConnectionAcrossConcurrentCallsAndCancellation(t *testing.T) {
	entered := make(chan struct{})
	var requests, accepted atomic.Int32
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if requests.Add(1) == 1 {
			close(entered)
			<-r.Context().Done()
			return
		}
		w.Header().Set("Content-Type", grpcContentType)
		w.Header().Add("Trailer", "Grpc-Status")
		_, _ = w.Write([]byte{0, 0, 0, 0, 0})
		w.Header().Set("Grpc-Status", "0")
	}))
	server.EnableHTTP2 = true
	server.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			accepted.Add(1)
		}
	}
	server.StartTLS()
	defer server.Close()
	conn, err := New(Config{Endpoint: server.URL, TLS: testTLSConfig(server), APIKey: "test-key", MaxInflight: 2, Timeout: 3 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	invoke := func(ctx context.Context) error {
		return conn.Invoke(ctx, "/test.Test/Unary", new(apiv1.DescribeClusterRequest), new(apiv1.DescribeClusterResponse))
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	first := make(chan error, 1)
	go func() { first <- invoke(ctx) }()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("首个调用未到达服务端")
	}
	if err := invoke(context.Background()); err != nil {
		t.Fatalf("并发调用失败: %v", err)
	}
	cancel()
	if err := <-first; !errors.Is(err, ErrOutcomeUnknown) {
		t.Fatalf("已发送的调用取消后应返回 UNKNOWN: %v", err)
	}
	if err := invoke(context.Background()); err != nil {
		t.Fatalf("单流取消后连接应继续可用: %v", err)
	}
	if accepted.Load() != 1 || requests.Load() != 3 {
		t.Fatalf("三个调用应一次握手、各发送一次: connections=%d requests=%d", accepted.Load(), requests.Load())
	}
}

func TestInvokeDoesNotReuseConnectionAfterVerifiedCertificateExpires(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		w.Header().Set("Content-Type", grpcContentType)
		w.Header().Add("Trailer", "Grpc-Status")
		_, _ = w.Write([]byte{0, 0, 0, 0, 0})
		w.Header().Set("Grpc-Status", "0")
	}))
	server.EnableHTTP2 = true
	server.StartTLS()
	defer server.Close()
	var now atomic.Int64
	now.Store(time.Now().UnixNano())
	tlsConfig := testTLSConfig(server)
	tlsConfig.Time = func() time.Time { return time.Unix(0, now.Load()) }
	conn, err := New(Config{Endpoint: server.URL, TLS: tlsConfig, APIKey: "test-key", MaxInflight: 1, Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	invoke := func() error {
		return conn.Invoke(context.Background(), "/test.Test/Unary", new(apiv1.DescribeClusterRequest), new(apiv1.DescribeClusterResponse))
	}
	if err := invoke(); err != nil {
		t.Fatal(err)
	}
	now.Store(server.Certificate().NotAfter.Add(time.Second).UnixNano())
	if err := invoke(); !errors.Is(err, ErrNotSent) || requests.Load() != 1 {
		t.Fatalf("证书过期后不得通过原连接发送新请求: err=%v requests=%d", err, requests.Load())
	}
}

func TestInvokeInflightLimitRejectsWithoutQueuingExtraCall(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	var requests atomic.Int32
	var accepted atomic.Int32
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		close(entered)
		<-release
		w.Header().Set("Content-Type", grpcContentType)
		w.Header().Add("Trailer", "Grpc-Status")
		_, _ = w.Write([]byte{0, 0, 0, 0, 0})
		w.Header().Set("Grpc-Status", "0")
	}))
	server.EnableHTTP2 = true
	server.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			accepted.Add(1)
		}
	}
	server.StartTLS()
	defer server.Close()
	conn, err := New(Config{Endpoint: server.URL, TLS: testTLSConfig(server), APIKey: "test-key", MaxInflight: 1, Timeout: 2 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	first := make(chan error, 1)
	go func() {
		first <- conn.Invoke(context.Background(), "/rivetmq.api.v1.Admin/DescribeCluster", &apiv1.DescribeClusterRequest{ClusterUid: "one"}, new(apiv1.DescribeClusterResponse))
	}()
	select {
	case <-entered:
	case <-time.After(time.Second):
		close(release)
		t.Fatal("首个 RPC 未抵达服务端")
	}
	if err := conn.Invoke(context.Background(), "/rivetmq.api.v1.Admin/DescribeCluster", &apiv1.DescribeClusterRequest{ClusterUid: "two"}, new(apiv1.DescribeClusterResponse)); !errors.Is(err, ErrOverloaded) {
		close(release)
		t.Fatalf("并发额度耗尽时第二个调用应立即拒绝：%v", err)
	}
	if requests.Load() != 1 || accepted.Load() != 1 {
		close(release)
		t.Fatalf("额度外调用不得排队/建连接：request=%d connection=%d", requests.Load(), accepted.Load())
	}
	close(release)
	if err := <-first; err != nil {
		t.Fatalf("首个 RPC 失败：%v", err)
	}
}

func TestCloseContextStopsAdmissionBeforeHonoringDeadline(t *testing.T) {
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	server.EnableHTTP2 = true
	server.StartTLS()
	defer server.Close()
	conn, err := New(Config{Endpoint: server.URL, TLS: testTLSConfig(server), APIKey: "test-key", MaxInflight: 1, Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := conn.CloseContext(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("CloseContext 应尊重调用方关闭期限：%v", err)
	}
	if err := conn.Invoke(context.Background(), "/rivetmq.api.v1.Admin/DescribeCluster", &apiv1.DescribeClusterRequest{ClusterUid: "c"}, new(apiv1.DescribeClusterResponse)); !errors.Is(err, ErrClosed) {
		t.Fatalf("关闭阶段必须拒绝后续 Invoke：%v", err)
	}
}

func TestCloseContextCancelsAndJoinsActualInvoke(t *testing.T) {
	entered := make(chan struct{})
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		close(entered)
		<-r.Context().Done()
	}))
	server.EnableHTTP2 = true
	server.StartTLS()
	defer server.Close()
	conn, err := New(Config{Endpoint: server.URL, TLS: testTLSConfig(server), APIKey: "test-key", MaxInflight: 1, Timeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	invokeDone := make(chan error, 1)
	go func() {
		invokeDone <- conn.Invoke(context.Background(), "/rivetmq.api.v1.Admin/DescribeCluster", &apiv1.DescribeClusterRequest{ClusterUid: "c"}, new(apiv1.DescribeClusterResponse))
	}()
	select {
	case <-entered:
	case <-time.After(time.Second):
		_ = conn.Close()
		t.Fatal("Invoke 未到达服务端")
	}
	closeDone := make(chan error, 1)
	go func() { closeDone <- conn.CloseContext(context.Background()) }()
	if err := <-invokeDone; !errors.Is(err, ErrOutcomeUnknown) {
		t.Fatalf("关闭已接纳的调用应返回 UNKNOWN：%v", err)
	}
	if err := <-closeDone; err != nil {
		t.Fatalf("CloseContext 应在实际 Invoke 退出后完成：%v", err)
	}
	if err := conn.Invoke(context.Background(), "/rivetmq.api.v1.Admin/DescribeCluster", &apiv1.DescribeClusterRequest{ClusterUid: "c"}, new(apiv1.DescribeClusterResponse)); !errors.Is(err, ErrClosed) {
		t.Fatalf("CloseContext 完成后不得重新接纳调用：%v", err)
	}
}

func TestNewStreamIsUnsupportedWithoutNetwork(t *testing.T) {
	conn := &Conn{}
	if _, err := conn.NewStream(context.Background(), &grpc.StreamDesc{}, "/stream"); err != ErrUnsupported {
		t.Fatalf("NewStream 必须明确拒绝：%v", err)
	}
}

func TestNewRejectsNonTLS13OrNonAuthorityEndpoint(t *testing.T) {
	for _, endpoint := range []string{"http://localhost:9000", "https://localhost:9000/path", "https://localhost", "https://user@localhost:9000", "https://localhost:no-port"} {
		if _, err := New(Config{Endpoint: endpoint, TLS: &tls.Config{MinVersion: tls.VersionTLS13}, APIKey: "test-key", MaxInflight: 1, Timeout: time.Second}); err == nil {
			t.Errorf("非法 endpoint 应拒绝：%q", endpoint)
		}
	}
	if _, err := New(Config{Endpoint: "https://localhost:9000", TLS: &tls.Config{MinVersion: tls.VersionTLS12}, APIKey: "test-key", MaxInflight: 1, Timeout: time.Second}); err == nil {
		t.Fatal("未强制 TLS 1.3 的配置应拒绝")
	}
	if _, err := New(Config{Endpoint: "https://localhost:9000", TLS: &tls.Config{MinVersion: tls.VersionTLS13, InsecureSkipVerify: true}, APIKey: "test-key", MaxInflight: 1, Timeout: time.Second}); err == nil {
		t.Fatal("跳过证书验证的配置应拒绝")
	}
}

func TestNewRejectsUnboundedBudgets(t *testing.T) {
	base := Config{Endpoint: "https://localhost:9000", TLS: &tls.Config{MinVersion: tls.VersionTLS13}, APIKey: "test-key", MaxInflight: 1, Timeout: time.Second}
	cases := []Config{
		{Endpoint: base.Endpoint, TLS: base.TLS, APIKey: base.APIKey, MaxInflight: hardMaxInflight + 1, Timeout: base.Timeout},
		{Endpoint: base.Endpoint, TLS: base.TLS, APIKey: base.APIKey, MaxInflight: 1, Timeout: hardMaxRPCTimeout + 1},
		{Endpoint: base.Endpoint, TLS: base.TLS, APIKey: base.APIKey, MaxInflight: 1, Timeout: base.Timeout, MaxRequestBytes: hardMaxRequestBytes + 1},
		{Endpoint: base.Endpoint, TLS: base.TLS, APIKey: base.APIKey, MaxInflight: 1, Timeout: base.Timeout, MaxResponseBytes: hardMaxResponseBytes + 1},
		{Endpoint: base.Endpoint, TLS: base.TLS, APIKey: base.APIKey, MaxInflight: 1, Timeout: base.Timeout, MaxMetadataBytes: hardMaxMetadataBytes + 1},
	}
	for i, config := range cases {
		if _, err := New(config); err == nil {
			t.Errorf("第 %d 个超出硬上限的预算必须拒绝", i)
		}
	}
}

func TestConfigFormattingRedactsAPIKey(t *testing.T) {
	const secret = "API_KEY_SENTINEL_8d3a"
	config := Config{Endpoint: "https://localhost:443", APIKey: secret, MaxInflight: 2, Timeout: time.Second}
	jsonBytes, err := json.Marshal(config)
	if err != nil {
		t.Fatal(err)
	}
	formatted := fmt.Sprintf("%v|%+v|%#v|%s", config, config, config, jsonBytes)
	if strings.Contains(formatted, secret) {
		t.Fatalf("配置格式化泄露 API Key: %s", formatted)
	}
}
