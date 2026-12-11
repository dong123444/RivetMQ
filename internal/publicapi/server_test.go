package publicapi

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/meta"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

type testBackend struct {
	clientCalls atomic.Int32
	adminCalls  atomic.Int32
	entered     chan struct{}
	release     chan struct{}
	claim       func(*apiv1.ClaimRequest) (proto.Message, error)
}

func (b *testBackend) AuthenticateAPIKeyForUse(raw string, _ meta.AuthorityUse) (auth.Session, error) {
	if raw != "test-key" {
		return auth.Session{}, auth.ErrUnauthenticated
	}
	return auth.Session{}, nil
}

func (b *testBackend) ClientRPC(_ context.Context, _ auth.Session, method string, request proto.Message) (proto.Message, error) {
	b.clientCalls.Add(1)
	if method == apiv1.Client_Publish_FullMethodName {
		if publish, ok := request.(*apiv1.PublishRequest); !ok || publish.GetTarget() == nil {
			return nil, status.Error(codes.InvalidArgument, "target is required")
		}
		if b.entered != nil {
			select {
			case b.entered <- struct{}{}:
			default:
			}
			<-b.release
		}
		return &apiv1.PublishResponse{}, nil
	}
	if method == apiv1.Client_ACK_FullMethodName {
		return &apiv1.ACKResponse{}, nil
	}
	if method == apiv1.Client_Claim_FullMethodName && b.claim != nil {
		return b.claim(request.(*apiv1.ClaimRequest))
	}
	return nil, status.Error(codes.Unimplemented, "test backend method not implemented")
}

func (b *testBackend) AdminRPC(context.Context, auth.Session, string, proto.Message) (proto.Message, error) {
	b.adminCalls.Add(1)
	return &apiv1.DescribeClusterResponse{}, nil
}

type testTLS struct {
	server *httptest.Server
	config *tls.Config
	roots  *x509.CertPool
}

func newTestTLS(t *testing.T) testTLS {
	t.Helper()
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	server.StartTLS()
	t.Cleanup(server.Close)
	roots := x509.NewCertPool()
	roots.AddCert(server.Certificate())
	return testTLS{
		server: server,
		config: &tls.Config{Certificates: server.TLS.Certificates, MinVersion: tls.VersionTLS13},
		roots:  roots,
	}
}

func testOptions(t *testing.T, backend Backend, limits Limits) (Options, *x509.CertPool) {
	t.Helper()
	cert := newTestTLS(t)
	makeListener := func(ip, endpoint string) ListenerOptions {
		config := cert.config.Clone()
		return ListenerOptions{
			ListenAddress:     net.JoinHostPort(ip, "0"),
			AdvertiseEndpoint: endpoint,
			TLS:               config,
			Limits:            limits,
		}
	}
	return Options{
		Client:  makeListener("127.0.0.1", "https://client.example:9001"),
		Admin:   makeListener("127.0.0.2", "https://admin.example:9002"),
		HTTP:    makeListener("127.0.0.3", "https://http.example:9003"),
		Backend: backend,
	}, cert.roots
}

func testLimits() Limits {
	return Limits{
		MaxConnections: 8, MaxHandlers: 8, MaxRecvMsgBytes: 1024, MaxSendMsgBytes: 4096,
		MaxMetadataBytes: 1024, MaxInFlightBytes: 8192,
		P1ReserveHandlers: 1, P1ReserveBytes: 1024, P2ReserveHandlers: 1, P2ReserveBytes: 1024,
	}
}

func startTestServer(t *testing.T, backend Backend, limits Limits) (*Server, *x509.CertPool) {
	t.Helper()
	options, roots := testOptions(t, backend, limits)
	server, err := New(options)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if endpoints := server.Endpoints(); endpoints != (EndpointSet{}) {
		t.Fatalf("endpoints published before bind: %+v", endpoints)
	}
	if err := server.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { _ = server.Close(context.Background()) })
	return server, roots
}

func dialTestClient(t *testing.T, server *Server, roots *x509.CertPool) (*grpc.ClientConn, apiv1.ClientClient) {
	t.Helper()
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
	t.Cleanup(func() { _ = connection.Close() })
	return connection, apiv1.NewClientClient(connection)
}

func authenticated(ctx context.Context) context.Context {
	return metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer test-key")
}

func TestPublicEndpointsAppearOnlyAfterAllListenersBind(t *testing.T) {
	backend := &testBackend{}
	server, roots := startTestServer(t, backend, testLimits())
	endpoints := server.Endpoints()
	if endpoints.Client != "https://client.example:9001" || endpoints.Admin != "https://admin.example:9002" || endpoints.HTTP != "https://http.example:9003" {
		t.Fatalf("unexpected endpoints: %+v", endpoints)
	}
	addresses := map[string]bool{}
	for _, listener := range server.listeners {
		if addresses[listener.Addr().String()] {
			t.Fatalf("listeners share address %q", listener.Addr())
		}
		addresses[listener.Addr().String()] = true
	}
	client := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots, ServerName: "example.com", MinVersion: tls.VersionTLS13}}}
	response, err := client.Get("https://" + server.listeners[2].Addr().String() + "/healthz")
	if err != nil {
		t.Fatalf("GET healthz: %v", err)
	}
	_ = response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("health status = %d", response.StatusCode)
	}
}

func TestTypedRPCRequiresAPIKeyAndUnknownCommandNeverReachesBackend(t *testing.T) {
	backend := &testBackend{}
	server, roots := startTestServer(t, backend, testLimits())
	connection, client := dialTestClient(t, server, roots)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_, err := client.Publish(ctx, &apiv1.PublishRequest{Target: &apiv1.QueueTarget{}})
	if status.Code(err) != codes.Unauthenticated {
		t.Fatalf("unauthenticated Publish code = %v, err=%v", status.Code(err), err)
	}
	if got := backend.clientCalls.Load(); got != 0 {
		t.Fatalf("unauthenticated request reached backend %d times", got)
	}
	var output wrapperspb.BytesValue
	err = connection.Invoke(authenticated(ctx), "/rivetmq.api.v1.Admin/GenericCommand", &wrapperspb.BytesValue{}, &output)
	if status.Code(err) != codes.Unimplemented {
		t.Fatalf("unknown method code = %v, err=%v", status.Code(err), err)
	}
	if got := backend.adminCalls.Load(); got != 0 {
		t.Fatalf("unknown method reached admin backend %d times", got)
	}
}

func TestClaimResultsIncludeGRPCErrorsAndAdmissionRejections(t *testing.T) {
	cases := []struct {
		response *apiv1.ClaimResponse
		code     codes.Code
		result   string
	}{
		{response: &apiv1.ClaimResponse{Result: &apiv1.OperationResult{Code: apiv1.ResultCode_RESULT_CODE_OUTCOME_UNKNOWN}}, result: "unknown"},
		{response: &apiv1.ClaimResponse{Result: &apiv1.OperationResult{Code: apiv1.ResultCode_RESULT_CODE_NOT_LEADER}}, result: "not_leader"},
		{code: codes.DeadlineExceeded, result: "deadline_exceeded"},
		{code: codes.Canceled, result: "canceled"},
		{code: codes.Internal, result: "internal"},
		{code: codes.ResourceExhausted, result: "resource_exhausted"},
	}
	backend := &testBackend{claim: func(request *apiv1.ClaimRequest) (proto.Message, error) {
		test := cases[request.GetMaxMessages()-1]
		return test.response, status.Error(test.code, "claim result fixture")
	}}
	options, roots := testOptions(t, backend, testLimits())
	results := make(chan string, len(cases)+4)
	options.ObserveClaimResult = func(result string, duration time.Duration, reason string) {
		if duration < 0 {
			t.Error("领取请求时长为负数")
		}
		if reason != "" {
			result += "/" + reason
		}
		results <- result
	}
	server, err := New(options)
	if err != nil {
		t.Fatal(err)
	}
	if err := server.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = server.Close(context.Background()) })
	_, client := dialTestClient(t, server, roots)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	claim := func(ctx context.Context, maxMessages uint32, code codes.Code, result string) {
		t.Helper()
		if _, err := client.Claim(ctx, &apiv1.ClaimRequest{MaxMessages: maxMessages}); status.Code(err) != code {
			t.Fatalf("Claim 返回 %v，期望 %s", err, code)
		}
		select {
		case got := <-results:
			if got != result {
				t.Fatalf("领取请求结果为 %s，期望 %s", got, result)
			}
		case <-ctx.Done():
			t.Fatalf("未观测到领取请求结果 %s: %v", result, ctx.Err())
		}
	}
	for i, test := range cases {
		claim(authenticated(ctx), uint32(i+1), test.code, test.result)
	}
	claim(ctx, 1, codes.Unauthenticated, "unauthenticated")
	var reservations []*lease
	for {
		reservation, acquireErr := server.clientAdmission.acquire(priorityP2)
		if acquireErr != nil {
			break
		}
		reservations = append(reservations, reservation)
		defer reservation.release()
	}
	claim(authenticated(ctx), 1, codes.ResourceExhausted, "resource_exhausted/listener")
	for _, reservation := range reservations {
		reservation.release()
	}
	if _, err := client.ACK(authenticated(ctx), &apiv1.ACKRequest{}); err != nil {
		t.Fatal(err)
	}
	if err := server.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if len(results) != 0 || backend.clientCalls.Load() != int32(len(cases)+1) {
		t.Fatalf("出现重复计数、非领取计数或入口拒绝进入后端: extra=%d calls=%d", len(results), backend.clientCalls.Load())
	}
}

func TestP2SaturationLeavesP1HandlerReserve(t *testing.T) {
	backend := &testBackend{entered: make(chan struct{}, 1), release: make(chan struct{})}
	limits := testLimits()
	limits.MaxHandlers = 2
	limits.MaxInFlightBytes = 2048
	limits.P1ReserveHandlers = 1
	limits.P1ReserveBytes = 1024
	limits.P2ReserveHandlers = 0
	limits.P2ReserveBytes = 0
	server, roots := startTestServer(t, backend, limits)
	_, client := dialTestClient(t, server, roots)
	ctx, cancel := context.WithTimeout(authenticated(context.Background()), 5*time.Second)
	defer cancel()
	publishDone := make(chan error, 1)
	go func() {
		_, err := client.Publish(ctx, &apiv1.PublishRequest{Target: &apiv1.QueueTarget{}})
		publishDone <- err
	}()
	select {
	case <-backend.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("Publish did not enter backend")
	}
	if _, err := client.ACK(ctx, &apiv1.ACKRequest{}); err != nil {
		t.Fatalf("P1 ACK failed while P2 was active: %v", err)
	}
	close(backend.release)
	if err := <-publishDone; err != nil {
		t.Fatalf("Publish: %v", err)
	}
}

func TestCloseWaitsForHandlerThatIgnoresCancellation(t *testing.T) {
	backend := &testBackend{entered: make(chan struct{}, 1), release: make(chan struct{})}
	server, roots := startTestServer(t, backend, testLimits())
	_, client := dialTestClient(t, server, roots)
	ctx, cancel := context.WithTimeout(authenticated(context.Background()), 5*time.Second)
	defer cancel()
	rpcDone := make(chan error, 1)
	go func() {
		_, err := client.Publish(ctx, &apiv1.PublishRequest{Target: &apiv1.QueueTarget{}})
		rpcDone <- err
	}()
	select {
	case <-backend.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("Publish did not enter backend")
	}
	closeCtx, closeCancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	err := server.Close(closeCtx)
	closeCancel()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Close error = %v, want deadline exceeded", err)
	}
	if endpoints := server.Endpoints(); endpoints != (EndpointSet{}) {
		t.Fatalf("endpoints remain published during close: %+v", endpoints)
	}
	close(backend.release)
	if err := server.Close(context.Background()); err != nil {
		t.Fatalf("Close after handler exit: %v", err)
	}
	<-rpcDone
}

func TestInvalidTypedTargetIsRejectedByBackend(t *testing.T) {
	backend := &testBackend{}
	server, roots := startTestServer(t, backend, testLimits())
	_, client := dialTestClient(t, server, roots)
	ctx, cancel := context.WithTimeout(authenticated(context.Background()), 3*time.Second)
	defer cancel()
	_, err := client.Publish(ctx, &apiv1.PublishRequest{})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("missing target code = %v, err=%v", status.Code(err), err)
	}
}
