package rpcclient

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"
)

type interopAdmin interface {
	DescribeCluster(context.Context, *apiv1.DescribeClusterRequest) (*apiv1.DescribeClusterResponse, error)
}

type interopAdminServer struct {
	failure error
	calls   *atomic.Int32
}

func (s interopAdminServer) DescribeCluster(_ context.Context, request *apiv1.DescribeClusterRequest) (*apiv1.DescribeClusterResponse, error) {
	if s.calls != nil {
		s.calls.Add(1)
	}
	if s.failure != nil {
		return nil, s.failure
	}
	return &apiv1.DescribeClusterResponse{ClusterUid: request.GetClusterUid()}, nil
}

func newInteropConnection(t *testing.T, service interopAdminServer) *Conn {
	t.Helper()
	certSource := httptest.NewUnstartedServer(nil)
	certSource.StartTLS()
	certificate := certSource.TLS.Certificates[0]
	roots := x509.NewCertPool()
	roots.AddCert(certSource.Certificate())
	certSource.Close()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	serverTLS := &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{certificate}}
	grpcServer := grpc.NewServer(grpc.Creds(credentials.NewTLS(serverTLS)))
	grpcServer.RegisterService(&grpc.ServiceDesc{
		ServiceName: "rivetmq.api.v1.Admin",
		HandlerType: (*interopAdmin)(nil),
		Methods: []grpc.MethodDesc{{
			MethodName: "DescribeCluster",
			Handler: func(server any, ctx context.Context, decode func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
				request := new(apiv1.DescribeClusterRequest)
				if err := decode(request); err != nil {
					return nil, err
				}
				if interceptor == nil {
					return server.(interopAdmin).DescribeCluster(ctx, request)
				}
				info := &grpc.UnaryServerInfo{Server: server, FullMethod: "/rivetmq.api.v1.Admin/DescribeCluster"}
				handler := func(ctx context.Context, value any) (any, error) {
					return server.(interopAdmin).DescribeCluster(ctx, value.(*apiv1.DescribeClusterRequest))
				}
				return interceptor(ctx, request, info, handler)
			},
		}},
	}, service)
	go func() { _ = grpcServer.Serve(listener) }()
	t.Cleanup(func() {
		grpcServer.Stop()
		_ = listener.Close()
	})

	conn, err := New(Config{
		Endpoint:    "https://" + listener.Addr().String(),
		TLS:         &tls.Config{MinVersion: tls.VersionTLS13, RootCAs: roots},
		APIKey:      "test-key",
		MaxInflight: 1,
		Timeout:     2 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func TestInvokeInteroperatesWithStandardGRPCUnaryServer(t *testing.T) {
	conn := newInteropConnection(t, interopAdminServer{})
	response := new(apiv1.DescribeClusterResponse)
	if err := conn.Invoke(context.Background(), "/rivetmq.api.v1.Admin/DescribeCluster", &apiv1.DescribeClusterRequest{ClusterUid: "cluster-interop"}, response); err != nil {
		t.Fatalf("标准 grpc-go unary server 调用失败: %v", err)
	}
	if response.GetClusterUid() != "cluster-interop" {
		t.Fatalf("标准 grpc-go server 响应不匹配：%v", response)
	}
}

// TestInvokeStandardTrailersOnlyPreservesStatus 保持UNKNOWN同时保留标准服务端的安全状态码。
func TestInvokeStandardTrailersOnlyPreservesStatus(t *testing.T) {
	for _, code := range []codes.Code{codes.Unavailable, codes.PermissionDenied, codes.Unauthenticated, codes.ResourceExhausted} {
		t.Run(code.String(), func(t *testing.T) {
			var calls atomic.Int32
			conn := newInteropConnection(t, interopAdminServer{failure: status.Error(code, "private-error-marker"), calls: &calls})
			reply := &apiv1.DescribeClusterResponse{ClusterUid: "unchanged"}
			err := conn.Invoke(context.Background(), "/rivetmq.api.v1.Admin/DescribeCluster", &apiv1.DescribeClusterRequest{ClusterUid: "c"}, reply)
			if !errors.Is(err, ErrOutcomeUnknown) || status.Code(err) != code {
				t.Fatalf("标准即时错误应保留UNKNOWN及code=%s，got=%s err=%v", code, status.Code(err), err)
			}
			if calls.Load() != 1 || reply.GetClusterUid() != "unchanged" || strings.Contains(err.Error(), "private-error-marker") {
				t.Fatalf("改变发送次数、响应或泄露敏感详情: calls=%d reply=%s err=%v", calls.Load(), reply.GetClusterUid(), err)
			}
		})
	}
}
