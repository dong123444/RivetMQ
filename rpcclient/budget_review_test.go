package rpcclient

import (
	"context"
	"encoding/binary"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/runtime/protoiface"
)

// TestProtocolResponseBudgetAllowsSeparateGrpcFrame 验证协议消息预算不被五字节帧头侵占。
func TestProtocolResponseBudgetAllowsSeparateGrpcFrame(t *testing.T) {
	const limit = 128
	message := &apiv1.DescribeClusterResponse{ClusterUid: strings.Repeat("a", 126)}
	payload, err := proto.Marshal(message)
	if err != nil || len(payload) != limit {
		t.Fatalf("独立编码边界夹具错误：bytes=%d err=%v", len(payload), err)
	}
	frame := make([]byte, 5+len(payload))
	binary.BigEndian.PutUint32(frame[1:5], uint32(len(payload)))
	copy(frame[5:], payload)
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/grpc")
		w.Header().Set("Trailer", "Grpc-Status")
		_, _ = w.Write(frame)
		w.Header().Set("Grpc-Status", "0")
	}))
	server.EnableHTTP2 = true
	server.StartTLS()
	defer server.Close()
	conn, err := New(Config{Endpoint: server.URL, TLS: testTLSConfig(server), APIKey: "review-test-key", MaxInflight: 1, Timeout: time.Second, MaxResponseBytes: limit})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	var response apiv1.DescribeClusterResponse
	err = conn.Invoke(context.Background(), "/rivetmq.api.v1.Admin/DescribeCluster", &apiv1.DescribeClusterRequest{ClusterUid: "a"}, &response)
	if err != nil {
		t.Fatalf("完整协议响应恰好达到预算时必须成功，gRPC帧头另计：%v", err)
	}
	if response.GetClusterUid() != message.GetClusterUid() {
		t.Fatal("预算边界响应没有完整解码")
	}
}

// 记录实际编码调用，区分编码前拒绝和分配完请求体后才拒绝。
type observedRequest struct {
	protoreflect.Message
	marshaled bool
}

func (r *observedRequest) ProtoReflect() protoreflect.Message { return r }

func (r *observedRequest) ProtoMethods() *protoiface.Methods {
	return &protoiface.Methods{
		Size: func(protoiface.SizeInput) protoiface.SizeOutput {
			return protoiface.SizeOutput{Size: proto.Size(r.Message.Interface())}
		},
		Marshal: func(in protoiface.MarshalInput) (protoiface.MarshalOutput, error) {
			r.marshaled = true
			buf, err := proto.MarshalOptions{}.MarshalAppend(in.Buf, r.Message.Interface())
			return protoiface.MarshalOutput{Buf: buf}, err
		},
	}
}

// TestInvokeRequestBudgetChecksEncodedSizeBoundary 验证请求体恰好达到预算可发送，超出一字节则在编码前拒绝。
func TestInvokeRequestBudgetChecksEncodedSizeBoundary(t *testing.T) {
	request := &apiv1.DescribeClusterRequest{ClusterUid: strings.Repeat("a", 32)}
	limit := proto.Size(request)
	observed := make(chan struct{}, 1)
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		observed <- struct{}{}
		w.Header().Set("Content-Type", "application/grpc")
		w.Header().Set("Trailer", "Grpc-Status")
		_, _ = w.Write([]byte{0, 0, 0, 0, 0})
		w.Header().Set("Grpc-Status", "0")
	}))
	server.EnableHTTP2 = true
	server.StartTLS()
	defer server.Close()
	conn, err := New(Config{Endpoint: server.URL, TLS: testTLSConfig(server), APIKey: "review-test-key", MaxInflight: 1, Timeout: time.Second, MaxRequestBytes: limit})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	if err := conn.Invoke(context.Background(), "/rivetmq.api.v1.Admin/DescribeCluster", request, new(apiv1.DescribeClusterResponse)); err != nil {
		t.Fatalf("请求体恰好达到预算时应成功：%v", err)
	}
	select {
	case <-observed:
	default:
		t.Fatal("预算边界请求未抵达服务端")
	}

	tooLarge := &observedRequest{Message: (&apiv1.DescribeClusterRequest{ClusterUid: strings.Repeat("a", 33)}).ProtoReflect()}
	if err := conn.Invoke(context.Background(), "/rivetmq.api.v1.Admin/DescribeCluster", tooLarge, new(apiv1.DescribeClusterResponse)); err != ErrInvalidArgument {
		t.Fatalf("超出预算的请求应返回 ErrInvalidArgument，得到 %v", err)
	}
	if tooLarge.marshaled {
		t.Fatal("超出预算的请求不应进行完整编码")
	}
	select {
	case <-observed:
		t.Fatal("超出预算的请求不应发送到服务端")
	default:
	}
}

// TestInvokePropagatesOnlyW3CTraceContext 使SDK调用和Broker调用可在同一条trace中关联。
func TestInvokePropagatesOnlyW3CTraceContext(t *testing.T) {
	const parent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	traceID, _ := trace.TraceIDFromHex("4bf92f3577b34da6a3ce929d0e0e4736")
	spanID, _ := trace.SpanIDFromHex("00f067aa0ba902b7")
	state, _ := trace.ParseTraceState("vendor=sampled")
	ctx := trace.ContextWithSpanContext(context.Background(), trace.NewSpanContext(trace.SpanContextConfig{TraceID: traceID, SpanID: spanID, TraceFlags: trace.FlagsSampled, TraceState: state}))
	observed := make(chan [2]string, 1)
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		observed <- [2]string{req.Header.Get("traceparent"), req.Header.Get("tracestate")}
		w.Header().Set("Content-Type", "application/grpc")
		w.Header().Set("Trailer", "Grpc-Status")
		_, _ = w.Write([]byte{0, 0, 0, 0, 0})
		w.Header().Set("Grpc-Status", "0")
	}))
	server.EnableHTTP2 = true
	server.StartTLS()
	defer server.Close()
	conn, err := New(Config{Endpoint: server.URL, TLS: testTLSConfig(server), APIKey: "review-test-key", MaxInflight: 1, Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	err = conn.Invoke(ctx, "/rivetmq.api.v1.Admin/DescribeCluster", &apiv1.DescribeClusterRequest{ClusterUid: "a"}, new(apiv1.DescribeClusterResponse))
	if err != nil {
		t.Fatal(err)
	}
	got := <-observed
	if got[0] != parent || got[1] != "vendor=sampled" {
		t.Fatalf("真实HTTP/2请求缺少受限W3C上下文：parent=%q state=%q", got[0], got[1])
	}
}
