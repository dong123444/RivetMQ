package rpcclient

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"golang.org/x/net/http2"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type frameFailureServer struct {
	endpoint string
	tls      *tls.Config
	streams  atomic.Int32
	conns    atomic.Int32
	close    func()
	listener net.Listener
	mu       sync.Mutex
	active   map[net.Conn]struct{}
	workers  sync.WaitGroup
	closeOne sync.Once
}

func startFrameFailureServer(t *testing.T, failure string) *frameFailureServer {
	t.Helper()
	certSource := httptest.NewUnstartedServer(nil)
	certSource.EnableHTTP2 = true
	certSource.StartTLS()
	certificate := certSource.TLS.Certificates[0]
	roots := x509.NewCertPool()
	roots.AddCert(certSource.Certificate())
	certSource.Close()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	tlsListener := tls.NewListener(listener, &tls.Config{
		MinVersion:   tls.VersionTLS13,
		Certificates: []tls.Certificate{certificate},
		NextProtos:   []string{"h2"},
	})
	server := &frameFailureServer{
		endpoint: "https://" + listener.Addr().String(),
		tls:      &tls.Config{MinVersion: tls.VersionTLS13, RootCAs: roots},
		listener: tlsListener,
		active:   make(map[net.Conn]struct{}),
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			conn, err := tlsListener.Accept()
			if err != nil {
				server.workers.Wait()
				return
			}
			server.conns.Add(1)
			server.workers.Add(1)
			go func(conn net.Conn) {
				defer server.workers.Done()
				server.serveFrameConn(conn, failure)
			}(conn)
		}
	}()
	server.close = func() {
		server.closeOne.Do(func() {
			_ = tlsListener.Close()
			server.mu.Lock()
			for conn := range server.active {
				_ = conn.Close()
			}
			server.mu.Unlock()
		})
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Error("HTTP/2 帧服务端未退出")
		}
	}
	t.Cleanup(server.close)
	return server
}

func (s *frameFailureServer) serveFrameConn(conn net.Conn, failure string) {
	s.mu.Lock()
	s.active[conn] = struct{}{}
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		delete(s.active, conn)
		s.mu.Unlock()
		_ = conn.Close()
	}()
	_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
	secure := conn.(*tls.Conn)
	if secure.Handshake() != nil {
		return
	}
	if negotiated := secure.ConnectionState().NegotiatedProtocol; negotiated != "h2" {
		return
	}
	const clientPreface = "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"
	preface := make([]byte, len(clientPreface))
	if _, err := io.ReadFull(secure, preface); err != nil || !bytes.Equal(preface, []byte(clientPreface)) {
		return
	}
	framer := http2.NewFramer(secure, secure)
	if err := framer.WriteSettings(); err != nil {
		return
	}
	seenHeaders := make(map[uint32]struct{})
	for {
		frame, err := framer.ReadFrame()
		if err != nil {
			return
		}
		switch value := frame.(type) {
		case *http2.SettingsFrame:
			if !value.IsAck() {
				_ = framer.WriteSettingsAck()
			}
		case *http2.HeadersFrame:
			s.streams.Add(1)
			seenHeaders[value.StreamID] = struct{}{}
			if value.StreamEnded() && failRequestStream(framer, failure, value.StreamID) {
				return
			}
		case *http2.DataFrame:
			if _, ok := seenHeaders[value.StreamID]; ok && value.StreamEnded() {
				// 先完整接收客户端 unary body，再注入故障帧，证明服务端已收到真实请求帧。
				if failRequestStream(framer, failure, value.StreamID) {
					return
				}
			}
		}
	}
}

func failRequestStream(framer *http2.Framer, failure string, streamID uint32) bool {
	switch failure {
	case "refused":
		_ = framer.WriteRSTStream(streamID, http2.ErrCodeRefusedStream)
		return true
	case "goaway-zero":
		_ = framer.WriteGoAway(0, http2.ErrCodeNo, nil)
		return true
	case "goaway-includes-stream":
		_ = framer.WriteGoAway(streamID, http2.ErrCodeNo, nil)
		return true
	default:
		return false
	}
}

func TestInvokeRefusedStreamDoesNotRetry(t *testing.T) {
	testSingleFailureFrame(t, "refused")
}

func TestInvokeGoAwayDoesNotRetryPastLastStreamID(t *testing.T) {
	t.Run("last_stream_id_zero", func(t *testing.T) { testSingleFailureFrame(t, "goaway-zero") })
	t.Run("last_stream_id_includes_request", func(t *testing.T) { testSingleFailureFrame(t, "goaway-includes-stream") })
}

func testSingleFailureFrame(t *testing.T, failure string) {
	t.Helper()
	server := startFrameFailureServer(t, failure)
	conn, err := New(Config{Endpoint: server.endpoint, TLS: server.tls, APIKey: "test-key", MaxInflight: 1, Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	err = conn.Invoke(context.Background(), "/rivetmq.api.v1.Admin/DescribeCluster", &apiv1.DescribeClusterRequest{ClusterUid: "cluster"}, new(apiv1.DescribeClusterResponse))
	if !errors.Is(err, ErrOutcomeUnknown) {
		t.Fatalf("无完整业务响应必须映射 UNKNOWN：%v", err)
	}
	if got := server.streams.Load(); got != 1 {
		t.Fatalf("一次 Invoke 遇到 %s 帧后必须只发一个请求流，实际=%d", failure, got)
	}
	if got := server.conns.Load(); got != 1 {
		t.Fatalf("一次 Invoke 遇到 %s 帧后不得建立额外连接，实际=%d", failure, got)
	}
}

// TestTrailersOnlyRejectsAmbiguousOrIncompleteResponses 不把不完整或歧义响应当成可靠状态。
func TestTrailersOnlyRejectsAmbiguousOrIncompleteResponses(t *testing.T) {
	for _, tc := range []struct {
		name    string
		headers []string
		trailer string
		body    []byte
	}{
		{name: "duplicate", headers: []string{"7", "14"}},
		{name: "both-locations", headers: []string{"7"}, trailer: "7"},
		{name: "with-body", headers: []string{"7"}, body: marshalFrame(nil)},
		{name: "ok-without-message", headers: []string{"0"}},
		{name: "missing"}, {name: "negative", headers: []string{"-1"}},
		{name: "leading-zero", headers: []string{"07"}}, {name: "out-of-range", headers: []string{"17"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				calls.Add(1)
				w.Header().Set("Content-Type", grpcContentType)
				for _, v := range tc.headers {
					w.Header().Add("Grpc-Status", v)
				}
				if tc.trailer != "" {
					w.Header().Add("Trailer", "Grpc-Status")
				}
				w.WriteHeader(http.StatusOK)
				if len(tc.body) > 0 {
					_, _ = w.Write(tc.body)
				}
				if tc.trailer != "" {
					w.Header().Set("Grpc-Status", tc.trailer)
				}
			}))
			server.EnableHTTP2 = true
			server.StartTLS()
			defer server.Close()
			conn, err := New(Config{Endpoint: server.URL, TLS: testTLSConfig(server), APIKey: "test-key", MaxInflight: 1, Timeout: time.Second})
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			reply := &apiv1.DescribeClusterResponse{ClusterUid: "unchanged"}
			err = conn.Invoke(context.Background(), "/rivetmq.api.v1.Admin/DescribeCluster", &apiv1.DescribeClusterRequest{ClusterUid: "c"}, reply)
			if !errors.Is(err, ErrOutcomeUnknown) || status.Code(err) != codes.Unknown || reply.GetClusterUid() != "unchanged" || calls.Load() != 1 {
				t.Fatalf("歧义响应必须裸UNKNOWN且不改响应/不重发: code=%s err=%v calls=%d", status.Code(err), err, calls.Load())
			}
		})
	}
}
