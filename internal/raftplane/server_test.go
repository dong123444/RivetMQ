package raftplane

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/partition"
	"go.etcd.io/raft/v3/raftpb"
)

type initNetworkHandler struct {
	*testNetworkHandler
	init func(context.Context, string, InitRequest) (InitResponse, error)
}

type sessionNetworkHandler struct {
	*testNetworkHandler
	session func(context.Context, Peer, SessionRequest) (SessionResponse, error)
}

func (h *sessionNetworkHandler) HandleNodeSession(ctx context.Context, peer Peer, request SessionRequest) (SessionResponse, error) {
	return h.session(ctx, peer, request)
}

func TestSessionDynamicTLSCallerRemainsOutsideOrdinaryTrust(t *testing.T) {
	pair := testPair(t, "127.0.0.1:1")
	request, response := sessionFixture(ControlRegisterService)
	pair.client.MetaBootstrapDigest, pair.server.MetaBootstrapDigest = request.Bootstrap.MetaBootstrapDigest, request.Bootstrap.MetaBootstrapDigest
	caller := pair.server.Peers[0]
	caller.FaultDomain = ""
	pair.server.Peers = pair.server.Peers[1:]
	var admitted atomic.Bool
	pair.server.ResolveBootstrapPeer = func(context.Context, string) (Peer, error) {
		if !admitted.Load() {
			return Peer{}, context.Canceled
		}
		return caller, nil
	}
	var calls atomic.Int32
	h := &sessionNetworkHandler{testNetworkHandler: &testNetworkHandler{}, session: func(_ context.Context, peer Peer, req SessionRequest) (SessionResponse, error) {
		calls.Add(1)
		if peer != caller || req.Bootstrap != request.Bootstrap {
			return SessionResponse{}, context.Canceled
		}
		return response, nil
	}}
	server, err := Listen(pair.server, Limits{}, "127.0.0.1:0", h)
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close(context.Background())
	pair.client.Peers[1].Endpoint = server.Addr().String()
	client, err := NewClient(pair.client, Limits{})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close(context.Background())
	if _, err := client.Session(context.Background(), request); err == nil {
		t.Fatal("目录尚未允许的caller获得session")
	}
	admitted.Store(true)
	if _, err := client.Session(context.Background(), request); err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 1 {
		t.Fatal("会话写发生自动重试")
	}
	header := testHeader()
	header.FromNode, header.ToNode = "a", "b"
	if _, err := client.Control(context.Background(), header, ControlRequest{Kind: ControlInitProbe, Nonce: header.Nonce}); err == nil {
		t.Fatal("会话caller获得普通控制身份")
	}
	peer := pair.client.Peers[1]
	raw := bytes.Repeat([]byte("x"), nodeSessionRequestMaxBytes+1)
	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, endpointURL(peer)+nodeSessionPath, bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	resp, err := client.doForPeer(peer, req)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusRequestEntityTooLarge {
		t.Errorf("超大session请求返回%d", resp.StatusCode)
	}
	_ = resp.Body.Close()
	if calls.Load() != 1 {
		t.Fatal("超大请求进入handler")
	}
	for _, path := range []string{nodeSessionPath + "?", nodeSessionPath + "?q=1", nodeSessionPath + "/", "/node/%73ession/v1"} {
		w := httptest.NewRecorder()
		server.serveNodeSession(w, httptest.NewRequest(http.MethodPost, path, nil))
		if w.Code != http.StatusNotFound {
			t.Fatalf("错误session路径%s返回%d", path, w.Code)
		}
	}
}

func TestSessionResponseBoundedAndStrictlyValidated(t *testing.T) {
	for _, mode := range []string{"echo", "extra proof value", "oversized", "local control budget", "wrong target pin"} {
		t.Run(mode, func(t *testing.T) {
			pair := testPair(t, "127.0.0.1:1")
			request, response := sessionFixture(ControlAuthority)
			pair.client.MetaBootstrapDigest = request.Bootstrap.MetaBootstrapDigest
			if mode == "echo" {
				response.Bootstrap.Nonce[0]++
			}
			if mode == "extra proof value" {
				response.Control.Proof.Value.Node = &meta.NodeRecord{}
			}
			raw, err := json.Marshal(response)
			if err != nil {
				t.Fatal(err)
			}
			limits := Limits{}
			if mode == "oversized" {
				raw = bytes.Repeat([]byte("x"), nodeSessionResponseMaxBytes+1)
			}
			if mode == "local control budget" {
				limits.MaxControlBytes = 4096
				raw = bytes.Repeat([]byte("x"), 8192)
			}
			var calls atomic.Int32
			address := startCapabilityHTTPSTestServer(t, pair.server, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { calls.Add(1); _, _ = w.Write(raw) }))
			pair.client.Peers[1].Endpoint = address
			if mode == "wrong target pin" {
				pair.client.Peers[1].Fingerprint[0]++
			}
			client, err := NewClient(pair.client, limits)
			if err != nil {
				t.Fatal(err)
			}
			defer client.Close(context.Background())
			if _, err := client.Session(context.Background(), request); err == nil {
				t.Fatal("错误会话响应被接受")
			}
			wantCalls := int32(1)
			if mode == "wrong target pin" {
				wantCalls = 0
			}
			if calls.Load() != wantCalls {
				t.Fatalf("请求次数=%d，期望%d", calls.Load(), wantCalls)
			}
		})
	}
}

func TestSessionCloseTimeoutAndSharedHandlerBudget(t *testing.T) {
	for _, action := range []string{"client close", "server close", "timeout"} {
		t.Run(action, func(t *testing.T) {
			pair := testPair(t, "127.0.0.1:1")
			request, _ := sessionFixture(ControlRegisterService)
			pair.client.MetaBootstrapDigest, pair.server.MetaBootstrapDigest = request.Bootstrap.MetaBootstrapDigest, request.Bootstrap.MetaBootstrapDigest
			entered, exited := make(chan struct{}), make(chan struct{})
			h := &sessionNetworkHandler{testNetworkHandler: &testNetworkHandler{}, session: func(ctx context.Context, _ Peer, _ SessionRequest) (SessionResponse, error) {
				close(entered)
				defer close(exited)
				<-ctx.Done()
				return SessionResponse{}, ctx.Err()
			}}
			limits := Limits{MaxHandlers: 1}
			if action == "timeout" {
				limits.RequestTimeout = 100 * time.Millisecond
			}
			server, err := Listen(pair.server, limits, "127.0.0.1:0", h)
			if err != nil {
				t.Fatal(err)
			}
			defer server.Close(context.Background())
			pair.client.Peers[1].Endpoint = server.Addr().String()
			client, err := NewClient(pair.client, Limits{})
			if err != nil {
				t.Fatal(err)
			}
			defer client.Close(context.Background())
			done := make(chan error, 1)
			go func() { _, err := client.Session(context.Background(), request); done <- err }()
			select {
			case <-entered:
			case <-time.After(2 * time.Second):
				t.Fatal("session handler未开始")
			}
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			if action == "server close" {
				if _, err := client.Session(ctx, request); err == nil {
					t.Fatal("第二会话越过共享worker额度")
				}
				if err := server.Close(ctx); err != nil {
					t.Fatal(err)
				}
			}
			if action == "client close" {
				if err := client.Close(ctx); err != nil {
					t.Fatal(err)
				}
			}
			select {
			case <-exited:
			case <-ctx.Done():
				t.Fatal("session handler未退出")
			}
			select {
			case err := <-done:
				if err == nil {
					t.Fatal("取消会话返回成功")
				}
			case <-ctx.Done():
				t.Fatal("session client未退出")
			}
		})
	}
}

func TestWorkerBudgetReservesControlAdmissionWithoutIncreasingTotal(t *testing.T) {
	server := &Server{limits: Limits{MaxHandlers: 4}, workerSlots: make(chan struct{}, 3)}
	var ordinary []*httptest.ResponseRecorder
	for range 3 {
		w := httptest.NewRecorder()
		if !server.enterWorker(false, w) {
			t.Fatalf("普通请求提前被拒绝：%d %s", w.Code, w.Body.String())
		}
		ordinary = append(ordinary, w)
	}
	if server.workerTotal != 3 {
		t.Fatalf("普通请求占用=%d，期望3", server.workerTotal)
	}
	control := httptest.NewRecorder()
	if !server.enterWorker(true, control) {
		t.Fatalf("保留控制请求被拒绝：%d %s", control.Code, control.Body.String())
	}
	if server.workerTotal != 4 {
		t.Fatalf("总并发=%d，超过/未达到MaxHandlers=4", server.workerTotal)
	}
	blocked := httptest.NewRecorder()
	if server.enterWorker(true, blocked) || blocked.Code != http.StatusServiceUnavailable {
		t.Fatal("控制请求越过全局MaxHandlers上限")
	}
	for range ordinary {
		server.leaveWorker(false)
	}
	server.leaveWorker(true)
	if server.workerTotal != 0 || len(server.workerSlots) != 0 {
		t.Fatalf("释放后仍有worker：total=%d ordinary=%d", server.workerTotal, len(server.workerSlots))
	}
}

func TestWorkerBudgetRejectsAfterClose(t *testing.T) {
	server := &Server{limits: Limits{MaxHandlers: 2}, workerSlots: make(chan struct{}, 1), closing: true}
	for _, control := range []bool{false, true} {
		w := httptest.NewRecorder()
		if server.enterWorker(control, w) || w.Code != http.StatusServiceUnavailable {
			t.Fatalf("关闭后 control=%v 的请求仍入场", control)
		}
	}
	if server.workerTotal != 0 {
		t.Fatal("关闭后的拒绝改变了worker计数")
	}
}

func (h *initNetworkHandler) HandleNodeInit(ctx context.Context, peer string, request InitRequest) (InitResponse, error) {
	return h.init(ctx, peer, request)
}

func initNetworkPair(t *testing.T) (testNetworkPair, Peer, InitRequest) {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := l.Addr().String()
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	pair := testPair(t, address)
	pair.server.Peers[1].Endpoint = address
	request, _ := initFixture()
	pair.server.MetaBootstrapDigest, pair.client.MetaBootstrapDigest = request.MetaBootstrapDigest, request.MetaBootstrapDigest
	peer := pair.client.Peers[1]
	peer.FaultDomain = ""
	return pair, peer, request
}

func initNetworkResponse(request InitRequest, peer Peer) InitResponse {
	_, response := initFixture()
	response.Request = request
	response.Receipt.NodeUID = meta.NodeUID(request.ToNodeUID)
	response.Receipt.Revision = request.ExpectedRevision
	response.Receipt.BootID = request.ExpectedBootID
	response.Receipt.Nonce = request.Nonce
	response.Receipt.Endpoints.Raft = peer.Endpoint
	response.Receipt.Binding = meta.CertificateBinding{SAN: peer.SAN, Fingerprint: peer.Fingerprint}
	return response
}

func TestNodeInitUsesOneDirectoryCandidateWithoutOrdinaryTrust(t *testing.T) {
	pair, candidate, request := initNetworkPair(t)
	var calls atomic.Int32
	h := &initNetworkHandler{testNetworkHandler: &testNetworkHandler{}, init: func(_ context.Context, peer string, req InitRequest) (InitResponse, error) {
		calls.Add(1)
		if peer != "a" {
			return InitResponse{}, context.Canceled
		}
		return initNetworkResponse(req, candidate), nil
	}}
	server, err := Listen(pair.server, Limits{}, candidate.Endpoint, h)
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close(context.Background())
	// D 只作为此次目录候选，绝不安装到 controller 普通信任集合。
	pair.client.Peers = pair.client.Peers[:1]
	client, err := NewClient(pair.client, Limits{})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close(context.Background())
	if _, fixed := client.identity.peer(candidate.NodeUID); fixed {
		t.Fatal("测试候选意外成为静态peer")
	}
	if _, err := client.ProbeNode(context.Background(), candidate, request); err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 1 {
		t.Fatal("初始化挑战不是单次请求")
	}
	wrongPin := candidate
	wrongPin.Fingerprint[0]++
	if _, err := client.ProbeNode(context.Background(), wrongPin, request); err == nil {
		t.Fatal("错误目标TLS pin被接受")
	}
	if calls.Load() != 1 {
		t.Fatal("错pin请求进入handler")
	}
	header := testHeader()
	header.FromNode, header.ToNode = "a", "b"
	if _, err := client.Control(context.Background(), header, ControlRequest{Kind: ControlInitProbe, Nonce: header.Nonce}); err == nil {
		t.Fatal("动态候选获得普通控制权限")
	}
}

func TestNodeInitRejectsDynamicCallerAndInvalidPaths(t *testing.T) {
	pair, candidate, request := initNetworkPair(t)
	caller := pair.server.Peers[0]
	pair.server.Peers = pair.server.Peers[1:]
	pair.server.ResolveBootstrapPeer = func(context.Context, string) (Peer, error) { return caller, nil }
	var calls atomic.Int32
	h := &initNetworkHandler{testNetworkHandler: &testNetworkHandler{}, init: func(_ context.Context, _ string, req InitRequest) (InitResponse, error) {
		calls.Add(1)
		return initNetworkResponse(req, candidate), nil
	}}
	server, err := Listen(pair.server, Limits{}, candidate.Endpoint, h)
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close(context.Background())
	client, err := NewClient(pair.client, Limits{})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close(context.Background())
	if _, err := client.ProbeNode(context.Background(), candidate, request); err == nil {
		t.Fatal("仅目录动态认证的caller获得init权限")
	}
	if calls.Load() != 0 {
		t.Fatal("动态caller进入init handler")
	}
	for _, path := range []string{nodeInitPath + "?x=1", nodeInitPath + "?", nodeInitPath + "/", "/node/init/v2", "/node/%69nit/v1"} {
		w := httptest.NewRecorder()
		server.serveNodeInit(w, httptest.NewRequest(http.MethodPost, path, nil))
		if w.Code != http.StatusNotFound {
			t.Fatalf("无效path %s返回%d", path, w.Code)
		}
	}
	w := httptest.NewRecorder()
	server.serveNodeInit(w, httptest.NewRequest(http.MethodGet, nodeInitPath, nil))
	if w.Code != http.StatusNotFound {
		t.Fatal("错误HTTP方法被接受")
	}
}

func TestNodeInitCloseTimeoutAndSharedWorkerBudget(t *testing.T) {
	for _, action := range []string{"client close", "server close", "timeout"} {
		t.Run(action, func(t *testing.T) {
			pair, candidate, request := initNetworkPair(t)
			entered, exited := make(chan struct{}), make(chan struct{})
			h := &initNetworkHandler{testNetworkHandler: &testNetworkHandler{}, init: func(ctx context.Context, _ string, _ InitRequest) (InitResponse, error) {
				close(entered)
				defer close(exited)
				<-ctx.Done()
				return InitResponse{}, ctx.Err()
			}}
			limits := Limits{MaxHandlers: 1}
			if action == "timeout" {
				limits.RequestTimeout = 100 * time.Millisecond
			}
			server, err := Listen(pair.server, limits, candidate.Endpoint, h)
			if err != nil {
				t.Fatal(err)
			}
			defer server.Close(context.Background())
			client, err := NewClient(pair.client, Limits{})
			if err != nil {
				t.Fatal(err)
			}
			defer client.Close(context.Background())
			done := make(chan error, 1)
			go func() { _, err := client.ProbeNode(context.Background(), candidate, request); done <- err }()
			select {
			case <-entered:
			case <-time.After(2 * time.Second):
				t.Fatal("init handler未启动")
			}
			closeCtx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			if action == "server close" {
				if _, err := client.ProbeNode(closeCtx, candidate, request); err == nil {
					t.Fatal("第二挑战越过共享handler额度")
				}
				if err := server.Close(closeCtx); err != nil {
					t.Fatal(err)
				}
			}
			if action == "client close" {
				if err := client.Close(closeCtx); err != nil {
					t.Fatal(err)
				}
			}
			select {
			case <-exited:
			case <-closeCtx.Done():
				t.Fatal("handler未join")
			}
			select {
			case err := <-done:
				if err == nil {
					t.Fatal("取消返回成功")
				}
			case <-closeCtx.Done():
				t.Fatal("client工作未退出")
			}
		})
	}
}

func TestNodeInitClientRejectsMalformedOrMismatchedReceipt(t *testing.T) {
	for _, mode := range []string{"oversized", "unknown", "echo", "binding", "endpoint", "redirect"} {
		t.Run(mode, func(t *testing.T) {
			pair := testPair(t, "127.0.0.1:1")
			request, _ := initFixture()
			pair.client.MetaBootstrapDigest = request.MetaBootstrapDigest
			var candidate atomic.Pointer[Peer]
			var calls atomic.Int32
			address := startCapabilityHTTPSTestServer(t, pair.server, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				calls.Add(1)
				if mode == "redirect" {
					w.Header().Set("Location", "/other")
					w.WriteHeader(http.StatusTemporaryRedirect)
					return
				}
				response := initNetworkResponse(request, *candidate.Load())
				if mode == "echo" {
					response.Request.Nonce[0]++
				}
				if mode == "binding" {
					response.Receipt.Binding.Fingerprint[0]++
				}
				if mode == "endpoint" {
					response.Receipt.Endpoints.Raft = "127.0.0.1:1"
				}
				raw, err := json.Marshal(response)
				if err != nil {
					t.Error(err)
					return
				}
				if mode == "oversized" {
					raw = bytes.Repeat([]byte("x"), nodeInitMaxBytes+1)
				}
				if mode == "unknown" {
					raw = append(append([]byte(nil), raw[:len(raw)-1]...), []byte(`,"unknown":1}`)...)
				}
				_, _ = w.Write(raw)
			}))
			peer := pair.client.Peers[1]
			peer.Endpoint = address
			candidate.Store(&peer)
			pair.client.Peers = pair.client.Peers[:1]
			client, err := NewClient(pair.client, Limits{})
			if err != nil {
				t.Fatal(err)
			}
			defer client.Close(context.Background())
			if _, err := client.ProbeNode(context.Background(), peer, request); err == nil {
				t.Fatal("恶意初始化响应被接受")
			}
			if calls.Load() != 1 {
				t.Fatal("挑战发生重试或重定向")
			}
		})
	}
}

type bootstrapNetworkHandler struct {
	*testNetworkHandler
	bootstrap func(context.Context, Peer, BootstrapRequest) (BootstrapResponse, error)
}

func (h *bootstrapNetworkHandler) HandleNodeBootstrap(ctx context.Context, peer Peer, request BootstrapRequest) (BootstrapResponse, error) {
	return h.bootstrap(ctx, peer, request)
}

func TestBootstrapNetworkEnrollWithoutRestartAndRejectOtherRoutes(t *testing.T) {
	pair := testPair(t, "127.0.0.1:1")
	request, _ := bootstrapFixture()
	pair.client.MetaBootstrapDigest = request.MetaBootstrapDigest
	pair.server.MetaBootstrapDigest = request.MetaBootstrapDigest
	dynamic := pair.server.Peers[0]
	dynamic.FaultDomain = ""
	pair.server.Peers = pair.server.Peers[1:]
	var enrolled, changed atomic.Bool
	var calls atomic.Int32
	pair.server.ResolveBootstrapPeer = func(ctx context.Context, node string) (Peer, error) {
		if !enrolled.Load() || node != dynamic.NodeUID || ctx.Err() != nil {
			return Peer{}, context.Canceled
		}
		p := dynamic
		if changed.Load() {
			p.Fingerprint[0]++
		}
		return p, nil
	}
	h := &bootstrapNetworkHandler{testNetworkHandler: &testNetworkHandler{}}
	h.bootstrap = func(_ context.Context, peer Peer, req BootstrapRequest) (BootstrapResponse, error) {
		calls.Add(1)
		if peer != dynamic || req != request {
			return BootstrapResponse{}, context.Canceled
		}
		_, response := bootstrapFixture()
		response.Proof.Value.BootstrapNode.Node.Binding = meta.CertificateBinding{SAN: peer.SAN, Fingerprint: peer.Fingerprint}
		return response, nil
	}
	server, err := Listen(pair.server, Limits{}, "127.0.0.1:0", h)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = server.Close(context.Background()) })
	pair.client.Peers[1].Endpoint = server.Addr().String()
	client, err := NewClient(pair.client, Limits{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close(context.Background()) })
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := client.BootstrapNode(ctx, request); err == nil {
		t.Fatal("未登记节点读取成功")
	}
	if calls.Load() != 0 {
		t.Fatal("未登记节点到达handler")
	}
	enrolled.Store(true)
	if _, err := client.BootstrapNode(ctx, request); err != nil {
		t.Fatalf("同一listener登记后仍失败: %v", err)
	}
	if calls.Load() != 1 {
		t.Fatal("读取不是单次调用")
	}
	header := Header{Scope: GroupScope{Kind: "META", ClusterUID: "cluster", MetaGroupUID: "meta"}, FromNode: "a", ToNode: "b", From: 1, To: 2, BootID: [16]byte{1}, RunID: [16]byte{2}, Nonce: [16]byte{3}, Epoch: 1}
	if _, err := client.Control(ctx, header, ControlRequest{Kind: ControlInitProbe, Nonce: header.Nonce}); err == nil {
		t.Fatal("动态身份获得普通控制权限")
	}
	if _, err := client.ProbeMetaCapability(ctx, validMetaCapabilityRequest()); err == nil {
		t.Fatal("动态身份获得capability权限")
	}
	if err := client.Send(ctx, header, raftpb.Message{Type: raftpb.MsgHeartbeat, From: 1, To: 2, Term: 1}); err == nil {
		t.Fatal("动态身份获得Raft权限")
	}
	// 复用已建立 TLS 连接时仍必须检查当前绑定。
	changed.Store(true)
	if _, err := client.BootstrapNode(ctx, request); err == nil {
		t.Fatal("旧TLS连接越过当前目录pin")
	}
	if calls.Load() != 1 || h.controls != 0 || len(h.steps) != 0 {
		t.Fatal("拒绝请求产生handler副作用")
	}
	changed.Store(false)
	peer, _ := client.identity.peer("b")
	raw, err := json.Marshal(request)
	if err != nil {
		t.Fatal(err)
	}
	invalidRequests := map[string][]byte{
		"unknown":   append(append([]byte(nil), raw[:len(raw)-1]...), []byte(`,"Extra":1}`)...),
		"trailing":  append(append([]byte(nil), raw...), []byte(`{}`)...),
		"oversized": bytes.Repeat([]byte("x"), bootstrapRequestMaxBytes+1),
	}
	for name, mutate := range map[string]func(*BootstrapRequest){
		"digest":     func(v *BootstrapRequest) { v.MetaBootstrapDigest[0]++ },
		"caller":     func(v *BootstrapRequest) { v.FromNodeUID = "other" },
		"controller": func(v *BootstrapRequest) { v.ToNodeUID = "other" },
		"zero nonce": func(v *BootstrapRequest) { v.Nonce = [16]byte{} },
		"zero boot":  func(v *BootstrapRequest) { v.FromBootID = [16]byte{} },
	} {
		bad := request
		mutate(&bad)
		encoded, err := json.Marshal(bad)
		if err != nil {
			t.Fatal(err)
		}
		invalidRequests[name] = encoded
	}
	for name, body := range invalidRequests {
		t.Run(name, func(t *testing.T) {
			req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpointURL(peer)+nodeBootstrapPath, bytes.NewReader(body))
			if err != nil {
				t.Fatal(err)
			}
			resp, err := client.doForPeer(peer, req)
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				t.Fatal("无效网络请求被接受")
			}
		})
	}
	if calls.Load() != 1 {
		t.Fatal("无效JSON请求到达handler")
	}
}

func TestBootstrapRequestTimeoutAndServerCloseJoinHandler(t *testing.T) {
	for _, action := range []string{"timeout", "close", "client close"} {
		t.Run(action, func(t *testing.T) {
			entered, exited := make(chan struct{}), make(chan struct{})
			h := &bootstrapNetworkHandler{testNetworkHandler: &testNetworkHandler{}, bootstrap: func(ctx context.Context, _ Peer, _ BootstrapRequest) (BootstrapResponse, error) {
				close(entered)
				defer close(exited)
				<-ctx.Done()
				return BootstrapResponse{}, ctx.Err()
			}}
			pair := testPair(t, "127.0.0.1:1")
			request, _ := bootstrapFixture()
			pair.server.MetaBootstrapDigest, pair.client.MetaBootstrapDigest = request.MetaBootstrapDigest, request.MetaBootstrapDigest
			limits := Limits{MaxHandlers: 1}
			if action == "timeout" {
				limits.RequestTimeout = 50 * time.Millisecond
			}
			server, err := Listen(pair.server, limits, "127.0.0.1:0", h)
			if err != nil {
				t.Fatal(err)
			}
			defer server.Close(context.Background())
			pair.client.Peers[1].Endpoint = server.Addr().String()
			client, err := NewClient(pair.client, Limits{})
			if err != nil {
				t.Fatal(err)
			}
			defer client.Close(context.Background())
			done := make(chan error, 1)
			go func() { _, err := client.BootstrapNode(context.Background(), request); done <- err }()
			select {
			case <-entered:
			case <-time.After(3 * time.Second):
				t.Fatal("handler未启动")
			}
			if action == "close" {
				if _, err := client.BootstrapNode(context.Background(), request); err == nil {
					t.Fatal("第二个引导请求越过共享handler额度")
				}
				ctx, cancel := context.WithTimeout(context.Background(), time.Second)
				defer cancel()
				if err := server.Close(ctx); err != nil {
					t.Fatal(err)
				}
			}
			if action == "client close" {
				ctx, cancel := context.WithTimeout(context.Background(), time.Second)
				defer cancel()
				if err := client.Close(ctx); err != nil {
					t.Fatal(err)
				}
			}
			select {
			case <-exited:
			case <-time.After(time.Second):
				t.Fatal("取消后handler未退出")
			}
			select {
			case err := <-done:
				if err == nil {
					t.Fatal("取消请求返回成功")
				}
			case <-time.After(time.Second):
				t.Fatal("client未结束")
			}
		})
	}
}

func TestBootstrapClientRejectsUnboundedAndMalformedResponses(t *testing.T) {
	for _, mode := range []string{"oversized", "unknown", "nonce", "certificate binding"} {
		t.Run(mode, func(t *testing.T) {
			pair := testPair(t, "127.0.0.1:1")
			request, response := bootstrapFixture()
			pair.client.MetaBootstrapDigest = request.MetaBootstrapDigest
			self := pair.client.Peers[0]
			response.Proof.Value.BootstrapNode.Node.Binding = meta.CertificateBinding{SAN: self.SAN, Fingerprint: self.Fingerprint}
			if mode == "nonce" {
				response.Nonce[0]++
			}
			if mode == "certificate binding" {
				response.Proof.Value.BootstrapNode.Node.Binding.Fingerprint[0]++
			}
			raw, err := json.Marshal(response)
			if err != nil {
				t.Fatal(err)
			}
			if mode == "oversized" {
				raw = bytes.Repeat([]byte("x"), bootstrapResponseMaxBytes+1)
			}
			if mode == "unknown" {
				raw = append(append([]byte(nil), raw[:len(raw)-1]...), []byte(`,"Extra":1}`)...)
			}
			var calls atomic.Int32
			address := startCapabilityHTTPSTestServer(t, pair.server, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { calls.Add(1); _, _ = w.Write(raw) }))
			pair.client.Peers[1].Endpoint = address
			client, err := NewClient(pair.client, Limits{})
			if err != nil {
				t.Fatal(err)
			}
			defer client.Close(context.Background())
			if _, err := client.BootstrapNode(context.Background(), request); err == nil {
				t.Fatal("恶意响应被接受")
			}
			if calls.Load() != 1 {
				t.Fatal("只读请求发生自动重试")
			}
		})
	}
}

type testNetworkHandler struct {
	mu       sync.Mutex
	steps    []raftpb.Message
	controls int
	snapEnds []uint64
	stepCh   chan struct{}
}

func (h *testNetworkHandler) ValidatePeer(_ context.Context, peer string, header Header) error {
	if peer != "a" || header.Scope.Kind != "META" || header.Scope.ClusterUID != "cluster" || header.Scope.MetaGroupUID != "meta" || header.From != 1 || header.To != 2 {
		return context.Canceled
	}
	return nil
}
func (h *testNetworkHandler) Step(_ context.Context, _ string, _ Header, m raftpb.Message) error {
	h.mu.Lock()
	h.steps = append(h.steps, m)
	h.mu.Unlock()
	if h.stepCh != nil {
		select {
		case h.stepCh <- struct{}{}:
		default:
		}
	}
	return nil
}
func (h *testNetworkHandler) Control(_ context.Context, _ string, header Header, req ControlRequest) (ControlResponse, error) {
	h.mu.Lock()
	h.controls++
	h.mu.Unlock()
	return ControlResponse{Nonce: req.Nonce, BootID: header.BootID, Init: &meta.InitReceipt{BootID: header.BootID}}, nil
}
func (h *testNetworkHandler) ReceiveSnapshot(ctx context.Context, _ string, _ Header, _ raftpb.Message, source partition.SnapshotSource) error {
	manifest, err := source.SnapshotManifest(ctx, 7)
	if err != nil || manifest.Index != 7 {
		return context.Canceled
	}
	networkSource, ok := source.(*networkSnapshotSource)
	if !ok {
		return context.Canceled
	}
	for {
		chunk, err := networkSource.Next(ctx)
		if err != nil {
			return err
		}
		if chunk.End {
			h.mu.Lock()
			h.snapEnds = append(h.snapEnds, chunk.Sequence)
			h.mu.Unlock()
			return nil
		}
	}
}

type testNetworkPair struct {
	client, server Identity
	endpoint       string
}

func testPair(t *testing.T, endpoint string) testNetworkPair {
	t.Helper()
	pki := newTestPKI(t)
	a := pki.issue(t, "cluster", "a", "127.0.0.1", time.Now().Add(time.Hour), []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth})
	b := pki.issue(t, "cluster", "b", "127.0.0.1", time.Now().Add(time.Hour), []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth})
	pa, pb := sha256.Sum256(a.der), sha256.Sum256(b.der)
	peers := []Peer{{NodeUID: "a", Endpoint: "127.0.0.1:1111", SAN: "127.0.0.1", FaultDomain: "fd-a", Fingerprint: pa}, {NodeUID: "b", Endpoint: "127.0.0.1:2222", SAN: "127.0.0.1", FaultDomain: "fd-b", Fingerprint: pb}}
	client := Identity{ClusterUID: "cluster", NodeUID: "a", CA: pki.ca, Certificate: a.certPEM, Key: a.keyPEM, Peers: append([]Peer(nil), peers...)}
	server := Identity{ClusterUID: "cluster", NodeUID: "b", CA: pki.ca, Certificate: b.certPEM, Key: b.keyPEM, Peers: append([]Peer(nil), peers...)}
	client.Peers[1].Endpoint = endpoint
	return testNetworkPair{client: client, server: server, endpoint: endpoint}
}

func TestBootstrapTLSAdmitsOnlyDirectoryPeerWithoutOrdinaryTrust(t *testing.T) {
	pair := testPair(t, "127.0.0.1:1")
	caller := pair.server.Peers[0]
	caller.FaultDomain = ""
	pair.server.Peers = pair.server.Peers[1:]
	calls := 0
	pair.server.ResolveBootstrapPeer = func(ctx context.Context, uid string) (Peer, error) {
		calls++
		if deadline, ok := ctx.Deadline(); !ok || time.Until(deadline) > 500*time.Millisecond {
			t.Error("resolver 没有 500ms 内的截止时间")
		}
		if uid != caller.NodeUID {
			return Peer{}, context.Canceled
		}
		return caller, nil
	}
	config, err := tlsConfig(pair.server, true)
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := tls.X509KeyPair(pair.client.Certificate, pair.client.Key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(leaf.Certificate[0])
	if err != nil {
		t.Fatal(err)
	}
	inter, err := x509.ParseCertificate(leaf.Certificate[1])
	if err != nil {
		t.Fatal(err)
	}
	state := tls.ConnectionState{PeerCertificates: []*x509.Certificate{cert, inter}, VerifiedChains: [][]*x509.Certificate{{cert, inter}}}
	if err := config.VerifyConnection(state); err != nil {
		t.Fatalf("登记目录节点握手被拒绝: %v", err)
	}
	if calls != 1 {
		t.Fatalf("resolver calls=%d", calls)
	}
	if _, err := pair.server.authenticatedNode(state); err == nil {
		t.Fatal("动态节点获得普通固定信任")
	}
}

func testLiveServer(t *testing.T, h Handler) (*Server, Identity) {
	t.Helper()
	pair := testPair(t, "127.0.0.1:1")
	server, err := Listen(pair.server, Limits{}, "127.0.0.1:0", h)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := server.Close(ctx); err != nil {
			t.Errorf("Server.Close: %v", err)
		}
	})
	pair.client.Peers[1].Endpoint = server.Addr().String()
	return server, pair.client
}

func TestListenRequiresHandlerAndClosesWithinContext(t *testing.T) {
	if _, err := Listen(Identity{}, Limits{}, "127.0.0.1:0", nil); err == nil {
		t.Fatal("Listen accepted nil handler")
	}
	h := &testNetworkHandler{}
	s, _ := testLiveServer(t, h)
	if _, _, err := net.SplitHostPort(s.Addr().String()); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := s.Close(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestServerCloseCancelsAcceptedTLSHandshake(t *testing.T) {
	server, _ := testLiveServer(t, &testNetworkHandler{})
	conn, err := net.DialTimeout("tcp", server.Addr().String(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	deadline := time.Now().Add(time.Second)
	for len(server.identity.ConnectionBudget.slots) == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if len(server.identity.ConnectionBudget.slots) == 0 {
		t.Fatal("server没有实际接纳原生TCP连接")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	if err := server.Close(ctx); err != nil {
		t.Fatalf("关闭必须取消已接纳、尚未TLS握手完成的连接: %v", err)
	}
	if len(server.identity.ConnectionBudget.slots) != 0 {
		t.Fatal("关闭返回后仍持有真实连接额度")
	}
}

func TestServerRejectsPeerRouteBeforeStep(t *testing.T) {
	handler := &testNetworkHandler{}
	_, identity := testLiveServer(t, handler)
	client, err := NewClient(identity, Limits{})
	if err != nil {
		t.Fatal(err)
	}
	header := networkHeader()
	header.Scope.ClusterUID = "other-cluster"
	err = client.Send(context.Background(), header, raftpb.Message{Type: raftpb.MsgHeartbeat, From: 1, To: 2, Term: 1})
	if err == nil {
		t.Fatal("server accepted unauthorized peer scope")
	}
	_ = client.Close(context.Background())
	handler.mu.Lock()
	steps := len(handler.steps)
	handler.mu.Unlock()
	if steps != 0 {
		t.Fatal("unauthorized message reached Step handler")
	}
}

var _ Handler = (*testNetworkHandler)(nil)

// 一个已占用预算的静默握手不能挡住后续健康peer的整个监听入口。
func TestServerSilentTLSHandshakeDoesNotBlockHealthyPeer(t *testing.T) {
	server, identity := testLiveServer(t, &testNetworkHandler{})
	silent, err := net.DialTimeout("tcp", server.Addr().String(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer silent.Close()
	deadline := time.Now().Add(time.Second)
	for len(server.identity.ConnectionBudget.slots) == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if len(server.identity.ConnectionBudget.slots) == 0 {
		t.Fatal("静默连接未被实际接纳")
	}
	client, err := NewClient(identity, Limits{})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close(context.Background())
	ctx, cancel := context.WithTimeout(context.Background(), 750*time.Millisecond)
	defer cancel()
	if err := client.Send(ctx, networkHeader(), raftpb.Message{Type: raftpb.MsgHeartbeat, From: 1, To: 2, Term: 1}); err != nil {
		t.Fatal("静默TLS握手阻塞健康peer", err)
	}
}
