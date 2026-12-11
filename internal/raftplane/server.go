package raftplane

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/dong123444/RivetMQ/internal/metaraft"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/partition"
	"github.com/dong123444/RivetMQ/internal/storage"
	"go.etcd.io/raft/v3/raftpb"
)

type Handler interface {
	ValidatePeer(context.Context, string, Header) error
	Step(context.Context, string, Header, raftpb.Message) error
	Control(context.Context, string, Header, ControlRequest) (ControlResponse, error)
	ReceiveSnapshot(context.Context, string, Header, raftpb.Message, partition.SnapshotSource) error
}

// NodeBootstrapHandler 是受限自我引导读取的可选接口。
type NodeBootstrapHandler interface {
	HandleNodeBootstrap(context.Context, Peer, BootstrapRequest) (BootstrapResponse, error)
}

// NodeInitHandler 只处理由固定控制节点发起的初始化挑战。
type NodeInitHandler interface {
	HandleNodeInit(context.Context, string, InitRequest) (InitResponse, error)
}

// NodeSessionHandler 必须以线性当前节点事实再次授权此真实 TLS 身份。
type NodeSessionHandler interface {
	HandleNodeSession(context.Context, Peer, SessionRequest) (SessionResponse, error)
}

type Server struct {
	identity    Identity
	limits      Limits
	handler     Handler
	listener    net.Listener
	http        *http.Server
	cancel      context.CancelFunc
	done        chan struct{}
	workerMu    sync.Mutex
	closing     bool
	workers     sync.WaitGroup
	workerSlots chan struct{}
	workerTotal int
}
type cappedListener struct {
	net.Listener
	budget      *ConnectionBudget
	mu          sync.Mutex
	closed      bool
	connections map[*cappedConn]struct{}
}
type cappedConn struct {
	net.Conn
	once    sync.Once
	budget  *ConnectionBudget
	release func()
}

func (l *cappedListener) Accept() (net.Conn, error) {
	for {
		conn, err := l.Listener.Accept()
		if err != nil {
			return nil, err
		}
		if l.budget.tryAcquire() {
			wrapped := &cappedConn{Conn: conn, budget: l.budget}
			wrapped.release = func() {
				l.mu.Lock()
				delete(l.connections, wrapped)
				l.mu.Unlock()
				l.budget.release()
			}
			l.mu.Lock()
			if l.closed {
				l.mu.Unlock()
				_ = wrapped.Close()
				return nil, net.ErrClosed
			}
			if l.connections == nil {
				l.connections = make(map[*cappedConn]struct{})
			}
			l.connections[wrapped] = struct{}{}
			l.mu.Unlock()
			return wrapped, nil
		}
		_ = conn.Close()
	}
}
func (c *cappedConn) Close() error {
	err := c.Conn.Close()
	c.once.Do(c.release)
	return err
}

func (l *cappedListener) Close() error {
	l.mu.Lock()
	l.closed = true
	connections := make([]*cappedConn, 0, len(l.connections))
	for conn := range l.connections {
		connections = append(connections, conn)
	}
	l.mu.Unlock()
	err := l.Listener.Close()
	if errors.Is(err, net.ErrClosed) {
		err = nil
	}
	// 包含正在Accept内握手的连接；它们尚未登记到http.Server。
	for _, conn := range connections {
		if closeErr := conn.Close(); closeErr != nil && !errors.Is(closeErr, net.ErrClosed) {
			err = errors.Join(err, closeErr)
		}
	}
	return err
}

// tlsHandshakeListener在现有连接预算内并行握手，避免一个慢peer阻塞整个Accept。
// 连接仍由cappedListener持有；关闭必须取消并join真实握手和待交付结果。
type tlsHandshakeListener struct {
	net.Listener
	config    *tls.Config
	timeout   time.Duration
	startOnce sync.Once
	closeOnce sync.Once
	ready     chan tlsAcceptResult
	stop      chan struct{}
	workers   sync.WaitGroup
	closeErr  error
}

type tlsAcceptResult struct {
	conn net.Conn
	err  error
}

func (l *tlsHandshakeListener) start() {
	l.startOnce.Do(func() {
		l.ready = make(chan tlsAcceptResult)
		l.stop = make(chan struct{})
		l.workers.Add(1)
		go func() {
			defer l.workers.Done()
			for {
				raw, err := l.Listener.Accept()
				if err != nil {
					select {
					case l.ready <- tlsAcceptResult{err: err}:
					case <-l.stop:
					}
					return
				}
				select {
				case <-l.stop:
					_ = raw.Close()
					return
				default:
				}
				// 每个raw已占一个节点连接槽，不能创建超出该预算的握手任务。
				l.workers.Add(1)
				go l.handshake(raw)
			}
		}()
	})
}

func (l *tlsHandshakeListener) handshake(raw net.Conn) {
	defer l.workers.Done()
	deadline := time.Now().Add(l.timeout)
	if err := raw.SetDeadline(deadline); err != nil {
		_ = raw.Close()
		return
	}
	conn := tls.Server(raw, l.config)
	ctx, cancel := context.WithDeadline(context.Background(), deadline)
	err := conn.HandshakeContext(ctx)
	cancel()
	if err != nil {
		_ = raw.Close()
		return
	}
	if err := raw.SetDeadline(time.Time{}); err != nil {
		_ = raw.Close()
		return
	}
	select {
	case l.ready <- tlsAcceptResult{conn: conn}:
	case <-l.stop:
		_ = conn.Close()
	}
}

func (l *tlsHandshakeListener) Accept() (net.Conn, error) {
	l.start()
	select {
	case result := <-l.ready:
		return result.conn, result.err
	case <-l.stop:
		return nil, net.ErrClosed
	}
}

func (l *tlsHandshakeListener) Close() error {
	l.start()
	l.closeOnce.Do(func() {
		close(l.stop)
		l.closeErr = l.Listener.Close()
		l.workers.Wait()
	})
	return l.closeErr
}

func tlsConfig(identity Identity, server bool) (*tls.Config, error) {
	if err := identity.Validate(); err != nil {
		return nil, err
	}
	pair, err := tls.X509KeyPair(identity.Certificate, identity.Key)
	if err != nil {
		return nil, err
	}
	pair.Leaf, _ = x509.ParseCertificate(pair.Certificate[0])
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(identity.CA) {
		return nil, errors.New("RaftPlane CA无效")
	}
	c := &tls.Config{MinVersion: tls.VersionTLS13, MaxVersion: tls.VersionTLS13, Certificates: []tls.Certificate{pair}, RootCAs: roots, ClientCAs: roots, SessionTicketsDisabled: true}
	if server {
		c.ClientAuth = tls.RequireAndVerifyClientCert
	}
	c.VerifyConnection = func(cs tls.ConnectionState) error {
		_, err := identity.authenticatedNode(cs)
		return err
	}
	if server {
		verify := func(ctx context.Context, cs tls.ConnectionState) error {
			_, err := identity.authenticatedTransportPeer(ctx, cs)
			return err
		}
		c.VerifyConnection = func(cs tls.ConnectionState) error { return verify(context.Background(), cs) }
		c.GetConfigForClient = func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
			connectionConfig := c.Clone()
			connectionConfig.GetConfigForClient = nil
			connectionConfig.VerifyConnection = func(cs tls.ConnectionState) error { return verify(hello.Context(), cs) }
			return connectionConfig, nil
		}
	}
	return c, nil
}

func Listen(identity Identity, limits Limits, address string, handler Handler) (*Server, error) {
	if handler == nil {
		return nil, errors.New("RaftPlane handler不能为空")
	}
	limits, err := normalizeLimits(limits)
	if err != nil {
		return nil, err
	}
	identity = cloneIdentity(identity)
	if identity.ConnectionBudget == nil {
		identity.ConnectionBudget, err = NewConnectionBudget(limits.MaxConnections)
		if err != nil {
			return nil, err
		}
	}
	if identity.ConnectionBudget.capacity() > limits.MaxConnections {
		return nil, errors.New("shared ConnectionBudget超过本节点连接额度")
	}
	if err = identity.Validate(); err != nil {
		return nil, err
	}
	tc, err := tlsConfig(identity, true)
	if err != nil {
		return nil, err
	}
	listener, err := net.Listen("tcp", address)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	reserve := limits.MaxHandlers / 8
	if reserve == 0 && limits.MaxHandlers > 1 {
		reserve = 1
	}
	s := &Server{identity: identity, limits: limits, handler: handler, listener: &cappedListener{Listener: listener, budget: identity.ConnectionBudget}, cancel: cancel, done: make(chan struct{}), workerSlots: make(chan struct{}, limits.MaxHandlers-reserve)}
	mux := http.NewServeMux()
	mux.HandleFunc(EndpointPath, s.serveRequest)
	mux.HandleFunc(metaCapabilityPath, s.serveMetaCapability)
	mux.HandleFunc(nodeBootstrapPath, s.serveNodeBootstrap)
	mux.HandleFunc(nodeInitPath, s.serveNodeInit)
	mux.HandleFunc(nodeSessionPath, s.serveNodeSession)
	mux.HandleFunc(serviceLifecyclePath, s.serveServiceLifecycle)
	mux.HandleFunc(replicaCatchUpPath, s.serveReplicaCatchUp)
	mux.HandleFunc(replicaControlPath, s.serveReplicaControl)
	s.http = &http.Server{Handler: mux, TLSConfig: tc, ReadHeaderTimeout: limits.HeaderTimeout, IdleTimeout: 30 * time.Second, MaxHeaderBytes: 32 << 10, BaseContext: func(net.Listener) context.Context { return ctx }}
	go func() {
		defer close(s.done)
		err := s.http.Serve(&tlsHandshakeListener{Listener: s.listener, config: tc, timeout: limits.HandshakeTimeout})
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			s.cancel()
		}
	}()
	return s, nil
}
func (s *Server) Addr() net.Addr {
	if s == nil || s.listener == nil {
		return nil
	}
	return s.listener.Addr()
}

// enterWorker 在总并发上限内为控制请求保留入场空间。
func (s *Server) enterWorker(control bool, w http.ResponseWriter) bool {
	s.workerMu.Lock()
	defer s.workerMu.Unlock()
	if s.closing || s.workerTotal >= s.limits.MaxHandlers {
		http.Error(w, handlerCapacityExceeded, http.StatusServiceUnavailable)
		return false
	}
	if control {
		s.workerTotal++
		s.workers.Add(1)
		return true
	}
	select {
	case s.workerSlots <- struct{}{}:
		s.workerTotal++
		s.workers.Add(1)
		return true
	default:
		http.Error(w, handlerCapacityExceeded, http.StatusServiceUnavailable)
		return false
	}
}

func (s *Server) leaveWorker(control bool) {
	s.workerMu.Lock()
	s.workerTotal--
	if !control {
		<-s.workerSlots
	}
	s.workerMu.Unlock()
	s.workers.Done()
}

func (s *Server) isClosing() bool {
	s.workerMu.Lock()
	defer s.workerMu.Unlock()
	return s.closing
}

func (s *Server) serveNodeBootstrap(w http.ResponseWriter, r *http.Request) {
	if !s.enterWorker(true, w) {
		return
	}
	defer s.leaveWorker(true)
	if r.Method != http.MethodPost || r.URL.Path != nodeBootstrapPath || r.URL.RawQuery != "" {
		http.Error(w, "invalid bootstrap endpoint", http.StatusNotFound)
		return
	}
	deadline := time.Now().Add(s.limits.RequestTimeout)
	ctx, cancel := context.WithDeadline(r.Context(), deadline)
	defer cancel()
	controller := http.NewResponseController(w)
	_ = controller.SetReadDeadline(deadline)
	_ = controller.SetWriteDeadline(deadline)
	if r.TLS == nil {
		http.Error(w, "TLS required", http.StatusUnauthorized)
		return
	}
	// 已建立连接也重新读取目录候选，handler 再用线性读取确认当前绑定。
	peer, err := s.identity.authenticatedBootstrapPeer(ctx, *r.TLS)
	if err != nil {
		if errors.Is(err, ErrBootstrapMetadataUnavailable) {
			http.Error(w, "bootstrap metadata unavailable", http.StatusServiceUnavailable)
			return
		}
		http.Error(w, "bootstrap authentication failed", http.StatusUnauthorized)
		return
	}
	handler, ok := s.handler.(NodeBootstrapHandler)
	if !ok {
		http.Error(w, "bootstrap unavailable", http.StatusNotFound)
		return
	}
	if r.ContentLength > bootstrapRequestMaxBytes {
		http.Error(w, "bootstrap request too large", http.StatusRequestEntityTooLarge)
		return
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, bootstrapRequestMaxBytes+1))
	var request BootstrapRequest
	if err != nil || decodeBootstrapJSON(body, bootstrapRequestMaxBytes, &request) != nil || validateBootstrapRequest(request) != nil || request.ClusterUID != s.identity.ClusterUID || request.MetaBootstrapDigest != s.identity.MetaBootstrapDigest || request.FromNodeUID != peer.NodeUID || request.ToNodeUID != s.identity.NodeUID {
		http.Error(w, "bootstrap request rejected", http.StatusBadRequest)
		return
	}
	response, err := handler.HandleNodeBootstrap(ctx, peer, request)
	if err != nil || ctx.Err() != nil {
		http.Error(w, "bootstrap unavailable", http.StatusServiceUnavailable)
		return
	}
	if validateBootstrapResponse(request, response) != nil || response.Proof.Value.BootstrapNode.Node.Binding.SAN != peer.SAN || response.Proof.Value.BootstrapNode.Node.Binding.Fingerprint != peer.Fingerprint {
		http.Error(w, "bootstrap response rejected", http.StatusInternalServerError)
		return
	}
	encoded, err := json.Marshal(response)
	if err != nil || len(encoded) > bootstrapResponseMaxBytes {
		http.Error(w, "bootstrap response exceeds budget", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(encoded)
}

func (s *Server) serveNodeInit(w http.ResponseWriter, r *http.Request) {
	if !s.enterWorker(true, w) {
		return
	}
	defer s.leaveWorker(true)
	if r.Method != http.MethodPost || r.URL.Path != nodeInitPath || r.URL.EscapedPath() != nodeInitPath || r.URL.RawQuery != "" || r.URL.ForceQuery {
		http.Error(w, "invalid node init endpoint", http.StatusNotFound)
		return
	}
	deadline := time.Now().Add(s.limits.RequestTimeout)
	ctx, cancel := context.WithDeadline(r.Context(), deadline)
	defer cancel()
	controller := http.NewResponseController(w)
	_ = controller.SetReadDeadline(deadline)
	_ = controller.SetWriteDeadline(deadline)
	if r.TLS == nil {
		http.Error(w, "TLS required", http.StatusUnauthorized)
		return
	}
	peer, err := s.identity.authenticatedNode(*r.TLS)
	if err != nil {
		http.Error(w, "fixed peer required", http.StatusUnauthorized)
		return
	}
	handler, ok := s.handler.(NodeInitHandler)
	if !ok {
		http.Error(w, "node init unavailable", http.StatusNotFound)
		return
	}
	if r.ContentLength > nodeInitMaxBytes {
		http.Error(w, "node init too large", http.StatusRequestEntityTooLarge)
		return
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, nodeInitMaxBytes+1))
	var request InitRequest
	if err != nil || decodeBootstrapJSON(body, nodeInitMaxBytes, &request) != nil || validateInitRequest(request) != nil || request.ClusterUID != s.identity.ClusterUID || request.FromNodeUID != peer || request.ToNodeUID != s.identity.NodeUID || request.MetaBootstrapDigest != s.identity.MetaBootstrapDigest {
		http.Error(w, "node init request rejected", http.StatusBadRequest)
		return
	}
	response, err := handler.HandleNodeInit(ctx, peer, request)
	if err != nil || ctx.Err() != nil {
		http.Error(w, "node init unavailable", http.StatusServiceUnavailable)
		return
	}
	self, _ := s.identity.peer(s.identity.NodeUID)
	if validateInitResponse(request, response) != nil || response.Receipt.Binding.SAN != self.SAN || response.Receipt.Binding.Fingerprint != self.Fingerprint || response.Receipt.Endpoints.Raft != self.Endpoint {
		http.Error(w, "node init response rejected", http.StatusInternalServerError)
		return
	}
	encoded, err := json.Marshal(response)
	if err != nil || len(encoded) > nodeInitMaxBytes {
		http.Error(w, "node init response too large", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(encoded)
}

func (s *Server) serveNodeSession(w http.ResponseWriter, r *http.Request) {
	if !s.enterWorker(true, w) {
		return
	}
	defer s.leaveWorker(true)
	if r.Method != http.MethodPost || r.URL.Path != nodeSessionPath || r.URL.EscapedPath() != nodeSessionPath || r.URL.RawQuery != "" || r.URL.ForceQuery {
		http.Error(w, "invalid node session endpoint", http.StatusNotFound)
		return
	}
	deadline := time.Now().Add(s.limits.RequestTimeout)
	ctx, cancel := context.WithDeadline(r.Context(), deadline)
	defer cancel()
	controller := http.NewResponseController(w)
	_ = controller.SetReadDeadline(deadline)
	_ = controller.SetWriteDeadline(deadline)
	if r.TLS == nil {
		http.Error(w, "TLS required", http.StatusUnauthorized)
		return
	}
	peer, err := s.identity.authenticatedBootstrapPeer(ctx, *r.TLS)
	if err != nil {
		http.Error(w, "session authentication failed", http.StatusUnauthorized)
		return
	}
	handler, ok := s.handler.(NodeSessionHandler)
	if !ok {
		http.Error(w, "session unavailable", http.StatusNotFound)
		return
	}
	maxRequest := min(nodeSessionRequestMaxBytes, int(s.limits.MaxControlBytes))
	if r.ContentLength > int64(maxRequest) {
		http.Error(w, "session request too large", http.StatusRequestEntityTooLarge)
		return
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, int64(maxRequest)+1))
	var request SessionRequest
	if err != nil || decodeBootstrapJSON(body, maxRequest, &request) != nil || request.Validate() != nil || request.Bootstrap.ClusterUID != s.identity.ClusterUID || request.Bootstrap.MetaBootstrapDigest != s.identity.MetaBootstrapDigest || request.Bootstrap.FromNodeUID != peer.NodeUID || request.Bootstrap.ToNodeUID != s.identity.NodeUID {
		http.Error(w, "session request rejected", http.StatusBadRequest)
		return
	}
	response, err := handler.HandleNodeSession(ctx, peer, request)
	if err != nil || ctx.Err() != nil {
		http.Error(w, "session unavailable", http.StatusServiceUnavailable)
		return
	}
	if validateSessionResponse(request, response) != nil {
		http.Error(w, "session response rejected", http.StatusInternalServerError)
		return
	}
	encoded, err := json.Marshal(response)
	if err != nil || len(encoded) > min(nodeSessionResponseMaxBytes, int(s.limits.MaxControlBytes)) {
		http.Error(w, "session response too large", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(encoded)
}

func (s *Server) serveRequest(w http.ResponseWriter, r *http.Request) {
	// 先只读取有界记录头，再按记录类型入场；控制读写走预留名额。
	if s.isClosing() {
		http.Error(w, "RaftPlane server closing", http.StatusServiceUnavailable)
		return
	}
	if r.Method != http.MethodPost || r.URL.Path != EndpointPath || r.URL.RawQuery != "" {
		http.Error(w, "invalid RaftPlane endpoint", http.StatusNotFound)
		return
	}
	if r.TLS == nil {
		http.Error(w, "TLS required", http.StatusUnauthorized)
		return
	}
	controller := http.NewResponseController(w)
	_ = controller.SetReadDeadline(time.Now().Add(s.limits.RequestTimeout))
	_ = controller.SetWriteDeadline(time.Now().Add(s.limits.RequestTimeout))
	record, err := decodeWireHeader(r.Body, s.limits)
	if err != nil {
		http.Error(w, "invalid record header", http.StatusBadRequest)
		return
	}
	control := record.Kind == recordControl
	if !s.enterWorker(control, w) {
		return
	}
	defer s.leaveWorker(control)
	peer, err := s.identity.authenticatedDataNode(*r.TLS, record.Header)
	if err != nil {
		http.Error(w, "peer authentication failed", http.StatusUnauthorized)
		return
	}
	if record.Header.FromNode != peer || record.Header.ToNode != s.identity.NodeUID {
		http.Error(w, "header node binding mismatch", http.StatusUnauthorized)
		return
	}
	if record.Kind != recordControl {
		if err = s.handler.ValidatePeer(r.Context(), peer, record.Header); err != nil {
			http.Error(w, "peer is not authorized for scope", http.StatusForbidden)
			return
		}
	} else if record.Header.Scope.Kind != "META" {
		http.Error(w, "control route must use META scope", http.StatusBadRequest)
		return
	}
	ctx, cancel := r.Context(), func() {}
	if record.Kind != recordSnapshotStart {
		ctx, cancel = context.WithTimeout(r.Context(), s.limits.RequestTimeout)
	} else {
		_ = controller.SetReadDeadline(time.Time{})
		_ = controller.SetWriteDeadline(time.Time{})
	}
	defer cancel()
	switch record.Kind {
	case recordMessage:
		payload, e := readPayload(r.Body, record)
		if e != nil {
			http.Error(w, "truncated message", http.StatusBadRequest)
			return
		}
		if e = expectEOF(r.Body); e != nil {
			http.Error(w, "trailing message bytes", http.StatusBadRequest)
			return
		}
		message, e := DecodeRaftMessage(payload, record.Header)
		if e != nil {
			http.Error(w, "invalid Raft message", http.StatusBadRequest)
			return
		}
		if e = s.handler.Step(ctx, peer, record.Header, message); e != nil {
			http.Error(w, "Raft step rejected", http.StatusConflict)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	case recordControl:
		payload, e := readPayload(r.Body, record)
		if e != nil {
			http.Error(w, "truncated control request", http.StatusBadRequest)
			return
		}
		if e = expectEOF(r.Body); e != nil {
			http.Error(w, "trailing control bytes", http.StatusBadRequest)
			return
		}
		var request ControlRequest
		if e = decodeCanonical(payload, &request); e != nil || validateControlRequest(request, record.Header) != nil {
			http.Error(w, invalidControlRequest, http.StatusBadRequest)
			return
		}
		response, e := s.handler.Control(ctx, peer, record.Header, request)
		if e != nil {
			if request.Kind == ControlMetaQuery && request.Query.Kind == metastore.QueryQueueDataRoute &&
				metaraft.IsTransientReadError(e) {
				http.Error(w, queueRouteUnavailable, http.StatusServiceUnavailable)
				return
			}
			if request.Kind == ControlRecordServiceInstall && !errors.Is(e, metaraft.ErrUnknown) &&
				(errors.Is(e, metaraft.ErrNotAdmitted) || errors.Is(e, metaraft.ErrNotLeader)) {
				http.Error(w, controlProposalRejected, http.StatusConflict)
				return
			}
			http.Error(w, "control request failed", http.StatusConflict)
			return
		}
		if response.Nonce == ([16]byte{}) {
			response.Nonce = request.Nonce
		}
		if e = validateControlResponse(request, response); e != nil {
			http.Error(w, "invalid control response", http.StatusInternalServerError)
			return
		}
		_ = writeJSONRecord(w, recordResponse, record.Header, response, s.limits)
	case recordSnapshotStart:
		payload, e := readPayload(r.Body, record)
		if e != nil {
			http.Error(w, "truncated snapshot start", http.StatusBadRequest)
			return
		}
		var start snapshotStart
		if e = decodeCanonical(payload, &start); e != nil || start.Message.Type != raftpb.MsgSnap || start.Message.Snapshot == nil || start.Message.From != record.Header.From || start.Message.To != record.Header.To {
			http.Error(w, "invalid snapshot start", http.StatusBadRequest)
			return
		}
		source := &networkSnapshotSource{reader: r.Body, limits: s.limits, initial: record.Header, manifest: start.Manifest}
		if e = s.handler.ReceiveSnapshot(ctx, peer, record.Header, start.Message, source); e != nil {
			http.Error(w, "snapshot installation failed", http.StatusConflict)
			return
		}
		if e = expectEOF(r.Body); e != nil {
			http.Error(w, "trailing snapshot bytes", http.StatusBadRequest)
			return
		}
		_ = writeJSONRecord(w, recordResponse, record.Header, struct {
			Ack bool `json:"ack"`
		}{true}, s.limits)
	default:
		http.Error(w, "request record kind is forbidden", http.StatusBadRequest)
	}
}
func expectEOF(r io.Reader) error {
	var b [1]byte
	n, err := r.Read(b[:])
	if n != 0 {
		return errors.New("trailing bytes")
	}
	if err == io.EOF {
		return nil
	}
	if err != nil {
		return err
	}
	return errors.New("record body did not end")
}
func writeJSONRecord(w io.Writer, kind recordKind, h Header, value any, l Limits) error {
	payload, err := json.Marshal(value)
	if err != nil {
		return err
	}
	fixed, err := encodeWireHeader(kind, h, uint64(len(payload)), l)
	if err != nil {
		return err
	}
	if _, err = w.Write(fixed); err != nil {
		return err
	}
	_, err = w.Write(payload)
	return err
}

func (s *Server) Close(ctx context.Context) error {
	if s == nil {
		return nil
	}
	if ctx == nil {
		return errors.New("RaftPlane Close context不能为空")
	}
	s.workerMu.Lock()
	s.closing = true
	s.workerMu.Unlock()
	s.cancel()
	// 关闭所有实际连接以打断握手和stream读取，再join真实handler退出。
	closeErr := s.listener.Close()
	err := errors.Join(closeErr, s.http.Shutdown(ctx))
	select {
	case <-s.done:
	case <-ctx.Done():
		return errors.Join(err, ctx.Err())
	}
	done := make(chan struct{})
	go func() { s.workers.Wait(); close(done) }()
	select {
	case <-done:
		return err
	case <-ctx.Done():
		return errors.Join(err, ctx.Err())
	}
}

var _ = storage.SnapshotManifest{}
