package raftplane

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"reflect"
	"strings"
	"sync"
	"time"

	"github.com/dong123444/RivetMQ/internal/storage"
	"go.etcd.io/raft/v3/raftpb"
)

type Client struct {
	identity         Identity
	limits           Limits
	transports       map[string]*http.Transport
	clients          map[string]*http.Client
	dataClients      map[string]*dataPeerClient
	dataClientSerial uint64
	ctx              context.Context
	cancel           context.CancelFunc
	mu               sync.Mutex
	closed           bool
	workers          sync.WaitGroup
	slots            chan struct{}
}

type completionBody struct {
	io.ReadCloser
	finish func()
	once   sync.Once
}
type budgetConn struct {
	net.Conn
	budget *ConnectionBudget
	once   sync.Once
}

func (c *budgetConn) Close() error { err := c.Conn.Close(); c.once.Do(c.budget.release); return err }

func (b *completionBody) Close() error { err := b.ReadCloser.Close(); b.once.Do(b.finish); return err }

func NewClient(identity Identity, limits Limits) (*Client, error) {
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
	tc, err := tlsConfig(identity, false)
	if err != nil {
		return nil, err
	}
	root, cancel := context.WithCancel(context.Background())
	dialer := &net.Dialer{Timeout: limits.HandshakeTimeout, KeepAlive: 30 * time.Second}
	dial := func(ctx context.Context, network, address string) (net.Conn, error) {
		conn, err := dialer.DialContext(ctx, network, address)
		if err != nil {
			return nil, err
		}
		if !identity.ConnectionBudget.tryAcquire() {
			_ = conn.Close()
			return nil, errors.New("节点共享连接额度已满")
		}
		return &budgetConn{Conn: conn, budget: identity.ConnectionBudget}, nil
	}
	transports := make(map[string]*http.Transport, len(identity.Peers))
	clients := make(map[string]*http.Client, len(identity.Peers))
	for _, peer := range identity.Peers {
		// 每个目标独立绑定TLS身份；所有连接仍共享同一节点预算。
		peerTLS := tc.Clone()
		peerTLS.ServerName = peer.SAN
		peerTLS.VerifyConnection = func(state tls.ConnectionState) error {
			node, verifyErr := identity.authenticatedNode(state)
			if verifyErr != nil {
				return verifyErr
			}
			if node != peer.NodeUID {
				return errors.New("TLS对端NodeUID不等于指定目标")
			}
			return nil
		}
		tr := &http.Transport{TLSClientConfig: peerTLS, TLSHandshakeTimeout: limits.HandshakeTimeout, DialContext: dial, MaxConnsPerHost: limits.MaxConnections, MaxIdleConns: limits.MaxConnections, MaxIdleConnsPerHost: limits.MaxConnections, DisableKeepAlives: false, ForceAttemptHTTP2: false}
		transports[peer.NodeUID] = tr
		clients[peer.NodeUID] = &http.Client{Transport: tr, CheckRedirect: func(*http.Request, []*http.Request) error {
			return errors.New("RaftPlane不允许HTTP重定向")
		}}
	}
	return &Client{identity: identity, limits: limits, transports: transports, clients: clients, ctx: root, cancel: cancel, slots: make(chan struct{}, limits.MaxConnections)}, nil
}

func (c *Client) doForPeer(peer Peer, req *http.Request) (*http.Response, error) {
	client := c.clients[peer.NodeUID]
	if client == nil {
		return nil, errors.New("RaftPlane目标未绑定HTTP client")
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	// 复用连接时也重新检查当前证书有效期与固定目标身份。
	if resp.TLS == nil {
		err = errors.New("RaftPlane响应没有TLS状态")
	} else {
		var node string
		node, err = c.identity.authenticatedNode(*resp.TLS)
		if err == nil && node != peer.NodeUID {
			err = errors.New("TLS响应NodeUID不等于指定目标")
		}
	}
	if err != nil {
		return nil, errors.Join(err, resp.Body.Close())
	}
	return resp, nil
}
func (c *Client) begin(ctx context.Context) (context.Context, func(), error) {
	if ctx == nil {
		return nil, nil, errors.New("context不能为空")
	}
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil, nil, errors.New("RaftPlane client已关闭")
	}
	select {
	case c.slots <- struct{}{}:
	default:
		c.mu.Unlock()
		return nil, nil, errors.New("RaftPlane client并发额度已满")
	}
	c.workers.Add(1)
	c.mu.Unlock()
	requestCtx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(c.ctx, cancel)
	return requestCtx, func() { stop(); cancel(); <-c.slots; c.workers.Done() }, nil
}

// Session 单次向固定 controller 发送自身服务操作，不赋予普通控制身份。
func (c *Client) Session(ctx context.Context, request SessionRequest) (SessionResponse, error) {
	if ctx == nil {
		return SessionResponse{}, errors.New("context不能为空")
	}
	if err := request.Validate(); err != nil {
		return SessionResponse{}, err
	}
	b := request.Bootstrap
	peer, fixed := c.identity.peer(b.ToNodeUID)
	if !fixed || b.FromNodeUID != c.identity.NodeUID || b.ClusterUID != c.identity.ClusterUID || b.MetaBootstrapDigest != c.identity.MetaBootstrapDigest {
		return SessionResponse{}, errors.New("受限会话身份或固定目标不匹配")
	}
	payload, err := json.Marshal(request)
	if err != nil || len(payload) > min(nodeSessionRequestMaxBytes, int(c.limits.MaxControlBytes)) {
		return SessionResponse{}, errors.New("受限会话请求超过预算")
	}
	ctx, cancel := context.WithTimeout(ctx, c.limits.RequestTimeout)
	defer cancel()
	requestCtx, done, err := c.begin(ctx)
	if err != nil {
		return SessionResponse{}, err
	}
	defer done()
	req, err := http.NewRequestWithContext(requestCtx, http.MethodPost, endpointURL(peer)+nodeSessionPath, bytes.NewReader(payload))
	if err != nil {
		return SessionResponse{}, err
	}
	req.GetBody = nil
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.doForPeer(peer, req)
	if err != nil {
		return SessionResponse{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return SessionResponse{}, responseError(resp)
	}
	maxBytes := min(nodeSessionResponseMaxBytes, int(c.limits.MaxControlBytes))
	body, err := io.ReadAll(io.LimitReader(resp.Body, int64(maxBytes)+1))
	if err != nil {
		return SessionResponse{}, err
	}
	var response SessionResponse
	if err := decodeBootstrapJSON(body, maxBytes, &response); err != nil {
		return SessionResponse{}, err
	}
	if err := validateSessionResponse(request, response); err != nil {
		return SessionResponse{}, err
	}
	if err := requestCtx.Err(); err != nil {
		return SessionResponse{}, err
	}
	return response, nil
}

// ProbeNode 仅对本次权威目录候选做一次挑战，不改变任何普通固定信任。
func (c *Client) ProbeNode(ctx context.Context, peer Peer, request InitRequest) (InitResponse, error) {
	if ctx == nil {
		return InitResponse{}, errors.New("context不能为空")
	}
	if err := validateInitRequest(request); err != nil {
		return InitResponse{}, err
	}
	if validatePeerBinding(peer) != nil || request.ToNodeUID != peer.NodeUID || request.FromNodeUID != c.identity.NodeUID || request.ClusterUID != c.identity.ClusterUID || request.MetaBootstrapDigest != c.identity.MetaBootstrapDigest {
		return InitResponse{}, errors.New("初始化挑战与本机或目录目标身份不匹配")
	}
	payload, err := json.Marshal(request)
	if err != nil || len(payload) > nodeInitMaxBytes {
		return InitResponse{}, errors.New("初始化挑战超过预算")
	}
	ctx, cancel := context.WithTimeout(ctx, c.limits.RequestTimeout)
	defer cancel()
	requestCtx, done, err := c.begin(ctx)
	if err != nil {
		return InitResponse{}, err
	}
	defer done()
	base := c.transports[c.identity.NodeUID]
	if base == nil {
		return InitResponse{}, errors.New("本机Transport缺失")
	}
	tr := base.Clone()
	tr.DisableKeepAlives = true
	tr.TLSClientConfig = base.TLSClientConfig.Clone()
	tr.TLSClientConfig.ServerName = peer.SAN
	verify := func(state tls.ConnectionState) error {
		if len(state.PeerCertificates) == 0 || len(state.VerifiedChains) == 0 {
			return errors.New("初始化目标TLS证书链缺失")
		}
		return validateLeaf(state.PeerCertificates[0], c.identity.ClusterUID, peer.NodeUID, peer.SAN, peer.Fingerprint, true)
	}
	tr.TLSClientConfig.VerifyConnection = verify
	// 独立连接与预算Dial共用；清理必须发生在释放worker之前。
	defer tr.CloseIdleConnections()
	client := &http.Client{Transport: tr, CheckRedirect: func(*http.Request, []*http.Request) error { return errors.New("初始化挑战禁止重定向") }}
	req, err := http.NewRequestWithContext(requestCtx, http.MethodPost, endpointURL(peer)+nodeInitPath, bytes.NewReader(payload))
	if err != nil {
		return InitResponse{}, err
	}
	req.GetBody = nil
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return InitResponse{}, err
	}
	defer resp.Body.Close()
	if resp.TLS == nil || verify(*resp.TLS) != nil {
		return InitResponse{}, errors.New("初始化目标TLS绑定无效")
	}
	if resp.StatusCode != http.StatusOK {
		return InitResponse{}, responseError(resp)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, nodeInitMaxBytes+1))
	if err != nil {
		return InitResponse{}, err
	}
	var response InitResponse
	if err := decodeBootstrapJSON(body, nodeInitMaxBytes, &response); err != nil {
		return InitResponse{}, err
	}
	if err := validateInitResponse(request, response); err != nil {
		return InitResponse{}, err
	}
	if response.Receipt.Binding.SAN != peer.SAN || response.Receipt.Binding.Fingerprint != peer.Fingerprint || response.Receipt.Endpoints.Raft != peer.Endpoint {
		return InitResponse{}, errors.New("初始化回执与本次目录目标不匹配")
	}
	if err := requestCtx.Err(); err != nil {
		return InitResponse{}, err
	}
	return response, nil
}
func (c *Client) request(ctx context.Context, h Header, kind recordKind, payload []byte) (*http.Response, error) {
	if ctx == nil {
		return nil, errors.New("context不能为空")
	}
	if err := h.Validate(); err != nil {
		return nil, err
	}
	if h.FromNode != c.identity.NodeUID {
		return nil, errors.New("header FromNode不等于本机身份")
	}
	peer, err := c.identity.scopedPeer(h)
	if err != nil {
		return nil, err
	}
	fixed, err := encodeWireHeader(kind, h, uint64(len(payload)), c.limits)
	if err != nil {
		return nil, err
	}
	body := make([]byte, 0, len(fixed)+len(payload))
	body = append(body, fixed...)
	body = append(body, payload...)
	timeoutCancel := func() {}
	if deadline, ok := ctx.Deadline(); !ok || time.Until(deadline) > c.limits.RequestTimeout {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, c.limits.RequestTimeout)
		timeoutCancel = cancel
	}
	reqCtx, done, err := c.begin(ctx)
	if err != nil {
		timeoutCancel()
		return nil, err
	}
	finishOnce := sync.Once{}
	finish := func() { finishOnce.Do(func() { done(); timeoutCancel() }) }
	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, endpointURL(peer)+EndpointPath, bytes.NewReader(body))
	if err != nil {
		finish()
		return nil, err
	}
	req.Header.Set("Content-Type", "application/octet-stream")
	req.GetBody = nil
	resp, err := c.doForScopedPeer(peer, h, req)
	if err != nil {
		finish()
		return nil, err
	}
	resp.Body = &completionBody{ReadCloser: resp.Body, finish: finish}
	return resp, nil
}
func (c *Client) Send(ctx context.Context, h Header, message raftpb.Message) error {
	if err := validateMessageObject(message, c.limits.MaxRecordBytes, true); err != nil {
		return err
	}
	if message.Type == raftpb.MsgApp && len(message.Entries) > 0 {
		max := c.limits.MaxRecordBytes - recordFixedBytes - uint64(c.limits.MaxHeaderBytes)
		parts, err := SplitAppend(message, max)
		if err != nil {
			return err
		}
		if len(parts) > 1 {
			for _, part := range parts {
				if err := c.sendOne(ctx, h, part); err != nil {
					return err
				}
			}
			return nil
		}
	}
	return c.sendOne(ctx, h, message)
}
func (c *Client) sendOne(ctx context.Context, h Header, message raftpb.Message) error {
	if !allowedRaftType(message.Type) || message.From != h.From || message.To != h.To {
		return errors.New("Raft消息与Header不匹配")
	}
	payload, err := message.Marshal()
	if err != nil {
		return err
	}
	if err = PrescanRaftMessage(payload); err != nil {
		return err
	}
	resp, err := c.request(ctx, h, recordMessage, payload)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		return responseError(resp)
	}
	return nil
}
func (c *Client) Control(ctx context.Context, h Header, request ControlRequest) (ControlResponse, error) {
	if err := validateControlRequest(request, h); err != nil {
		return ControlResponse{}, err
	}
	payload, err := json.Marshal(request)
	if err != nil {
		return ControlResponse{}, err
	}
	resp, err := c.request(ctx, h, recordControl, payload)
	if err != nil {
		return ControlResponse{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return ControlResponse{}, responseError(resp)
	}
	var wire wireRecordHeader
	wire, err = decodeWireHeader(resp.Body, c.limits)
	if err != nil {
		return ControlResponse{}, err
	}
	if wire.Kind != recordResponse || wire.Header != h {
		return ControlResponse{}, errors.New("control response header不匹配")
	}
	data, err := readPayload(resp.Body, wire)
	if err != nil {
		return ControlResponse{}, err
	}
	if err = expectEOF(resp.Body); err != nil {
		return ControlResponse{}, err
	}
	var response ControlResponse
	if err = decodeCanonical(data, &response); err != nil {
		return response, err
	}
	if err = validateControlResponse(request, response); err != nil {
		return response, err
	}
	return response, nil
}

// BootstrapNode 向固定 controller 发起单次受限读取，不重试或修改任何状态。
func (c *Client) BootstrapNode(ctx context.Context, request BootstrapRequest) (BootstrapResponse, error) {
	if ctx == nil {
		return BootstrapResponse{}, errors.New("context不能为空")
	}
	if err := validateBootstrapRequest(request); err != nil {
		return BootstrapResponse{}, err
	}
	if request.ClusterUID != c.identity.ClusterUID || request.FromNodeUID != c.identity.NodeUID || request.MetaBootstrapDigest != c.identity.MetaBootstrapDigest {
		return BootstrapResponse{}, errors.New("引导请求与本机身份不匹配")
	}
	peer, ok := c.identity.peer(request.ToNodeUID)
	if !ok || peer.NodeUID == c.identity.NodeUID {
		return BootstrapResponse{}, errors.New("引导目标不是固定远端")
	}
	payload, err := json.Marshal(request)
	if err != nil || len(payload) > bootstrapRequestMaxBytes {
		return BootstrapResponse{}, errors.New("引导请求超过预算")
	}
	ctx, cancel := context.WithTimeout(ctx, c.limits.RequestTimeout)
	defer cancel()
	requestCtx, done, err := c.begin(ctx)
	if err != nil {
		return BootstrapResponse{}, err
	}
	defer done()
	req, err := http.NewRequestWithContext(requestCtx, http.MethodPost, endpointURL(peer)+nodeBootstrapPath, bytes.NewReader(payload))
	if err != nil {
		return BootstrapResponse{}, err
	}
	// 不设置 GetBody，避免 Transport 对已复用连接上的请求作隐式重试。
	req.GetBody = nil
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.doForPeer(peer, req)
	if err != nil {
		return BootstrapResponse{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return BootstrapResponse{}, responseError(resp)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, bootstrapResponseMaxBytes+1))
	if err != nil {
		return BootstrapResponse{}, err
	}
	var response BootstrapResponse
	if err := decodeBootstrapJSON(body, bootstrapResponseMaxBytes, &response); err != nil {
		return BootstrapResponse{}, err
	}
	if err := validateBootstrapResponse(request, response); err != nil {
		return BootstrapResponse{}, err
	}
	self, _ := c.identity.peer(c.identity.NodeUID)
	if response.Proof.Value.BootstrapNode.Node.Binding.SAN != self.SAN || response.Proof.Value.BootstrapNode.Node.Binding.Fingerprint != self.Fingerprint {
		return BootstrapResponse{}, errors.New("引导响应不属于本机证书绑定")
	}
	return response, nil
}
func (c *Client) Snapshot(ctx context.Context, h Header, message raftpb.Message, manifest storage.SnapshotManifest, export storage.SnapshotExport) (retErr error) {
	if ctx == nil {
		return errors.Join(errors.New("context不能为空"), exportCloseIfPresent(export, context.Background()))
	}
	if export == nil {
		return errors.New("snapshot输入无效")
	}
	var releaseClient func()
	var pr *io.PipeReader
	var writerDone <-chan error
	defer func() {
		// 先打断网络读取，再等待写端完全退出；此后export不会再有并发ReadAt。
		if pr != nil {
			_ = pr.Close()
		}
		if writerDone != nil {
			if writerErr := <-writerDone; writerErr != nil {
				retErr = errors.Join(retErr, writerErr)
			}
		}
		// 请求ctx可能已被取消，但Close必须等待真实文件句柄/Pin退出。
		retErr = errors.Join(retErr, export.Close(context.Background()))
		if releaseClient != nil {
			releaseClient()
		}
	}()
	if message.Type != raftpb.MsgSnap || message.Snapshot == nil || message.From != h.From || message.To != h.To {
		return errors.New("snapshot输入无效")
	}
	if !reflect.DeepEqual(manifest, export.Manifest()) {
		return errors.New("snapshot manifest与export不匹配")
	}
	peer, err := c.identity.scopedPeer(h)
	if err != nil {
		return err
	}
	if err := h.Validate(); err != nil {
		return err
	}
	if h.FromNode != c.identity.NodeUID {
		return errors.New("snapshot来源header无效")
	}
	reqCtx, release, err := c.begin(ctx)
	if err != nil {
		return err
	}
	// 由统一cleanup最后释放worker额度，保证source.Close也纳入Client.Close join。
	releaseClient = release
	pr, pw := io.Pipe()
	writerDoneCh := make(chan error, 1)
	writerDone = writerDoneCh
	go func() {
		writeErr := writeSnapshotStart(pw, h, message, manifest, c.limits)
		if writeErr == nil {
			writeErr = writeSnapshotChunks(reqCtx, pw, h, export, c.limits)
		}
		_ = pw.CloseWithError(writeErr)
		writerDoneCh <- writeErr
	}()
	// 捕获释放动作供统一cleanup在export.Close之后执行。
	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, endpointURL(peer)+EndpointPath, pr)
	if err != nil {
		_ = pr.Close()
		return err
	}
	req.Header.Set("Content-Type", "application/octet-stream")
	resp, err := c.doForScopedPeer(peer, h, req)
	if err != nil {
		_ = pr.Close()
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return responseError(resp)
	}
	wire, err := decodeWireHeader(resp.Body, c.limits)
	if err != nil {
		return err
	}
	if wire.Kind != recordResponse || wire.Header != h {
		return errors.New("snapshot ACK header不匹配")
	}
	payload, err := readPayload(resp.Body, wire)
	if err != nil {
		return err
	}
	if err = expectEOF(resp.Body); err != nil {
		return err
	}
	var ack struct {
		Ack bool `json:"ack"`
	}
	if err = decodeCanonical(payload, &ack); err != nil || !ack.Ack {
		return errors.Join(errors.New("snapshot未获得安装ACK"), err)
	}
	return nil
}

// HTTPError保留有限响应的状态分类，供明确的只读调用者决定是否重新读取。
// 类型本身不触发传输重试，写请求仍保持单次派发及UNKNOWN语义。
type HTTPError struct {
	StatusCode int
	message    string
}

// ErrHandlerCapacity 表示对端在进入请求处理器前因容量保护返回 503。
var ErrHandlerCapacity = errors.New("RaftPlane handler capacity exceeded")

// ErrInvalidControlRequest 表示对端在执行之前拒绝了控制请求格式。
var ErrInvalidControlRequest = errors.New("RaftPlane invalid control request")

// ErrQueueRouteUnavailable 表示固定对端暂时不能提供线性一致的队列路由证明。
var ErrQueueRouteUnavailable = errors.New("RaftPlane queue route read unavailable")

// ErrControlProposalNotAdmitted 表示固定对端明确拒绝了安装提议，提议未进入 Raft。
var ErrControlProposalNotAdmitted = errors.New("RaftPlane control proposal not admitted")

const (
	handlerCapacityExceeded = "handler capacity exceeded"
	invalidControlRequest   = "invalid control request"
	controlProposalRejected = "control proposal not admitted"
	queueRouteUnavailable   = "queue route read unavailable"
)

func (e *HTTPError) Is(target error) bool {
	switch target {
	case ErrHandlerCapacity:
		return e.StatusCode == http.StatusServiceUnavailable && e.message == handlerCapacityExceeded
	case ErrInvalidControlRequest:
		return e.StatusCode == http.StatusBadRequest && e.message == invalidControlRequest
	case ErrControlProposalNotAdmitted:
		return e.StatusCode == http.StatusConflict && e.message == controlProposalRejected
	case ErrQueueRouteUnavailable:
		return e.StatusCode == http.StatusServiceUnavailable && e.message == queueRouteUnavailable
	default:
		return false
	}
}

func (e *HTTPError) Error() string {
	return fmt.Sprintf("RaftPlane HTTP %d: %s", e.StatusCode, e.message)
}

func responseError(resp *http.Response) error {
	data, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
	return &HTTPError{StatusCode: resp.StatusCode, message: strings.TrimSpace(string(data))}
}
func exportCloseIfPresent(export storage.SnapshotExport, ctx context.Context) error {
	if export == nil {
		return nil
	}
	return export.Close(ctx)
}
func (c *Client) Close(ctx context.Context) error {
	if c == nil {
		return nil
	}
	c.mu.Lock()
	if !c.closed {
		c.closed = true
		c.cancel()
		for _, transport := range c.transports {
			transport.CloseIdleConnections()
		}
		for _, entry := range c.dataClients {
			entry.transport.CloseIdleConnections()
		}
	}
	c.mu.Unlock()
	done := make(chan struct{})
	go func() { c.workers.Wait(); close(done) }()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
