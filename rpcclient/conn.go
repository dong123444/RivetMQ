package rpcclient

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/url"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"time"

	"golang.org/x/net/http2"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
)

const (
	hardMaxInflight      = 64
	hardMaxRequestBytes  = 4 << 20
	hardMaxResponseBytes = 4 << 20
	hardMaxMetadataBytes = 16 << 10
	hardMaxRPCTimeout    = 2 * time.Minute
	connectionIdleTime   = 30 * time.Second
)

// Config 只容许显式 TLS endpoint 和有限的每调用资源预算。
type Config struct {
	Endpoint    string
	TLS         *tls.Config
	APIKey      string
	MaxInflight int
	Timeout     time.Duration
	// MaxRequestBytes 限制 protobuf 编码请求体，不含 gRPC 五字节帧头。
	MaxRequestBytes int
	// MaxResponseBytes 限制 protobuf 编码响应体，不含 gRPC 五字节帧头。
	MaxResponseBytes int
	// MaxMetadataBytes 限制 HTTP/2 请求或响应 header list。
	MaxMetadataBytes int
}

// String 隐去 API Key，避免配置意外写入日志。
func (c Config) String() string {
	return fmt.Sprintf("Config{Endpoint:%q APIKey:[REDACTED] MaxInflight:%d Timeout:%s MaxRequestBytes:%d MaxResponseBytes:%d MaxMetadataBytes:%d}", c.Endpoint, c.MaxInflight, c.Timeout, c.MaxRequestBytes, c.MaxResponseBytes, c.MaxMetadataBytes)
}

// GoString 为 %#v 提供同样脱敏的展示。
func (c Config) GoString() string { return c.String() }

// MarshalJSON 只输出非机密配置字段。
func (c Config) MarshalJSON() ([]byte, error) {
	return json.Marshal(struct {
		Endpoint         string `json:"endpoint"`
		MaxInflight      int    `json:"max_inflight"`
		TimeoutNanos     int64  `json:"timeout_nanos"`
		MaxRequestBytes  int    `json:"max_request_bytes"`
		MaxResponseBytes int    `json:"max_response_bytes"`
		MaxMetadataBytes int    `json:"max_metadata_bytes"`
	}{c.Endpoint, c.MaxInflight, int64(c.Timeout), c.MaxRequestBytes, c.MaxResponseBytes, c.MaxMetadataBytes})
}

// Conn 为生成的 unary stub 提供 ClientConnInterface，并复用同一端点的 TLS 连接。
type Conn struct {
	config Config
	target *url.URL
	tls    *tls.Config

	baseCtx context.Context
	cancel  context.CancelFunc
	gate    chan struct{}
	dialing chan struct{}

	mu        sync.Mutex
	closing   bool
	active    map[net.Conn]struct{}
	current   *http2.ClientConn
	expiresAt time.Time
	inflight  sync.WaitGroup
	closeDone chan struct{}
}

// trackedConn 在 HTTP/2 因空闲、EOF 或关闭归还底层连接时同步退出登记。
type trackedConn struct {
	net.Conn
	owner *Conn
}

func (conn *trackedConn) Close() error {
	err := conn.Conn.Close()
	conn.owner.unregisterActive(conn)
	return err
}

var _ grpc.ClientConnInterface = (*Conn)(nil)

// New 验证 TLS endpoint 与可收紧的资源预算，不会在构造阶段建立连接。
func New(config Config) (*Conn, error) {
	target, err := parseEndpoint(config.Endpoint)
	if err != nil || config.TLS == nil || config.TLS.InsecureSkipVerify || config.TLS.MinVersion != tls.VersionTLS13 || config.TLS.MaxVersion != 0 && config.TLS.MaxVersion < tls.VersionTLS13 {
		return nil, fmt.Errorf("rpcclient: 无效的 TLS endpoint 或 TLS 配置")
	}
	if !validAPIKey(config.APIKey) || config.MaxInflight <= 0 || config.MaxInflight > hardMaxInflight || config.Timeout <= 0 || config.Timeout > hardMaxRPCTimeout {
		return nil, fmt.Errorf("rpcclient: 超出调用预算或 API Key 格式无效")
	}
	if !bounded(config.MaxRequestBytes, hardMaxRequestBytes) || !bounded(config.MaxResponseBytes, hardMaxResponseBytes) || !bounded(config.MaxMetadataBytes, hardMaxMetadataBytes) {
		return nil, fmt.Errorf("rpcclient: 超出字节预算")
	}
	config.MaxRequestBytes = defaulted(config.MaxRequestBytes, hardMaxRequestBytes)
	config.MaxResponseBytes = defaulted(config.MaxResponseBytes, hardMaxResponseBytes)
	config.MaxMetadataBytes = defaulted(config.MaxMetadataBytes, hardMaxMetadataBytes)
	baseCtx, cancel := context.WithCancel(context.Background())
	tlsConfig := config.TLS.Clone()
	if config.TLS.RootCAs != nil {
		// RootCAs 是可变的证书池；复制后与调用方配置隔离。
		tlsConfig.RootCAs = config.TLS.RootCAs.Clone()
	}
	if tlsConfig.ServerName != "" && !strings.EqualFold(tlsConfig.ServerName, target.Hostname()) {
		cancel()
		return nil, fmt.Errorf("rpcclient: TLS ServerName 必须匹配 endpoint hostname")
	}
	tlsConfig.ServerName = target.Hostname()
	tlsConfig.MinVersion = tls.VersionTLS13
	tlsConfig.NextProtos = []string{"h2"}
	return &Conn{
		config: config, target: target, tls: tlsConfig, baseCtx: baseCtx, cancel: cancel,
		gate: make(chan struct{}, config.MaxInflight), dialing: make(chan struct{}, 1),
		active: make(map[net.Conn]struct{}), closeDone: make(chan struct{}),
	}, nil
}

func defaulted(value, fallback int) int {
	if value == 0 {
		return fallback
	}
	return value
}

func bounded(value, hard int) bool { return value >= 0 && (value == 0 || value <= hard) }

func parseEndpoint(endpoint string) (*url.URL, error) {
	parsed, err := url.Parse(endpoint)
	if err != nil || parsed.Scheme != "https" || parsed.User != nil || parsed.Host == "" || parsed.Path != "" || parsed.RawQuery != "" || parsed.Fragment != "" || parsed.Opaque != "" || parsed.ForceQuery {
		return nil, ErrInvalidArgument
	}
	host, port, err := net.SplitHostPort(parsed.Host)
	if err != nil || host == "" || port == "" {
		return nil, ErrInvalidArgument
	}
	portNumber, err := strconv.Atoi(port)
	if err != nil || portNumber <= 0 || portNumber > 65535 {
		return nil, ErrInvalidArgument
	}
	return parsed, nil
}

func validAPIKey(key string) bool {
	if key == "" || len(key) > hardMaxMetadataBytes/2 {
		return false
	}
	for _, value := range key {
		if value < 0x21 || value > 0x7e {
			return false
		}
	}
	return true
}

// String 隐去连接内的身份材料。
func (c *Conn) String() string {
	if c == nil {
		return "Conn<nil>"
	}
	return "Conn{" + c.config.String() + "}"
}

// GoString 提供连接的脱敏 %#v 表示。
func (c *Conn) GoString() string { return c.String() }

// MarshalJSON 复用脱敏后的配置展示。
func (c *Conn) MarshalJSON() ([]byte, error) {
	if c == nil {
		return []byte("null"), nil
	}
	return json.Marshal(c.config)
}

// Invoke 执行一次且仅一次 gRPC unary HTTP/2 RoundTrip。
func (c *Conn) Invoke(ctx context.Context, method string, args any, reply any, _ ...grpc.CallOption) error {
	if c == nil {
		return ErrClosed
	}
	if ctx == nil {
		return ErrInvalidArgument
	}
	requestMessage, ok := args.(proto.Message)
	if !ok || isNilMessage(requestMessage) || !validMethod(method) {
		return ErrInvalidArgument
	}
	responseMessage, ok := reply.(proto.Message)
	if !ok || isNilMessage(responseMessage) {
		return ErrInvalidArgument
	}
	if proto.Size(requestMessage) > c.config.MaxRequestBytes {
		return ErrInvalidArgument
	}
	encoded, err := proto.Marshal(requestMessage)
	if err != nil {
		return ErrInvalidArgument
	}
	if len(encoded) > c.config.MaxRequestBytes {
		return ErrInvalidArgument
	}
	frame := marshalFrame(encoded)
	if requestMetadataSize(c.target, method, c.config.APIKey, ctx) > c.config.MaxMetadataBytes {
		return ErrInvalidArgument
	}

	callCtx, cancel := context.WithTimeout(ctx, c.config.Timeout)
	stopBase := context.AfterFunc(c.baseCtx, cancel)
	defer func() {
		stopBase()
		cancel()
	}()
	if err := callCtx.Err(); err != nil {
		if errors.Is(c.baseCtx.Err(), context.Canceled) {
			return ErrClosed
		}
		return fmt.Errorf("%w: %w", ErrNotSent, err)
	}
	c.mu.Lock()
	if c.closing {
		c.mu.Unlock()
		return ErrClosed
	}
	select {
	case c.gate <- struct{}{}:
		c.inflight.Add(1)
	default:
		c.mu.Unlock()
		return ErrOverloaded
	}
	c.mu.Unlock()
	defer func() {
		<-c.gate
		c.inflight.Done()
	}()

	if err := callCtx.Err(); err != nil {
		if errors.Is(c.baseCtx.Err(), context.Canceled) {
			return ErrClosed
		}
		return fmt.Errorf("%w: %w", ErrNotSent, err)
	}
	return c.roundTripOnce(callCtx, method, frame, responseMessage)
}

func (c *Conn) reserveCurrent() *http2.ClientConn {
	c.mu.Lock()
	current, expiresAt := c.current, c.expiresAt
	c.mu.Unlock()
	if current == nil {
		return nil
	}
	now := time.Now
	if c.tls.Time != nil {
		now = c.tls.Time
	}
	if !expiresAt.IsZero() && !now().Before(expiresAt) {
		current.SetDoNotReuse()
		return nil
	}
	if current.ReserveNewRequest() {
		return current
	}
	return nil
}

func (c *Conn) reserveConnection(ctx context.Context) (*http2.ClientConn, error) {
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrNotSent, err)
	}
	if current := c.reserveCurrent(); current != nil {
		return current, nil
	}
	// 同一端点只允许一个拨号在途；其他调用在各自期限内等待可复用连接。
	select {
	case c.dialing <- struct{}{}:
		defer func() { <-c.dialing }()
	case <-ctx.Done():
		return nil, fmt.Errorf("%w: %w", ErrNotSent, ctx.Err())
	}
	if current := c.reserveCurrent(); current != nil {
		return current, nil
	}
	raw, err := (&net.Dialer{Timeout: c.config.Timeout}).DialContext(ctx, "tcp", c.target.Host)
	if err != nil {
		return nil, ErrNotSent
	}
	netConn := &trackedConn{Conn: raw, owner: c}
	if !c.registerActive(netConn) {
		_ = netConn.Close()
		return nil, ErrClosed
	}
	stopClose := context.AfterFunc(ctx, func() { _ = netConn.Close() })
	published := false
	defer func() {
		stopClose()
		if !published {
			_ = netConn.Close()
		}
	}()

	tlsConn := tls.Client(netConn, c.tls.Clone())
	if err := tlsConn.HandshakeContext(ctx); err != nil {
		return nil, ErrNotSent
	}
	state := tlsConn.ConnectionState()
	if state.Version != tls.VersionTLS13 || state.NegotiatedProtocol != "h2" || !state.NegotiatedProtocolIsMutual {
		return nil, ErrNotSent
	}
	transport := &http2.Transport{
		DisableCompression:         true,
		MaxHeaderListSize:          uint32(c.config.MaxMetadataBytes),
		IdleConnTimeout:            connectionIdleTime,
		StrictMaxConcurrentStreams: true,
	}
	clientConn, err := transport.NewClientConn(tlsConn)
	if err != nil || !stopClose() || ctx.Err() != nil || !clientConn.ReserveNewRequest() {
		return nil, ErrNotSent
	}
	var expiresAt time.Time
	for _, chain := range state.VerifiedChains {
		for _, cert := range chain {
			if expiresAt.IsZero() || cert.NotAfter.Before(expiresAt) {
				expiresAt = cert.NotAfter
			}
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closing {
		return nil, ErrClosed
	}
	c.current, c.expiresAt = clientConn, expiresAt
	published = true
	return clientConn, nil
}

func (c *Conn) registerActive(conn net.Conn) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closing {
		return false
	}
	c.active[conn] = struct{}{}
	return true
}

func (c *Conn) unregisterActive(conn net.Conn) {
	c.mu.Lock()
	delete(c.active, conn)
	c.mu.Unlock()
}

func isNilMessage(message proto.Message) bool {
	if message == nil {
		return true
	}
	value := reflect.ValueOf(message)
	return value.Kind() == reflect.Pointer && value.IsNil()
}

func validMethod(method string) bool {
	if len(method) < 4 || method[0] != '/' || strings.Count(method[1:], "/") != 1 {
		return false
	}
	for _, value := range method {
		if value <= 0x20 || value == 0x7f || value == '?' || value == '#' || value == '\\' {
			return false
		}
	}
	return true
}

// NewStream 明确拒绝非 unary 调用。
func (c *Conn) NewStream(context.Context, *grpc.StreamDesc, string, ...grpc.CallOption) (grpc.ClientStream, error) {
	return nil, ErrUnsupported
}

// CloseContext 封闭新调用、取消并关闭实际连接，再等待所有 Invoke 退出。
func (c *Conn) CloseContext(ctx context.Context) error {
	if c == nil {
		return nil
	}
	if ctx == nil {
		return ErrInvalidArgument
	}
	c.mu.Lock()
	if !c.closing {
		c.closing = true
		c.cancel()
		sockets := make([]net.Conn, 0, len(c.active))
		for conn := range c.active {
			sockets = append(sockets, conn)
		}
		go func() {
			for _, conn := range sockets {
				_ = conn.Close()
			}
			c.inflight.Wait()
			close(c.closeDone)
		}()
	}
	done := c.closeDone
	c.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Close 阻塞直到所有实际 Invoke 退出。
func (c *Conn) Close() error {
	return c.CloseContext(context.Background())
}
