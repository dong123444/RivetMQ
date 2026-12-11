package publicapi

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"reflect"
	"strings"
	"sync"
	"time"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/meta"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/tap"
	"google.golang.org/protobuf/proto"
)

var (
	errServerClosed = errors.New("publicapi: server closed")
	errOverloaded   = status.Error(codes.ResourceExhausted, "public API capacity exhausted")
)

// Backend 是节点适配层与传输层之间的固定 gRPC 服务分派边界。
// 仅允许 Client/Admin 已登记的生成 RPC，不能承载通用命令或任意反射调用。
type Backend interface {
	AuthenticateAPIKeyForUse(raw string, use meta.AuthorityUse) (auth.Session, error)
	ClientRPC(context.Context, auth.Session, string, proto.Message) (proto.Message, error)
	AdminRPC(context.Context, auth.Session, string, proto.Message) (proto.Message, error)
}

// MetricsAuthorizer 在 HTTP metrics 暴露前检查 cluster.inspect 权限。
type MetricsAuthorizer interface {
	AuthorizeMetrics(context.Context, auth.Session) error
}

// ListenerOptions 描述一个独立 TLS listener 及必须显式声明的 advertise endpoint。
type ListenerOptions struct {
	ListenAddress     string
	AdvertiseEndpoint string
	TLS               *tls.Config
	Limits            Limits
}

// Options 包含三个互相独立的公共面 listener 与服务适配器。
type Options struct {
	Client         ListenerOptions
	Admin          ListenerOptions
	HTTP           ListenerOptions
	Backend        Backend
	MetricsHandler http.Handler
	TracerProvider trace.TracerProvider
	Ready          func() bool
	// ObserveClaimResult 记录公开 Client 监听器的 Claim 请求结果，回调可并发执行且不得阻塞请求处理。
	ObserveClaimResult func(result string, duration time.Duration, limitReason string)
	// ObserveClaimRejectActive 记录字节预算拒绝时刻的领取活动字节占用（字节），与 ObserveClaimResult 同样不得阻塞。
	ObserveClaimRejectActive func(activeBytes float64)
}

// EndpointSet 只在三个 listener 都成功绑定后由 Endpoints 暴露。
type EndpointSet struct {
	Client string
	Admin  string
	HTTP   string
}

// Server 管理相互隔离的 Client、Admin 与 HTTP 公共 listener。
type Server struct {
	options         Options
	clientLimits    Limits
	adminLimits     Limits
	httpLimits      Limits
	clientAdmission *admission
	adminAdmission  *admission
	httpAdmission   *admission
	clientGRPC      *grpc.Server
	adminGRPC       *grpc.Server
	httpServer      *http.Server
	mu              sync.Mutex
	started         bool
	closing         bool
	listeners       []net.Listener
	endpoints       EndpointSet
	serveWG         sync.WaitGroup
	closeOnce       sync.Once
	closeDone       chan struct{}
	closeErr        error
	httpBaseCtx     context.Context
	httpBaseCancel  context.CancelFunc
}

type contextKey uint8

const (
	leaseContextKey contextKey = iota + 1
	sessionContextKey
	claimRPCContextKey
)

// New 验证 listener、TLS 与硬预算，并创建尚未开始接纳的服务。
func New(options Options) (*Server, error) {
	if options.Backend == nil {
		return nil, errors.New("publicapi: backend is required")
	}
	clientLimits, err := options.Client.Limits.normalized()
	if err != nil {
		return nil, fmt.Errorf("publicapi: client limits: %w", err)
	}
	adminLimits, err := options.Admin.Limits.normalized()
	if err != nil {
		return nil, fmt.Errorf("publicapi: admin limits: %w", err)
	}
	httpLimits, err := options.HTTP.Limits.normalized()
	if err != nil {
		return nil, fmt.Errorf("publicapi: http limits: %w", err)
	}
	for name, listener := range map[string]ListenerOptions{"client": options.Client, "admin": options.Admin, "http": options.HTTP} {
		if err := validateListenerOptions(listener); err != nil {
			return nil, fmt.Errorf("publicapi: %s listener: %w", name, err)
		}
	}
	if options.Client.ListenAddress == options.Admin.ListenAddress || options.Client.ListenAddress == options.HTTP.ListenAddress || options.Admin.ListenAddress == options.HTTP.ListenAddress {
		return nil, errors.New("publicapi: listen addresses must be distinct")
	}
	if options.Client.AdvertiseEndpoint == options.Admin.AdvertiseEndpoint || options.Client.AdvertiseEndpoint == options.HTTP.AdvertiseEndpoint || options.Admin.AdvertiseEndpoint == options.HTTP.AdvertiseEndpoint {
		return nil, errors.New("publicapi: advertise endpoints must be distinct")
	}
	server := &Server{
		options:         options,
		clientLimits:    clientLimits,
		adminLimits:     adminLimits,
		httpLimits:      httpLimits,
		clientAdmission: newAdmission(clientLimits),
		adminAdmission:  newAdmission(adminLimits),
		httpAdmission:   newAdmission(httpLimits),
		closeDone:       make(chan struct{}),
		httpBaseCtx:     context.Background(),
	}
	server.clientGRPC = newGRPCServer(server.clientAdmission, options.Backend, options.TracerProvider, serverTLS(options.Client.TLS, "h2"), clientLimits, options.ObserveClaimResult, options.ObserveClaimRejectActive)
	server.adminGRPC = newGRPCServer(server.adminAdmission, options.Backend, options.TracerProvider, serverTLS(options.Admin.TLS, "h2"), adminLimits, nil, nil)
	apiv1.RegisterClientServer(server.clientGRPC, &clientService{Backend: options.Backend})
	apiv1.RegisterAdminServer(server.adminGRPC, &adminService{Backend: options.Backend})
	server.httpServer = &http.Server{
		Handler:           httpHandler(options.MetricsHandler, server.httpAdmission, options.Backend, options.Ready),
		ReadHeaderTimeout: 5 * time.Second,
		MaxHeaderBytes:    httpLimits.MaxMetadataBytes,
		BaseContext: func(net.Listener) context.Context {
			server.mu.Lock()
			defer server.mu.Unlock()
			if server.httpBaseCtx == nil {
				return context.Background()
			}
			return server.httpBaseCtx
		},
	}
	return server, nil
}

func validateListenerOptions(options ListenerOptions) error {
	if _, _, err := net.SplitHostPort(options.ListenAddress); err != nil {
		return errors.New("listen address must be host:port")
	}
	endpoint, err := url.Parse(options.AdvertiseEndpoint)
	if err != nil || endpoint.Scheme != "https" || endpoint.User != nil || endpoint.Host == "" || endpoint.Path != "" || endpoint.RawQuery != "" || endpoint.Fragment != "" || endpoint.Opaque != "" {
		return errors.New("advertise endpoint must be https://host:port")
	}
	if _, _, err := net.SplitHostPort(endpoint.Host); err != nil {
		return errors.New("advertise endpoint must include a port")
	}
	if options.TLS == nil || len(options.TLS.Certificates) == 0 && options.TLS.GetCertificate == nil || options.TLS.MaxVersion != 0 && options.TLS.MaxVersion < tls.VersionTLS13 {
		return errors.New("TLS 1.3 server certificate is required")
	}
	return nil
}

// Start 绑定全部 listener 后才发布 advertise endpoint。
func (s *Server) Start(ctx context.Context) error {
	if s == nil || ctx == nil {
		return errors.New("publicapi: server and context are required")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.started || s.closing {
		return errServerClosed
	}
	s.started = true
	configs := []ListenerOptions{s.options.Client, s.options.Admin, s.options.HTTP}
	listeners := make([]net.Listener, 0, len(configs))
	for _, config := range configs {
		listener, err := net.Listen("tcp", config.ListenAddress)
		if err != nil {
			for _, bound := range listeners {
				_ = bound.Close()
			}
			s.closing = true
			s.clientAdmission.closeAdmission()
			s.adminAdmission.closeAdmission()
			s.httpAdmission.closeAdmission()
			return fmt.Errorf("publicapi: bind listener: %w", err)
		}
		listeners = append(listeners, listener)
	}
	s.listeners = listeners
	s.httpBaseCtx, s.httpBaseCancel = context.WithCancel(context.Background())
	clientListener := limitConnections(listeners[0], s.clientLimits.MaxConnections)
	adminListener := limitConnections(listeners[1], s.adminLimits.MaxConnections)
	httpListener := limitConnections(tls.NewListener(listeners[2], serverTLS(s.options.HTTP.TLS, "http/1.1")), s.httpLimits.MaxConnections)
	s.endpoints = EndpointSet{Client: s.options.Client.AdvertiseEndpoint, Admin: s.options.Admin.AdvertiseEndpoint, HTTP: s.options.HTTP.AdvertiseEndpoint}
	s.serveWG.Add(3)
	go func() { defer s.serveWG.Done(); _ = s.clientGRPC.Serve(clientListener) }()
	go func() { defer s.serveWG.Done(); _ = s.adminGRPC.Serve(adminListener) }()
	go func() { defer s.serveWG.Done(); _ = s.httpServer.Serve(httpListener) }()
	go func() {
		select {
		case <-ctx.Done():
			_ = s.Close(context.Background())
		case <-s.closeDone:
		}
	}()
	return nil
}

func serverTLS(config *tls.Config, protocol string) *tls.Config {
	clone := config.Clone()
	if clone.RootCAs != nil {
		clone.RootCAs = clone.RootCAs.Clone()
	}
	if clone.ClientCAs != nil {
		clone.ClientCAs = clone.ClientCAs.Clone()
	}
	clone.Certificates = append(clone.Certificates[:0:0], clone.Certificates...)
	clone.MinVersion = tls.VersionTLS13
	clone.NextProtos = []string{protocol}
	return clone
}

// Endpoints 返回成功绑定的公开地址；关闭或绑定失败后为空。
func (s *Server) Endpoints() EndpointSet {
	if s == nil {
		return EndpointSet{}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.started || s.closing {
		return EndpointSet{}
	}
	return s.endpoints
}

// Close 先封闭接纳，再取消 RPC 并等待真实 handler、transport 与 listener 退出。
func (s *Server) Close(ctx context.Context) error {
	if s == nil {
		return nil
	}
	if ctx == nil {
		return errors.New("publicapi: close context is required")
	}
	s.closeOnce.Do(func() {
		s.mu.Lock()
		s.closing = true
		s.endpoints = EndpointSet{}
		listeners := append([]net.Listener(nil), s.listeners...)
		cancelHTTP := s.httpBaseCancel
		s.clientAdmission.closeAdmission()
		s.adminAdmission.closeAdmission()
		s.httpAdmission.closeAdmission()
		s.mu.Unlock()
		for _, listener := range listeners {
			_ = listener.Close()
		}
		if cancelHTTP != nil {
			cancelHTTP()
		}
		go func() {
			s.clientGRPC.Stop()
			s.adminGRPC.Stop()
			_ = s.httpServer.Close()
			s.clientAdmission.handlers.Wait()
			s.adminAdmission.handlers.Wait()
			s.httpAdmission.handlers.Wait()
			s.serveWG.Wait()
			close(s.closeDone)
		}()
	})
	select {
	case <-s.closeDone:
		return s.closeErr
	case <-ctx.Done():
		return ctx.Err()
	}
}

func newGRPCServer(adm *admission, backend Backend, provider trace.TracerProvider, tlsConfig *tls.Config, limits Limits, observeClaimResult func(string, time.Duration, string), observeClaimRejectActive func(float64)) *grpc.Server {
	return grpc.NewServer(
		grpc.Creds(credentials.NewTLS(tlsConfig)),
		grpc.MaxRecvMsgSize(limits.MaxRecvMsgBytes),
		grpc.MaxSendMsgSize(limits.MaxSendMsgBytes),
		grpc.MaxHeaderListSize(uint32(limits.MaxMetadataBytes)),
		grpc.MaxConcurrentStreams(uint32(max(1, min(1024, adm.limits.MaxHandlers)))),
		grpc.InTapHandle(func(ctx context.Context, info *tap.Info) (context.Context, error) {
			observe := observeClaimResult != nil && info.FullMethodName == apiv1.Client_Claim_FullMethodName
			var started time.Time
			if observe {
				started = time.Now()
			}
			// Tap 拒绝会在 gRPC 产生结束事件之前返回，由入口直接计数。
			reject := func(err error, reason string) (context.Context, error) {
				if observe {
					rpcStatus, ok := status.FromError(err)
					code := rpcStatus.Code()
					if !ok {
						code = codes.PermissionDenied // gRPC 对非 Status 的 Tap 错误使用此状态。
					}
					observeClaimResult(claimStatusResult(code), time.Since(started), reason)
				}
				return nil, err
			}
			if metadataSize(ctx) > adm.limits.MaxMetadataBytes {
				return reject(status.Error(codes.ResourceExhausted, "public API metadata budget exhausted"), "metadata")
			}
			class, ok := classifyMethod(info.FullMethodName)
			if !ok {
				return nil, status.Error(codes.Unimplemented, "unknown public RPC method")
			}
			reservation, err := adm.acquire(class)
			if err != nil {
				return reject(err, "listener")
			}
			return context.WithValue(ctx, leaseContextKey, reservation), nil
		}),
		grpc.StatsHandler(&rpcStats{observeClaimResult: observeClaimResult, observeClaimRejectActive: observeClaimRejectActive}),
		grpc.UnaryInterceptor(unaryInterceptor(backend, provider)),
	)
}

func metadataSize(ctx context.Context) int {
	values, _ := metadata.FromIncomingContext(ctx)
	size := 0
	for key, entries := range values {
		for _, value := range entries {
			size += 32 + len(strings.ToLower(key)) + len(value)
		}
	}
	return size
}

func classifyMethod(method string) (priority, bool) {
	switch method {
	case apiv1.Client_ACK_FullMethodName, apiv1.Client_NACK_FullMethodName, apiv1.Client_Renew_FullMethodName,
		apiv1.Client_AckBatch_FullMethodName, apiv1.Client_NackBatch_FullMethodName, apiv1.Client_RenewBatch_FullMethodName:
		return priorityP1, true
	case apiv1.Client_Publish_FullMethodName, apiv1.Client_PublishBatch_FullMethodName, apiv1.Client_Claim_FullMethodName,
		"/rivetmq.api.v1.Admin/Redrive", "/rivetmq.api.v1.Admin/ForceRedrive", "/rivetmq.api.v1.Admin/Discard":
		return priorityP2, true
	case apiv1.Client_GetDeliveryStatus_FullMethodName,
		"/rivetmq.api.v1.Admin/DescribeCluster", "/rivetmq.api.v1.Admin/DescribeQueue", "/rivetmq.api.v1.Admin/GetTask",
		"/rivetmq.api.v1.Admin/LookupMessageIDs", "/rivetmq.api.v1.Admin/ListTerminal", "/rivetmq.api.v1.Admin/ListAudit",
		"/rivetmq.api.v1.Admin/GetAdminAction", "/rivetmq.api.v1.Admin/GetMetaAction", "/rivetmq.api.v1.Admin/GetMetaAudit",
		apiv1.Admin_GetOperation_FullMethodName,
		"/rivetmq.api.v1.Admin/GetEnforcementStatus", "/rivetmq.api.v1.Admin/GetPolicyRolloutStatus",
		"/rivetmq.api.v1.Admin/GetPartitionStatus", "/rivetmq.api.v1.Admin/GetQueueStatus", "/rivetmq.api.v1.Admin/GetNodeStatus",
		apiv1.Admin_GetMetaFormatSupport_FullMethodName:
		return priorityP3, true
	case apiv1.Admin_EnrollDataNode_FullMethodName, apiv1.Admin_BeginReplicaReplacement_FullMethodName, "/rivetmq.api.v1.Admin/CreateQueue", "/rivetmq.api.v1.Admin/UpdateQueuePolicy",
		"/rivetmq.api.v1.Admin/UpsertRole", "/rivetmq.api.v1.Admin/CreateCredential", "/rivetmq.api.v1.Admin/RevokeCredential",
		"/rivetmq.api.v1.Admin/ReplaceCredentialRoles":
		return priorityP1, true
	default:
		return 0, false
	}
}

func unaryInterceptor(backend Backend, provider trace.TracerProvider) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, request any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		defer func() {
			if reservation, ok := ctx.Value(leaseContextKey).(*lease); ok {
				reservation.release()
			}
		}()
		use, known := methodAuthorityUse(info.FullMethod)
		if !known {
			return nil, status.Error(codes.Unimplemented, "unknown public RPC method")
		}
		md, _ := metadata.FromIncomingContext(ctx)
		authorization := md.Get("authorization")
		if len(authorization) != 1 || !strings.HasPrefix(authorization[0], "Bearer ") || len(authorization[0]) <= len("Bearer ") {
			return nil, status.Error(codes.Unauthenticated, "missing or invalid API key")
		}
		session, err := backend.AuthenticateAPIKeyForUse(strings.TrimPrefix(authorization[0], "Bearer "), use)
		if err != nil {
			return nil, authenticationError(err)
		}
		ctx = context.WithValue(ctx, sessionContextKey, session)
		if provider != nil {
			carrier := propagation.MapCarrier{}
			for _, key := range []string{"traceparent", "tracestate"} {
				if values := md.Get(key); len(values) == 1 {
					carrier.Set(key, values[0])
				}
			}
			ctx = (propagation.TraceContext{}).Extract(ctx, carrier)
			spanName, ok := operationSpanName(info.FullMethod)
			if !ok {
				return nil, status.Error(codes.Unimplemented, "unknown public RPC method")
			}
			var span trace.Span
			ctx, span = provider.Tracer("rivetmq/publicapi").Start(ctx, spanName, trace.WithSpanKind(trace.SpanKindServer))
			defer span.End()
		}
		return handler(ctx, request)
	}
}

// BackendSession 返回认证拦截器绑定的服务端 session。
func BackendSession(ctx context.Context) (auth.Session, bool) {
	session, ok := ctx.Value(sessionContextKey).(auth.Session)
	return session, ok
}

// callBackend 将一个生成 RPC 的固定请求交给节点适配层，并校验响应类型。
func callBackend(ctx context.Context, backend Backend, admin bool, method string, request, response proto.Message) error {
	session, ok := BackendSession(ctx)
	if !ok {
		return status.Error(codes.Unauthenticated, "missing authenticated session")
	}
	var result proto.Message
	var err error
	if admin {
		result, err = backend.AdminRPC(ctx, session, method, request)
	} else {
		result, err = backend.ClientRPC(ctx, session, method, request)
	}
	if err != nil {
		return publicError(err)
	}
	if result == nil || reflect.ValueOf(result).Kind() == reflect.Pointer && reflect.ValueOf(result).IsNil() ||
		result.ProtoReflect().Descriptor().FullName() != response.ProtoReflect().Descriptor().FullName() {
		return status.Error(codes.Internal, "public API backend returned an invalid typed response")
	}
	proto.Reset(response)
	proto.Merge(response, result)
	return nil
}

func publicError(err error) error {
	code := status.Code(err)
	message := "request failed"
	switch code {
	case codes.InvalidArgument:
		message = "invalid request"
	case codes.Unauthenticated:
		message = "unauthenticated"
	case codes.PermissionDenied:
		message = "permission denied"
	case codes.NotFound:
		message = "not found"
	case codes.AlreadyExists:
		message = "already exists"
	case codes.FailedPrecondition:
		message = "failed precondition"
	case codes.ResourceExhausted:
		message = "resource exhausted"
	case codes.Aborted:
		message = "operation aborted"
	case codes.Unavailable:
		message = "service unavailable"
	case codes.DeadlineExceeded:
		message = "deadline exceeded"
	case codes.Canceled:
		message = "request canceled"
	case codes.Unimplemented:
		message = "operation unavailable"
	case codes.Internal, codes.Unknown, codes.DataLoss:
		code = codes.Internal
		message = "internal service error"
	}
	return status.Error(code, message)
}

func operationSpanName(method string) (string, bool) {
	name, ok := map[string]string{
		apiv1.Client_Publish_FullMethodName:                "publish",
		apiv1.Client_PublishBatch_FullMethodName:           "publish_batch",
		apiv1.Client_Claim_FullMethodName:                  "claim",
		apiv1.Client_Renew_FullMethodName:                  "renew",
		apiv1.Client_ACK_FullMethodName:                    "ack",
		apiv1.Client_NACK_FullMethodName:                   "nack",
		apiv1.Client_AckBatch_FullMethodName:               "ack_batch",
		apiv1.Client_RenewBatch_FullMethodName:             "renew_batch",
		apiv1.Client_NackBatch_FullMethodName:              "nack_batch",
		apiv1.Client_GetDeliveryStatus_FullMethodName:      "get_delivery_status",
		"/rivetmq.api.v1.Admin/DescribeCluster":            "describe_cluster",
		"/rivetmq.api.v1.Admin/DescribeQueue":              "describe_queue",
		"/rivetmq.api.v1.Admin/GetTask":                    "get_task",
		"/rivetmq.api.v1.Admin/LookupMessageIDs":           "lookup_message_ids",
		"/rivetmq.api.v1.Admin/ListTerminal":               "list_terminal",
		"/rivetmq.api.v1.Admin/ListAudit":                  "list_audit",
		"/rivetmq.api.v1.Admin/GetAdminAction":             "get_admin_action",
		"/rivetmq.api.v1.Admin/CreateQueue":                "create_queue",
		apiv1.Admin_EnrollDataNode_FullMethodName:          "enroll_data_node",
		apiv1.Admin_BeginReplicaReplacement_FullMethodName: "begin_replica_replacement",
		"/rivetmq.api.v1.Admin/UpdateQueuePolicy":          "update_queue_policy",
		"/rivetmq.api.v1.Admin/Redrive":                    "redrive",
		"/rivetmq.api.v1.Admin/ForceRedrive":               "force_redrive",
		"/rivetmq.api.v1.Admin/Discard":                    "discard",
		"/rivetmq.api.v1.Admin/UpsertRole":                 "upsert_role",
		"/rivetmq.api.v1.Admin/CreateCredential":           "create_credential",
		"/rivetmq.api.v1.Admin/RevokeCredential":           "revoke_credential",
		"/rivetmq.api.v1.Admin/ReplaceCredentialRoles":     "replace_credential_roles",
		"/rivetmq.api.v1.Admin/GetMetaAction":              "get_meta_action",
		apiv1.Admin_GetOperation_FullMethodName:            "get_operation",
		apiv1.Admin_GetMetaFormatSupport_FullMethodName:    "get_meta_format_support",
		"/rivetmq.api.v1.Admin/GetMetaAudit":               "get_meta_audit",
		"/rivetmq.api.v1.Admin/GetEnforcementStatus":       "get_enforcement_status",
		"/rivetmq.api.v1.Admin/GetPolicyRolloutStatus":     "get_policy_rollout_status",
		"/rivetmq.api.v1.Admin/GetPartitionStatus":         "get_partition_status",
		"/rivetmq.api.v1.Admin/GetQueueStatus":             "get_queue_status",
		"/rivetmq.api.v1.Admin/GetNodeStatus":              "get_node_status",
	}[method]
	return name, ok
}

type rpcStats struct {
	observeClaimResult       func(string, time.Duration, string)
	observeClaimRejectActive func(float64)
}

type claimRPCObservation struct {
	result           string
	limitReason      string
	rejectActiveByte float64 // >0 表示本次请求遇到过带占用快照的字节预算拒绝。
}

// SetClaimLimitReason 由同步 Claim 处理链标注进入最终响应的限流来源。
func SetClaimLimitReason(ctx context.Context, reason string) {
	if claim, exists := ctx.Value(claimRPCContextKey).(*claimRPCObservation); exists {
		claim.limitReason = reason
	}
}

// SetClaimRejectActiveBytes 标注字节预算拒绝时刻的活动字节占用，供直方图观测。
func SetClaimRejectActiveBytes(ctx context.Context, activeBytes uint64) {
	if activeBytes == 0 {
		return
	}
	if claim, exists := ctx.Value(claimRPCContextKey).(*claimRPCObservation); exists {
		claim.rejectActiveByte = float64(activeBytes)
	}
}

func (s *rpcStats) TagRPC(ctx context.Context, info *stats.RPCTagInfo) context.Context {
	if s.observeClaimResult != nil && info.FullMethodName == apiv1.Client_Claim_FullMethodName {
		return context.WithValue(ctx, claimRPCContextKey, &claimRPCObservation{})
	}
	return ctx
}

func (s *rpcStats) HandleRPC(ctx context.Context, value stats.RPCStats) {
	switch event := value.(type) {
	case *stats.OutPayload:
		if claim, exists := ctx.Value(claimRPCContextKey).(*claimRPCObservation); exists {
			response, _ := event.Payload.(*apiv1.ClaimResponse)
			claim.result = claimResponseResult(response)
		}
	case *stats.End:
		if reservation, exists := ctx.Value(leaseContextKey).(*lease); exists {
			reservation.release()
		}
		if claim, exists := ctx.Value(claimRPCContextKey).(*claimRPCObservation); exists {
			result := claim.result
			if event.Error != nil {
				result = claimStatusResult(status.Code(event.Error))
			} else if result == "" {
				result = "unknown"
				if err := ctx.Err(); err != nil {
					result = claimStatusResult(status.FromContextError(err).Code())
				}
			}
			s.observeClaimResult(result, event.EndTime.Sub(event.BeginTime), claim.limitReason)
			if claim.rejectActiveByte > 0 && s.observeClaimRejectActive != nil {
				s.observeClaimRejectActive(claim.rejectActiveByte)
			}
		}
	}
}

func claimStatusResult(code codes.Code) string {
	switch code {
	case codes.ResourceExhausted:
		return "resource_exhausted"
	case codes.DeadlineExceeded:
		return "deadline_exceeded"
	case codes.Canceled:
		return "canceled"
	case codes.Unavailable:
		return "unavailable"
	case codes.Unauthenticated:
		return "unauthenticated"
	case codes.PermissionDenied:
		return "permission_denied"
	case codes.InvalidArgument:
		return "invalid_argument"
	case codes.Internal, codes.Unknown, codes.DataLoss:
		return "internal"
	default:
		return "rejected"
	}
}

func claimResponseResult(response *apiv1.ClaimResponse) string {
	switch response.GetResult().GetCode() {
	case apiv1.ResultCode_RESULT_CODE_APPLIED:
		if len(response.GetDeliveries()) > 0 {
			return "delivered"
		}
	case apiv1.ResultCode_RESULT_CODE_EMPTY:
		if len(response.GetDeliveries()) == 0 {
			return "empty"
		}
	case apiv1.ResultCode_RESULT_CODE_NOT_LEADER:
		return "not_leader"
	case apiv1.ResultCode_RESULT_CODE_RATE_LIMITED, apiv1.ResultCode_RESULT_CODE_NODE_OVERLOADED, apiv1.ResultCode_RESULT_CODE_APPLY_BACKPRESSURE, apiv1.ResultCode_RESULT_CODE_TOO_MANY_WAITERS:
		return "resource_exhausted"
	case apiv1.ResultCode_RESULT_CODE_METADATA_UNAVAILABLE, apiv1.ResultCode_RESULT_CODE_AUTHORITY_UNAVAILABLE:
		return "unavailable"
	case apiv1.ResultCode_RESULT_CODE_OUTCOME_UNKNOWN, apiv1.ResultCode_RESULT_CODE_UNSPECIFIED:
		return "unknown"
	case apiv1.ResultCode_RESULT_CODE_CLAIM_BUFFER_TOO_SMALL:
		return "response_too_small"
	case apiv1.ResultCode_RESULT_CODE_UNAUTHENTICATED:
		return "unauthenticated"
	case apiv1.ResultCode_RESULT_CODE_PERMISSION_DENIED:
		return "permission_denied"
	case apiv1.ResultCode_RESULT_CODE_INVALID_COMMAND:
		return "invalid_argument"
	case apiv1.ResultCode_RESULT_CODE_STORAGE_IO_FAULT:
		return "internal"
	default:
		return "rejected"
	}
	return "internal"
}

func (s *rpcStats) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context { return ctx }
func (s *rpcStats) HandleConn(context.Context, stats.ConnStats)                       {}

func httpHandler(metrics http.Handler, adm *admission, backend Backend, ready func() bool) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) { writeHealth(w, r, "ok\n") })
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, r *http.Request) {
		if ready == nil || !ready() {
			http.Error(w, "not ready", http.StatusServiceUnavailable)
			return
		}
		writeHealth(w, r, "ready\n")
	})
	if metrics != nil {
		mux.Handle("/metrics", metrics)
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		if r.ContentLength > 0 {
			http.Error(w, "request body is not allowed", http.StatusRequestEntityTooLarge)
			return
		}
		if httpHeaderSize(r) > adm.limits.MaxMetadataBytes {
			http.Error(w, "metadata budget exhausted", http.StatusRequestHeaderFieldsTooLarge)
			return
		}
		if r.URL.Path == "/metrics" {
			values := r.Header.Values("Authorization")
			if len(values) != 1 || !strings.HasPrefix(values[0], "Bearer ") || len(values[0]) <= len("Bearer ") {
				http.Error(w, "unauthenticated", http.StatusUnauthorized)
				return
			}
			session, err := backend.AuthenticateAPIKeyForUse(strings.TrimPrefix(values[0], "Bearer "), meta.AuthorityManagement)
			if err != nil {
				if errors.Is(err, auth.ErrUnauthenticated) {
					http.Error(w, "unauthenticated", http.StatusUnauthorized)
				} else if errors.Is(err, auth.ErrPermissionDenied) {
					http.Error(w, "forbidden", http.StatusForbidden)
				} else if errors.Is(err, auth.ErrResourceLimit) {
					http.Error(w, "authentication capacity exhausted", http.StatusTooManyRequests)
				} else {
					http.Error(w, "authority unavailable", http.StatusServiceUnavailable)
				}
				return
			}
			authorizer, ok := backend.(MetricsAuthorizer)
			if !ok || authorizer.AuthorizeMetrics(r.Context(), session) != nil {
				http.Error(w, "forbidden", http.StatusForbidden)
				return
			}
		}
		reservation, err := adm.acquire(priorityP3)
		if err != nil {
			http.Error(w, "public API capacity exhausted", http.StatusServiceUnavailable)
			return
		}
		defer reservation.release()
		mux.ServeHTTP(w, r)
	})
}

func writeHealth(w http.ResponseWriter, r *http.Request, body string) {
	w.WriteHeader(http.StatusOK)
	if r.Method != http.MethodHead {
		_, _ = w.Write([]byte(body))
	}
}

func httpHeaderSize(r *http.Request) int {
	size := 0
	for key, values := range r.Header {
		for _, value := range values {
			size += 32 + len(key) + len(value)
		}
	}
	return size
}

type limitedListener struct {
	net.Listener
	active chan struct{}
}

func limitConnections(listener net.Listener, limit int) net.Listener {
	return &limitedListener{Listener: listener, active: make(chan struct{}, limit)}
}

func (l *limitedListener) Accept() (net.Conn, error) {
	for {
		conn, err := l.Listener.Accept()
		if err != nil {
			return nil, err
		}
		select {
		case l.active <- struct{}{}:
			return &limitedConn{Conn: conn, release: func() { <-l.active }}, nil
		default:
			_ = conn.Close()
		}
	}
}

type limitedConn struct {
	net.Conn
	once    sync.Once
	release func()
}

func (c *limitedConn) Close() error {
	err := c.Conn.Close()
	c.once.Do(c.release)
	return err
}
