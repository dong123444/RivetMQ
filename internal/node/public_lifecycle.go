package node

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/url"
	"time"

	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/publicapi"
	oteltrace "go.opentelemetry.io/otel/trace"
)

// PublicListenerOptions 是一个独立公共服务面的 bind/advertise 与本地预算配置。
type PublicListenerOptions struct {
	ListenAddress     string           `json:"listen_address"`
	AdvertiseEndpoint string           `json:"advertise_endpoint"`
	Limits            publicapi.Limits `json:"limits"`
}

// PublicOptions 启用时同时打开 Client、Admin 与 HTTP listener；省略则保持旧启动行为。
type PublicOptions struct {
	Client        PublicListenerOptions `json:"client"`
	Admin         PublicListenerOptions `json:"admin"`
	HTTP          PublicListenerOptions `json:"http"`
	Observability *ObservationOptions   `json:"observability,omitempty"`
}

func (o *PublicOptions) Validate() error {
	if o == nil {
		return nil
	}
	listeners := []PublicListenerOptions{o.Client, o.Admin, o.HTTP}
	addresses := make(map[string]struct{}, len(listeners))
	endpoints := make(map[string]struct{}, len(listeners))
	for _, listener := range listeners {
		if _, _, err := net.SplitHostPort(listener.ListenAddress); err != nil {
			return errors.New("Public listener地址必须是host:port")
		}
		endpoint, err := url.Parse(listener.AdvertiseEndpoint)
		if err != nil || endpoint.Scheme != "https" || endpoint.User != nil || endpoint.Host == "" || endpoint.Path != "" || endpoint.RawQuery != "" || endpoint.Fragment != "" {
			return errors.New("Public advertise endpoint必须是https://host:port")
		}
		if _, _, err := net.SplitHostPort(endpoint.Host); err != nil {
			return errors.New("Public advertise endpoint必须带端口")
		}
		if _, ok := addresses[listener.ListenAddress]; ok {
			return errors.New("Public listener地址必须互异")
		}
		addresses[listener.ListenAddress] = struct{}{}
		if _, ok := endpoints[listener.AdvertiseEndpoint]; ok {
			return errors.New("Public advertise endpoint必须互异")
		}
		endpoints[listener.AdvertiseEndpoint] = struct{}{}
	}
	if o.Observability != nil {
		if err := o.Observability.Validate(); err != nil {
			return fmt.Errorf("公共观测配置无效: %w", err)
		}
	}
	return nil
}

func (r *Runtime) startPublicAPI() error {
	if r == nil || r.options.Public == nil {
		return nil
	}
	certificate, err := tls.X509KeyPair(r.options.Certificate, r.options.Key)
	if err != nil {
		return fmt.Errorf("加载公共TLS证书失败: %w", err)
	}
	serverTLS := &tls.Config{Certificates: []tls.Certificate{certificate}, MinVersion: tls.VersionTLS13}
	convert := func(options PublicListenerOptions) publicapi.ListenerOptions {
		return publicapi.ListenerOptions{ListenAddress: options.ListenAddress, AdvertiseEndpoint: options.AdvertiseEndpoint, TLS: serverTLS.Clone(), Limits: options.Limits}
	}
	var observeClaimResult func(string, time.Duration, string)
	var observeClaimRejectActive func(float64)
	if r.observer != nil && r.observer.recorder != nil {
		observeClaimResult = r.observer.recorder.RecordClaimRequest
		observeClaimRejectActive = r.observer.recorder.RecordClaimRejectActive
	}
	server, err := publicapi.New(publicapi.Options{
		Client:                   convert(r.options.Public.Client),
		Admin:                    convert(r.options.Public.Admin),
		HTTP:                     convert(r.options.Public.HTTP),
		Backend:                  r,
		MetricsHandler:           r.publicMetricsHandler(),
		Ready:                    r.publicReady,
		TracerProvider:           r.publicTracerProvider(),
		ObserveClaimResult:       observeClaimResult,
		ObserveClaimRejectActive: observeClaimRejectActive,
	})
	if err != nil {
		return err
	}
	// Raft网络已可接收INIT探测，端点读取可能与公共监听初始化并发。
	r.public.Store(server)
	if err := server.Start(r.ctx); err != nil {
		r.public.Store(nil)
		return err
	}
	return nil
}

func (r *Runtime) publicTracerProvider() oteltrace.TracerProvider {
	if r == nil || r.observer == nil || r.observer.recorder == nil {
		return nil
	}
	return r.observer.recorder.TracerProvider()
}

func (r *Runtime) publicReady() bool {
	if r == nil || r.closing.Load() || r.externalSealed.Load() || !r.registered.Load() || !r.authInstalled.Load() || r.managementAuthority == nil || !r.managementAuthority.Ready() {
		return false
	}
	if localMetaReplica(r.options) == 0 {
		return true
	}
	status := r.MetaStatus()
	return status.Enabled && status.Ready && status.Fault == nil
}

// PublicEndpoints 返回实际绑定成功的公共 endpoint；未启用或关闭后为空。
func (r *Runtime) PublicEndpoints() publicapi.EndpointSet {
	if r == nil {
		return publicapi.EndpointSet{}
	}
	server := r.public.Load()
	if server == nil {
		return publicapi.EndpointSet{}
	}
	return server.Endpoints()
}

// AuthorizeMetrics 对 metrics 使用当前Meta authority中的cluster.inspect授权。
func (r *Runtime) AuthorizeMetrics(ctx context.Context, session auth.Session) error {
	if ctx == nil || r == nil {
		return auth.ErrAuthorityUnavailable
	}
	gate := r.authGate.Load()
	if gate == nil {
		return auth.ErrAuthorityUnavailable
	}
	done, opCtx, err := r.beginExternalOperation(ctx)
	if err != nil {
		return err
	}
	defer done()
	return gate.Release(session, auth.ResourceRequest{
		Cluster: true, Scope: auth.ScopeCluster, Permission: auth.Permission(meta.PermissionClusterInspect),
	}, func() error { return opCtx.Err() })
}
