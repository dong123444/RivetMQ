package client

import (
	"context"
	"crypto/tls"
	"errors"
	"net/url"
	"strings"
	"sync"

	"github.com/dong123444/RivetMQ/rpcclient"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"go.opentelemetry.io/otel"
)

var errTargetRouteNotReady = errors.New("target route is not ready")

// Client 持有受限 RPC、发现缓存和 SDK 子组件。
type Client struct {
	config         Config
	rpc            rpcClient
	adminStub      apiv1.AdminClient
	mu             sync.Mutex
	closed         bool
	cache          *RouteCache
	routes         map[string]*RouteCache
	remotes        map[string]*remote
	inflight       chan struct{}
	claimSlots     chan struct{}
	executionSlots chan struct{}
	active         sync.WaitGroup
	activeDone     chan struct{}
	activeDoneOnce sync.Once
	consumers      map[*Consumer]struct{}
	metaRoute      *metaRoute
}

type metaRoute struct {
	endpoint, nodeUID, metaGroupUID string
	term                            uint64
}

type remote struct {
	conn   *rpcclient.Conn
	client apiv1.ClientClient
	admin  apiv1.AdminClient
}

const (
	maxRemoteEndpoints = 256
	maxCachedQueues    = 16
	maxConsumerHandles = 64
)

// New 只校验本地配置，不发起网络请求。
func New(config Config) (*Client, error) {
	if err := config.validate(); err != nil {
		return nil, err
	}
	if config.Tracer == nil {
		config.Tracer = otel.GetTracerProvider().Tracer("github.com/dong123444/RivetMQ/client")
	}
	c := &Client{config: config, cache: NewRouteCache(), routes: make(map[string]*RouteCache), remotes: make(map[string]*remote), inflight: make(chan struct{}, config.MaxInflight), claimSlots: make(chan struct{}, config.ClaimSlots), executionSlots: make(chan struct{}, config.ExecutionSlots), consumers: make(map[*Consumer]struct{}), activeDone: make(chan struct{})}
	return c, nil
}

func (c *Client) Producer() *Producer { return &Producer{client: c} }
func (c *Client) Consumer() *Consumer {
	consumer := &Consumer{client: c, active: make(map[*Delivery]struct{})}
	c.mu.Lock()
	if c.closed || len(c.consumers) >= maxConsumerHandles {
		consumer.closed = true
	} else {
		c.consumers[consumer] = struct{}{}
	}
	c.mu.Unlock()
	return consumer
}
func (c *Client) Admin() *Admin { return &Admin{client: c} }

func (c *Client) Close(ctx context.Context) error {
	if ctx == nil {
		return ErrInvalidArgument
	}
	c.mu.Lock()
	c.closed = true
	consumers := make([]*Consumer, 0, len(c.consumers))
	for consumer := range c.consumers {
		consumers = append(consumers, consumer)
	}
	c.mu.Unlock()
	for _, consumer := range consumers {
		consumer.stop()
	}
	for _, consumer := range consumers {
		if err := consumer.Close(ctx); err != nil {
			return err
		}
	}
	if err := c.waitClose(ctx); err != nil {
		return err
	}
	return c.closeRemotes(ctx)
}

func (c *Client) waitClose(ctx context.Context) error {
	c.mu.Lock()
	if c.activeDone == nil {
		c.activeDone = make(chan struct{})
	}
	c.mu.Unlock()
	c.activeDoneOnce.Do(func() { go func() { c.active.Wait(); close(c.activeDone) }() })
	select {
	case <-c.activeDone:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (c *Client) closeRemotes(ctx context.Context) error {
	c.mu.Lock()
	remotes := make([]*remote, 0, len(c.remotes))
	for _, r := range c.remotes {
		remotes = append(remotes, r)
	}
	c.mu.Unlock()
	for _, r := range remotes {
		if err := r.conn.CloseContext(ctx); err != nil {
			return err
		}
	}
	return nil
}

func normalizeEndpoint(value string) (string, error) {
	value = strings.TrimSpace(value)
	if value == "" {
		return "", errors.New("empty endpoint")
	}
	if !strings.Contains(value, "://") {
		value = "https://" + value
	}
	u, err := url.Parse(value)
	if err != nil || u.Scheme != "https" || u.Host == "" || u.User != nil || u.Path != "" || u.RawQuery != "" || u.Fragment != "" {
		return "", errors.New("invalid endpoint")
	}
	return u.String(), nil
}

func (c *Client) ensureRemote(endpoint string) (*remote, error) {
	endpoint, err := normalizeEndpoint(endpoint)
	if err != nil {
		return nil, ErrInvalidArgument
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil, ErrClientClosed
	}
	if r := c.remotes[endpoint]; r != nil {
		return r, nil
	}
	if len(c.remotes) >= maxRemoteEndpoints {
		return nil, ErrInvalidArgument
	}
	tlsConfig := c.config.TLS.Clone()
	tlsConfig.MinVersion = tls.VersionTLS13
	conn, err := rpcclient.New(rpcclient.Config{Endpoint: endpoint, TLS: tlsConfig, APIKey: c.config.APIKey, MaxInflight: c.config.MaxInflight, Timeout: c.config.RPCTimeout})
	if err != nil {
		return nil, ErrInvalidArgument
	}
	r := &remote{conn: conn, client: apiv1.NewClientClient(conn), admin: apiv1.NewAdminClient(conn)}
	c.remotes[endpoint] = r
	return r, nil
}

func (c *Client) beginCall(ctx context.Context) (context.Context, func(), error) {
	if ctx == nil {
		return nil, nil, ErrInvalidArgument
	}
	c.mu.Lock()
	closed := c.closed
	c.mu.Unlock()
	if closed {
		return nil, nil, ErrClientClosed
	}
	select {
	case c.inflight <- struct{}{}:
	case <-ctx.Done():
		return nil, nil, ctx.Err()
	}
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		<-c.inflight
		return nil, nil, ErrClientClosed
	}
	c.active.Add(1)
	c.mu.Unlock()
	callCtx, cancel := context.WithTimeout(ctx, c.config.RPCTimeout)
	return callCtx, func() { cancel(); <-c.inflight; c.active.Done() }, nil
}

func (c *Client) queueCache(uid string) (*RouteCache, error) {
	if uid == "" {
		return c.cache, nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.routes == nil {
		c.routes = make(map[string]*RouteCache)
	}
	if c.cache != nil {
		if snapshot, ok := c.cache.Load(); ok && snapshot.QueueUID == uid {
			c.routes[uid] = c.cache
			return c.cache, nil
		}
	}
	if cache := c.routes[uid]; cache != nil {
		return cache, nil
	}
	if len(c.routes) >= maxCachedQueues {
		return nil, ErrInvalidArgument
	}
	cache := NewRouteCache()
	c.routes[uid] = cache
	return cache, nil
}

func (c *Client) queueDescription(ctx context.Context, ref QueueRef) (QueueDescription, error) {
	if ref.UID != "" {
		cache, err := c.queueCache(ref.UID)
		if err != nil {
			return QueueDescription{}, err
		}
		if q, ok := cache.Load(); ok {
			return q, nil
		}
	} else {
		c.mu.Lock()
		snapshots := make([]*RouteCache, 0, len(c.routes))
		for _, cache := range c.routes {
			snapshots = append(snapshots, cache)
		}
		c.mu.Unlock()
		for _, cache := range snapshots {
			if q, ok := cache.Load(); ok && q.Name == ref.Name {
				return q, nil
			}
		}
	}
	return c.discoverQueue(ctx, ref)
}

// refreshQueue 强制从有界 seed 列表重新发现，用于修正明确过期的目标分区路由。
func (c *Client) refreshQueue(ctx context.Context, ref QueueRef) (QueueDescription, error) {
	return c.discoverQueue(ctx, ref)
}

func (c *Client) dataRouteForTarget(ctx context.Context, target QueueTarget, refresh bool) (PartitionRoute, error) {
	if target.ClusterUID != c.config.ClusterUID || target.QueueUID == "" || target.PartitionUID == "" || target.PlacementEpoch == 0 {
		return PartitionRoute{}, ErrInvalidArgument
	}
	var queue QueueDescription
	var err error
	if refresh {
		queue, err = c.refreshQueue(ctx, QueueRef{UID: target.QueueUID})
	} else {
		queue, err = c.queueDescription(ctx, QueueRef{UID: target.QueueUID})
	}
	if err != nil {
		return PartitionRoute{}, err
	}
	for _, route := range queue.Partitions {
		if route.PartitionUID == target.PartitionUID && route.PlacementEpoch == target.PlacementEpoch {
			if route.OwnerGroupUID == "" || !route.Ready || route.LeaderNodeUID == "" || route.LeaderTerm == 0 {
				return PartitionRoute{}, errTargetRouteNotReady
			}
			if route.LeaderAdminEndpoint == "" {
				cluster, clusterErr := c.discoverCluster(ctx)
				if clusterErr != nil {
					return PartitionRoute{}, &OutcomeError{Outcome: OutcomeNotSent}
				}
				for _, node := range cluster.Nodes {
					if node.NodeUID == route.LeaderNodeUID && node.DeclaredState == "ACTIVE" && node.AdminEndpoint != "" {
						endpoint, endpointErr := normalizeEndpoint(node.AdminEndpoint)
						if endpointErr == nil {
							route.LeaderAdminEndpoint = endpoint
						}
						break
					}
				}
			}
			if route.LeaderAdminEndpoint == "" {
				return PartitionRoute{}, &OutcomeError{Outcome: OutcomeNotSent}
			}
			return route, nil
		}
	}
	return PartitionRoute{}, ErrInvalidArgument
}

func (c *Client) acquireClaimSlot(ctx context.Context) bool {
	if c.claimSlots == nil {
		return true
	}
	select {
	case c.claimSlots <- struct{}{}:
		return true
	case <-ctx.Done():
		return false
	}
}
func (c *Client) releaseClaimSlot() {
	if c.claimSlots != nil {
		<-c.claimSlots
	}
}

type rpcClient interface {
	DescribeCluster(context.Context, *apiv1.DescribeClusterRequest) (*apiv1.DescribeClusterResponse, error)
	DescribeQueue(context.Context, *apiv1.DescribeQueueRequest) (*apiv1.DescribeQueueResponse, error)
	PublishBatch(context.Context, *apiv1.PublishBatchRequest) (*apiv1.PublishBatchResponse, error)
	Claim(context.Context, *apiv1.ClaimRequest) (*apiv1.ClaimResponse, error)
	Renew(context.Context, *apiv1.RenewRequest) (*apiv1.RenewResponse, error)
	ACK(context.Context, *apiv1.ACKRequest) (*apiv1.ACKResponse, error)
	NACK(context.Context, *apiv1.NACKRequest) (*apiv1.NACKResponse, error)
	GetDeliveryStatus(context.Context, *apiv1.GetDeliveryStatusRequest) (*apiv1.GetDeliveryStatusResponse, error)
}

func (c *Client) callPublishBatch(ctx context.Context, endpoint string, request *apiv1.PublishBatchRequest) (*apiv1.PublishBatchResponse, bool, error) {
	callCtx, done, err := c.beginCall(ctx)
	if err != nil {
		return nil, false, err
	}
	defer done()
	if c.rpc != nil {
		response, err := c.rpc.PublishBatch(callCtx, request)
		return response, true, err
	}
	r, err := c.ensureRemote(endpoint)
	if err != nil {
		return nil, false, err
	}
	response, err := r.client.PublishBatch(callCtx, request)
	return response, true, err
}

func (c *Client) callClaim(ctx context.Context, endpoint string, request *apiv1.ClaimRequest) (*apiv1.ClaimResponse, bool, error) {
	callCtx, done, err := c.beginCall(ctx)
	if err != nil {
		return nil, false, err
	}
	defer done()
	if c.rpc != nil {
		response, err := c.rpc.Claim(callCtx, request)
		return response, true, err
	}
	r, err := c.ensureRemote(endpoint)
	if err != nil {
		return nil, false, err
	}
	response, err := r.client.Claim(callCtx, request)
	return response, true, err
}

func (c *Client) callRenew(ctx context.Context, endpoint string, request *apiv1.RenewRequest) (*apiv1.RenewResponse, bool, error) {
	callCtx, done, err := c.beginCall(ctx)
	if err != nil {
		return nil, false, err
	}
	defer done()
	if c.rpc != nil {
		response, err := c.rpc.Renew(callCtx, request)
		return response, true, err
	}
	r, err := c.ensureRemote(endpoint)
	if err != nil {
		return nil, false, err
	}
	response, err := r.client.Renew(callCtx, request)
	return response, true, err
}

func (c *Client) callACK(ctx context.Context, endpoint string, request *apiv1.ACKRequest) (*apiv1.ACKResponse, bool, error) {
	callCtx, done, err := c.beginCall(ctx)
	if err != nil {
		return nil, false, err
	}
	defer done()
	if c.rpc != nil {
		response, err := c.rpc.ACK(callCtx, request)
		return response, true, err
	}
	r, err := c.ensureRemote(endpoint)
	if err != nil {
		return nil, false, err
	}
	response, err := r.client.ACK(callCtx, request)
	return response, true, err
}

func (c *Client) callNACK(ctx context.Context, endpoint string, request *apiv1.NACKRequest) (*apiv1.NACKResponse, bool, error) {
	callCtx, done, err := c.beginCall(ctx)
	if err != nil {
		return nil, false, err
	}
	defer done()
	if c.rpc != nil {
		response, err := c.rpc.NACK(callCtx, request)
		return response, true, err
	}
	r, err := c.ensureRemote(endpoint)
	if err != nil {
		return nil, false, err
	}
	response, err := r.client.NACK(callCtx, request)
	return response, true, err
}
