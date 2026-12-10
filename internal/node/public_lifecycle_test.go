package node

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"net"
	"net/url"
	"sort"
	"sync"
	"testing"
	"time"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/publicapi"
	"github.com/dong123444/RivetMQ/internal/queue"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
)

func TestPublicEndpointPublication(t *testing.T) {
	options := testNodeOptions(t)
	options.Public = dataPublicOptions(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	r := &Runtime{options: options, ctx: ctx}
	stop := make(chan struct{})
	var readers sync.WaitGroup
	for i := 0; i < 8; i++ {
		readers.Add(1)
		go func() {
			defer readers.Done()
			for {
				select {
				case <-stop:
					return
				default:
					_ = r.PublicEndpoints()
				}
			}
		}()
	}
	err := r.startPublicAPI()
	close(stop)
	readers.Wait()
	if err != nil {
		t.Fatal(err)
	}
	closeCtx, stopClose := context.WithTimeout(context.Background(), 5*time.Second)
	defer stopClose()
	if err := r.public.Load().Close(closeCtx); err != nil {
		t.Fatal(err)
	}
}

type publicRuntimeFixture struct {
	runtime *Runtime
	ctx     context.Context
	apiKey  string
	keyID   meta.KeyID
	options Options
}

func newPublicRuntimeFixture(t *testing.T) publicRuntimeFixture {
	return newPublicRuntimeFixtureWithObservation(t, nil)
}

func TestPublicEndpointHostPortMatchesMetaReceiptContract(t *testing.T) {
	for _, test := range []struct {
		input, want string
		invalid     bool
	}{
		{input: "https://127.0.0.1:9001", want: "127.0.0.1:9001"},
		{input: "https://[::1]:9001", want: "[::1]:9001"},
		{input: "127.0.0.1:9001", invalid: true},
		{input: "https://127.0.0.1:9001/path", invalid: true},
		{input: "https://user@127.0.0.1:9001", invalid: true},
	} {
		got, err := publicEndpointHostPort(test.input)
		if test.invalid {
			if err == nil {
				t.Errorf("拒绝无效公共 endpoint %q", test.input)
			}
			continue
		}
		if err != nil || got != test.want {
			t.Errorf("publicEndpointHostPort(%q)=%q,%v; want %q", test.input, got, err, test.want)
		}
	}
}

func newPublicRuntimeFixtureWithObservation(t *testing.T, observation *ObservationOptions) publicRuntimeFixture {
	return newPublicRuntimeFixtureWithTimeoutAndObservation(t, 60*time.Second, observation)
}

func newPublicRuntimeFixtureWithTimeout(t *testing.T, timeout time.Duration) publicRuntimeFixture {
	return newPublicRuntimeFixtureWithTimeoutAndObservation(t, timeout, nil)
}

func newPublicRuntimeFixtureWithTimeoutAndObservation(t *testing.T, timeout time.Duration, observation *ObservationOptions) publicRuntimeFixture {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	t.Cleanup(cancel)
	options := testNodeOptions(t)
	options.DataDir = shortNodeRoot(t)
	addresses := make([]string, 4)
	listeners := make([]net.Listener, 4)
	for i := range listeners {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		listeners[i] = listener
		addresses[i] = listener.Addr().String()
	}
	for _, listener := range listeners {
		_ = listener.Close()
	}
	options.ListenAddress, options.Peers[0].Endpoint = addresses[3], addresses[3]
	listenerOptions := func(index int) PublicListenerOptions {
		return PublicListenerOptions{ListenAddress: addresses[index], AdvertiseEndpoint: "https://" + addresses[index], Limits: publicapi.Limits{}}
	}
	options.Public = &PublicOptions{Client: listenerOptions(0), Admin: listenerOptions(1), HTTP: listenerOptions(2), Observability: observation}
	runtime, err := Open(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		closeCtx, closeCancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer closeCancel()
		if err := runtime.Close(closeCtx); err != nil {
			t.Errorf("关闭公共 Runtime 失败: %v", err)
		}
	})
	waitBatchMetaLeader(t, ctx, runtime)
	key, err := auth.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(key.Discard)
	resource := meta.Resource{Kind: meta.ResourceCluster, ClusterUID: options.ClusterUID}
	queueUID := queue.QueueUID("public-test-queue")
	queueResource := meta.Resource{Kind: meta.ResourceQueue, ClusterUID: options.ClusterUID, QueueUID: queueUID}
	role := meta.RoleRecord{ID: "public-test-inspector", Revision: 1, Grants: []meta.Grant{
		{Permission: meta.PermissionClusterInspect, Resource: resource},
		{Permission: meta.PermissionClusterConfigure, Resource: resource},
		{Permission: meta.PermissionCredentialManage, Resource: resource},
		{Permission: meta.PermissionQueueConfigure, Resource: queueResource},
		{Permission: meta.PermissionQueueInspect, Resource: queueResource},
		{Permission: meta.PermissionQueuePublish, Resource: queueResource},
		{Permission: meta.PermissionQueueConsume, Resource: queueResource},
	}}
	sort.Slice(role.Grants, func(i, j int) bool {
		left, right := role.Grants[i], role.Grants[j]
		if left.Permission != right.Permission {
			return left.Permission < right.Permission
		}
		if left.Resource.Kind != right.Resource.Kind {
			return left.Resource.Kind < right.Resource.Kind
		}
		if left.Resource.ClusterUID != right.Resource.ClusterUID {
			return left.Resource.ClusterUID < right.Resource.ClusterUID
		}
		return left.Resource.QueueUID < right.Resource.QueueUID
	})
	credential := meta.CredentialRecord{ID: meta.KeyID(key.ID()), SecretHash: key.Hash(), Principal: "public-test", Roles: []meta.RoleID{role.ID}, Status: meta.CredentialActive, Revision: 1, SecurityEpoch: 1}
	proposal, err := runtime.ProposeMeta(ctx, meta.Command{Kind: meta.CmdBootstrapSecurity, ClusterUID: options.ClusterUID, MetaGroupUID: options.MetaGroupUID,
		Admin:             &meta.AdminContext{ActionID: "public-test-bootstrap", Principal: "system:bootstrap", Reason: "准备公共 TLS 测试身份", Source: "test"},
		BootstrapSecurity: &meta.BootstrapSecurityInput{Credential: credential, Role: role}})
	if err != nil {
		t.Fatal(err)
	}
	if result := waitMetaOutcome(t, ctx, proposal.Done); result.Err != nil || result.Result.Code != meta.CodeApplied {
		t.Fatalf("公共 TLS 测试安全初始化未提交: %+v", result)
	}
	rawKey := key.Reveal()
	if rawKey == "" {
		t.Fatal("测试 API key 为空")
	}
	for {
		if runtime.registered.Load() && runtime.authInstalled.Load() {
			if _, err := runtime.AuthenticateAPIKey(rawKey); err == nil {
				break
			}
		}
		select {
		case <-ctx.Done():
			t.Fatalf("公共 Runtime 安全状态未就绪: %v", ctx.Err())
		case <-time.After(20 * time.Millisecond):
		}
	}
	waitBatchNodeActive(t, ctx, runtime)
	return publicRuntimeFixture{runtime: runtime, ctx: ctx, apiKey: rawKey, keyID: meta.KeyID(key.ID()), options: options}
}

func (f publicRuntimeFixture) adminClient(t *testing.T) (apiv1.AdminClient, *grpc.ClientConn, context.Context) {
	t.Helper()
	endpoints := f.runtime.PublicEndpoints()
	parsed, err := url.Parse(endpoints.Admin)
	if err != nil || parsed.Scheme != "https" {
		t.Fatalf("Admin endpoint 无效: %q err=%v", endpoints.Admin, err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(f.options.CA) {
		t.Fatal("测试根 CA 未能加载")
	}
	connection, err := grpc.NewClient(parsed.Host, grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS13})))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = connection.Close() })
	ctx, cancel := context.WithTimeout(f.ctx, 10*time.Second)
	t.Cleanup(cancel)
	ctx = metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+f.apiKey)
	return apiv1.NewAdminClient(connection), connection, ctx
}

func (f publicRuntimeFixture) clientClient(t *testing.T) (apiv1.ClientClient, *grpc.ClientConn, context.Context) {
	return f.clientClientForKey(t, f.apiKey)
}

func (f publicRuntimeFixture) clientClientForKey(t *testing.T, apiKey string) (apiv1.ClientClient, *grpc.ClientConn, context.Context) {
	t.Helper()
	endpoints := f.runtime.PublicEndpoints()
	parsed, err := url.Parse(endpoints.Client)
	if err != nil || parsed.Scheme != "https" {
		t.Fatalf("Client endpoint 无效: %q err=%v", endpoints.Client, err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(f.options.CA) {
		t.Fatal("测试根 CA 未能加载")
	}
	connection, err := grpc.NewClient(parsed.Host, grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS13})))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = connection.Close() })
	ctx, cancel := context.WithTimeout(f.ctx, 10*time.Second)
	t.Cleanup(cancel)
	ctx = metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+apiKey)
	return apiv1.NewClientClient(connection), connection, ctx
}

func (f publicRuntimeFixture) adminSession(t *testing.T) auth.Session {
	t.Helper()
	session, err := f.runtime.AuthenticateAPIKey(f.apiKey)
	if err != nil {
		t.Fatal(err)
	}
	return session
}

func createPublicTestQueue(t *testing.T, f publicRuntimeFixture) apiv1.QueueTarget {
	return createPublicTestQueuePartitions(t, f, 1)
}

func createPublicTestQueuePartitions(t *testing.T, f publicRuntimeFixture, count int) apiv1.QueueTarget {
	return createPublicTestQueueWithPolicy(t, f, count, queue.DefaultTaskPolicy(1))
}

func createPublicTestQueueWithPolicy(t *testing.T, f publicRuntimeFixture, count int, policy queue.TaskPolicySnapshot) apiv1.QueueTarget {
	t.Helper()
	const queueUID queue.QueueUID = "public-test-queue"
	if count < 1 || count > 2 {
		t.Fatalf("测试分区数无效: %d", count)
	}
	partitions := make([]queue.PartitionUID, count)
	definitions := make([]meta.PartitionDefinition, count)
	for i := 0; i < count; i++ {
		partitions[i] = queue.PartitionUID(fmt.Sprintf("public-test-partition-%d", i))
		definitions[i] = meta.PartitionDefinition{UID: partitions[i], QueueUID: queueUID, OwnerGroupUID: queue.OwnerGroupUID(fmt.Sprintf("public-test-owner-%d", i)), PlacementEpoch: 1, State: meta.PartitionCreating, Replicas: []meta.ReplicaPlacement{{NodeUID: f.options.NodeUID, ReplicaID: uint64(i + 1)}}}
	}
	definition := meta.QueueDefinition{UID: queueUID, Name: "public-test-queue", Revision: 1, Policy: policy, RF: 1, DevelopmentSingleNode: true, LifecycleEpoch: 1, Mode: queue.ModeCreating, Partitions: partitions}
	proposal, err := f.runtime.ProposeMetaAuthorized(f.ctx, f.adminSession(t), meta.Command{Kind: meta.CmdCreateQueue, ClusterUID: f.options.ClusterUID, MetaGroupUID: f.options.MetaGroupUID,
		Admin:       &meta.AdminContext{ActionID: "public-test-create", Principal: "ignored", Reason: "测试公共队列创建", Source: "test"},
		CreateQueue: &meta.CreateQueueInput{Definition: definition, Partitions: definitions}})
	if err != nil {
		t.Fatal(err)
	}
	if result := waitMetaOutcome(t, f.ctx, proposal.Done); result.Err != nil || result.Result.Code != meta.CodeApplied {
		t.Fatalf("测试队列创建未提交: %+v", result)
	}
	for {
		proof, readErr := f.runtime.ReadMeta(f.ctx, metastore.Query{Kind: metastore.QueryQueueTopology, QueueUID: queueUID})
		if readErr == nil && proof.Value.Topology != nil && proof.Value.Topology.Definition.Mode == queue.ModeActive {
			break
		}
		select {
		case <-f.ctx.Done():
			t.Fatalf("测试队列未进入ACTIVE: %v", readErr)
		case <-time.After(25 * time.Millisecond):
		}
	}
	if err := f.runtime.refreshAuthority(f.ctx); err != nil {
		t.Fatal(err)
	}
	if err := f.runtime.reconcilePolicyRollouts(f.ctx); err != nil {
		t.Fatal(err)
	}
	if err := f.runtime.refreshGates(f.ctx); err != nil {
		t.Fatal(err)
	}
	for i := range definitions {
		scope := logcodec.Scope{ClusterUID: string(f.options.ClusterUID), QueueUID: queueUID, PartitionUID: definitions[i].UID, OwnerGroupUID: definitions[i].OwnerGroupUID}
		group, groupErr := f.runtime.externalGroup(scope)
		if groupErr != nil {
			t.Fatal(groupErr)
		}
		for {
			status := group.runner.Status()
			if status.Enabled && status.Ready && status.Leader && status.Fault == "" {
				break
			}
			select {
			case <-f.ctx.Done():
				t.Fatalf("测试 Data owner 未就绪: %+v", status)
			case <-time.After(20 * time.Millisecond):
			}
		}
	}
	// 消息测试必须等待真实后台grant、目标资格与独立DATA安装，ACTIVE本身不是服务资格。
	for {
		if f.runtime.dataAuthorityInstalled.Load() {
			if _, err := f.runtime.AuthenticateAPIKeyForUse(f.apiKey, meta.AuthorityData); err == nil {
				break
			}
		}
		select {
		case <-f.ctx.Done():
			t.Fatal("测试队列DATA资格未收敛", f.ctx.Err())
		case <-time.After(20 * time.Millisecond):
		}
	}
	return apiv1.QueueTarget{ClusterUid: string(f.options.ClusterUID), QueueUid: string(queueUID), PartitionUid: string(partitions[0]), PlacementEpoch: 1}
}

func TestPublicRuntimeTLSStatusUsesTypedAdminRPC(t *testing.T) {
	f := newPublicRuntimeFixture(t)
	client, _, ctx := f.adminClient(t)
	response, err := client.GetNodeStatus(ctx, &apiv1.GetNodeStatusRequest{ClusterUid: string(f.options.ClusterUID)})
	if err != nil {
		t.Fatalf("TLS Admin.GetNodeStatus 调用失败: %v", err)
	}
	if response.GetNodeUid() != string(f.options.NodeUID) || response.GetConsistency() != apiv1.Consistency_CONSISTENCY_EVENTUAL {
		t.Fatalf("节点状态不是本机 EVENTUAL 观测: %+v", response)
	}
}

func TestPublicRuntimeCloseRemovesEndpointsAfterTLSStartup(t *testing.T) {
	f := newPublicRuntimeFixture(t)
	before := f.runtime.PublicEndpoints()
	if before.Client == "" || before.Admin == "" || before.HTTP == "" {
		t.Fatalf("公共 TLS listener 未报告实际启动的 endpoint: %+v", before)
	}
	closeCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := f.runtime.Close(closeCtx); err != nil {
		t.Fatalf("关闭公共 Runtime 失败: %v", err)
	}
	if after := f.runtime.PublicEndpoints(); after != (publicapi.EndpointSet{}) {
		t.Fatalf("关闭后仍对外声明 endpoint: %+v", after)
	}
}
