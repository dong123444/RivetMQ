package node

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	sdk "github.com/dong123444/RivetMQ/client"
	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/raftplane"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func TestMetaCapabilityPublicTLS(t *testing.T) {
	f := newPublicRuntimeFixture(t)
	if mapped := publicMetaCapabilityStatus(errMetaCapabilityUnavailable); status.Code(mapped) != codes.Unavailable {
		t.Fatalf("来源代际或 Meta 状态不可复核时必须映射 Unavailable: %v", mapped)
	}
	endpoints := f.runtime.PublicEndpoints()
	parsed, err := url.Parse(endpoints.Admin)
	if err != nil || parsed.Scheme != "https" {
		t.Fatalf("Admin TLS endpoint 无效: endpoint=%q err=%v", endpoints.Admin, err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(f.options.CA) {
		t.Fatal("测试 CA 无法加载")
	}
	apiClient, err := sdk.New(sdk.Config{
		Seeds:            []sdk.Endpoint{{Admin: endpoints.Admin, Client: endpoints.Client}},
		ClusterUID:       string(f.options.ClusterUID),
		APIKey:           f.apiKey,
		TLS:              &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS13},
		MaxInflight:      4,
		ClaimSlots:       1,
		ExecutionSlots:   1,
		RPCTimeout:       5 * time.Second,
		DiscoveryTimeout: 5 * time.Second,
		ResolveTimeout:   5 * time.Second,
	})
	if err != nil {
		t.Fatalf("创建 TLS Go SDK: %v", err)
	}
	t.Cleanup(func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := apiClient.Close(closeCtx); err != nil {
			t.Errorf("关闭 Go SDK: %v", err)
		}
	})

	ctx, cancel := context.WithTimeout(f.ctx, 10*time.Second)
	defer cancel()
	support, err := apiClient.Admin().GetMetaFormatSupport(ctx)
	if err != nil {
		t.Fatalf("真实 TLS SDK 查询 Meta 解码能力: %v", err)
	}
	if support.ClusterUID != string(f.options.ClusterUID) || support.MetaGroupUID != string(f.options.MetaGroupUID) || support.Partial || len(support.Voters) != 1 {
		t.Fatalf("SDK 结果 scope 或 RF1 状态错误: %+v", support)
	}
	if support.Observation.SourceNodeUID != string(f.options.NodeUID) || support.Observation.MetaGroupUID != string(f.options.MetaGroupUID) || support.Observation.Consistency != sdk.ConsistencyEventual || support.Observation.ReadIndex != 0 {
		t.Fatalf("SDK 必须保留本机 EVENTUAL 来源，不得提升为线性结果: %+v", support.Observation)
	}
	if support.Voters[0].ReplicaID != 1 || support.Voters[0].NodeUID != string(f.options.NodeUID) || support.Voters[0].State != sdk.MetaFormatProbeStateReported || support.Voters[0].Reason != sdk.MetaFormatProbeReasonNone {
		t.Fatalf("SDK voter 映射错误: %+v", support.Voters)
	}

	// SDK 的公开错误不得暴露证书、密钥、pin、内部端点或探测响应原文。
	formatted := fmt.Sprintf("%+v", support)
	for _, secret := range []string{f.apiKey, string(f.options.Key), string(f.options.Certificate)} {
		if secret != "" && strings.Contains(formatted, secret) {
			t.Fatal("SDK 结果泄露了 API key 或 TLS 私钥材料")
		}
	}
	if err := ctx.Err(); err != nil {
		t.Fatalf("成功结果交付前 context 不应取消: %v", err)
	}

	// 取消应在等待真实公共 TLS 查询时整体失败，且不能返回部分成功。
	cancelCtx, cancelCall := context.WithCancel(f.ctx)
	cancelCall()
	if partial, callErr := apiClient.Admin().GetMetaFormatSupport(cancelCtx); callErr == nil || partial.Partial || len(partial.Voters) != 0 {
		t.Fatalf("已取消的父 context 必须失败且不能返回局部结果: partial=%+v err=%v", partial, callErr)
	}

	t.Run("真实认证但无 cluster.inspect 被拒绝", func(t *testing.T) {
		const roleID = "meta-capability-no-inspect"
		roleAction := "meta-capability-no-inspect-role"
		message, roleErr := f.runtime.AdminRPC(f.ctx, f.adminSession(t), apiv1.Admin_UpsertRole_FullMethodName, &apiv1.UpsertRoleRequest{
			ClusterUid: string(f.options.ClusterUID), RoleId: roleID, ExpectedRevision: 0, ActionId: roleAction, Reason: "建立不含 cluster.inspect 的认证主体",
			Grants: []*apiv1.RoleGrant{{Permission: apiv1.AdminPermission_ADMIN_PERMISSION_CLUSTER_CONFIGURE, ResourceKind: apiv1.AdminResourceKind_ADMIN_RESOURCE_KIND_CLUSTER}},
		})
		if roleErr != nil || message.(*apiv1.UpsertRoleResponse).GetResult().GetCode() != apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_APPLIED {
			t.Fatalf("创建无 inspect 角色失败: response=%+v err=%v", message, roleErr)
		}
		waitWorkflowEnforced(t, &f, string(f.options.ClusterUID), roleAction)
		const keyID = "33333333333333333333333333333333"
		credentialAction := "meta-capability-no-inspect-credential"
		credentialMessage, credentialErr := f.runtime.AdminRPC(f.ctx, f.adminSession(t), apiv1.Admin_CreateCredential_FullMethodName, &apiv1.CreateCredentialRequest{
			ClusterUid: string(f.options.ClusterUID), KeyId: keyID, Principal: "meta-capability-no-inspect", Roles: []string{roleID}, ActionId: credentialAction, Reason: "签发无 inspect 的认证凭据",
		})
		if credentialErr != nil || credentialMessage.(*apiv1.CreateCredentialResponse).GetApiKey() == "" {
			t.Fatalf("签发无 inspect 凭据失败: response=%+v err=%v", credentialMessage, credentialErr)
		}
		waitWorkflowEnforced(t, &f, string(f.options.ClusterUID), credentialAction)
		limitedKey := credentialMessage.(*apiv1.CreateCredentialResponse).GetApiKey()
		if _, authErr := f.runtime.AuthenticateAPIKey(limitedKey); authErr != nil {
			t.Fatalf("凭据必须先通过真实认证: %v", authErr)
		}
		stub, callCtx := newMetaCapabilityTLSAdmin(t, endpoints.Admin, f.options.CA, limitedKey)
		response, deniedErr := stub.GetMetaFormatSupport(callCtx, &apiv1.GetMetaFormatSupportRequest{ClusterUid: string(f.options.ClusterUID)})
		if status.Code(deniedErr) != codes.PermissionDenied || response != nil {
			t.Fatalf("真实 TLS Admin 请求缺少 cluster.inspect 时必须 PermissionDenied 且无响应: response=%+v err=%v", response, deniedErr)
		}
	})

	t.Run("探测后撤去 inspect 权限不交付结果", func(t *testing.T) {
		assertMetaCapabilityReleaseRechecksPermission(t)
	})
}

func assertMetaCapabilityReleaseRechecksPermission(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	network := newProcessNetwork(t, 3)
	entered := make(chan time.Time, 4)
	releasePeer := make(chan struct{}, 4)
	peerFinished := make(chan bool, 4)
	network.peers[2].Endpoint = startControlledMetaCapabilityPeer(t, network, entered, releasePeer, peerFinished)
	runtimes := make([]*Runtime, 2)
	t.Cleanup(func() {
		for i := len(runtimes) - 1; i >= 0; i-- {
			if runtimes[i] == nil {
				continue
			}
			closeCtx, closeCancel := context.WithTimeout(context.Background(), 15*time.Second)
			err := runtimes[i].Close(closeCtx)
			closeCancel()
			if err != nil {
				t.Errorf("关闭权限复核 Runtime %d: %v", i, err)
			}
		}
	})
	var sourceOptions Options
	for i := range runtimes {
		start := network.startJSON(i)
		options, err := start.options()
		if err != nil {
			t.Fatalf("构造节点 %d 选项: %v", i, err)
		}
		options.DataDir = start.DataDir
		options.Peers[2].Endpoint = network.peers[2].Endpoint
		if i == 0 {
			addresses := []string{freeProcessLoopbackAddress(t), freeProcessLoopbackAddress(t), freeProcessLoopbackAddress(t)}
			listener := func(index int) PublicListenerOptions {
				return PublicListenerOptions{ListenAddress: addresses[index], AdvertiseEndpoint: "https://" + addresses[index]}
			}
			options.Public = &PublicOptions{Client: listener(0), Admin: listener(1), HTTP: listener(2)}
			sourceOptions = options
		}
		runtimes[i], err = Open(ctx, options)
		if err != nil {
			t.Fatalf("启动权限复核节点 %d: %v", i, err)
		}
	}
	for i, runtime := range runtimes {
		waitMetaReadyForCapabilityTest(t, ctx, runtime, uint64(i+1))
	}
	var leader *Runtime
	for leader == nil {
		for _, runtime := range runtimes {
			state := runtime.MetaStatus()
			if state.Ready && state.Leader && state.Fault == nil {
				leader = runtime
				break
			}
		}
		select {
		case <-ctx.Done():
			t.Fatalf("Meta leader 未就绪: %v", ctx.Err())
		case <-time.After(10 * time.Millisecond):
		}
	}

	key, err := auth.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(key.Discard)
	cluster := sourceOptions.ClusterUID
	rootRole := meta.RoleRecord{ID: "meta-capability-root", Revision: 1, Grants: []meta.Grant{
		{Permission: meta.PermissionClusterConfigure, Resource: meta.Resource{Kind: meta.ResourceCluster, ClusterUID: cluster}},
		{Permission: meta.PermissionClusterInspect, Resource: meta.Resource{Kind: meta.ResourceCluster, ClusterUID: cluster}},
		{Permission: meta.PermissionCredentialManage, Resource: meta.Resource{Kind: meta.ResourceCluster, ClusterUID: cluster}},
	}}
	rootCredential := meta.CredentialRecord{ID: meta.KeyID(key.ID()), SecretHash: key.Hash(), Principal: "meta-capability-root", Roles: []meta.RoleID{rootRole.ID}, Status: meta.CredentialActive, Revision: 1, SecurityEpoch: 1}
	bootstrap, err := leader.BootstrapSecurity(ctx, meta.BootstrapSecurityInput{Credential: rootCredential, Role: rootRole})
	if err != nil {
		t.Fatalf("安装 root 测试身份: %v", err)
	}
	if outcome := waitMetaOutcome(t, ctx, bootstrap.Done); outcome.Err != nil || outcome.Result.Code != meta.CodeApplied {
		t.Fatalf("root 测试身份未提交: %+v", outcome)
	}
	rootKey := key.Reveal()
	for {
		if runtimes[0].registered.Load() && runtimes[0].authInstalled.Load() {
			if _, authErr := runtimes[0].AuthenticateAPIKey(rootKey); authErr == nil {
				break
			}
		}
		select {
		case <-ctx.Done():
			t.Fatalf("公共 Runtime 未安装 root authority: %v", ctx.Err())
		case <-time.After(10 * time.Millisecond):
		}
	}
	f := publicRuntimeFixture{runtime: runtimes[0], ctx: ctx, apiKey: rootKey, keyID: meta.KeyID(key.ID()), options: sourceOptions}
	roleID := "meta-capability-temporary-inspector"
	roleAction := "meta-capability-temporary-inspector-role"
	adminRuntime, leaderSession := metaCapabilityCurrentLeader(t, ctx, runtimes, rootKey)
	roleMessage, err := adminRuntime.AdminRPC(ctx, leaderSession, apiv1.Admin_UpsertRole_FullMethodName, &apiv1.UpsertRoleRequest{
		ClusterUid: string(cluster), RoleId: roleID, ExpectedRevision: 0, ActionId: roleAction, Reason: "建立短暂 inspect 授权",
		Grants: []*apiv1.RoleGrant{
			{Permission: apiv1.AdminPermission_ADMIN_PERMISSION_CLUSTER_INSPECT, ResourceKind: apiv1.AdminResourceKind_ADMIN_RESOURCE_KIND_CLUSTER},
			{Permission: apiv1.AdminPermission_ADMIN_PERMISSION_CLUSTER_CONFIGURE, ResourceKind: apiv1.AdminResourceKind_ADMIN_RESOURCE_KIND_CLUSTER},
		},
	})
	if err != nil || roleMessage.(*apiv1.UpsertRoleResponse).GetResult().GetCode() != apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_APPLIED {
		t.Fatalf("创建临时 inspect 角色失败: response=%+v err=%v", roleMessage, err)
	}
	waitWorkflowEnforced(t, &f, string(cluster), roleAction)
	credentialAction := "meta-capability-temporary-inspector-key"
	adminRuntime, leaderSession = metaCapabilityCurrentLeader(t, ctx, runtimes, rootKey)
	credentialMessage, err := adminRuntime.AdminRPC(ctx, leaderSession, apiv1.Admin_CreateCredential_FullMethodName, &apiv1.CreateCredentialRequest{
		ClusterUid: string(cluster), KeyId: "44444444444444444444444444444444", Principal: "meta-capability-temporary-inspector", Roles: []string{roleID}, ActionId: credentialAction, Reason: "签发临时 inspect 凭据",
	})
	if err != nil || credentialMessage.(*apiv1.CreateCredentialResponse).GetApiKey() == "" {
		t.Fatalf("签发临时 inspect 凭据失败: response=%+v err=%v", credentialMessage, err)
	}
	waitWorkflowEnforced(t, &f, string(cluster), credentialAction)
	childKey := credentialMessage.(*apiv1.CreateCredentialResponse).GetApiKey()
	if _, err := f.runtime.AuthenticateAPIKey(childKey); err != nil {
		t.Fatalf("临时 inspect 凭据未通过真实认证: %v", err)
	}
	rootStub, rootCtx := newMetaCapabilityTLSAdmin(t, f.runtime.PublicEndpoints().Admin, f.options.CA, rootKey)
	startCtx, startCancel := context.WithTimeout(rootCtx, 10*time.Second)
	defer startCancel()
	startedQuery := make(chan struct {
		response *apiv1.GetMetaFormatSupportResponse
		err      error
	}, 1)
	go func() {
		response, callErr := rootStub.GetMetaFormatSupport(startCtx, &apiv1.GetMetaFormatSupportRequest{ClusterUid: string(cluster)})
		startedQuery <- struct {
			response *apiv1.GetMetaFormatSupportResponse
			err      error
		}{response: response, err: callErr}
	}()
	var firstProbeEntered time.Time
	select {
	case firstProbeEntered = <-entered:
	case <-startCtx.Done():
		t.Fatalf("root 观察查询未进入远端探测: %v", startCtx.Err())
	case <-time.After(5 * time.Second):
		t.Fatal("root 观察查询未进入远端探测")
	}
	clockDeadline := time.Now().Add(time.Second)
	for !time.Now().UTC().After(firstProbeEntered) {
		if time.Now().After(clockDeadline) {
			t.Fatalf("测试墙钟未越过远端开始时刻: entered=%s", firstProbeEntered.Format(time.RFC3339Nano))
		}
		time.Sleep(time.Millisecond)
	}
	releasePeer <- struct{}{}
	select {
	case completed := <-peerFinished:
		if !completed {
			t.Fatal("fake voter 未写出采样时间测试所需的有效响应")
		}
	case <-startCtx.Done():
		t.Fatalf("采样时间查询触及 RPC deadline: %v", startCtx.Err())
	case <-time.After(2 * time.Second):
		t.Fatal("fake voter 未完成采样时间响应")
	}
	var sampled *apiv1.GetMetaFormatSupportResponse
	select {
	case result := <-startedQuery:
		if result.err != nil || result.response == nil {
			t.Fatalf("root 采样时间查询失败: response=%+v err=%v", result.response, result.err)
		}
		sampled = result.response
	case <-startCtx.Done():
		t.Fatalf("root 采样时间查询未完成: %v", startCtx.Err())
	}
	observedAt, err := time.Parse(time.RFC3339Nano, sampled.GetObservedAt())
	if err != nil || observedAt.After(firstProbeEntered) {
		t.Fatalf("ObservedAt 必须记录远端探测开始前的采样时间: observed_at=%q entered=%s err=%v", sampled.GetObservedAt(), firstProbeEntered.Format(time.RFC3339Nano), err)
	}
	stub, callCtx := newMetaCapabilityTLSAdmin(t, f.runtime.PublicEndpoints().Admin, f.options.CA, childKey)
	requestCtx, requestCancel := context.WithTimeout(callCtx, 10*time.Second)
	defer requestCancel()
	queryDone := make(chan struct {
		response *apiv1.GetMetaFormatSupportResponse
		err      error
	}, 1)
	go func() {
		response, callErr := stub.GetMetaFormatSupport(requestCtx, &apiv1.GetMetaFormatSupportRequest{ClusterUid: string(cluster)})
		queryDone <- struct {
			response *apiv1.GetMetaFormatSupportResponse
			err      error
		}{response: response, err: callErr}
	}()
	var childProbeEntered time.Time
	select {
	case childProbeEntered = <-entered:
	case <-requestCtx.Done():
		t.Fatalf("真实第三 voter 未收到探测请求: %v", requestCtx.Err())
	case <-time.After(5 * time.Second):
		t.Fatal("真实第三 voter 未收到探测请求")
	}
	t.Logf("子凭据远端探测进入时间: %s", childProbeEntered.Format(time.RFC3339Nano))

	// 更新同一角色，凭据仍有效，但交付所需的 cluster.inspect 已被撤去。
	updateAction := "meta-capability-remove-inspect"
	adminRuntime, leaderSession = metaCapabilityCurrentLeader(t, ctx, runtimes, f.apiKey)
	updatedRole, err := adminRuntime.AdminRPC(ctx, leaderSession, apiv1.Admin_UpsertRole_FullMethodName, &apiv1.UpsertRoleRequest{
		ClusterUid: string(cluster), RoleId: roleID, ExpectedRevision: 1, ActionId: updateAction, Reason: "在查询探测期间撤销 inspect",
		Grants: []*apiv1.RoleGrant{{Permission: apiv1.AdminPermission_ADMIN_PERMISSION_CLUSTER_CONFIGURE, ResourceKind: apiv1.AdminResourceKind_ADMIN_RESOURCE_KIND_CLUSTER}},
	})
	if err != nil || updatedRole.(*apiv1.UpsertRoleResponse).GetResult().GetCode() != apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_APPLIED {
		t.Fatalf("移除 inspect 权限失败: response=%+v err=%v", updatedRole, err)
	}
	roleAppliedAt := time.Now().UTC()
	t.Logf("角色写入已提交时间: %s", roleAppliedAt.Format(time.RFC3339Nano))
	refreshCtx, refreshCancel := context.WithTimeout(ctx, time.Second)
	if err := f.runtime.refreshAuthorityWithSlot(refreshCtx); err != nil {
		refreshCancel()
		t.Fatalf("来源节点通过真实 authority proof 刷新撤权: %v", err)
	}
	refreshCancel()
	access := auth.ResourceRequest{Cluster: true, Scope: auth.ScopeCluster, Permission: auth.Permission(meta.PermissionClusterInspect)}
	authorityDeadline := childProbeEntered.Add(1800 * time.Millisecond)
	for {
		currentSession, authErr := f.runtime.AuthenticateAPIKey(childKey)
		if authErr == nil {
			gateErr := f.runtime.authGate.Load().Release(currentSession, access, func() error { return nil })
			if gateErr == auth.ErrPermissionDenied {
				break
			}
			if gateErr != nil && gateErr != auth.ErrAuthorityUnavailable && gateErr != auth.ErrUnauthenticated {
				t.Fatalf("本地权限快照复核失败: %v", gateErr)
			}
		}
		if time.Now().After(authorityDeadline) {
			t.Fatalf("来源节点未能在远端探测预算内安装撤权: auth=%v", authErr)
		}
		time.Sleep(5 * time.Millisecond)
	}
	authorityAppliedAt := time.Now().UTC()
	t.Logf("来源节点观察到权限生效时间: %s（自角色写入 %.1fms）", authorityAppliedAt.Format(time.RFC3339Nano), float64(authorityAppliedAt.Sub(roleAppliedAt).Microseconds())/1000)
	if _, authErr := f.runtime.AuthenticateAPIKey(childKey); authErr != nil {
		t.Fatalf("角色更新后 child key 应能重新认证，用于区分失效旧 session 与新权限拒绝: %v", authErr)
	}
	newSessionStub, newSessionCtx := newMetaCapabilityTLSAdmin(t, f.runtime.PublicEndpoints().Admin, f.options.CA, childKey)
	deniedResponse, deniedErr := newSessionStub.GetMetaFormatSupport(newSessionCtx, &apiv1.GetMetaFormatSupportRequest{ClusterUid: string(cluster)})
	if status.Code(deniedErr) != codes.PermissionDenied || deniedResponse != nil {
		t.Fatalf("角色更新后的新 TLS session 缺少 cluster.inspect 时必须 PermissionDenied 且无响应: response=%+v err=%v", deniedResponse, deniedErr)
	}
	t.Logf("同凭据新 TLS 拒绝时间: %s", time.Now().UTC().Format(time.RFC3339Nano))
	select {
	case result := <-queryDone:
		t.Logf("fake peer release 前旧查询返回时间: %s，错误: %v", time.Now().UTC().Format(time.RFC3339Nano), result.err)
		t.Fatalf("第三 voter 仍被阻塞时查询已结束，不能把超时或其他结果误判为最终裁权: response=%+v err=%v", result.response, result.err)
	default:
	}
	t.Logf("fake peer 在查询仍未返回时释放时间: %s", time.Now().UTC().Format(time.RFC3339Nano))
	releasePeer <- struct{}{}
	select {
	case returned := <-peerFinished:
		if !returned {
			t.Fatal("fake voter 未在有效响应写出前保持连接")
		}
	case <-requestCtx.Done():
		t.Fatalf("权限更新耗尽探测 2 秒窗口: %v", requestCtx.Err())
	case <-time.After(2 * time.Second):
		t.Fatal("fake voter 未完成有效响应")
	}
	t.Logf("fake peer 已完整写出有效响应时间: %s", time.Now().UTC().Format(time.RFC3339Nano))
	select {
	case result := <-queryDone:
		t.Logf("旧查询在完整远端响应后返回时间: %s，错误: %v", time.Now().UTC().Format(time.RFC3339Nano), result.err)
		if status.Code(result.err) != codes.Unauthenticated || result.response != nil {
			t.Fatalf("交付前 role 更新后，旧 session 必须拒绝且不交付结果: response=%+v err=%v", result.response, result.err)
		}
	case <-requestCtx.Done():
		t.Fatalf("等待公开查询最终权限复核超时: %v", requestCtx.Err())
	case <-time.After(2 * time.Second):
		t.Fatal("公开查询未在释放完整远端响应后结束")
	}
	waitWorkflowEnforced(t, &f, string(cluster), updateAction)
}

func metaCapabilityCurrentLeader(t *testing.T, ctx context.Context, runtimes []*Runtime, apiKey string) (*Runtime, auth.Session) {
	t.Helper()
	for {
		for _, runtime := range runtimes {
			state := runtime.MetaStatus()
			if state.Ready && state.Leader && state.Fault == nil {
				if session, err := runtime.AuthenticateAPIKey(apiKey); err == nil {
					return runtime, session
				}
			}
		}
		select {
		case <-ctx.Done():
			t.Fatalf("Meta leader 未就绪: %v", ctx.Err())
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func newMetaCapabilityTLSAdmin(t *testing.T, endpoint string, caPEM []byte, apiKey string) (apiv1.AdminClient, context.Context) {
	t.Helper()
	parsed, err := url.Parse(endpoint)
	if err != nil || parsed.Scheme != "https" {
		t.Fatalf("Admin TLS endpoint 无效: %q err=%v", endpoint, err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(caPEM) {
		t.Fatal("测试 CA 无法加载")
	}
	connection, err := grpc.NewClient(parsed.Host, grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS13})))
	if err != nil {
		t.Fatalf("创建真实 TLS Admin gRPC client: %v", err)
	}
	t.Cleanup(func() { _ = connection.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	return apiv1.NewAdminClient(connection), metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+apiKey)
}

func startControlledMetaCapabilityPeer(t *testing.T, network *processNetwork, entered chan<- time.Time, release <-chan struct{}, completed chan<- bool) string {
	t.Helper()
	leaf, err := tls.X509KeyPair(network.leaves[2].certificate, network.leaves[2].key)
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(network.ca) {
		t.Fatal("fake voter CA 无法加载")
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := &http.Server{TLSConfig: &tls.Config{Certificates: []tls.Certificate{leaf}, ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: roots, MinVersion: tls.VersionTLS13}}
	server.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/raft/meta-format/v1" {
			http.NotFound(w, r)
			return
		}
		var request raftplane.MetaCapabilityRequest
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			http.Error(w, "invalid test request", http.StatusBadRequest)
			completed <- false
			return
		}
		select {
		case entered <- time.Now().UTC():
		default:
		}
		select {
		case <-release:
		case <-r.Context().Done():
			completed <- false
			return
		}
		response := raftplane.MetaCapabilityResponse{ProtocolVersion: 1, ClusterUID: request.ClusterUID, MetaGroupUID: request.MetaGroupUID,
			NodeUID: request.ToNodeUID, ReplicaID: request.ToReplicaID, BootID: [16]byte{1}, RunID: [16]byte{1}, Epoch: 1,
			Nonce: request.Nonce, DecodableMetaFrameVersions: []uint16{1, 2, 3, 4, 5, 6}}
		if _, err := rand.Read(response.BootID[:]); err != nil {
			http.Error(w, "random test identity unavailable", http.StatusInternalServerError)
			completed <- false
			return
		}
		if _, err := rand.Read(response.RunID[:]); err != nil {
			http.Error(w, "random test identity unavailable", http.StatusInternalServerError)
			completed <- false
			return
		}
		payload, err := json.Marshal(response)
		if err != nil {
			http.Error(w, "encode test response failed", http.StatusInternalServerError)
			completed <- false
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, writeErr := w.Write(payload)
		completed <- writeErr == nil
	})
	go func() { _ = server.ServeTLS(listener, "", "") }()
	t.Cleanup(func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := server.Shutdown(closeCtx); err != nil {
			t.Errorf("关闭受控 Meta capability TLS 服务: %v", err)
		}
	})
	return listener.Addr().String()
}
