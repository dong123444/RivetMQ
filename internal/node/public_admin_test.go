package node

import (
	"context"
	"testing"
	"time"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/queue"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestAdminRPCRejectsInvalidRequestBeforeRuntimeAccess(t *testing.T) {
	runtime := &Runtime{}
	_, err := runtime.AdminRPC(context.Background(), auth.Session{}, apiv1.Admin_CreateCredential_FullMethodName, &apiv1.CreateCredentialRequest{
		ClusterUid: "cluster", KeyId: "credential-first", Principal: "operator", Roles: []string{"root"}, ActionId: "create", Reason: "create credential",
	})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("非规范固定 KeyID 必须在任何 Runtime/RPC 访问前拒绝: got %v", err)
	}
}

func TestAdminRPCBindsMethodToExactTypedRequest(t *testing.T) {
	runtime := &Runtime{}
	_, err := runtime.AdminRPC(context.Background(), auth.Session{}, apiv1.Admin_GetNodeStatus_FullMethodName, &apiv1.DescribeClusterRequest{ClusterUid: "cluster"})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("method/request 类型不匹配必须拒绝: got %v", err)
	}
}

func TestAdminRPCRejectsUnregisteredMethodBeforeRuntimeAccess(t *testing.T) {
	runtime := &Runtime{}
	_, err := runtime.AdminRPC(context.Background(), auth.Session{}, "/rivetmq.api.v1.Admin/GenericCommand", &apiv1.DescribeClusterRequest{ClusterUid: "cluster"})
	if status.Code(err) != codes.Unimplemented {
		t.Fatalf("未登记的通用管理命令必须拒绝: got %v", err)
	}
}

func TestAdminRPCCreateQueueUsesMetaOwnerAndWritesCurrentAudit(t *testing.T) {
	options := testNodeOptions(t)
	options.DataDir = shortNodeRoot(t)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Second)
	defer cancel()
	runtime, err := Open(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		closeCtx, closeCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer closeCancel()
		if closeErr := runtime.Close(closeCtx); closeErr != nil {
			t.Errorf("关闭测试 Runtime 失败: %v", closeErr)
		}
	})
	for !runtime.MetaStatus().Ready || !runtime.MetaStatus().Leader {
		select {
		case <-ctx.Done():
			t.Fatalf("Meta 未就绪为 leader: %v", ctx.Err())
		case <-time.After(10 * time.Millisecond):
		}
	}
	key, err := auth.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	const queueUID queue.QueueUID = "admin-rpc-create-queue"
	clusterResource := meta.Resource{Kind: meta.ResourceCluster, ClusterUID: options.ClusterUID}
	queueResource := meta.Resource{Kind: meta.ResourceQueue, ClusterUID: options.ClusterUID, QueueUID: queueUID}
	role := meta.RoleRecord{ID: "admin-root", Revision: 1, Grants: []meta.Grant{
		{Permission: meta.PermissionAuditRead, Resource: clusterResource},
		{Permission: meta.PermissionAuditRead, Resource: queueResource},
		{Permission: meta.PermissionClusterConfigure, Resource: clusterResource},
		{Permission: meta.PermissionClusterInspect, Resource: clusterResource},
		{Permission: meta.PermissionCredentialManage, Resource: clusterResource},
		{Permission: meta.PermissionQueueInspect, Resource: queueResource},
	}}
	credential := meta.CredentialRecord{ID: meta.KeyID(key.ID()), SecretHash: key.Hash(), Principal: "admin-root", Roles: []meta.RoleID{role.ID}, Status: meta.CredentialActive, Revision: 1, SecurityEpoch: 1}
	bootstrap, err := runtime.ProposeMeta(ctx, meta.Command{Kind: meta.CmdBootstrapSecurity, ClusterUID: options.ClusterUID, MetaGroupUID: options.MetaGroupUID,
		Admin:             &meta.AdminContext{ActionID: "admin-rpc-bootstrap", Principal: "system:bootstrap", Reason: "建立 typed Admin 验收凭据", Source: "test"},
		BootstrapSecurity: &meta.BootstrapSecurityInput{Credential: credential, Role: role}})
	if err != nil {
		t.Fatal(err)
	}
	if outcome := waitMetaOutcome(t, ctx, bootstrap.Done); outcome.Err != nil || outcome.Result.Code != meta.CodeApplied {
		t.Fatalf("Meta Bootstrap 失败: %+v", outcome)
	}
	rawKey := key.Reveal()
	var session auth.Session
	for {
		if runtime.registered.Load() && runtime.authInstalled.Load() {
			session, err = runtime.AuthenticateAPIKey(rawKey)
			if err == nil {
				break
			}
		}
		select {
		case <-ctx.Done():
			t.Fatalf("运行时认证未就绪: %v", ctx.Err())
		case <-time.After(20 * time.Millisecond):
		}
	}
	partUID := "admin-rpc-create-partition"
	request := &apiv1.CreateQueueRequest{ClusterUid: string(options.ClusterUID), QueueUid: string(queueUID), Name: "admin-rpc-create", Rf: 1, DevSingleReplica: true,
		Policy:     &apiv1.TaskPolicy{MaxDeliveryAttempts: 11, LeaseDurationNanos: uint64(30 * time.Second), RetryAlgorithm: "exponential_equal_jitter_v1", RetryBaseDelayNanos: uint64(time.Second), RetryMultiplier: 2, RetryMaxDelayNanos: uint64(5 * time.Minute), TerminalResultRetentionNanos: uint64(10 * time.Minute), RedriveCooldownNanos: uint64(5 * time.Minute), MaxMessageBytes: 256 << 10, PolicyVersion: 1},
		Partitions: []*apiv1.QueuePartitionPlan{{PartitionUid: partUID, OwnerGroupUid: "admin-rpc-create-owner", Replicas: []*apiv1.Replica{{NodeUid: string(options.NodeUID), ReplicaId: 1}}}},
		ActionId:   "admin-rpc-create-action", Reason: "验收真实 Meta owner 创建队列"}
	responseMessage, err := runtime.AdminRPC(ctx, session, apiv1.Admin_CreateQueue_FullMethodName, request)
	if err != nil {
		t.Fatalf("typed Admin CreateQueue 未走通真实 owner: %v", err)
	}
	response, ok := responseMessage.(*apiv1.CreateQueueResponse)
	if !ok || response.GetResult() == nil || response.GetResult().GetCode() != apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_APPLIED || response.GetResult().GetQueueUid() != string(queueUID) {
		t.Fatalf("CreateQueue 业务结果不正确: %#v", responseMessage)
	}
	proof, err := runtime.ReadMetaAuthorized(ctx, session, metastore.Query{Kind: metastore.QueryAction, ActionID: meta.ActionID(request.GetActionId())})
	if err != nil || !proof.Value.Found || proof.Value.Action == nil || proof.Value.Action.FirstResult.QueueUID != queueUID {
		t.Fatalf("当前授权 Meta 读未发现本 action: proof=%+v err=%v", proof.Value, err)
	}
	auditProof, err := runtime.ReadMetaAuthorized(ctx, session, metastore.Query{Kind: metastore.QueryAudit, AuditSequence: proof.Value.Action.AuditSequence})
	if err != nil || !auditProof.Value.Found || auditProof.Value.Audit == nil || auditProof.Value.Audit.Kind != meta.CmdCreateQueue || auditProof.Value.Audit.Context.Principal != session.Principal() {
		t.Fatalf("当前授权 Meta 审计与真实主体/命令不符: audit=%+v err=%v", auditProof.Value.Audit, err)
	}

	credentialRequest := &apiv1.CreateCredentialRequest{ClusterUid: string(options.ClusterUID), KeyId: "0123456789abcdef0123456789abcdef", Principal: "admin-rpc-created", Roles: []string{"admin-root"}, ActionId: "admin-rpc-credential-action", Reason: "验证一次性凭据签发"}
	credentialMessage, err := runtime.AdminRPC(ctx, session, apiv1.Admin_CreateCredential_FullMethodName, credentialRequest)
	if err != nil {
		t.Fatalf("typed Admin CreateCredential 未走通 Meta owner: %v", err)
	}
	credentialResponse, ok := credentialMessage.(*apiv1.CreateCredentialResponse)
	if !ok || credentialResponse.GetResult() == nil || credentialResponse.GetResult().GetCode() != apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_APPLIED || credentialResponse.GetApiKey() == "" || credentialResponse.GetKeyId() != credentialRequest.GetKeyId() {
		t.Fatalf("首次 CreateCredential 必须只在 APPLIED 返回原始 key: %#v", credentialMessage)
	}
	replayedMessage, err := runtime.AdminRPC(ctx, session, apiv1.Admin_CreateCredential_FullMethodName, credentialRequest)
	if err != nil {
		t.Fatalf("相同 action 重放必须有 typed 业务结果: %v", err)
	}
	replayed, ok := replayedMessage.(*apiv1.CreateCredentialResponse)
	if !ok || replayed.GetResult() == nil || replayed.GetResult().GetCode() != apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_ALREADY_APPLIED || replayed.GetApiKey() != "" {
		t.Fatalf("CreateCredential 重放不得再次返回原始 key: %#v", replayedMessage)
	}

	roleRequest := &apiv1.UpsertRoleRequest{ClusterUid: string(options.ClusterUID), RoleId: "admin-rpc-replay-role", ExpectedRevision: 0,
		Grants:   []*apiv1.RoleGrant{{Permission: apiv1.AdminPermission_ADMIN_PERMISSION_CLUSTER_INSPECT, ResourceKind: apiv1.AdminResourceKind_ADMIN_RESOURCE_KIND_CLUSTER}},
		ActionId: "admin-rpc-role-action", Reason: "验证角色幂等重放revision"}
	roleMessage, err := runtime.AdminRPC(ctx, session, apiv1.Admin_UpsertRole_FullMethodName, roleRequest)
	if err != nil {
		t.Fatalf("typed Admin UpsertRole: %v", err)
	}
	roleResponse, ok := roleMessage.(*apiv1.UpsertRoleResponse)
	if !ok || roleResponse.GetResult() == nil || roleResponse.GetResult().GetCode() != apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_APPLIED || roleResponse.GetResult().GetRevision() != 1 {
		t.Fatalf("首次 UpsertRole 应返回真实角色revision 1: %#v", roleMessage)
	}
	roleReplayMessage, err := runtime.AdminRPC(ctx, session, apiv1.Admin_UpsertRole_FullMethodName, roleRequest)
	if err != nil {
		t.Fatalf("UpsertRole 幂等重放: %v", err)
	}
	roleReplay, ok := roleReplayMessage.(*apiv1.UpsertRoleResponse)
	if !ok || roleReplay.GetResult() == nil || roleReplay.GetResult().GetCode() != apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_ALREADY_APPLIED || roleReplay.GetResult().GetRevision() != 1 {
		t.Fatalf("UpsertRole 重放必须从同一历史审计返回原revision 1: %#v", roleReplayMessage)
	}
}
