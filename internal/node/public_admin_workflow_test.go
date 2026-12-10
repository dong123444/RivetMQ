package node

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"github.com/dong123444/RivetMQ/internal/apicontract"
	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/queue"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// diagnoseEntryAdminFailure 只读采集 Admin 失败阶段信息，绝不重发原 Action。
func diagnoseEntryAdminFailure(t *testing.T, f *publicRuntimeFixture, session auth.Session, targetWire *apiv1.QueueTarget, actionID string, publicErr error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if f == nil || f.runtime == nil {
		t.Logf("Admin诊断 action=%s: runtime unavailable; publicCode=%v", actionID, status.Code(publicErr))
		return
	}
	sessionErr := f.runtime.authGate.Load().CheckSession(session)
	metaStatus := f.runtime.MetaStatus()
	metaFault := ""
	if metaStatus.Fault != nil {
		metaFault = string(metaStatus.Fault.Code)
	}
	target, targetErr := apicontract.NormalizeQueueTarget(targetWire)
	if targetErr != nil {
		t.Logf("Admin诊断 action=%s: sessionErr=%T metaEnabled=%t metaLeader=%t metaTerm=%d metaFault=%s targetErr=%v publicCode=%v", actionID, sessionErr, metaStatus.Enabled, metaStatus.Leader, metaStatus.Term, metaFault, targetErr, status.Code(publicErr))
		return
	}
	group := f.runtime.groupForQueuePart(target.QueueUID, target.PartitionUID)
	if group == nil || group.runner == nil {
		t.Logf("Admin诊断 action=%s queue=%s partition=%s: sessionErr=%T metaEnabled=%t metaLeader=%t metaTerm=%d metaFault=%s owner=missing publicCode=%v", actionID, target.QueueUID, target.PartitionUID, sessionErr, metaStatus.Enabled, metaStatus.Leader, metaStatus.Term, metaFault, status.Code(publicErr))
		return
	}
	ownerStatus := group.runner.Status()
	var receipt queue.AdminActionReceipt
	var found bool
	readErr := group.runner.Read(ctx, func(view queue.ReadView) error {
		receipt, found = view.AdminAction(queue.ActionID(actionID))
		return nil
	})
	if readErr != nil {
		t.Logf("Admin诊断 action=%s queue=%s partition=%s owner=%s: sessionErr=%T metaEnabled=%t metaLeader=%t metaTerm=%d metaFault=%s ownerEnabled=%t ownerLeader=%t ownerReady=%t ownerTerm=%d ownerCommit=%d ownerApplied=%d ownerFault=%s actionReadErr=%T publicCode=%v", actionID, target.QueueUID, target.PartitionUID, group.plan.scope.OwnerGroupUID, sessionErr, metaStatus.Enabled, metaStatus.Leader, metaStatus.Term, metaFault, ownerStatus.Enabled, ownerStatus.Leader, ownerStatus.Ready, ownerStatus.Term, ownerStatus.Commit, ownerStatus.Applied, ownerStatus.Fault, readErr, status.Code(publicErr))
		return
	}
	if !found {
		t.Logf("Admin诊断 action=%s queue=%s partition=%s owner=%s: sessionErr=%T metaEnabled=%t metaLeader=%t metaTerm=%d metaFault=%s ownerEnabled=%t ownerLeader=%t ownerReady=%t ownerTerm=%d ownerCommit=%d ownerApplied=%d ownerFault=%s actionFound=false publicCode=%v", actionID, target.QueueUID, target.PartitionUID, group.plan.scope.OwnerGroupUID, sessionErr, metaStatus.Enabled, metaStatus.Leader, metaStatus.Term, metaFault, ownerStatus.Enabled, ownerStatus.Leader, ownerStatus.Ready, ownerStatus.Term, ownerStatus.Commit, ownerStatus.Applied, ownerStatus.Fault, status.Code(publicErr))
		return
	}
	_, mapErr := apicontract.MapQueueResult(target, receipt.FirstResult)
	t.Logf("Admin诊断 action=%s queue=%s partition=%s owner=%s: sessionErr=%T metaEnabled=%t metaLeader=%t metaTerm=%d metaFault=%s ownerEnabled=%t ownerLeader=%t ownerReady=%t ownerTerm=%d ownerCommit=%d ownerApplied=%d ownerFault=%s actionFound=true actionSequence=%d actionCode=%s actionGeneration=%d actionMapErr=%v publicCode=%v; 未重发Action", actionID, target.QueueUID, target.PartitionUID, group.plan.scope.OwnerGroupUID, sessionErr, metaStatus.Enabled, metaStatus.Leader, metaStatus.Term, metaFault, ownerStatus.Enabled, ownerStatus.Leader, ownerStatus.Ready, ownerStatus.Term, ownerStatus.Commit, ownerStatus.Applied, ownerStatus.Fault, receipt.Sequence, receipt.FirstResult.Code, receipt.FirstResult.Generation, mapErr, status.Code(publicErr))
}

// 这些工作流测试使用真实 Runtime、TLS listeners、Meta/Data Raft owner 和存储；
// 单节点 dev fixture 只替代多节点 RF，不模拟 Admin 或队列 owner 的业务结果。
func TestPublicAdminRoleCredentialAndMetaWorkflow(t *testing.T) {
	f := newPublicRuntimeFixture(t)
	root := f.adminSession(t)
	cluster := string(f.options.ClusterUID)
	queueUID := "public-test-queue"
	grants := []*apiv1.RoleGrant{
		{Permission: apiv1.AdminPermission_ADMIN_PERMISSION_QUEUE_PUBLISH, ResourceKind: apiv1.AdminResourceKind_ADMIN_RESOURCE_KIND_QUEUE, ResourceUid: queueUID},
		{Permission: apiv1.AdminPermission_ADMIN_PERMISSION_QUEUE_CONSUME, ResourceKind: apiv1.AdminResourceKind_ADMIN_RESOURCE_KIND_QUEUE, ResourceUid: queueUID},
		{Permission: apiv1.AdminPermission_ADMIN_PERMISSION_QUEUE_INSPECT, ResourceKind: apiv1.AdminResourceKind_ADMIN_RESOURCE_KIND_QUEUE, ResourceUid: queueUID},
		{Permission: apiv1.AdminPermission_ADMIN_PERMISSION_QUEUE_REDRIVE, ResourceKind: apiv1.AdminResourceKind_ADMIN_RESOURCE_KIND_QUEUE, ResourceUid: queueUID},
		{Permission: apiv1.AdminPermission_ADMIN_PERMISSION_QUEUE_REDRIVE_FORCE, ResourceKind: apiv1.AdminResourceKind_ADMIN_RESOURCE_KIND_QUEUE, ResourceUid: queueUID},
		{Permission: apiv1.AdminPermission_ADMIN_PERMISSION_QUEUE_DISCARD, ResourceKind: apiv1.AdminResourceKind_ADMIN_RESOURCE_KIND_QUEUE, ResourceUid: queueUID},
		{Permission: apiv1.AdminPermission_ADMIN_PERMISSION_QUEUE_CONFIGURE, ResourceKind: apiv1.AdminResourceKind_ADMIN_RESOURCE_KIND_QUEUE, ResourceUid: queueUID},
		{Permission: apiv1.AdminPermission_ADMIN_PERMISSION_CLUSTER_INSPECT, ResourceKind: apiv1.AdminResourceKind_ADMIN_RESOURCE_KIND_CLUSTER},
		{Permission: apiv1.AdminPermission_ADMIN_PERMISSION_CLUSTER_CONFIGURE, ResourceKind: apiv1.AdminResourceKind_ADMIN_RESOURCE_KIND_CLUSTER},
		{Permission: apiv1.AdminPermission_ADMIN_PERMISSION_AUDIT_READ, ResourceKind: apiv1.AdminResourceKind_ADMIN_RESOURCE_KIND_CLUSTER},
		{Permission: apiv1.AdminPermission_ADMIN_PERMISSION_AUDIT_READ, ResourceKind: apiv1.AdminResourceKind_ADMIN_RESOURCE_KIND_QUEUE, ResourceUid: queueUID},
		{Permission: apiv1.AdminPermission_ADMIN_PERMISSION_CREDENTIAL_MANAGE, ResourceKind: apiv1.AdminResourceKind_ADMIN_RESOURCE_KIND_CLUSTER},
	}
	upsert := &apiv1.UpsertRoleRequest{ClusterUid: cluster, RoleId: "public-test-inspector", ExpectedRevision: 1, Grants: grants, ActionId: "workflow-root-role-v2", Reason: "开放受控的工作流验收权限"}
	roleMessage, err := f.runtime.AdminRPC(f.ctx, root, apiv1.Admin_UpsertRole_FullMethodName, upsert)
	if err != nil || roleMessage.(*apiv1.UpsertRoleResponse).GetResult().GetCode() != apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_APPLIED {
		t.Fatalf("扩展测试主体角色失败: response=%+v err=%v", roleMessage, err)
	}
	roleResult := roleMessage.(*apiv1.UpsertRoleResponse).GetResult()
	if roleResult.GetAuditSequence() == 0 || roleResult.GetRevision() != 2 {
		t.Fatalf("角色更新缺少实际审计位置或 revision: %+v", roleResult)
	}
	enforcement := readWorkflowStatus(t, &f, cluster, upsert.GetActionId())
	if enforcement.GetOutcome() != apiv1.QueryOutcome_QUERY_OUTCOME_OK || enforcement.GetStatus() == nil || enforcement.GetStatus().GetRevision() == 0 || enforcement.GetStatus().GetAppliedIndex() == 0 || enforcement.GetPage() == nil {
		t.Fatalf("角色更新 workflow 未返回权威分页状态: %+v", enforcement)
	}
	for enforcement.GetStatus().GetCode() != apiv1.AdminWorkflowCode_ADMIN_WORKFLOW_CODE_ENFORCED {
		select {
		case <-f.ctx.Done():
			t.Fatalf("新角色 grants 尚未真实安装: %+v", enforcement.GetStatus())
		case <-time.After(10 * time.Millisecond):
		}
		enforcement = readWorkflowStatus(t, &f, cluster, upsert.GetActionId())
		if enforcement.GetOutcome() != apiv1.QueryOutcome_QUERY_OUTCOME_OK || enforcement.GetStatus() == nil {
			t.Fatalf("角色 grants 安装状态无效: %+v", enforcement)
		}
	}

	metaActionMessage, err := f.runtime.AdminRPC(f.ctx, f.adminSession(t), apiv1.Admin_GetMetaAction_FullMethodName,
		&apiv1.GetMetaActionRequest{ClusterUid: cluster, ActionId: upsert.GetActionId(), Consistency: apiv1.Consistency_CONSISTENCY_LINEARIZABLE})
	if err != nil {
		t.Fatalf("读取 Meta action 失败: %v", err)
	}
	metaAction := metaActionMessage.(*apiv1.GetMetaActionResponse)
	if metaAction.GetOutcome() != apiv1.QueryOutcome_QUERY_OUTCOME_OK || metaAction.GetResult() == nil || metaAction.GetResult().GetCode() != apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_APPLIED {
		t.Fatalf("Meta action 查询没有返回已提交结果: %+v", metaAction)
	}
	metaAuditMessage, err := f.runtime.AdminRPC(f.ctx, f.adminSession(t), apiv1.Admin_GetMetaAudit_FullMethodName,
		&apiv1.GetMetaAuditRequest{ClusterUid: cluster, AuditSequence: roleResult.GetAuditSequence(), Consistency: apiv1.Consistency_CONSISTENCY_LINEARIZABLE})
	if err != nil {
		t.Fatalf("读取 Meta audit 失败: %v", err)
	}
	metaAudit := metaAuditMessage.(*apiv1.GetMetaAuditResponse).GetAudit()
	if metaAudit == nil || metaAudit.GetActionId() != upsert.GetActionId() || metaAudit.GetPrincipal() != root.Principal() || metaAudit.GetReason() != upsert.GetReason() || metaAudit.GetOperation() != string(meta.CmdUpsertRole) {
		t.Fatalf("Meta audit 没有保留当前主体、原因和操作: %+v", metaAudit)
	}

	readonly := &apiv1.UpsertRoleRequest{ClusterUid: cluster, RoleId: "public-test-readonly", ExpectedRevision: 0,
		Grants:   []*apiv1.RoleGrant{{Permission: apiv1.AdminPermission_ADMIN_PERMISSION_CLUSTER_INSPECT, ResourceKind: apiv1.AdminResourceKind_ADMIN_RESOURCE_KIND_CLUSTER}},
		ActionId: "workflow-readonly-role", Reason: "创建只读测试角色"}
	readonlyMessage, err := f.runtime.AdminRPC(f.ctx, f.adminSession(t), apiv1.Admin_UpsertRole_FullMethodName, readonly)
	if err != nil || readonlyMessage.(*apiv1.UpsertRoleResponse).GetResult().GetCode() != apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_APPLIED {
		t.Fatalf("创建只读角色失败: response=%+v err=%v", readonlyMessage, err)
	}
	create := &apiv1.CreateCredentialRequest{ClusterUid: cluster, KeyId: "11111111111111111111111111111111", Principal: "workflow-revoked-principal", Roles: []string{"public-test-inspector"}, ActionId: "workflow-create-credential", Reason: "建立权限撤销测试凭据"}
	createdMessage, err := f.runtime.AdminRPC(f.ctx, f.adminSession(t), apiv1.Admin_CreateCredential_FullMethodName, create)
	if err != nil {
		t.Fatalf("创建工作流凭据失败: %v", err)
	}
	created := createdMessage.(*apiv1.CreateCredentialResponse)
	if created.GetResult().GetCode() != apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_APPLIED || created.GetApiKey() == "" {
		t.Fatalf("首次签发凭据没有返回一次性 key: %+v", created)
	}
	childKey := created.GetApiKey()
	for {
		message, readErr := f.runtime.AdminRPC(f.ctx, f.adminSession(t), apiv1.Admin_GetEnforcementStatus_FullMethodName,
			&apiv1.GetEnforcementStatusRequest{ClusterUid: cluster, ActionId: create.GetActionId(), Consistency: apiv1.Consistency_CONSISTENCY_LINEARIZABLE, Limit: 32})
		if readErr == nil {
			response := message.(*apiv1.GetEnforcementStatusResponse)
			if response.GetOutcome() == apiv1.QueryOutcome_QUERY_OUTCOME_OK && response.GetStatus() != nil && response.GetStatus().GetCode() == apiv1.AdminWorkflowCode_ADMIN_WORKFLOW_CODE_ENFORCED {
				break
			}
		}
		select {
		case <-f.ctx.Done():
			t.Fatalf("新凭据创建 APPLIED 但 authority 尚未真实安装: %v", readErr)
		case <-time.After(10 * time.Millisecond):
		}
	}
	childSession, err := f.runtime.AuthenticateAPIKey(childKey)
	if err != nil || childSession.Principal() != create.GetPrincipal() {
		t.Fatalf("新凭据未认证为指定主体: principal=%q err=%v", childSession.Principal(), err)
	}
	replace := &apiv1.ReplaceCredentialRolesRequest{ClusterUid: cluster, KeyId: create.GetKeyId(), ExpectedRevision: 1, Roles: []string{"public-test-readonly"}, ActionId: "workflow-replace-credential-roles", Reason: "撤去凭据管理和历史读取权限"}
	replacedMessage, err := f.runtime.AdminRPC(f.ctx, f.adminSession(t), apiv1.Admin_ReplaceCredentialRoles_FullMethodName, replace)
	if err != nil || replacedMessage.(*apiv1.ReplaceCredentialRolesResponse).GetResult().GetCode() != apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_APPLIED {
		t.Fatalf("替换凭据角色失败: response=%+v err=%v", replacedMessage, err)
	}
	queryEnforcement := func(actionID string) {
		t.Helper()
		for {
			message, readErr := f.runtime.AdminRPC(f.ctx, f.adminSession(t), apiv1.Admin_GetEnforcementStatus_FullMethodName,
				&apiv1.GetEnforcementStatusRequest{ClusterUid: cluster, ActionId: actionID, Consistency: apiv1.Consistency_CONSISTENCY_LINEARIZABLE, Limit: 32})
			if readErr == nil {
				response := message.(*apiv1.GetEnforcementStatusResponse)
				if response.GetOutcome() == apiv1.QueryOutcome_QUERY_OUTCOME_OK && response.GetStatus() != nil && response.GetStatus().GetActionId() == actionID && response.GetStatus().GetAppliedIndex() != 0 && response.GetStatus().GetCode() == apiv1.AdminWorkflowCode_ADMIN_WORKFLOW_CODE_ENFORCED {
					return
				}
			}
			select {
			case <-f.ctx.Done():
				t.Fatalf("凭据工作流 %s 尚未真实 Enforcement: err=%v", actionID, readErr)
			case <-time.After(10 * time.Millisecond):
			}
		}
	}
	queryEnforcement(replace.GetActionId())
	childSession, err = f.runtime.AuthenticateAPIKey(childKey)
	if err != nil {
		t.Fatalf("角色替换后的凭据应继续认证，以验证其当前授权范围: %v", err)
	}
	for _, denied := range []struct {
		method  string
		request proto.Message
	}{
		{apiv1.Admin_GetMetaAction_FullMethodName, &apiv1.GetMetaActionRequest{ClusterUid: cluster, ActionId: upsert.GetActionId(), Consistency: apiv1.Consistency_CONSISTENCY_LINEARIZABLE}},
		{apiv1.Admin_CreateCredential_FullMethodName, create},
	} {
		if _, deniedErr := f.runtime.AdminRPC(f.ctx, childSession, denied.method, denied.request); status.Code(deniedErr) != codes.PermissionDenied {
			t.Fatalf("撤权后的主体不应读取历史或重放凭据 secret: method=%s err=%v", denied.method, deniedErr)
		}
	}
	revoke := &apiv1.CredentialAdminRequest{ClusterUid: cluster, KeyId: create.GetKeyId(), ExpectedRevision: 2, ActionId: "workflow-revoke-credential", Reason: "撤销测试凭据"}
	revokedMessage, err := f.runtime.AdminRPC(f.ctx, f.adminSession(t), apiv1.Admin_RevokeCredential_FullMethodName, revoke)
	if err != nil || revokedMessage.(*apiv1.CredentialAdminResponse).GetResult().GetCode() != apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_APPLIED {
		t.Fatalf("撤销凭据失败: response=%+v err=%v", revokedMessage, err)
	}
	queryEnforcement(revoke.GetActionId())
	if _, err := f.runtime.AuthenticateAPIKey(childKey); err == nil {
		t.Fatal("撤销后的凭据仍可认证")
	}
}

func TestPublicAdminQueuePolicyAndDLQActionWorkflow(t *testing.T) {
	f := newPublicRuntimeFixture(t)
	target := createPublicTestQueue(t, f)
	admin := f.adminSession(t)
	cluster := string(f.options.ClusterUID)
	roleUpdate := &apiv1.UpsertRoleRequest{ClusterUid: cluster, RoleId: "public-test-inspector", ExpectedRevision: 1, ActionId: "workflow-dlq-role-v2", Reason: "启用限定队列的 DLQ 验收权限", Grants: []*apiv1.RoleGrant{
		{Permission: apiv1.AdminPermission_ADMIN_PERMISSION_CLUSTER_INSPECT, ResourceKind: apiv1.AdminResourceKind_ADMIN_RESOURCE_KIND_CLUSTER},
		{Permission: apiv1.AdminPermission_ADMIN_PERMISSION_CLUSTER_CONFIGURE, ResourceKind: apiv1.AdminResourceKind_ADMIN_RESOURCE_KIND_CLUSTER},
		{Permission: apiv1.AdminPermission_ADMIN_PERMISSION_CREDENTIAL_MANAGE, ResourceKind: apiv1.AdminResourceKind_ADMIN_RESOURCE_KIND_CLUSTER},
		{Permission: apiv1.AdminPermission_ADMIN_PERMISSION_QUEUE_CONFIGURE, ResourceKind: apiv1.AdminResourceKind_ADMIN_RESOURCE_KIND_QUEUE, ResourceUid: target.GetQueueUid()},
		{Permission: apiv1.AdminPermission_ADMIN_PERMISSION_QUEUE_INSPECT, ResourceKind: apiv1.AdminResourceKind_ADMIN_RESOURCE_KIND_QUEUE, ResourceUid: target.GetQueueUid()},
		{Permission: apiv1.AdminPermission_ADMIN_PERMISSION_QUEUE_PUBLISH, ResourceKind: apiv1.AdminResourceKind_ADMIN_RESOURCE_KIND_QUEUE, ResourceUid: target.GetQueueUid()},
		{Permission: apiv1.AdminPermission_ADMIN_PERMISSION_QUEUE_CONSUME, ResourceKind: apiv1.AdminResourceKind_ADMIN_RESOURCE_KIND_QUEUE, ResourceUid: target.GetQueueUid()},
		{Permission: apiv1.AdminPermission_ADMIN_PERMISSION_QUEUE_REDRIVE, ResourceKind: apiv1.AdminResourceKind_ADMIN_RESOURCE_KIND_QUEUE, ResourceUid: target.GetQueueUid()},
		{Permission: apiv1.AdminPermission_ADMIN_PERMISSION_QUEUE_REDRIVE_FORCE, ResourceKind: apiv1.AdminResourceKind_ADMIN_RESOURCE_KIND_QUEUE, ResourceUid: target.GetQueueUid()},
		{Permission: apiv1.AdminPermission_ADMIN_PERMISSION_QUEUE_DISCARD, ResourceKind: apiv1.AdminResourceKind_ADMIN_RESOURCE_KIND_QUEUE, ResourceUid: target.GetQueueUid()},
		{Permission: apiv1.AdminPermission_ADMIN_PERMISSION_AUDIT_READ, ResourceKind: apiv1.AdminResourceKind_ADMIN_RESOURCE_KIND_QUEUE, ResourceUid: target.GetQueueUid()},
	}}
	roleMessage, roleErr := f.runtime.AdminRPC(f.ctx, admin, apiv1.Admin_UpsertRole_FullMethodName, roleUpdate)
	if roleErr != nil || roleMessage.(*apiv1.UpsertRoleResponse).GetResult().GetCode() != apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_APPLIED {
		t.Fatalf("安装 DLQ workflow 所需精确权限失败: response=%+v err=%v", roleMessage, roleErr)
	}
	for {
		message, readErr := f.runtime.AdminRPC(f.ctx, f.adminSession(t), apiv1.Admin_GetEnforcementStatus_FullMethodName,
			&apiv1.GetEnforcementStatusRequest{ClusterUid: cluster, ActionId: roleUpdate.GetActionId(), Consistency: apiv1.Consistency_CONSISTENCY_LINEARIZABLE, Limit: 32})
		if readErr == nil {
			status := message.(*apiv1.GetEnforcementStatusResponse)
			if status.GetOutcome() == apiv1.QueryOutcome_QUERY_OUTCOME_OK && status.GetStatus() != nil && status.GetStatus().GetCode() == apiv1.AdminWorkflowCode_ADMIN_WORKFLOW_CODE_ENFORCED {
				break
			}
		}
		select {
		case <-f.ctx.Done():
			t.Fatalf("DLQ workflow grants 未经真实 owner enforcement 安装: %v", readErr)
		case <-time.After(10 * time.Millisecond):
		}
	}
	definitionRevision := func() uint64 {
		t.Helper()
		proof, readErr := f.runtime.ReadMeta(f.ctx, metastore.Query{Kind: metastore.QueryQueueTopology, QueueUID: queue.QueueUID(target.GetQueueUid())})
		if readErr != nil || !proof.Value.Found || proof.Value.Topology == nil {
			t.Fatalf("读取队列当前定义 revision 失败: found=%v err=%v", proof.Value.Found, readErr)
		}
		return proof.Value.Topology.Definition.Revision
	}
	policy := func(version uint64, cooldown time.Duration) *apiv1.TaskPolicy {
		base := queue.DefaultTaskPolicy(version)
		return &apiv1.TaskPolicy{MaxDeliveryAttempts: base.MaxDeliveryAttempts, LeaseDurationNanos: uint64(base.LeaseDuration), RetryAlgorithm: base.RetryAlgorithm,
			RetryBaseDelayNanos: uint64(base.RetryBaseDelay), RetryMultiplier: base.RetryMultiplier, RetryMaxDelayNanos: uint64(base.RetryMaxDelay),
			TerminalResultRetentionNanos: uint64(base.TerminalResultRetention), RedriveCooldownNanos: uint64(cooldown), MaxMessageBytes: base.MaxMessageBytes, PolicyVersion: version}
	}
	update := func(version uint64, cooldown time.Duration, action string) *apiv1.UpdateQueuePolicyResponse {
		t.Helper()
		expectedRevision := definitionRevision()
		message, err := f.runtime.AdminRPC(f.ctx, f.adminSession(t), apiv1.Admin_UpdateQueuePolicy_FullMethodName,
			&apiv1.UpdateQueuePolicyRequest{ClusterUid: cluster, QueueUid: target.GetQueueUid(), ExpectedRevision: expectedRevision, Policy: policy(version, cooldown), ActionId: action, Reason: "验证队列策略 rollout"})
		if err != nil {
			t.Fatalf("UpdateQueuePolicy v%d 失败: %v", version, err)
		}
		response := message.(*apiv1.UpdateQueuePolicyResponse)
		if response.GetResult().GetCode() != apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_APPLIED || response.GetRollout() == nil {
			t.Fatalf("策略更新没有返回已提交 rollout: %+v", response)
		}
		return response
	}
	waitPolicyVersion := func(version, expectedDefinitionRevision uint64) {
		t.Helper()
		action := fmt.Sprintf("workflow-policy-v%d", version)
		for {
			message, readErr := f.runtime.AdminRPC(f.ctx, f.adminSession(t), apiv1.Admin_GetPolicyRolloutStatus_FullMethodName,
				&apiv1.GetPolicyRolloutStatusRequest{ClusterUid: cluster, QueueUid: target.GetQueueUid(), ActionId: action, Consistency: apiv1.Consistency_CONSISTENCY_LINEARIZABLE, Limit: 32})
			if readErr != nil && status.Code(readErr) != codes.ResourceExhausted {
				t.Fatalf("读取 policy v%d rollout 失败: %v", version, readErr)
			}
			// 权限证明的有限并发允许明确容量拒绝；只读轮询仍受原ctx和间隔约束。
			if readErr == nil {
				rollout := message.(*apiv1.GetPolicyRolloutStatusResponse)
				if rollout.GetOutcome() == apiv1.QueryOutcome_QUERY_OUTCOME_OK && rollout.GetStatus() != nil && rollout.GetDefinitionRevision() == expectedDefinitionRevision && rollout.GetStatus().GetCode() == apiv1.AdminWorkflowCode_ADMIN_WORKFLOW_CODE_CONVERGED {
					return
				}
			}
			select {
			case <-f.ctx.Done():
				t.Fatalf("Data owner 未安装 policy v%d: %v", version, f.ctx.Err())
			case <-time.After(10 * time.Millisecond):
			}
		}
	}
	rolloutAction := "workflow-policy-v2"
	updated := update(2, 0, rolloutAction)
	updatedDefinitionRevision := updated.GetResult().GetRevision()
	waitPolicyVersion(2, updatedDefinitionRevision)
	rolloutMessage, err := f.runtime.AdminRPC(f.ctx, f.adminSession(t), apiv1.Admin_GetPolicyRolloutStatus_FullMethodName,
		&apiv1.GetPolicyRolloutStatusRequest{ClusterUid: cluster, QueueUid: target.GetQueueUid(), ActionId: rolloutAction, Consistency: apiv1.Consistency_CONSISTENCY_LINEARIZABLE, Limit: 32})
	if err != nil {
		t.Fatalf("读取 QueuePolicy rollout 失败: %v", err)
	}
	rollout := rolloutMessage.(*apiv1.GetPolicyRolloutStatusResponse)
	if rollout.GetOutcome() != apiv1.QueryOutcome_QUERY_OUTCOME_OK || rollout.GetStatus() == nil || rollout.GetStatus().GetRevision() == 0 || rollout.GetCommitPosition().GetIndex() == 0 || rollout.GetDefinitionRevision() != updatedDefinitionRevision {
		t.Fatalf("策略 rollout 查询缺少一致的 revision/commit 证据: %+v", rollout)
	}

	client, _, clientCtx := f.clientClient(t)
	ackAvailable := func(messageID string) {
		t.Helper()
		claimed, claimErr := client.Claim(clientCtx, &apiv1.ClaimRequest{Target: proto.Clone(&target).(*apiv1.QueueTarget), MaxMessages: 1, MaxResponseBytes: 1 << 20})
		if claimErr != nil || len(claimed.GetDeliveries()) != 1 || claimed.GetDeliveries()[0].GetEnvelope().GetMessageId() != messageID {
			t.Fatalf("整理已 redrive 的可用任务 %s 失败: response=%+v err=%v", messageID, claimed, claimErr)
		}
		delivery := claimed.GetDeliveries()[0]
		acked, ackErr := client.ACK(clientCtx, &apiv1.ACKRequest{Target: proto.Clone(&target).(*apiv1.QueueTarget), EntryId: delivery.GetEntryId(), Generation: delivery.GetGeneration(), RawToken: delivery.GetRawToken()})
		if ackErr != nil || acked.GetResult().GetCode() != apiv1.ResultCode_RESULT_CODE_APPLIED {
			t.Fatalf("ACK redrive 后任务失败: response=%+v err=%v", acked, ackErr)
		}
	}
	publishToDLQ := func(id string) *apiv1.Delivery {
		t.Helper()
		_, publishErr := client.Publish(clientCtx, &apiv1.PublishRequest{Target: proto.Clone(&target).(*apiv1.QueueTarget), Envelope: &apiv1.MessageEnvelope{MessageId: id, Body: []byte("admin-workflow-" + id), ProducedAt: time.Now().UTC().Format(time.RFC3339Nano)}})
		if publishErr != nil {
			t.Fatalf("准备 DLQ 消息 %s 失败: %v", id, publishErr)
		}
		claimed, claimErr := client.Claim(clientCtx, &apiv1.ClaimRequest{Target: proto.Clone(&target).(*apiv1.QueueTarget), MaxMessages: 1, MaxResponseBytes: 1 << 20})
		if claimErr != nil || len(claimed.GetDeliveries()) != 1 || claimed.GetDeliveries()[0].GetEnvelope().GetMessageId() != id {
			t.Fatalf("Claim DLQ 消息 %s 失败: response=%+v err=%v", id, claimed, claimErr)
		}
		delivery := claimed.GetDeliveries()[0]
		nacked, nackErr := client.NACK(clientCtx, &apiv1.NACKRequest{Target: proto.Clone(&target).(*apiv1.QueueTarget), EntryId: delivery.GetEntryId(), Generation: delivery.GetGeneration(), RawToken: delivery.GetRawToken(), ExpectedRevision: delivery.GetLeaseRevision(), Disposition: apiv1.Disposition_DISPOSITION_PERMANENT, Reason: "测试永久失败进入 DLQ"})
		if nackErr != nil || nacked.GetResult().GetCode() != apiv1.ResultCode_RESULT_CODE_APPLIED || delivery.GetGeneration() != 0 {
			t.Fatalf("永久 NACK 未以真实 generation=0 进入 DLQ: response=%+v err=%v", nacked, nackErr)
		}
		return delivery
	}
	waitEligible := func(delivery *apiv1.Delivery) {
		t.Helper()
		group := f.runtime.groupForQueuePart(queue.QueueUID(target.GetQueueUid()), queue.PartitionUID(target.GetPartitionUid()))
		if group == nil {
			t.Fatalf("查找测试分区 owner 失败: queue=%s partition=%s", target.GetQueueUid(), target.GetPartitionUid())
		}
		entry := queue.EntryID{PartitionUID: queue.PartitionUID(delivery.GetEntryId().GetPartitionUid()), Position: queue.Position{Index: delivery.GetEntryId().GetPosition().GetIndex(), Ordinal: delivery.GetEntryId().GetPosition().GetOrdinal()}}
		for {
			eligible := false
			readErr := group.runner.Read(f.ctx, func(view queue.ReadView) error {
				task, ok := view.Task(entry)
				eligible = ok && task.RedriveEligible && task.State == queue.StateDLQ
				return nil
			})
			if readErr != nil {
				t.Fatalf("测试 readiness 读取失败: %v", readErr)
			}
			if eligible {
				return
			}
			select {
			case <-f.ctx.Done():
				t.Fatalf("owner 未确认普通 Redrive eligible: %v", f.ctx.Err())
			case <-time.After(10 * time.Millisecond):
			}
		}
	}
	callEntry := func(method, action, reason string, delivery *apiv1.Delivery) *apiv1.AdminOperationResult {
		t.Helper()
		session := f.adminSession(t)
		requestTarget := proto.Clone(&target).(*apiv1.QueueTarget)
		message, callErr := f.runtime.AdminRPC(f.ctx, session, method, &apiv1.EntryAdminRequest{Target: requestTarget, EntryId: delivery.GetEntryId(), ExpectedGeneration: delivery.GetGeneration(), ExpectedLifecycleEpoch: target.GetPlacementEpoch(), ActionId: action, Reason: reason})
		if callErr != nil {
			diagnoseEntryAdminFailure(t, &f, session, requestTarget, action, callErr)
			t.Fatalf("Admin entry action %s 失败: %v", method, callErr)
		}
		return message.(*apiv1.EntryAdminResponse).GetResult()
	}
	first := publishToDLQ("workflow-ordinary-redrive")
	waitEligible(first)
	ordinary := callEntry(apiv1.Admin_Redrive_FullMethodName, "workflow-redrive", "普通 eligible redrive", first)
	if ordinary.GetCode() != apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_APPLIED || ordinary.GetAuditSequence() == 0 {
		t.Fatalf("普通 eligible Redrive 未生成可审计 APPLIED: %+v", ordinary)
	}
	replay := callEntry(apiv1.Admin_Redrive_FullMethodName, "workflow-redrive", "普通 eligible redrive", first)
	if replay.GetCode() != apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_ALREADY_APPLIED || replay.GetAuditSequence() != ordinary.GetAuditSequence() {
		t.Fatalf("Redrive action 重放未返回同一幂等结果: first=%+v replay=%+v", ordinary, replay)
	}
	taskMessage, err := f.runtime.AdminRPC(f.ctx, f.adminSession(t), apiv1.Admin_GetTask_FullMethodName,
		&apiv1.GetTaskRequest{Target: proto.Clone(&target).(*apiv1.QueueTarget), EntryId: first.GetEntryId(), Consistency: apiv1.Consistency_CONSISTENCY_LINEARIZABLE})
	if err != nil {
		t.Fatalf("Redrive 后读取 Task 失败: %v", err)
	}
	redriven := taskMessage.(*apiv1.GetTaskResponse).GetTask()
	if redriven == nil || redriven.GetGeneration() != 1 || redriven.GetState() != apiv1.TaskState_TASK_STATE_AVAILABLE {
		t.Fatalf("Redrive 未推进 generation 并恢复 Available: %+v", redriven)
	}
	stale := callEntry(apiv1.Admin_ForceRedrive_FullMethodName, "workflow-stale-force", "旧 generation 强制重放", first)
	if stale.GetCode() != apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_REJECTED {
		t.Fatalf("旧 generation 的 ForceRedrive 必须被 fence 拒绝: %+v", stale)
	}
	ackAvailable("workflow-ordinary-redrive")

	// 长 cooldown 用于证明 ForceRedrive 和 Discard 的管理员语义不依赖普通 eligible 状态。
	update(3, time.Hour, "workflow-policy-v3")
	thirdDefinitionRevision := definitionRevision()
	waitPolicyVersion(3, thirdDefinitionRevision)
	forcedEntry := publishToDLQ("workflow-force-redrive")
	forced := callEntry(apiv1.Admin_ForceRedrive_FullMethodName, "workflow-force-redrive-action", "绕过冷却强制 redrive", forcedEntry)
	if forced.GetCode() != apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_APPLIED || forced.GetAuditSequence() == 0 {
		t.Fatalf("ForceRedrive 对尚未 eligible 的 DLQ 任务未应用: %+v", forced)
	}
	ackAvailable("workflow-force-redrive")
	discardEntry := publishToDLQ("workflow-discard")
	discarded := callEntry(apiv1.Admin_Discard_FullMethodName, "workflow-discard-action", "管理员丢弃 DLQ 任务", discardEntry)
	if discarded.GetCode() != apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_APPLIED || discarded.GetAuditSequence() == 0 {
		t.Fatalf("Discard 对尚未 eligible 的 DLQ 任务未应用: %+v", discarded)
	}
	for _, item := range []struct {
		action    string
		result    *apiv1.AdminOperationResult
		delivery  *apiv1.Delivery
		reason    string
		operation string
	}{
		{"workflow-redrive", ordinary, first, "普通 eligible redrive", string(queue.CmdRedrive)},
		{"workflow-force-redrive-action", forced, forcedEntry, "绕过冷却强制 redrive", string(queue.CmdForceRedrive)},
		{"workflow-discard-action", discarded, discardEntry, "管理员丢弃 DLQ 任务", string(queue.CmdDiscard)},
	} {
		actionMessage, actionErr := f.runtime.AdminRPC(f.ctx, f.adminSession(t), apiv1.Admin_GetAdminAction_FullMethodName,
			&apiv1.GetAdminActionRequest{Target: proto.Clone(&target).(*apiv1.QueueTarget), ActionId: item.action, Consistency: apiv1.Consistency_CONSISTENCY_LINEARIZABLE})
		if actionErr != nil {
			t.Fatalf("读取 Data owner action %s 失败: %v", item.action, actionErr)
		}
		action := actionMessage.(*apiv1.GetAdminActionResponse).GetAction()
		if action == nil || action.GetAuditSequence() != item.result.GetAuditSequence() || action.GetFirstResult().GetActionId() != item.action {
			t.Fatalf("action 查询与已提交结果不匹配: action=%+v result=%+v", action, item.result)
		}
		auditMessage, auditErr := f.runtime.AdminRPC(f.ctx, f.adminSession(t), apiv1.Admin_ListAudit_FullMethodName,
			&apiv1.ListAuditRequest{Target: proto.Clone(&target).(*apiv1.QueueTarget), Consistency: apiv1.Consistency_CONSISTENCY_LINEARIZABLE, AfterSequence: item.result.GetAuditSequence() - 1, Limit: 16})
		if auditErr != nil {
			t.Fatalf("读取 Data audit %s 失败: %v", item.action, auditErr)
		}
		found := false
		for _, audit := range auditMessage.(*apiv1.ListAuditResponse).GetItems() {
			if audit.GetSequence() == item.result.GetAuditSequence() {
				position := audit.GetAuditId().GetPosition()
				found = audit.GetPrincipal() == admin.Principal() && audit.GetReason() == item.reason && audit.GetOperation() == item.operation &&
					position != nil && position.GetIndex() == item.result.GetAppliedPosition().GetIndex() &&
					proto.Equal(audit.GetEntryId(), item.delivery.GetEntryId())
			}
		}
		if !found {
			t.Fatalf("审计缺少真实主体、原因、操作或位置: action=%s response=%+v", item.action, auditMessage)
		}
	}

	// 现有 fixture 主体具有完整授权；另外用撤去 audit.read 的只读主体验证历史查询不泄露。
	readonly := &apiv1.UpsertRoleRequest{ClusterUid: cluster, RoleId: "workflow-no-audit", ExpectedRevision: 0,
		Grants:   []*apiv1.RoleGrant{{Permission: apiv1.AdminPermission_ADMIN_PERMISSION_CLUSTER_INSPECT, ResourceKind: apiv1.AdminResourceKind_ADMIN_RESOURCE_KIND_CLUSTER}},
		ActionId: "workflow-no-audit-role", Reason: "建立无审计权限角色"}
	if _, err := f.runtime.AdminRPC(f.ctx, f.adminSession(t), apiv1.Admin_UpsertRole_FullMethodName, readonly); err != nil {
		t.Fatalf("建立最小只读角色失败: %v", err)
	}
	waitWorkflowEnforced(t, &f, cluster, readonly.GetActionId())
	keyMessage, err := f.runtime.AdminRPC(f.ctx, f.adminSession(t), apiv1.Admin_CreateCredential_FullMethodName,
		&apiv1.CreateCredentialRequest{ClusterUid: cluster, KeyId: "22222222222222222222222222222222", Principal: "workflow-no-audit", Roles: []string{readonly.GetRoleId()}, ActionId: "workflow-no-audit-key", Reason: "建立无审计权限凭据"})
	if err != nil {
		t.Fatalf("建立无审计权限凭据失败: %v", err)
	}
	waitWorkflowEnforced(t, &f, cluster, "workflow-no-audit-key")
	key := keyMessage.(*apiv1.CreateCredentialResponse).GetApiKey()
	limited, err := f.runtime.AuthenticateAPIKey(key)
	if err != nil {
		t.Fatalf("无审计权限凭据无法认证: %v", err)
	}
	if _, deniedErr := f.runtime.AdminRPC(f.ctx, limited, apiv1.Admin_GetAdminAction_FullMethodName,
		&apiv1.GetAdminActionRequest{Target: proto.Clone(&target).(*apiv1.QueueTarget), ActionId: "workflow-redrive", Consistency: apiv1.Consistency_CONSISTENCY_LINEARIZABLE}); status.Code(deniedErr) != codes.PermissionDenied {
		t.Fatalf("无 audit.read 权限的主体不应读取 action history: err=%v", deniedErr)
	}
}

func waitWorkflowEnforced(t *testing.T, f *publicRuntimeFixture, cluster, actionID string) {
	t.Helper()
	for {
		response := readWorkflowStatus(t, f, cluster, actionID)
		if response.GetOutcome() == apiv1.QueryOutcome_QUERY_OUTCOME_OK && response.GetStatus() != nil && response.GetStatus().GetActionId() == actionID && response.GetStatus().GetAppliedIndex() != 0 && response.GetStatus().GetCode() == apiv1.AdminWorkflowCode_ADMIN_WORKFLOW_CODE_ENFORCED {
			return
		}
		select {
		case <-f.ctx.Done():
			t.Fatalf("等待 action %s 的权限实际安装超时: %v", actionID, f.ctx.Err())
		case <-time.After(10 * time.Millisecond):
		}
	}
}

// readWorkflowStatus 只在认证快照切换造成的瞬时认证失败时重试只读 workflow 查询。
func readWorkflowStatus(t *testing.T, f *publicRuntimeFixture, cluster, actionID string) *apiv1.GetEnforcementStatusResponse {
	t.Helper()
	request := &apiv1.GetEnforcementStatusRequest{ClusterUid: cluster, ActionId: actionID, Consistency: apiv1.Consistency_CONSISTENCY_LINEARIZABLE, Limit: 32}
	for {
		session, authErr := f.runtime.AuthenticateAPIKey(f.apiKey)
		if authErr != nil {
			if errors.Is(authErr, auth.ErrUnauthenticated) || errors.Is(authErr, auth.ErrAuthorityUnavailable) {
				select {
				case <-f.ctx.Done():
					t.Fatalf("认证以读取 action %s 的 Enforcement 状态超时: %v", actionID, f.ctx.Err())
				case <-time.After(10 * time.Millisecond):
				}
				continue
			}
			t.Fatalf("认证以读取 action %s 的 Enforcement 状态失败: %v", actionID, authErr)
		}
		message, err := f.runtime.AdminRPC(f.ctx, session, apiv1.Admin_GetEnforcementStatus_FullMethodName, request)
		if err == nil {
			return message.(*apiv1.GetEnforcementStatusResponse)
		}
		if status.Code(err) != codes.Unauthenticated {
			t.Fatalf("读取 action %s 的 Enforcement 状态失败: %v", actionID, err)
		}
		select {
		case <-f.ctx.Done():
			t.Fatalf("认证快照切换期间读取 action %s 的 Enforcement 状态超时: %v", actionID, f.ctx.Err())
		case <-time.After(10 * time.Millisecond):
		}
	}
}

// 验证写权限之外，读历史和 workflow 也必须经过当前身份的显式授权。
func TestPublicAdminWorkflowQueriesRequireCurrentAuditPermission(t *testing.T) {
	f := newPublicRuntimeFixture(t)
	_ = createPublicTestQueue(t, f)
	role := &apiv1.UpsertRoleRequest{ClusterUid: string(f.options.ClusterUID), RoleId: "public-test-inspector", ExpectedRevision: 1,
		Grants: []*apiv1.RoleGrant{{Permission: apiv1.AdminPermission_ADMIN_PERMISSION_CLUSTER_INSPECT, ResourceKind: apiv1.AdminResourceKind_ADMIN_RESOURCE_KIND_CLUSTER},
			{Permission: apiv1.AdminPermission_ADMIN_PERMISSION_CLUSTER_CONFIGURE, ResourceKind: apiv1.AdminResourceKind_ADMIN_RESOURCE_KIND_CLUSTER},
			{Permission: apiv1.AdminPermission_ADMIN_PERMISSION_CREDENTIAL_MANAGE, ResourceKind: apiv1.AdminResourceKind_ADMIN_RESOURCE_KIND_CLUSTER}},
		ActionId: "workflow-remove-audit", Reason: "撤销历史读取授权"}
	if _, err := f.runtime.AdminRPC(f.ctx, f.adminSession(t), apiv1.Admin_UpsertRole_FullMethodName, role); err != nil {
		t.Fatalf("更新角色以撤销 audit.read 失败: %v", err)
	}
	_, err := f.runtime.AdminRPC(f.ctx, f.adminSession(t), apiv1.Admin_GetMetaAudit_FullMethodName,
		&apiv1.GetMetaAuditRequest{ClusterUid: string(f.options.ClusterUID), AuditSequence: 1, Consistency: apiv1.Consistency_CONSISTENCY_LINEARIZABLE})
	if status.Code(err) != codes.PermissionDenied {
		t.Fatalf("撤权后读取旧 Meta audit 应只返回权限拒绝，不能泄露 history: %v", err)
	}
}
