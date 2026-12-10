package node

import (
	"context"
	"reflect"
	"testing"
	"time"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/queue"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func TestPublicEntryAdminAndAuditQueriesDoNotRequireQueueInspect(t *testing.T) {
	f := newPublicRuntimeFixture(t)
	target := createPublicTestQueue(t, f)
	cluster := string(f.options.ClusterUID)

	createCredential := func(roleID, keyID, principal, action string, permission apiv1.AdminPermission) auth.Session {
		t.Helper()
		roleRequest := &apiv1.UpsertRoleRequest{
			ClusterUid: cluster, RoleId: roleID, ExpectedRevision: 0, ActionId: action + "-role", Reason: "验证最小化队列权限",
			Grants: []*apiv1.RoleGrant{{Permission: permission, ResourceKind: apiv1.AdminResourceKind_ADMIN_RESOURCE_KIND_QUEUE, ResourceUid: target.GetQueueUid()}},
		}
		roleMessage, err := f.runtime.AdminRPC(f.ctx, f.adminSession(t), apiv1.Admin_UpsertRole_FullMethodName, roleRequest)
		if err != nil || roleMessage.(*apiv1.UpsertRoleResponse).GetResult().GetCode() != apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_APPLIED {
			t.Fatalf("创建仅含目标权限的角色失败: response=%+v err=%v", roleMessage, err)
		}
		waitWorkflowEnforced(t, &f, cluster, roleRequest.GetActionId())
		credentialRequest := &apiv1.CreateCredentialRequest{ClusterUid: cluster, KeyId: keyID, Principal: principal, Roles: []string{roleID}, ActionId: action + "-credential", Reason: "验证最小化队列权限凭据"}
		credentialMessage, err := f.runtime.AdminRPC(f.ctx, f.adminSession(t), apiv1.Admin_CreateCredential_FullMethodName, credentialRequest)
		if err != nil {
			t.Fatalf("创建最小化权限凭据失败: %v", err)
		}
		credential := credentialMessage.(*apiv1.CreateCredentialResponse)
		if credential.GetResult().GetCode() != apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_APPLIED || credential.GetApiKey() == "" {
			t.Fatalf("首次签发最小化权限凭据没有返回一次性 key: %+v", credential)
		}
		waitWorkflowEnforced(t, &f, cluster, credentialRequest.GetActionId())
		for {
			session, authErr := f.runtime.AuthenticateAPIKey(credential.GetApiKey())
			if authErr == nil {
				return session
			}
			select {
			case <-f.ctx.Done():
				t.Fatalf("最小化权限凭据未安装: %v", authErr)
			case <-time.After(10 * time.Millisecond):
			}
		}
	}

	discardSession := createCredential("public-discard-only", "0123456789abcdef0123456789abcdef", "discard-only", "public-discard-only", apiv1.AdminPermission_ADMIN_PERMISSION_QUEUE_DISCARD)
	client, _, clientCtx := f.clientClient(t)
	messageID := "minimal-permission-dlq"
	_, err := client.Publish(clientCtx, &apiv1.PublishRequest{Target: proto.Clone(&target).(*apiv1.QueueTarget), Envelope: &apiv1.MessageEnvelope{MessageId: messageID, Body: []byte("discard-only"), ProducedAt: time.Now().UTC().Format(time.RFC3339Nano)}})
	if err != nil {
		t.Fatalf("准备 DLQ 消息 Publish 失败: %v", err)
	}
	claimed, err := client.Claim(clientCtx, &apiv1.ClaimRequest{Target: proto.Clone(&target).(*apiv1.QueueTarget), MaxMessages: 1, MaxResponseBytes: 1 << 20})
	if err != nil || claimed == nil || len(claimed.GetDeliveries()) != 1 || claimed.GetDeliveries()[0].GetEnvelope().GetMessageId() != messageID {
		t.Fatalf("准备 DLQ 消息 Claim 失败: response=%+v err=%v", claimed, err)
	}
	delivery := claimed.GetDeliveries()[0]
	nacked, err := client.NACK(clientCtx, &apiv1.NACKRequest{Target: proto.Clone(&target).(*apiv1.QueueTarget), EntryId: delivery.GetEntryId(), Generation: delivery.GetGeneration(), RawToken: delivery.GetRawToken(), ExpectedRevision: delivery.GetLeaseRevision(), Disposition: apiv1.Disposition_DISPOSITION_PERMANENT, Reason: "准备 Discard 最小权限测试"})
	if err != nil || nacked.GetResult().GetCode() != apiv1.ResultCode_RESULT_CODE_APPLIED {
		t.Fatalf("准备 DLQ 消息永久 NACK 失败: response=%+v err=%v", nacked, err)
	}
	discardTarget := proto.Clone(&target).(*apiv1.QueueTarget)
	discardMessage, err := f.runtime.AdminRPC(f.ctx, discardSession, apiv1.Admin_Discard_FullMethodName, &apiv1.EntryAdminRequest{
		Target: discardTarget, EntryId: delivery.GetEntryId(), ExpectedGeneration: delivery.GetGeneration(), ExpectedLifecycleEpoch: target.GetPlacementEpoch(),
		ActionId: "public-discard-only-action", Reason: "discard-only 凭据执行丢弃",
	})
	if err != nil {
		diagnoseEntryAdminFailure(t, &f, discardSession, discardTarget, "public-discard-only-action", err)
		t.Fatalf("discard-only 凭据应可执行 Discard: %v", err)
	}
	discardResult := discardMessage.(*apiv1.EntryAdminResponse).GetResult()
	if discardResult.GetCode() != apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_APPLIED || discardResult.GetAppliedPosition().GetIndex() == 0 || discardResult.GetAuditSequence() == 0 {
		t.Fatalf("discard-only Discard 缺少真实提交和审计证明: %+v", discardResult)
	}
	auditSession := createCredential("public-audit-only", "1123456789abcdef0123456789abcdef", "audit-only", "public-audit-only", apiv1.AdminPermission_ADMIN_PERMISSION_AUDIT_READ)
	actionMessage, err := f.runtime.AdminRPC(f.ctx, auditSession, apiv1.Admin_GetAdminAction_FullMethodName, &apiv1.GetAdminActionRequest{
		Target: proto.Clone(&target).(*apiv1.QueueTarget), ActionId: "public-discard-only-action", Consistency: apiv1.Consistency_CONSISTENCY_LINEARIZABLE,
	})
	if err != nil {
		t.Fatalf("audit.read-only 凭据应可 GetAdminAction: %v", err)
	}
	action := actionMessage.(*apiv1.GetAdminActionResponse).GetAction()
	if action == nil || action.GetAuditSequence() != discardResult.GetAuditSequence() || action.GetFirstResult().GetActionId() != "public-discard-only-action" {
		t.Fatalf("GetAdminAction 未返回 Discard 已提交记录: %+v", action)
	}
	auditMessage, err := f.runtime.AdminRPC(f.ctx, auditSession, apiv1.Admin_ListAudit_FullMethodName, &apiv1.ListAuditRequest{
		Target: proto.Clone(&target).(*apiv1.QueueTarget), Consistency: apiv1.Consistency_CONSISTENCY_LINEARIZABLE, AfterSequence: discardResult.GetAuditSequence() - 1, Limit: 16,
	})
	if err != nil {
		t.Fatalf("audit.read-only 凭据应可 ListAudit: %v", err)
	}
	foundAudit := false
	for _, item := range auditMessage.(*apiv1.ListAuditResponse).GetItems() {
		if item.GetSequence() == discardResult.GetAuditSequence() && item.GetOperation() == string(queue.CmdDiscard) && proto.Equal(item.GetEntryId(), delivery.GetEntryId()) {
			foundAudit = true
		}
	}
	if !foundAudit {
		t.Fatalf("ListAudit 未返回 Discard 的已提交审计记录: %+v", auditMessage)
	}
	if _, err = f.runtime.AdminRPC(f.ctx, auditSession, apiv1.Admin_GetTask_FullMethodName, &apiv1.GetTaskRequest{
		Target: proto.Clone(&target).(*apiv1.QueueTarget), EntryId: delivery.GetEntryId(), Consistency: apiv1.Consistency_CONSISTENCY_LINEARIZABLE,
	}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("audit.read-only 凭据仍应被拒绝读取普通 Task: err=%v", err)
	}
}

func TestPublicEntryAdminPreservesAuthenticationAndPermissionStatus(t *testing.T) {
	f := newPublicRuntimeFixture(t)
	target := createPublicTestQueue(t, f)
	client, _, clientCtx := f.clientClient(t)
	published, err := client.Publish(clientCtx, &apiv1.PublishRequest{Target: proto.Clone(&target).(*apiv1.QueueTarget), Envelope: &apiv1.MessageEnvelope{
		MessageId: "entry-admin-status-diagnostic", Body: []byte("status classification fixture"), ProducedAt: time.Now().UTC().Format(time.RFC3339Nano),
	}})
	if err != nil || published == nil || published.GetResult() == nil || published.GetResult().GetEntryId() == nil {
		t.Fatalf("准备有效 EntryAdmin 目标失败: err=%v", err)
	}
	entryWire := published.GetResult().GetEntryId()
	entry := queue.EntryID{PartitionUID: queue.PartitionUID(entryWire.GetPartitionUid()), Position: queue.Position{Index: entryWire.GetPosition().GetIndex(), Ordinal: entryWire.GetPosition().GetOrdinal()}}
	group := f.runtime.groupForQueuePart(queue.QueueUID(target.GetQueueUid()), queue.PartitionUID(target.GetPartitionUid()))
	if group == nil || group.runner == nil {
		t.Fatal("准备 EntryAdmin 目标时找不到真实 owner")
	}
	type snapshot struct {
		task          queue.TaskRecord
		found         bool
		auditSequence queue.RetentionSequence
		action        queue.AdminActionReceipt
		actionFound   bool
	}
	readSnapshot := func(actionID string) snapshot {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		var got snapshot
		if readErr := group.runner.Read(ctx, func(view queue.ReadView) error {
			got.task, got.found = view.Task(entry)
			got.auditSequence = view.Retention().Audit.LastSequence
			got.action, got.actionFound = view.AdminAction(queue.ActionID(actionID))
			return nil
		}); readErr != nil {
			t.Fatalf("只读 owner snapshot 失败: %v", readErr)
		}
		return got
	}
	before := readSnapshot("unused")
	if !before.found || before.task.ID != entry || before.task.State != queue.StateAvailable {
		t.Fatalf("EntryAdmin 请求必须以已发布、合法且可用的 Entry 开始: found=%t entry=%+v state=%s", before.found, before.task.ID, before.task.State)
	}

	rootSession := f.adminSession(t)
	methods := []struct {
		name   string
		method string
	}{
		{name: "discard", method: apiv1.Admin_Discard_FullMethodName},
		{name: "redrive", method: apiv1.Admin_Redrive_FullMethodName},
		{name: "force-redrive", method: apiv1.Admin_ForceRedrive_FullMethodName},
	}
	identities := []struct {
		name    string
		session auth.Session
		want    codes.Code
	}{
		{name: "zero-session", session: auth.Session{}, want: codes.Unauthenticated},
		{name: "root-without-entry-admin-grants", session: rootSession, want: codes.PermissionDenied},
	}
	for _, operation := range methods {
		for _, identity := range identities {
			t.Run(operation.name+"/"+identity.name, func(t *testing.T) {
				actionID := "status-classification-" + operation.name + "-" + identity.name
				request := &apiv1.EntryAdminRequest{Target: proto.Clone(&target).(*apiv1.QueueTarget), EntryId: proto.Clone(entryWire).(*apiv1.EntryID),
					ExpectedGeneration: before.task.Generation, ExpectedLifecycleEpoch: target.GetPlacementEpoch(), ActionId: actionID, Reason: "验证认证与权限错误码保真"}
				_, callErr := f.runtime.AdminRPC(f.ctx, identity.session, operation.method, request)
				if status.Code(callErr) != identity.want {
					t.Fatalf("EntryAdmin 错误码被改写: got=%v want=%v err=%v", status.Code(callErr), identity.want, callErr)
				}
				after := readSnapshot(actionID)
				if !after.found || !reflect.DeepEqual(after.task, before.task) || after.auditSequence != before.auditSequence || after.actionFound {
					t.Fatalf("拒绝的 EntryAdmin 改动了任务或审计: sameTask=%t beforeAudit=%d afterFound=%t afterAudit=%d actionFound=%t", reflect.DeepEqual(after.task, before.task), before.auditSequence, after.found, after.auditSequence, after.actionFound)
				}
			})
		}
	}
}
