package node

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"errors"
	"net/url"
	"sort"
	"strings"
	"testing"
	"time"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	sdkclient "github.com/dong123444/RivetMQ/client"
	"github.com/dong123444/RivetMQ/internal/apicontract"
	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metaraft"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/raftplane"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

func TestPublicOperationReturnsTheOriginalMetaReceipt(t *testing.T) {
	f := newPublicRuntimeFixture(t)
	cluster := string(f.options.ClusterUID)
	grantOperationAuditRead(t, &f, "public-operation-audit-read-role")
	actionID := "public-operation-original"
	mutation, err := f.runtime.AdminRPC(f.ctx, f.adminSession(t), apiv1.Admin_UpsertRole_FullMethodName, &apiv1.UpsertRoleRequest{
		ClusterUid: cluster, RoleId: "public-operation-role", ExpectedRevision: 0, ActionId: actionID, Reason: "验证首次回执查询",
		Grants: []*apiv1.RoleGrant{{Permission: apiv1.AdminPermission_ADMIN_PERMISSION_CLUSTER_INSPECT, ResourceKind: apiv1.AdminResourceKind_ADMIN_RESOURCE_KIND_CLUSTER}},
	})
	if err != nil {
		t.Fatalf("准备已提交 Meta action 失败：%v", err)
	}
	first := mutation.(*apiv1.UpsertRoleResponse).GetResult()
	if first == nil || first.GetCode() != apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_APPLIED {
		t.Fatalf("准备 action 未返回首次成功结果：%+v", mutation)
	}
	if first.GetRevision() != 1 {
		t.Fatalf("UpsertRole mutation 回包未带 AfterRole revision：%+v", first)
	}

	metaActionMessage, err := f.runtime.AdminRPC(f.ctx, f.adminSession(t), apiv1.Admin_GetMetaAction_FullMethodName,
		&apiv1.GetMetaActionRequest{ClusterUid: cluster, ActionId: actionID, Consistency: apiv1.Consistency_CONSISTENCY_LINEARIZABLE})
	if err != nil {
		t.Fatalf("GetMetaAction 未能读取首次 Meta 回执：%v", err)
	}
	metaAction := metaActionMessage.(*apiv1.GetMetaActionResponse)
	if metaAction.GetOutcome() != apiv1.QueryOutcome_QUERY_OUTCOME_OK || metaAction.GetResult() == nil || metaAction.GetResult().GetRevision() != 0 {
		t.Fatalf("GetMetaAction 未返回未增强的首次回执：%+v", metaAction)
	}
	if metaAction.GetResult().GetRevision() == first.GetRevision() {
		t.Fatalf("测试应保留 UpsertRole mutation 回包增强 revision 与首次回执的差异：mutation=%+v receipt=%+v", first, metaAction.GetResult())
	}
	message, err := f.runtime.AdminRPC(f.ctx, f.adminSession(t), apiv1.Admin_GetOperation_FullMethodName,
		&apiv1.GetOperationRequest{ClusterUid: cluster, OperationId: actionID})
	if err != nil {
		t.Fatalf("GetOperation 未能查询原始提交结果：%v", err)
	}
	response := message.(*apiv1.GetOperationResponse)
	if response.GetOutcome() != apiv1.QueryOutcome_QUERY_OUTCOME_OK || response.GetOperation() == nil || response.GetOperation().GetFirstResult() == nil {
		t.Fatalf("GetOperation 未返回完整首次结果：%+v", response)
	}
	if !proto.Equal(response.GetOperation().GetFirstResult(), metaAction.GetResult()) || response.GetOperation().GetExecution() != nil ||
		response.GetOperation().GetExecutionAvailability() != apiv1.OperationExecutionAvailability_OPERATION_EXECUTION_AVAILABILITY_NOT_PROVIDED {
		t.Fatalf("GetOperation 首次结果或执行可用性与 GetMetaAction 不一致：%+v metaAction=%+v", response.GetOperation(), metaAction.GetResult())
	}

	sdk := newPublicOperationSDK(t, f)
	query, err := sdk.Admin().GetOperation(f.ctx, actionID)
	if err != nil || query.Outcome != apiv1.QueryOutcome_QUERY_OUTCOME_OK || query.Operation == nil {
		t.Fatalf("真实 TLS Go SDK GetOperation 查询失败：query=%+v err=%v", query, err)
	}
	legacy, err := sdk.Admin().GetMetaAction(f.ctx, actionID, sdkclient.ConsistencyLinearizable)
	if err != nil || legacy.Outcome != apiv1.QueryOutcome_QUERY_OUTCOME_OK || query.Operation.FirstResult != legacy.Result {
		t.Fatalf("SDK GetOperation 首次回执与 GetMetaAction 不一致：operation=%+v metaAction=%+v err=%v", query.Operation, legacy, err)
	}
}

func TestPublicOperationNotFoundCarriesLinearProof(t *testing.T) {
	f := newPublicRuntimeFixture(t)
	message, err := f.runtime.AdminRPC(f.ctx, f.adminSession(t), apiv1.Admin_GetOperation_FullMethodName,
		&apiv1.GetOperationRequest{ClusterUid: string(f.options.ClusterUID), OperationId: "public-operation-absent"})
	if err != nil {
		t.Fatalf("不存在 ID 的线性查询失败：%v", err)
	}
	response := message.(*apiv1.GetOperationResponse)
	if response.GetOutcome() != apiv1.QueryOutcome_QUERY_OUTCOME_NOT_FOUND || response.GetOperation() != nil || response.GetObservation() == nil {
		t.Fatalf("NOT_FOUND 必须带完整读取证明且不带操作对象：%+v", response)
	}
	if err := apicontract.ValidateGetOperationResponse(response, string(f.options.ClusterUID), string(f.options.MetaGroupUID), "public-operation-absent"); err != nil {
		t.Fatalf("NOT_FOUND 响应未通过共享合同：%v", err)
	}
}

func TestPublicOperationViewMappingRejectsInvalidExecutionPhase(t *testing.T) {
	view := meta.OperationView{
		ClusterUID: "cluster", MetaGroupUID: "meta", OperationID: "action-1", Kind: meta.CmdBeginReplicaReplacement,
		Source:      meta.OperationSourceLegacyMeta,
		FirstResult: meta.Result{Code: meta.CodeApplied, ActionID: "action-1", AuditSequence: 1, AppliedPosition: queue.Position{Index: 4}},
		Execution:   &meta.OperationExecutionView{Revision: 1, Phase: "COMPLETED", Completed: true},
	}
	if _, err := publicOperationViewProto("cluster", "meta", view); err == nil {
		t.Fatal("无效或未来 execution phase 不得被映射为 PLANNED")
	}
}

func TestCatalogPublicOperationMapping(t *testing.T) {
	view := meta.OperationView{
		ClusterUID: "cluster", MetaGroupUID: "meta", OperationID: "catalog-action",
		Kind: meta.CommandKind("ENABLE_CONTROL_CATALOG"), Source: meta.OperationSourceLegacyMeta,
		FirstResult: meta.Result{Code: meta.CodeApplied, ActionID: "catalog-action", AuditSequence: 3, AppliedPosition: queue.Position{Index: 4}},
	}
	wire, err := publicOperationViewProto("cluster", "meta", view)
	if err != nil {
		t.Fatalf("目录首次回执映射失败：%v", err)
	}
	if wire.GetKind() != "ENABLE_CONTROL_CATALOG" || wire.GetOperationId() != "catalog-action" ||
		wire.GetExecutionAvailability() != apiv1.OperationExecutionAvailability_OPERATION_EXECUTION_AVAILABILITY_NOT_PROVIDED || wire.GetExecution() != nil ||
		wire.GetFirstResult().GetAppliedPosition().GetIndex() != 4 {
		t.Fatalf("目录首次回执或执行可用性映射不完整：%+v", wire)
	}
}

func TestEnrollmentPublicOperationMapping(t *testing.T) {
	view := meta.OperationView{
		ClusterUID: "cluster", MetaGroupUID: "meta", OperationID: "enroll-action",
		Kind: meta.CommandKind("ENROLL_DATA_NODE"), Source: meta.OperationSource("CONTROL_OPERATION"),
		FirstResult: meta.Result{Code: meta.CodeApplied, ActionID: "enroll-action", AuditSequence: 3, AppliedPosition: queue.Position{Index: 4}},
		Execution:   &meta.OperationExecutionView{Revision: 1, Phase: "ENROLLED", Completed: false},
	}
	wire, err := publicOperationViewProto("cluster", "meta", view)
	if err != nil {
		t.Fatalf("登记操作映射失败：%v", err)
	}
	if wire.GetKind() != "ENROLL_DATA_NODE" || wire.GetOperationId() != "enroll-action" ||
		wire.GetSource() != apiv1.OperationSource_OPERATION_SOURCE_CONTROL_OPERATION ||
		wire.GetExecutionAvailability() != apiv1.OperationExecutionAvailability_OPERATION_EXECUTION_AVAILABILITY_AVAILABLE ||
		wire.GetExecution() == nil || wire.GetExecution().GetRevision() != 1 ||
		wire.GetExecution().GetPhase() != apiv1.OperationPhase_OPERATION_PHASE_ENROLLED || wire.GetExecution().GetCompleted() {
		t.Fatalf("登记操作首次结果或执行状态映射不完整：%+v", wire)
	}

	rejected := view
	rejected.FirstResult = meta.Result{Code: meta.CodeInvalidState, ActionID: "enroll-action", AuditSequence: 3, AppliedPosition: queue.Position{Index: 4}}
	rejected.Execution = nil
	wire, err = publicOperationViewProto("cluster", "meta", rejected)
	if err != nil || wire.GetExecution() != nil ||
		wire.GetExecutionAvailability() != apiv1.OperationExecutionAvailability_OPERATION_EXECUTION_AVAILABILITY_NOT_PROVIDED {
		t.Fatalf("业务拒绝不应伪造 execution：wire=%+v err=%v", wire, err)
	}
}

func TestCatalogRuntimeAdmissionClosed(t *testing.T) {
	f := newPublicRuntimeFixture(t)
	nodes, err := f.runtime.ReadMeta(f.ctx, metastore.Query{Kind: metastore.QueryClusterNodes})
	if err != nil || !nodes.Value.Found || len(nodes.Value.Nodes) != 1 {
		t.Fatalf("读取隔离测试节点失败：nodes=%+v err=%v", nodes.Value.Nodes, err)
	}
	node := nodes.Value.Nodes[0]
	command := meta.Command{
		Kind: meta.CmdEnableControlCatalog, ClusterUID: f.options.ClusterUID, MetaGroupUID: f.options.MetaGroupUID,
		Admin: &meta.AdminContext{ActionID: "catalog-runtime-denied", Principal: "test-admin", Reason: "验证目录启用入口关闭"},
		EnableControlCatalog: &meta.EnableControlCatalogInput{Attributes: []meta.NodeAttributes{{
			NodeUID: node.UID, NodeRevision: node.Revision, Roles: meta.NodeRoleController | meta.NodeRoleData,
		}}},
	}
	if err := command.Validate(); err != nil {
		t.Fatalf("入口测试必须使用合法命令：%v", err)
	}
	_, err = f.runtime.ProposeMeta(f.ctx, command)
	if !errors.Is(err, metaraft.ErrNotAdmitted) {
		t.Fatalf("Runtime 必须在提议前拒绝目录启用：%v", err)
	}
	receipt, err := f.runtime.ReadMeta(f.ctx, metastore.Query{Kind: metastore.QueryAction, ActionID: command.Admin.ActionID})
	if err != nil || receipt.Value.Found {
		t.Fatalf("被拒绝的目录启用不应产生回执：receipt=%+v err=%v", receipt.Value, err)
	}
}

func TestEnrollmentRuntimeAdmissionClosed(t *testing.T) {
	f := newPublicRuntimeFixture(t)
	command := meta.Command{
		Kind: meta.CmdEnrollDataNode, ClusterUID: f.options.ClusterUID, MetaGroupUID: f.options.MetaGroupUID,
		Admin: &meta.AdminContext{ActionID: "enroll-runtime-denied", Principal: "test-admin", Reason: "验证登记入口关闭"},
		EnrollDataNode: &meta.EnrollDataNodeInput{
			NodeUID:   "node-enroll-denied",
			Endpoints: meta.EndpointSet{Client: "127.0.0.1:9101", Admin: "127.0.0.1:9102", Raft: "127.0.0.1:9103"},
			Binding:   meta.CertificateBinding{SAN: "node-enroll-denied.example", Fingerprint: [32]byte{1}},
		},
	}
	if err := command.Validate(); err != nil {
		t.Fatalf("入口测试必须使用合法命令：%v", err)
	}
	if _, err := f.runtime.ProposeMeta(f.ctx, command); !errors.Is(err, metaraft.ErrNotAdmitted) {
		t.Fatalf("Runtime 必须在提议前拒绝登记：%v", err)
	}
	if _, err := f.runtime.meta.Load().ProposeAuthorized(f.ctx, f.adminSession(t), command); !errors.Is(err, auth.ErrPermissionDenied) {
		t.Fatalf("授权 Runtime 入口必须拒绝登记：%v", err)
	}
	receipt, err := f.runtime.ReadMeta(f.ctx, metastore.Query{Kind: metastore.QueryAction, ActionID: command.Admin.ActionID})
	if err != nil || receipt.Value.Found {
		t.Fatalf("被拒绝的登记不应产生回执：receipt=%+v err=%v", receipt.Value, err)
	}
}

func TestEnrollmentPublicOperationUsesRealTLSAndSDKQuery(t *testing.T) {
	f := newPublicRuntimeFixture(t)
	runner := f.runtime.meta.Load()
	if runner == nil {
		t.Fatal("隔离 Runtime 未启动 Meta Runner")
	}
	nodes, err := f.runtime.ReadMeta(f.ctx, metastore.Query{Kind: metastore.QueryClusterNodes})
	if err != nil || !nodes.Value.Found || len(nodes.Value.Nodes) != 1 || nodes.Value.Nodes[0].State != meta.NodeActive {
		t.Fatalf("读取公开查询测试所需的 ACTIVE 节点失败：value=%+v err=%v", nodes.Value, err)
	}
	catalog, err := f.runtime.ReadMeta(f.ctx, metastore.Query{Kind: metastore.QueryControlCatalog})
	if err != nil || !catalog.Value.Found || catalog.Value.Catalog == nil {
		t.Fatalf("Genesis当前目录未就绪: %v", err)
	}
	commit := func(command meta.Command) meta.Result {
		t.Helper()
		proposal, err := runner.Propose(f.ctx, command)
		if err != nil {
			t.Fatalf("隔离测试 Runner 提议 %s 失败：%v", command.Kind, err)
		}
		select {
		case outcome := <-proposal.Done:
			if outcome.Err != nil {
				t.Fatalf("隔离测试 Runner 应用 %s 失败：%v", command.Kind, outcome.Err)
			}
			return outcome.Result
		case <-f.ctx.Done():
			t.Fatalf("等待真实 Meta 提交 %s 超时：%v", command.Kind, f.ctx.Err())
			return meta.Result{}
		}
	}
	const actionID = "public-enrollment-action"
	input := &meta.EnrollDataNodeInput{NodeUID: "public-enrollment-node",
		Endpoints: meta.EndpointSet{Client: "127.0.0.1:29101", Admin: "127.0.0.1:29102", Raft: "127.0.0.1:29103"},
		Binding:   meta.CertificateBinding{SAN: "public-enrollment-node.example", Fingerprint: [32]byte{0x91, 0x92, 0x93, 0x94}}, FaultDomain: "public-enrollment-zone"}
	enroll := meta.Command{Kind: meta.CmdEnrollDataNode, ClusterUID: f.options.ClusterUID, MetaGroupUID: f.options.MetaGroupUID,
		Admin: &meta.AdminContext{ActionID: actionID, Principal: "test-admin", Reason: "验证真实 TLS 登记操作查询"}, EnrollDataNode: input}
	if err := enroll.Validate(); err != nil {
		t.Fatalf("真实登记命令无效：%v", err)
	}
	first := commit(enroll)
	if first.Code != meta.CodeApplied || first.NodeUID != input.NodeUID || first.Revision != 1 || first.AppliedPosition.Index == 0 {
		t.Fatalf("真实登记首次回执不完整：%+v", first)
	}

	// newPublicOperationSDK 建立真实 TLS 连接；GetOperation 通过公开 gRPC 服务执行线性读。
	sdk := newPublicOperationSDK(t, f)
	query, err := sdk.Admin().GetOperation(f.ctx, actionID)
	if err != nil || query.Outcome != apiv1.QueryOutcome_QUERY_OUTCOME_OK || query.Operation == nil {
		t.Fatalf("真实 TLS Go SDK GetOperation 查询登记失败：query=%+v err=%v", query, err)
	}
	operation := query.Operation
	if operation.ClusterUID != string(f.options.ClusterUID) || operation.MetaGroupUID != string(f.options.MetaGroupUID) || operation.OperationID != actionID ||
		operation.Kind != string(meta.CmdEnrollDataNode) || operation.Source != "CONTROL_OPERATION" || operation.Execution == nil ||
		operation.Execution.Revision != 1 || operation.Execution.Phase != meta.EnrollmentPhaseEnrolled || operation.Execution.Completed ||
		operation.FirstResult.Outcome != sdkclient.OutcomeKnownApplied || operation.FirstResult.Code != apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_APPLIED ||
		operation.FirstResult.ActionID != actionID || operation.FirstResult.ClusterUID != string(f.options.ClusterUID) ||
		operation.FirstResult.OwnerGroupUID != string(f.options.MetaGroupUID) || operation.FirstResult.NodeUID != string(input.NodeUID) ||
		operation.FirstResult.AuditSequence != first.AuditSequence || operation.FirstResult.AppliedPosition.Index != first.AppliedPosition.Index ||
		operation.FirstResult.AppliedPosition.Ordinal != first.AppliedPosition.Ordinal {
		t.Fatalf("真实 Go SDK 登记结果、首次回执或 ENROLLED 未完成状态不正确：%+v first=%+v", operation, first)
	}
	if query.Observation.Consistency != sdkclient.ConsistencyLinearizable || query.Observation.ReadIndex == 0 ||
		query.Observation.MetaGroupUID != string(f.options.MetaGroupUID) || query.Observation.SourceNodeUID == "" ||
		query.Observation.AppliedIndex < query.Observation.ReadIndex || query.Observation.CommitIndex < query.Observation.AppliedIndex {
		t.Fatalf("GetOperation 未证明 cluster.inspect 线性读取：%+v", query.Observation)
	}
	localNode, err := runner.ReadLocal(f.ctx, metastore.Query{Kind: metastore.QueryNode, NodeUID: input.NodeUID})
	if err != nil || !localNode.Value.Found || localNode.Value.Node == nil || localNode.Value.Node.State != meta.NodeJoining {
		t.Fatalf("真实登记未留下 JOINING NodeRecord：value=%+v err=%v", localNode.Value, err)
	}
	localCatalog, err := runner.ReadLocal(f.ctx, metastore.Query{Kind: metastore.QueryControlCatalog})
	if err != nil || !localCatalog.Value.Found || localCatalog.Value.Catalog == nil || localCatalog.Value.Catalog.Feature.Revision != 1 || len(localCatalog.Value.Catalog.Nodes) != 2 {
		t.Fatalf("真实登记后当前目录 revision/节点数不正确：value=%+v err=%v", localCatalog.Value, err)
	}
	var enrolled bool
	for _, entry := range localCatalog.Value.Catalog.Nodes {
		if entry.Node.UID == input.NodeUID {
			enrolled = entry.Node.State == meta.NodeJoining && entry.Attributes.Roles == meta.NodeRoleData && entry.Attributes.NodeRevision == 1
		}
	}
	if !enrolled {
		t.Fatalf("真实登记目录未包含 data-only JOINING 节点：%+v", localCatalog.Value.Catalog.Nodes)
	}
	wireMessage, err := f.runtime.AdminRPC(f.ctx, f.adminSession(t), apiv1.Admin_GetOperation_FullMethodName,
		&apiv1.GetOperationRequest{ClusterUid: string(f.options.ClusterUID), OperationId: actionID})
	if err != nil {
		t.Fatalf("真实 Runtime AdminRPC GetOperation 失败：%v", err)
	}
	wire := wireMessage.(*apiv1.GetOperationResponse)
	if wire.GetOperation() == nil || wire.GetObservation().GetConsistency() != apiv1.Consistency_CONSISTENCY_LINEARIZABLE || wire.GetObservation().GetReadIndex() == 0 ||
		wire.GetOperation().GetFirstResult().GetActionId() != actionID || wire.GetOperation().GetExecution().GetPhase() != apiv1.OperationPhase_OPERATION_PHASE_ENROLLED {
		t.Fatalf("真实 Runtime 响应未包含线性读取、原回执与登记状态：%+v", wire)
	}
	_, deniedErr := f.runtime.AdminRPC(f.ctx, f.adminSession(t), apiv1.Admin_GetMetaAction_FullMethodName,
		&apiv1.GetMetaActionRequest{ClusterUid: string(f.options.ClusterUID), ActionId: actionID, Consistency: apiv1.Consistency_CONSISTENCY_LINEARIZABLE})
	if status.Code(deniedErr) != codes.PermissionDenied {
		t.Fatalf("授予 audit.read 前服务端 GetMetaAction 应明确拒绝：err=%v code=%s", deniedErr, status.Code(deniedErr))
	}
	grantOperationAuditRead(t, &f, "public-enrollment-audit-read")
	// 权限补齐后，通过同一条真实 TLS 连接分别读取 v6 operation 和旧 ActionReceipt。
	query, err = sdk.Admin().GetOperation(f.ctx, actionID)
	if err != nil || query.Outcome != apiv1.QueryOutcome_QUERY_OUTCOME_OK || query.Operation == nil {
		t.Fatalf("补授 audit.read 后 GetOperation 查询失败：query=%+v err=%v", query, err)
	}
	legacy, err := sdk.Admin().GetMetaAction(f.ctx, actionID, sdkclient.ConsistencyLinearizable)
	if err != nil || legacy.Outcome != apiv1.QueryOutcome_QUERY_OUTCOME_OK {
		t.Fatalf("补授 audit.read 后 SDK GetMetaAction 查询首次回执失败：result=%+v err=%v", legacy, err)
	}
	if query.Operation.FirstResult != legacy.Result {
		t.Fatalf("补授 audit.read 后 GetOperation 与 GetMetaAction 首次回执不一致：operation=%+v metaAction=%+v", query.Operation, legacy)
	}
	serialized, err := protojson.Marshal(wire)
	if err != nil {
		t.Fatalf("序列化公开操作查询响应失败：%v", err)
	}
	for _, secret := range []string{input.Endpoints.Client, input.Endpoints.Admin, input.Endpoints.Raft, input.Binding.SAN, hex.EncodeToString(input.Binding.Fingerprint[:])} {
		if strings.Contains(string(serialized), secret) {
			t.Fatalf("公开 GetOperation 序列化结果泄露登记绑定材料 %q：%s", secret, serialized)
		}
	}
}

func TestPublicOperationCanceledReadDoesNotReturnNotFound(t *testing.T) {
	f := newPublicRuntimeFixture(t)
	ctx, cancel := context.WithCancel(f.ctx)
	cancel()
	message, err := f.runtime.AdminRPC(ctx, f.adminSession(t), apiv1.Admin_GetOperation_FullMethodName,
		&apiv1.GetOperationRequest{ClusterUid: string(f.options.ClusterUID), OperationId: "public-operation-absent"})
	if err == nil {
		t.Fatal("取消读取必须返回错误，而不能返回权威 NOT_FOUND")
	}
	if status.Code(err) != codes.Canceled {
		t.Fatalf("取消读取错误码应为 Canceled：err=%v code=%s", err, status.Code(err))
	}
	if !nilGetOperationResponse(message) {
		t.Fatalf("取消读取不得返回响应：message=%+v err=%v", message, err)
	}
}

func TestPublicOperationRequiresClusterInspectForKnownAndMissingIDs(t *testing.T) {
	f := newPublicRuntimeFixture(t)
	cluster := string(f.options.ClusterUID)
	knownActionID := "public-operation-known-action"
	if _, err := f.runtime.AdminRPC(f.ctx, f.adminSession(t), apiv1.Admin_UpsertRole_FullMethodName, &apiv1.UpsertRoleRequest{
		ClusterUid: cluster, RoleId: "public-operation-known-role", ExpectedRevision: 0, ActionId: knownActionID, Reason: "准备已知操作权限测试",
		Grants: []*apiv1.RoleGrant{{Permission: apiv1.AdminPermission_ADMIN_PERMISSION_CLUSTER_INSPECT, ResourceKind: apiv1.AdminResourceKind_ADMIN_RESOURCE_KIND_CLUSTER}},
	}); err != nil {
		t.Fatalf("准备已知 Meta 操作失败：%v", err)
	}

	noInspectRoleAction := "public-operation-no-inspect-role"
	roleMessage, err := f.runtime.AdminRPC(f.ctx, f.adminSession(t), apiv1.Admin_UpsertRole_FullMethodName, &apiv1.UpsertRoleRequest{
		ClusterUid: cluster, RoleId: "public-operation-no-inspect", ExpectedRevision: 0, ActionId: noInspectRoleAction, Reason: "创建不含 cluster.inspect 的角色",
		Grants: []*apiv1.RoleGrant{{Permission: apiv1.AdminPermission_ADMIN_PERMISSION_CLUSTER_CONFIGURE, ResourceKind: apiv1.AdminResourceKind_ADMIN_RESOURCE_KIND_CLUSTER}},
	})
	if err != nil || roleMessage.(*apiv1.UpsertRoleResponse).GetResult().GetCode() != apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_APPLIED {
		t.Fatalf("创建无查询权限角色失败：response=%+v err=%v", roleMessage, err)
	}
	waitWorkflowEnforced(t, &f, cluster, noInspectRoleAction)

	const keyID = "0123456789abcdef0123456789abcdef"
	credentialMessage, err := f.runtime.AdminRPC(f.ctx, f.adminSession(t), apiv1.Admin_CreateCredential_FullMethodName, &apiv1.CreateCredentialRequest{
		ClusterUid: cluster, KeyId: keyID, Principal: "public-operation-no-inspect", Roles: []string{"public-operation-no-inspect"},
		ActionId: "public-operation-no-inspect-credential", Reason: "签发不含 cluster.inspect 的凭据",
	})
	if err != nil || credentialMessage.(*apiv1.CreateCredentialResponse).GetApiKey() == "" {
		t.Fatalf("签发无查询权限凭据失败：response=%+v err=%v", credentialMessage, err)
	}
	waitWorkflowEnforced(t, &f, cluster, "public-operation-no-inspect-credential")
	limited, err := f.runtime.AuthenticateAPIKey(credentialMessage.(*apiv1.CreateCredentialResponse).GetApiKey())
	if err != nil {
		t.Fatalf("无查询权限凭据无法认证：%v", err)
	}

	for _, operationID := range []string{knownActionID, "public-operation-definitely-missing"} {
		message, deniedErr := f.runtime.AdminRPC(f.ctx, limited, apiv1.Admin_GetOperation_FullMethodName,
			&apiv1.GetOperationRequest{ClusterUid: cluster, OperationId: operationID})
		if status.Code(deniedErr) != codes.PermissionDenied || !nilGetOperationResponse(message) {
			t.Fatalf("缺少 cluster.inspect 时查询 %q 必须一致拒绝：message=%+v err=%v code=%s", operationID, message, deniedErr, status.Code(deniedErr))
		}
	}
}

func TestPublicOperationRestartPreservesFirstReceiptForSDK(t *testing.T) {
	f := newPublicRuntimeFixtureWithTimeout(t, 60*time.Second)
	cluster := string(f.options.ClusterUID)
	grantOperationAuditRead(t, &f, "public-operation-restart-audit-read-role")
	actionID := "public-operation-restart-original"
	mutation, err := f.runtime.AdminRPC(f.ctx, f.adminSession(t), apiv1.Admin_UpsertRole_FullMethodName, &apiv1.UpsertRoleRequest{
		ClusterUid: cluster, RoleId: "public-operation-restart-role", ExpectedRevision: 0, ActionId: actionID, Reason: "验证重启后的首次回执",
		Grants: []*apiv1.RoleGrant{{Permission: apiv1.AdminPermission_ADMIN_PERMISSION_CLUSTER_INSPECT, ResourceKind: apiv1.AdminResourceKind_ADMIN_RESOURCE_KIND_CLUSTER}},
	})
	if err != nil {
		t.Fatalf("创建重启验收 action 失败：%v", err)
	}
	mutationResult := mutation.(*apiv1.UpsertRoleResponse).GetResult()
	if mutationResult.GetRevision() != 1 {
		t.Fatalf("mutation 应带 AfterRole revision：%+v", mutationResult)
	}
	legacyMessage, err := f.runtime.AdminRPC(f.ctx, f.adminSession(t), apiv1.Admin_GetMetaAction_FullMethodName,
		&apiv1.GetMetaActionRequest{ClusterUid: cluster, ActionId: actionID, Consistency: apiv1.Consistency_CONSISTENCY_LINEARIZABLE})
	if err != nil {
		t.Fatalf("重启前 GetMetaAction 失败：%v", err)
	}
	legacy := legacyMessage.(*apiv1.GetMetaActionResponse)
	operationMessage, err := f.runtime.AdminRPC(f.ctx, f.adminSession(t), apiv1.Admin_GetOperation_FullMethodName,
		&apiv1.GetOperationRequest{ClusterUid: cluster, OperationId: actionID})
	if err != nil {
		t.Fatalf("重启前 GetOperation 失败：%v", err)
	}
	before := operationMessage.(*apiv1.GetOperationResponse)
	if legacy.GetResult() == nil || before.GetOperation() == nil || !proto.Equal(legacy.GetResult(), before.GetOperation().GetFirstResult()) {
		t.Fatalf("重启前 GetOperation 首次结果与 GetMetaAction 不一致：legacy=%+v operation=%+v", legacy, before)
	}

	closeCtx, closeCancel := context.WithTimeout(context.Background(), 15*time.Second)
	if err := f.runtime.Close(closeCtx); err != nil {
		closeCancel()
		t.Fatalf("关闭重启前 Runtime 失败：%v", err)
	}
	closeCancel()

	restarted, err := Open(f.ctx, f.options)
	if err != nil {
		t.Fatalf("使用原 Options 和数据目录重启 Runtime 失败：%v", err)
	}
	f.runtime = restarted
	t.Cleanup(func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		if err := restarted.Close(closeCtx); err != nil {
			t.Errorf("关闭重启后的 Runtime 失败：%v", err)
		}
	})
	waitBatchMetaLeader(t, f.ctx, restarted)
	for {
		if restarted.registered.Load() && restarted.authInstalled.Load() {
			if _, err := restarted.AuthenticateAPIKey(f.apiKey); err == nil {
				break
			}
		}
		select {
		case <-f.ctx.Done():
			t.Fatalf("重启后认证 authority 未恢复：%v", f.ctx.Err())
		case <-time.After(20 * time.Millisecond):
		}
	}
	waitBatchNodeActive(t, f.ctx, restarted)
	if err := restarted.refreshAuthority(f.ctx); err != nil {
		t.Fatalf("重启后重新读取 authority 失败：%v", err)
	}

	sdk := newPublicOperationSDK(t, f)
	query, err := sdk.Admin().GetOperation(f.ctx, actionID)
	if err != nil || query.Outcome != apiv1.QueryOutcome_QUERY_OUTCOME_OK || query.Operation == nil {
		t.Fatalf("重启后真实 Go SDK GetOperation 失败：query=%+v err=%v", query, err)
	}
	legacySDK, err := sdk.Admin().GetMetaAction(f.ctx, actionID, sdkclient.ConsistencyLinearizable)
	if err != nil || query.Operation.FirstResult != legacySDK.Result {
		t.Fatalf("重启后 SDK 首次结果与 GetMetaAction 不一致：operation=%+v legacy=%+v err=%v", query.Operation, legacySDK, err)
	}
	afterMessage, err := restarted.AdminRPC(f.ctx, f.adminSession(t), apiv1.Admin_GetOperation_FullMethodName,
		&apiv1.GetOperationRequest{ClusterUid: cluster, OperationId: actionID})
	if err != nil {
		t.Fatalf("重启后 AdminRPC GetOperation 失败：%v", err)
	}
	after := afterMessage.(*apiv1.GetOperationResponse)
	if after.GetOperation() == nil || !proto.Equal(before.GetOperation().GetFirstResult(), after.GetOperation().GetFirstResult()) {
		t.Fatalf("Runtime 重启改变了同 ID 的首次回执：before=%+v after=%+v", before.GetOperation(), after.GetOperation())
	}
}

func TestPublicOperationViewMappingPreservesPlannedExecution(t *testing.T) {
	view := meta.OperationView{
		ClusterUID: "cluster", MetaGroupUID: "meta", OperationID: "replacement-action", Kind: meta.CmdBeginReplicaReplacement,
		Source: meta.OperationSourceLegacyMeta,
		FirstResult: meta.Result{Code: meta.CodeApplied, ActionID: "replacement-action", AuditSequence: 3,
			AppliedPosition: queue.Position{Index: 4}},
		Execution: &meta.OperationExecutionView{Revision: 1, Phase: "PLANNED", Completed: false},
	}
	wire, err := publicOperationViewProto("cluster", "meta", view)
	if err != nil {
		t.Fatalf("有效 PLANNED operation 映射失败：%v", err)
	}
	if wire.GetExecutionAvailability() != apiv1.OperationExecutionAvailability_OPERATION_EXECUTION_AVAILABILITY_AVAILABLE ||
		wire.GetExecution() == nil || wire.GetExecution().GetRevision() != 1 || wire.GetExecution().GetPhase() != apiv1.OperationPhase_OPERATION_PHASE_PLANNED || wire.GetExecution().GetCompleted() {
		t.Fatalf("PLANNED 执行视图映射不完整：%+v", wire)
	}
}

func TestPublicOperationForwardingQueryPassesFixedAllowlist(t *testing.T) {
	header := raftplane.Header{
		Scope:    raftplane.GroupScope{Kind: "META", ClusterUID: "operation-cluster", MetaGroupUID: "operation-meta"},
		FromNode: "node-source", ToNode: "node-target", From: 1, To: 2,
		BootID: [16]byte{1}, RunID: [16]byte{2}, Nonce: [16]byte{3}, Epoch: 1,
	}
	request := raftplane.ControlRequest{
		Kind:  raftplane.ControlMetaQuery,
		Nonce: header.Nonce,
		Query: &metastore.Query{Kind: metastore.QueryOperation, ActionID: "forwarded-operation-id"},
	}
	if err := request.Validate(header); err != nil {
		t.Fatalf("合法 META QueryOperation 转发请求被固定 allowlist 拒绝：%v", err)
	}
}

func TestPublicOperationFollowerSeedUsesLeaderProof(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	network := newProcessNetwork(t, 3)
	public := make([]PublicOptions, 3)
	for i := range public {
		addresses := []string{freeProcessLoopbackAddress(t), freeProcessLoopbackAddress(t), freeProcessLoopbackAddress(t)}
		listener := func(index int) PublicListenerOptions {
			return PublicListenerOptions{ListenAddress: addresses[index], AdvertiseEndpoint: "https://" + addresses[index]}
		}
		public[i] = PublicOptions{
			Client: listener(0), Admin: listener(1), HTTP: listener(2),
			Observability: &ObservationOptions{Environment: "r1a-follower-operation"},
		}
	}
	starts := make([]publicProcessStart, 3)
	processes := make([]*publicProcess, 3)
	t.Cleanup(func() {
		for _, process := range processes {
			if process == nil || process.cmd == nil {
				continue
			}
			state := process.cmd.ProcessState
			if state == nil {
				t.Errorf("public-process 未完成 Wait：pid=%d", process.pid)
				continue
			}
			if !state.Success() {
				t.Errorf("public-process 退出状态失败：pid=%d exitCode=%d", process.pid, state.ExitCode())
			}
			if strings.Contains(process.stderr.String(), "WARNING: DATA RACE") {
				t.Errorf("public-process 检测到 DATA RACE：pid=%d exitCode=%d", process.pid, state.ExitCode())
			}
		}
	})
	for i := range starts {
		starts[i] = publicProcessStart{Base: network.startJSON(i), Public: public[i]}
		processes[i] = startPublicProcess(t, starts[i])
	}
	waitPublicProcessMetaLeader(t, ctx, processes)

	rootKey, err := auth.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(rootKey.Discard)
	cluster := meta.ClusterUID(starts[0].Base.ClusterUID)
	resource := meta.Resource{Kind: meta.ResourceCluster, ClusterUID: cluster}
	role := meta.RoleRecord{ID: "public-operation-follower-root", Revision: 1, Grants: []meta.Grant{
		{Permission: meta.PermissionClusterInspect, Resource: resource},
		{Permission: meta.PermissionAuditRead, Resource: resource},
		{Permission: meta.PermissionCredentialManage, Resource: resource},
	}}
	sort.Slice(role.Grants, func(i, j int) bool { return role.Grants[i].Permission < role.Grants[j].Permission })
	bootstrap := meta.BootstrapSecurityInput{
		Credential: meta.CredentialRecord{
			ID: meta.KeyID(rootKey.ID()), SecretHash: rootKey.Hash(), Principal: "public-operation-follower-root",
			Roles: []meta.RoleID{role.ID}, Status: meta.CredentialActive, Revision: 1, SecurityEpoch: 1,
		},
		Role: role,
	}
	initialLeader := publicProcessMetaLeader(t, ctx, processes)
	boot, err := processes[initialLeader].request(ctx, publicProcessMessage{Op: "bootstrap", Bootstrap: &bootstrap})
	if err != nil || boot.Result == nil || boot.Result.Code != meta.CodeApplied {
		t.Fatalf("三进程 BootstrapSecurity 未提交：result=%+v err=%v", boot.Result, err)
	}
	rootAPIKey := rootKey.Reveal()
	waitPublicProcessAuthentication(t, ctx, starts, processes, rootAPIKey)

	leaderIndex := publicProcessMetaLeader(t, ctx, processes)
	if leaderIndex == initialLeader {
		// bootstrap may commit on a distinct Meta leader than the initial election observation.
		leaderIndex = publicProcessMetaLeader(t, ctx, processes)
	}
	followerIndex := (leaderIndex + 1) % len(starts)
	followerSeed := sdkclient.Endpoint{
		Client: starts[followerIndex].Public.Client.AdvertiseEndpoint,
		Admin:  starts[followerIndex].Public.Admin.AdvertiseEndpoint,
	}
	sdk := newPublicProcessClientWithEndpoints(t, starts[followerIndex].Base.CA, []sdkclient.Endpoint{followerSeed}, starts[followerIndex].Base.ClusterUID, rootAPIKey, 5*time.Second)
	defer closePublicProcessClient(t, sdk)

	description, err := sdk.Admin().DescribeCluster(ctx)
	if err != nil {
		t.Fatalf("仅配置 Meta follower seed 的 SDK DescribeCluster 失败：%v", err)
	}
	leaderIndex = publicProcessMetaLeader(t, ctx, processes)
	leaderNodeUID := starts[leaderIndex].Base.NodeUID
	leaderStatus, err := processes[leaderIndex].request(ctx, publicProcessMessage{Op: "status"})
	if err != nil || leaderStatus.MetaStatus == nil || !leaderStatus.MetaStatus.Leader {
		t.Fatalf("读取 GetOperation 前 Meta leader 状态失败：status=%+v err=%v", leaderStatus.MetaStatus, err)
	}
	if description.MetaLeaderNodeUID != leaderNodeUID || description.Observation.SourceNodeUID != leaderNodeUID || description.MetaGroupUID == "" {
		t.Fatalf("唯一 follower seed 发现未绑定真实 Meta leader：description=%+v actualLeader=%s", description, leaderNodeUID)
	}

	const bootstrapActionID = "bootstrap-security-local"
	query, err := sdk.Admin().GetOperation(ctx, bootstrapActionID)
	if err != nil || query.Outcome != apiv1.QueryOutcome_QUERY_OUTCOME_OK || query.Operation == nil {
		t.Fatalf("follower seed SDK 未查询 bootstrap action：query=%+v err=%v", query, err)
	}
	if query.Operation.OperationID != bootstrapActionID || query.Operation.ClusterUID != string(cluster) || query.Operation.MetaGroupUID != description.MetaGroupUID ||
		query.Operation.Kind != "BOOTSTRAP_SECURITY" || query.Operation.Source != "LEGACY_META_ACTION" || query.Operation.Execution != nil {
		t.Fatalf("bootstrap operation identity/source/execution 不符合首次 Meta action 查询合同：%+v", query.Operation)
	}
	first := query.Operation.FirstResult
	if first.Outcome != sdkclient.OutcomeKnownApplied || first.ActionID != bootstrapActionID || first.ClusterUID != string(cluster) || first.OwnerGroupUID != description.MetaGroupUID ||
		first.AuditSequence != boot.Result.AuditSequence || first.AppliedPosition.Index != boot.Result.AppliedPosition.Index || first.AppliedPosition.Ordinal != boot.Result.AppliedPosition.Ordinal {
		t.Fatalf("follower GetOperation 未返回 bootstrap 的原始首次回执：sdk=%+v bootstrap=%+v", first, boot.Result)
	}
	legacy, err := sdk.Admin().GetMetaAction(ctx, bootstrapActionID, sdkclient.ConsistencyLinearizable)
	if err != nil || legacy.Outcome != apiv1.QueryOutcome_QUERY_OUTCOME_OK || legacy.Result != first {
		t.Fatalf("follower GetOperation 首次回执与 GetMetaAction 不一致：operation=%+v legacy=%+v err=%v", first, legacy, err)
	}
	if query.Observation.SourceNodeUID != leaderNodeUID || query.Observation.MetaGroupUID != description.MetaGroupUID ||
		query.Observation.Consistency != sdkclient.ConsistencyLinearizable || query.Observation.ReadIndex == 0 || query.Observation.ObservedTerm != leaderStatus.MetaStatus.Term ||
		query.Observation.AppliedIndex < query.Observation.ReadIndex || query.Observation.CommitIndex < query.Observation.AppliedIndex {
		t.Fatalf("follower GetOperation 未返回当时 Meta leader 的完整线性证明：observation=%+v leader=%s status=%+v", query.Observation, leaderNodeUID, leaderStatus.MetaStatus)
	}

	missing, err := sdk.Admin().GetOperation(ctx, "public-operation-not-present")
	if err != nil || missing.Outcome != apiv1.QueryOutcome_QUERY_OUTCOME_NOT_FOUND || missing.Operation != nil {
		t.Fatalf("follower seed missing ID 查询不是权威 NOT_FOUND：query=%+v err=%v", missing, err)
	}
	if missing.Observation.SourceNodeUID != leaderNodeUID || missing.Observation.MetaGroupUID != description.MetaGroupUID ||
		missing.Observation.Consistency != sdkclient.ConsistencyLinearizable || missing.Observation.ReadIndex == 0 ||
		missing.Observation.ObservedTerm != leaderStatus.MetaStatus.Term || missing.Observation.AppliedIndex < missing.Observation.ReadIndex ||
		missing.Observation.CommitIndex < missing.Observation.AppliedIndex {
		t.Fatalf("follower missing 查询未带当时 Meta leader 的完整线性证明：observation=%+v leader=%s status=%+v", missing.Observation, leaderNodeUID, leaderStatus.MetaStatus)
	}
}

func newPublicOperationSDK(t *testing.T, f publicRuntimeFixture) *sdkclient.Client {
	t.Helper()
	endpoints := f.runtime.PublicEndpoints()
	adminURL, err := url.Parse(endpoints.Admin)
	if err != nil || adminURL.Scheme != "https" {
		t.Fatalf("SDK Admin endpoint 无效：%q err=%v", endpoints.Admin, err)
	}
	clientURL, err := url.Parse(endpoints.Client)
	if err != nil || clientURL.Scheme != "https" {
		t.Fatalf("SDK Client endpoint 无效：%q err=%v", endpoints.Client, err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(f.options.CA) {
		t.Fatal("SDK 测试 CA 无法加载")
	}
	client, err := sdkclient.New(sdkclient.Config{
		Seeds:      []sdkclient.Endpoint{{Admin: adminURL.String(), Client: clientURL.String()}},
		ClusterUID: string(f.options.ClusterUID), APIKey: f.apiKey,
		TLS:         &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS13},
		MaxInflight: 8, ClaimSlots: 2, ExecutionSlots: 4,
		RPCTimeout: 8 * time.Second, DiscoveryTimeout: 8 * time.Second, ResolveTimeout: 8 * time.Second,
	})
	if err != nil {
		t.Fatalf("创建真实 SDK 失败：%v", err)
	}
	t.Cleanup(func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
		defer cancel()
		if err := client.Close(closeCtx); err != nil {
			t.Errorf("关闭真实 SDK 失败：%v", err)
		}
	})
	return client
}

func nilGetOperationResponse(message proto.Message) bool {
	if message == nil {
		return true
	}
	response, ok := message.(*apiv1.GetOperationResponse)
	return ok && response == nil
}

func grantOperationAuditRead(t *testing.T, f *publicRuntimeFixture, actionID string) {
	t.Helper()
	cluster := string(f.options.ClusterUID)
	grants := []*apiv1.RoleGrant{
		{Permission: apiv1.AdminPermission_ADMIN_PERMISSION_CLUSTER_INSPECT, ResourceKind: apiv1.AdminResourceKind_ADMIN_RESOURCE_KIND_CLUSTER},
		{Permission: apiv1.AdminPermission_ADMIN_PERMISSION_CLUSTER_CONFIGURE, ResourceKind: apiv1.AdminResourceKind_ADMIN_RESOURCE_KIND_CLUSTER},
		{Permission: apiv1.AdminPermission_ADMIN_PERMISSION_AUDIT_READ, ResourceKind: apiv1.AdminResourceKind_ADMIN_RESOURCE_KIND_CLUSTER},
		{Permission: apiv1.AdminPermission_ADMIN_PERMISSION_CREDENTIAL_MANAGE, ResourceKind: apiv1.AdminResourceKind_ADMIN_RESOURCE_KIND_CLUSTER},
		{Permission: apiv1.AdminPermission_ADMIN_PERMISSION_QUEUE_CONFIGURE, ResourceKind: apiv1.AdminResourceKind_ADMIN_RESOURCE_KIND_QUEUE, ResourceUid: "public-test-queue"},
		{Permission: apiv1.AdminPermission_ADMIN_PERMISSION_QUEUE_INSPECT, ResourceKind: apiv1.AdminResourceKind_ADMIN_RESOURCE_KIND_QUEUE, ResourceUid: "public-test-queue"},
		{Permission: apiv1.AdminPermission_ADMIN_PERMISSION_QUEUE_PUBLISH, ResourceKind: apiv1.AdminResourceKind_ADMIN_RESOURCE_KIND_QUEUE, ResourceUid: "public-test-queue"},
		{Permission: apiv1.AdminPermission_ADMIN_PERMISSION_QUEUE_CONSUME, ResourceKind: apiv1.AdminResourceKind_ADMIN_RESOURCE_KIND_QUEUE, ResourceUid: "public-test-queue"},
	}
	message, err := f.runtime.AdminRPC(f.ctx, f.adminSession(t), apiv1.Admin_UpsertRole_FullMethodName,
		&apiv1.UpsertRoleRequest{ClusterUid: cluster, RoleId: "public-test-inspector", ExpectedRevision: 1, Grants: grants, ActionId: actionID, Reason: "为 GetMetaAction 比较增加 audit.read"})
	if err != nil || message.(*apiv1.UpsertRoleResponse).GetResult().GetCode() != apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_APPLIED {
		t.Fatalf("扩展测试主体 audit.read 权限失败：response=%+v err=%v", message, err)
	}
	waitWorkflowEnforced(t, f, cluster, actionID)
}
