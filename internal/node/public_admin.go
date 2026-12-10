package node

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"sort"
	"time"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"github.com/dong123444/RivetMQ/internal/apicontract"
	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/dataquery"
	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metaraft"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/queue"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// AdminRPC 只暴露生成协议中登记的 typed Admin 方法。
func (r *Runtime) AdminRPC(ctx context.Context, session auth.Session, method string, request proto.Message) (proto.Message, error) {
	if ctx == nil || request == nil {
		return nil, adminInvalidRequest()
	}
	if want := adminRequestName(method); want == "" {
		return nil, adminMethodUnavailable()
	} else if string(request.ProtoReflect().Descriptor().FullName()) != want {
		return nil, adminInvalidRequest()
	}
	if err := apicontract.ValidateAdminRequest(request); err != nil {
		return nil, contractStatus(err)
	}
	switch method {
	case apiv1.Admin_BeginReplicaReplacement_FullMethodName:
		return r.publicBeginReplicaReplacement(ctx, session, request.(*apiv1.BeginReplicaReplacementRequest))
	case apiv1.Admin_EnrollDataNode_FullMethodName:
		wire, ok := request.(*apiv1.EnrollDataNodeRequest)
		if !ok {
			return nil, adminInvalidRequest()
		}
		return r.publicEnrollDataNode(ctx, session, wire)
	case apiv1.Admin_DescribeCluster_FullMethodName:
		wire, ok := request.(*apiv1.DescribeClusterRequest)
		if !ok {
			return nil, adminInvalidRequest()
		}
		return r.publicDescribeCluster(ctx, session, wire)
	case apiv1.Admin_DescribeQueue_FullMethodName:
		wire, ok := request.(*apiv1.DescribeQueueRequest)
		if !ok {
			return nil, adminInvalidRequest()
		}
		return r.publicDescribeQueue(ctx, session, wire)
	case apiv1.Admin_GetTask_FullMethodName, apiv1.Admin_LookupMessageIDs_FullMethodName,
		apiv1.Admin_ListTerminal_FullMethodName, apiv1.Admin_ListAudit_FullMethodName,
		apiv1.Admin_GetAdminAction_FullMethodName:
		return r.publicAdminDataQuery(ctx, session, method, request)
	case apiv1.Admin_CreateQueue_FullMethodName, apiv1.Admin_UpdateQueuePolicy_FullMethodName,
		apiv1.Admin_Redrive_FullMethodName, apiv1.Admin_ForceRedrive_FullMethodName,
		apiv1.Admin_Discard_FullMethodName, apiv1.Admin_UpsertRole_FullMethodName,
		apiv1.Admin_CreateCredential_FullMethodName, apiv1.Admin_RevokeCredential_FullMethodName,
		apiv1.Admin_ReplaceCredentialRoles_FullMethodName:
		return r.publicAdminMutation(ctx, session, method, request)
	case apiv1.Admin_GetMetaAction_FullMethodName, apiv1.Admin_GetMetaAudit_FullMethodName,
		apiv1.Admin_GetEnforcementStatus_FullMethodName, apiv1.Admin_GetPolicyRolloutStatus_FullMethodName:
		return r.publicAdminMetaQuery(ctx, session, method, request)
	case apiv1.Admin_GetMetaFormatSupport_FullMethodName:
		wire, ok := request.(*apiv1.GetMetaFormatSupportRequest)
		if !ok {
			return nil, adminInvalidRequest()
		}
		return r.publicGetMetaFormatSupport(ctx, session, wire)
	case apiv1.Admin_GetOperation_FullMethodName:
		wire, ok := request.(*apiv1.GetOperationRequest)
		if !ok {
			return nil, adminInvalidRequest()
		}
		return r.publicGetOperation(ctx, session, wire)
	case apiv1.Admin_GetPartitionStatus_FullMethodName, apiv1.Admin_GetQueueStatus_FullMethodName,
		apiv1.Admin_GetNodeStatus_FullMethodName:
		return r.publicAdminStatus(ctx, session, method, request)
	default:
		return nil, adminMethodUnavailable()
	}
}

func adminRequestName(method string) string {
	switch method {
	case apiv1.Admin_BeginReplicaReplacement_FullMethodName:
		return "rivetmq.api.v1.BeginReplicaReplacementRequest"
	case apiv1.Admin_EnrollDataNode_FullMethodName:
		return "rivetmq.api.v1.EnrollDataNodeRequest"
	case apiv1.Admin_DescribeCluster_FullMethodName:
		return "rivetmq.api.v1.DescribeClusterRequest"
	case apiv1.Admin_DescribeQueue_FullMethodName:
		return "rivetmq.api.v1.DescribeQueueRequest"
	case apiv1.Admin_GetTask_FullMethodName:
		return "rivetmq.api.v1.GetTaskRequest"
	case apiv1.Admin_LookupMessageIDs_FullMethodName:
		return "rivetmq.api.v1.LookupMessageIDsRequest"
	case apiv1.Admin_ListTerminal_FullMethodName:
		return "rivetmq.api.v1.ListTerminalRequest"
	case apiv1.Admin_ListAudit_FullMethodName:
		return "rivetmq.api.v1.ListAuditRequest"
	case apiv1.Admin_GetAdminAction_FullMethodName:
		return "rivetmq.api.v1.GetAdminActionRequest"
	case apiv1.Admin_CreateQueue_FullMethodName:
		return "rivetmq.api.v1.CreateQueueRequest"
	case apiv1.Admin_UpdateQueuePolicy_FullMethodName:
		return "rivetmq.api.v1.UpdateQueuePolicyRequest"
	case apiv1.Admin_Redrive_FullMethodName, apiv1.Admin_ForceRedrive_FullMethodName, apiv1.Admin_Discard_FullMethodName:
		return "rivetmq.api.v1.EntryAdminRequest"
	case apiv1.Admin_UpsertRole_FullMethodName:
		return "rivetmq.api.v1.UpsertRoleRequest"
	case apiv1.Admin_CreateCredential_FullMethodName:
		return "rivetmq.api.v1.CreateCredentialRequest"
	case apiv1.Admin_RevokeCredential_FullMethodName:
		return "rivetmq.api.v1.CredentialAdminRequest"
	case apiv1.Admin_ReplaceCredentialRoles_FullMethodName:
		return "rivetmq.api.v1.ReplaceCredentialRolesRequest"
	case apiv1.Admin_GetMetaAction_FullMethodName:
		return "rivetmq.api.v1.GetMetaActionRequest"
	case apiv1.Admin_GetOperation_FullMethodName:
		return "rivetmq.api.v1.GetOperationRequest"
	case apiv1.Admin_GetMetaAudit_FullMethodName:
		return "rivetmq.api.v1.GetMetaAuditRequest"
	case apiv1.Admin_GetEnforcementStatus_FullMethodName:
		return "rivetmq.api.v1.GetEnforcementStatusRequest"
	case apiv1.Admin_GetPolicyRolloutStatus_FullMethodName:
		return "rivetmq.api.v1.GetPolicyRolloutStatusRequest"
	case apiv1.Admin_GetMetaFormatSupport_FullMethodName:
		return "rivetmq.api.v1.GetMetaFormatSupportRequest"
	case apiv1.Admin_GetPartitionStatus_FullMethodName:
		return "rivetmq.api.v1.GetPartitionStatusRequest"
	case apiv1.Admin_GetQueueStatus_FullMethodName:
		return "rivetmq.api.v1.GetQueueStatusRequest"
	case apiv1.Admin_GetNodeStatus_FullMethodName:
		return "rivetmq.api.v1.GetNodeStatusRequest"
	default:
		return ""
	}
}

func (r *Runtime) publicBeginReplicaReplacement(ctx context.Context, session auth.Session, wire *apiv1.BeginReplicaReplacementRequest) (*apiv1.BeginReplicaReplacementResponse, error) {
	target, err := apicontract.NormalizeQueueTarget(wire.GetTarget())
	if err != nil {
		return nil, contractStatus(err)
	}
	in := meta.BeginReplicaReplacementInput{QueueUID: target.QueueUID, PartitionUID: target.PartitionUID, OwnerGroupUID: queue.OwnerGroupUID(wire.GetOwnerGroupUid()), ExpectedPlacementEpoch: target.PlacementEpoch, ExpectedQueueRevision: wire.GetExpectedQueueRevision(), ExpectedLifecycleEpoch: wire.GetExpectedLifecycleEpoch(), OldNodeUID: meta.NodeUID(wire.GetOldNodeUid()), OldReplicaID: wire.GetOldReplicaId(), TargetNodeUID: meta.NodeUID(wire.GetTargetNodeUid()), TargetReplicaID: wire.GetTargetReplicaId(), ExpectedTargetNodeRevision: wire.GetExpectedTargetNodeRevision()}
	copy(in.AttemptID[:], wire.GetAttemptId())
	if in.Validate() != nil {
		return nil, adminInvalidRequest()
	}
	command := meta.Command{Kind: meta.CmdBeginReplicaReplacement, ClusterUID: target.ClusterUID, MetaGroupUID: r.options.MetaGroupUID, Admin: publicAdminContext(session, wire.GetActionId(), wire.GetReason()), BeginReplicaReplacement: &in}
	result, err := r.proposeAdmin(ctx, session, command, wire.GetActionId(), string(in.QueueUID), "")
	if err != nil {
		return nil, err
	}
	return &apiv1.BeginReplicaReplacementResponse{Result: result}, nil
}

func adminInvalidRequest() error { return statusErrorInvalidArgument }

func adminMethodUnavailable() error { return statusErrorUnimplemented }

func (r *Runtime) publicAdminDataQuery(ctx context.Context, session auth.Session, method string, request proto.Message) (proto.Message, error) {
	target, query, err := apicontract.NormalizeDataQueryRequest(request)
	if err != nil {
		return nil, contractStatus(err)
	}
	var wireTarget *apiv1.QueueTarget
	switch wire := request.(type) {
	case *apiv1.GetTaskRequest:
		wireTarget = wire.GetTarget()
	case *apiv1.LookupMessageIDsRequest:
		wireTarget = wire.GetTarget()
	case *apiv1.ListTerminalRequest:
		wireTarget = wire.GetTarget()
	case *apiv1.ListAuditRequest:
		wireTarget = wire.GetTarget()
	case *apiv1.GetAdminActionRequest:
		wireTarget = wire.GetTarget()
	default:
		return nil, adminInvalidRequest()
	}
	var partitionDefinition meta.PartitionDefinition
	if query.Kind == dataquery.KindAudit || query.Kind == dataquery.KindAdminAction {
		target, partitionDefinition, err = r.resolvePublicAuditTarget(ctx, session, wireTarget)
	} else {
		target, partitionDefinition, err = r.resolvePublicDataQueryTarget(ctx, session, wireTarget, auth.Permission(meta.PermissionQueueInspect))
	}
	if err != nil {
		return nil, err
	}
	scope := logcodec.Scope{ClusterUID: string(target.ClusterUID), QueueUID: target.QueueUID, PartitionUID: target.PartitionUID, OwnerGroupUID: partitionDefinition.OwnerGroupUID}
	proof, err := r.ReadDataAuthorized(ctx, session, scope, query)
	if err != nil {
		return nil, publicOwnerStatus(err)
	}
	response, err := apicontract.MapDataQueryResponse(target, r.queryObservation(proof), query, proof.Value)
	if err != nil {
		return nil, status.Error(codes.Internal, "internal service error")
	}
	_ = method
	return response, nil
}

func (r *Runtime) publicAdminMutation(ctx context.Context, session auth.Session, method string, request proto.Message) (proto.Message, error) {
	switch wire := request.(type) {
	case *apiv1.CreateQueueRequest:
		definition, partitions, err := createQueueInput(wire)
		if err != nil {
			return nil, contractStatus(err)
		}
		command := meta.Command{Kind: meta.CmdCreateQueue, ClusterUID: meta.ClusterUID(wire.GetClusterUid()), MetaGroupUID: r.options.MetaGroupUID,
			Admin: publicAdminContext(session, wire.GetActionId(), wire.GetReason()), CreateQueue: &meta.CreateQueueInput{Definition: definition, Partitions: partitions}}
		result, err := r.proposeAdmin(ctx, session, command, wire.GetActionId(), string(definition.UID), "")
		if err != nil {
			return nil, err
		}
		return &apiv1.CreateQueueResponse{Result: result}, nil
	case *apiv1.UpdateQueuePolicyRequest:
		policy, err := taskPolicyFromProto(wire.GetPolicy())
		if err != nil {
			return nil, contractStatus(err)
		}
		command := meta.Command{Kind: meta.CmdUpdateQueuePolicy, ClusterUID: meta.ClusterUID(wire.GetClusterUid()), MetaGroupUID: r.options.MetaGroupUID,
			Admin: publicAdminContext(session, wire.GetActionId(), wire.GetReason()), UpdateQueuePolicy: &meta.UpdateQueuePolicyInput{QueueUID: queue.QueueUID(wire.GetQueueUid()), ExpectedRevision: wire.GetExpectedRevision(), Policy: policy}}
		result, err := r.proposeAdmin(ctx, session, command, wire.GetActionId(), wire.GetQueueUid(), "")
		if err != nil {
			return nil, err
		}
		response := &apiv1.UpdateQueuePolicyResponse{Result: result}
		if result.GetCode() == apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_APPLIED || result.GetCode() == apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_ALREADY_APPLIED {
			response.Rollout = &apiv1.AdminWorkflowStatus{ActionId: wire.GetActionId(), Code: apiv1.AdminWorkflowCode_ADMIN_WORKFLOW_CODE_PENDING, Revision: result.GetRevision(), AppliedIndex: result.GetAppliedPosition().GetIndex()}
		}
		return response, nil
	case *apiv1.EntryAdminRequest:
		return r.publicEntryAdmin(ctx, session, method, wire)
	case *apiv1.UpsertRoleRequest:
		role, expected, err := roleFromProto(wire)
		if err != nil {
			return nil, contractStatus(err)
		}
		command := meta.Command{Kind: meta.CmdUpsertRole, ClusterUID: meta.ClusterUID(wire.GetClusterUid()), MetaGroupUID: r.options.MetaGroupUID,
			Admin: publicAdminContext(session, wire.GetActionId(), wire.GetReason()), UpsertRole: &meta.UpsertRoleInput{Role: role, ExpectedRevision: expected}}
		result, err := r.proposeAdmin(ctx, session, command, wire.GetActionId(), "", "")
		if err != nil {
			return nil, err
		}
		// Role reducer 的通用 Result 不携带角色 revision；从同一 action 的已提交审计记录读取真实 AfterRole。
		if (result.GetCode() == apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_APPLIED || result.GetCode() == apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_ALREADY_APPLIED) && result.GetRevision() == 0 && result.GetAuditSequence() != 0 {
			proof, readErr := r.ReadMeta(ctx, metastore.Query{Kind: metastore.QueryAudit, AuditSequence: result.GetAuditSequence()})
			if readErr != nil || !proof.Value.Found || proof.Value.Audit == nil || proof.Value.Audit.Context.ActionID != meta.ActionID(wire.GetActionId()) || proof.Value.Audit.Kind != meta.CmdUpsertRole || proof.Value.Audit.AfterRole == nil {
				return nil, status.Error(codes.Internal, "internal service error")
			}
			result.Revision = proof.Value.Audit.AfterRole.Revision
		}
		return &apiv1.UpsertRoleResponse{Result: result}, nil
	case *apiv1.CreateCredentialRequest:
		result, apiKey, err := r.publicCreateCredential(ctx, session, wire)
		if err != nil {
			return nil, err
		}
		return &apiv1.CreateCredentialResponse{Result: result, KeyId: wire.GetKeyId(), ApiKey: apiKey}, nil
	case *apiv1.CredentialAdminRequest:
		command := meta.Command{ClusterUID: meta.ClusterUID(wire.GetClusterUid()), MetaGroupUID: r.options.MetaGroupUID,
			Admin: publicAdminContext(session, wire.GetActionId(), wire.GetReason()), Kind: meta.CmdRevokeCredential,
			RevokeCredential: &meta.RevokeCredentialInput{KeyID: meta.KeyID(wire.GetKeyId()), ExpectedRevision: wire.GetExpectedRevision()}}
		result, err := r.proposeAdmin(ctx, session, command, wire.GetActionId(), "", "")
		if err != nil {
			return nil, err
		}
		return &apiv1.CredentialAdminResponse{Result: result}, nil
	case *apiv1.ReplaceCredentialRolesRequest:
		roles := make([]meta.RoleID, len(wire.GetRoles()))
		for i := range roles {
			roles[i] = meta.RoleID(wire.GetRoles()[i])
		}
		sort.Slice(roles, func(i, j int) bool { return roles[i] < roles[j] })
		command := meta.Command{Kind: meta.CmdReplaceCredentialRoles, ClusterUID: meta.ClusterUID(wire.GetClusterUid()), MetaGroupUID: r.options.MetaGroupUID,
			Admin: publicAdminContext(session, wire.GetActionId(), wire.GetReason()), ReplaceCredentialRoles: &meta.ReplaceCredentialRolesInput{KeyID: meta.KeyID(wire.GetKeyId()), ExpectedRevision: wire.GetExpectedRevision(), Roles: roles}}
		result, err := r.proposeAdmin(ctx, session, command, wire.GetActionId(), "", "")
		if err != nil {
			return nil, err
		}
		return &apiv1.ReplaceCredentialRolesResponse{Result: result}, nil
	default:
		return nil, adminInvalidRequest()
	}
}

func (r *Runtime) publicEntryAdmin(ctx context.Context, session auth.Session, method string, wire *apiv1.EntryAdminRequest) (proto.Message, error) {
	var kind queue.CommandKind
	switch method {
	case apiv1.Admin_Redrive_FullMethodName:
		kind = queue.CmdRedrive
	case apiv1.Admin_ForceRedrive_FullMethodName:
		kind = queue.CmdForceRedrive
	case apiv1.Admin_Discard_FullMethodName:
		kind = queue.CmdDiscard
	default:
		return nil, adminInvalidRequest()
	}
	target, err := apicontract.NormalizeQueueTarget(wire.GetTarget())
	if err != nil {
		return nil, contractStatus(err)
	}
	if target.ClusterUID != meta.ClusterUID(r.options.ClusterUID) {
		return nil, status.Error(codes.InvalidArgument, "invalid target")
	}
	definition, scope, err := r.resolvePublicTarget(ctx, session, target, kind)
	if err != nil {
		return nil, err
	}
	placement := meta.PartitionDefinition{QueueUID: target.QueueUID, UID: target.PartitionUID, PlacementEpoch: target.PlacementEpoch, OwnerGroupUID: queue.OwnerGroupUID(scope.OwnerGroupUID)}
	result := &apiv1.AdminOperationResult{ActionId: wire.GetActionId(), ClusterUid: string(r.options.ClusterUID), OwnerGroupUid: string(placement.OwnerGroupUID), QueueUid: string(target.QueueUID)}
	if definition.LifecycleEpoch != wire.GetExpectedLifecycleEpoch() {
		result.Code = apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_REJECTED
		result.Revision = definition.Revision
		return &apiv1.EntryAdminResponse{Result: result}, nil
	}
	entryID := queue.EntryID{PartitionUID: queue.PartitionUID(wire.GetEntryId().GetPartitionUid()), Position: queue.Position{Index: wire.GetEntryId().GetPosition().GetIndex(), Ordinal: wire.GetEntryId().GetPosition().GetOrdinal()}}
	if entryID.PartitionUID != queue.PartitionUID(target.PartitionUID) {
		return nil, status.Error(codes.InvalidArgument, "invalid target")
	}
	admin := &queue.AdminInput{ExpectedState: queue.StateDLQ,
		Audit: queue.AuditContext{OwnerGroupUID: placement.OwnerGroupUID, ActionID: queue.ActionID(wire.GetActionId()), Principal: session.Principal(), Operation: kind,
			Target: queue.AdminTarget{QueueUID: queue.QueueUID(target.QueueUID), PartitionUID: entryID.PartitionUID, EntryID: entryID, Generation: wire.GetExpectedGeneration(), ExpectedState: queue.StateDLQ},
			Reason: wire.GetReason(), Source: "public-admin", Policy: queue.DefaultAuditPolicy(1)}}
	if kind == queue.CmdRedrive || kind == queue.CmdForceRedrive {
		admin.NewPolicy = definition.Policy
	}
	command := queue.Command{Kind: kind, QueueUID: queue.QueueUID(target.QueueUID), PartitionUID: entryID.PartitionUID, EntryID: entryID, Generation: wire.GetExpectedGeneration(), Admin: admin}
	operation, err := r.publicPropose(ctx, session, scope, target, command)
	if err != nil {
		return nil, err
	}
	if operation.GetCode() == apiv1.ResultCode_RESULT_CODE_NOT_LEADER {
		group, groupErr := r.dataGroup(scope)
		if groupErr != nil {
			result.Code = apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_NOT_READY
			return &apiv1.EntryAdminResponse{Result: result}, nil
		}
		state := group.runner.Status()
		if state.Enabled && !state.Leader && state.Term != 0 && state.Fault == "" {
			result.Code = apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_NOT_LEADER
			result.ObservedTerm = state.Term
		} else {
			result.Code = apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_NOT_READY
		}
		return &apiv1.EntryAdminResponse{Result: result}, nil
	}
	result.Code = adminOperationCodeFromQueue(operation.GetCode())
	result.AppliedPosition = operation.GetAppliedPosition()
	result.ActionId = operation.GetActionId()
	if result.Code == apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_APPLIED || result.Code == apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_ALREADY_APPLIED {
		sequence, readErr := r.readAppliedAdminActionSequence(ctx, scope, queue.ActionID(wire.GetActionId()), entryID, operation.GetGeneration(), operation)
		if readErr != nil {
			return nil, status.Error(codes.Unavailable, "service unavailable")
		}
		result.AuditSequence = uint64(sequence)
	}
	return &apiv1.EntryAdminResponse{Result: result}, nil
}

func (r *Runtime) resolvePublicAuditTarget(ctx context.Context, session auth.Session, wire *apiv1.QueueTarget) (apicontract.Target, meta.PartitionDefinition, error) {
	return r.resolvePublicDataQueryTarget(ctx, session, wire, auth.Permission(meta.PermissionAuditRead))
}

func (r *Runtime) readAppliedAdminActionSequence(ctx context.Context, scope logcodec.Scope, actionID queue.ActionID, entryID queue.EntryID, generation uint64, operation *apiv1.OperationResult) (queue.RetentionSequence, error) {
	if operation == nil || operation.GetAppliedPosition() == nil {
		return 0, auth.ErrAuthorityUnavailable
	}
	done, opCtx, err := r.beginDataOperation(ctx)
	if err != nil {
		return 0, err
	}
	defer done()
	release, err := r.reserveDataRead()
	if err != nil {
		return 0, err
	}
	defer release()
	group, err := r.dataGroup(scope)
	if err != nil {
		return 0, err
	}
	if err := r.ensureDataGroupAuthority(opCtx, group); err != nil {
		return 0, err
	}
	proof, err := group.runner.ReadData(opCtx, dataquery.Query{Kind: dataquery.KindAdminAction, Consistency: dataquery.ConsistencyLinearizable, ActionID: actionID})
	if err != nil {
		return 0, err
	}
	if proof.Scope != scope || proof.ReplicaID == 0 || proof.RunID == ([16]byte{}) || proof.RequestID == ([16]byte{}) || proof.LeaderSession == 0 || proof.RuntimeEpoch == 0 || proof.Consistency != dataquery.ConsistencyLinearizable || proof.ReadIndex == 0 || proof.AppliedIndex < proof.ReadIndex || proof.CommitIndex < proof.ReadIndex || proof.AppliedIndex > proof.CommitIndex {
		return 0, auth.ErrAuthorityUnavailable
	}
	action := proof.Value.Action
	wantPosition := queue.Position{Index: operation.GetAppliedPosition().GetIndex(), Ordinal: operation.GetAppliedPosition().GetOrdinal()}
	if action == nil || action.ActionID != actionID || action.OwnerGroupUID != queue.OwnerGroupUID(scope.OwnerGroupUID) || action.AuditSequence == 0 ||
		action.FirstResult.ActionID != actionID || action.FirstResult.EntryID != entryID || action.FirstResult.Generation != generation ||
		action.FirstResult.AppliedPosition != wantPosition {
		return 0, auth.ErrAuthorityUnavailable
	}
	return action.AuditSequence, nil
}

func adminOperationCodeFromQueue(code apiv1.ResultCode) apiv1.AdminOperationCode {
	switch code {
	case apiv1.ResultCode_RESULT_CODE_APPLIED:
		return apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_APPLIED
	case apiv1.ResultCode_RESULT_CODE_ALREADY_APPLIED:
		return apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_ALREADY_APPLIED
	case apiv1.ResultCode_RESULT_CODE_CONFLICT:
		return apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_CONFLICT
	case apiv1.ResultCode_RESULT_CODE_NOT_LEADER:
		return apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_NOT_LEADER
	case apiv1.ResultCode_RESULT_CODE_METADATA_UNAVAILABLE:
		return apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_NOT_READY
	case apiv1.ResultCode_RESULT_CODE_NODE_OVERLOADED:
		return apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_NODE_OVERLOADED
	case apiv1.ResultCode_RESULT_CODE_OUTCOME_UNKNOWN, apiv1.ResultCode_RESULT_CODE_UNSPECIFIED:
		return apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_UNKNOWN
	default:
		return apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_REJECTED
	}
}

func (r *Runtime) publicAdminMetaQuery(ctx context.Context, session auth.Session, method string, request proto.Message) (proto.Message, error) {
	switch wire := request.(type) {
	case *apiv1.GetMetaActionRequest:
		if wire.GetClusterUid() != string(r.options.ClusterUID) {
			return nil, status.Error(codes.InvalidArgument, "invalid cluster")
		}
		proof, err := r.readPublicMeta(ctx, session, metastore.Query{Kind: metastore.QueryAction, ActionID: meta.ActionID(wire.GetActionId())})
		if err != nil {
			return nil, err
		}
		response := &apiv1.GetMetaActionResponse{Observation: publicMetaObservationProto(r, proof), Outcome: apiv1.QueryOutcome_QUERY_OUTCOME_NOT_FOUND}
		if proof.Value.Found && proof.Value.Action != nil {
			response.Outcome = apiv1.QueryOutcome_QUERY_OUTCOME_OK
			response.Result = adminResultFromMeta(r.options.ClusterUID, r.options.MetaGroupUID, proof.Value.Action.FirstResult)
		}
		return response, nil
	case *apiv1.GetMetaAuditRequest:
		if wire.GetClusterUid() != string(r.options.ClusterUID) {
			return nil, status.Error(codes.InvalidArgument, "invalid cluster")
		}
		proof, err := r.readPublicMeta(ctx, session, metastore.Query{Kind: metastore.QueryAudit, AuditSequence: wire.GetAuditSequence()})
		if err != nil {
			return nil, err
		}
		response := &apiv1.GetMetaAuditResponse{Observation: publicMetaObservationProto(r, proof), Outcome: apiv1.QueryOutcome_QUERY_OUTCOME_NOT_FOUND}
		if proof.Value.Found && proof.Value.Audit != nil {
			audit := proof.Value.Audit
			response.Outcome = apiv1.QueryOutcome_QUERY_OUTCOME_OK
			response.Audit = &apiv1.MetaAuditSummary{AuditSequence: audit.Sequence, ActionId: string(audit.Context.ActionID), Principal: audit.Context.Principal, Reason: audit.Context.Reason, Operation: string(audit.Kind), Revision: audit.Result.Revision, Result: adminResultFromMeta(r.options.ClusterUID, r.options.MetaGroupUID, audit.Result), Position: &apiv1.Position{Index: audit.Position.Index, Ordinal: audit.Position.Ordinal}, QueueUid: string(audit.Result.QueueUID), NodeUid: string(audit.Result.NodeUID)}
			if audit.BeforeQueue != nil {
				response.Audit.BeforeRevision = audit.BeforeQueue.Revision
			}
			if audit.AfterQueue != nil {
				response.Audit.AfterRevision = audit.AfterQueue.Revision
			}
			if audit.BeforeNode != nil {
				response.Audit.BeforeRevision = audit.BeforeNode.Revision
			}
			if audit.AfterNode != nil {
				response.Audit.AfterRevision = audit.AfterNode.Revision
			}
		}
		return response, nil
	case *apiv1.GetEnforcementStatusRequest:
		if wire.GetClusterUid() != string(r.options.ClusterUID) {
			return nil, status.Error(codes.InvalidArgument, "invalid cluster")
		}
		cursor, err := decodeWorkflowCursor(wire.GetCursor(), metastore.QueryEnforcement, meta.ActionID(wire.GetActionId()))
		if err != nil {
			return nil, contractStatus(err)
		}
		proof, err := r.ReadEnforcementStatusAuthorized(ctx, session, meta.ActionID(wire.GetActionId()), wire.GetLimit(), cursor)
		if err != nil {
			return nil, publicOwnerStatus(err)
		}
		response, err := mapEnforcementResponse(r, proof, wire.GetActionId(), wire.GetLimit())
		if err != nil {
			return nil, status.Error(codes.Internal, "internal service error")
		}
		return response, nil
	case *apiv1.GetPolicyRolloutStatusRequest:
		if wire.GetClusterUid() != string(r.options.ClusterUID) {
			return nil, status.Error(codes.InvalidArgument, "invalid cluster")
		}
		cursor, err := decodeWorkflowCursor(wire.GetCursor(), metastore.QueryPolicyRollout, meta.ActionID(wire.GetActionId()))
		if err != nil {
			return nil, contractStatus(err)
		}
		proof, err := r.ReadPolicyRolloutStatusAuthorized(ctx, session, queue.QueueUID(wire.GetQueueUid()), meta.ActionID(wire.GetActionId()), wire.GetLimit(), cursor)
		if err != nil {
			return nil, publicOwnerStatus(err)
		}
		response, err := mapPolicyRolloutResponse(r, proof, wire.GetActionId(), wire.GetLimit())
		if err != nil {
			return nil, status.Error(codes.Internal, "internal service error")
		}
		return response, nil
	default:
		return nil, adminInvalidRequest()
	}
}

func publicAdminContext(session auth.Session, actionID, reason string) *meta.AdminContext {
	return &meta.AdminContext{ActionID: meta.ActionID(actionID), Principal: session.Principal(), Reason: reason, Source: "public-admin"}
}

func (r *Runtime) proposeAdmin(ctx context.Context, session auth.Session, command meta.Command, actionID, queueUID, nodeUID string) (*apiv1.AdminOperationResult, error) {
	base := &apiv1.AdminOperationResult{ActionId: actionID, ClusterUid: string(r.options.ClusterUID), OwnerGroupUid: string(r.options.MetaGroupUID), QueueUid: queueUID, NodeUid: nodeUID}
	status := r.MetaStatus()
	if !status.Ready || !status.Enabled {
		base.Code = apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_NOT_READY
		return base, nil
	}
	if !status.Leader || status.LeaderID == 0 {
		base.Code = apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_NOT_LEADER
		base.ObservedTerm = status.Term
		return base, nil
	}
	proposal, err := r.ProposeMetaAuthorized(ctx, session, command)
	if err != nil {
		switch {
		case errors.Is(err, metaraft.ErrUnknown):
			base.Code = apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_UNKNOWN
			return base, nil
		case errors.Is(err, metaraft.ErrNotLeader):
			base.Code = apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_NOT_LEADER
			base.ObservedTerm = r.MetaStatus().Term
			return base, nil
		case errors.Is(err, metaraft.ErrNotAdmitted), errors.Is(err, metaraft.ErrClosed):
			base.Code = apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_NOT_READY
			return base, nil
		default:
			return nil, publicOwnerStatus(err)
		}
	}
	select {
	case outcome, ok := <-proposal.Done:
		if !ok || outcome.Err != nil {
			base.Code = apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_UNKNOWN
			return base, nil
		}
		return adminResultFromMeta(r.options.ClusterUID, r.options.MetaGroupUID, outcome.Result), nil
	case <-ctx.Done():
		base.Code = apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_UNKNOWN
		return base, nil
	}
}

func adminResultFromMeta(cluster meta.ClusterUID, owner meta.MetaGroupUID, result meta.Result) *apiv1.AdminOperationResult {
	out := &apiv1.AdminOperationResult{Code: adminCodeFromMeta(result.Code), ActionId: string(result.ActionID), AuditSequence: result.AuditSequence,
		QueueUid: string(result.QueueUID), NodeUid: string(result.NodeUID), Revision: result.Revision, ClusterUid: string(cluster), OwnerGroupUid: string(owner)}
	if result.AppliedPosition.Index != 0 {
		out.AppliedPosition = &apiv1.Position{Index: result.AppliedPosition.Index, Ordinal: result.AppliedPosition.Ordinal}
	}
	return out
}

func publicMetaObservationProto(r *Runtime, proof metaraft.ReadProof) *apiv1.Observation {
	value := r.publicMetaObservation(proof)
	return &apiv1.Observation{MetaGroupUid: string(value.MetaGroupUID), SourceNodeUid: string(value.SourceNodeUID),
		ObservedTerm: value.Term, CommitIndex: value.Commit, AppliedIndex: value.Applied, ReadIndex: value.ReadIndex, Consistency: value.Consistency}
}

// Workflow cursor 固定版本、kind/action 摘要及 revision/applied index/offset，避免跨查询重绑定。
func decodeWorkflowCursor(raw []byte, kind metastore.QueryKind, action meta.ActionID) (*metastore.WorkflowCursor, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	if len(raw) != 54 || raw[0] != 1 {
		return nil, apicontract.ErrInvalidArgument
	}
	encodedKind, ok := workflowCursorKind(raw[1])
	if !ok || encodedKind != kind || kind != metastore.QueryEnforcement && kind != metastore.QueryPolicyRollout {
		return nil, apicontract.ErrInvalidArgument
	}
	if !bytes.Equal(raw[2:34], workflowCursorBinding(kind, action)) {
		return nil, apicontract.ErrInvalidArgument
	}
	cursor := &metastore.WorkflowCursor{Kind: encodedKind, ActionID: action, Revision: binary.BigEndian.Uint64(raw[34:42]), AppliedIndex: binary.BigEndian.Uint64(raw[42:50]), Offset: binary.BigEndian.Uint32(raw[50:54])}
	if cursor.ActionID == "" || cursor.Revision == 0 || cursor.AppliedIndex == 0 || cursor.Offset == 0 {
		return nil, apicontract.ErrInvalidArgument
	}
	return cursor, nil
}

func encodeWorkflowCursor(cursor *metastore.WorkflowCursor) []byte {
	if cursor == nil || cursor.ActionID == "" || cursor.Revision == 0 || cursor.AppliedIndex == 0 || cursor.Offset == 0 {
		return nil
	}
	kind, ok := workflowCursorKindByte(cursor.Kind)
	if !ok {
		return nil
	}
	raw := make([]byte, 54)
	raw[0], raw[1] = 1, kind
	copy(raw[2:34], workflowCursorBinding(cursor.Kind, cursor.ActionID))
	binary.BigEndian.PutUint64(raw[34:42], cursor.Revision)
	binary.BigEndian.PutUint64(raw[42:50], cursor.AppliedIndex)
	binary.BigEndian.PutUint32(raw[50:54], cursor.Offset)
	return raw
}

func workflowCursorBinding(kind metastore.QueryKind, action meta.ActionID) []byte {
	sum := sha256.Sum256([]byte(string(kind) + "\x00" + string(action)))
	return sum[:]
}

func workflowCursorKindByte(kind metastore.QueryKind) (byte, bool) {
	switch kind {
	case metastore.QueryEnforcement:
		return 1, true
	case metastore.QueryPolicyRollout:
		return 2, true
	default:
		return 0, false
	}
}

func workflowCursorKind(value byte) (metastore.QueryKind, bool) {
	switch value {
	case 1:
		return metastore.QueryEnforcement, true
	case 2:
		return metastore.QueryPolicyRollout, true
	default:
		return "", false
	}
}

func workflowCode(status meta.WorkflowStatus) apiv1.AdminWorkflowCode {
	switch status {
	case meta.WorkflowCommitted:
		return apiv1.AdminWorkflowCode_ADMIN_WORKFLOW_CODE_COMMITTED
	case meta.WorkflowEnforced:
		return apiv1.AdminWorkflowCode_ADMIN_WORKFLOW_CODE_ENFORCED
	case meta.WorkflowPending:
		return apiv1.AdminWorkflowCode_ADMIN_WORKFLOW_CODE_PENDING
	case meta.WorkflowConverged:
		return apiv1.AdminWorkflowCode_ADMIN_WORKFLOW_CODE_CONVERGED
	default:
		return apiv1.AdminWorkflowCode_ADMIN_WORKFLOW_CODE_UNSPECIFIED
	}
}

func mapEnforcementResponse(r *Runtime, proof metaraft.ReadProof, actionID string, limit uint32) (*apiv1.GetEnforcementStatusResponse, error) {
	page := proof.Value.EnforcementPage
	var revision, applied uint64
	var statusCode meta.WorkflowStatus
	var targetCount, missingCount uint32
	var missing []meta.ServiceInstanceID
	var next *metastore.WorkflowCursor
	if limit == 0 {
		record := proof.Value.Enforcement
		if record == nil || record.ActionID != meta.ActionID(actionID) || record.Validate() != nil {
			return nil, apicontract.ErrProtocol
		}
		revision, applied, statusCode = record.Revision, proof.AppliedIndex, record.Status()
		targetCount, missing = uint32(len(record.Targets)), record.MissingInstances()
		missingCount = uint32(len(missing))
	} else {
		if page == nil || page.ActionID != meta.ActionID(actionID) || page.Revision == 0 || page.AppliedIndex == 0 || page.AppliedIndex != proof.AppliedIndex || page.TargetCount < page.MissingCount || uint32(len(page.Missing)) > page.MissingCount {
			return nil, apicontract.ErrProtocol
		}
		revision, applied, statusCode, targetCount, missingCount, missing, next = page.Revision, page.AppliedIndex, page.Status, page.TargetCount, page.MissingCount, page.Missing, page.Next
	}
	response := &apiv1.GetEnforcementStatusResponse{Observation: publicMetaObservationProto(r, proof), Outcome: apiv1.QueryOutcome_QUERY_OUTCOME_OK,
		Status:      &apiv1.AdminWorkflowStatus{ActionId: actionID, Code: workflowCode(statusCode), Revision: revision, AppliedIndex: applied},
		TargetCount: targetCount, MissingCount: missingCount, Page: &apiv1.QueryPage{Cursor: encodeWorkflowCursor(next), HasMore: next != nil}}
	response.Missing = make([]*apiv1.MissingServiceInstance, 0, len(missing))
	for _, instance := range missing {
		response.Missing = append(response.Missing, &apiv1.MissingServiceInstance{NodeUid: string(instance.NodeUID), BootId: fmt.Sprintf("%x", instance.BootID), ServiceEpoch: instance.ServiceEpoch})
	}
	retirements := proof.Value.EnforcementRetirements
	if retirements != nil {
		if len(retirements.Items) > metastore.MaxEnforcementRetirementRows {
			return nil, apicontract.ErrProtocol
		}
		wire := &apiv1.EnforcementRetirementDetails{Truncated: retirements.Truncated}
		totalMissing := 0
		for _, item := range retirements.Items {
			if item.Instance.Validate() != nil || item.MissingCount < uint32(len(item.Missing)) {
				return nil, apicontract.ErrProtocol
			}
			switch item.Phase {
			case metastore.EnforcementRetirementPending:
				if item.CompletedAt != (queue.Position{}) {
					return nil, apicontract.ErrProtocol
				}
			case metastore.EnforcementRetirementFenced:
				if item.CompletedAt.Validate() != nil || item.CompletedAt.Index == 0 || item.MissingCount != 0 || len(item.Missing) != 0 {
					return nil, apicontract.ErrProtocol
				}
			case metastore.EnforcementRetirementStopped:
				if item.CompletedAt != (queue.Position{}) || item.MissingCount != 0 || len(item.Missing) != 0 {
					return nil, apicontract.ErrProtocol
				}
			default:
				return nil, apicontract.ErrProtocol
			}
			totalMissing += len(item.Missing)
			if totalMissing > metastore.MaxEnforcementRetirementScopes {
				return nil, apicontract.ErrProtocol
			}
			for _, scope := range item.Missing {
				if scope.Validate() != nil {
					return nil, apicontract.ErrProtocol
				}
			}
			mapped := &apiv1.EnforcementRetirement{NodeUid: string(item.Instance.NodeUID), BootId: fmt.Sprintf("%x", item.Instance.BootID), ServiceEpoch: item.Instance.ServiceEpoch, Phase: string(item.Phase), MissingCount: item.MissingCount}
			if item.CompletedAt.Index != 0 {
				mapped.CompletedAt = &apiv1.Position{Index: item.CompletedAt.Index, Ordinal: item.CompletedAt.Ordinal}
			}
			for _, scope := range item.Missing {
				mapped.Missing = append(mapped.Missing, &apiv1.MissingServiceScope{QueueUid: string(scope.QueueUID), PartitionUid: string(scope.PartitionUID), OwnerGroupUid: string(scope.OwnerGroupUID), LifecycleEpoch: scope.LifecycleEpoch, PlacementEpoch: scope.PlacementEpoch})
			}
			wire.Items = append(wire.Items, mapped)
		}
		response.Retirements = wire
	}
	if limit > 128 {
		return nil, apicontract.ErrInvalidArgument
	}
	return response, nil
}

func mapPolicyRolloutResponse(r *Runtime, proof metaraft.ReadProof, actionID string, limit uint32) (*apiv1.GetPolicyRolloutStatusResponse, error) {
	page := proof.Value.PolicyRolloutPage
	var revision, applied uint64
	var statusCode meta.WorkflowStatus
	var targetCount, missingCount uint32
	var missing []queue.PartitionUID
	var next *metastore.WorkflowCursor
	var commit queue.Position
	var definitionRevision uint64
	if limit == 0 {
		record := proof.Value.PolicyRollout
		if record == nil || record.ActionID != meta.ActionID(actionID) || record.Validate() != nil {
			return nil, apicontract.ErrProtocol
		}
		revision, applied, statusCode = record.Revision, proof.AppliedIndex, record.Status()
		targetCount, missing = uint32(len(record.Targets)), record.MissingPartitions()
		missingCount, commit, definitionRevision = uint32(len(missing)), record.CommitPosition, record.DefinitionRevision
	} else {
		if page == nil || page.ActionID != meta.ActionID(actionID) || page.Revision == 0 || page.AppliedIndex == 0 || page.AppliedIndex != proof.AppliedIndex || page.TargetCount < page.MissingCount || uint32(len(page.Missing)) > page.MissingCount || page.CommitPosition.Index == 0 {
			return nil, apicontract.ErrProtocol
		}
		revision, applied, statusCode, targetCount, missingCount, missing, next = page.Revision, page.AppliedIndex, page.Status, page.TargetCount, page.MissingCount, page.Missing, page.Next
		commit, definitionRevision = page.CommitPosition, page.DefinitionRevision
	}
	response := &apiv1.GetPolicyRolloutStatusResponse{Observation: publicMetaObservationProto(r, proof), Outcome: apiv1.QueryOutcome_QUERY_OUTCOME_OK,
		Status: &apiv1.AdminWorkflowStatus{ActionId: actionID, Code: workflowCode(statusCode), Revision: revision, AppliedIndex: applied},
		Page:   &apiv1.QueryPage{Cursor: encodeWorkflowCursor(next), HasMore: next != nil}, TargetCount: targetCount, MissingCount: missingCount,
		CommitPosition: &apiv1.Position{Index: commit.Index, Ordinal: commit.Ordinal}, DefinitionRevision: definitionRevision}
	response.PendingPartitionUids = make([]string, 0, len(missing))
	for _, partitionUID := range missing {
		response.PendingPartitionUids = append(response.PendingPartitionUids, string(partitionUID))
	}
	if limit > 128 {
		return nil, apicontract.ErrInvalidArgument
	}
	return response, nil
}

func adminCodeFromMeta(code meta.ResultCode) apiv1.AdminOperationCode {
	switch code {
	case meta.CodeApplied:
		return apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_APPLIED
	case meta.CodeAlreadyApplied:
		return apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_ALREADY_APPLIED
	case meta.CodeConflict:
		return apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_CONFLICT
	case meta.CodeStaleFence, meta.CodeNotFound, meta.CodeInvalidState, meta.CodeResourceLimit:
		return apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_REJECTED
	default:
		return apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_UNKNOWN
	}
}

func createQueueInput(wire *apiv1.CreateQueueRequest) (meta.QueueDefinition, []meta.PartitionDefinition, error) {
	policy, err := taskPolicyFromProto(wire.GetPolicy())
	if err != nil {
		return meta.QueueDefinition{}, nil, err
	}
	partitionWires := append([]*apiv1.QueuePartitionPlan(nil), wire.GetPartitions()...)
	sort.Slice(partitionWires, func(i, j int) bool { return partitionWires[i].GetPartitionUid() < partitionWires[j].GetPartitionUid() })
	definition := meta.QueueDefinition{UID: queue.QueueUID(wire.GetQueueUid()), Name: wire.GetName(), Revision: 1, Policy: policy, RF: uint8(wire.GetRf()),
		DevelopmentSingleNode: wire.GetDevSingleReplica(), LifecycleEpoch: 1, Mode: queue.ModeCreating, Partitions: make([]queue.PartitionUID, len(partitionWires))}
	partitions := make([]meta.PartitionDefinition, len(partitionWires))
	for i, partWire := range partitionWires {
		definition.Partitions[i] = queue.PartitionUID(partWire.GetPartitionUid())
		part := meta.PartitionDefinition{UID: queue.PartitionUID(partWire.GetPartitionUid()), QueueUID: definition.UID, OwnerGroupUID: queue.OwnerGroupUID(partWire.GetOwnerGroupUid()), PlacementEpoch: 1, State: meta.PartitionCreating,
			Replicas: make([]meta.ReplicaPlacement, len(partWire.GetReplicas()))}
		for j, replica := range partWire.GetReplicas() {
			part.Replicas[j] = meta.ReplicaPlacement{NodeUID: meta.NodeUID(replica.GetNodeUid()), ReplicaID: replica.GetReplicaId()}
		}
		sort.Slice(part.Replicas, func(i, j int) bool { return part.Replicas[i].ReplicaID < part.Replicas[j].ReplicaID })
		partitions[i] = part
	}
	if err := definition.Validate(); err != nil {
		return meta.QueueDefinition{}, nil, apicontract.ErrInvalidArgument
	}
	for i := range partitions {
		if err := partitions[i].ValidateFor(definition); err != nil {
			return meta.QueueDefinition{}, nil, apicontract.ErrInvalidArgument
		}
	}
	return definition, partitions, nil
}

func taskPolicyFromProto(wire *apiv1.TaskPolicy) (queue.TaskPolicySnapshot, error) {
	if wire == nil || wire.GetLeaseDurationNanos() > math.MaxInt64 || wire.GetRetryBaseDelayNanos() > math.MaxInt64 || wire.GetRetryMaxDelayNanos() > math.MaxInt64 || wire.GetTerminalResultRetentionNanos() > math.MaxInt64 || wire.GetRedriveCooldownNanos() > math.MaxInt64 {
		return queue.TaskPolicySnapshot{}, apicontract.ErrInvalidArgument
	}
	policy := queue.TaskPolicySnapshot{PolicyVersion: wire.GetPolicyVersion(), MaxDeliveryAttempts: wire.GetMaxDeliveryAttempts(), LeaseDuration: time.Duration(wire.GetLeaseDurationNanos()),
		RetryAlgorithm: wire.GetRetryAlgorithm(), RetryBaseDelay: time.Duration(wire.GetRetryBaseDelayNanos()), RetryMultiplier: wire.GetRetryMultiplier(),
		RetryMaxDelay: time.Duration(wire.GetRetryMaxDelayNanos()), TerminalResultRetention: time.Duration(wire.GetTerminalResultRetentionNanos()),
		RedriveCooldown: time.Duration(wire.GetRedriveCooldownNanos()), MaxMessageBytes: wire.GetMaxMessageBytes()}
	if err := policy.Validate(); err != nil {
		return queue.TaskPolicySnapshot{}, apicontract.ErrInvalidArgument
	}
	return policy, nil
}

func roleFromProto(wire *apiv1.UpsertRoleRequest) (meta.RoleRecord, uint64, error) {
	expected := wire.GetExpectedRevision()
	if expected == math.MaxUint64 {
		return meta.RoleRecord{}, 0, apicontract.ErrInvalidArgument
	}
	role := meta.RoleRecord{ID: meta.RoleID(wire.GetRoleId()), Revision: expected + 1, Grants: make([]meta.Grant, len(wire.GetGrants()))}
	for i, grant := range wire.GetGrants() {
		permission, ok := permissionFromProto(grant.GetPermission())
		if !ok {
			return meta.RoleRecord{}, 0, apicontract.ErrInvalidArgument
		}
		resource := meta.Resource{ClusterUID: meta.ClusterUID(wire.GetClusterUid())}
		switch grant.GetResourceKind() {
		case apiv1.AdminResourceKind_ADMIN_RESOURCE_KIND_CLUSTER:
			resource.Kind = meta.ResourceCluster
		case apiv1.AdminResourceKind_ADMIN_RESOURCE_KIND_QUEUE:
			resource.Kind, resource.QueueUID = meta.ResourceQueue, queue.QueueUID(grant.GetResourceUid())
		default:
			return meta.RoleRecord{}, 0, apicontract.ErrInvalidArgument
		}
		role.Grants[i] = meta.Grant{Permission: permission, Resource: resource}
	}
	sort.Slice(role.Grants, func(i, j int) bool {
		if role.Grants[i].Permission != role.Grants[j].Permission {
			return role.Grants[i].Permission < role.Grants[j].Permission
		}
		if role.Grants[i].Resource.Kind != role.Grants[j].Resource.Kind {
			return role.Grants[i].Resource.Kind < role.Grants[j].Resource.Kind
		}
		return role.Grants[i].Resource.QueueUID < role.Grants[j].Resource.QueueUID
	})
	if err := role.Validate(); err != nil {
		return meta.RoleRecord{}, 0, apicontract.ErrInvalidArgument
	}
	return role, expected, nil
}

func permissionFromProto(value apiv1.AdminPermission) (meta.Permission, bool) {
	switch value {
	case apiv1.AdminPermission_ADMIN_PERMISSION_QUEUE_PUBLISH:
		return meta.PermissionQueuePublish, true
	case apiv1.AdminPermission_ADMIN_PERMISSION_QUEUE_CONSUME:
		return meta.PermissionQueueConsume, true
	case apiv1.AdminPermission_ADMIN_PERMISSION_QUEUE_INSPECT:
		return meta.PermissionQueueInspect, true
	case apiv1.AdminPermission_ADMIN_PERMISSION_QUEUE_REDRIVE:
		return meta.PermissionQueueRedrive, true
	case apiv1.AdminPermission_ADMIN_PERMISSION_QUEUE_REDRIVE_FORCE:
		return meta.PermissionQueueRedriveForce, true
	case apiv1.AdminPermission_ADMIN_PERMISSION_QUEUE_DISCARD:
		return meta.PermissionQueueDiscard, true
	case apiv1.AdminPermission_ADMIN_PERMISSION_QUEUE_CONFIGURE:
		return meta.PermissionQueueConfigure, true
	case apiv1.AdminPermission_ADMIN_PERMISSION_CLUSTER_INSPECT:
		return meta.PermissionClusterInspect, true
	case apiv1.AdminPermission_ADMIN_PERMISSION_CLUSTER_CONFIGURE:
		return meta.PermissionClusterConfigure, true
	case apiv1.AdminPermission_ADMIN_PERMISSION_CLUSTER_REPAIR:
		return meta.PermissionClusterRepair, true
	case apiv1.AdminPermission_ADMIN_PERMISSION_CLUSTER_MEMBERSHIP:
		return meta.PermissionClusterMembership, true
	case apiv1.AdminPermission_ADMIN_PERMISSION_AUDIT_READ:
		return meta.PermissionAuditRead, true
	case apiv1.AdminPermission_ADMIN_PERMISSION_CREDENTIAL_MANAGE:
		return meta.PermissionCredentialManage, true
	default:
		return "", false
	}
}

func (r *Runtime) publicCreateCredential(ctx context.Context, session auth.Session, wire *apiv1.CreateCredentialRequest) (*apiv1.AdminOperationResult, string, error) {
	if !r.MetaStatus().Ready || !r.MetaStatus().Leader {
		result, err := r.proposeAdmin(ctx, session, meta.Command{}, wire.GetActionId(), "", "")
		return result, "", err
	}
	roles := make([]meta.RoleID, len(wire.GetRoles()))
	for i := range roles {
		roles[i] = meta.RoleID(wire.GetRoles()[i])
	}
	sort.Slice(roles, func(i, j int) bool { return roles[i] < roles[j] })
	var secretKey auth.GeneratedKey
	var credential meta.CredentialRecord
	var foundHistory bool
	local, err := r.meta.Load().ReadLocal(ctx, metastore.Query{Kind: metastore.QueryAction, ActionID: meta.ActionID(wire.GetActionId())})
	if err != nil {
		return nil, "", publicOwnerStatus(err)
	}
	if local.Value.Found && local.Value.Action != nil {
		foundHistory = true
		auditRead, readErr := r.meta.Load().ReadLocal(ctx, metastore.Query{Kind: metastore.QueryAudit, AuditSequence: local.Value.Action.AuditSequence})
		if readErr != nil || !auditRead.Value.Found || auditRead.Value.Audit == nil {
			return nil, "", status.Error(codes.Unavailable, "service unavailable")
		}
		audit := auditRead.Value.Audit
		if audit.Kind != meta.CmdCreateCredential || audit.Context.ActionID != meta.ActionID(wire.GetActionId()) || audit.Context.Principal != session.Principal() || audit.Context.Reason != wire.GetReason() || audit.AfterCredential == nil || audit.AfterCredential.ID != meta.KeyID(wire.GetKeyId()) || audit.AfterCredential.Principal != wire.GetPrincipal() || !sameRoleIDs(audit.AfterCredential.Roles, roles) {
			// 不在本地历史分支直接泄露 action 是否存在；走 owner 授权与幂等裁决，且本次永不返回密钥。
			credential, secretKey, err = r.newCredentialCandidate(ctx, wire, roles)
			if err != nil {
				return nil, "", err
			}
		} else {
			credential = audit.AfterCredential.Clone()
		}
	} else {
		credential, secretKey, err = r.newCredentialCandidate(ctx, wire, roles)
		if err != nil {
			return nil, "", err
		}
	}
	command := meta.Command{Kind: meta.CmdCreateCredential, ClusterUID: meta.ClusterUID(wire.GetClusterUid()), MetaGroupUID: r.options.MetaGroupUID,
		Admin: publicAdminContext(session, wire.GetActionId(), wire.GetReason()), CreateCredential: &meta.CreateCredentialInput{Credential: credential}}
	result, err := r.proposeAdmin(ctx, session, command, wire.GetActionId(), "", "")
	if err != nil {
		secretKey.Discard()
		return nil, "", err
	}
	if secretKey.ID() == "" {
		return result, "", nil
	}
	if result.GetCode() == apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_APPLIED && !foundHistory {
		return result, secretKey.Reveal(), nil
	}
	secretKey.Discard()
	return result, "", nil
}

func (r *Runtime) newCredentialCandidate(ctx context.Context, wire *apiv1.CreateCredentialRequest, roles []meta.RoleID) (meta.CredentialRecord, auth.GeneratedKey, error) {
	secretKey, err := auth.GenerateKeyForID(wire.GetKeyId())
	if err != nil {
		return meta.CredentialRecord{}, auth.GeneratedKey{}, contractStatus(apicontract.ErrInvalidArgument)
	}
	runner := r.meta.Load()
	if runner == nil {
		secretKey.Discard()
		return meta.CredentialRecord{}, auth.GeneratedKey{}, status.Error(codes.Unavailable, "service unavailable")
	}
	claim := r.serviceClaim.Load()
	if claim == nil {
		secretKey.Discard()
		return meta.CredentialRecord{}, auth.GeneratedKey{}, status.Error(codes.Unavailable, "service unavailable")
	}
	query := metastore.Query{Kind: metastore.QueryAuthSnapshot, Authority: &metastore.AuthorityQuery{Claim: *claim, Use: meta.AuthorityManagement, Instance: securityInstance(r), PublicKey: r.sessionSigner.PublicKey()}}
	securityRead, readErr := runner.ReadLocal(ctx, query)
	if readErr != nil || !securityRead.Value.Found || securityRead.Value.AuthSnapshot == nil {
		secretKey.Discard()
		return meta.CredentialRecord{}, auth.GeneratedKey{}, status.Error(codes.Unavailable, "service unavailable")
	}
	epoch := securityRead.Value.AuthSnapshot.Security.Epoch
	if epoch == math.MaxUint64 {
		secretKey.Discard()
		return meta.CredentialRecord{}, auth.GeneratedKey{}, status.Error(codes.ResourceExhausted, "resource exhausted")
	}
	credential := meta.CredentialRecord{ID: meta.KeyID(wire.GetKeyId()), SecretHash: secretKey.Hash(), Principal: wire.GetPrincipal(), Roles: append([]meta.RoleID(nil), roles...), Status: meta.CredentialActive, Revision: 1, SecurityEpoch: epoch + 1}
	return credential, secretKey, nil
}

func sameRoleIDs(a, b []meta.RoleID) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

var (
	statusErrorInvalidArgument = status.Error(codes.InvalidArgument, "invalid request")
	statusErrorUnimplemented   = status.Error(codes.Unimplemented, "operation unavailable")
)
