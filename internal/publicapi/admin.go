package publicapi

import (
	"context"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
)

type adminService struct {
	apiv1.UnimplementedAdminServer
	Backend Backend
}

func (s *adminService) BeginReplicaReplacement(ctx context.Context, in *apiv1.BeginReplicaReplacementRequest) (*apiv1.BeginReplicaReplacementResponse, error) {
	out := new(apiv1.BeginReplicaReplacementResponse)
	if err := callBackend(ctx, s.Backend, true, apiv1.Admin_BeginReplicaReplacement_FullMethodName, in, out); err != nil {
		return nil, err
	}
	return out, nil
}

func (s *adminService) DescribeCluster(ctx context.Context, in *apiv1.DescribeClusterRequest) (*apiv1.DescribeClusterResponse, error) {
	out := new(apiv1.DescribeClusterResponse)
	if err := callBackend(ctx, s.Backend, true, "/rivetmq.api.v1.Admin/DescribeCluster", in, out); err != nil {
		return nil, err
	}
	return out, nil
}
func (s *adminService) DescribeQueue(ctx context.Context, in *apiv1.DescribeQueueRequest) (*apiv1.DescribeQueueResponse, error) {
	out := new(apiv1.DescribeQueueResponse)
	if err := callBackend(ctx, s.Backend, true, "/rivetmq.api.v1.Admin/DescribeQueue", in, out); err != nil {
		return nil, err
	}
	return out, nil
}
func (s *adminService) GetTask(ctx context.Context, in *apiv1.GetTaskRequest) (*apiv1.GetTaskResponse, error) {
	out := new(apiv1.GetTaskResponse)
	if err := callBackend(ctx, s.Backend, true, "/rivetmq.api.v1.Admin/GetTask", in, out); err != nil {
		return nil, err
	}
	return out, nil
}
func (s *adminService) LookupMessageIDs(ctx context.Context, in *apiv1.LookupMessageIDsRequest) (*apiv1.LookupMessageIDsResponse, error) {
	out := new(apiv1.LookupMessageIDsResponse)
	if err := callBackend(ctx, s.Backend, true, "/rivetmq.api.v1.Admin/LookupMessageIDs", in, out); err != nil {
		return nil, err
	}
	return out, nil
}
func (s *adminService) ListTerminal(ctx context.Context, in *apiv1.ListTerminalRequest) (*apiv1.ListTerminalResponse, error) {
	out := new(apiv1.ListTerminalResponse)
	if err := callBackend(ctx, s.Backend, true, "/rivetmq.api.v1.Admin/ListTerminal", in, out); err != nil {
		return nil, err
	}
	return out, nil
}
func (s *adminService) ListAudit(ctx context.Context, in *apiv1.ListAuditRequest) (*apiv1.ListAuditResponse, error) {
	out := new(apiv1.ListAuditResponse)
	if err := callBackend(ctx, s.Backend, true, "/rivetmq.api.v1.Admin/ListAudit", in, out); err != nil {
		return nil, err
	}
	return out, nil
}
func (s *adminService) GetAdminAction(ctx context.Context, in *apiv1.GetAdminActionRequest) (*apiv1.GetAdminActionResponse, error) {
	out := new(apiv1.GetAdminActionResponse)
	if err := callBackend(ctx, s.Backend, true, "/rivetmq.api.v1.Admin/GetAdminAction", in, out); err != nil {
		return nil, err
	}
	return out, nil
}
func (s *adminService) CreateQueue(ctx context.Context, in *apiv1.CreateQueueRequest) (*apiv1.CreateQueueResponse, error) {
	out := new(apiv1.CreateQueueResponse)
	if err := callBackend(ctx, s.Backend, true, "/rivetmq.api.v1.Admin/CreateQueue", in, out); err != nil {
		return nil, err
	}
	return out, nil
}
func (s *adminService) UpdateQueuePolicy(ctx context.Context, in *apiv1.UpdateQueuePolicyRequest) (*apiv1.UpdateQueuePolicyResponse, error) {
	out := new(apiv1.UpdateQueuePolicyResponse)
	if err := callBackend(ctx, s.Backend, true, "/rivetmq.api.v1.Admin/UpdateQueuePolicy", in, out); err != nil {
		return nil, err
	}
	return out, nil
}
func (s *adminService) Redrive(ctx context.Context, in *apiv1.EntryAdminRequest) (*apiv1.EntryAdminResponse, error) {
	out := new(apiv1.EntryAdminResponse)
	if err := callBackend(ctx, s.Backend, true, "/rivetmq.api.v1.Admin/Redrive", in, out); err != nil {
		return nil, err
	}
	return out, nil
}
func (s *adminService) ForceRedrive(ctx context.Context, in *apiv1.EntryAdminRequest) (*apiv1.EntryAdminResponse, error) {
	out := new(apiv1.EntryAdminResponse)
	if err := callBackend(ctx, s.Backend, true, "/rivetmq.api.v1.Admin/ForceRedrive", in, out); err != nil {
		return nil, err
	}
	return out, nil
}
func (s *adminService) Discard(ctx context.Context, in *apiv1.EntryAdminRequest) (*apiv1.EntryAdminResponse, error) {
	out := new(apiv1.EntryAdminResponse)
	if err := callBackend(ctx, s.Backend, true, "/rivetmq.api.v1.Admin/Discard", in, out); err != nil {
		return nil, err
	}
	return out, nil
}
func (s *adminService) UpsertRole(ctx context.Context, in *apiv1.UpsertRoleRequest) (*apiv1.UpsertRoleResponse, error) {
	out := new(apiv1.UpsertRoleResponse)
	if err := callBackend(ctx, s.Backend, true, "/rivetmq.api.v1.Admin/UpsertRole", in, out); err != nil {
		return nil, err
	}
	return out, nil
}
func (s *adminService) CreateCredential(ctx context.Context, in *apiv1.CreateCredentialRequest) (*apiv1.CreateCredentialResponse, error) {
	out := new(apiv1.CreateCredentialResponse)
	if err := callBackend(ctx, s.Backend, true, "/rivetmq.api.v1.Admin/CreateCredential", in, out); err != nil {
		return nil, err
	}
	return out, nil
}
func (s *adminService) RevokeCredential(ctx context.Context, in *apiv1.CredentialAdminRequest) (*apiv1.CredentialAdminResponse, error) {
	out := new(apiv1.CredentialAdminResponse)
	if err := callBackend(ctx, s.Backend, true, "/rivetmq.api.v1.Admin/RevokeCredential", in, out); err != nil {
		return nil, err
	}
	return out, nil
}
func (s *adminService) ReplaceCredentialRoles(ctx context.Context, in *apiv1.ReplaceCredentialRolesRequest) (*apiv1.ReplaceCredentialRolesResponse, error) {
	out := new(apiv1.ReplaceCredentialRolesResponse)
	if err := callBackend(ctx, s.Backend, true, "/rivetmq.api.v1.Admin/ReplaceCredentialRoles", in, out); err != nil {
		return nil, err
	}
	return out, nil
}
func (s *adminService) GetMetaAction(ctx context.Context, in *apiv1.GetMetaActionRequest) (*apiv1.GetMetaActionResponse, error) {
	out := new(apiv1.GetMetaActionResponse)
	if err := callBackend(ctx, s.Backend, true, "/rivetmq.api.v1.Admin/GetMetaAction", in, out); err != nil {
		return nil, err
	}
	return out, nil
}
func (s *adminService) GetMetaAudit(ctx context.Context, in *apiv1.GetMetaAuditRequest) (*apiv1.GetMetaAuditResponse, error) {
	out := new(apiv1.GetMetaAuditResponse)
	if err := callBackend(ctx, s.Backend, true, "/rivetmq.api.v1.Admin/GetMetaAudit", in, out); err != nil {
		return nil, err
	}
	return out, nil
}

func (s *adminService) GetOperation(ctx context.Context, in *apiv1.GetOperationRequest) (*apiv1.GetOperationResponse, error) {
	out := new(apiv1.GetOperationResponse)
	if err := callBackend(ctx, s.Backend, true, apiv1.Admin_GetOperation_FullMethodName, in, out); err != nil {
		return nil, err
	}
	return out, nil
}

func (s *adminService) GetMetaFormatSupport(ctx context.Context, in *apiv1.GetMetaFormatSupportRequest) (*apiv1.GetMetaFormatSupportResponse, error) {
	out := new(apiv1.GetMetaFormatSupportResponse)
	if err := callBackend(ctx, s.Backend, true, apiv1.Admin_GetMetaFormatSupport_FullMethodName, in, out); err != nil {
		return nil, err
	}
	return out, nil
}

func (s *adminService) GetEnforcementStatus(ctx context.Context, in *apiv1.GetEnforcementStatusRequest) (*apiv1.GetEnforcementStatusResponse, error) {
	out := new(apiv1.GetEnforcementStatusResponse)
	if err := callBackend(ctx, s.Backend, true, "/rivetmq.api.v1.Admin/GetEnforcementStatus", in, out); err != nil {
		return nil, err
	}
	return out, nil
}
func (s *adminService) GetPolicyRolloutStatus(ctx context.Context, in *apiv1.GetPolicyRolloutStatusRequest) (*apiv1.GetPolicyRolloutStatusResponse, error) {
	out := new(apiv1.GetPolicyRolloutStatusResponse)
	if err := callBackend(ctx, s.Backend, true, "/rivetmq.api.v1.Admin/GetPolicyRolloutStatus", in, out); err != nil {
		return nil, err
	}
	return out, nil
}
func (s *adminService) GetPartitionStatus(ctx context.Context, in *apiv1.GetPartitionStatusRequest) (*apiv1.GetPartitionStatusResponse, error) {
	out := new(apiv1.GetPartitionStatusResponse)
	if err := callBackend(ctx, s.Backend, true, "/rivetmq.api.v1.Admin/GetPartitionStatus", in, out); err != nil {
		return nil, err
	}
	return out, nil
}
func (s *adminService) GetQueueStatus(ctx context.Context, in *apiv1.GetQueueStatusRequest) (*apiv1.GetQueueStatusResponse, error) {
	out := new(apiv1.GetQueueStatusResponse)
	if err := callBackend(ctx, s.Backend, true, "/rivetmq.api.v1.Admin/GetQueueStatus", in, out); err != nil {
		return nil, err
	}
	return out, nil
}
func (s *adminService) GetNodeStatus(ctx context.Context, in *apiv1.GetNodeStatusRequest) (*apiv1.GetNodeStatusResponse, error) {
	out := new(apiv1.GetNodeStatusResponse)
	if err := callBackend(ctx, s.Backend, true, "/rivetmq.api.v1.Admin/GetNodeStatus", in, out); err != nil {
		return nil, err
	}
	return out, nil
}

var _ apiv1.AdminServer = (*adminService)(nil)

func (s *adminService) EnrollDataNode(ctx context.Context, in *apiv1.EnrollDataNodeRequest) (*apiv1.EnrollDataNodeResponse, error) {
	out := new(apiv1.EnrollDataNodeResponse)
	if err := callBackend(ctx, s.Backend, true, apiv1.Admin_EnrollDataNode_FullMethodName, in, out); err != nil {
		return nil, err
	}
	return out, nil
}
