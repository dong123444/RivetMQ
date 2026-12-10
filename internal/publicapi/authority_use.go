package publicapi

import (
	"errors"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/meta"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// methodAuthorityUse由服务端固定协议选择，不接受客户端声明或按服务名推断。
func methodAuthorityUse(method string) (meta.AuthorityUse, bool) {
	switch method {
	case apiv1.Client_Publish_FullMethodName, apiv1.Client_PublishBatch_FullMethodName,
		apiv1.Client_Claim_FullMethodName, apiv1.Client_ACK_FullMethodName,
		apiv1.Client_NACK_FullMethodName, apiv1.Client_Renew_FullMethodName,
		apiv1.Client_AckBatch_FullMethodName, apiv1.Client_NackBatch_FullMethodName,
		apiv1.Client_RenewBatch_FullMethodName, apiv1.Client_GetDeliveryStatus_FullMethodName,
		apiv1.Admin_Redrive_FullMethodName, apiv1.Admin_ForceRedrive_FullMethodName,
		apiv1.Admin_Discard_FullMethodName, apiv1.Admin_GetTask_FullMethodName,
		apiv1.Admin_LookupMessageIDs_FullMethodName, apiv1.Admin_ListTerminal_FullMethodName,
		apiv1.Admin_ListAudit_FullMethodName, apiv1.Admin_GetAdminAction_FullMethodName:
		return meta.AuthorityData, true
	case apiv1.Admin_EnrollDataNode_FullMethodName, apiv1.Admin_BeginReplicaReplacement_FullMethodName, apiv1.Admin_DescribeCluster_FullMethodName, apiv1.Admin_DescribeQueue_FullMethodName,
		apiv1.Admin_CreateQueue_FullMethodName, apiv1.Admin_UpdateQueuePolicy_FullMethodName,
		apiv1.Admin_UpsertRole_FullMethodName, apiv1.Admin_CreateCredential_FullMethodName,
		apiv1.Admin_RevokeCredential_FullMethodName, apiv1.Admin_ReplaceCredentialRoles_FullMethodName,
		apiv1.Admin_GetMetaAction_FullMethodName, apiv1.Admin_GetMetaAudit_FullMethodName,
		apiv1.Admin_GetOperation_FullMethodName, apiv1.Admin_GetEnforcementStatus_FullMethodName,
		apiv1.Admin_GetPolicyRolloutStatus_FullMethodName, apiv1.Admin_GetMetaFormatSupport_FullMethodName,
		apiv1.Admin_GetPartitionStatus_FullMethodName, apiv1.Admin_GetQueueStatus_FullMethodName,
		apiv1.Admin_GetNodeStatus_FullMethodName:
		return meta.AuthorityManagement, true
	default:
		return 0, false
	}
}

// authenticationError不把证明失效或容量不足伪装成RBAC拒绝。
func authenticationError(err error) error {
	switch {
	case errors.Is(err, auth.ErrUnauthenticated):
		return status.Error(codes.Unauthenticated, "invalid API key")
	case errors.Is(err, auth.ErrPermissionDenied):
		return status.Error(codes.PermissionDenied, "API key is not authorized")
	case errors.Is(err, auth.ErrResourceLimit):
		return status.Error(codes.ResourceExhausted, "authentication capacity exhausted")
	default:
		return status.Error(codes.Unavailable, "authority unavailable")
	}
}
