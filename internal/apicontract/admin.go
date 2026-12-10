package apicontract

import (
	"strings"
	"unicode"
	"unicode/utf8"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"google.golang.org/protobuf/proto"
)

const MaxAdminRequestBytes = 64 << 10

// ValidateAdminRequest 为固定 Admin 方法做递归 protobuf 白名单、消息大小和字段约束检查。
// 具体领域对象仍由调用方映射到 meta/queue 类型后执行其完整 Validate。
func ValidateAdminRequest(message proto.Message) error {
	if message == nil {
		return newError(ErrorKindInvalidArgument, "admin.request")
	}
	if uint64(proto.Size(message)) > MaxAdminRequestBytes {
		return budgetError("admin.request", uint64(proto.Size(message)), MaxAdminRequestBytes)
	}
	if err := rejectUnknown(message); err != nil {
		return err
	}
	validIdentity := func(value string) bool { return validAdminText(value, 1, 128) }
	validAction := func(action, reason string) bool {
		return validAdminText(action, 1, 128) && validAdminText(reason, 1, 1024)
	}
	switch wire := message.(type) {
	case *apiv1.EnrollDataNodeRequest:
		_, err := NormalizeEnrollmentRequest(wire)
		return err
	case *apiv1.DescribeClusterRequest:
		_, err := NormalizeDescribeClusterRequest(wire)
		return err
	case *apiv1.DescribeQueueRequest:
		_, _, _, err := NormalizeDescribeQueueRequest(wire)
		return err
	case *apiv1.GetTaskRequest, *apiv1.LookupMessageIDsRequest, *apiv1.ListTerminalRequest, *apiv1.ListAuditRequest, *apiv1.GetAdminActionRequest:
		_, _, err := NormalizeDataQueryRequest(message)
		return err
	case *apiv1.CreateQueueRequest:
		if !validIdentity(wire.GetClusterUid()) || !validIdentity(wire.GetQueueUid()) || !validAdminText(wire.GetName(), 1, 128) || wire.GetRf() == 0 || wire.GetRf() > 7 || wire.GetPolicy() == nil || len(wire.GetPartitions()) == 0 || len(wire.GetPartitions()) > 1024 || !validAction(wire.GetActionId(), wire.GetReason()) {
			return newError(ErrorKindInvalidArgument, "admin.create_queue")
		}
		for _, partition := range wire.GetPartitions() {
			if partition == nil || !validIdentity(partition.GetPartitionUid()) || !validIdentity(partition.GetOwnerGroupUid()) || len(partition.GetReplicas()) != int(wire.GetRf()) {
				return newError(ErrorKindInvalidArgument, "admin.create_queue.partitions")
			}
			for _, replica := range partition.GetReplicas() {
				if replica == nil || !validIdentity(replica.GetNodeUid()) || replica.GetReplicaId() == 0 {
					return newError(ErrorKindInvalidArgument, "admin.create_queue.replicas")
				}
			}
		}
		return nil
	case *apiv1.UpdateQueuePolicyRequest:
		if !validIdentity(wire.GetClusterUid()) || !validIdentity(wire.GetQueueUid()) || wire.GetExpectedRevision() == 0 || wire.GetPolicy() == nil || !validAction(wire.GetActionId(), wire.GetReason()) {
			return newError(ErrorKindInvalidArgument, "admin.update_queue_policy")
		}
		return nil
	case *apiv1.BeginReplicaReplacementRequest:
		if _, err := NormalizeQueueTarget(wire.GetTarget()); err != nil {
			return err
		}
		if !validIdentity(wire.GetOwnerGroupUid()) || !validIdentity(wire.GetOldNodeUid()) || !validIdentity(wire.GetTargetNodeUid()) || wire.GetOldNodeUid() == wire.GetTargetNodeUid() || wire.GetOldReplicaId() == 0 || wire.GetTargetReplicaId() == 0 || wire.GetOldReplicaId() == wire.GetTargetReplicaId() || wire.GetExpectedQueueRevision() == 0 || wire.GetExpectedLifecycleEpoch() == 0 || wire.GetExpectedTargetNodeRevision() == 0 || len(wire.GetAttemptId()) != 16 || !validAction(wire.GetActionId(), wire.GetReason()) {
			return newError(ErrorKindInvalidArgument, "admin.begin_replica_replacement")
		}
		return nil
	case *apiv1.EntryAdminRequest:
		if _, err := NormalizeQueueTarget(wire.GetTarget()); err != nil {
			return err
		}
		entry := wire.GetEntryId()
		if entry == nil || entry.GetPosition() == nil || !validIdentity(entry.GetPartitionUid()) || entry.GetPosition().GetIndex() == 0 || entry.GetPartitionUid() != wire.GetTarget().GetPartitionUid() || wire.GetExpectedLifecycleEpoch() == 0 || !validAction(wire.GetActionId(), wire.GetReason()) {
			return newError(ErrorKindInvalidArgument, "admin.entry_action")
		}
		return nil
	case *apiv1.UpsertRoleRequest:
		if !validIdentity(wire.GetClusterUid()) || !validIdentity(wire.GetRoleId()) || !validAction(wire.GetActionId(), wire.GetReason()) || len(wire.GetGrants()) == 0 || len(wire.GetGrants()) > 256 {
			return newError(ErrorKindInvalidArgument, "admin.upsert_role")
		}
		for _, grant := range wire.GetGrants() {
			if grant == nil || !validAdminPermission(grant.GetPermission()) || !validAdminGrantResource(grant.GetPermission(), grant.GetResourceKind(), grant.GetResourceUid()) {
				return newError(ErrorKindInvalidArgument, "admin.upsert_role.grants")
			}
		}
		return nil
	case *apiv1.CreateCredentialRequest:
		if !validIdentity(wire.GetClusterUid()) || !validKeyID(wire.GetKeyId()) || !validAdminText(wire.GetPrincipal(), 1, 256) || len(wire.GetRoles()) == 0 || len(wire.GetRoles()) > 32 || !validAction(wire.GetActionId(), wire.GetReason()) {
			return newError(ErrorKindInvalidArgument, "admin.create_credential")
		}
		seen := make(map[string]struct{}, len(wire.GetRoles()))
		for _, role := range wire.GetRoles() {
			if !validIdentity(role) {
				return newError(ErrorKindInvalidArgument, "admin.create_credential.roles")
			}
			if _, exists := seen[role]; exists {
				return newError(ErrorKindInvalidArgument, "admin.create_credential.roles")
			}
			seen[role] = struct{}{}
		}
		return nil
	case *apiv1.CredentialAdminRequest:
		if !validIdentity(wire.GetClusterUid()) || !validKeyID(wire.GetKeyId()) || wire.GetExpectedRevision() == 0 || !validAction(wire.GetActionId(), wire.GetReason()) {
			return newError(ErrorKindInvalidArgument, "admin.credential")
		}
		return nil
	case *apiv1.ReplaceCredentialRolesRequest:
		if !validIdentity(wire.GetClusterUid()) || !validKeyID(wire.GetKeyId()) || wire.GetExpectedRevision() == 0 || len(wire.GetRoles()) == 0 || len(wire.GetRoles()) > 32 || !validAction(wire.GetActionId(), wire.GetReason()) {
			return newError(ErrorKindInvalidArgument, "admin.replace_credential_roles")
		}
		return validateRoleIDs(wire.GetRoles())
	case *apiv1.GetMetaActionRequest:
		if !validIdentity(wire.GetClusterUid()) || !validIdentity(wire.GetActionId()) || !validConsistency(wire.GetConsistency()) {
			return newError(ErrorKindInvalidArgument, "admin.get_meta_action")
		}
		return nil
	case *apiv1.GetMetaAuditRequest:
		if !validIdentity(wire.GetClusterUid()) || wire.GetAuditSequence() == 0 || !validConsistency(wire.GetConsistency()) {
			return newError(ErrorKindInvalidArgument, "admin.get_meta_audit")
		}
		return nil
	case *apiv1.GetOperationRequest:
		if !validIdentity(wire.GetClusterUid()) || !validIdentity(wire.GetOperationId()) {
			return newError(ErrorKindInvalidArgument, "admin.get_operation")
		}
		return nil
	case *apiv1.GetMetaFormatSupportRequest:
		if !validIdentity(wire.GetClusterUid()) {
			return newError(ErrorKindInvalidArgument, "admin.get_meta_format_support")
		}
		return nil
	case *apiv1.GetEnforcementStatusRequest:
		if !validIdentity(wire.GetClusterUid()) || !validIdentity(wire.GetActionId()) || !validConsistency(wire.GetConsistency()) || wire.GetLimit() > 128 || len(wire.GetCursor()) > 4096 {
			return newError(ErrorKindInvalidArgument, "admin.enforcement_status")
		}
		return nil
	case *apiv1.GetPolicyRolloutStatusRequest:
		if !validIdentity(wire.GetClusterUid()) || !validIdentity(wire.GetQueueUid()) || !validIdentity(wire.GetActionId()) || !validConsistency(wire.GetConsistency()) || wire.GetLimit() > 128 || len(wire.GetCursor()) > 4096 {
			return newError(ErrorKindInvalidArgument, "admin.policy_rollout_status")
		}
		return nil
	case *apiv1.GetPartitionStatusRequest:
		if _, err := NormalizeQueueTarget(wire.GetTarget()); err != nil || !validConsistency(wire.GetConsistency()) {
			return newError(ErrorKindInvalidArgument, "admin.partition_status")
		}
		return nil
	case *apiv1.GetQueueStatusRequest:
		if !validIdentity(wire.GetClusterUid()) || !validIdentity(wire.GetQueueUid()) || !validConsistency(wire.GetConsistency()) {
			return newError(ErrorKindInvalidArgument, "admin.queue_status")
		}
		return nil
	case *apiv1.GetNodeStatusRequest:
		if !validIdentity(wire.GetClusterUid()) {
			return newError(ErrorKindInvalidArgument, "admin.node_status")
		}
		return nil
	default:
		return newError(ErrorKindInvalidArgument, "admin.request_type")
	}
}

func validAdminText(value string, minimum, maximum int) bool {
	if !utf8.ValidString(value) || len(value) < minimum || len(value) > maximum || strings.TrimSpace(value) != value {
		return false
	}
	for _, character := range value {
		if unicode.IsControl(character) {
			return false
		}
	}
	return true
}

func validKeyID(value string) bool {
	if len(value) != 32 {
		return false
	}
	for _, character := range value {
		if character < '0' || character > '9' {
			if character < 'a' || character > 'f' {
				return false
			}
		}
	}
	return true
}

func validateRoleIDs(roles []string) error {
	seen := make(map[string]struct{}, len(roles))
	for _, role := range roles {
		if !validAdminText(role, 1, 128) {
			return newError(ErrorKindInvalidArgument, "admin.roles")
		}
		if _, exists := seen[role]; exists {
			return newError(ErrorKindInvalidArgument, "admin.roles")
		}
		seen[role] = struct{}{}
	}
	return nil
}

func validAdminPermission(value apiv1.AdminPermission) bool {
	return value >= apiv1.AdminPermission_ADMIN_PERMISSION_QUEUE_PUBLISH && value <= apiv1.AdminPermission_ADMIN_PERMISSION_CREDENTIAL_MANAGE
}

func validAdminGrantResource(permission apiv1.AdminPermission, kind apiv1.AdminResourceKind, uid string) bool {
	queuePermission := permission >= apiv1.AdminPermission_ADMIN_PERMISSION_QUEUE_PUBLISH && permission <= apiv1.AdminPermission_ADMIN_PERMISSION_QUEUE_CONFIGURE
	clusterPermission := permission >= apiv1.AdminPermission_ADMIN_PERMISSION_CLUSTER_INSPECT && permission <= apiv1.AdminPermission_ADMIN_PERMISSION_CLUSTER_MEMBERSHIP || permission == apiv1.AdminPermission_ADMIN_PERMISSION_CREDENTIAL_MANAGE
	auditPermission := permission == apiv1.AdminPermission_ADMIN_PERMISSION_AUDIT_READ
	if queuePermission && kind != apiv1.AdminResourceKind_ADMIN_RESOURCE_KIND_QUEUE || clusterPermission && kind != apiv1.AdminResourceKind_ADMIN_RESOURCE_KIND_CLUSTER || auditPermission && kind != apiv1.AdminResourceKind_ADMIN_RESOURCE_KIND_CLUSTER && kind != apiv1.AdminResourceKind_ADMIN_RESOURCE_KIND_QUEUE {
		return false
	}
	switch kind {
	case apiv1.AdminResourceKind_ADMIN_RESOURCE_KIND_CLUSTER:
		return uid == ""
	case apiv1.AdminResourceKind_ADMIN_RESOURCE_KIND_QUEUE:
		return validAdminText(uid, 1, 128)
	default:
		return false
	}
}

func validConsistency(value apiv1.Consistency) bool {
	return value == apiv1.Consistency_CONSISTENCY_EVENTUAL || value == apiv1.Consistency_CONSISTENCY_LINEARIZABLE
}
