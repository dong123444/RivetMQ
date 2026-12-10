package auth

import (
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/queue"
)

// Session 是 Gate 认证后签发的 opaque 身份票据，其字段不可由包外伪造。
type Session struct {
	claim              meta.ServiceClaim
	keyID              meta.KeyID
	principal          string
	securityEpoch      uint64
	credentialRevision uint64
	instance           meta.ServiceInstanceID
}

func (Session) String() string   { return "Session{[REDACTED]}" }
func (Session) GoString() string { return "Session{[REDACTED]}" }

// Principal 返回审计用主体标识，不授予权限。
func (s Session) Principal() string { return s.principal }

// KeyID 返回会话绑定的凭据 ID。
func (s Session) KeyID() meta.KeyID { return s.keyID }

// ServiceNodeUID 返回会话签发时绑定的节点，供分区读取区分授权失效范围。
func (s Session) ServiceNodeUID() meta.NodeUID { return s.instance.NodeUID }

// Permission 代表服务端从实际命令推导出的单项权限。
type Permission meta.Permission

// AdmissionScope 由服务端 owner 从真实命令和资源来源选择，不能直接来自客户端。
type AdmissionScope uint8

const (
	ScopeData AdmissionScope = iota + 1
	ScopeMeta
	ScopeCluster
	ScopeDelivery
)

// ResourceRequest 明确请求授权的资源集合。
type ResourceRequest struct {
	Scope          AdmissionScope
	QueueUIDs      []queue.QueueUID
	PartitionUID   queue.PartitionUID
	OwnerGroupUID  queue.OwnerGroupUID
	LifecycleEpoch uint64
	Operation      queue.CommandKind
	Cluster        bool
	Permission     Permission
}

// Admission 是最终同步追加前的授权需求。
type Admission struct {
	Scope          AdmissionScope
	QueueUID       queue.QueueUID
	OwnerGroupUID  queue.OwnerGroupUID
	PartitionUID   queue.PartitionUID
	LifecycleEpoch uint64
	Operation      queue.CommandKind
	Permission     Permission // 单权限兼容项；外部命令须使用 Permissions。
	Permissions    []Permission
}

// CheckAdmission 根据安装快照重新计算当前有效权限。
func CheckAdmission(snapshot Snapshot, session Session, admission Admission, identity InstanceIdentity) error {
	if !identityClaimMatches(identity) || snapshot.Claim != identity.Claim || snapshot.Use != identity.Use {
		return ErrAuthorityUnavailable
	}
	if identity.Claim != (meta.ServiceClaim{}) {
		management := admission.Scope == ScopeMeta || admission.Scope == ScopeCluster
		if management != (identity.Use == meta.AuthorityManagement) {
			return ErrPermissionDenied
		}
	}
	if identity.Claim != (meta.ServiceClaim{}) && session.claim != identity.Claim {
		return ErrUnauthenticated
	}
	if session.keyID == "" || session.instance != identity.Instance || session.principal == "" {
		return ErrUnauthenticated
	}
	if snapshot.Security.Epoch != session.securityEpoch {
		return ErrUnauthenticated
	}
	credential, ok := findCredential(snapshot.Credentials, session.keyID)
	if !ok || credential.Status != meta.CredentialActive || credential.Revision != session.credentialRevision {
		return ErrUnauthenticated
	}
	permissions := append([]Permission(nil), admission.Permissions...)
	if len(permissions) == 0 && admission.Permission != "" {
		permissions = append(permissions, admission.Permission)
	}
	switch admission.Scope {
	case ScopeData:
		if admission.QueueUID == "" {
			return ErrPermissionDenied
		}
		resource, ok := findResource(snapshot.Resources, admission.QueueUID)
		if !ok {
			return ErrAuthorityUnavailable
		}
		if !resource.Found || resource.Tombstone || resource.Mode == queue.ModeCreating || resource.Mode == queue.ModeDeleted || resource.LifecycleEpoch != admission.LifecycleEpoch || admission.OwnerGroupUID == "" || admission.PartitionUID == "" || !resourceBindingMatches(resource, admission.PartitionUID, admission.OwnerGroupUID) {
			return ErrPermissionDenied
		}
		if admission.Operation != "" {
			derived, err := PermissionsForQueueCommand(admission.Operation)
			if err != nil || len(permissions) != 0 && !equalPermissions(permissions, derived) || !operationAllowed(resource.Mode, admission.Operation) {
				return ErrPermissionDenied
			}
			permissions = derived
		} else {
			if len(permissions) == 0 {
				return ErrPermissionDenied
			}
			for _, permission := range permissions {
				if permission != Permission(meta.PermissionQueueInspect) && permission != Permission(meta.PermissionAuditRead) {
					return ErrPermissionDenied
				}
			}
		}
	case ScopeDelivery:
		if admission.QueueUID == "" || admission.Operation != "" || admission.OwnerGroupUID == "" || admission.PartitionUID == "" || admission.LifecycleEpoch == 0 || len(admission.Permissions) != 0 || admission.Permission != Permission(meta.PermissionQueueConsume) {
			return ErrPermissionDenied
		}
		resource, ok := findResource(snapshot.Resources, admission.QueueUID)
		if !ok {
			return ErrAuthorityUnavailable
		}
		if !resource.Found || resource.Tombstone || resource.Mode == queue.ModeCreating || resource.Mode == queue.ModeDeleted || resource.LifecycleEpoch != admission.LifecycleEpoch || !resourceBindingMatches(resource, admission.PartitionUID, admission.OwnerGroupUID) {
			return ErrPermissionDenied
		}
		permissions = []Permission{Permission(meta.PermissionQueueConsume)}
	case ScopeMeta:
		if admission.QueueUID == "" || admission.Operation != "" || admission.OwnerGroupUID != "" || admission.PartitionUID != "" || admission.LifecycleEpoch != 0 || len(permissions) == 0 {
			return ErrPermissionDenied
		}
		if _, ok := findResource(snapshot.Resources, admission.QueueUID); !ok {
			return ErrAuthorityUnavailable
		}
		for _, permission := range permissions {
			if permission != Permission(meta.PermissionQueueConfigure) && permission != Permission(meta.PermissionQueueInspect) && permission != Permission(meta.PermissionAuditRead) {
				return ErrPermissionDenied
			}
		}
	case ScopeCluster:
		if admission.QueueUID != "" || admission.OwnerGroupUID != "" || admission.PartitionUID != "" || admission.LifecycleEpoch != 0 || admission.Operation != "" || len(permissions) == 0 {
			return ErrPermissionDenied
		}
	default:
		return ErrPermissionDenied
	}
	for _, permission := range permissions {
		if err := checkGrant(snapshot, credential, permission, admission.QueueUID); err != nil {
			return err
		}
	}
	return nil
}

func findResource(resources []AuthResource, uid queue.QueueUID) (AuthResource, bool) {
	for _, resource := range resources {
		if resource.QueueUID == uid {
			return resource, true
		}
	}
	return AuthResource{}, false
}

func resourceBindingMatches(resource AuthResource, partition queue.PartitionUID, owner queue.OwnerGroupUID) bool {
	for _, binding := range resource.Bindings {
		if binding.PartitionUID == partition && binding.OwnerGroupUID == owner {
			return true
		}
	}
	return false
}

func equalPermissions(a, b []Permission) bool {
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

func operationAllowed(mode queue.QueueMode, operation queue.CommandKind) bool {
	switch mode {
	case queue.ModeActive:
		return true
	case queue.ModePausedPublish:
		return operation != queue.CmdPublish && operation != queue.CmdPublishBatch
	case queue.ModePausedClaim:
		return operation != queue.CmdClaim
	case queue.ModePausedAll:
		switch operation {
		case queue.CmdPublish, queue.CmdPublishBatch, queue.CmdClaim, queue.CmdRedrive, queue.CmdForceRedrive:
			return false
		default:
			return operation == queue.CmdRenew || operation == queue.CmdACK || operation == queue.CmdRetryableNACK || operation == queue.CmdPermanentNACK || operation == queue.CmdACKBatch || operation == queue.CmdRenewBatch || operation == queue.CmdNACKBatch || operation == queue.CmdDiscard
		}
	case queue.ModeDraining:
		return operation != queue.CmdPublish && operation != queue.CmdPublishBatch
	default:
		return false
	}
}

func checkGrant(snapshot Snapshot, credential meta.CredentialRecord, permission Permission, queueUID queue.QueueUID) error {
	if !knownAuthPermission(meta.Permission(permission)) {
		return ErrPermissionDenied
	}
	roles := make(map[meta.RoleID]meta.RoleRecord, len(snapshot.Roles))
	for _, role := range snapshot.Roles {
		roles[role.ID] = role
	}
	for _, roleID := range credential.Roles {
		role, ok := roles[roleID]
		if !ok {
			continue
		}
		for _, grant := range role.Grants {
			if grant.Permission != meta.Permission(permission) || grant.Resource.ClusterUID != snapshot.ClusterUID {
				continue
			}
			if queueUID == "" && grant.Resource.Kind == meta.ResourceCluster || queueUID != "" && grant.Resource.Kind == meta.ResourceQueue && grant.Resource.QueueUID == queueUID {
				return nil
			}
		}
	}
	return ErrPermissionDenied
}

func knownAuthPermission(permission meta.Permission) bool {
	switch permission {
	case meta.PermissionQueuePublish, meta.PermissionQueueConsume, meta.PermissionQueueInspect, meta.PermissionQueueRedrive, meta.PermissionQueueRedriveForce, meta.PermissionQueueDiscard, meta.PermissionQueueConfigure, meta.PermissionClusterInspect, meta.PermissionClusterConfigure, meta.PermissionClusterRepair, meta.PermissionClusterMembership, meta.PermissionAuditRead, meta.PermissionCredentialManage:
		return true
	default:
		return false
	}
}

// PermissionsForQueueCommand 从实际 Queue 命令推导外部授权要求；内部命令拒绝。
func PermissionsForQueueCommand(kind queue.CommandKind) ([]Permission, error) {
	switch kind {
	case queue.CmdPublish:
		return []Permission{Permission(meta.PermissionQueuePublish)}, nil
	case queue.CmdPublishBatch:
		return []Permission{Permission(meta.PermissionQueuePublish)}, nil
	case queue.CmdClaim, queue.CmdRenew, queue.CmdACK, queue.CmdRetryableNACK, queue.CmdPermanentNACK:
		return []Permission{Permission(meta.PermissionQueueConsume)}, nil
	case queue.CmdACKBatch, queue.CmdRenewBatch, queue.CmdNACKBatch:
		return []Permission{Permission(meta.PermissionQueueConsume)}, nil
	case queue.CmdRedrive:
		return []Permission{Permission(meta.PermissionQueueRedrive)}, nil
	case queue.CmdForceRedrive:
		return []Permission{Permission(meta.PermissionQueueRedrive), Permission(meta.PermissionQueueRedriveForce)}, nil
	case queue.CmdDiscard:
		return []Permission{Permission(meta.PermissionQueueDiscard)}, nil
	default:
		return nil, ErrPermissionDenied
	}
}

func findCredential(credentials []meta.CredentialRecord, id meta.KeyID) (meta.CredentialRecord, bool) {
	for _, credential := range credentials {
		if credential.ID == id {
			return credential, true
		}
	}
	return meta.CredentialRecord{}, false
}
