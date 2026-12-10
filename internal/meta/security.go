package meta

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"sort"
	"strings"

	"github.com/dong123444/RivetMQ/internal/queue"
)

type KeyID string
type RoleID string
type Permission string
type ResourceKind string
type CredentialStatus string

const (
	ResourceCluster   ResourceKind     = "CLUSTER"
	ResourceQueue     ResourceKind     = "QUEUE"
	CredentialActive  CredentialStatus = "ACTIVE"
	CredentialRevoked CredentialStatus = "REVOKED"

	PermissionQueuePublish      Permission = "queue.publish"
	PermissionQueueConsume      Permission = "queue.consume"
	PermissionQueueInspect      Permission = "queue.inspect"
	PermissionQueueRedrive      Permission = "queue.redrive"
	PermissionQueueRedriveForce Permission = "queue.redrive.force"
	PermissionQueueDiscard      Permission = "queue.discard"
	PermissionQueueConfigure    Permission = "queue.configure"
	PermissionClusterInspect    Permission = "cluster.inspect"
	PermissionClusterConfigure  Permission = "cluster.configure"
	PermissionClusterRepair     Permission = "cluster.repair"
	PermissionClusterMembership Permission = "cluster.membership"
	PermissionAuditRead         Permission = "audit.read"
	PermissionCredentialManage  Permission = "credential.manage"
)

const (
	maxSecurityCredentials = 1024
	maxSecurityRoles       = 128
	maxCredentialRoles     = 32
	maxSecurityGrants      = 256
	maxSecurityTotalGrants = 4096
	maxServiceInstances    = 4096
	maxWorkflowTargets     = 4096
)

type Resource struct {
	Kind       ResourceKind
	ClusterUID ClusterUID
	QueueUID   queue.QueueUID
}

func (r Resource) Validate() error {
	if err := validateMetaText(string(r.ClusterUID), 1, 128); err != nil {
		return errors.New("Resource ClusterUID 无效: " + err.Error())
	}
	switch r.Kind {
	case ResourceCluster:
		if r.QueueUID != "" {
			return errors.New("cluster Resource 不能携带 QueueUID")
		}
	case ResourceQueue:
		if err := validateMetaText(string(r.QueueUID), 1, 128); err != nil {
			return errors.New("Resource QueueUID 无效: " + err.Error())
		}
	default:
		return errors.New("Resource kind 未知")
	}
	return nil
}

type Grant struct {
	Permission Permission
	Resource   Resource
}

func (g Grant) Validate() error {
	if !knownPermission(g.Permission) {
		return errors.New("权限未知")
	}
	if err := g.Resource.Validate(); err != nil {
		return err
	}
	if g.Permission == PermissionAuditRead {
		if g.Resource.Kind != ResourceCluster && g.Resource.Kind != ResourceQueue {
			return errors.New("audit.read 资源类型无效")
		}
		return nil
	}
	if strings.HasPrefix(string(g.Permission), "queue.") {
		if g.Resource.Kind != ResourceQueue {
			return errors.New("queue.* 权限必须绑定精确 QueueUID")
		}
		return nil
	}
	if g.Resource.Kind != ResourceCluster {
		return errors.New("cluster.* 与 credential.manage 必须绑定 ClusterUID")
	}
	return nil
}

func knownPermission(p Permission) bool {
	switch p {
	case PermissionQueuePublish, PermissionQueueConsume, PermissionQueueInspect, PermissionQueueRedrive, PermissionQueueRedriveForce, PermissionQueueDiscard, PermissionQueueConfigure, PermissionClusterInspect, PermissionClusterConfigure, PermissionClusterRepair, PermissionClusterMembership, PermissionAuditRead, PermissionCredentialManage:
		return true
	default:
		return false
	}
}

func grantLess(a, b Grant) bool {
	if a.Permission != b.Permission {
		return a.Permission < b.Permission
	}
	if a.Resource.Kind != b.Resource.Kind {
		return a.Resource.Kind < b.Resource.Kind
	}
	if a.Resource.ClusterUID != b.Resource.ClusterUID {
		return a.Resource.ClusterUID < b.Resource.ClusterUID
	}
	return a.Resource.QueueUID < b.Resource.QueueUID
}

type RoleRecord struct {
	ID       RoleID
	Revision uint64
	Grants   []Grant
}

func (r RoleRecord) Validate() error {
	if err := validateMetaText(string(r.ID), 1, 128); err != nil {
		return errors.New("RoleID 无效: " + err.Error())
	}
	if r.Revision == 0 || len(r.Grants) > maxSecurityGrants {
		return errors.New("Role revision 或 grant 数量无效")
	}
	for i, g := range r.Grants {
		if err := g.Validate(); err != nil {
			return err
		}
		if i > 0 && !grantLess(r.Grants[i-1], g) {
			return errors.New("Role grants 必须严格排序且去重")
		}
	}
	return nil
}

func (r RoleRecord) Clone() RoleRecord { r.Grants = append([]Grant(nil), r.Grants...); return r }

type CredentialRecord struct {
	ID            KeyID
	SecretHash    [32]byte
	Principal     string
	Roles         []RoleID
	Status        CredentialStatus
	Revision      uint64
	SecurityEpoch uint64
}

func (c CredentialRecord) Validate() error {
	if !validKeyID(c.ID) {
		return errors.New("KeyID 必须是 32 位小写十六进制")
	}
	if c.SecretHash == ([32]byte{}) {
		return errors.New("Credential SecretHash 不能为空")
	}
	if err := validateMetaText(c.Principal, 1, 256); err != nil {
		return errors.New("Principal 无效: " + err.Error())
	}
	if c.Status != CredentialActive && c.Status != CredentialRevoked {
		return errors.New("Credential 状态无效")
	}
	if c.Revision == 0 || c.SecurityEpoch == 0 || len(c.Roles) == 0 || len(c.Roles) > maxCredentialRoles {
		return errors.New("Credential revision/epoch/roles 无效")
	}
	for i, role := range c.Roles {
		if err := validateMetaText(string(role), 1, 128); err != nil {
			return err
		}
		if i > 0 && c.Roles[i-1] >= role {
			return errors.New("Credential roles 必须严格排序且去重")
		}
	}
	return nil
}

func validKeyID(id KeyID) bool {
	if len(id) != 32 {
		return false
	}
	for _, c := range string(id) {
		if !(c >= '0' && c <= '9') && !(c >= 'a' && c <= 'f') {
			return false
		}
	}
	return true
}

func (c CredentialRecord) Clone() CredentialRecord {
	c.Roles = append([]RoleID(nil), c.Roles...)
	return c
}

type SecurityState struct {
	Initialized bool
	Epoch       uint64
	Digest      [32]byte
}

func (s SecurityState) Validate() error {
	if s.Initialized != (s.Epoch > 0) {
		return errors.New("Security initialized 与 epoch 不一致")
	}
	if s.Initialized && s.Digest == ([32]byte{}) {
		return errors.New("已初始化 Security digest 不能为空")
	}
	if !s.Initialized && s.Digest != ([32]byte{}) {
		return errors.New("未初始化 Security digest 必须为空")
	}
	return nil
}

type EpochRecord struct {
	Epoch    uint64
	Digest   [32]byte
	Position queue.Position
}

func (e EpochRecord) Validate() error {
	if e.Epoch == 0 || e.Digest == ([32]byte{}) || e.Position.Index == 0 || e.Position.Ordinal != 0 {
		return errors.New("EpochRecord 无效")
	}
	return nil
}

func canonicalRoles(in []RoleID) ([]RoleID, error) {
	out := append([]RoleID(nil), in...)
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	for i := range out {
		if err := validateMetaText(string(out[i]), 1, 128); err != nil {
			return nil, err
		}
		if i > 0 && out[i-1] == out[i] {
			return nil, errors.New("重复 RoleID")
		}
	}
	return out, nil
}

// SecurityContentDigest 对完整、排序后的 credential/role 内容计算稳定摘要。
func SecurityContentDigest(credentials []CredentialRecord, roles []RoleRecord) ([32]byte, error) {
	cs := make([]CredentialRecord, len(credentials))
	for i := range credentials {
		cs[i] = credentials[i].Clone()
	}
	sort.Slice(cs, func(i, j int) bool { return cs[i].ID < cs[j].ID })
	rs := make([]RoleRecord, len(roles))
	for i := range roles {
		rs[i] = roles[i].Clone()
	}
	sort.Slice(rs, func(i, j int) bool { return rs[i].ID < rs[j].ID })
	if len(cs) > maxSecurityCredentials || len(rs) > maxSecurityRoles {
		return [32]byte{}, errors.New("安全对象超过数量上限")
	}
	totalGrants := 0
	for i, c := range cs {
		if err := c.Validate(); err != nil {
			return [32]byte{}, err
		}
		if i > 0 && cs[i-1].ID == c.ID {
			return [32]byte{}, errors.New("Credential ID 重复")
		}
	}
	for i, r := range rs {
		if err := r.Validate(); err != nil {
			return [32]byte{}, err
		}
		totalGrants += len(r.Grants)
		if i > 0 && rs[i-1].ID == r.ID {
			return [32]byte{}, errors.New("Role ID 重复")
		}
	}
	if totalGrants > maxSecurityTotalGrants {
		return [32]byte{}, errors.New("全局 grant 数量超过上限")
	}
	b, err := json.Marshal(struct {
		Domain      string
		Credentials []CredentialRecord
		Roles       []RoleRecord
	}{"rivetmq.security.content.v1", cs, rs})
	if err != nil {
		return [32]byte{}, err
	}
	return sha256.Sum256(b), nil
}
