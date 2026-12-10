package auth

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"sort"
	"strings"
	"time"

	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/queue"
)

const (
	maxAuthorityBindingsPerResource = 1024
	maxAuthorityBindings            = MaxAuthorityResources * maxAuthorityBindingsPerResource
	maxAuthoritySnapshotBytes       = MaxAuthorityBytes
)

// AuthResource 是 metastore.AuthResource 的门禁内存投影，不作为持久记录。
type AuthResource struct {
	QueueUID       queue.QueueUID
	Found          bool
	LifecycleEpoch uint64
	Mode           queue.QueueMode
	Tombstone      bool
	OwnerGroups    []queue.OwnerGroupUID
	Bindings       []OwnerBinding
}

// OwnerBinding 将已确认队列的分区与真实 owner group 绑定。
type OwnerBinding struct {
	PartitionUID  queue.PartitionUID
	OwnerGroupUID queue.OwnerGroupUID
}

func (r AuthResource) clone() AuthResource {
	r.OwnerGroups = append([]queue.OwnerGroupUID(nil), r.OwnerGroups...)
	r.Bindings = append([]OwnerBinding(nil), r.Bindings...)
	return r
}

// Snapshot 是 auth gate 使用的不可变完整权限快照。
type Snapshot struct {
	Claim          meta.ServiceClaim
	Use            meta.AuthorityUse
	ClusterUID     meta.ClusterUID
	Security       meta.SecurityState
	Credentials    []meta.CredentialRecord
	Roles          []meta.RoleRecord
	Instance       meta.ServiceInstanceRecord
	ServiceSession *meta.ServiceSessionRecord
	Resources      []AuthResource
	// DataGrant 是本次受信DATA投影选择的当前完整授权，不是历史授权并集。
	DataGrant *meta.ServiceDataGrant
}

func (s Snapshot) Clone() Snapshot {
	if s.DataGrant != nil {
		grant := s.DataGrant.Clone()
		s.DataGrant = &grant
	}
	s.Credentials = append([]meta.CredentialRecord(nil), s.Credentials...)
	for i := range s.Credentials {
		s.Credentials[i] = s.Credentials[i].Clone()
	}
	s.Roles = append([]meta.RoleRecord(nil), s.Roles...)
	for i := range s.Roles {
		s.Roles[i] = s.Roles[i].Clone()
	}
	s.Instance = s.Instance.Clone()
	if s.ServiceSession != nil {
		record := s.ServiceSession.Clone()
		s.ServiceSession = &record
	}
	s.Resources = append([]AuthResource(nil), s.Resources...)
	for i := range s.Resources {
		s.Resources[i] = s.Resources[i].clone()
	}
	return s
}

// Digest 绑定完整安全内容；meta 负责规范性 canonical digest。
func (s Snapshot) Digest() ([32]byte, error) {
	return meta.SecurityContentDigest(s.Credentials, s.Roles)
}

// ResourceDigest 对规范排序的完整资源集合独立计算摘要。
func (s Snapshot) ResourceDigest() ([32]byte, error) {
	if s.DataGrant != nil && len(s.DataGrant.Targets) > MaxAuthorityResources {
		return [32]byte{}, errors.New("RESOURCE_LIMIT: DATA目标超过上限")
	}
	if estimateSnapshotJSONSize(s) > maxAuthoritySnapshotBytes {
		return [32]byte{}, errors.New("RESOURCE_LIMIT: authority snapshot 超过 8 MiB")
	}
	resources := make([]AuthResource, len(s.Resources))
	for i := range s.Resources {
		resources[i] = s.Resources[i].clone()
	}
	b, err := json.Marshal(struct {
		Domain    string
		Claim     meta.ServiceClaim
		Use       meta.AuthorityUse
		Resources []AuthResource
		DataGrant *meta.ServiceDataGrant
	}{"rivetmq.auth.resources.v3", s.Claim, s.Use, resources, s.DataGrant})
	if err != nil {
		return [32]byte{}, err
	}
	if len(b) > maxAuthoritySnapshotBytes {
		return [32]byte{}, errors.New("RESOURCE_LIMIT: authority resources 超过 8 MiB")
	}
	return sha256.Sum256(b), nil
}

// Validate 验证完整快照及请求资源集合的一一覆盖。
func (s Snapshot) Validate(expected InstanceIdentity, queueUIDs []queue.QueueUID, maxResources int) error {
	limits := DefaultLimits()
	if maxResources < limits.AuthorityResources {
		limits.AuthorityResources = maxResources
	}
	return s.ValidateWithLimits(expected, queueUIDs, limits)
}

// ValidateBudget 是 Clone/摘要/JSON 编码前的无分配预算预检。
func (s Snapshot) ValidateBudget(queueUIDs []queue.QueueUID, limits Limits) error {
	if s.DataGrant != nil && (len(s.DataGrant.Targets) > MaxAuthorityResources || len(s.DataGrant.Targets) > limits.AuthorityResources) {
		return errors.New("RESOURCE_LIMIT: DATA目标超过预算")
	}
	if s.Claim != (meta.ServiceClaim{}) && (s.Claim.Validate() != nil || s.Use != meta.AuthorityManagement && s.Use != meta.AuthorityData) {
		return ErrAuthorityUnavailable
	}
	if len(s.Credentials) > limits.Credentials || len(s.Roles) > limits.Roles || len(s.Resources) > limits.AuthorityResources || len(queueUIDs) > limits.AuthorityResources {
		return errors.New("RESOURCE_LIMIT: authority count 超限")
	}
	totalGrants := 0
	for _, credential := range s.Credentials {
		if len(credential.Roles) > limits.RolesPerCredential {
			return errors.New("RESOURCE_LIMIT: credential role count 超限")
		}
	}
	for _, role := range s.Roles {
		if len(role.Grants) > limits.GrantsPerRole {
			return errors.New("RESOURCE_LIMIT: role grant count 超限")
		}
		totalGrants += len(role.Grants)
		if totalGrants > limits.Grants {
			return errors.New("RESOURCE_LIMIT: total grants 超限")
		}
	}
	bindings := 0
	for _, uid := range queueUIDs {
		if uid == "" || len(uid) > 128 {
			return errors.New("RESOURCE_LIMIT: 请求资源 UID 无效或过长")
		}
	}
	for _, resource := range s.Resources {
		bindings += len(resource.Bindings)
		if len(resource.QueueUID) > 128 || len(resource.OwnerGroups) > maxAuthorityBindingsPerResource || len(resource.Bindings) > maxAuthorityBindingsPerResource || bindings > maxAuthorityBindings {
			return errors.New("RESOURCE_LIMIT: authority resource/binding 预算超限")
		}
	}
	securityOnly := Snapshot{Credentials: s.Credentials, Roles: s.Roles}
	if estimateSnapshotJSONSize(securityOnly) > uint64(limits.SecurityBytes) {
		return errors.New("RESOURCE_LIMIT: security snapshot 超过字节预算")
	}
	if estimateSnapshotJSONSize(s) > uint64(limits.AuthorityBytes) {
		return errors.New("RESOURCE_LIMIT: authority snapshot 超过字节预算")
	}
	return nil
}

// ValidateWithLimits 验证完整快照并使用 Gate 当前配置的实际预算。
func (s Snapshot) ValidateWithLimits(expected InstanceIdentity, queueUIDs []queue.QueueUID, limits Limits) error {
	if err := s.ValidateBudget(queueUIDs, limits); err != nil {
		return err
	}
	if s.ClusterUID != expected.ClusterUID || s.Instance.ClusterUID != expected.ClusterUID || s.Instance.ID != expected.Instance || s.Instance.PublicKey != expected.PublicKey {
		return errors.New("AUTHORITY_UNAVAILABLE: 实例绑定不匹配")
	}
	if !identityClaimMatches(expected) || s.Claim != expected.Claim || s.Use != expected.Use || s.ServiceSession == nil {
		return errors.New("AUTHORITY_UNAVAILABLE: claim或用途不匹配")
	}
	head := s.ServiceSession
	if head.ClaimActionID != expected.Claim.ActionID || head.ClaimPosition != expected.Claim.Position {
		return errors.New("AUTHORITY_UNAVAILABLE: claim来源不匹配")
	}
	if record := s.ServiceSession; record != nil {
		if record.Validate() != nil || record.ClusterUID != s.ClusterUID || record.Instance != s.Instance.ID || record.PublicKey != s.Instance.PublicKey {
			return errors.New("AUTHORITY_UNAVAILABLE: 当前会话绑定或CLAIMED资源无效")
		}
	}
	if err := s.Security.Validate(); err != nil || !s.Security.Initialized {
		return errors.New("AUTHORITY_UNAVAILABLE: 安全状态无效")
	}
	if err := s.Instance.Validate(); err != nil || s.Instance.RegisteredPosition.Index == 0 {
		return errors.New("AUTHORITY_UNAVAILABLE: 服务实例登记无效")
	}
	if s.Instance.Stop != nil {
		return errors.New("AUTHORITY_UNAVAILABLE: 同一 boot 已有停服证明")
	}
	digest, err := s.Digest()
	if err != nil || digest != s.Security.Digest {
		return errors.New("AUTHORITY_UNAVAILABLE: 安全摘要不匹配")
	}
	seenCred := make(map[meta.KeyID]struct{}, len(s.Credentials))
	for i, credential := range s.Credentials {
		if err := credential.Validate(); err != nil || i > 0 && s.Credentials[i-1].ID >= credential.ID {
			return errors.New("AUTHORITY_UNAVAILABLE: credentials 无效或未规范排序")
		}
		if credential.SecurityEpoch > s.Security.Epoch {
			return errors.New("AUTHORITY_UNAVAILABLE: credential epoch 超前")
		}
		seenCred[credential.ID] = struct{}{}
	}
	seenRole := make(map[meta.RoleID]struct{}, len(s.Roles))
	totalGrants := 0
	for i, role := range s.Roles {
		if err := role.Validate(); err != nil || i > 0 && s.Roles[i-1].ID >= role.ID {
			return errors.New("AUTHORITY_UNAVAILABLE: roles 无效或未规范排序")
		}
		totalGrants += len(role.Grants)
		if totalGrants > limits.Grants {
			return errors.New("RESOURCE_LIMIT: 全局 grants 超过上限")
		}
		for _, grant := range role.Grants {
			if grant.Resource.ClusterUID != s.ClusterUID {
				return errors.New("AUTHORITY_UNAVAILABLE: grant 指向其他 cluster")
			}
		}
		seenRole[role.ID] = struct{}{}
	}
	for _, credential := range s.Credentials {
		for _, roleID := range credential.Roles {
			if _, ok := seenRole[roleID]; !ok {
				return errors.New("AUTHORITY_UNAVAILABLE: credential 引用缺失 role")
			}
		}
	}
	requested := append([]queue.QueueUID(nil), queueUIDs...)
	sort.Slice(requested, func(i, j int) bool { return requested[i] < requested[j] })
	for i, uid := range requested {
		if uid == "" || i > 0 && requested[i-1] == uid {
			return errors.New("AUTHORITY_UNAVAILABLE: 请求资源重复或无效")
		}
	}
	if len(requested) != len(s.Resources) {
		return errors.New("AUTHORITY_UNAVAILABLE: resource set 不完整")
	}
	for i, resource := range s.Resources {
		if resource.QueueUID != requested[i] || len(resource.OwnerGroups) > maxAuthorityBindingsPerResource {
			return errors.New("AUTHORITY_UNAVAILABLE: resource set 不匹配")
		}
		if resource.Found {
			if resource.LifecycleEpoch == 0 || !knownQueueMode(resource.Mode) || len(resource.OwnerGroups) == 0 || (resource.Mode == queue.ModeDeleted) != resource.Tombstone {
				return errors.New("AUTHORITY_UNAVAILABLE: resource lifecycle/owner 绑定无效")
			}
		} else {
			if len(resource.OwnerGroups) != 0 {
				return errors.New("AUTHORITY_UNAVAILABLE: 缺失 resource 仍绑定 owner")
			}
			if resource.Tombstone {
				if resource.LifecycleEpoch == 0 || resource.Mode != queue.ModeDeleted {
					return errors.New("AUTHORITY_UNAVAILABLE: tombstone lifecycle 状态无效")
				}
			} else if resource.LifecycleEpoch != 0 || resource.Mode != "" {
				return errors.New("AUTHORITY_UNAVAILABLE: 不存在的 resource 携带了 lifecycle 状态")
			}
		}
		for j := 1; j < len(resource.OwnerGroups); j++ {
			if resource.OwnerGroups[j-1] >= resource.OwnerGroups[j] {
				return errors.New("AUTHORITY_UNAVAILABLE: owner groups 未规范排序")
			}
		}
		for _, owner := range resource.OwnerGroups {
			if owner == "" || len(owner) > 128 || strings.TrimSpace(string(owner)) != string(owner) {
				return errors.New("AUTHORITY_UNAVAILABLE: owner group 无效")
			}
		}
		if resource.Found {
			if len(resource.Bindings) == 0 || len(resource.Bindings) > maxAuthorityBindingsPerResource {
				return errors.New("AUTHORITY_UNAVAILABLE: owner partition bindings 缺失或超限")
			}
			boundOwners := make(map[queue.OwnerGroupUID]struct{}, len(resource.OwnerGroups))
			seenPartitions := make(map[queue.PartitionUID]struct{}, len(resource.Bindings))
			for j, binding := range resource.Bindings {
				if binding.PartitionUID == "" || len(binding.PartitionUID) > 128 || strings.TrimSpace(string(binding.PartitionUID)) != string(binding.PartitionUID) || binding.OwnerGroupUID == "" || len(binding.OwnerGroupUID) > 128 || strings.TrimSpace(string(binding.OwnerGroupUID)) != string(binding.OwnerGroupUID) {
					return errors.New("AUTHORITY_UNAVAILABLE: owner partition binding 无效")
				}
				if j > 0 && resource.Bindings[j-1].PartitionUID >= binding.PartitionUID {
					return errors.New("AUTHORITY_UNAVAILABLE: owner partition bindings 未规范排序或 partition 重复")
				}
				if _, ok := seenPartitions[binding.PartitionUID]; ok {
					return errors.New("AUTHORITY_UNAVAILABLE: partition 重复绑定")
				}
				seenPartitions[binding.PartitionUID] = struct{}{}
				if !containsOwner(resource.OwnerGroups, binding.OwnerGroupUID) {
					return errors.New("AUTHORITY_UNAVAILABLE: binding 引用了未声明 owner group")
				}
				boundOwners[binding.OwnerGroupUID] = struct{}{}
			}
			if len(boundOwners) != len(resource.OwnerGroups) {
				return errors.New("AUTHORITY_UNAVAILABLE: OwnerGroups 与 partition bindings 覆盖不一致")
			}
		} else if len(resource.Bindings) != 0 {
			return errors.New("AUTHORITY_UNAVAILABLE: 不存在的 resource 携带 owner partition bindings")
		}
	}
	if err := s.validateDataGrant(); err != nil {
		return err
	}
	encoded, err := json.Marshal(s)
	if err != nil || len(encoded) > limits.AuthorityBytes {
		return errors.New("RESOURCE_LIMIT: authority snapshot 序列化超过 8 MiB")
	}
	return nil
}

// estimateSnapshotJSONSize 在深拷贝/JSON 编码前为所有可变文本与元素计费。
// UTF-8 字节最坏会被 JSON 转义为 6 字节；固定结构也按保守上界预留。
func estimateSnapshotJSONSize(s Snapshot) uint64 {
	total := uint64(2048)
	addText := func(value string) {
		total += uint64(len(value))*6 + 2
	}
	if g := s.DataGrant; g != nil {
		total += 2048
		for _, value := range []string{string(g.Claim.ClusterUID), string(g.Claim.MetaGroupUID), string(g.Claim.Instance.NodeUID), string(g.Claim.ActionID), string(g.ActionID)} {
			addText(value)
		}
		for _, target := range g.Targets {
			total += 768
			for _, value := range []string{target.ClusterUID, target.MetaGroupUID, string(target.QueueUID), string(target.PartitionUID), string(target.OwnerGroupUID)} {
				addText(value)
			}
		}
	}
	for _, credential := range s.Credentials {
		total += 1024
		addText(string(credential.ID))
		addText(credential.Principal)
		addText(string(credential.Status))
		for _, role := range credential.Roles {
			addText(string(role))
		}
	}
	for _, role := range s.Roles {
		total += 1024
		addText(string(role.ID))
		for _, grant := range role.Grants {
			total += 512
			addText(string(grant.Permission))
			addText(string(grant.Resource.Kind))
			addText(string(grant.Resource.ClusterUID))
			addText(string(grant.Resource.QueueUID))
		}
	}
	for _, resource := range s.Resources {
		total += 1024
		addText(string(resource.QueueUID))
		addText(string(resource.Mode))
		for _, owner := range resource.OwnerGroups {
			addText(string(owner))
		}
		for _, binding := range resource.Bindings {
			total += 256
			addText(string(binding.PartitionUID))
			addText(string(binding.OwnerGroupUID))
		}
	}
	addText(string(s.ClusterUID))
	if s.Claim != (meta.ServiceClaim{}) {
		total += 1024
		addText(string(s.Claim.ClusterUID))
		addText(string(s.Claim.MetaGroupUID))
		addText(string(s.Claim.Instance.NodeUID))
		addText(string(s.Claim.ActionID))
	}
	addText(string(s.Instance.ClusterUID))
	addText(string(s.Instance.ID.NodeUID))
	if record := s.ServiceSession; record != nil {
		total += 2048
		addText(string(record.ClusterUID))
		addText(string(record.NodeUID))
		addText(string(record.Instance.NodeUID))
		addText(string(record.Phase))
		addText(string(record.ClaimActionID))
		addText(string(record.RetiredInstance.NodeUID))
	}
	if s.Instance.ManagementInstall != nil {
		total += 1024
	}
	if s.Instance.DataInstall != nil {
		total += 1024
	}
	if s.Instance.Stop != nil {
		total += 1024
	}
	return total
}

func containsOwner(owners []queue.OwnerGroupUID, wanted queue.OwnerGroupUID) bool {
	for _, owner := range owners {
		if owner == wanted {
			return true
		}
	}
	return false
}

func knownQueueMode(mode queue.QueueMode) bool {
	switch mode {
	case queue.ModeActive, queue.ModePausedPublish, queue.ModePausedClaim, queue.ModePausedAll, queue.ModeDraining, queue.ModeCreating, queue.ModeDeleted:
		return true
	default:
		return false
	}
}

// AuthorityProof 是经过 node 验证完整性后的 ReadProof 投影。
type AuthorityProof struct {
	Claim        meta.ServiceClaim
	Use          meta.AuthorityUse
	RequestID    [16]byte
	ClusterUID   meta.ClusterUID
	MetaGroupUID meta.MetaGroupUID
	ReplicaID    uint64
	RunID        [16]byte
	ReadIndex    uint64
	ObservedTerm uint64
	CommitIndex  uint64
	AppliedIndex uint64
	Snapshot     Snapshot
}

// InstanceIdentity 把门禁绑定到唯一 boot 与签名公钥。
type InstanceIdentity struct {
	Claim                 meta.ServiceClaim
	Use                   meta.AuthorityUse
	RequireServiceSession bool // 待节点接线移除；授权已对所有角色强制校验Claim及当前会话。
	ClusterUID            meta.ClusterUID
	MetaGroupUID          meta.MetaGroupUID
	Instance              meta.ServiceInstanceID
	PublicKey             [32]byte
}

// ProofRequest 不可伪造并保留本地单调 requestStarted。
type ProofRequest struct {
	id        [16]byte
	instance  InstanceIdentity
	queueUIDs []queue.QueueUID
	sequence  uint64
	started   time.Time
}

func (r ProofRequest) ID() [16]byte { return r.id }

// Instance 返回查询绑定的服务实例身份。
func (r ProofRequest) Instance() InstanceIdentity { return r.instance }

// QueueUIDs 返回本次 proof 要求完整覆盖的资源集合副本。
func (r ProofRequest) QueueUIDs() []queue.QueueUID {
	return append([]queue.QueueUID(nil), r.queueUIDs...)
}

// Sequence 返回本地单调请求序号，用于诊断和节点侧排队，不可用于延长 TTL。
func (r ProofRequest) Sequence() uint64 { return r.sequence }

// validateDataGrant校验受信投影的完整目标，不从角色或队列ACTIVE推导授权。
func (s Snapshot) validateDataGrant() error {
	g := s.DataGrant
	if g == nil {
		return nil
	}
	if s.Use != meta.AuthorityData || g.Validate() != nil || g.Claim != s.Claim || s.Claim.Position.Compare(s.Instance.RegisteredPosition) >= 0 || g.Position.Compare(s.Instance.RegisteredPosition) <= 0 || g.SecurityEpoch > s.Security.Epoch || g.SecurityEpoch == s.Security.Epoch && g.SecurityDigest != s.Security.Digest {
		return errors.New("AUTHORITY_UNAVAILABLE: DATA授权来源、用途或安全状态无效")
	}
	for _, target := range g.Targets {
		resource, ok := findResource(s.Resources, target.QueueUID)
		if !ok || !resource.Found || resource.Tombstone || resource.Mode == queue.ModeCreating || resource.Mode == queue.ModeDeleted || resource.LifecycleEpoch != target.LifecycleEpoch || !resourceBindingMatches(resource, target.PartitionUID, target.OwnerGroupUID) {
			return errors.New("AUTHORITY_UNAVAILABLE: DATA授权与完整资源投影不符")
		}
	}
	return nil
}
