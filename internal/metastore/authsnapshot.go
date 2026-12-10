package metastore

import (
	"bytes"
	"encoding/json"
	"errors"
	"github.com/dong123444/RivetMQ/internal/meta"
	bolt "go.etcd.io/bbolt"
	"sort"

	"github.com/dong123444/RivetMQ/internal/queue"
)

type OwnerBinding struct {
	PartitionUID  queue.PartitionUID
	OwnerGroupUID queue.OwnerGroupUID
}
type AuthResource struct {
	QueueUID       queue.QueueUID
	Found          bool
	LifecycleEpoch uint64
	Mode           queue.QueueMode
	Tombstone      bool
	OwnerGroups    []queue.OwnerGroupUID
	Bindings       []OwnerBinding
	Targets        []queue.ServiceTarget `json:",omitempty"`
}
type AuthSnapshot struct {
	Claim          meta.ServiceClaim
	Use            meta.AuthorityUse
	ClusterUID     meta.ClusterUID
	Security       meta.SecurityState
	Credentials    []meta.CredentialRecord
	Roles          []meta.RoleRecord
	Instance       meta.ServiceInstanceRecord
	ServiceSession *meta.ServiceSessionRecord
	Resources      []AuthResource
	DataGrant      *meta.ServiceDataGrant `json:",omitempty"`
	DataPlan       *ServiceDataPlan       `json:",omitempty"`
}
type AuthorityQuery struct {
	Claim     meta.ServiceClaim
	Use       meta.AuthorityUse
	Instance  meta.ServiceInstanceID
	PublicKey [32]byte
	QueueUIDs []queue.QueueUID
}

func (q AuthorityQuery) Validate() error {
	if q.Claim.Validate() != nil || q.Instance.Validate() != nil || q.PublicKey == ([32]byte{}) || len(q.QueueUIDs) > 1024 || (q.Use != meta.AuthorityManagement && q.Use != meta.AuthorityData) || q.Claim.Instance != q.Instance || q.Claim.PublicKey != q.PublicKey {
		return errors.New("Authority query 字段无效")
	}
	var budget uint64 = 512
	for i, uid := range q.QueueUIDs {
		if uid == "" || len(uid) > 128 || i > 0 && q.QueueUIDs[i-1] >= uid {
			return errors.New("Authority QueueUID 集合必须严格排序")
		}
		budget += uint64(len(uid))*6 + 32
	}
	if budget > 4<<20 {
		return errors.New("Authority query 估算超过上限")
	}
	return nil
}

func (q AuthorityQuery) Clone() AuthorityQuery {
	q.QueueUIDs = append([]queue.QueueUID(nil), q.QueueUIDs...)
	return q
}
func (r AuthResource) Clone() AuthResource {
	r.Targets = append([]queue.ServiceTarget(nil), r.Targets...)
	r.OwnerGroups = append([]queue.OwnerGroupUID(nil), r.OwnerGroups...)
	r.Bindings = append([]OwnerBinding(nil), r.Bindings...)
	return r
}
func (s AuthSnapshot) Clone() AuthSnapshot {
	if s.DataPlan != nil {
		p := s.DataPlan.Clone()
		s.DataPlan = &p
	}
	if s.DataGrant != nil {
		g := s.DataGrant.Clone()
		s.DataGrant = &g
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
		s.Resources[i] = s.Resources[i].Clone()
	}
	return s
}
func (s AuthSnapshot) Validate() error {
	if len(s.Credentials) > 1024 || len(s.Roles) > 128 || len(s.Resources) > 1024 {
		return errors.New("AuthSnapshot 数量超过上限")
	}
	if estimateAuthSnapshot(s) > 8<<20 {
		return errors.New("AuthSnapshot 估算编码超过上限")
	}
	if err := s.Security.Validate(); err != nil {
		return err
	}
	if err := s.Instance.Validate(); err != nil {
		return err
	}
	if s.Claim.Validate() != nil || (s.Use != meta.AuthorityManagement && s.Use != meta.AuthorityData) || s.Claim.ClusterUID != s.ClusterUID || s.Claim.Instance != s.Instance.ID || s.Claim.PublicKey != s.Instance.PublicKey || s.Instance.ClusterUID != s.ClusterUID || s.Claim.Position.Compare(s.Instance.RegisteredPosition) >= 0 {
		return errors.New("AuthSnapshot Claim 或用途无效")
	}
	if s.Use == meta.AuthorityManagement && s.DataGrant != nil || s.Use == meta.AuthorityData && s.DataGrant == nil {
		return errors.New("AuthSnapshot用途与当前DATA授权不符")
	}
	if g := s.DataGrant; g != nil {
		if g.Validate() != nil || g.Claim != s.Claim || g.Position.Compare(s.Instance.RegisteredPosition) <= 0 || g.SecurityEpoch != s.Security.Epoch || g.SecurityDigest != s.Security.Digest {
			return errors.New("AuthSnapshot当前DATA授权来源无效")
		}
		for _, target := range g.Targets {
			found := false
			for _, resource := range s.Resources {
				if resource.QueueUID == target.QueueUID && resource.Found && !resource.Tombstone && resource.Mode != queue.ModeCreating && resource.LifecycleEpoch == target.LifecycleEpoch {
					for _, binding := range resource.Bindings {
						if binding.PartitionUID == target.PartitionUID && binding.OwnerGroupUID == target.OwnerGroupUID {
							found = true
						}
					}
				}
			}
			if !found {
				return errors.New("AuthSnapshot DATA目标缺少完整资源投影")
			}
		}
	}
	if s.DataPlan != nil && (s.Use != meta.AuthorityManagement || s.DataPlan.Validate(s.Claim) != nil) {
		return errors.New("当前服务规划只能来自完整管理用途投影")
	}
	if s.Instance.PublicKey == ([32]byte{}) || s.Instance.RegisteredPosition.Index == 0 || s.Instance.RegisteredPosition.Ordinal != 0 {
		return errors.New("AuthSnapshot 实例注册位置无效")
	}
	if record := s.ServiceSession; record == nil || record.Validate() != nil || record.ClusterUID != s.ClusterUID || record.Instance != s.Instance.ID || record.PublicKey != s.Instance.PublicKey || record.ClaimActionID != s.Claim.ActionID || record.ClaimPosition != s.Claim.Position {
		return errors.New("AuthSnapshot 当前会话与完整claim不匹配")
	}
	if s.Instance.Stop != nil {
		return errors.New("已停服实例不能投影management authority")
	}
	if receipt := s.Instance.ManagementInstall; receipt != nil && (receipt.Use != meta.AuthorityManagement || receipt.Claim != s.Claim) {
		return errors.New("management install 与完整claim不匹配")
	}
	if err := validateAuthSecurity(s); err != nil {
		return err
	}
	for i, r := range s.Resources {
		if len(r.Targets) != 0 {
			if s.DataPlan == nil || len(r.Targets) != len(r.Bindings) {
				return errors.New("服务目标提示缺完整规划或绑定")
			}
			for j, target := range r.Targets {
				if target.Validate() != nil || target.ClusterUID != string(s.ClusterUID) || target.MetaGroupUID != string(s.Claim.MetaGroupUID) || target.QueueUID != r.QueueUID || target.LifecycleEpoch != r.LifecycleEpoch || target.PartitionUID != r.Bindings[j].PartitionUID || target.OwnerGroupUID != r.Bindings[j].OwnerGroupUID {
					return errors.New("服务目标规划提示与资源绑定不符")
				}
			}
		}

		if i > 0 && s.Resources[i-1].QueueUID >= r.QueueUID {
			return errors.New("auth resources 必须严格排序")
		}
		if len(r.OwnerGroups) > 1024 || len(r.Bindings) > 1024 || len(r.OwnerGroups) != len(r.Bindings) {
			return errors.New("owner binding 覆盖不完整")
		}
		for j, g := range r.OwnerGroups {
			if g == "" || j > 0 && r.OwnerGroups[j-1] >= g {
				return errors.New("OwnerGroups 必须规范排序")
			}
		}
		owners := make(map[queue.OwnerGroupUID]bool, len(r.OwnerGroups))
		for _, g := range r.OwnerGroups {
			owners[g] = true
		}
		for j, b := range r.Bindings {
			if b.PartitionUID == "" || b.OwnerGroupUID == "" || j > 0 && r.Bindings[j-1].PartitionUID >= b.PartitionUID || !owners[b.OwnerGroupUID] {
				return errors.New("Partition binding 无效或 owner 集合不匹配")
			}
			delete(owners, b.OwnerGroupUID)
		}
		if len(owners) != 0 {
			return errors.New("OwnerGroups 与 bindings 不是一一对应")
		}
		if !r.Found && (r.LifecycleEpoch != 0 || r.Mode != "" || r.Tombstone || len(r.OwnerGroups) != 0) {
			return errors.New("不存在 Queue 不能携带资源状态")
		}
		if r.Found && (r.LifecycleEpoch == 0 || r.Mode == "") {
			return errors.New("存在 Queue 缺少 lifecycle/mode")
		}
		if r.Found && (r.Tombstone != (r.Mode == queue.ModeDeleted)) {
			return errors.New("Queue tombstone 与 mode 不一致")
		}
	}
	b, err := json.Marshal(s)
	if err != nil {
		return err
	}
	if len(b) > 8<<20 {
		return errors.New("AuthSnapshot 编码超过上限")
	}
	return nil
}

// estimateAuthSnapshot 在计算内容 digest 或 JSON 编码前为所有可变文本和集合做保守限界。
func estimateAuthSnapshot(s AuthSnapshot) uint64 {
	b := uint64(2048)
	if s.DataPlan != nil {
		b += estimateServiceDataPlan(*s.DataPlan)
	}
	if g := s.DataGrant; g != nil {
		if len(g.Targets) > 1024 {
			return 8<<20 + 1
		}
		b += 4096 + uint64(len(g.ActionID)+len(g.Claim.ActionID)+len(g.Claim.ClusterUID)+len(g.Claim.MetaGroupUID)+len(g.Claim.Instance.NodeUID))*6
		for _, target := range g.Targets {
			b += 1024 + uint64(len(target.ClusterUID)+len(target.MetaGroupUID)+len(target.QueueUID)+len(target.PartitionUID)+len(target.OwnerGroupUID))*6
		}
	}

	addText := func(v string) { b += uint64(len(v))*6 + 16 }
	addText(string(s.ClusterUID))
	addText(string(s.Instance.ClusterUID))
	addText(string(s.Instance.ID.NodeUID))
	addText(string(s.Claim.ClusterUID))
	addText(string(s.Claim.MetaGroupUID))
	addText(string(s.Claim.Instance.NodeUID))
	addText(string(s.Claim.ActionID))
	b += 64
	if record := s.ServiceSession; record != nil {
		b += 2048
		addText(string(record.ClusterUID))
		addText(string(record.NodeUID))
		addText(string(record.Instance.NodeUID))
		addText(string(record.Phase))
		addText(string(record.ClaimActionID))
		addText(string(record.RetiredInstance.NodeUID))
	}
	for _, c := range s.Credentials {
		b += 256
		addText(string(c.ID))
		addText(c.Principal)
		if len(c.Roles) > 128 {
			return 8<<20 + 1
		}
		for _, role := range c.Roles {
			addText(string(role))
		}
	}
	for _, r := range s.Roles {
		b += 128
		addText(string(r.ID))
		if len(r.Grants) > 4096 {
			return 8<<20 + 1
		}
		for _, g := range r.Grants {
			b += 64
			addText(string(g.Resource.ClusterUID))
			addText(string(g.Resource.QueueUID))
		}
	}
	if s.Instance.ManagementInstall != nil {
		b += uint64(len(s.Instance.ManagementInstall.Signature)) + 256
	}
	if s.Instance.DataInstall != nil {
		b += uint64(len(s.Instance.DataInstall.Signature)) + 256
	}
	if s.Instance.Stop != nil {
		b += uint64(len(s.Instance.Stop.Signature)) + 256
	}
	if len(s.Resources) > 1024 {
		return 8<<20 + 1
	}
	for _, r := range s.Resources {
		if len(r.Targets) > 1024 {
			return 8<<20 + 1
		}
		for _, target := range r.Targets {
			b += 1024 + 6*uint64(len(target.ClusterUID)+len(target.MetaGroupUID)+len(target.QueueUID)+len(target.PartitionUID)+len(target.OwnerGroupUID))
		}
		b += 128
		addText(string(r.QueueUID))
		if len(r.OwnerGroups) > 1024 || len(r.Bindings) > 1024 {
			return 8<<20 + 1
		}
		for _, g := range r.OwnerGroups {
			addText(string(g))
		}
		for _, x := range r.Bindings {
			addText(string(x.PartitionUID))
			addText(string(x.OwnerGroupUID))
		}
	}
	return b
}

func validateAuthSecurity(s AuthSnapshot) error {
	for i, c := range s.Credentials {
		if err := c.Validate(); err != nil {
			return err
		}
		if i > 0 && s.Credentials[i-1].ID >= c.ID {
			return errors.New("Credentials 必须规范排序")
		}
		if c.SecurityEpoch > s.Security.Epoch {
			return errors.New("Credential security epoch 超过当前 epoch")
		}
	}
	roles := make(map[meta.RoleID]bool, len(s.Roles))
	for i, r := range s.Roles {
		if err := r.Validate(); err != nil {
			return err
		}
		if i > 0 && s.Roles[i-1].ID >= r.ID {
			return errors.New("Roles 必须规范排序")
		}
		roles[r.ID] = true
	}
	for _, c := range s.Credentials {
		for _, role := range c.Roles {
			if !roles[role] {
				return errors.New("Credential 引用缺失 Role")
			}
		}
	}
	d, err := meta.SecurityContentDigest(s.Credentials, s.Roles)
	if err != nil {
		return err
	}
	if s.Security.Initialized && d != s.Security.Digest {
		return errors.New("AuthSnapshot security digest 不匹配")
	}
	if !s.Security.Initialized && (len(s.Credentials) > 0 || len(s.Roles) > 0) {
		return errors.New("未初始化 snapshot 不能包含安全对象")
	}
	return nil
}

func readAuthSnapshot(tx *bolt.Tx, logical meta.StateMeta, query *AuthorityQuery) (AuthSnapshot, bool, error) {
	if query == nil || query.Validate() != nil {
		return AuthSnapshot{}, false, errors.New("Authority query 字段无效")
	}
	if query.Claim.ClusterUID != meta.ClusterUID(logical.ClusterUID) || query.Claim.MetaGroupUID != meta.MetaGroupUID(logical.MetaGroupUID) {
		return AuthSnapshot{}, false, nil
	}
	view := newBoltReadView(tx)
	instance, found := view.ServiceInstance(query.Instance)
	if view.Error() != nil {
		return AuthSnapshot{}, false, view.Error()
	}
	if !found {
		return AuthSnapshot{}, false, nil
	}
	if instance.PublicKey != query.PublicKey || instance.Stop != nil {
		// 请求公钥不匹配或实例已停服是授权未命中，不能返回管理 authority。
		return AuthSnapshot{}, false, nil
	}
	registered, err := authSnapshotClaimMatchesRegistered(view, logical, instance, query.Claim)
	if err != nil {
		return AuthSnapshot{}, false, err
	}
	if !registered {
		return AuthSnapshot{}, false, nil
	}
	session, hasSession := view.ServiceSession(query.Instance.NodeUID)
	if view.Error() != nil {
		return AuthSnapshot{}, false, view.Error()
	}
	if !hasSession || session.ClusterUID != meta.ClusterUID(logical.ClusterUID) || session.Instance != query.Instance || session.PublicKey != query.PublicKey || session.ClaimActionID != query.Claim.ActionID || session.ClaimPosition != query.Claim.Position || session.ClaimPosition.Compare(logical.AppliedPosition) > 0 {
		// 当前会话拒绝旧Boot或非当前claim；真实记录损坏已由view校验单独上报。
		return AuthSnapshot{}, false, nil
	}
	security, credentials, roles, err := canonicalSecurity(view)
	if err != nil {
		return AuthSnapshot{}, false, err
	}
	var dataGrant *meta.ServiceDataGrant
	if query.Use == meta.AuthorityData {
		grant, eligible, err := readEligibleServiceDataGrant(view, logical, *query, security)
		if err != nil || !eligible {
			return AuthSnapshot{}, false, err
		}
		dataGrant = &grant
	}
	snapshot := AuthSnapshot{Claim: query.Claim, Use: query.Use, ClusterUID: meta.ClusterUID(logical.ClusterUID), Security: security, Credentials: credentials, Roles: roles, Instance: instance.Clone(), DataGrant: dataGrant}
	if query.Use == meta.AuthorityManagement {
		plan, err := readServiceDataPlan(view, query.Claim)
		if err != nil {
			return AuthSnapshot{}, false, err
		}
		snapshot.DataPlan = plan
	}
	record := session.Clone()
	snapshot.ServiceSession = &record
	estimatedBytes := estimateAuthSnapshot(snapshot)
	if estimatedBytes > 8<<20 {
		return AuthSnapshot{}, false, errors.New("AuthSnapshot 估算编码超过上限")
	}
	snapshot.Resources = make([]AuthResource, 0, len(query.QueueUIDs))
	for _, uid := range query.QueueUIDs {
		resourceBytes, ok := authSnapshotTextEstimate(string(uid))
		if !ok || !authSnapshotBudgetAdd(&estimatedBytes, 128+resourceBytes) {
			return AuthSnapshot{}, false, errors.New("AuthSnapshot 估算编码超过上限")
		}
		r := AuthResource{QueueUID: uid}
		q, ok := view.Queue(uid)
		if view.Error() != nil {
			return AuthSnapshot{}, false, view.Error()
		}
		r.Found = ok
		if ok {
			r.LifecycleEpoch = q.LifecycleEpoch
			r.Mode = q.Mode
			r.Tombstone = q.Mode == queue.ModeDeleted
			for _, pid := range q.Partitions {
				if len(r.Bindings) >= 1024 || len(r.OwnerGroups) >= 1024 {
					return AuthSnapshot{}, false, errors.New("AuthSnapshot 单 Queue 分区绑定超过上限")
				}
				p, exists := view.Partition(pid)
				if view.Error() != nil {
					return AuthSnapshot{}, false, view.Error()
				}
				if !exists || p.ValidateFor(q) != nil {
					return AuthSnapshot{}, false, errors.New("AuthSnapshot 拓扑缺失或无效")
				}
				partitionBytes, partitionOK := authSnapshotTextEstimate(string(pid))
				ownerBytes, ownerOK := authSnapshotTextEstimate(string(p.OwnerGroupUID))
				if !partitionOK || !ownerOK || !authSnapshotBudgetAdd(&estimatedBytes, partitionBytes+2*ownerBytes) {
					return AuthSnapshot{}, false, errors.New("AuthSnapshot 估算编码超过上限")
				}
				r.Bindings = append(r.Bindings, OwnerBinding{pid, p.OwnerGroupUID})
				if snapshot.DataPlan != nil {
					charge := uint64(1024) + 6*uint64(len(string(logical.ClusterUID))+len(string(logical.MetaGroupUID))+len(string(uid))+len(string(pid))+len(string(p.OwnerGroupUID)))
					if !authSnapshotBudgetAdd(&estimatedBytes, charge) {
						return AuthSnapshot{}, false, errors.New("AuthSnapshot目标规划估算编码超过上限")
					}
					digest, err := meta.ServiceTargetPlacementDigest(p)
					if err != nil {
						return AuthSnapshot{}, false, err
					}
					r.Targets = append(r.Targets, queue.ServiceTarget{ClusterUID: string(logical.ClusterUID), MetaGroupUID: string(logical.MetaGroupUID), QueueUID: uid, PartitionUID: pid, OwnerGroupUID: p.OwnerGroupUID, LifecycleEpoch: q.LifecycleEpoch, PlacementEpoch: p.PlacementEpoch, PlacementDigest: digest})
				}

			}
			sort.Slice(r.Targets, func(i, j int) bool { return r.Targets[i].PartitionUID < r.Targets[j].PartitionUID })
			sort.Slice(r.Bindings, func(i, j int) bool {
				return bytes.Compare([]byte(r.Bindings[i].PartitionUID), []byte(r.Bindings[j].PartitionUID)) < 0
			})
			for _, b := range r.Bindings {
				r.OwnerGroups = append(r.OwnerGroups, b.OwnerGroupUID)
			}
			sort.Slice(r.OwnerGroups, func(i, j int) bool { return bytes.Compare([]byte(r.OwnerGroups[i]), []byte(r.OwnerGroups[j])) < 0 })
		}
		snapshot.Resources = append(snapshot.Resources, r)
	}
	if view.Error() != nil {
		return AuthSnapshot{}, false, view.Error()
	}
	if err := snapshot.Validate(); err != nil {
		return AuthSnapshot{}, false, err
	}
	return snapshot.Clone(), true, nil
}

func authSnapshotClaimMatchesRegistered(view *boltReadView, state meta.StateMeta, instance meta.ServiceInstanceRecord, claim meta.ServiceClaim) (bool, error) {
	ledger, found := view.ServiceGrantLedger(instance.ID)
	if view.Error() != nil {
		return false, view.Error()
	}
	if !found {
		return false, errors.New("已登记服务缺少原始claim账本根")
	}
	if ledger.Validate() != nil || instance.Validate() != nil || ledger.Claim.Instance != instance.ID || ledger.Claim.PublicKey != instance.PublicKey || ledger.Claim.ClusterUID != state.ClusterUID || ledger.Claim.MetaGroupUID != state.MetaGroupUID || ledger.Claim.Position.Compare(instance.RegisteredPosition) >= 0 || instance.RegisteredPosition.Compare(state.AppliedPosition) > 0 {
		return false, errors.New("已登记服务的原始claim账本或位置损坏")
	}
	return ledger.Claim == claim, nil
}

func authSnapshotTextEstimate(value string) (uint64, bool) {
	if uint64(len(value)) > (^uint64(0)-16)/6 {
		return 0, false
	}
	return uint64(len(value))*6 + 16, true
}

func authSnapshotBudgetAdd(total *uint64, amount uint64) bool {
	if *total > 8<<20 || amount > (8<<20)-*total {
		return false
	}
	*total += amount
	return true
}

// readEligibleServiceDataGrant只接受当前grant的完整持久观察，不能由本地安装或历史并集推导。
func readEligibleServiceDataGrant(view *boltReadView, logical meta.StateMeta, query AuthorityQuery, security meta.SecurityState) (meta.ServiceDataGrant, bool, error) {
	deny := func() (meta.ServiceDataGrant, bool, error) { return meta.ServiceDataGrant{}, false, view.Error() }
	ledger, found := view.ServiceGrantLedger(query.Instance)
	if view.Error() != nil {
		return deny()
	}
	if !found || ledger.Latest == (meta.ServiceGrantHead{}) || ledger.Claim != query.Claim {
		return deny()
	}
	grant, found := view.ServiceDataGrant(ledger.Latest.ActionID)
	if view.Error() != nil {
		return deny()
	}
	if !found {
		return meta.ServiceDataGrant{}, false, errors.New("DATA账本最新grant缺不可变历史")
	}
	if !meta.ServiceDataTargetsObserved(ledger, grant) || grant.SecurityEpoch != security.Epoch || grant.SecurityDigest != security.Digest {
		return deny()
	}
	node, found := view.Node(query.Instance.NodeUID)
	if !found || node.State != meta.NodeActive {
		return deny()
	}
	attrs, found := view.CatalogAttributes(node.UID)
	if !found || attrs.Validate() != nil || attrs.NodeRevision != node.Revision || attrs.Roles&meta.NodeRoleData == 0 {
		return deny()
	}
	for _, target := range grant.Targets {
		i := sort.Search(len(query.QueueUIDs), func(i int) bool { return query.QueueUIDs[i] >= target.QueueUID })
		if i == len(query.QueueUIDs) || query.QueueUIDs[i] != target.QueueUID {
			return deny()
		}
		matches, err := meta.ServiceGrantTargetMatches(view, target)
		if err != nil {
			return meta.ServiceDataGrant{}, false, err
		}
		if !matches {
			return deny()
		}
	}
	if view.Error() != nil {
		return deny()
	}
	for _, position := range ledger.ObservedPositions {
		if position.Index > logical.AppliedPosition.Index {
			return meta.ServiceDataGrant{}, false, errors.New("DATA观察证据超前于Meta applied")
		}
	}
	return grant.Clone(), true, nil
}
