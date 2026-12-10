package meta

import (
	"bytes"
	"crypto/ed25519"
	"crypto/sha256"
	"errors"
	"hash"
	"reflect"
	"sort"
	"strings"

	"github.com/dong123444/RivetMQ/internal/queue"
)

const maxServiceGrantTargets = 1024

const (
	ServiceTargetProbeKind = "PROBE_TARGET"
	ServiceTargetInstall   = "INSTALL_CAPABILITY"
	ServiceTargetObserve   = "OBSERVE_TARGET"
)

// ServiceTargetControl是协调者持钥的固定控制请求；结构验签不替代当前Meta来源校验。
type ServiceTargetControl struct {
	Kind            string
	Coordinator     ServiceClaim
	Grant           ServiceDataGrant
	Target          queue.ServiceTarget
	Owner           NodeUID
	OwnerReplicaID  uint64
	BootstrapDigest [32]byte
	Nonce           [16]byte
	Signature       []byte
}

func (c ServiceTargetControl) Clone() ServiceTargetControl {
	c.Grant = c.Grant.Clone()
	c.Signature = append([]byte(nil), c.Signature...)
	return c
}

func (c ServiceTargetControl) validate(requireSignature bool) error {
	if c.Kind != ServiceTargetInstall && c.Kind != ServiceTargetObserve && c.Kind != ServiceTargetProbeKind || c.Coordinator.Validate() != nil || c.Grant.Validate() != nil || c.Target.Validate() != nil || validateMetaText(string(c.Owner), 1, 128) != nil || c.OwnerReplicaID == 0 || c.BootstrapDigest == ([32]byte{}) || c.Nonce == ([16]byte{}) {
		return errors.New("目标控制请求范围或来源不完整")
	}
	if c.Coordinator.ClusterUID != c.Grant.Claim.ClusterUID || c.Coordinator.MetaGroupUID != c.Grant.Claim.MetaGroupUID {
		return errors.New("协调者与授权范围不匹配")
	}
	found := false
	for _, target := range c.Grant.Targets {
		if target == c.Target {
			found = true
			break
		}
	}
	if !found || len(c.Signature) != ed25519.SignatureSize && (requireSignature || len(c.Signature) != 0) {
		return errors.New("目标不在授权集合或控制签名长度错误")
	}
	return nil
}

func ServiceTargetControlSigningBytes(c ServiceTargetControl) ([]byte, error) {
	if err := c.validate(false); err != nil {
		return nil, err
	}
	h := sha256.New()
	writeClaimText(h, "rivetmq.service.target-control.v1")
	writeClaimText(h, c.Kind)
	digest, _ := ServiceClaimDigest(c.Coordinator)
	writeClaimBytes(h, digest[:])
	writeClaimBytes(h, c.Grant.Digest[:])
	writeServiceGrantTargets(h, []queue.ServiceTarget{c.Target})
	writeClaimText(h, string(c.Owner))
	writeClaimU64(h, c.OwnerReplicaID)
	writeClaimBytes(h, c.BootstrapDigest[:])
	writeClaimBytes(h, c.Nonce[:])
	return h.Sum(nil), nil
}

func VerifyServiceTargetControl(c ServiceTargetControl) error {
	if err := c.validate(true); err != nil {
		return err
	}
	message, err := ServiceTargetControlSigningBytes(c)
	if err != nil {
		return err
	}
	if !ed25519.Verify(ed25519.PublicKey(c.Coordinator.PublicKey[:]), message, c.Signature) {
		return errors.New("目标控制请求签名错误")
	}
	return nil
}

// ServiceTargetObservation是当前报告者签署的单目标原生事实，不是DATA资格。
// 所有索引比较只在Data组内进行；Subject/Grant的Meta位置仅绑定来源。
type ServiceTargetObservation struct {
	Subject                              ServiceClaim
	GrantActionID                        ActionID
	GrantPosition                        queue.Position
	GrantDigest                          [32]byte
	Target                               queue.ServiceTarget
	Reporter                             ServiceClaim
	Nonce                                [16]byte
	RequestDigest                        [32]byte
	ReplicaID                            uint64
	RunID, RequestID                     [16]byte
	Term, LeaderSession, RuntimeEpoch    uint64
	ReadIndex, AppliedIndex, CommitIndex uint64
	ConfigurationDigest                  [32]byte
	Fence                                queue.ServiceFenceRecord
	Capability                           queue.ServiceCapabilityRecord
	Signature                            []byte
}

func (o ServiceTargetObservation) Clone() ServiceTargetObservation {
	o.Signature = append([]byte(nil), o.Signature...)
	return o
}

func (o ServiceTargetObservation) validate(requireSignature bool) error {
	if o.Subject.Validate() != nil || o.Reporter.Validate() != nil || o.Subject.ClusterUID != o.Reporter.ClusterUID || o.Subject.MetaGroupUID != o.Reporter.MetaGroupUID || o.Target.Validate() != nil || o.Target.ClusterUID != string(o.Subject.ClusterUID) || o.Target.MetaGroupUID != string(o.Subject.MetaGroupUID) || o.GrantDigest == ([32]byte{}) || o.RequestDigest == ([32]byte{}) || o.Nonce == ([16]byte{}) || o.ReplicaID == 0 || o.RunID == ([16]byte{}) || o.RequestID == ([16]byte{}) || o.Term == 0 || o.LeaderSession == 0 || o.RuntimeEpoch == 0 || o.ConfigurationDigest == ([32]byte{}) || o.ReadIndex == 0 || o.ReadIndex > o.AppliedIndex || o.AppliedIndex > o.CommitIndex {
		return errors.New("目标观察身份、范围或新鲜读取水位无效")
	}
	expected := queue.ServiceExecution{Token: queue.ServiceToken{ClusterUID: string(o.Subject.ClusterUID), MetaGroupUID: string(o.Subject.MetaGroupUID), NodeUID: string(o.Subject.Instance.NodeUID), Epoch: o.Subject.Instance.ServiceEpoch, BootID: o.Subject.Instance.BootID, PublicKey: o.Subject.PublicKey}, ClaimActionID: string(o.Subject.ActionID), ClaimPosition: o.Subject.Position, GrantActionID: string(o.GrantActionID), GrantPosition: o.GrantPosition, Target: o.Target}
	if o.Fence.Validate() != nil || o.Capability.Validate() != nil || !queue.ValidateServiceExecution(&o.Fence, &o.Capability, expected) || o.Fence.InstalledPosition.Index > o.AppliedIndex || o.Capability.InstalledPosition.Index > o.ReadIndex || len(o.Signature) != ed25519.SignatureSize && (requireSignature || len(o.Signature) != 0) {
		return errors.New("目标观察未证明相同授权的完整持久head")
	}
	return nil
}

func ServiceTargetObservationSigningBytes(o ServiceTargetObservation) ([]byte, error) {
	if err := o.validate(false); err != nil {
		return nil, err
	}
	h := sha256.New()
	writeClaimText(h, "rivetmq.service.target-observation.v1")
	for _, claim := range []ServiceClaim{o.Subject, o.Reporter} {
		digest, _ := ServiceClaimDigest(claim)
		writeClaimBytes(h, digest[:])
	}
	writeClaimText(h, string(o.GrantActionID))
	writeClaimU64(h, o.GrantPosition.Index)
	writeClaimU32(h, o.GrantPosition.Ordinal)
	writeClaimBytes(h, o.GrantDigest[:])
	writeServiceGrantTargets(h, []queue.ServiceTarget{o.Target})
	for _, value := range [][]byte{o.Nonce[:], o.RequestDigest[:], o.RunID[:], o.RequestID[:], o.ConfigurationDigest[:]} {
		writeClaimBytes(h, value)
	}
	for _, value := range []uint64{o.ReplicaID, o.Term, o.LeaderSession, o.RuntimeEpoch, o.ReadIndex, o.AppliedIndex, o.CommitIndex, o.Fence.InstalledPosition.Index, o.Capability.InstalledPosition.Index} {
		writeClaimU64(h, value)
	}
	// 两个head的其余字段已经由validate逐字段约束为Subject/Grant/Target，避免漏签。
	return h.Sum(nil), nil
}

func VerifyServiceTargetObservation(o ServiceTargetObservation) error {
	if err := o.validate(true); err != nil {
		return err
	}
	message, err := ServiceTargetObservationSigningBytes(o)
	if err != nil {
		return err
	}
	if !ed25519.Verify(ed25519.PublicKey(o.Reporter.PublicKey[:]), message, o.Signature) {
		return errors.New("目标观察签名错误")
	}
	return nil
}

func ServiceTargetConfigurationDigest(voters []uint64) ([32]byte, error) {
	if len(voters) == 0 || len(voters) > maxServiceGrantTargets {
		return [32]byte{}, errors.New("观察配置数量无效")
	}
	h := sha256.New()
	writeClaimText(h, "rivetmq.service.target-voters.v1")
	writeClaimU32(h, uint32(len(voters)))
	for i, voter := range voters {
		if voter == 0 || i > 0 && voters[i-1] >= voter {
			return [32]byte{}, errors.New("观察配置必须为递增的唯一voter")
		}
		writeClaimU64(h, voter)
	}
	var out [32]byte
	copy(out[:], h.Sum(nil))
	return out, nil
}

// ServiceLifecycleView在同一Meta视图读取当前账本和不可变历史。
type ServiceLifecycleView interface {
	ServiceGrantLedger(ServiceInstanceID) (ServiceDataLedger, bool)
	ServiceDataGrant(ActionID) (ServiceDataGrant, bool)
	ServiceRetirement(ServiceInstanceID) (ServiceRetirementRecord, bool)
}

// ServiceLifecycleMutation与原动作、审计和新claim共同原子保存。
type ServiceLifecycleMutation struct {
	Ledgers    []ServiceDataLedger
	Grant      *ServiceDataGrant
	Retirement *ServiceRetirementRecord
}

func (w ServiceLifecycleMutation) Clone() ServiceLifecycleMutation {
	if w.Ledgers != nil {
		ledgers := make([]ServiceDataLedger, len(w.Ledgers))
		for i := range w.Ledgers {
			ledgers[i] = w.Ledgers[i].Clone()
		}
		w.Ledgers = ledgers
	}
	if w.Grant != nil {
		g := w.Grant.Clone()
		w.Grant = &g
	}
	if w.Retirement != nil {
		r := w.Retirement.Clone()
		w.Retirement = &r
	}
	return w
}

func ServiceLifecycleMutationDigest(w ServiceLifecycleMutation) ([32]byte, error) {
	if len(w.Ledgers) == 0 || len(w.Ledgers) > 2 {
		return [32]byte{}, errors.New("生命周期写集账本数量无效")
	}
	h := sha256.New()
	writeClaimText(h, "rivetmq.service.lifecycle-write.v1")
	writeClaimU32(h, uint32(len(w.Ledgers)))
	for i, ledger := range w.Ledgers {
		if ledger.Validate() != nil || i > 0 && (w.Ledgers[i-1].Claim.Instance.NodeUID != ledger.Claim.Instance.NodeUID || w.Ledgers[i-1].Claim.Instance.ServiceEpoch >= ledger.Claim.Instance.ServiceEpoch) {
			return [32]byte{}, errors.New("生命周期账本身份或顺序无效")
		}
		writeClaimBytes(h, ledger.Digest[:])
	}
	if w.Grant == nil {
		writeClaimU32(h, 0)
	} else {
		if w.Grant.Validate() != nil {
			return [32]byte{}, errors.New("生命周期授权无效")
		}
		writeClaimU32(h, 1)
		writeClaimBytes(h, w.Grant.Digest[:])
	}
	if w.Retirement == nil {
		writeClaimU32(h, 0)
	} else {
		if w.Retirement.Validate() != nil {
			return [32]byte{}, errors.New("生命周期退休闭包无效")
		}
		writeClaimU32(h, 1)
		writeClaimBytes(h, w.Retirement.Digest[:])
	}
	var digest [32]byte
	copy(digest[:], h.Sum(nil))
	return digest, nil
}

// ServiceTargetPlacementDigest绑定完整分区定义及副本顺序；调用前必须验证定义。
func ServiceTargetPlacementDigest(partition PartitionDefinition) ([32]byte, error) {
	if err := partition.Validate(); err != nil {
		return [32]byte{}, err
	}
	members := make([]queue.ReplicaMember, len(partition.Replicas))
	for i, replica := range partition.Replicas {
		members[i] = queue.ReplicaMember{NodeUID: string(replica.NodeUID), ReplicaID: replica.ReplicaID}
	}
	return queue.ReplicaPlacementDigest(partition.QueueUID, partition.UID, partition.OwnerGroupUID, partition.PlacementEpoch, string(partition.State), members)
}

func (in GrantServiceDataInput) Validate(admin AdminContext) error {
	return validateServiceDataGrantRequestShape(admin, in, true)
}

// GrantServiceDataInput保留完整原始签名请求；Meta提交位置由apply另行分配。
type GrantServiceDataInput struct {
	Claim          ServiceClaim
	SecurityEpoch  uint64
	SecurityDigest [32]byte
	Targets        []queue.ServiceTarget
	Nonce          [16]byte
	Signature      []byte
}

func (in GrantServiceDataInput) Clone() GrantServiceDataInput {
	in.Targets = append([]queue.ServiceTarget(nil), in.Targets...)
	in.Signature = append([]byte(nil), in.Signature...)
	return in
}

func validateServiceDataGrantRequestShape(admin AdminContext, in GrantServiceDataInput, requireSignature bool) error {
	if admin.Validate() != nil || in.Claim.Validate() != nil || admin.ActionID == in.Claim.ActionID || in.SecurityEpoch == 0 || in.SecurityDigest == ([32]byte{}) || in.Nonce == ([16]byte{}) {
		return errors.New("数据授权原请求来源或安全状态无效")
	}
	if len(in.Signature) != ed25519.SignatureSize && (requireSignature || len(in.Signature) != 0) {
		return errors.New("数据授权原请求签名长度无效")
	}
	return validateServiceGrantTargets(in.Claim, in.Targets, false)
}

// ServiceDataGrantSigningBytes绑定完整Admin、claim、DATA用途及授权输入。
// 先有界检查再计算摘要；不签入尚未产生的Meta提交位置。
func ServiceDataGrantSigningBytes(admin AdminContext, in GrantServiceDataInput) ([]byte, error) {
	if err := validateServiceDataGrantRequestShape(admin, in, false); err != nil {
		return nil, err
	}
	claim, err := ServiceClaimDigest(in.Claim)
	if err != nil {
		return nil, err
	}
	h := sha256.New()
	writeClaimText(h, "rivetmq.service.data-grant-request.v1")
	writeClaimU32(h, uint32(AuthorityData))
	writeClaimBytes(h, claim[:])
	for _, text := range []string{string(admin.ActionID), admin.Principal, admin.Reason, admin.RequestID, admin.Source, admin.ObservedWallTime} {
		writeClaimText(h, text)
	}
	writeClaimU64(h, in.SecurityEpoch)
	writeClaimBytes(h, in.SecurityDigest[:])
	writeClaimBytes(h, in.Nonce[:])
	writeServiceGrantTargets(h, in.Targets)
	return h.Sum(nil), nil
}

func VerifyServiceDataGrantRequest(admin AdminContext, in GrantServiceDataInput) error {
	if err := validateServiceDataGrantRequestShape(admin, in, true); err != nil {
		return err
	}
	message, err := ServiceDataGrantSigningBytes(admin, in)
	if err != nil {
		return err
	}
	if !ed25519.Verify(ed25519.PublicKey(in.Claim.PublicKey[:]), message, in.Signature) {
		return errors.New("数据授权原请求签名无效")
	}
	return nil
}

// ServiceDataGrantFromRequest只组装已验签请求和给定Meta位置，不证明其已提交。
// 真实apply仍须先校验当前head、原Action、安全epoch和完整目标定义。
func ServiceDataGrantFromRequest(admin AdminContext, in GrantServiceDataInput, at queue.Position) (ServiceDataGrant, error) {
	if err := VerifyServiceDataGrantRequest(admin, in); err != nil {
		return ServiceDataGrant{}, err
	}
	grant := ServiceDataGrant{Claim: in.Claim, ActionID: admin.ActionID, Position: at, SecurityEpoch: in.SecurityEpoch, SecurityDigest: in.SecurityDigest, Targets: in.Targets}
	digest, err := ServiceDataGrantDigest(grant)
	if err != nil {
		return ServiceDataGrant{}, err
	}
	grant.Digest = digest
	return grant.Clone(), nil
}

// ServiceDataGrant是Meta提交后的不可变授权记录，Position属于Meta日志域。
// 结构校验/摘要不替代真实Meta apply的当前claim、签名、资源与原Action校验。
type ServiceDataGrant struct {
	Claim          ServiceClaim
	ActionID       ActionID
	Position       queue.Position
	SecurityEpoch  uint64
	SecurityDigest [32]byte
	Targets        []queue.ServiceTarget
	Digest         [32]byte
}

func (g ServiceDataGrant) Clone() ServiceDataGrant {
	g.Targets = append([]queue.ServiceTarget(nil), g.Targets...)
	return g
}

func validateServiceGrantTargets(claim ServiceClaim, targets []queue.ServiceTarget, allowEmpty bool) error {
	if len(targets) > maxServiceGrantTargets || !allowEmpty && len(targets) == 0 {
		return errors.New("服务授权目标数量无效")
	}
	for i, target := range targets {
		if target.Validate() != nil || target.ClusterUID != string(claim.ClusterUID) || target.MetaGroupUID != string(claim.MetaGroupUID) {
			return errors.New("服务授权目标作用域无效")
		}
		for _, text := range []string{target.ClusterUID, target.MetaGroupUID, string(target.QueueUID), string(target.PartitionUID), string(target.OwnerGroupUID)} {
			if validateMetaText(text, 1, 128) != nil {
				return errors.New("服务授权目标文本无效")
			}
		}
		if i > 0 && compareServiceGrantTargets(targets[i-1], target) >= 0 {
			return errors.New("服务授权目标重复或未规范排序")
		}
	}
	return nil
}

func compareServiceGrantTargets(a, b queue.ServiceTarget) int {
	left := [...]string{a.ClusterUID, a.MetaGroupUID, string(a.QueueUID), string(a.PartitionUID), string(a.OwnerGroupUID)}
	right := [...]string{b.ClusterUID, b.MetaGroupUID, string(b.QueueUID), string(b.PartitionUID), string(b.OwnerGroupUID)}
	for i := range left {
		if c := strings.Compare(left[i], right[i]); c != 0 {
			return c
		}
	}
	for _, pair := range [][2]uint64{{a.LifecycleEpoch, b.LifecycleEpoch}, {a.PlacementEpoch, b.PlacementEpoch}} {
		if pair[0] < pair[1] {
			return -1
		}
		if pair[0] > pair[1] {
			return 1
		}
	}
	return bytes.Compare(a.PlacementDigest[:], b.PlacementDigest[:])
}

func writeServiceGrantTargets(h hash.Hash, targets []queue.ServiceTarget) {
	writeClaimU32(h, uint32(len(targets)))
	for _, t := range targets {
		for _, v := range []string{t.ClusterUID, t.MetaGroupUID, string(t.QueueUID), string(t.PartitionUID), string(t.OwnerGroupUID)} {
			writeClaimText(h, v)
		}
		writeClaimU64(h, t.LifecycleEpoch)
		writeClaimU64(h, t.PlacementEpoch)
		writeClaimBytes(h, t.PlacementDigest[:])
	}
}

func ServiceDataGrantDigest(g ServiceDataGrant) ([32]byte, error) {
	if g.Claim.Validate() != nil || validateMetaText(string(g.ActionID), 1, 128) != nil || g.ActionID == g.Claim.ActionID || g.Position.Ordinal != 0 || g.Position.Index <= g.Claim.Position.Index || g.SecurityEpoch == 0 || g.SecurityDigest == ([32]byte{}) {
		return [32]byte{}, errors.New("服务授权来源、位置或安全状态无效")
	}
	if err := validateServiceGrantTargets(g.Claim, g.Targets, false); err != nil {
		return [32]byte{}, err
	}
	claim, _ := ServiceClaimDigest(g.Claim)
	h := sha256.New()
	writeClaimText(h, "rivetmq.service.data-grant.v1")
	writeClaimBytes(h, claim[:])
	writeClaimText(h, string(g.ActionID))
	writeClaimU64(h, g.Position.Index)
	writeClaimU32(h, g.Position.Ordinal)
	writeClaimU64(h, g.SecurityEpoch)
	writeClaimBytes(h, g.SecurityDigest[:])
	writeServiceGrantTargets(h, g.Targets)
	var digest [32]byte
	copy(digest[:], h.Sum(nil))
	return digest, nil
}

func (g ServiceDataGrant) Validate() error {
	digest, err := ServiceDataGrantDigest(g)
	if err != nil {
		return err
	}
	if digest != g.Digest {
		return errors.New("服务授权摘要不匹配")
	}
	return nil
}

// ServiceGrantHead只保留最新不可变记录的定位和摘要；完整授权历史另行持久保存。
type ServiceGrantHead struct {
	ActionID       ActionID
	Position       queue.Position
	Digest         [32]byte
	SecurityEpoch  uint64
	SecurityDigest [32]byte
}

// ServiceDataLedger保存所有曾授权目标的有界并集，不按最新placement缩减。
// FrozenBy的Meta位置用于授权/接管排序，不能与Data安装位置比较。
type ServiceDataLedger struct {
	Claim             ServiceClaim
	Latest            ServiceGrantHead
	Targets           []queue.ServiceTarget
	ObservedPositions []queue.Position `json:",omitempty"`
	FrozenBy          ServiceClaim
	Digest            [32]byte
}

func (l ServiceDataLedger) Clone() ServiceDataLedger {
	l.ObservedPositions = append([]queue.Position(nil), l.ObservedPositions...)
	l.Targets = append([]queue.ServiceTarget(nil), l.Targets...)
	return l
}

func NewServiceDataLedger(claim ServiceClaim) (ServiceDataLedger, error) {
	l := ServiceDataLedger{Claim: claim}
	digest, err := serviceDataLedgerDigest(l)
	if err != nil {
		return ServiceDataLedger{}, err
	}
	l.Digest = digest
	return l, nil
}

func serviceDataLedgerDigest(l ServiceDataLedger) ([32]byte, error) {
	if l.Claim.Validate() != nil {
		return [32]byte{}, errors.New("服务账本claim无效")
	}
	if err := validateServiceGrantTargets(l.Claim, l.Targets, true); err != nil {
		return [32]byte{}, err
	}
	if l.Latest == (ServiceGrantHead{}) {
		if len(l.Targets) != 0 {
			return [32]byte{}, errors.New("非空账本缺少授权定位")
		}
	} else if len(l.Targets) == 0 || validateMetaText(string(l.Latest.ActionID), 1, 128) != nil || l.Latest.ActionID == l.Claim.ActionID || l.Latest.Position.Ordinal != 0 || l.Latest.Position.Index <= l.Claim.Position.Index || l.Latest.Digest == ([32]byte{}) || l.Latest.SecurityEpoch == 0 || l.Latest.SecurityDigest == ([32]byte{}) {
		return [32]byte{}, errors.New("服务账本授权头无效")
	}
	if len(l.ObservedPositions) != 0 && len(l.ObservedPositions) != len(l.Targets) {
		return [32]byte{}, errors.New("目标证据定位数量不匹配")
	}
	for _, p := range l.ObservedPositions {
		if p != (queue.Position{}) && (p.Ordinal != 0 || p.Index <= l.Latest.Position.Index || l.FrozenBy != (ServiceClaim{}) && p.Index >= l.FrozenBy.Position.Index) {
			return [32]byte{}, errors.New("目标证据Meta位置无效")
		}
	}
	if l.FrozenBy != (ServiceClaim{}) && (!validServiceSuccessor(l.Claim, l.Latest.Position, l.FrozenBy) || l.FrozenBy.ActionID == l.Latest.ActionID) {
		return [32]byte{}, errors.New("服务账本冻结来源无效")
	}
	claim, _ := ServiceClaimDigest(l.Claim)
	h := sha256.New()
	writeClaimText(h, "rivetmq.service.data-ledger.v1")
	writeClaimBytes(h, claim[:])
	writeClaimText(h, string(l.Latest.ActionID))
	writeClaimU64(h, l.Latest.Position.Index)
	writeClaimU32(h, l.Latest.Position.Ordinal)
	writeClaimBytes(h, l.Latest.Digest[:])
	writeClaimU64(h, l.Latest.SecurityEpoch)
	writeClaimBytes(h, l.Latest.SecurityDigest[:])
	if l.FrozenBy == (ServiceClaim{}) {
		writeClaimU32(h, 0)
	} else {
		next, _ := ServiceClaimDigest(l.FrozenBy)
		writeClaimU32(h, 1)
		writeClaimBytes(h, next[:])
	}
	writeServiceGrantTargets(h, l.Targets)
	if len(l.ObservedPositions) != 0 {
		writeClaimText(h, "rivetmq.service.target-evidence.v1")
		for _, p := range l.ObservedPositions {
			writeClaimU64(h, p.Index)
			writeClaimU32(h, p.Ordinal)
		}
	}
	var out [32]byte
	copy(out[:], h.Sum(nil))
	return out, nil
}

func (l ServiceDataLedger) Validate() error {
	d, err := serviceDataLedgerDigest(l)
	if err != nil {
		return err
	}
	if d != l.Digest {
		return errors.New("服务账本摘要不匹配")
	}
	return nil
}

// AdvanceServiceDataLedger只负责确定性闭包，不把传入的head当作已获网络认证的事实。
// Meta reducer须先从同一view取权威head并完成原Action重放、完整请求签名和资源验证。
func AdvanceServiceDataLedger(current ServiceDataLedger, authoritative ServiceClaim, grant ServiceDataGrant) (ServiceDataLedger, ResultCode, error) {
	if err := current.Validate(); err != nil {
		return ServiceDataLedger{}, "", err
	}
	before := current.Clone()
	if grant.Validate() != nil {
		return before, CodeInvalidState, nil
	}
	if grant.Claim != current.Claim || authoritative != current.Claim {
		return before, CodeStaleFence, nil
	}
	if grant.ActionID == current.Latest.ActionID && grant.Position == current.Latest.Position {
		if grant.Digest == current.Latest.Digest {
			return before, CodeAlreadyApplied, nil
		}
		return before, CodeConflict, nil
	}
	if grant.ActionID == current.Latest.ActionID {
		return before, CodeConflict, nil
	}
	if current.FrozenBy != (ServiceClaim{}) {
		return before, CodeStaleFence, nil
	}
	if grant.Position.Index <= current.Latest.Position.Index {
		return before, CodeStaleFence, nil
	}
	if current.Latest.SecurityEpoch > grant.SecurityEpoch {
		return before, CodeStaleFence, nil
	}
	if current.Latest.SecurityEpoch == grant.SecurityEpoch && current.Latest.SecurityDigest != grant.SecurityDigest {
		return before, CodeConflict, nil
	}
	// 输入各不超过1024，先有界合并再去重，绝不截断目标来迁就预算。
	targets := append(append(make([]queue.ServiceTarget, 0, len(current.Targets)+len(grant.Targets)), current.Targets...), grant.Targets...)
	sort.Slice(targets, func(i, j int) bool { return compareServiceGrantTargets(targets[i], targets[j]) < 0 })
	n := 0
	for _, target := range targets {
		if n == 0 || targets[n-1] != target {
			targets[n] = target
			n++
		}
	}
	if n > maxServiceGrantTargets {
		return before, CodeInvalidState, nil
	}
	before.Targets = append([]queue.ServiceTarget(nil), targets[:n]...)
	before.ObservedPositions = nil
	before.Latest = ServiceGrantHead{ActionID: grant.ActionID, Position: grant.Position, Digest: grant.Digest, SecurityEpoch: grant.SecurityEpoch, SecurityDigest: grant.SecurityDigest}
	before.Digest, _ = serviceDataLedgerDigest(before)
	return before, CodeApplied, nil
}

func validateServiceGrantAudit(a AuditRecord) error {
	if a.Kind != CmdGrantServiceData || a.GrantRequest == nil || a.GrantRequest.Validate(a.Context) != nil || a.Fingerprint == ([32]byte{}) || a.Sequence == 0 || a.Position.Index == 0 || a.Position.Ordinal != 0 || !validResultCode(a.Result.Code) || a.Result.Code == CodeAlreadyApplied || a.Result.ActionID != a.Context.ActionID || a.Result.AuditSequence != a.Sequence || a.Result.AppliedPosition != a.Position || a.Result.NodeUID != a.GrantRequest.Claim.Instance.NodeUID || a.Result.QueueUID != "" || a.Result.Revision != a.GrantRequest.Claim.Instance.ServiceEpoch {
		return errors.New("授权审计原请求或结果身份无效")
	}
	if a.Result.Code == CodeApplied && (VerifyServiceDataGrantRequest(a.Context, *a.GrantRequest) != nil || a.ServiceLifecycleDigest == ([32]byte{})) || a.Result.Code != CodeApplied && a.ServiceLifecycleDigest != ([32]byte{}) {
		return errors.New("授权审计成功证明或写集摘要无效")
	}
	command := Command{Kind: CmdGrantServiceData, ClusterUID: a.GrantRequest.Claim.ClusterUID, MetaGroupUID: a.GrantRequest.Claim.MetaGroupUID, Admin: &a.Context, GrantServiceData: a.GrantRequest}
	fingerprint, err := AdminFingerprint(command)
	if err != nil || fingerprint != a.Fingerprint {
		return errors.New("授权审计指纹不能从原请求重建")
	}
	if a.ActionConflict != nil && (a.Result.Code != CodeConflict || a.ActionConflict.ActionID != a.Context.ActionID || a.ActionConflict.AttemptedFingerprint != a.Fingerprint || a.ActionConflict.OriginalFingerprint == ([32]byte{}) || a.ActionConflict.OriginalFingerprint == a.ActionConflict.AttemptedFingerprint) {
		return errors.New("授权动作冲突摘要无效")
	}
	other := a
	other.GrantRequest = nil
	other.ServiceLifecycleDigest = [32]byte{}
	other.Sequence = 0
	other.Position = queue.Position{}
	other.Context = AdminContext{}
	other.Kind = ""
	other.Fingerprint = [32]byte{}
	other.Result = Result{}
	other.ActionConflict = nil
	if !reflect.DeepEqual(other, AuditRecord{}) {
		return errors.New("授权审计混入其他写族")
	}
	return nil
}

func validateGrantMutationEnvelope(b MutationBatch) error {
	if b.MetaWrite == nil || b.MetaWrite.Validate() != nil || len(b.AuditWrites) != 1 {
		return errors.New("授权写缺少Meta/审计")
	}
	a := b.AuditWrites[0]
	if validateServiceGrantAudit(a) != nil || b.MetaWrite.AuditSequence != a.Sequence || b.MetaWrite.AppliedPosition != a.Position || a.GrantRequest.Claim.ClusterUID != b.MetaWrite.ClusterUID || a.GrantRequest.Claim.MetaGroupUID != b.MetaWrite.MetaGroupUID {
		return errors.New("授权写审计链无效")
	}
	cmd := Command{Kind: CmdGrantServiceData, ClusterUID: b.MetaWrite.ClusterUID, MetaGroupUID: b.MetaWrite.MetaGroupUID, Admin: &a.Context, GrantServiceData: a.GrantRequest}
	fp, err := AdminFingerprint(cmd)
	if err != nil || fp != a.Fingerprint {
		return errors.New("授权写原命令摘要不匹配")
	}
	other := b
	other.MetaWrite = nil
	other.AuditWrites = nil
	other.ActionWrites = nil
	other.ServiceLifecycle = nil
	if !other.Empty() {
		return errors.New("授权写混入其他业务写族")
	}
	if a.ActionConflict != nil {
		if len(b.ActionWrites) != 0 {
			return errors.New("冲突改写原回执")
		}
	} else if len(b.ActionWrites) != 1 || b.ActionWrites[0] != (ActionReceipt{ActionID: a.Context.ActionID, Fingerprint: a.Fingerprint, AuditSequence: a.Sequence, FirstResult: a.Result}) {
		return errors.New("授权写缺少唯一首次回执")
	}
	return nil
}

func claimFromSession(group MetaGroupUID, r ServiceSessionRecord) ServiceClaim {
	return ServiceClaim{ClusterUID: r.ClusterUID, MetaGroupUID: group, Instance: r.Instance, PublicKey: r.PublicKey, ActionID: r.ClaimActionID, Position: r.ClaimPosition}
}

func validateServiceLifecycleBatch(b MutationBatch) error {
	var audit *AuditRecord
	for i := range b.AuditWrites {
		a := &b.AuditWrites[i]
		if a.Kind == CmdGrantServiceData || a.Kind == CmdBeginServiceTakeover || a.Kind == CmdRecordServiceTarget {
			audit = a
		}
		if a.Kind != CmdGrantServiceData && a.GrantRequest != nil {
			return errors.New("非授权写混入原请求")
		}
		if a.Kind != CmdRecordServiceTarget && a.TargetRequest != nil {
			return errors.New("非目标观察混入原请求")
		}
		if a.Kind != CmdGrantServiceData && a.Kind != CmdBeginServiceTakeover && a.Kind != CmdRecordServiceTarget && a.ServiceLifecycleDigest != ([32]byte{}) {
			return errors.New("其他审计混入生命周期摘要")
		}
	}
	if audit == nil {
		if b.ServiceLifecycle != nil {
			return errors.New("其他写族混入生命周期写")
		}
		return nil
	}
	if len(b.AuditWrites) != 1 {
		return errors.New("生命周期写必须唯一审计")
	}
	if audit.Result.Code != CodeApplied {
		if b.ServiceLifecycle != nil || audit.ServiceLifecycleDigest != ([32]byte{}) {
			return errors.New("拒绝动作含生命周期写")
		}
		return nil
	}
	if b.ServiceLifecycle == nil || b.MetaWrite == nil {
		return errors.New("成功动作缺少原子账本写")
	}
	w := b.ServiceLifecycle
	d, err := ServiceLifecycleMutationDigest(*w)
	if err != nil || d != audit.ServiceLifecycleDigest {
		return errors.New("生命周期写摘要不匹配")
	}
	if audit.Kind == CmdRecordServiceTarget {
		return validateTargetMutationEnvelope(b)
	}
	if audit.Kind == CmdGrantServiceData {
		if audit.GrantRequest == nil || w.Grant == nil || w.Retirement != nil || len(w.Ledgers) != 1 {
			return errors.New("授权写数量或类型不匹配")
		}
		expected, err := ServiceDataGrantFromRequest(audit.Context, *audit.GrantRequest, audit.Position)
		if err != nil || !reflect.DeepEqual(expected, *w.Grant) {
			return errors.New("授权写与原请求不匹配")
		}
		l := w.Ledgers[0]
		g := w.Grant
		if l.Claim != g.Claim || l.FrozenBy != (ServiceClaim{}) || l.Latest != (ServiceGrantHead{ActionID: g.ActionID, Position: g.Position, Digest: g.Digest, SecurityEpoch: g.SecurityEpoch, SecurityDigest: g.SecurityDigest}) {
			return errors.New("授权写未同步账本头")
		}
		for _, target := range g.Targets {
			i := sort.Search(len(l.Targets), func(i int) bool { return compareServiceGrantTargets(l.Targets[i], target) >= 0 })
			if i == len(l.Targets) || l.Targets[i] != target {
				return errors.New("授权写账本丢目标")
			}
		}
	} else {
		if audit.AfterServiceSession == nil || w.Grant != nil {
			return errors.New("接管写缺新会话或混入授权")
		}
		claim := claimFromSession(b.MetaWrite.MetaGroupUID, *audit.AfterServiceSession)
		root, err := NewServiceDataLedger(claim)
		if err != nil || !reflect.DeepEqual(root, w.Ledgers[len(w.Ledgers)-1]) {
			return errors.New("新claim缺显式完整空账本")
		}
		if audit.BeforeServiceSession == nil {
			if len(w.Ledgers) != 1 || w.Retirement != nil {
				return errors.New("首次claim混入退休写")
			}
		} else {
			if len(w.Ledgers) != 2 || w.Retirement == nil || w.Ledgers[0].Claim != claimFromSession(b.MetaWrite.MetaGroupUID, *audit.BeforeServiceSession) || w.Ledgers[0].FrozenBy != claim || w.Retirement.Subject != w.Ledgers[0].Claim || w.Retirement.LatestGrant != w.Ledgers[0].Latest || w.Retirement.Successor != claim || !reflect.DeepEqual(w.Retirement.Targets, w.Ledgers[0].Targets) {
				return errors.New("接管缺原子冻结旧账本/退休闭包")
			}
		}
	}
	return nil
}

// ServiceGrantTargetMatches用实际定义核对目标，不按发起节点本机placement过滤。
func ServiceGrantTargetMatches(view ReadView, target queue.ServiceTarget) (bool, error) {
	definition, found := view.Queue(target.QueueUID)
	if !found {
		return false, nil
	}
	if definition.UID != target.QueueUID || definition.Validate() != nil {
		return false, invalidView("授权队列定义损坏")
	}
	partition, found := view.Partition(target.PartitionUID)
	if !found {
		return false, nil
	}
	if partition.UID != target.PartitionUID || partition.Validate() != nil {
		return false, invalidView("授权分区定义损坏")
	}
	digest, err := ServiceTargetPlacementDigest(partition)
	if err != nil {
		return false, err
	}
	listed := false
	for _, id := range definition.Partitions {
		if id == target.PartitionUID {
			listed = true
			break
		}
	}
	return listed && partition.State == PartitionActive && definition.Mode != queue.ModeCreating && definition.Mode != queue.ModeDeleted && definition.LifecycleEpoch == target.LifecycleEpoch && partition.QueueUID == target.QueueUID && partition.OwnerGroupUID == target.OwnerGroupUID && partition.PlacementEpoch == target.PlacementEpoch && digest == target.PlacementDigest, nil
}

func reduceServiceDataGrant(view ReadView, state StateMeta, cmd Command, ctx ApplyContext, fp [32]byte) (MutationBatch, Result, error) {
	lv, ok := view.(ServiceLifecycleView)
	if !ok {
		return MutationBatch{}, Result{}, invalidView("授权需要ServiceLifecycleView")
	}
	sv, ok := view.(SecurityView)
	if !ok {
		return MutationBatch{}, Result{}, invalidView("授权需要SecurityView")
	}
	in := cmd.GrantServiceData
	finish := func(code ResultCode, write *ServiceLifecycleMutation, conflict *ActionConflictSummary) (MutationBatch, Result, error) {
		if state.AuditSequence == ^uint64(0) {
			return MutationBatch{}, Result{}, invalidView("AuditSequence溢出")
		}
		next := state
		next.AppliedPosition = ctx.Position
		next.AuditSequence++
		r := Result{Code: code, ActionID: cmd.Admin.ActionID, AuditSequence: next.AuditSequence, AppliedPosition: ctx.Position, NodeUID: in.Claim.Instance.NodeUID, Revision: in.Claim.Instance.ServiceEpoch}
		request := in.Clone()
		a := AuditRecord{Sequence: next.AuditSequence, Position: ctx.Position, Context: *cmd.Admin, Kind: cmd.Kind, Fingerprint: fp, GrantRequest: &request, ActionConflict: conflict, Result: r}
		if write != nil {
			d, err := ServiceLifecycleMutationDigest(*write)
			if err != nil {
				return MutationBatch{}, Result{}, err
			}
			a.ServiceLifecycleDigest = d
		}
		b := MutationBatch{MetaWrite: &next, AuditWrites: []AuditRecord{a}, ServiceLifecycle: write}
		if conflict == nil {
			b.ActionWrites = []ActionReceipt{{ActionID: cmd.Admin.ActionID, Fingerprint: fp, AuditSequence: a.Sequence, FirstResult: r}}
		}
		if err := b.Validate(); err != nil {
			return MutationBatch{}, Result{}, invalidView("授权候选无效: %v", err)
		}
		return b.Clone(), r, nil
	}
	if receipt, found := view.Action(cmd.Admin.ActionID); found {
		a, exists := view.Audit(receipt.AuditSequence)
		if !exists || validateStoredAudit(a, state) != nil || receipt.ActionID != cmd.Admin.ActionID || receipt.Fingerprint != a.Fingerprint || receipt.FirstResult != a.Result || receipt.AuditSequence != a.Sequence {
			return MutationBatch{}, Result{}, invalidView("授权原Action/审计损坏")
		}
		if receipt.Fingerprint != fp {
			return finish(CodeConflict, nil, &ActionConflictSummary{ActionID: cmd.Admin.ActionID, OriginalFingerprint: receipt.Fingerprint, AttemptedFingerprint: fp})
		}
		if a.Kind != cmd.Kind || a.GrantRequest == nil || !reflect.DeepEqual(*a.GrantRequest, *in) || a.Context != *cmd.Admin {
			return MutationBatch{}, Result{}, invalidView("授权原请求损坏")
		}
		if a.Result.Code == CodeApplied {
			old, found := lv.ServiceDataGrant(cmd.Admin.ActionID)
			expected, err := ServiceDataGrantFromRequest(a.Context, *a.GrantRequest, a.Position)
			if !found || err != nil || !reflect.DeepEqual(old, expected) {
				return MutationBatch{}, Result{}, invalidView("已授权不可变原记录缺失或不匹配")
			}
		}
		r := receipt.FirstResult
		if r.Code == CodeApplied {
			r.Code = CodeAlreadyApplied
		}
		next := state
		next.AppliedPosition = ctx.Position
		return MutationBatch{MetaWrite: &next}, r, nil
	}
	if VerifyServiceDataGrantRequest(*cmd.Admin, *in) != nil {
		return finish(CodeInvalidState, nil, nil)
	}
	if !serviceClaimIsCurrent(view, state, in.Claim) {
		return finish(CodeStaleFence, nil, nil)
	}
	node, found := view.Node(in.Claim.Instance.NodeUID)
	if found && (node.UID != in.Claim.Instance.NodeUID || node.Validate() != nil) {
		return MutationBatch{}, Result{}, invalidView("授权节点记录损坏")
	}
	if !found || node.State != NodeActive {
		return finish(CodeInvalidState, nil, nil)
	}
	// 目录读取后的角色仍可能变化；新DATA授权必须在实际apply再次核验。
	catalog, ok := view.(CatalogView)
	if !ok {
		return MutationBatch{}, Result{}, invalidView("授权需要CatalogView")
	}
	attrs, found := catalog.CatalogAttributes(node.UID)
	if !found || attrs.Validate() != nil || attrs.NodeUID != node.UID || attrs.NodeRevision != node.Revision {
		return MutationBatch{}, Result{}, invalidView("授权节点属性缺失或损坏")
	}
	if attrs.Roles&NodeRoleData == 0 {
		return finish(CodeInvalidState, nil, nil)
	}
	instance, found := sv.ServiceInstance(in.Claim.Instance)
	if found && (instance.Validate() != nil || instance.ID != in.Claim.Instance || instance.ClusterUID != state.ClusterUID || instance.RegisteredPosition.Index > state.AppliedPosition.Index) {
		return MutationBatch{}, Result{}, invalidView("授权服务记录损坏")
	}
	if !found || instance.Stop != nil || instance.PublicKey != in.Claim.PublicKey || instance.RegisteredPosition.Index < in.Claim.Position.Index {
		return finish(CodeInvalidState, nil, nil)
	}
	security, found := sv.Security()
	if !found || !security.Initialized {
		return finish(CodeInvalidState, nil, nil)
	}
	if security.Validate() != nil {
		return MutationBatch{}, Result{}, invalidView("授权安全状态无效")
	}
	if security.Epoch != in.SecurityEpoch || security.Digest != in.SecurityDigest {
		return finish(CodeStaleFence, nil, nil)
	}
	for _, target := range in.Targets {
		matches, err := ServiceGrantTargetMatches(view, target)
		if err != nil {
			return MutationBatch{}, Result{}, err
		}
		if !matches {
			return finish(CodeStaleFence, nil, nil)
		}
	}
	ledger, found := lv.ServiceGrantLedger(in.Claim.Instance)
	if !found || ledger.Claim != in.Claim || ledger.Validate() != nil || ledger.Latest.Position.Index > state.AppliedPosition.Index {
		return MutationBatch{}, Result{}, invalidView("授权原始账本缺失或损坏")
	}
	grant, err := ServiceDataGrantFromRequest(*cmd.Admin, *in, ctx.Position)
	if err != nil {
		return finish(CodeInvalidState, nil, nil)
	}
	after, code, err := AdvanceServiceDataLedger(ledger, in.Claim, grant)
	if err != nil {
		return MutationBatch{}, Result{}, invalidView("授权账本转换失败: %v", err)
	}
	if code != CodeApplied {
		return finish(code, nil, nil)
	}
	write := &ServiceLifecycleMutation{Ledgers: []ServiceDataLedger{after}, Grant: &grant}
	allowed, err := CheckActiveServiceBudget(view, MutationBatch{ServiceLifecycle: write})
	if err != nil {
		return MutationBatch{}, Result{}, invalidView("数据授权活动闭包预算检查失败: %v", err)
	}
	if !allowed {
		return finish(CodeResourceLimit, nil, nil)
	}
	return finish(CodeApplied, write, nil)
}
