package meta

import (
	"crypto/ed25519"
	"crypto/sha256"
	"errors"
	"reflect"
	"sort"

	"github.com/dong123444/RivetMQ/internal/queue"
)

// RecordServiceTargetInput保留固定原控制来源与报告者签名，完整grant只从不可变历史恢复。
type RecordServiceTargetInput struct {
	Coordinator      ServiceClaim
	ControlSignature []byte
	Observation      ServiceTargetObservation
}

func (in RecordServiceTargetInput) Clone() RecordServiceTargetInput {
	in.ControlSignature = append([]byte(nil), in.ControlSignature...)
	in.Observation = in.Observation.Clone()
	return in
}

func (in RecordServiceTargetInput) Validate() error {
	if in.Coordinator.Validate() != nil || in.Observation.validate(true) != nil || len(in.ControlSignature) != ed25519.SignatureSize || in.Coordinator.ClusterUID != in.Observation.Subject.ClusterUID || in.Coordinator.MetaGroupUID != in.Observation.Subject.MetaGroupUID {
		return errors.New("目标记录协调来源、观察或作用域无效")
	}
	return nil
}

// VerifyServiceTargetRecord只验证固定历史和签名。当前角色、会话和placement由实际apply另行裁决。
func VerifyServiceTargetRecord(in RecordServiceTargetInput, grant ServiceDataGrant, bootstrap [32]byte) error {
	if err := in.Validate(); err != nil {
		return err
	}
	o := in.Observation
	if grant.Claim != o.Subject || grant.ActionID != o.GrantActionID || grant.Position != o.GrantPosition || grant.Digest != o.GrantDigest {
		return errors.New("目标观察不属于原授权")
	}
	control := ServiceTargetControl{Kind: ServiceTargetObserve, Coordinator: in.Coordinator, Grant: grant, Target: o.Target, Owner: o.Reporter.Instance.NodeUID, OwnerReplicaID: o.ReplicaID, BootstrapDigest: bootstrap, Nonce: o.Nonce, Signature: in.ControlSignature}
	if err := VerifyServiceTargetControl(control); err != nil {
		return err
	}
	message, err := ServiceTargetControlSigningBytes(control)
	if err != nil || !reflect.DeepEqual(message, o.RequestDigest[:]) {
		return errors.New("目标观察未绑定完整原协调请求")
	}
	return VerifyServiceTargetObservation(o)
}

func serviceTargetRecordFingerprint(cmd Command) ([32]byte, error) {
	in := cmd.RecordServiceTarget
	message, err := ServiceTargetObservationSigningBytes(in.Observation)
	if err != nil {
		return [32]byte{}, err
	}
	h := sha256.New()
	writeClaimText(h, "rivetmq.meta.target-record.v1")
	for _, s := range []string{string(cmd.ClusterUID), string(cmd.MetaGroupUID), string(cmd.Admin.ActionID), cmd.Admin.Principal, cmd.Admin.Reason, cmd.Admin.RequestID, cmd.Admin.Source, cmd.Admin.ObservedWallTime} {
		writeClaimText(h, s)
	}
	digest, _ := ServiceClaimDigest(in.Coordinator)
	for _, b := range [][]byte{digest[:], in.ControlSignature, message, in.Observation.Signature} {
		writeClaimBytes(h, b)
	}
	var out [32]byte
	copy(out[:], h.Sum(nil))
	return out, nil
}

// ObserveServiceDataLedger仅推进当前grant的一个证据定位；历史target闭包保持完整。
func ObserveServiceDataLedger(current ServiceDataLedger, in RecordServiceTargetInput, at queue.Position) (ServiceDataLedger, ResultCode, error) {
	before := current.Clone()
	if current.Validate() != nil || in.Validate() != nil || at.Ordinal != 0 || at.Index <= current.Latest.Position.Index {
		return before, "", errors.New("目标观察账本或Meta位置无效")
	}
	o := in.Observation
	if current.Claim != o.Subject || current.FrozenBy != (ServiceClaim{}) || current.Latest.ActionID != o.GrantActionID || current.Latest.Position != o.GrantPosition || current.Latest.Digest != o.GrantDigest {
		return before, CodeStaleFence, nil
	}
	i := sort.Search(len(current.Targets), func(i int) bool { return compareServiceGrantTargets(current.Targets[i], o.Target) >= 0 })
	if i == len(current.Targets) || current.Targets[i] != o.Target {
		return before, CodeStaleFence, nil
	}
	if len(before.ObservedPositions) == 0 {
		before.ObservedPositions = make([]queue.Position, len(before.Targets))
	}
	if before.ObservedPositions[i] != (queue.Position{}) {
		return before, CodeAlreadyApplied, nil
	}
	before.ObservedPositions[i] = at
	before.Digest, _ = serviceDataLedgerDigest(before)
	return before, CodeApplied, nil
}

// ServiceDataTargetsObserved检查本次grant的全部目标，不把历史并集误当当前服务集合。
func ServiceDataTargetsObserved(l ServiceDataLedger, grant ServiceDataGrant) bool {
	if l.Validate() != nil || grant.Validate() != nil || len(l.ObservedPositions) != len(l.Targets) || l.FrozenBy != (ServiceClaim{}) || l.Claim != grant.Claim || l.Latest.ActionID != grant.ActionID || l.Latest.Position != grant.Position || l.Latest.Digest != grant.Digest {
		return false
	}
	for _, target := range grant.Targets {
		i := sort.Search(len(l.Targets), func(i int) bool { return compareServiceGrantTargets(l.Targets[i], target) >= 0 })
		if i == len(l.Targets) || l.Targets[i] != target || l.ObservedPositions[i] == (queue.Position{}) {
			return false
		}
	}
	return true
}

func targetRecordCommand(a AuditRecord, cluster ClusterUID, group MetaGroupUID) Command {
	return Command{Kind: CmdRecordServiceTarget, ClusterUID: cluster, MetaGroupUID: group, Admin: &a.Context, RecordServiceTarget: a.TargetRequest}
}

func validateServiceTargetAudit(a AuditRecord) error {
	if a.TargetRequest == nil || a.TargetRequest.Validate() != nil || a.Context.Validate() != nil || a.Sequence == 0 || a.Position.Index == 0 || a.Position.Ordinal != 0 || !validResultCode(a.Result.Code) || a.Result.ActionID != a.Context.ActionID || a.Result.AuditSequence != a.Sequence || a.Result.AppliedPosition != a.Position || a.Result.NodeUID != a.TargetRequest.Observation.Subject.Instance.NodeUID || a.Result.Revision != a.TargetRequest.Observation.Subject.Instance.ServiceEpoch || a.Result.QueueUID != "" {
		return errors.New("目标观察审计身份或结果无效")
	}
	if (a.Result.Code == CodeApplied) != (a.ServiceLifecycleDigest != ([32]byte{})) {
		return errors.New("目标观察审计写集不符")
	}
	fp, err := AdminFingerprint(targetRecordCommand(a, a.TargetRequest.Coordinator.ClusterUID, a.TargetRequest.Coordinator.MetaGroupUID))
	if err != nil || fp != a.Fingerprint {
		return errors.New("目标观察审计原指纹不符")
	}
	if a.ActionConflict != nil && (a.Result.Code != CodeConflict || a.ActionConflict.ActionID != a.Context.ActionID || a.ActionConflict.AttemptedFingerprint != a.Fingerprint || a.ActionConflict.OriginalFingerprint == ([32]byte{}) || a.ActionConflict.OriginalFingerprint == a.Fingerprint) {
		return errors.New("目标观察冲突摘要无效")
	}
	other := a
	other.ExecutionOrigin = nil
	other.TargetRequest = nil
	other.ServiceLifecycleDigest = [32]byte{}
	other.Sequence = 0
	other.Position = queue.Position{}
	other.Context = AdminContext{}
	other.Kind = ""
	other.Fingerprint = [32]byte{}
	other.Result = Result{}
	other.ActionConflict = nil
	if !reflect.DeepEqual(other, AuditRecord{}) {
		return errors.New("目标观察审计混入其他写族")
	}
	return nil
}

func validateTargetMutationEnvelope(b MutationBatch) error {
	if b.MetaWrite == nil || b.MetaWrite.Validate() != nil || len(b.AuditWrites) != 1 {
		return errors.New("目标观察缺少唯一Meta审计")
	}
	a := b.AuditWrites[0]
	if validateServiceTargetAudit(a) != nil || a.Sequence != b.MetaWrite.AuditSequence || a.Position != b.MetaWrite.AppliedPosition || a.TargetRequest.Coordinator.ClusterUID != b.MetaWrite.ClusterUID || a.TargetRequest.Coordinator.MetaGroupUID != b.MetaWrite.MetaGroupUID {
		return errors.New("目标观察Meta审计不符")
	}
	other := b
	other.MetaWrite = nil
	other.AuditWrites = nil
	other.ActionWrites = nil
	other.ServiceLifecycle = nil
	if !other.Empty() {
		return errors.New("目标观察混入其他业务写族")
	}
	if a.ActionConflict != nil {
		if len(b.ActionWrites) != 0 {
			return errors.New("目标观察冲突改写原Action")
		}
	} else if len(b.ActionWrites) != 1 || b.ActionWrites[0] != (ActionReceipt{ActionID: a.Context.ActionID, Fingerprint: a.Fingerprint, AuditSequence: a.Sequence, FirstResult: a.Result}) {
		return errors.New("目标观察缺少首次原Action")
	}
	if a.Result.Code == CodeApplied {
		w := b.ServiceLifecycle
		if w == nil || w.Grant != nil || w.Retirement != nil || len(w.Ledgers) != 1 {
			return errors.New("目标观察只能更新原账本证据")
		}
		l := w.Ledgers[0]
		o := a.TargetRequest.Observation
		if l.Claim != o.Subject || l.FrozenBy != (ServiceClaim{}) || l.Latest.ActionID != o.GrantActionID || l.Latest.Position != o.GrantPosition || l.Latest.Digest != o.GrantDigest {
			return errors.New("目标观察账本不属于原授权")
		}
		i := sort.Search(len(l.Targets), func(i int) bool { return compareServiceGrantTargets(l.Targets[i], o.Target) >= 0 })
		if i == len(l.Targets) || l.Targets[i] != o.Target || len(l.ObservedPositions) != len(l.Targets) || l.ObservedPositions[i] != a.Position {
			return errors.New("目标观察缺少精确证据定位")
		}
	}
	return nil
}

func reduceServiceTargetRecord(view ReadView, state StateMeta, cmd Command, ctx ApplyContext, fp [32]byte) (MutationBatch, Result, error) {
	lv, ok := view.(ServiceLifecycleView)
	if !ok {
		return MutationBatch{}, Result{}, invalidView("目标观察需要生命周期视图")
	}
	sv, ok := view.(SecurityView)
	if !ok {
		return MutationBatch{}, Result{}, invalidView("目标观察需要安全视图")
	}
	catalog, ok := view.(CatalogView)
	if !ok {
		return MutationBatch{}, Result{}, invalidView("目标观察需要目录视图")
	}
	in := cmd.RecordServiceTarget
	o := in.Observation
	finish := func(code ResultCode, write *ServiceLifecycleMutation, conflict *ActionConflictSummary) (MutationBatch, Result, error) {
		if state.AuditSequence == ^uint64(0) {
			return MutationBatch{}, Result{}, invalidView("审计序号溢出")
		}
		next := state
		next.AppliedPosition = ctx.Position
		next.AuditSequence++
		r := Result{Code: code, ActionID: cmd.Admin.ActionID, AuditSequence: next.AuditSequence, AppliedPosition: ctx.Position, NodeUID: o.Subject.Instance.NodeUID, Revision: o.Subject.Instance.ServiceEpoch}
		request := in.Clone()
		a := AuditRecord{Sequence: next.AuditSequence, Position: ctx.Position, Context: *cmd.Admin, Kind: cmd.Kind, Fingerprint: fp, TargetRequest: &request, ActionConflict: conflict, Result: r}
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
			return MutationBatch{}, Result{}, invalidView("目标观察候选无效: %v", err)
		}
		return b.Clone(), r, nil
	}
	if receipt, found := view.Action(cmd.Admin.ActionID); found {
		a, exists := view.Audit(receipt.AuditSequence)
		if !exists || validateStoredAudit(a, state) != nil || receipt.ActionID != cmd.Admin.ActionID || receipt.Fingerprint != a.Fingerprint || receipt.FirstResult != a.Result || receipt.AuditSequence != a.Sequence {
			return MutationBatch{}, Result{}, invalidView("目标观察原Action损坏")
		}
		if receipt.Fingerprint != fp {
			return finish(CodeConflict, nil, &ActionConflictSummary{ActionID: cmd.Admin.ActionID, OriginalFingerprint: receipt.Fingerprint, AttemptedFingerprint: fp})
		}
		if a.Kind != cmd.Kind || a.TargetRequest == nil || !reflect.DeepEqual(*a.TargetRequest, *in) || a.Context != *cmd.Admin {
			return MutationBatch{}, Result{}, invalidView("目标观察原请求损坏")
		}
		r := receipt.FirstResult
		if r.Code == CodeApplied {
			r.Code = CodeAlreadyApplied
		}
		next := state
		next.AppliedPosition = ctx.Position
		return MutationBatch{MetaWrite: &next}, r, nil
	}
	grant, found := lv.ServiceDataGrant(o.GrantActionID)
	if !found {
		return finish(CodeNotFound, nil, nil)
	}
	if grant.Validate() != nil {
		return MutationBatch{}, Result{}, invalidView("目标观察原授权损坏")
	}
	if VerifyServiceTargetRecord(*in, grant, state.BootstrapDigest) != nil {
		return finish(CodeInvalidState, nil, nil)
	}
	voterNodes, err := catalog.MetaVoterNodes()
	if err != nil {
		return MutationBatch{}, Result{}, err
	}
	fixedCoordinator := false
	for _, node := range voterNodes {
		if node == in.Coordinator.Instance.NodeUID {
			fixedCoordinator = true
		}
	}
	if !fixedCoordinator {
		return finish(CodeInvalidState, nil, nil)
	}
	for _, subject := range []struct {
		claim ServiceClaim
		role  NodeRole
	}{{in.Coordinator, NodeRoleController}, {o.Reporter, NodeRoleData}, {o.Subject, NodeRoleData}} {
		if !serviceClaimIsCurrent(view, state, subject.claim) {
			return finish(CodeStaleFence, nil, nil)
		}
		n, exists := view.Node(subject.claim.Instance.NodeUID)
		if exists && n.Validate() != nil {
			return MutationBatch{}, Result{}, invalidView("目标观察节点损坏")
		}
		if !exists || n.State != NodeActive {
			return finish(CodeInvalidState, nil, nil)
		}
		attrs, exists := catalog.CatalogAttributes(n.UID)
		if !exists || attrs.Validate() != nil || attrs.NodeUID != n.UID || attrs.NodeRevision != n.Revision {
			return MutationBatch{}, Result{}, invalidView("目标观察目录属性损坏")
		}
		if attrs.Roles&subject.role == 0 {
			return finish(CodeInvalidState, nil, nil)
		}
		service, exists := sv.ServiceInstance(subject.claim.Instance)
		if exists && service.Validate() != nil {
			return MutationBatch{}, Result{}, invalidView("目标观察服务记录损坏")
		}
		if !exists || service.Stop != nil || service.ClusterUID != state.ClusterUID || service.PublicKey != subject.claim.PublicKey || service.RegisteredPosition.Index < subject.claim.Position.Index || service.RegisteredPosition.Index > state.AppliedPosition.Index {
			return finish(CodeInvalidState, nil, nil)
		}
	}
	security, found := sv.Security()
	if !found || security.Validate() != nil {
		return MutationBatch{}, Result{}, invalidView("目标观察安全状态损坏")
	}
	if !security.Initialized || security.Epoch != grant.SecurityEpoch || security.Digest != grant.SecurityDigest {
		return finish(CodeStaleFence, nil, nil)
	}
	matches, err := ServiceGrantTargetMatches(view, o.Target)
	if err != nil {
		return MutationBatch{}, Result{}, err
	}
	if !matches {
		return finish(CodeStaleFence, nil, nil)
	}
	part, _ := view.Partition(o.Target.PartitionUID)
	voters := make([]uint64, 0, len(part.Replicas))
	owner := false
	for _, replica := range part.Replicas {
		voters = append(voters, replica.ReplicaID)
		if replica.NodeUID == o.Reporter.Instance.NodeUID && replica.ReplicaID == o.ReplicaID {
			owner = true
		}
	}
	sort.Slice(voters, func(i, j int) bool { return voters[i] < voters[j] })
	digest, err := ServiceTargetConfigurationDigest(voters)
	if !owner || err != nil || digest != o.ConfigurationDigest {
		return finish(CodeStaleFence, nil, nil)
	}
	ledger, found := lv.ServiceGrantLedger(o.Subject.Instance)
	if !found || ledger.Validate() != nil || ledger.Claim != o.Subject {
		return MutationBatch{}, Result{}, invalidView("目标观察原账本损坏")
	}
	after, code, err := ObserveServiceDataLedger(ledger, *in, ctx.Position)
	if err != nil {
		return MutationBatch{}, Result{}, invalidView("目标观察转换: %v", err)
	}
	if code != CodeApplied {
		return finish(code, nil, nil)
	}
	write := &ServiceLifecycleMutation{Ledgers: []ServiceDataLedger{after}}
	allowed, err := CheckActiveServiceBudget(view, MutationBatch{ServiceLifecycle: write})
	if err != nil {
		return MutationBatch{}, Result{}, invalidView("目标观察活动闭包预算检查失败: %v", err)
	}
	if !allowed {
		return finish(CodeResourceLimit, nil, nil)
	}
	return finish(CodeApplied, write, nil)
}

// ServiceDataWitnessReadFloor只在全部当前目标已证实时返回Meta读取下界。
func ServiceDataWitnessReadFloor(l ServiceDataLedger, g ServiceDataGrant) (uint64, bool) {
	if !ServiceDataTargetsObserved(l, g) {
		return 0, false
	}
	floor := g.Position.Index
	for _, p := range l.ObservedPositions {
		if p.Index > floor {
			floor = p.Index
		}
	}
	return floor, true
}
