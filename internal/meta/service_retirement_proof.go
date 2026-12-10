package meta

import (
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"sort"

	"github.com/dong123444/RivetMQ/internal/queue"
)

const CmdRecordServiceRetirement CommandKind = "RECORD_SERVICE_RETIREMENT"

// ServiceRetirementControl 把一次读取挑战绑定到冻结目标、现行承载和已经提交的更高代。
type ServiceRetirementControl struct {
	Coordinator, Subject, Marker ServiceClaim
	RetirementDigest             [32]byte
	OriginalTarget, Target       queue.ServiceTarget
	Owner                        NodeUID
	ReplicaID                    uint64
	BootstrapDigest              [32]byte
	Nonce                        [16]byte
	Signature                    []byte
}

func (c ServiceRetirementControl) Clone() ServiceRetirementControl {
	c.Signature = append([]byte(nil), c.Signature...)
	return c
}

func (c ServiceRetirementControl) FenceInput() queue.ServiceFenceInput {
	m := c.Marker
	return queue.ServiceFenceInput{Token: queue.ServiceToken{ClusterUID: string(m.ClusterUID), MetaGroupUID: string(m.MetaGroupUID), NodeUID: string(m.Instance.NodeUID), Epoch: m.Instance.ServiceEpoch, BootID: m.Instance.BootID, PublicKey: m.PublicKey}, ClaimActionID: string(m.ActionID), ClaimPosition: m.Position}
}

func (c ServiceRetirementControl) MatchesRetirement(r ServiceRetirementRecord) bool {
	return c.Subject == r.Subject && c.RetirementDigest == r.Digest &&
		(c.Marker == r.Successor || c.Marker.Instance.ServiceEpoch > r.Successor.Instance.ServiceEpoch && c.Marker.Position.Index > r.Successor.Position.Index)
}

func ServiceRetirementControlSigningBytes(c ServiceRetirementControl) ([]byte, error) {
	old, next := c.Subject, c.Marker
	if old.Validate() != nil || next.Validate() != nil || c.Coordinator.Validate() != nil ||
		next.ClusterUID != old.ClusterUID || next.MetaGroupUID != old.MetaGroupUID || c.Coordinator.ClusterUID != old.ClusterUID || c.Coordinator.MetaGroupUID != old.MetaGroupUID ||
		next.Instance.NodeUID != old.Instance.NodeUID || next.Instance.ServiceEpoch <= old.Instance.ServiceEpoch || next.Position.Index <= old.Position.Index || next.ActionID == old.ActionID ||
		c.OriginalTarget.Validate() != nil || c.Target.Validate() != nil || c.OriginalTarget.ClusterUID != string(old.ClusterUID) || c.OriginalTarget.MetaGroupUID != string(old.MetaGroupUID) ||
		c.Target.ClusterUID != c.OriginalTarget.ClusterUID || c.Target.MetaGroupUID != c.OriginalTarget.MetaGroupUID || c.Target.QueueUID != c.OriginalTarget.QueueUID ||
		c.Target.PartitionUID != c.OriginalTarget.PartitionUID || c.Target.OwnerGroupUID != c.OriginalTarget.OwnerGroupUID || c.Target.LifecycleEpoch != c.OriginalTarget.LifecycleEpoch ||
		c.Target.PlacementEpoch < c.OriginalTarget.PlacementEpoch || c.Target.PlacementEpoch == c.OriginalTarget.PlacementEpoch && c.Target != c.OriginalTarget ||
		validateMetaText(string(c.Owner), 1, 128) != nil || c.ReplicaID == 0 || c.RetirementDigest == ([32]byte{}) || c.BootstrapDigest == ([32]byte{}) || c.Nonce == ([16]byte{}) {
		return nil, errors.New("退休控制的身份、冻结目标或同组范围无效")
	}
	c.Signature = nil
	return json.Marshal(struct {
		Domain  string
		Control ServiceRetirementControl
	}{"rivetmq.service.retirement-control.v1", c})
}

func (c ServiceRetirementControl) Verify() error {
	message, err := ServiceRetirementControlSigningBytes(c)
	if err != nil {
		return err
	}
	if !ed25519.Verify(c.Coordinator.PublicKey[:], message, c.Signature) {
		return errors.New("退休控制的协调者签名无效")
	}
	return nil
}

// ServiceRetirementEvidence 是实际承载 leader 的持钥回执。FencePosition、MembershipPosition 和各水位都属于同一个 Data 日志。
type ServiceRetirementEvidence struct {
	Control                              ServiceRetirementControl
	Reporter                             ServiceClaim
	RunID, RequestID                     [16]byte
	Term, LeaderSession, RuntimeEpoch    uint64
	ReadIndex, AppliedIndex, CommitIndex uint64
	ConfigurationDigest                  [32]byte
	FencePosition, MembershipPosition    queue.Position
	Signature                            []byte
}

func (e ServiceRetirementEvidence) Clone() ServiceRetirementEvidence {
	e.Control = e.Control.Clone()
	e.Signature = append([]byte(nil), e.Signature...)
	return e
}

func ServiceRetirementEvidenceSigningBytes(e ServiceRetirementEvidence) ([]byte, error) {
	if e.Control.Verify() != nil || e.Reporter.Validate() != nil || e.Reporter.ClusterUID != e.Control.Subject.ClusterUID ||
		e.Reporter.MetaGroupUID != e.Control.Subject.MetaGroupUID || e.Reporter.Instance.NodeUID != e.Control.Owner ||
		e.RunID == ([16]byte{}) || e.RequestID == ([16]byte{}) || e.Term == 0 || e.LeaderSession == 0 || e.RuntimeEpoch == 0 || e.ConfigurationDigest == ([32]byte{}) ||
		e.FencePosition.Ordinal != 0 || e.FencePosition.Index == 0 || e.FencePosition.Index > e.ReadIndex || e.ReadIndex > e.AppliedIndex || e.AppliedIndex > e.CommitIndex ||
		e.MembershipPosition.Ordinal != 0 || e.MembershipPosition.Index > e.ReadIndex || e.Control.Target != e.Control.OriginalTarget && e.MembershipPosition.Index == 0 {
		return nil, errors.New("退休回执不含当前真实 quorum 和已应用的 marker")
	}
	e.Signature = nil
	return json.Marshal(struct {
		Domain   string
		Evidence ServiceRetirementEvidence
	}{"rivetmq.service.retirement-evidence.v1", e})
}

func (e ServiceRetirementEvidence) Verify() error {
	message, err := ServiceRetirementEvidenceSigningBytes(e)
	if err != nil {
		return err
	}
	if !ed25519.Verify(e.Reporter.PublicKey[:], message, e.Signature) {
		return errors.New("退休回执的承载者签名无效")
	}
	return nil
}

func (e ServiceRetirementEvidence) Matches(r ServiceRetirementRecord, i uint32) bool {
	return e.Control.MatchesRetirement(r) && int(i) < len(r.Targets) && r.Targets[i] == e.Control.OriginalTarget
}

// ServiceRetirementProgress 是有界计数和最终提交位置。每个原目标的证据按槽独立保存。
type ServiceRetirementProgress struct {
	Proven      uint32
	CompletedAt queue.Position
}

type ServiceRetirementWrite struct {
	Evidence    ServiceRetirementEvidence
	Position    queue.Position
	TargetIndex uint32
	Progress    ServiceRetirementProgress
}

func (w ServiceRetirementWrite) Validate() error {
	c := w.Evidence.Control
	if w.Position.Ordinal != 0 || w.Position.Index <= max(c.Marker.Position.Index, c.Coordinator.Position.Index, w.Evidence.Reporter.Position.Index) ||
		w.TargetIndex >= maxServiceGrantTargets || w.Progress.Proven == 0 || w.Progress.Proven > maxServiceGrantTargets ||
		w.Progress.CompletedAt != (queue.Position{}) && w.Progress.CompletedAt != w.Position {
		return errors.New("退休证据的计数或提交位置无效")
	}
	return w.Evidence.Verify()
}

type ServiceRetirementView interface {
	ServiceLifecycleView
	ServiceRetirementProgress(ServiceInstanceID) (ServiceRetirementProgress, bool)
	ServiceRetirementProof(ServiceInstanceID, uint32) (ServiceRetirementWrite, bool)
	ValidateServiceRetirementPlacement(ServiceRetirementEvidence, queue.Position) (bool, error)
}

func reduceServiceRetirement(view ReadView, state StateMeta, input ServiceRetirementEvidence, at queue.Position) (MutationBatch, Result, error) {
	v, ok := view.(ServiceRetirementView)
	catalog, hasCatalog := view.(CatalogView)
	sv, hasSecurity := view.(SecurityView)
	if !ok || !hasCatalog || !hasSecurity {
		return MutationBatch{}, Result{}, invalidView("缺少退休、目录或安全视图")
	}
	c := input.Control
	next := state
	next.AppliedPosition = at
	b := MutationBatch{MetaWrite: &next}
	result := Result{ActionID: c.Subject.ActionID, NodeUID: c.Subject.Instance.NodeUID, Revision: c.Subject.Instance.ServiceEpoch, Code: CodeStaleFence, AppliedPosition: at}
	r, found := v.ServiceRetirement(c.Subject.Instance)
	if !found || c.BootstrapDigest != state.BootstrapDigest || !c.MatchesRetirement(r) {
		return b, result, nil
	}
	i := sort.Search(len(r.Targets), func(i int) bool { return compareServiceGrantTargets(r.Targets[i], c.OriginalTarget) >= 0 })
	if !input.Matches(r, uint32(i)) {
		return b, result, nil
	}
	if _, found := v.ServiceRetirementProof(r.Subject.Instance, uint32(i)); found {
		result.Code = CodeAlreadyApplied
		return b, result, nil
	}
	if old, registered := sv.ServiceInstance(r.Subject.Instance); registered && old.Stop != nil {
		return b, result, nil
	}
	marker, found := v.ServiceGrantLedger(c.Marker.Instance)
	if !found || marker.Claim != c.Marker || c.Marker.Position.Index > state.AppliedPosition.Index {
		return b, result, nil
	}
	voters, err := catalog.MetaVoterNodes()
	if err != nil {
		return MutationBatch{}, Result{}, err
	}
	fixed := false
	for _, node := range voters {
		fixed = fixed || node == c.Coordinator.Instance.NodeUID
	}
	if !fixed {
		return b, result, nil
	}
	for _, participant := range []struct {
		claim ServiceClaim
		role  NodeRole
	}{{c.Coordinator, NodeRoleController}, {input.Reporter, NodeRoleData}} {
		id := participant.claim.Instance
		if !serviceClaimIsCurrent(view, state, participant.claim) {
			return b, result, nil
		}
		n, exists := view.Node(id.NodeUID)
		a, active := catalog.CatalogAttributes(id.NodeUID)
		s, registered := sv.ServiceInstance(id)
		if !exists || n.State != NodeActive || !active || a.NodeUID != n.UID || a.NodeRevision != n.Revision || a.Roles&participant.role == 0 || registered && s.Stop != nil {
			return b, result, nil
		}
	}
	current, err := ServiceGrantTargetMatches(view, c.Target)
	if err != nil {
		return MutationBatch{}, Result{}, err
	}
	if !current {
		return b, result, nil
	}
	match, err := v.ValidateServiceRetirementPlacement(input, at)
	if err != nil {
		return MutationBatch{}, Result{}, err
	}
	if !match {
		return b, result, nil
	}
	p, _ := v.ServiceRetirementProgress(r.Subject.Instance)
	if p.CompletedAt != (queue.Position{}) || p.Proven >= uint32(len(r.Targets)) {
		return MutationBatch{}, Result{}, invalidView("退休完成计数与实际证据不符")
	}
	p.Proven++
	if p.Proven == uint32(len(r.Targets)) {
		p.CompletedAt = at
		b.EnforcementWrites, err = advanceRetirementEnforcements(view, r.Subject.Instance, ServiceRetirementCompletion{Digest: r.Digest, Position: at})
		if err != nil {
			return MutationBatch{}, Result{}, err
		}
	}
	b.ServiceRetirement = &ServiceRetirementWrite{Evidence: input.Clone(), Position: at, TargetIndex: uint32(i), Progress: p}
	if allowed, err := CheckActiveServiceBudget(view, b); err != nil {
		return MutationBatch{}, Result{}, invalidView("退休活动闭包预算检查失败: %v", err)
	} else if !allowed {
		result.Code = CodeResourceLimit
		return MutationBatch{MetaWrite: &next}, result, nil
	}
	result.Code = CodeApplied
	return b, result, b.Validate()
}
