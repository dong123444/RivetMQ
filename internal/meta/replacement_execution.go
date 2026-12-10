package meta

import (
	"errors"
	"reflect"
	"slices"

	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/queue"
)

const CmdAdvanceReplicaReplacement CommandKind = "ADVANCE_REPLICA_REPLACEMENT"

type AdvanceReplicaReplacementInput struct {
	Request ReplicaCatchUpRequest
	Report  ReplicaCatchUpReport
	Fenced  *ReplicaFencedReceipt `json:",omitempty"`
}

func (i AdvanceReplicaReplacementInput) Clone() AdvanceReplicaReplacementInput {
	i.Request = i.Request.Clone()
	i.Report = i.Report.Clone()
	if i.Fenced != nil {
		r := i.Fenced.Clone()
		i.Fenced = &r
	}
	return i
}

type ReplacementExecution struct {
	Evidence AdvanceReplicaReplacementInput
	Position queue.Position
}

func (e ReplacementExecution) Clone() ReplacementExecution {
	e.Evidence = e.Evidence.Clone()
	return e
}

func replacementOperationPhase(revision uint64) string {
	switch revision {
	case 1:
		return "PLANNED"
	case 2:
		return "LEARNER_CAUGHT_UP"
	case 3:
		return "JOINT_COMMITTED"
	case 4:
		return "CLEANUP_PENDING"
	case 5:
		return "COMPLETED"
	}
	return ""
}

func (e ReplacementExecution) OperationView() OperationExecutionView {
	if e.Evidence.Fenced != nil {
		return OperationExecutionView{Revision: 5, Phase: replacementOperationPhase(5), Completed: true}
	}
	revision := uint64(e.Evidence.Report.Record.Phase)
	return OperationExecutionView{Revision: revision, Phase: replacementOperationPhase(revision)}
}

func (e ReplacementExecution) Validate() error {
	i := e.Evidence
	if i.Fenced != nil {
		if e.Position.Ordinal != 0 || e.Position.Index <= i.Fenced.Cutover.Index {
			return errors.New("封口证据未晚于正式切换")
		}
		return i.validate(i.Fenced.Claim.ClusterUID, i.Fenced.Claim.MetaGroupUID)
	}
	if err := VerifyReplicaCatchUpReport(i.Request, i.Report); err != nil {
		return err
	}
	if i.Request.Phase < queue.ReplicaMembershipLearner || i.Request.Phase > queue.ReplicaMembershipSwitched || e.Position.Ordinal != 0 || e.Position.Index <= i.Request.Plan.MetaPosition.Index {
		return errors.New("替换执行位置或阶段无效")
	}
	return nil
}

func (i AdvanceReplicaReplacementInput) validate(cluster ClusterUID, group MetaGroupUID) error {
	if i.Fenced != nil {
		if i.Fenced.Claim.ClusterUID != cluster || i.Fenced.Claim.MetaGroupUID != group || !reflect.DeepEqual(i.Request, ReplicaCatchUpRequest{}) || !reflect.DeepEqual(i.Report, ReplicaCatchUpReport{}) {
			return errors.New("旧副本封口请求与范围或互斥载荷不符")
		}
		return i.Fenced.Verify()
	}
	if i.Request.Source.ClusterUID != cluster || i.Request.Source.MetaGroupUID != group {
		return errors.New("副本推进命令范围错误")
	}
	return VerifyReplicaCatchUpReport(i.Request, i.Report)
}

// MatchesIntent 将已签名的数据合同与 Meta 永久意图及原 Genesis 完整对齐。
func (e ReplacementExecution) MatchesIntent(r ReplicaReplacementRecord, g DataGenesisOrigin) bool {
	p := e.Evidence.Request.Plan
	t := p.SourceTarget
	if r.Validate() != nil || g.Validate() != nil || len(g.Replicas) != 3 || p.OperationID != string(r.ActionID) || p.AttemptID != [16]byte(r.AttemptID) || p.MetaPosition != r.CommitPosition || p.MetaPlanDigest != r.PlanDigest || p.OldReplicaID != r.OldReplicaID || p.NewReplicaID != r.TargetReplicaID ||
		t.ClusterUID != string(r.ClusterUID) || t.MetaGroupUID != string(r.MetaGroupUID) || t.QueueUID != r.QueueUID || t.PartitionUID != r.PartitionUID || t.OwnerGroupUID != r.OwnerGroupUID || t.LifecycleEpoch != r.LifecycleEpoch || t.PlacementEpoch != r.SourcePlacementEpoch || p.TargetTarget.PlacementEpoch != r.TargetPlacementEpoch ||
		g.Scope != (logcodec.Scope{ClusterUID: t.ClusterUID, QueueUID: t.QueueUID, PartitionUID: t.PartitionUID, OwnerGroupUID: t.OwnerGroupUID}) || g.Position != p.GenesisPosition || g.Digest != e.Evidence.Report.GenesisDigest {
		return false
	}
	for n := range p.Source {
		if p.GenesisPeers[n] != g.Replicas[n].ReplicaID || p.Source[n] != (queue.ReplicaMember{NodeUID: string(r.SourceReplicas[n].NodeUID), ReplicaID: r.SourceReplicas[n].ReplicaID}) || p.Target[n] != (queue.ReplicaMember{NodeUID: string(r.TargetReplicas[n].NodeUID), ReplicaID: r.TargetReplicas[n].ReplicaID}) {
			return false
		}
	}
	return true
}

type ReplacementExecutionView interface {
	MembershipView
	ReplacementExecution(ActionID) (ReplacementExecution, bool)
	ReplacementGenesis(ReplicaReplacementRecord) (DataGenesisOrigin, bool)
	CatalogAttributes(NodeUID) (NodeAttributes, bool)
	ServiceInstance(ServiceInstanceID) (ServiceInstanceRecord, bool)
}

type replicaFencedView interface {
	ReplacementFenced(ActionID) (ReplacementExecution, bool)
}

func reduceReplacementExecution(view ReadView, state StateMeta, input AdvanceReplicaReplacementInput, pos queue.Position) (MutationBatch, Result, error) {
	v, ok := view.(ReplacementExecutionView)
	if !ok {
		return MutationBatch{}, Result{}, invalidView("缺少副本替换执行视图")
	}
	if input.Fenced != nil {
		return reduceReplicaFenced(v, state, input, pos)
	}
	id := ActionID(input.Request.Plan.OperationID)
	next := state
	next.AppliedPosition = pos
	b := MutationBatch{MetaWrite: &next}
	result := Result{ActionID: id, Code: CodeConflict, AppliedPosition: pos}
	intent, ok := v.ReplicaReplacement(id)
	if !ok {
		return b, result, nil
	}
	active, ok := v.ActiveReplicaReplacement(intent.PartitionUID)
	if !ok || active.ActionID != id {
		return b, result, nil
	}
	candidate := ReplacementExecution{Evidence: input, Position: pos}
	genesis, ok := v.ReplacementGenesis(intent)
	if !ok || !candidate.MatchesIntent(intent, genesis) {
		return b, result, nil
	}
	for _, claim := range []ServiceClaim{input.Request.Source, input.Request.Target} {
		node, exists := v.Node(claim.Instance.NodeUID)
		attrs, found := v.CatalogAttributes(claim.Instance.NodeUID)
		service, registered := v.ServiceInstance(claim.Instance)
		if !serviceClaimIsCurrent(v, state, claim) || !exists || node.State != NodeActive || !found || attrs.NodeRevision != node.Revision || attrs.Roles&NodeRoleData == 0 || registered && service.Stop != nil {
			return b, result, nil
		}
	}
	target, ok := v.Node(intent.TargetNodeUID)
	if !ok || target.Revision != intent.TargetNodeRevision || target.Endpoints != intent.TargetEndpoints || target.Binding != intent.TargetBinding {
		return b, result, nil
	}
	record := input.Report.Record
	previous, found := v.ReplacementExecution(id)
	if found {
		old := previous.Evidence.Report.Record
		if old.Plan != record.Plan || old.Prepared != record.Prepared || old.Learner != record.Learner || old.Joint.Index != 0 && record.Phase >= queue.ReplicaMembershipJoint && old.Joint != record.Joint || old.Switched.Index != 0 && record.Phase == queue.ReplicaMembershipSwitched && old.Switched != record.Switched {
			return b, result, nil
		}
		if old.Phase >= record.Phase {
			result.Code = CodeAlreadyApplied
			return b, result, nil
		}
	}
	q, ok := v.Queue(intent.QueueUID)
	if !ok || q.Mode != queue.ModeActive || q.Revision != intent.QueueRevision || q.LifecycleEpoch != intent.LifecycleEpoch {
		return b, result, nil
	}
	part, ok := v.Partition(intent.PartitionUID)
	if !ok || part.State != PartitionActive || part.OwnerGroupUID != intent.OwnerGroupUID || part.PlacementEpoch != intent.SourcePlacementEpoch || !slices.Equal(part.Replicas, intent.SourceReplicas) {
		return b, result, nil
	}
	b.ReplacementExecution = &candidate
	result.Code = CodeApplied
	return b, result, nil
}

func reduceReplicaFenced(v ReplacementExecutionView, state StateMeta, input AdvanceReplicaReplacementInput, pos queue.Position) (MutationBatch, Result, error) {
	receipt := *input.Fenced
	next := state
	next.AppliedPosition = pos
	b := MutationBatch{MetaWrite: &next}
	res := Result{ActionID: receipt.ActionID, Code: CodeConflict, AppliedPosition: pos}
	intent, found := v.ReplicaReplacement(receipt.ActionID)
	switched, ok := v.ReplacementExecution(receipt.ActionID)
	if !found || !ok || switched.Evidence.Report.Record.Phase != queue.ReplicaMembershipSwitched || !receipt.Matches(intent, switched) || !serviceClaimIsCurrent(v, state, receipt.Claim) {
		return b, res, nil
	}
	service, registered := v.ServiceInstance(receipt.Claim.Instance)
	if registered && service.Stop != nil {
		return b, res, nil
	}
	if read, ok := v.(replicaFencedView); ok {
		if _, existing := read.ReplacementFenced(receipt.ActionID); existing {
			res.Code = CodeAlreadyApplied
			return b, res, nil
		}
	}
	p, ok := v.Partition(intent.PartitionUID)
	if !ok || p.PlacementEpoch != intent.TargetPlacementEpoch || !slices.Equal(p.Replicas, intent.TargetReplicas) {
		return b, res, nil
	}
	b.ReplacementExecution = &ReplacementExecution{Evidence: input.Clone(), Position: pos}
	res.Code = CodeApplied
	return b, res, nil
}
