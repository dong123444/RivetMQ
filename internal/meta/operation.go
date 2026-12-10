package meta

import (
	"errors"
	"fmt"
	"reflect"
)

type OperationSource string

const (
	OperationSourceLegacyMeta       OperationSource = "LEGACY_META_ACTION"
	OperationSourceControlOperation OperationSource = "CONTROL_OPERATION"
)

// OperationExecutionView 是历史操作当前可证明的执行状态摘要。
type OperationExecutionView struct {
	Revision  uint64
	Phase     string
	Completed bool
}

// OperationView 只暴露操作身份、首次结果和有限的执行状态。
type OperationView struct {
	ClusterUID   ClusterUID
	MetaGroupUID MetaGroupUID
	OperationID  ActionID
	Kind         CommandKind
	Source       OperationSource
	FirstResult  Result
	Execution    *OperationExecutionView
}

// Validate 校验操作视图自身的身份和有限状态集合。
func (v OperationView) Validate() error {
	if err := validateMetaText(string(v.ClusterUID), 1, 128); err != nil {
		return fmt.Errorf("operation Cluster UID 无效: %w", err)
	}
	if err := validateMetaText(string(v.MetaGroupUID), 1, 128); err != nil {
		return fmt.Errorf("operation MetaGroup UID 无效: %w", err)
	}
	if err := validateMetaText(string(v.OperationID), 1, 128); err != nil {
		return fmt.Errorf("operation ID 无效: %w", err)
	}
	if !validOperationKind(v.Kind) || v.Source != OperationSourceLegacyMeta && v.Source != OperationSourceControlOperation {
		return errors.New("operation kind 或 source 无效")
	}
	if !validResultCode(v.FirstResult.Code) || v.FirstResult.ActionID != v.OperationID || v.FirstResult.AuditSequence == 0 || v.FirstResult.AppliedPosition.Index == 0 || v.FirstResult.AppliedPosition.Ordinal != 0 {
		return errors.New("operation 首次结果身份、序号或位置无效")
	}
	if v.Source == OperationSourceLegacyMeta && v.Execution != nil && (replacementOperationPhase(v.Execution.Revision) == "" || v.Execution.Phase != replacementOperationPhase(v.Execution.Revision) || v.Execution.Completed != (v.Execution.Revision == 5)) {
		return errors.New("副本替换操作 revision 与执行阶段不匹配")
	}
	if v.Source == OperationSourceLegacyMeta && (v.Kind == CmdBeginReplicaReplacement && v.FirstResult.Code == CodeApplied) != (v.Execution != nil) {
		return errors.New("成功 replacement 必须且只能提供已知 execution")
	}
	if v.Source == OperationSourceControlOperation {
		if v.Kind != CmdEnrollDataNode {
			return errors.New("CONTROL_OPERATION 仅适用于数据节点登记")
		}
		if v.FirstResult.Code == CodeAlreadyApplied {
			return errors.New("登记 operation 首次回执不能是 ALREADY_APPLIED")
		}
		if v.FirstResult.Code == CodeApplied && (v.Execution == nil || !ValidEnrollmentPhase(v.Execution.Revision, v.Execution.Phase, v.Execution.Completed)) {
			return errors.New("成功登记的执行阶段组合无效")
		}
		if v.FirstResult.Code != CodeApplied && v.Execution != nil {
			return errors.New("拒绝登记不得携带 execution")
		}
	}
	if v.Source == OperationSourceLegacyMeta && v.Kind == CmdEnrollDataNode || v.Source == OperationSourceControlOperation && v.Kind != CmdEnrollDataNode {
		return errors.New("operation kind 与 source 不兼容")
	}
	return nil
}

// Clone 深复制操作视图的可变嵌套值。
func (v OperationView) Clone() OperationView {
	if v.Execution != nil {
		execution := *v.Execution
		v.Execution = &execution
	}
	return v
}

// ProjectLegacyOperation 将同一提交的回执、审计和可选意图投影为安全查询视图。
func ProjectLegacyOperation(cluster ClusterUID, group MetaGroupUID, receipt ActionReceipt, audit AuditRecord, replacement *ReplicaReplacementRecord) (OperationView, error) {
	if err := validateMetaText(string(cluster), 1, 128); err != nil {
		return OperationView{}, fmt.Errorf("operation Cluster UID 无效: %w", err)
	}
	if err := validateMetaText(string(group), 1, 128); err != nil {
		return OperationView{}, fmt.Errorf("operation MetaGroup UID 无效: %w", err)
	}
	if err := audit.Validate(); err != nil {
		return OperationView{}, fmt.Errorf("operation audit 损坏: %w", err)
	}
	if receipt.ActionID == "" || receipt.ActionID != audit.Context.ActionID {
		return OperationView{}, errors.New("operation receipt ActionID 与 audit 不匹配")
	}
	if receipt.Fingerprint != audit.Fingerprint {
		return OperationView{}, errors.New("operation receipt fingerprint 与 audit 不匹配")
	}
	if receipt.AuditSequence != audit.Sequence {
		return OperationView{}, errors.New("operation receipt audit sequence 与 audit 不匹配")
	}
	if receipt.FirstResult != audit.Result {
		return OperationView{}, errors.New("operation receipt 首次结果与 audit 不匹配")
	}
	if receipt.FirstResult.ActionID != receipt.ActionID || receipt.FirstResult.AuditSequence != receipt.AuditSequence || receipt.FirstResult.AppliedPosition != audit.Position {
		return OperationView{}, errors.New("operation 首次结果的 action、序号或位置不一致")
	}
	if replacement != nil {
		if err := replacement.Validate(); err != nil {
			return OperationView{}, fmt.Errorf("operation replacement 损坏: %w", err)
		}
		if audit.Kind != CmdBeginReplicaReplacement || audit.Result.Code != CodeApplied || audit.AfterReplicaReplacement == nil {
			return OperationView{}, errors.New("非成功 replacement operation 不得携带 replacement 记录")
		}
		if replacement.ClusterUID != cluster || replacement.MetaGroupUID != group || replacement.ActionID != receipt.ActionID || replacement.CommitPosition != audit.Position || replacement.QueueUID != audit.Result.QueueUID || replacement.Revision != 1 || replacement.QueueRevision != audit.Result.Revision || replacement.PlanDigest != audit.AfterReplicaReplacement.PlanDigest {
			return OperationView{}, errors.New("operation replacement 与 scope、action、结果或审计摘要不匹配")
		}
		if !reflect.DeepEqual(replacement, audit.AfterReplicaReplacement) {
			return OperationView{}, errors.New("operation replacement 与 audit 完整记录不匹配")
		}
	} else if audit.Kind == CmdBeginReplicaReplacement && audit.Result.Code == CodeApplied {
		return OperationView{}, errors.New("成功 replacement operation 缺少 replacement 记录")
	}
	v := OperationView{
		ClusterUID: cluster, MetaGroupUID: group, OperationID: receipt.ActionID,
		Kind: audit.Kind, Source: OperationSourceLegacyMeta, FirstResult: receipt.FirstResult,
	}
	if replacement != nil {
		v.Execution = &OperationExecutionView{Revision: 1, Phase: string(ReplicaReplacementPlanned), Completed: false}
	}
	if err := v.Validate(); err != nil {
		return OperationView{}, err
	}
	return v, nil
}

// ProjectEnrollmentOperation 将登记首次回执与持久 intent/execution 投影为只读操作视图。
func ProjectEnrollmentOperation(cluster ClusterUID, group MetaGroupUID, receipt ActionReceipt, audit AuditRecord, intent *EnrollmentIntent, execution *EnrollmentExecution) (OperationView, error) {
	if err := validateMetaText(string(cluster), 1, 128); err != nil {
		return OperationView{}, err
	}
	if err := validateMetaText(string(group), 1, 128); err != nil {
		return OperationView{}, err
	}
	if err := audit.Validate(); err != nil {
		return OperationView{}, fmt.Errorf("enrollment operation audit 损坏: %w", err)
	}
	if audit.Kind != CmdEnrollDataNode || receipt.ActionID == "" || receipt.ActionID != audit.Context.ActionID || receipt.Fingerprint != audit.Fingerprint || receipt.AuditSequence != audit.Sequence || receipt.FirstResult != audit.Result {
		return OperationView{}, errors.New("enrollment operation receipt 与 audit 不匹配")
	}
	view := OperationView{ClusterUID: cluster, MetaGroupUID: group, OperationID: receipt.ActionID, Kind: CmdEnrollDataNode, Source: OperationSourceControlOperation, FirstResult: receipt.FirstResult}
	if receipt.FirstResult.Code == CodeApplied {
		if intent == nil || execution == nil || intent.Validate() != nil || execution.Validate() != nil || intent.ClusterUID != cluster || intent.MetaGroupUID != group || intent.OperationID != receipt.ActionID || intent.RequestFingerprint != receipt.Fingerprint || intent.CommitPosition != audit.Position || execution.OperationID != intent.OperationID || execution.CommitPosition != intent.CommitPosition || audit.AfterEnrollment == nil || audit.AfterEnrollment.NodeUID != intent.NodeUID || audit.AfterEnrollment.NodeRevision != 1 || audit.AfterEnrollment.RequestFingerprint != intent.RequestFingerprint || audit.AfterEnrollment.BindingDigest != intent.BindingDigest || receipt.FirstResult.NodeUID != intent.NodeUID || receipt.FirstResult.Revision != 1 {
			return OperationView{}, errors.New("成功 enrollment operation 缺少匹配 intent/execution 或摘要")
		}
		view.Execution = &OperationExecutionView{Revision: execution.Revision, Phase: execution.Phase, Completed: execution.Completed}
	} else if intent != nil || execution != nil || audit.AfterEnrollment != nil {
		return OperationView{}, errors.New("拒绝 enrollment operation 不得携带 intent/execution")
	}
	if err := view.Validate(); err != nil {
		return OperationView{}, err
	}
	return view, nil
}

func validOperationKind(kind CommandKind) bool {
	switch kind {
	case CmdRegisterNode, CmdUpdateNodeEndpoints, CmdCreateQueue, CmdUpdateQueuePolicy,
		CmdActivateNode, CmdBeginQueueCreation, CmdRecordReplicaReady, CmdActivateQueueCreation,
		CmdBootstrapSecurity, CmdCreateCredential, CmdRevokeCredential, CmdReplaceCredentialRoles,
		CmdUpsertRole, CmdRegisterService, CmdRecordServiceInstall, CmdRecordServiceStop,
		CmdUpdateQueuePolicyRollout, CmdRecordPolicyObservation, CmdBeginReplicaReplacement,
		CmdEnableControlCatalog, CmdEnrollDataNode, CmdBeginServiceTakeover:
		return true
	default:
		return false
	}
}
