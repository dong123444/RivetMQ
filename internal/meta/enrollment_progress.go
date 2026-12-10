package meta

import (
	"errors"

	"github.com/dong123444/RivetMQ/internal/queue"
)

// ValidEnrollmentPhase是公开历史摘要的固定状态集合，不代表当前Serving。
func ValidEnrollmentPhase(revision uint64, phase string, completed bool) bool {
	return revision == 1 && phase == EnrollmentPhaseEnrolled && !completed || revision == 2 && phase == EnrollmentPhaseActivated && !completed || revision == 3 && phase == EnrollmentPhaseManagementActive && completed
}

func validateEnrollmentProgressShape(e EnrollmentExecution) error {
	if !ValidEnrollmentPhase(e.Revision, e.Phase, e.Completed) {
		return errors.New("登记执行阶段组合无效")
	}
	initial := EnrollmentExecution{OperationID: e.OperationID, Revision: 1, Phase: EnrollmentPhaseEnrolled, CommitPosition: e.CommitPosition}
	if e.Revision == 1 {
		if e != initial {
			return errors.New("未激活登记不能携带后续来源")
		}
		return nil
	}
	if validateMetaText(string(e.ActivationAction), 1, 128) != nil || e.ActivationAudit == 0 || e.ActivationPosition.Ordinal != 0 || e.ActivationPosition.Compare(e.CommitPosition) <= 0 || e.ActivationReceipt.Validate() != nil {
		return errors.New("登记激活来源身份或位置无效")
	}
	activated := e
	activated.ManagementAction = ""
	activated.ManagementPosition = queue.Position{}
	activated.ManagementAudit = 0
	activated.ManagementClaim = ServiceClaim{}
	if e.Revision == 2 {
		if e != activated {
			return errors.New("未安装管理权限不能携带完成来源")
		}
		return nil
	}
	if validateMetaText(string(e.ManagementAction), 1, 128) != nil || e.ManagementAudit <= e.ActivationAudit || e.ManagementPosition.Ordinal != 0 || e.ManagementPosition.Compare(e.ActivationPosition) <= 0 || e.ManagementClaim.Validate() != nil || e.ManagementClaim.Instance.NodeUID != e.ActivationReceipt.NodeUID || e.ManagementClaim.Position.Compare(e.ActivationPosition) <= 0 || e.ManagementPosition.Compare(e.ManagementClaim.Position) <= 0 {
		return errors.New("登记管理安装来源身份或顺序无效")
	}
	return nil
}

// ValidateEnrollmentActivationSource独立重建原激活指纹，避免仅信任进度布尔值。
func ValidateEnrollmentActivationSource(cluster ClusterUID, group MetaGroupUID, e EnrollmentExecution, a AuditRecord, receipt ActionReceipt) error {
	in := e.ActivationReceipt
	command := Command{Kind: CmdActivateNode, ClusterUID: cluster, MetaGroupUID: group, Admin: &a.Context, ActivateNode: &ActivateNodeInput{NodeUID: in.NodeUID, ExpectedRevision: in.Revision, Receipt: in}}
	fp, err := AdminFingerprint(command)
	if err != nil || a.Validate() != nil || a.Kind != CmdActivateNode || a.Result.Code != CodeApplied || a.Sequence != e.ActivationAudit || a.Position != e.ActivationPosition || a.Context.ActionID != e.ActivationAction || a.Fingerprint != fp || receipt.ActionID != e.ActivationAction || receipt.AuditSequence != a.Sequence || receipt.Fingerprint != fp || receipt.FirstResult != a.Result || a.BeforeNode == nil || a.AfterNode == nil || a.BeforeNode.UID != in.NodeUID || a.BeforeNode.State != NodeJoining || a.BeforeNode.Revision != in.Revision || a.BeforeNode.Endpoints != in.Endpoints || a.BeforeNode.Binding != in.Binding || a.AfterNode.UID != in.NodeUID || a.AfterNode.State != NodeActive || a.AfterNode.Revision != in.Revision+1 || a.AfterNode.Endpoints != in.Endpoints || a.AfterNode.Binding != in.Binding {
		return errors.New("登记执行的激活来源与原命令、回执或节点变化不符")
	}
	return nil
}

func enrollmentManagementReceipt(a AuditRecord) *ServiceInstallReceipt {
	if a.Kind != CmdRecordServiceInstall || a.Result.Code != CodeApplied || a.ServiceRequest == nil || a.ServiceRequest.Install == nil {
		return nil
	}
	r := &a.ServiceRequest.Install.Receipt
	if r.Use != AuthorityManagement {
		return nil
	}
	return r
}

// ValidateEnrollmentManagementSource只接受真实签名安装及完整Claim来源。
func ValidateEnrollmentManagementSource(cluster ClusterUID, group MetaGroupUID, e EnrollmentExecution, a AuditRecord, receipt ActionReceipt) error {
	r := enrollmentManagementReceipt(a)
	command, err := a.ServiceControlCommand(cluster, group)
	fp, fpErr := AdminFingerprint(command)
	if err != nil || fpErr != nil || a.Validate() != nil || r == nil || VerifyServiceInstallReceipt(*r) != nil || r.ClusterUID != cluster || r.Claim.ClusterUID != cluster || r.Claim.MetaGroupUID != group || r.Claim != e.ManagementClaim || r.Instance.NodeUID != e.ActivationReceipt.NodeUID || a.Sequence != e.ManagementAudit || a.Position != e.ManagementPosition || a.Context.ActionID != e.ManagementAction || a.Fingerprint != fp || receipt.ActionID != e.ManagementAction || receipt.AuditSequence != a.Sequence || receipt.Fingerprint != fp || receipt.FirstResult != a.Result || a.BeforeService == nil || a.BeforeService.ManagementInstall != nil || a.AfterService == nil || a.AfterService.ManagementInstall == nil {
		return errors.New("登记完成缺少原始签名管理安装及回执来源")
	}
	return nil
}

// ValidateEnrollmentExecutionSources用于Reducer读取已有状态；存储层另核事务前后写集。
func ValidateEnrollmentExecutionSources(view EnrollmentView, intent EnrollmentIntent, e EnrollmentExecution) error {
	if e.Validate() != nil || e.OperationID != intent.OperationID || e.CommitPosition != intent.CommitPosition {
		return errors.New("登记执行与原意图不匹配")
	}
	node, ok := view.Node(intent.NodeUID)
	if !ok {
		return errors.New("登记执行缺少节点")
	}
	if e.Revision == 1 {
		if node.State != NodeJoining {
			return errors.New("已激活节点缺少持久激活进度")
		}
		return nil
	}
	if node.State != NodeActive || e.ActivationReceipt.NodeUID != intent.NodeUID || node.Revision <= e.ActivationReceipt.Revision {
		return errors.New("登记激活进度与当前节点不符")
	}
	a, ok := view.Audit(e.ActivationAudit)
	receipt, found := view.Action(e.ActivationAction)
	if !ok || !found || e.ActivationPosition.Compare(view.Meta().AppliedPosition) > 0 || ValidateEnrollmentActivationSource(intent.ClusterUID, intent.MetaGroupUID, e, a, receipt) != nil {
		return errors.New("登记激活历史来源损坏")
	}
	limit := view.Meta().AuditSequence
	if e.Revision == 3 {
		a, ok = view.Audit(e.ManagementAudit)
		receipt, found = view.Action(e.ManagementAction)
		if !ok || !found || e.ManagementPosition.Compare(view.Meta().AppliedPosition) > 0 || ValidateEnrollmentManagementSource(intent.ClusterUID, intent.MetaGroupUID, e, a, receipt) != nil {
			return errors.New("登记管理安装历史来源损坏")
		}
		limit = e.ManagementAudit
	}
	// 首次真实安装即完成；遗漏进度或改挂较晚Boot的安装都不能掩盖早期事件。
	for seq := e.ActivationAudit + 1; seq <= limit; seq++ {
		audit, exists := view.Audit(seq)
		if !exists {
			return errors.New("登记来源范围存在审计缺口")
		}
		if r := enrollmentManagementReceipt(audit); r != nil && r.Instance.NodeUID == intent.NodeUID {
			if e.Revision != 3 || seq != e.ManagementAudit {
				return errors.New("登记进度遗漏或不是首次管理安装")
			}
			return nil
		}
		if seq == limit {
			break
		}
	}
	if e.Revision == 3 {
		return errors.New("登记完成没有首次管理安装")
	}
	return nil
}

func evolveEnrollmentActivation(view ReadView, batch *MutationBatch, cmd Command) error {
	if cmd.Kind != CmdActivateNode || len(batch.AuditWrites) != 1 || batch.AuditWrites[0].Result.Code != CodeApplied {
		return nil
	}
	enrollment, ok := view.(EnrollmentView)
	if !ok {
		return nil
	}
	id, found := enrollment.EnrollmentOperationForNode(cmd.ActivateNode.NodeUID)
	if !found {
		return nil
	}
	intent, found := enrollment.EnrollmentIntent(id)
	if !found {
		return errors.New("激活缺少原登记意图")
	}
	e, found := enrollment.EnrollmentExecution(id)
	if !found || ValidateEnrollmentExecutionSources(enrollment, intent, e) != nil || e.Revision != 1 {
		return errors.New("激活的原登记进度无效")
	}
	a := batch.AuditWrites[0]
	e.Revision = 2
	e.Phase = EnrollmentPhaseActivated
	e.ActivationAction = a.Context.ActionID
	e.ActivationPosition = a.Position
	e.ActivationAudit = a.Sequence
	e.ActivationReceipt = cmd.ActivateNode.Receipt
	batch.EnrollmentExecutionWrites = []EnrollmentExecution{e}
	return nil
}

func evolveEnrollmentManagement(view ReadView, batch *MutationBatch, cmd Command) error {
	if cmd.Kind != CmdRecordServiceInstall || cmd.RecordServiceInstall.Receipt.Use != AuthorityManagement || len(batch.AuditWrites) != 1 || batch.AuditWrites[0].Result.Code != CodeApplied {
		return nil
	}
	enrollment, ok := view.(EnrollmentView)
	if !ok {
		return nil
	}
	r := cmd.RecordServiceInstall.Receipt
	id, found := enrollment.EnrollmentOperationForNode(r.Instance.NodeUID)
	if !found {
		return nil
	}
	intent, found := enrollment.EnrollmentIntent(id)
	if !found {
		return errors.New("管理安装缺少原登记意图")
	}
	e, found := enrollment.EnrollmentExecution(id)
	if !found || ValidateEnrollmentExecutionSources(enrollment, intent, e) != nil {
		return errors.New("管理安装的原登记进度损坏")
	}
	if e.Revision == 3 {
		return nil
	}
	if e.Revision != 2 {
		return errors.New("管理安装不能跳过登记激活")
	}
	a := batch.AuditWrites[0]
	e.Revision = 3
	e.Phase = EnrollmentPhaseManagementActive
	e.Completed = true
	e.ManagementAction = a.Context.ActionID
	e.ManagementPosition = a.Position
	e.ManagementAudit = a.Sequence
	e.ManagementClaim = r.Claim
	batch.EnrollmentExecutionWrites = []EnrollmentExecution{e}
	return nil
}

func validateEnrollmentProgressBatch(b MutationBatch) error {
	if len(b.EnrollmentIntentWrites)+len(b.EnrollmentNodeIndexWrites) != 0 || len(b.EnrollmentExecutionWrites) > 1 {
		return errors.New("进度不得重写不可变登记或索引")
	}
	if len(b.EnrollmentExecutionWrites) == 0 {
		return nil
	}
	if b.MetaWrite == nil || len(b.AuditWrites) != 1 || len(b.ActionWrites) != 1 {
		return errors.New("登记进度必须与唯一真实事件同事务")
	}
	e := b.EnrollmentExecutionWrites[0]
	a := b.AuditWrites[0]
	r := b.ActionWrites[0]
	if e.Validate() != nil {
		return errors.New("候选登记进度无效")
	}
	if e.Revision == 2 {
		return ValidateEnrollmentActivationSource(b.MetaWrite.ClusterUID, b.MetaWrite.MetaGroupUID, e, a, r)
	}
	if e.Revision == 3 {
		return ValidateEnrollmentManagementSource(b.MetaWrite.ClusterUID, b.MetaWrite.MetaGroupUID, e, a, r)
	}
	return errors.New("非登记命令不能创建初始进度")
}
