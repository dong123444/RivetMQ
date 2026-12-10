package meta

import (
	"errors"
	"reflect"
	"strconv"

	"github.com/dong123444/RivetMQ/internal/queue"
)

var (
	ErrInvalidCommand = errors.New("Meta 命令无效")
	ErrInvalidContext = errors.New("Meta 应用上下文无效")
	ErrInvalidView    = errors.New("Meta 视图无效")
)

type IDKind string

const (
	IDNode       IDKind = "NODE"
	IDQueue      IDKind = "QUEUE"
	IDPartition  IDKind = "PARTITION"
	IDOwnerGroup IDKind = "OWNER_GROUP"
	IDReplica    IDKind = "REPLICA"
)

type UsedID struct {
	Kind  IDKind
	Value string
}
type NameMapping struct {
	Name     string
	QueueUID queue.QueueUID
}

type ResultCode string

const (
	CodeApplied        ResultCode = "APPLIED"
	CodeAlreadyApplied ResultCode = "ALREADY_APPLIED"
	CodeConflict       ResultCode = "CONFLICT"
	CodeStaleFence     ResultCode = "STALE_FENCE"
	CodeNotFound       ResultCode = "NOT_FOUND"
	CodeInvalidState   ResultCode = "INVALID_STATE"
	CodeResourceLimit  ResultCode = "RESOURCE_LIMIT"
)

type Result struct {
	Code            ResultCode
	ActionID        ActionID
	AuditSequence   uint64
	AppliedPosition queue.Position
	QueueUID        queue.QueueUID
	NodeUID         NodeUID
	Revision        uint64
}
type AuditRecord struct {
	ExecutionOrigin          *ExecutionOrigin           `json:",omitempty"`
	ServiceRequest           *ServiceControlRequest     `json:",omitempty"`
	TargetRequest            *RecordServiceTargetInput  `json:",omitempty"`
	GrantRequest             *GrantServiceDataInput     `json:",omitempty"`
	ServiceLifecycleDigest   [32]byte                   `json:",omitzero"`
	BeforeServiceSession     *ServiceSessionRecord      `json:",omitempty"`
	AfterServiceSession      *ServiceSessionRecord      `json:",omitempty"`
	ServiceSessionRequest    *BeginServiceTakeoverInput `json:",omitempty"`
	Sequence                 uint64
	Position                 queue.Position
	Context                  AdminContext
	Kind                     CommandKind
	Fingerprint              [32]byte
	BeforeNode               *NodeRecord
	AfterNode                *NodeRecord
	BeforeQueue              *QueueDefinition
	AfterQueue               *QueueDefinition
	BeforeCreation           *CreationRecord           `json:",omitempty"`
	AfterCreation            *CreationRecord           `json:",omitempty"`
	BeforeReadiness          *ReplicaReadiness         `json:",omitempty"`
	AfterReadiness           *ReplicaReadiness         `json:",omitempty"`
	BeforePartitionsDigest   *[32]byte                 `json:",omitempty"`
	AfterPartitionsDigest    *[32]byte                 `json:",omitempty"`
	BeforeSecurity           *SecurityState            `json:",omitempty"`
	AfterSecurity            *SecurityState            `json:",omitempty"`
	BeforeCredential         *CredentialRecord         `json:",omitempty"`
	AfterCredential          *CredentialRecord         `json:",omitempty"`
	BeforeRole               *RoleRecord               `json:",omitempty"`
	AfterRole                *RoleRecord               `json:",omitempty"`
	BeforeService            *ServiceInstanceRecord    `json:",omitempty"`
	AfterService             *ServiceInstanceRecord    `json:",omitempty"`
	BeforeReplicaReplacement *ReplicaReplacementRecord `json:",omitempty"`
	AfterReplicaReplacement  *ReplicaReplacementRecord `json:",omitempty"`
	AfterCatalog             *CatalogAuditSummary      `json:",omitempty"`
	AfterCatalogState        *CatalogState             `json:",omitempty"`
	AfterEnrollment          *EnrollmentAuditSummary   `json:",omitempty"`
	AfterEnforcement         *EnforcementRecord        `json:",omitempty"`
	AfterEnforcements        []EnforcementRecord       `json:",omitempty"`
	AfterPolicyRollout       *PolicyRolloutRecord      `json:",omitempty"`
	ActionConflict           *ActionConflictSummary    `json:",omitempty"`
	Outcome                  *V3OutcomeSummary         `json:",omitempty"`
	Result                   Result
}

type ActionConflictSummary struct {
	ActionID             ActionID
	OriginalFingerprint  [32]byte
	AttemptedFingerprint [32]byte
}

type EnrollmentAuditSummary struct {
	NodeUID            NodeUID
	NodeRevision       uint64
	RequestFingerprint [32]byte
	BindingDigest      [32]byte
}

type V3OutcomeSummary struct {
	Kind   CommandKind
	Target string
	Code   ResultCode
}

func (a AuditRecord) Validate() error { return validateAuditResult(a) }

// Clone 深复制审计记录中的可变对象摘要。
func (a AuditRecord) Clone() AuditRecord {
	a.ExecutionOrigin = a.ExecutionOrigin.Clone()
	clone := a
	if a.TargetRequest != nil {
		x := a.TargetRequest.Clone()
		clone.TargetRequest = &x
	}
	if a.ServiceRequest != nil {
		x := a.ServiceRequest.Clone()
		clone.ServiceRequest = &x
	}
	if a.GrantRequest != nil {
		r := a.GrantRequest.Clone()
		clone.GrantRequest = &r
	}
	if a.BeforeServiceSession != nil {
		x := *a.BeforeServiceSession
		clone.BeforeServiceSession = &x
	}
	if a.AfterServiceSession != nil {
		x := *a.AfterServiceSession
		clone.AfterServiceSession = &x
	}
	if a.ServiceSessionRequest != nil {
		x := a.ServiceSessionRequest.Clone()
		clone.ServiceSessionRequest = &x
	}
	if a.AfterCatalogState != nil {
		value := *a.AfterCatalogState
		clone.AfterCatalogState = &value
	}
	if a.BeforeNode != nil {
		node := a.BeforeNode.Clone()
		clone.BeforeNode = &node
	}
	if a.AfterNode != nil {
		node := a.AfterNode.Clone()
		clone.AfterNode = &node
	}
	if a.BeforeQueue != nil {
		definition := a.BeforeQueue.Clone()
		clone.BeforeQueue = &definition
	}
	if a.AfterQueue != nil {
		definition := a.AfterQueue.Clone()
		clone.AfterQueue = &definition
	}
	if a.BeforeCreation != nil {
		value := *a.BeforeCreation
		clone.BeforeCreation = &value
	}
	if a.AfterCreation != nil {
		value := *a.AfterCreation
		clone.AfterCreation = &value
	}
	if a.BeforeReadiness != nil {
		value := a.BeforeReadiness.Clone()
		clone.BeforeReadiness = &value
	}
	if a.AfterReadiness != nil {
		value := a.AfterReadiness.Clone()
		clone.AfterReadiness = &value
	}
	if a.BeforePartitionsDigest != nil {
		value := *a.BeforePartitionsDigest
		clone.BeforePartitionsDigest = &value
	}
	if a.AfterPartitionsDigest != nil {
		value := *a.AfterPartitionsDigest
		clone.AfterPartitionsDigest = &value
	}
	if a.BeforeSecurity != nil {
		v := *a.BeforeSecurity
		clone.BeforeSecurity = &v
	}
	if a.AfterSecurity != nil {
		v := *a.AfterSecurity
		clone.AfterSecurity = &v
	}
	if a.BeforeCredential != nil {
		v := a.BeforeCredential.Clone()
		clone.BeforeCredential = &v
	}
	if a.AfterCredential != nil {
		v := a.AfterCredential.Clone()
		clone.AfterCredential = &v
	}
	if a.BeforeRole != nil {
		v := a.BeforeRole.Clone()
		clone.BeforeRole = &v
	}
	if a.AfterRole != nil {
		v := a.AfterRole.Clone()
		clone.AfterRole = &v
	}
	if a.BeforeService != nil {
		v := a.BeforeService.Clone()
		clone.BeforeService = &v
	}
	if a.AfterService != nil {
		v := a.AfterService.Clone()
		clone.AfterService = &v
	}
	if a.BeforeReplicaReplacement != nil {
		v := a.BeforeReplicaReplacement.Clone()
		clone.BeforeReplicaReplacement = &v
	}
	if a.AfterReplicaReplacement != nil {
		v := a.AfterReplicaReplacement.Clone()
		clone.AfterReplicaReplacement = &v
	}
	if a.AfterEnforcement != nil {
		v := a.AfterEnforcement.Clone()
		clone.AfterEnforcement = &v
	}
	if a.AfterEnforcements != nil {
		clone.AfterEnforcements = make([]EnforcementRecord, len(a.AfterEnforcements))
		for i := range a.AfterEnforcements {
			clone.AfterEnforcements[i] = a.AfterEnforcements[i].Clone()
		}
	}
	if a.AfterPolicyRollout != nil {
		v := a.AfterPolicyRollout.Clone()
		clone.AfterPolicyRollout = &v
	}
	if a.AfterCatalog != nil {
		v := *a.AfterCatalog
		clone.AfterCatalog = &v
	}
	if a.AfterEnrollment != nil {
		v := *a.AfterEnrollment
		clone.AfterEnrollment = &v
	}
	if a.ActionConflict != nil {
		v := *a.ActionConflict
		clone.ActionConflict = &v
	}
	if a.Outcome != nil {
		v := *a.Outcome
		clone.Outcome = &v
	}
	return clone
}

// SecurityView 是新增安全状态读取面；旧 ReadView 的必需方法保持不变。
type SecurityView interface {
	ReadView
	Security() (SecurityState, bool)
	Credential(KeyID) (CredentialRecord, bool)
	Credentials() ([]CredentialRecord, error)
	Role(RoleID) (RoleRecord, bool)
	Roles() ([]RoleRecord, error)
	Epoch(uint64) (EpochRecord, bool)
	ServiceInstance(ServiceInstanceID) (ServiceInstanceRecord, bool)
	ServiceInstances() ([]ServiceInstanceRecord, error)
	Enforcement(ActionID) (EnforcementRecord, bool)
	PolicyRollout(ActionID) (PolicyRolloutRecord, bool)
}

type ActionReceipt struct {
	ActionID      ActionID
	Fingerprint   [32]byte
	AuditSequence uint64
	FirstResult   Result
}

type ReadView interface {
	Meta() StateMeta
	Node(NodeUID) (NodeRecord, bool)
	Queue(queue.QueueUID) (QueueDefinition, bool)
	Partition(queue.PartitionUID) (PartitionDefinition, bool)
	QueueByName(string) (queue.QueueUID, bool)
	IDUsed(UsedID) bool
	OwnerGroupPartition(queue.OwnerGroupUID) (queue.PartitionUID, bool)
	ReplicaPartition(uint64) (queue.PartitionUID, bool)
	Action(ActionID) (ActionReceipt, bool)
	Audit(uint64) (AuditRecord, bool)
}

type MutationBatch struct {
	ReplacementExecution      *ReplacementExecution
	ServiceRetirement         *ServiceRetirementWrite
	ServiceLifecycle          *ServiceLifecycleMutation
	ServiceSessionWrites      []ServiceSessionRecord
	MetaWrite                 *StateMeta
	NodeWrites                []NodeRecord
	QueueWrites               []QueueDefinition
	PartitionWrites           []PartitionDefinition
	NameWrites                []NameMapping
	UsedIDWrites              []UsedID
	AuditWrites               []AuditRecord
	ActionWrites              []ActionReceipt
	CreationWrites            []CreationRecord
	ReadinessWrites           []ReplicaReadiness
	SecurityWrite             *SecurityState
	CredentialWrites          []CredentialRecord
	RoleWrites                []RoleRecord
	EpochWrites               []EpochRecord
	ServiceWrites             []ServiceInstanceRecord
	EnforcementWrites         []EnforcementRecord
	PolicyRolloutWrites       []PolicyRolloutRecord
	ReplicaReplacementWrites  []ReplicaReplacementRecord
	CatalogFeatureWrite       *CatalogFeature
	CatalogAttributeWrites    []NodeAttributes
	CatalogBootstrapWrite     *CatalogBootstrapSnapshot
	CatalogStateWrite         *CatalogState
	InitialCatalogWrite       *InitialCatalog
	EnrollmentIntentWrites    []EnrollmentIntent
	EnrollmentExecutionWrites []EnrollmentExecution
	EnrollmentNodeIndexWrites []EnrollmentNodeIndex
}

// Validate 校验永久已使用 ID 的种类、身份格式和副本 ID 规范格式。
func (id UsedID) Validate() error {
	switch id.Kind {
	case IDNode, IDQueue, IDPartition, IDOwnerGroup:
		return validateMetaText(id.Value, 1, 128)
	case IDReplica:
		if id.Value == "" {
			return errors.New("Replica ID 不能为空")
		}
		value, err := strconv.ParseUint(id.Value, 10, 64)
		if err != nil || value == 0 || strconv.FormatUint(value, 10) != id.Value {
			return errors.New("Replica ID 必须是无前导零的 canonical 正十进制 uint64")
		}
		return nil
	default:
		return errors.New("未知永久 ID 种类")
	}
}

func validResultCode(code ResultCode) bool {
	switch code {
	case CodeApplied, CodeAlreadyApplied, CodeConflict, CodeStaleFence, CodeNotFound, CodeInvalidState, CodeResourceLimit:
		return true
	default:
		return false
	}
}

func validateAuditResult(audit AuditRecord) error {
	if err := validateServiceControlAudit(audit); err != nil {
		return err
	}
	if audit.Kind == CmdRecordServiceTarget {
		return validateServiceTargetAudit(audit)
	}
	if audit.TargetRequest != nil {
		return errors.New("非目标观察混入原请求")
	}
	if audit.Kind == CmdGrantServiceData {
		return validateServiceGrantAudit(audit)
	}
	if audit.GrantRequest != nil {
		return errors.New("非授权审计混入授权原请求")
	}
	if audit.Kind != CmdBeginServiceTakeover && audit.ServiceLifecycleDigest != ([32]byte{}) {
		return errors.New("非生命周期审计混入写集摘要")
	}
	if audit.Kind == CmdBeginServiceTakeover {
		return validateServiceSessionAudit(audit)
	}
	if audit.BeforeServiceSession != nil || audit.AfterServiceSession != nil || audit.ServiceSessionRequest != nil {
		return errors.New("非会话接管审计混入会话摘要")
	}
	if audit.Sequence == 0 || audit.Position.Index == 0 || audit.Position.Ordinal != 0 {
		return errors.New("审计序号与位置必须有效且位置 ordinal 为零")
	}
	if err := audit.Context.Validate(); err != nil {
		return err
	}
	if err := validateCatalogStateAudit(audit); err != nil {
		return err
	}
	if audit.Kind != CmdBeginReplicaReplacement && (audit.BeforeReplicaReplacement != nil || audit.AfterReplicaReplacement != nil) {
		return errors.New("非成员替换审计不能携带 replacement 摘要")
	}
	if audit.Kind != CmdEnableControlCatalog && audit.AfterCatalog != nil {
		return errors.New("非目录命令审计不能携带目录摘要")
	}
	if audit.Kind != CmdEnrollDataNode && audit.AfterEnrollment != nil {
		return errors.New("非登记命令审计不能携带登记摘要")
	}
	if isSecurityCommand(audit.Kind) || isServiceCommand(audit.Kind) || isPolicyWorkflowCommand(audit.Kind) {
		return validateNewMetaAudit(audit)
	}
	if audit.Kind == CmdBeginReplicaReplacement {
		return validateReplicaReplacementAuditResult(audit)
	}
	if audit.Kind == CmdEnableControlCatalog {
		return validateCatalogAuditResult(audit)
	}
	if audit.Kind == CmdEnrollDataNode {
		return validateEnrollmentAuditResult(audit)
	}
	if audit.Kind != CmdActivateNode && audit.Kind != CmdBeginQueueCreation && audit.Kind != CmdRecordReplicaReady && audit.Kind != CmdActivateQueueCreation && (audit.BeforeCreation != nil || audit.AfterCreation != nil || audit.BeforeReadiness != nil || audit.AfterReadiness != nil || audit.BeforePartitionsDigest != nil || audit.AfterPartitionsDigest != nil) {
		return errors.New("旧格式 Meta 审计不能携带 readiness 摘要字段")
	}
	if audit.Kind == CmdActivateNode || audit.Kind == CmdBeginQueueCreation || audit.Kind == CmdRecordReplicaReady || audit.Kind == CmdActivateQueueCreation {
		return validateCreationAuditResult(audit)
	}
	if audit.Kind != CmdRegisterNode && audit.Kind != CmdUpdateNodeEndpoints && audit.Kind != CmdCreateQueue && audit.Kind != CmdUpdateQueuePolicy {
		return errors.New("审计命令种类无效")
	}
	r := audit.Result
	if !validResultCode(r.Code) {
		return errors.New("审计结果码未知")
	}
	if r.ActionID != audit.Context.ActionID || r.AuditSequence != audit.Sequence || r.AppliedPosition != audit.Position {
		return errors.New("审计结果的 action、序号或应用位置与记录不一致")
	}
	switch audit.Kind {
	case CmdRegisterNode, CmdUpdateNodeEndpoints:
		if validateMetaText(string(r.NodeUID), 1, 128) != nil || r.QueueUID != "" {
			return errors.New("节点命令结果必须绑定有效 Node UID")
		}
	case CmdCreateQueue, CmdUpdateQueuePolicy:
		if validateMetaText(string(r.QueueUID), 1, 128) != nil || r.NodeUID != "" {
			return errors.New("队列命令结果必须绑定有效 Queue UID")
		}
	}
	if audit.BeforeNode != nil {
		if err := audit.BeforeNode.Validate(); err != nil {
			return err
		}
		allowed := audit.Kind == CmdUpdateNodeEndpoints || (audit.Kind == CmdRegisterNode && r.Code != CodeApplied)
		if !allowed || r.NodeUID == "" || audit.BeforeNode.UID != r.NodeUID {
			return errors.New("审计 BeforeNode 与结果目标不匹配")
		}
	}
	if audit.AfterNode != nil {
		if err := audit.AfterNode.Validate(); err != nil {
			return err
		}
		if (audit.Kind != CmdRegisterNode && audit.Kind != CmdUpdateNodeEndpoints) || r.NodeUID == "" || audit.AfterNode.UID != r.NodeUID {
			return errors.New("审计 AfterNode 与结果目标不匹配")
		}
	}
	if audit.BeforeQueue != nil {
		if err := audit.BeforeQueue.Validate(); err != nil {
			return err
		}
		allowed := audit.Kind == CmdUpdateQueuePolicy || (audit.Kind == CmdCreateQueue && r.Code != CodeApplied)
		if !allowed || r.QueueUID == "" || audit.BeforeQueue.UID != r.QueueUID {
			return errors.New("审计 BeforeQueue 与结果目标不匹配")
		}
	}
	if audit.AfterQueue != nil {
		if err := audit.AfterQueue.Validate(); err != nil {
			return err
		}
		if (audit.Kind != CmdCreateQueue && audit.Kind != CmdUpdateQueuePolicy) || r.QueueUID == "" || audit.AfterQueue.UID != r.QueueUID {
			return errors.New("审计 AfterQueue 与结果目标不匹配")
		}
	}
	if r.Code == CodeApplied || r.Code == CodeAlreadyApplied {
		switch audit.Kind {
		case CmdRegisterNode, CmdUpdateNodeEndpoints:
			if audit.AfterNode == nil {
				return errors.New("成功节点命令必须包含 AfterNode")
			}
			if r.Revision != audit.AfterNode.Revision {
				return errors.New("成功节点结果 revision 必须等于 AfterNode revision")
			}
			if audit.Kind == CmdUpdateNodeEndpoints && audit.BeforeNode == nil {
				return errors.New("成功端点更新必须包含 BeforeNode")
			}
		case CmdCreateQueue:
			if audit.AfterQueue == nil {
				return errors.New("成功 CreateQueue 必须包含 AfterQueue")
			}
			if r.Revision != audit.AfterQueue.Revision {
				return errors.New("成功队列结果 revision 必须等于 AfterQueue revision")
			}
		case CmdUpdateQueuePolicy:
			if audit.BeforeQueue == nil || audit.AfterQueue == nil {
				return errors.New("成功策略更新必须包含 BeforeQueue 和 AfterQueue")
			}
			if r.Revision != audit.AfterQueue.Revision {
				return errors.New("成功策略结果 revision 必须等于 AfterQueue revision")
			}
		}
	}
	if r.Code != CodeApplied {
		if audit.BeforeNode != nil || audit.AfterNode != nil {
			if audit.BeforeNode == nil || audit.AfterNode == nil || !reflect.DeepEqual(audit.BeforeNode, audit.AfterNode) {
				return errors.New("拒绝审计中的节点摘要必须成对且相等")
			}
		}
		if audit.BeforeQueue != nil || audit.AfterQueue != nil {
			if audit.BeforeQueue == nil || audit.AfterQueue == nil || !reflect.DeepEqual(audit.BeforeQueue, audit.AfterQueue) {
				return errors.New("拒绝审计中的队列摘要必须成对且相等")
			}
		}
	}
	return nil
}

// validateCatalogStateAudit 将当前目录的变化绑定到真实成功操作，Genesis 无审计。
func validateCatalogStateAudit(audit AuditRecord) error {
	state := audit.AfterCatalogState
	if state == nil {
		if audit.Result.Code == CodeApplied && (audit.Kind == CmdEnableControlCatalog || audit.Kind == CmdEnrollDataNode) {
			return errors.New("成功目录操作缺少当前目录状态审计")
		}
		return nil
	}
	if audit.Result.Code != CodeApplied || state.Validate() != nil || state.LastActionID != audit.Context.ActionID || state.CommitPosition != audit.Position {
		return errors.New("目录状态审计与成功操作身份或提交位置不匹配")
	}
	switch audit.Kind {
	case CmdEnableControlCatalog:
		if state.Revision != 1 {
			return errors.New("目录启用版本必须为1")
		}
	case CmdEnrollDataNode, CmdActivateNode, CmdUpdateNodeEndpoints:
		if state.Revision < 2 {
			return errors.New("目录演进版本必须大于1")
		}
	default:
		return errors.New("该命令不能携带当前目录状态审计")
	}
	return nil
}

func validateCatalogNodeBatch(b MutationBatch, audit AuditRecord) error {
	if len(b.AuditWrites) != 1 || len(b.ActionWrites) != 1 || len(b.NodeWrites) != 1 || len(b.CatalogAttributeWrites) != 1 || b.CatalogStateWrite == nil || audit.AfterCatalogState == nil || audit.Result.Code != CodeApplied || audit.BeforeNode == nil || audit.AfterNode == nil {
		return errors.New("节点目录演进必须原子包含唯一节点、属性、目录状态、审计和回执")
	}
	if b.CatalogFeatureWrite != nil || b.CatalogBootstrapWrite != nil || b.InitialCatalogWrite != nil || len(b.UsedIDWrites)+len(b.QueueWrites)+len(b.PartitionWrites)+len(b.NameWrites)+len(b.CreationWrites)+len(b.ReadinessWrites)+len(b.CredentialWrites)+len(b.RoleWrites)+len(b.EpochWrites)+len(b.ServiceWrites)+len(b.EnforcementWrites)+len(b.PolicyRolloutWrites)+len(b.ReplicaReplacementWrites)+len(b.EnrollmentIntentWrites)+len(b.EnrollmentNodeIndexWrites) != 0 || b.SecurityWrite != nil {
		return errors.New("节点目录演进不能混写其他业务或不可变初始目录")
	}
	node, attribute := b.NodeWrites[0], b.CatalogAttributeWrites[0]
	before := audit.BeforeNode
	if node.Validate() != nil || attribute.Validate() != nil || node != *audit.AfterNode || node.UID != before.UID || before.Revision == ^uint64(0) || node.Revision != before.Revision+1 || attribute.NodeUID != node.UID || attribute.NodeRevision != node.Revision || node.UID != audit.Result.NodeUID || node.Revision != audit.Result.Revision {
		return errors.New("节点目录演进的节点、属性或审计版本不匹配")
	}
	switch audit.Kind {
	case CmdActivateNode:
		if before.State != NodeJoining || node.State != NodeActive || before.Endpoints != node.Endpoints || before.Binding != node.Binding {
			return errors.New("激活目录节点只能JOINING变为ACTIVE并保持端点及绑定")
		}
	case CmdUpdateNodeEndpoints:
		if before.State != node.State {
			return errors.New("端点更新不能改变节点状态")
		}
	}
	state, receipt := b.CatalogStateWrite, b.ActionWrites[0]
	if state.Validate() != nil || state.Revision < 2 || *state != *audit.AfterCatalogState || state.LastActionID != audit.Context.ActionID || state.CommitPosition != audit.Position || receipt.ActionID != audit.Context.ActionID || receipt.Fingerprint != audit.Fingerprint || receipt.AuditSequence != audit.Sequence || receipt.FirstResult != audit.Result {
		return errors.New("节点目录演进的目录状态或首次回执不匹配")
	}
	return nil
}

func validateCatalogAuditResult(audit AuditRecord) error {
	r := audit.Result
	if !validResultCode(r.Code) || r.ActionID != audit.Context.ActionID || r.AuditSequence != audit.Sequence || r.AppliedPosition != audit.Position || r.NodeUID != "" || r.QueueUID != "" {
		return errors.New("目录审计结果身份无效")
	}
	if audit.BeforeNode != nil || audit.AfterNode != nil || audit.BeforeQueue != nil || audit.AfterQueue != nil || audit.BeforeCreation != nil || audit.AfterCreation != nil || audit.BeforeReadiness != nil || audit.AfterReadiness != nil || audit.BeforePartitionsDigest != nil || audit.AfterPartitionsDigest != nil || audit.BeforeSecurity != nil || audit.AfterSecurity != nil || audit.BeforeCredential != nil || audit.AfterCredential != nil || audit.BeforeRole != nil || audit.AfterRole != nil || audit.BeforeService != nil || audit.AfterService != nil || audit.BeforeReplicaReplacement != nil || audit.AfterReplicaReplacement != nil || audit.AfterEnforcement != nil || len(audit.AfterEnforcements) != 0 || audit.AfterPolicyRollout != nil || audit.Outcome != nil {
		return errors.New("目录审计不能携带其他业务摘要")
	}
	if audit.ActionConflict != nil {
		if r.Code != CodeConflict || audit.ActionConflict.ActionID != audit.Context.ActionID || audit.ActionConflict.OriginalFingerprint == ([32]byte{}) || audit.ActionConflict.AttemptedFingerprint != audit.Fingerprint || audit.AfterCatalog != nil {
			return errors.New("目录 ActionConflict 摘要无效")
		}
		return nil
	}
	if audit.AfterCatalog == nil {
		if r.Code == CodeApplied || r.Code == CodeAlreadyApplied {
			return errors.New("成功目录启用审计缺少摘要")
		}
		return nil
	}
	s := audit.AfterCatalog
	if r.Code != CodeApplied || s.Revision != 1 || s.NodeCount == 0 || s.NodeCount > 1024 || s.AttributesHash == ([32]byte{}) || r.Revision != s.Revision {
		return errors.New("目录启用审计摘要无效")
	}
	return nil
}

func validateEnrollmentAuditResult(audit AuditRecord) error {
	r := audit.Result
	if !validResultCode(r.Code) || r.Code == CodeAlreadyApplied || r.ActionID != audit.Context.ActionID || r.AuditSequence != audit.Sequence || r.AppliedPosition != audit.Position || validateMetaText(string(r.NodeUID), 1, 128) != nil || r.QueueUID != "" {
		return errors.New("登记审计结果身份无效")
	}
	if audit.BeforeNode != nil || audit.AfterNode != nil || audit.BeforeQueue != nil || audit.AfterQueue != nil || audit.BeforeCreation != nil || audit.AfterCreation != nil || audit.BeforeReadiness != nil || audit.AfterReadiness != nil || audit.BeforePartitionsDigest != nil || audit.AfterPartitionsDigest != nil || audit.BeforeSecurity != nil || audit.AfterSecurity != nil || audit.BeforeCredential != nil || audit.AfterCredential != nil || audit.BeforeRole != nil || audit.AfterRole != nil || audit.BeforeService != nil || audit.AfterService != nil || audit.BeforeReplicaReplacement != nil || audit.AfterReplicaReplacement != nil || audit.AfterCatalog != nil || audit.AfterEnforcement != nil || len(audit.AfterEnforcements) != 0 || audit.AfterPolicyRollout != nil || audit.Outcome != nil {
		return errors.New("登记审计不能携带其他业务摘要")
	}
	if audit.ActionConflict != nil {
		if r.Code != CodeConflict || audit.ActionConflict.ActionID != audit.Context.ActionID || audit.ActionConflict.OriginalFingerprint == ([32]byte{}) || audit.ActionConflict.AttemptedFingerprint != audit.Fingerprint || audit.AfterEnrollment != nil {
			return errors.New("登记 ActionConflict 摘要无效")
		}
		return nil
	}
	if r.Code == CodeApplied {
		s := audit.AfterEnrollment
		if s == nil || s.NodeUID != r.NodeUID || s.NodeRevision != 1 || r.Revision != 1 || s.RequestFingerprint != audit.Fingerprint || s.BindingDigest == ([32]byte{}) {
			return errors.New("成功登记审计摘要无效")
		}
		return nil
	}
	if audit.AfterEnrollment != nil {
		return errors.New("拒绝登记审计不得携带成功摘要")
	}
	return nil
}

func validateNewMetaAudit(a AuditRecord) error {
	if !validResultCode(a.Result.Code) || a.Result.ActionID != a.Context.ActionID || a.Result.AuditSequence != a.Sequence || a.Result.AppliedPosition != a.Position {
		return errors.New("新 Meta 审计结果链无效")
	}
	if a.BeforeNode != nil || a.AfterNode != nil || (a.BeforeQueue != nil || a.AfterQueue != nil) && a.Kind != CmdUpdateQueuePolicyRollout || a.BeforeCreation != nil || a.AfterCreation != nil || a.BeforeReadiness != nil || a.AfterReadiness != nil || a.BeforePartitionsDigest != nil || a.AfterPartitionsDigest != nil {
		return errors.New("新 Meta 审计不能携带旧摘要")
	}
	count := 0
	for _, v := range []bool{a.BeforeSecurity != nil, a.AfterSecurity != nil, a.BeforeCredential != nil, a.AfterCredential != nil, a.BeforeRole != nil, a.AfterRole != nil, a.BeforeService != nil, a.AfterService != nil, a.AfterEnforcement != nil, len(a.AfterEnforcements) > 0, a.AfterPolicyRollout != nil, a.ActionConflict != nil, a.Outcome != nil} {
		if v {
			count++
		}
	}
	if count == 0 && !(a.Kind == CmdUpdateQueuePolicyRollout && a.Result.Code == CodeNotFound) {
		return errors.New("新 Meta 审计缺少类型化摘要")
	}
	if a.ActionConflict != nil {
		if a.Result.Code != CodeConflict || a.ActionConflict.ActionID != a.Context.ActionID || a.ActionConflict.OriginalFingerprint == ([32]byte{}) || a.ActionConflict.AttemptedFingerprint != a.Fingerprint || count != 1 {
			return errors.New("ActionConflict 摘要无效")
		}
		return nil
	}
	if a.Outcome != nil {
		if a.Outcome.Kind != a.Kind || a.Outcome.Code != a.Result.Code || a.Result.Code == CodeApplied || a.Result.Code == CodeAlreadyApplied || validateMetaText(a.Outcome.Target, 1, 256) != nil || count != 1 {
			return errors.New("v3 command outcome 摘要无效")
		}
		return nil
	}
	allowed := map[CommandKind]map[string]bool{
		CmdBootstrapSecurity:        {"security": true, "credential": true, "role": true, "enforcement": true},
		CmdCreateCredential:         {"security": true, "credential": true, "enforcement": true},
		CmdRevokeCredential:         {"security": true, "credential": true, "enforcement": true},
		CmdReplaceCredentialRoles:   {"security": true, "credential": true, "enforcement": true},
		CmdUpsertRole:               {"security": true, "role": true, "enforcement": true},
		CmdRegisterService:          {"service": true},
		CmdRecordServiceInstall:     {"service": true, "enforcement": true},
		CmdRecordServiceStop:        {"service": true, "enforcement": true},
		CmdUpdateQueuePolicyRollout: {"queue": true, "policy": true},
		CmdRecordPolicyObservation:  {"policy": true},
	}[a.Kind]
	if allowed == nil {
		return errors.New("v3 audit kind 未知")
	}
	for name, present := range map[string]bool{"security": a.BeforeSecurity != nil || a.AfterSecurity != nil, "credential": a.BeforeCredential != nil || a.AfterCredential != nil, "role": a.BeforeRole != nil || a.AfterRole != nil, "service": a.BeforeService != nil || a.AfterService != nil, "enforcement": a.AfterEnforcement != nil || len(a.AfterEnforcements) > 0, "policy": a.AfterPolicyRollout != nil, "queue": a.BeforeQueue != nil || a.AfterQueue != nil} {
		if present && !allowed[name] {
			return errors.New("v3 audit 摘要与 command kind 不匹配")
		}
	}
	if a.AfterEnforcement != nil && !isSecurityCommand(a.Kind) || len(a.AfterEnforcements) > 0 && (a.Kind != CmdRecordServiceInstall && a.Kind != CmdRecordServiceStop) || a.AfterEnforcement != nil && len(a.AfterEnforcements) > 0 {
		return errors.New("typed enforcement 摘要类型或数量与 command 不匹配")
	}
	if a.BeforeCredential != nil {
		if err := a.BeforeCredential.Validate(); err != nil {
			return err
		}
	}
	if a.AfterCredential != nil {
		if err := a.AfterCredential.Validate(); err != nil {
			return err
		}
	}
	if a.BeforeRole != nil {
		if err := a.BeforeRole.Validate(); err != nil {
			return err
		}
	}
	if a.AfterRole != nil {
		if err := a.AfterRole.Validate(); err != nil {
			return err
		}
	}
	if a.AfterSecurity != nil {
		if err := a.AfterSecurity.Validate(); err != nil {
			return err
		}
	}
	if a.BeforeSecurity != nil {
		if err := a.BeforeSecurity.Validate(); err != nil {
			return err
		}
	}
	if a.AfterService != nil {
		if err := a.AfterService.Validate(); err != nil {
			return err
		}
	}
	if a.BeforeService != nil {
		if err := a.BeforeService.Validate(); err != nil {
			return err
		}
	}
	if a.AfterEnforcement != nil {
		if err := a.AfterEnforcement.Validate(); err != nil {
			return err
		}
	}
	for _, record := range a.AfterEnforcements {
		if err := record.Validate(); err != nil {
			return err
		}
	}
	if a.AfterPolicyRollout != nil {
		if err := a.AfterPolicyRollout.Validate(); err != nil {
			return err
		}
	}
	if a.Result.Code != CodeApplied && a.Result.Code != CodeAlreadyApplied && a.Result.Code != CodeConflict && a.Result.Code != CodeNotFound && a.Result.Code != CodeStaleFence && a.Result.Code != CodeInvalidState {
		return errors.New("新 Meta 命令结果码无效")
	}
	if a.BeforeSecurity != nil && a.AfterSecurity != nil && *a.BeforeSecurity != *a.AfterSecurity && a.Result.Code != CodeApplied {
		return errors.New("拒绝安全命令不能改变 Security 摘要")
	}
	if a.BeforeCredential != nil && a.AfterCredential != nil && !reflect.DeepEqual(a.BeforeCredential, a.AfterCredential) && a.Result.Code != CodeApplied {
		return errors.New("拒绝命令不能改变 Credential 摘要")
	}
	if a.BeforeRole != nil && a.AfterRole != nil && !reflect.DeepEqual(a.BeforeRole, a.AfterRole) && a.Result.Code != CodeApplied {
		return errors.New("拒绝命令不能改变 Role 摘要")
	}
	if a.BeforeService != nil && a.AfterService != nil && !reflect.DeepEqual(a.BeforeService, a.AfterService) && a.Result.Code != CodeApplied {
		return errors.New("拒绝服务命令不能改变实例摘要")
	}
	if a.Kind == CmdUpdateQueuePolicyRollout && a.Result.Code == CodeApplied && (a.BeforeQueue == nil || a.AfterQueue == nil || a.BeforeQueue.Revision+1 != a.AfterQueue.Revision) {
		return errors.New("策略 rollout 队列审计缺少精确 revision 摘要")
	}
	if a.Kind == CmdRecordPolicyObservation && a.AfterPolicyRollout == nil {
		return errors.New("策略观察审计必须包含 rollout 摘要")
	}
	return nil
}

func validateCreationAuditResult(audit AuditRecord) error {
	r := audit.Result
	if !validResultCode(r.Code) || r.ActionID != audit.Context.ActionID || r.AuditSequence != audit.Sequence || r.AppliedPosition != audit.Position {
		return errors.New("readiness 审计结果码或 action/序号/位置不一致")
	}
	if audit.BeforeQueue != nil || audit.AfterQueue != nil {
		return errors.New("readiness 审计不能携带 Queue 旧格式摘要")
	}
	switch audit.Kind {
	case CmdActivateNode:
		if validateMetaText(string(r.NodeUID), 1, 128) != nil || r.QueueUID != "" {
			return errors.New("ActivateNode 结果必须绑定 Node UID")
		}
	case CmdBeginQueueCreation, CmdRecordReplicaReady, CmdActivateQueueCreation:
		if validateMetaText(string(r.QueueUID), 1, 128) != nil || r.NodeUID != "" {
			return errors.New("创建审计结果必须绑定 Queue UID")
		}
	}
	if r.Code == CodeApplied {
		switch audit.Kind {
		case CmdActivateNode:
			if audit.AfterNode == nil || audit.BeforeNode == nil || audit.AfterNode.UID != r.NodeUID || audit.BeforeNode.UID != r.NodeUID || audit.AfterNode.State != NodeActive || audit.AfterNode.Revision != audit.BeforeNode.Revision+1 || r.Revision != audit.AfterNode.Revision {
				return errors.New("ActivateNode 审计摘要无效")
			}
		case CmdBeginQueueCreation:
			if audit.AfterCreation == nil || audit.BeforeCreation != nil || audit.AfterCreation.Validate() != nil || audit.AfterCreation.QueueUID != r.QueueUID || r.Revision != audit.AfterCreation.DefinitionRevision {
				return errors.New("BeginQueueCreation 审计摘要无效")
			}
		case CmdRecordReplicaReady:
			if audit.AfterReadiness == nil || audit.AfterReadiness.Validate() != nil || audit.AfterReadiness.Scope.QueueUID != r.QueueUID {
				return errors.New("RecordReplicaReady 审计摘要无效")
			}
		case CmdActivateQueueCreation:
			if audit.BeforeCreation == nil || audit.AfterCreation == nil || audit.BeforeCreation.Validate() != nil || audit.AfterCreation.Validate() != nil || audit.BeforeCreation.QueueUID != r.QueueUID || audit.AfterCreation.QueueUID != r.QueueUID || audit.BeforePartitionsDigest == nil || audit.AfterPartitionsDigest == nil || *audit.BeforePartitionsDigest == ([32]byte{}) || *audit.AfterPartitionsDigest == ([32]byte{}) {
				return errors.New("ActivateQueueCreation 审计摘要无效")
			}
			if !reflect.DeepEqual(audit.BeforeCreation, audit.AfterCreation) {
				return errors.New("ActivateQueueCreation 不得改写固定 attempt header")
			}
			if r.Revision <= audit.AfterCreation.DefinitionRevision {
				return errors.New("ActivateQueueCreation 结果 revision 必须高于创建计划 revision")
			}
		}
	} else if audit.BeforeNode != nil || audit.AfterNode != nil || audit.BeforeQueue != nil || audit.AfterQueue != nil || audit.BeforeCreation != nil || audit.AfterCreation != nil || audit.BeforeReadiness != nil || audit.AfterReadiness != nil || audit.BeforePartitionsDigest != nil || audit.AfterPartitionsDigest != nil {
		if audit.BeforeNode != nil || audit.AfterNode != nil {
			if audit.Kind != CmdActivateNode || audit.BeforeNode == nil || audit.AfterNode == nil || !reflect.DeepEqual(audit.BeforeNode, audit.AfterNode) || r.Revision != audit.BeforeNode.Revision {
				return errors.New("拒绝 ActivateNode 摘要必须成对且相等")
			}
		}
		if audit.BeforeCreation != nil || audit.AfterCreation != nil {
			if audit.Kind != CmdActivateQueueCreation || audit.BeforeCreation == nil || audit.AfterCreation == nil || !reflect.DeepEqual(audit.BeforeCreation, audit.AfterCreation) {
				return errors.New("拒绝队列创建摘要必须成对且相等")
			}
		}
		if audit.BeforeReadiness != nil || audit.AfterReadiness != nil {
			if audit.Kind != CmdRecordReplicaReady || audit.BeforeReadiness == nil || audit.AfterReadiness == nil || !reflect.DeepEqual(audit.BeforeReadiness, audit.AfterReadiness) {
				return errors.New("拒绝 readiness 摘要必须成对且相等")
			}
		}
		if audit.BeforePartitionsDigest != nil || audit.AfterPartitionsDigest != nil {
			return errors.New("拒绝 ActivateQueueCreation 不能有分区摘要")
		}
	}
	return nil
}

// Validate 校验 mutation 内各候选对象、键唯一性及审计回执链。
func (b MutationBatch) Validate() error {
	if w := b.ServiceRetirement; w != nil {
		if b.MetaWrite == nil || b.MetaWrite.Validate() != nil || b.MetaWrite.AppliedPosition != w.Position || w.Validate() != nil {
			return errors.New("服务退休事实与事务位置不符")
		}
		if err := validateRetirementEnforcementWrites(b.EnforcementWrites, w.Evidence.Control.Subject.Instance, w.Evidence.Control.RetirementDigest, w.Progress.CompletedAt); err != nil {
			return err
		}
		b.EnforcementWrites = nil
		b.ServiceRetirement = nil
		b.MetaWrite = nil
		if !reflect.DeepEqual(b, MutationBatch{}) {
			return errors.New("服务退休事务含无关写入")
		}
		return nil
	}
	if e := b.ReplacementExecution; e != nil {
		if b.MetaWrite == nil || b.MetaWrite.Validate() != nil || b.MetaWrite.AppliedPosition != e.Position || e.Validate() != nil {
			return errors.New("成员执行事实与事务位置不符")
		}
		b.ReplacementExecution = nil
		b.MetaWrite = nil
		if !reflect.DeepEqual(b, MutationBatch{}) {
			return errors.New("成员执行事务含无关写入")
		}
		return nil
	}
	if err := validateServiceLifecycleBatch(b); err != nil {
		return err
	}
	if len(b.AuditWrites) == 1 && b.AuditWrites[0].Kind == CmdRecordServiceTarget {
		return validateTargetMutationEnvelope(b)
	}
	if len(b.AuditWrites) == 1 && b.AuditWrites[0].Kind == CmdGrantServiceData {
		return validateGrantMutationEnvelope(b)
	}
	hasSessionAudit := false
	for _, a := range b.AuditWrites {
		if a.Kind == CmdBeginServiceTakeover {
			hasSessionAudit = true
		}
	}
	if hasSessionAudit {
		return validateServiceSessionMutation(b)
	}
	if len(b.ServiceSessionWrites) != 0 {
		return errors.New("非会话命令混入会话写")
	}
	if b.Empty() {
		return errors.New("空 mutation 不能提交")
	}
	if b.MetaWrite == nil {
		return errors.New("非空 mutation 必须包含 MetaWrite")
	}
	if *b.MetaWrite == (StateMeta{}) {
		return errors.New("MetaWrite 不能是未初始化零值")
	}
	if err := b.MetaWrite.Validate(); err != nil {
		return err
	}
	if b.InitialCatalogWrite != nil {
		if err := b.InitialCatalogWrite.Validate(); err != nil {
			return err
		}
	}
	if b.SecurityWrite != nil {
		if err := b.SecurityWrite.Validate(); err != nil {
			return err
		}
	}
	for _, v := range b.CredentialWrites {
		if err := v.Validate(); err != nil {
			return err
		}
	}
	for _, v := range b.RoleWrites {
		if err := v.Validate(); err != nil {
			return err
		}
	}
	for _, v := range b.EpochWrites {
		if err := v.Validate(); err != nil {
			return err
		}
	}
	for _, v := range b.ServiceWrites {
		if err := v.Validate(); err != nil {
			return err
		}
	}
	enforcementKeys := make(map[ActionID]struct{}, len(b.EnforcementWrites))
	for _, v := range b.EnforcementWrites {
		if err := v.Validate(); err != nil {
			return err
		}
		if _, ok := enforcementKeys[v.ActionID]; ok {
			return errors.New("mutation 中重复 enforcement ActionID")
		}
		enforcementKeys[v.ActionID] = struct{}{}
	}
	for _, v := range b.PolicyRolloutWrites {
		if err := v.Validate(); err != nil {
			return err
		}
	}
	replacementKeys := make(map[ActionID]struct{}, len(b.ReplicaReplacementWrites))
	for _, replacement := range b.ReplicaReplacementWrites {
		if err := replacement.Validate(); err != nil {
			return err
		}
		if _, ok := replacementKeys[replacement.ActionID]; ok {
			return errors.New("mutation 中重复 ReplicaReplacement ActionID")
		}
		replacementKeys[replacement.ActionID] = struct{}{}
	}

	nodeKeys := make(map[NodeUID]struct{}, len(b.NodeWrites))
	for _, node := range b.NodeWrites {
		if err := node.Validate(); err != nil {
			return err
		}
		if _, ok := nodeKeys[node.UID]; ok {
			return errors.New("mutation 中重复 Node UID")
		}
		nodeKeys[node.UID] = struct{}{}
	}
	queueKeys := make(map[queue.QueueUID]QueueDefinition, len(b.QueueWrites))
	for _, definition := range b.QueueWrites {
		if err := definition.Validate(); err != nil {
			return err
		}
		if _, ok := queueKeys[definition.UID]; ok {
			return errors.New("mutation 中重复 Queue UID")
		}
		queueKeys[definition.UID] = definition
	}
	partitionKeys := make(map[queue.PartitionUID]struct{}, len(b.PartitionWrites))
	for _, partition := range b.PartitionWrites {
		if err := partition.Validate(); err != nil {
			return err
		}
		if _, ok := partitionKeys[partition.UID]; ok {
			return errors.New("mutation 中重复 Partition UID")
		}
		partitionKeys[partition.UID] = struct{}{}
		definition, ok := queueKeys[partition.QueueUID]
		if !ok {
			return errors.New("新 Partition 必须引用同批 Queue")
		}
		if err := partition.ValidateFor(definition); err != nil {
			return err
		}
	}
	nameKeys := make(map[string]struct{}, len(b.NameWrites))
	for _, mapping := range b.NameWrites {
		if err := validateMetaText(mapping.Name, 1, 128); err != nil {
			return errors.New("Queue 名称映射无效: " + err.Error())
		}
		if err := validateMetaText(string(mapping.QueueUID), 1, 128); err != nil {
			return errors.New("名称映射 Queue UID 无效: " + err.Error())
		}
		if _, ok := nameKeys[mapping.Name]; ok {
			return errors.New("mutation 中重复 Queue 名称")
		}
		nameKeys[mapping.Name] = struct{}{}
		if definition, ok := queueKeys[mapping.QueueUID]; !ok || definition.Name != mapping.Name {
			return errors.New("NameMapping 必须精确指向同批 Queue")
		}
	}
	usedKeys := make(map[UsedID]struct{}, len(b.UsedIDWrites))
	for _, id := range b.UsedIDWrites {
		if err := id.Validate(); err != nil {
			return err
		}
		if _, ok := usedKeys[id]; ok {
			return errors.New("mutation 中重复永久 ID")
		}
		usedKeys[id] = struct{}{}
	}
	creationKeys := make(map[string]struct{}, len(b.CreationWrites))
	for _, creation := range b.CreationWrites {
		if err := creation.Validate(); err != nil {
			return err
		}
		key := creationKey(creation.QueueUID, creation.AttemptID)
		if _, ok := creationKeys[key]; ok {
			return errors.New("mutation 中重复 Creation attempt")
		}
		creationKeys[key] = struct{}{}
	}
	readinessKeys := make(map[string]struct{}, len(b.ReadinessWrites))
	for _, receipt := range b.ReadinessWrites {
		if err := receipt.Validate(); err != nil {
			return err
		}
		key := readinessKey(receipt.AttemptID, receipt.Scope.PartitionUID, receipt.ReplicaID)
		if _, ok := readinessKeys[key]; ok {
			return errors.New("mutation 中重复副本 readiness")
		}
		readinessKeys[key] = struct{}{}
	}

	auditsBySequence := make(map[uint64]AuditRecord, len(b.AuditWrites))
	auditKeys := make(map[ActionID]struct{}, len(b.AuditWrites))
	var maxAuditSequence uint64
	for _, audit := range b.AuditWrites {
		if err := validateAuditResult(audit); err != nil {
			return err
		}
		if audit.Position != b.MetaWrite.AppliedPosition {
			return errors.New("新审计位置必须等于 MetaWrite AppliedPosition")
		}
		if _, ok := auditsBySequence[audit.Sequence]; ok {
			return errors.New("mutation 中重复审计序号")
		}
		if _, ok := auditKeys[audit.Context.ActionID]; ok {
			return errors.New("mutation 中重复审计 Action ID")
		}
		auditsBySequence[audit.Sequence] = audit
		auditKeys[audit.Context.ActionID] = struct{}{}
		if audit.Sequence > maxAuditSequence {
			maxAuditSequence = audit.Sequence
		}
		if audit.AfterNode != nil && audit.Result.Code == CodeApplied {
			written, ok := nodeKeys[audit.AfterNode.UID]
			if !ok {
				return errors.New("AfterNode 必须对应同批 NodeWrite")
			}
			_ = written
			var found *NodeRecord
			for i := range b.NodeWrites {
				if b.NodeWrites[i].UID == audit.AfterNode.UID {
					found = &b.NodeWrites[i]
					break
				}
			}
			if found == nil || !reflect.DeepEqual(found, audit.AfterNode) {
				return errors.New("AfterNode 与同批 NodeWrite 不一致")
			}
		}
		if audit.AfterQueue != nil && audit.Result.Code == CodeApplied {
			written, ok := queueKeys[audit.AfterQueue.UID]
			if !ok || !reflect.DeepEqual(written, *audit.AfterQueue) {
				return errors.New("AfterQueue 必须与同批 QueueWrite 一致")
			}
		}
		if audit.AfterCreation != nil && audit.Result.Code == CodeApplied {
			matched := false
			for _, written := range b.CreationWrites {
				if reflect.DeepEqual(written, *audit.AfterCreation) {
					matched = true
					break
				}
			}
			if audit.Kind == CmdBeginQueueCreation && !matched {
				return errors.New("AfterCreation 必须对应同批 CreationWrite")
			}
			if audit.Kind == CmdActivateQueueCreation && len(b.CreationWrites) != 0 {
				return errors.New("ActivateQueueCreation 不得改写固定 CreationRecord")
			}
		}
		if audit.AfterReadiness != nil && audit.Result.Code == CodeApplied {
			matched := false
			for _, written := range b.ReadinessWrites {
				if reflect.DeepEqual(written, *audit.AfterReadiness) {
					matched = true
					break
				}
			}
			if audit.Kind == CmdRecordReplicaReady && !matched {
				return errors.New("AfterReadiness 必须对应同批 ReadinessWrite")
			}
		}
		if audit.Kind == CmdActivateQueueCreation && audit.Result.Code == CodeApplied {
			if len(b.QueueWrites) != 1 || len(b.PartitionWrites) == 0 {
				return errors.New("ActivateQueueCreation 必须原子更新 Queue 与 Partition")
			}
			q := b.QueueWrites[0]
			if q.UID != audit.Result.QueueUID || q.Mode != queue.ModeActive || q.Revision != audit.Result.Revision || q.LifecycleEpoch != 1 {
				return errors.New("ActivateQueueCreation QueueWrite 状态无效")
			}
		}
	}
	if b.SecurityWrite != nil || len(b.CredentialWrites) > 0 || len(b.RoleWrites) > 0 || len(b.EpochWrites) > 0 || len(b.EnforcementWrites) > 0 || len(b.ServiceWrites) > 0 || len(b.PolicyRolloutWrites) > 0 {
		if len(b.AuditWrites) != 1 {
			return errors.New("新增 Meta 状态写必须与唯一 typed Audit 原子配对")
		}
		a := b.AuditWrites[0]
		if isSecurityCommand(a.Kind) {
			if a.Result.Code == CodeApplied {
				if b.SecurityWrite == nil || len(b.EpochWrites) != 1 || len(b.EnforcementWrites) != 1 || a.AfterSecurity == nil || a.AfterEnforcement == nil || !reflect.DeepEqual(*b.SecurityWrite, *a.AfterSecurity) || !reflect.DeepEqual(b.EpochWrites[0], EpochRecord{Epoch: b.SecurityWrite.Epoch, Digest: b.SecurityWrite.Digest, Position: a.Position}) || !reflect.DeepEqual(b.EnforcementWrites[0], *a.AfterEnforcement) {
					return errors.New("安全定义、epoch、workflow 与审计未原子匹配")
				}
			} else if b.SecurityWrite != nil || len(b.EpochWrites) != 0 || len(b.EnforcementWrites) != 0 {
				return errors.New("拒绝安全命令不能产生定义或 workflow 写")
			}
			if a.AfterCredential != nil && a.Result.Code == CodeApplied {
				matched := false
				for _, x := range b.CredentialWrites {
					if reflect.DeepEqual(x, *a.AfterCredential) {
						matched = true
					}
				}
				if !matched {
					return errors.New("AfterCredential 必须对应同批 CredentialWrite")
				}
			}
			if a.AfterRole != nil && a.Result.Code == CodeApplied {
				matched := false
				for _, x := range b.RoleWrites {
					if reflect.DeepEqual(x, *a.AfterRole) {
						matched = true
					}
				}
				if !matched {
					return errors.New("AfterRole 必须对应同批 RoleWrite")
				}
			}
		} else if isServiceCommand(a.Kind) {
			if b.SecurityWrite != nil || len(b.CredentialWrites) > 0 || len(b.RoleWrites) > 0 || len(b.EpochWrites) > 0 || len(b.PolicyRolloutWrites) > 0 {
				return errors.New("service mutation 携带无关安全或策略写")
			}
			if a.Result.Code == CodeApplied {
				if a.AfterService == nil || len(b.ServiceWrites) != 1 || !reflect.DeepEqual(b.ServiceWrites[0], *a.AfterService) {
					return errors.New("AfterService 必须对应同批 ServiceWrite")
				}
			} else if len(b.ServiceWrites) > 0 {
				return errors.New("拒绝服务命令不能写入实例")
			}
			if a.Kind == CmdRegisterService && len(b.EnforcementWrites) > 0 {
				return errors.New("登记 service 不得推进旧 enforcement")
			}
			if len(b.EnforcementWrites) != len(a.AfterEnforcements) {
				return errors.New("service enforcement 写与 typed audit 数量不匹配")
			}
			for _, written := range b.EnforcementWrites {
				matched := false
				for _, summary := range a.AfterEnforcements {
					if reflect.DeepEqual(written, summary) {
						matched = true
						break
					}
				}
				if !matched {
					return errors.New("enforcement 更新缺少同批完整审计摘要")
				}
			}
		} else if isPolicyWorkflowCommand(a.Kind) {
			if b.SecurityWrite != nil || len(b.CredentialWrites) > 0 || len(b.RoleWrites) > 0 || len(b.EpochWrites) > 0 || len(b.EnforcementWrites) > 0 || len(b.ServiceWrites) > 0 {
				return errors.New("policy mutation 携带无关安全或服务写")
			}
			if a.Kind == CmdUpdateQueuePolicyRollout && a.Result.Code == CodeApplied {
				if a.AfterQueue == nil || len(b.QueueWrites) != 1 || !reflect.DeepEqual(b.QueueWrites[0], *a.AfterQueue) || a.AfterPolicyRollout == nil || len(b.PolicyRolloutWrites) != 1 || !reflect.DeepEqual(b.PolicyRolloutWrites[0], *a.AfterPolicyRollout) {
					return errors.New("Queue 更新与 rollout 必须原子对应审计")
				}
			}
			if a.Kind == CmdRecordPolicyObservation && a.Result.Code == CodeApplied {
				if a.AfterPolicyRollout == nil || len(b.PolicyRolloutWrites) != 1 || !reflect.DeepEqual(b.PolicyRolloutWrites[0], *a.AfterPolicyRollout) {
					return errors.New("策略观察必须对应同批 rollout 写")
				}
			}
		} else {
			return errors.New("新增 Meta 写没有对应 v3 command")
		}
	}
	if len(b.CreationWrites) != 0 {
		if len(b.CreationWrites) != 1 || len(b.AuditWrites) != 1 || b.AuditWrites[0].Kind != CmdBeginQueueCreation || b.AuditWrites[0].Result.Code != CodeApplied || b.AuditWrites[0].AfterCreation == nil || !reflect.DeepEqual(b.CreationWrites[0], *b.AuditWrites[0].AfterCreation) {
			return errors.New("CreationWrite 必须与同批成功 BeginQueueCreation 审计一一匹配")
		}
	}
	if len(b.ReadinessWrites) != 0 {
		if len(b.ReadinessWrites) != 1 || len(b.AuditWrites) != 1 || b.AuditWrites[0].Kind != CmdRecordReplicaReady || b.AuditWrites[0].Result.Code != CodeApplied || b.AuditWrites[0].AfterReadiness == nil || !reflect.DeepEqual(b.ReadinessWrites[0], *b.AuditWrites[0].AfterReadiness) {
			return errors.New("ReadinessWrite 必须与同批成功 RecordReplicaReady 审计一一匹配")
		}
	}
	if len(b.AuditWrites) != 0 && b.MetaWrite.AuditSequence != maxAuditSequence {
		return errors.New("MetaWrite AuditSequence 必须等于本批最后审计序号")
	}
	if len(b.AuditWrites) == 0 && len(b.ActionWrites) != 0 {
		return errors.New("ActionReceipt 必须与同批 AuditRecord 配对")
	}
	actions := make(map[ActionID]struct{}, len(b.ActionWrites))
	for _, receipt := range b.ActionWrites {
		if err := validateMetaText(string(receipt.ActionID), 1, 128); err != nil {
			return errors.New("ActionReceipt Action ID 无效: " + err.Error())
		}
		if receipt.AuditSequence == 0 || !validResultCode(receipt.FirstResult.Code) || receipt.FirstResult.ActionID != receipt.ActionID || receipt.FirstResult.AuditSequence != receipt.AuditSequence {
			return errors.New("ActionReceipt 首次结果身份或序号不一致")
		}
		if _, ok := actions[receipt.ActionID]; ok {
			return errors.New("mutation 中重复 ActionReceipt")
		}
		actions[receipt.ActionID] = struct{}{}
		audit, ok := auditsBySequence[receipt.AuditSequence]
		if !ok || audit.Context.ActionID != receipt.ActionID || audit.Fingerprint != receipt.Fingerprint || audit.Result != receipt.FirstResult {
			return errors.New("ActionReceipt 与同批 AuditRecord 不一致")
		}
	}
	conflictOnly := 0
	for _, audit := range b.AuditWrites {
		if _, ok := actions[audit.Context.ActionID]; !ok {
			if audit.Result.Code != CodeConflict {
				return errors.New("只有复用已有 action 的 CONFLICT 审计可以不写新 ActionReceipt")
			}
			conflictOnly++
		}
	}
	if len(b.ActionWrites)+conflictOnly != len(b.AuditWrites) {
		return errors.New("AuditRecord 与新 ActionReceipt 配对数量不一致")
	}
	if err := validateReplicaReplacementBatch(b); err != nil {
		return err
	}
	if err := validateCatalogBatch(b); err != nil {
		return err
	}
	if err := validateEnrollmentBatch(b); err != nil {
		return err
	}
	if b.MetaWrite.GenesisPosition == b.MetaWrite.AppliedPosition && b.MetaWrite.AuditSequence == 0 {
		if err := validateGenesisMutation(b); err != nil {
			return err
		}
	} else if b.InitialCatalogWrite != nil {
		return errors.New("InitialCatalog 只能由 Genesis 写入")
	}
	return nil
}

func validateGenesisMutation(b MutationBatch) error {
	if b.MetaWrite == nil {
		return errors.New("Genesis mutation 缺少 Meta")
	}
	if b.MetaWrite.AuditSequence != 0 || b.MetaWrite.GenesisPosition != b.MetaWrite.AppliedPosition {
		return errors.New("Genesis mutation 必须是首次无审计的位置")
	}
	if len(b.AuditWrites)+len(b.ActionWrites)+len(b.QueueWrites)+len(b.PartitionWrites)+len(b.NameWrites)+len(b.CreationWrites)+len(b.ReadinessWrites)+len(b.CredentialWrites)+len(b.RoleWrites)+len(b.EpochWrites)+len(b.ServiceWrites)+len(b.EnforcementWrites)+len(b.PolicyRolloutWrites)+len(b.ReplicaReplacementWrites)+len(b.EnrollmentIntentWrites)+len(b.EnrollmentExecutionWrites)+len(b.EnrollmentNodeIndexWrites) != 0 || b.SecurityWrite != nil {
		return errors.New("Genesis mutation 不得包含审计或无关业务写入")
	}
	wantUsed := map[UsedID]bool{{Kind: IDOwnerGroup, Value: string(b.MetaWrite.MetaGroupUID)}: true}
	if b.InitialCatalogWrite == nil {
		if b.CatalogFeatureWrite != nil || b.CatalogBootstrapWrite != nil || b.CatalogStateWrite != nil || len(b.CatalogAttributeWrites) != 0 || b.MetaWrite.InitialCatalogPresent || len(b.NodeWrites) != 0 || len(b.UsedIDWrites) != 1 || b.UsedIDWrites[0] != (UsedID{Kind: IDOwnerGroup, Value: string(b.MetaWrite.MetaGroupUID)}) {
			return errors.New("不含 InitialCatalog 的 Genesis 写入不匹配")
		}
		return nil
	}
	catalog := b.InitialCatalogWrite
	if !b.MetaWrite.InitialCatalogPresent || catalog.ClusterUID != b.MetaWrite.ClusterUID || catalog.MetaGroupUID != b.MetaWrite.MetaGroupUID {
		return errors.New("Genesis InitialCatalog 标志或 scope 不匹配")
	}
	digest, err := catalog.Digest()
	if err != nil || digest != b.MetaWrite.BootstrapDigest {
		return errors.New("Genesis InitialCatalog 与 BootstrapDigest 不匹配")
	}
	if len(b.NodeWrites) != len(catalog.Members) || len(b.UsedIDWrites) != len(catalog.Members)+1 {
		return errors.New("Genesis 必须逐成员写入 NodeRecord 和永久 Node UID")
	}
	for i, member := range catalog.Members {
		want := NodeRecord{UID: member.NodeUID, Revision: 1, Endpoints: EndpointSet{Raft: member.Endpoint}, Binding: CertificateBinding{SAN: member.SAN, Fingerprint: member.Fingerprint}, State: NodeJoining}
		if !reflect.DeepEqual(b.NodeWrites[i], want) {
			return errors.New("Genesis NodeRecord 必须与清单顺序及身份精确匹配")
		}
		wantUsed[UsedID{Kind: IDNode, Value: string(member.NodeUID)}] = true
	}
	got := make(map[UsedID]bool, len(b.UsedIDWrites))
	for _, id := range b.UsedIDWrites {
		if got[id] {
			return errors.New("Genesis 重复永久 ID")
		}
		got[id] = true
	}
	if !reflect.DeepEqual(got, wantUsed) {
		return errors.New("Genesis 永久 ID 写入必须与初始清单精确匹配")
	}
	// 从同一不可变输入独立推导当前目录，不接受部分初始化或额外属性。
	expected := b.Clone()
	expected.CatalogFeatureWrite, expected.CatalogBootstrapWrite, expected.CatalogStateWrite = nil, nil, nil
	expected.CatalogAttributeWrites = nil
	if err := genesisCatalogMutation(&expected); err != nil {
		return err
	}
	if !reflect.DeepEqual(b.CatalogFeatureWrite, expected.CatalogFeatureWrite) || !reflect.DeepEqual(b.CatalogBootstrapWrite, expected.CatalogBootstrapWrite) || !reflect.DeepEqual(b.CatalogStateWrite, expected.CatalogStateWrite) || !reflect.DeepEqual(b.CatalogAttributeWrites, expected.CatalogAttributeWrites) {
		return errors.New("Genesis 当前目录必须由初始清单完整确定并原子写入")
	}
	return nil
}

func validateCatalogBatch(b MutationBatch) error {
	if b.InitialCatalogWrite != nil && b.MetaWrite != nil && b.MetaWrite.GenesisPosition == b.MetaWrite.AppliedPosition && len(b.AuditWrites) == 0 {
		return validateGenesisMutation(b)
	}
	for _, audit := range b.AuditWrites {
		if audit.AfterCatalogState != nil && (b.CatalogStateWrite == nil || *audit.AfterCatalogState != *b.CatalogStateWrite) {
			return errors.New("目录状态写入与审计状态必须精确一致")
		}
		if (audit.Kind == CmdActivateNode || audit.Kind == CmdUpdateNodeEndpoints) && (b.CatalogStateWrite != nil || len(b.CatalogAttributeWrites) != 0 || audit.AfterCatalogState != nil) {
			return validateCatalogNodeBatch(b, audit)
		}
	}
	var audit *AuditRecord
	var enrollmentAudit *AuditRecord
	for i := range b.AuditWrites {
		if b.AuditWrites[i].Kind == CmdEnableControlCatalog {
			if audit != nil || len(b.AuditWrites) != 1 {
				return errors.New("目录启用必须是唯一审计")
			}
			audit = &b.AuditWrites[i]
		}
		if b.AuditWrites[i].Kind == CmdEnrollDataNode {
			if enrollmentAudit != nil || len(b.AuditWrites) != 1 {
				return errors.New("登记必须是唯一审计")
			}
			enrollmentAudit = &b.AuditWrites[i]
		}
	}
	if audit == nil {
		if enrollmentAudit != nil {
			if b.CatalogFeatureWrite != nil || b.CatalogBootstrapWrite != nil {
				return errors.New("登记不能覆盖目录 feature/bootstrap")
			}
			return nil
		}
		if b.CatalogFeatureWrite != nil || len(b.CatalogAttributeWrites) != 0 || b.CatalogBootstrapWrite != nil || b.CatalogStateWrite != nil {
			return errors.New("目录写入必须与目录启用审计同批")
		}
		return nil
	}
	if audit.Kind == CmdEnrollDataNode {
		if b.CatalogFeatureWrite != nil || b.CatalogBootstrapWrite != nil {
			return errors.New("登记不能覆盖目录 feature 或 bootstrap")
		}
		return nil
	}
	if audit.Kind != CmdEnableControlCatalog {
		if b.CatalogFeatureWrite != nil || b.CatalogBootstrapWrite != nil || b.CatalogStateWrite != nil || len(b.CatalogAttributeWrites) != 0 {
			return errors.New("非目录/登记命令不能写目录状态")
		}
		return nil
	}
	if len(b.NodeWrites)+len(b.QueueWrites)+len(b.PartitionWrites)+len(b.NameWrites)+len(b.CreationWrites)+len(b.ReadinessWrites)+len(b.CredentialWrites)+len(b.RoleWrites)+len(b.EpochWrites)+len(b.ServiceWrites)+len(b.EnforcementWrites)+len(b.PolicyRolloutWrites)+len(b.ReplicaReplacementWrites)+len(b.EnrollmentIntentWrites)+len(b.EnrollmentExecutionWrites)+len(b.EnrollmentNodeIndexWrites) != 0 || b.SecurityWrite != nil || len(b.UsedIDWrites) != 0 {
		return errors.New("目录启用 mutation 不能混写其他业务状态")
	}
	if audit.Result.Code != CodeApplied {
		if b.CatalogFeatureWrite != nil || len(b.CatalogAttributeWrites) != 0 || b.CatalogBootstrapWrite != nil || b.CatalogStateWrite != nil || audit.AfterCatalog != nil {
			return errors.New("拒绝目录启用不能写目录记录或摘要")
		}
		return nil
	}
	if b.CatalogFeatureWrite == nil || b.CatalogBootstrapWrite == nil || b.CatalogStateWrite == nil || audit.AfterCatalog == nil || b.CatalogFeatureWrite.Revision != 1 || b.CatalogFeatureWrite.EnableActionID != audit.Context.ActionID || b.CatalogFeatureWrite.CommitPosition != audit.Position || b.CatalogFeatureWrite.AttributesHash != audit.AfterCatalog.AttributesHash || uint32(len(b.CatalogAttributeWrites)) != audit.AfterCatalog.NodeCount || len(b.CatalogAttributeWrites) != int(audit.AfterCatalog.NodeCount) {
		return errors.New("目录 feature、属性和审计摘要未原子匹配")
	}
	digest, err := CatalogAttributesDigest(b.CatalogAttributeWrites)
	if err != nil || digest != b.CatalogFeatureWrite.AttributesHash {
		return errors.New("目录属性摘要不匹配或属性无效")
	}
	for _, attr := range b.CatalogAttributeWrites {
		if attr.NodeRevision == 0 {
			return errors.New("目录属性 revision 无效")
		}
	}
	if b.CatalogBootstrapWrite.Validate() != nil || !reflect.DeepEqual(b.CatalogBootstrapWrite.Attributes, b.CatalogAttributeWrites) {
		return errors.New("CatalogBootstrap 与启用属性不匹配")
	}
	if b.CatalogStateWrite.Validate() != nil || b.CatalogStateWrite.Revision != 1 || b.CatalogStateWrite.NodeCount != audit.AfterCatalog.NodeCount || b.CatalogStateWrite.ContentDigest == ([32]byte{}) || b.CatalogStateWrite.LastActionID != audit.Context.ActionID || b.CatalogStateWrite.CommitPosition != audit.Position || audit.AfterCatalogState == nil || *audit.AfterCatalogState != *b.CatalogStateWrite {
		return errors.New("初始 CatalogState 与目录启用审计不匹配")
	}
	return nil
}

func validateEnrollmentBatch(b MutationBatch) error {
	var audit *AuditRecord
	for i := range b.AuditWrites {
		if b.AuditWrites[i].Kind == CmdEnrollDataNode {
			if audit != nil || len(b.AuditWrites) != 1 {
				return errors.New("登记必须是唯一审计")
			}
			audit = &b.AuditWrites[i]
		}
	}
	if audit == nil {
		return validateEnrollmentProgressBatch(b)
	}
	if len(b.QueueWrites)+len(b.PartitionWrites)+len(b.NameWrites)+len(b.CreationWrites)+len(b.ReadinessWrites)+len(b.CredentialWrites)+len(b.RoleWrites)+len(b.EpochWrites)+len(b.ServiceWrites)+len(b.EnforcementWrites)+len(b.PolicyRolloutWrites)+len(b.ReplicaReplacementWrites) != 0 || b.SecurityWrite != nil || b.CatalogFeatureWrite != nil || b.CatalogBootstrapWrite != nil {
		return errors.New("登记 mutation 不能混写其他业务状态")
	}
	if audit.Result.Code != CodeApplied {
		if len(b.NodeWrites)+len(b.UsedIDWrites)+len(b.CatalogAttributeWrites)+len(b.EnrollmentIntentWrites)+len(b.EnrollmentExecutionWrites)+len(b.EnrollmentNodeIndexWrites) != 0 || b.CatalogStateWrite != nil || audit.AfterEnrollment != nil {
			return errors.New("拒绝登记不能写入节点、目录或操作记录")
		}
		return nil
	}
	if len(b.NodeWrites) != 1 || len(b.UsedIDWrites) != 1 || len(b.CatalogAttributeWrites) != 1 || len(b.EnrollmentIntentWrites) != 1 || len(b.EnrollmentExecutionWrites) != 1 || len(b.EnrollmentNodeIndexWrites) != 1 || b.CatalogStateWrite == nil {
		return errors.New("成功登记必须原子写入 Node、永久 UID、属性、intent、execution、索引和 CatalogState")
	}
	node, attr, intent, execution, index := b.NodeWrites[0], b.CatalogAttributeWrites[0], b.EnrollmentIntentWrites[0], b.EnrollmentExecutionWrites[0], b.EnrollmentNodeIndexWrites[0]
	if execution.Revision != 1 {
		return errors.New("首次登记只能创建ENROLLED进度")
	}
	if node.Validate() != nil || node.State != NodeJoining || node.Revision != 1 || attr.Validate() != nil || attr != (NodeAttributes{NodeUID: node.UID, NodeRevision: 1, Roles: NodeRoleData, FaultDomain: attr.FaultDomain}) || b.UsedIDWrites[0] != (UsedID{Kind: IDNode, Value: string(node.UID)}) || intent.Validate() != nil || intent.ClusterUID != b.MetaWrite.ClusterUID || intent.MetaGroupUID != b.MetaWrite.MetaGroupUID || intent.OperationID != audit.Context.ActionID || intent.NodeUID != node.UID || intent.CommitPosition != audit.Position || intent.RequestFingerprint != audit.Fingerprint || intent.BindingDigest != EnrollmentBindingDigest(node.Binding) || intent.Request != (EnrollDataNodeInput{NodeUID: node.UID, Endpoints: node.Endpoints, Binding: node.Binding, FaultDomain: attr.FaultDomain}) || execution.Validate() != nil || execution.OperationID != intent.OperationID || execution.CommitPosition != audit.Position || index.Validate() != nil || index.NodeUID != node.UID || index.OperationID != intent.OperationID {
		return errors.New("登记成功的 Node、属性、intent、execution 或 UID 索引不匹配")
	}
	state := b.CatalogStateWrite
	if state.Validate() != nil || state.Revision < 2 || state.NodeCount == 0 || state.LastActionID != audit.Context.ActionID || state.CommitPosition != audit.Position || audit.AfterEnrollment == nil || audit.AfterEnrollment.NodeUID != node.UID || audit.AfterEnrollment.NodeRevision != node.Revision || audit.AfterEnrollment.RequestFingerprint != audit.Fingerprint || audit.AfterEnrollment.BindingDigest != intent.BindingDigest || audit.Result.NodeUID != node.UID || audit.Result.Revision != node.Revision || audit.AfterCatalogState == nil || *audit.AfterCatalogState != *state {
		return errors.New("登记后的 CatalogState 或审计摘要无效")
	}
	return nil
}

func validateReplicaReplacementBatch(b MutationBatch) error {
	var replacementAudit *AuditRecord
	for i := range b.AuditWrites {
		if b.AuditWrites[i].Kind == CmdBeginReplicaReplacement {
			if replacementAudit != nil {
				return errors.New("单一成员替换 mutation 不能有多个 replacement Audit")
			}
			replacementAudit = &b.AuditWrites[i]
		}
	}
	if replacementAudit == nil && len(b.ReplicaReplacementWrites) == 0 {
		return nil
	}
	if replacementAudit == nil || len(b.AuditWrites) != 1 {
		return errors.New("ReplicaReplacementWrite 必须与唯一成员替换 Audit 原子配对")
	}
	if len(b.NodeWrites)+len(b.QueueWrites)+len(b.PartitionWrites)+len(b.NameWrites)+len(b.CreationWrites)+len(b.ReadinessWrites)+len(b.CredentialWrites)+len(b.RoleWrites)+len(b.EpochWrites)+len(b.ServiceWrites)+len(b.EnforcementWrites)+len(b.PolicyRolloutWrites) != 0 || b.SecurityWrite != nil {
		return errors.New("成员替换 mutation 不能混写其他 Meta 业务状态")
	}
	audit := replacementAudit
	if audit.Result.Code == CodeApplied {
		if len(b.ReplicaReplacementWrites) != 1 || len(b.UsedIDWrites) != 1 || len(b.ActionWrites) != 1 || audit.AfterReplicaReplacement == nil || !reflect.DeepEqual(b.ReplicaReplacementWrites[0], *audit.AfterReplicaReplacement) {
			return errors.New("成功成员替换必须配对唯一 record、ID、audit 和 action")
		}
		wantID := UsedID{Kind: IDReplica, Value: replicaIDText(b.ReplicaReplacementWrites[0].TargetReplicaID)}
		if b.UsedIDWrites[0] != wantID {
			return errors.New("成员替换 target ReplicaID 必须是唯一永久 ID 写")
		}
		return nil
	}
	if len(b.ReplicaReplacementWrites) != 0 || len(b.UsedIDWrites) != 0 || audit.AfterReplicaReplacement != nil {
		return errors.New("成员替换拒绝不得写记录或永久 ID")
	}
	if audit.Result.Code == CodeConflict && audit.ActionConflict != nil {
		if len(b.ActionWrites) != 0 {
			return errors.New("ActionConflict 不得覆盖首次 ActionReceipt")
		}
		return nil
	}
	if len(b.ActionWrites) != 1 {
		return errors.New("成员替换业务拒绝必须写首次 ActionReceipt")
	}
	return nil
}

// Clone 深复制 mutation 中的所有 slice、对象和审计摘要。
func (b MutationBatch) Clone() MutationBatch {
	clone := b
	if b.ServiceRetirement != nil {
		w := *b.ServiceRetirement
		w.Evidence = w.Evidence.Clone()
		clone.ServiceRetirement = &w
	}
	if b.ReplacementExecution != nil {
		e := b.ReplacementExecution.Clone()
		clone.ReplacementExecution = &e
	}
	if b.ServiceLifecycle != nil {
		w := b.ServiceLifecycle.Clone()
		clone.ServiceLifecycle = &w
	}
	if b.ServiceSessionWrites != nil {
		clone.ServiceSessionWrites = append([]ServiceSessionRecord(nil), b.ServiceSessionWrites...)
	}
	if b.MetaWrite != nil {
		meta := *b.MetaWrite
		clone.MetaWrite = &meta
	}
	if b.InitialCatalogWrite != nil {
		v := b.InitialCatalogWrite.Clone()
		clone.InitialCatalogWrite = &v
	}
	if b.NodeWrites != nil {
		clone.NodeWrites = make([]NodeRecord, len(b.NodeWrites))
		for i := range b.NodeWrites {
			clone.NodeWrites[i] = b.NodeWrites[i].Clone()
		}
	}
	if b.QueueWrites != nil {
		clone.QueueWrites = make([]QueueDefinition, len(b.QueueWrites))
		for i := range b.QueueWrites {
			clone.QueueWrites[i] = b.QueueWrites[i].Clone()
		}
	}
	if b.PartitionWrites != nil {
		clone.PartitionWrites = make([]PartitionDefinition, len(b.PartitionWrites))
		for i := range b.PartitionWrites {
			clone.PartitionWrites[i] = b.PartitionWrites[i].Clone()
		}
	}
	if b.NameWrites != nil {
		clone.NameWrites = append([]NameMapping(nil), b.NameWrites...)
	}
	if b.UsedIDWrites != nil {
		clone.UsedIDWrites = append([]UsedID(nil), b.UsedIDWrites...)
	}
	if b.AuditWrites != nil {
		clone.AuditWrites = make([]AuditRecord, len(b.AuditWrites))
		for i := range b.AuditWrites {
			clone.AuditWrites[i] = b.AuditWrites[i].Clone()
		}
	}
	if b.ActionWrites != nil {
		clone.ActionWrites = append([]ActionReceipt(nil), b.ActionWrites...)
	}
	if b.CreationWrites != nil {
		clone.CreationWrites = append([]CreationRecord(nil), b.CreationWrites...)
	}
	if b.ReadinessWrites != nil {
		clone.ReadinessWrites = make([]ReplicaReadiness, len(b.ReadinessWrites))
		for i := range b.ReadinessWrites {
			clone.ReadinessWrites[i] = b.ReadinessWrites[i].Clone()
		}
	}
	if b.SecurityWrite != nil {
		v := *b.SecurityWrite
		clone.SecurityWrite = &v
	}
	if b.CredentialWrites != nil {
		clone.CredentialWrites = make([]CredentialRecord, len(b.CredentialWrites))
		for i := range b.CredentialWrites {
			clone.CredentialWrites[i] = b.CredentialWrites[i].Clone()
		}
	}
	if b.RoleWrites != nil {
		clone.RoleWrites = make([]RoleRecord, len(b.RoleWrites))
		for i := range b.RoleWrites {
			clone.RoleWrites[i] = b.RoleWrites[i].Clone()
		}
	}
	clone.EpochWrites = append([]EpochRecord(nil), b.EpochWrites...)
	if b.ServiceWrites != nil {
		clone.ServiceWrites = make([]ServiceInstanceRecord, len(b.ServiceWrites))
		for i := range b.ServiceWrites {
			clone.ServiceWrites[i] = b.ServiceWrites[i].Clone()
		}
	}
	if b.EnforcementWrites != nil {
		clone.EnforcementWrites = make([]EnforcementRecord, len(b.EnforcementWrites))
		for i := range b.EnforcementWrites {
			clone.EnforcementWrites[i] = b.EnforcementWrites[i].Clone()
		}
	}
	if b.PolicyRolloutWrites != nil {
		clone.PolicyRolloutWrites = make([]PolicyRolloutRecord, len(b.PolicyRolloutWrites))
		for i := range b.PolicyRolloutWrites {
			clone.PolicyRolloutWrites[i] = b.PolicyRolloutWrites[i].Clone()
		}
	}
	if b.ReplicaReplacementWrites != nil {
		clone.ReplicaReplacementWrites = make([]ReplicaReplacementRecord, len(b.ReplicaReplacementWrites))
		for i := range b.ReplicaReplacementWrites {
			clone.ReplicaReplacementWrites[i] = b.ReplicaReplacementWrites[i].Clone()
		}
	}
	if b.CatalogFeatureWrite != nil {
		v := *b.CatalogFeatureWrite
		clone.CatalogFeatureWrite = &v
	}
	if b.CatalogAttributeWrites != nil {
		clone.CatalogAttributeWrites = append([]NodeAttributes(nil), b.CatalogAttributeWrites...)
	}
	if b.CatalogBootstrapWrite != nil {
		v := b.CatalogBootstrapWrite.Clone()
		clone.CatalogBootstrapWrite = &v
	}
	if b.CatalogStateWrite != nil {
		v := *b.CatalogStateWrite
		clone.CatalogStateWrite = &v
	}
	clone.EnrollmentIntentWrites = append([]EnrollmentIntent(nil), b.EnrollmentIntentWrites...)
	clone.EnrollmentExecutionWrites = append([]EnrollmentExecution(nil), b.EnrollmentExecutionWrites...)
	clone.EnrollmentNodeIndexWrites = append([]EnrollmentNodeIndex(nil), b.EnrollmentNodeIndexWrites...)
	return clone
}

// Empty 检查 mutation 是否没有任何写入。
func (b MutationBatch) Empty() bool {
	if b.ReplacementExecution != nil || b.ServiceRetirement != nil {
		return false
	}
	return b.ServiceLifecycle == nil && len(b.ServiceSessionWrites) == 0 && b.MetaWrite == nil && len(b.NodeWrites) == 0 && len(b.QueueWrites) == 0 &&
		len(b.PartitionWrites) == 0 && len(b.NameWrites) == 0 && len(b.UsedIDWrites) == 0 &&
		len(b.AuditWrites) == 0 && len(b.ActionWrites) == 0 && len(b.CreationWrites) == 0 && len(b.ReadinessWrites) == 0 && b.SecurityWrite == nil && len(b.CredentialWrites) == 0 && len(b.RoleWrites) == 0 && len(b.EpochWrites) == 0 && len(b.ServiceWrites) == 0 && len(b.EnforcementWrites) == 0 && len(b.PolicyRolloutWrites) == 0 && len(b.ReplicaReplacementWrites) == 0 && b.CatalogFeatureWrite == nil && len(b.CatalogAttributeWrites) == 0 && b.CatalogBootstrapWrite == nil && b.CatalogStateWrite == nil && b.InitialCatalogWrite == nil && len(b.EnrollmentIntentWrites) == 0 && len(b.EnrollmentExecutionWrites) == 0 && len(b.EnrollmentNodeIndexWrites) == 0
}

// validateServiceSessionAudit 只允许新接管命令自身的精确审计摘要。
func validateServiceSessionAudit(a AuditRecord) error {
	if (a.Result.Code == CodeApplied) != (a.ServiceLifecycleDigest != ([32]byte{})) {
		return errors.New("会话审计缺原子账本摘要或拒绝含写摘要")
	}
	if a.Sequence == 0 || a.Position.Index == 0 || a.Position.Ordinal != 0 || a.Context.Validate() != nil || a.ServiceSessionRequest == nil || !validResultCode(a.Result.Code) || a.Result.Code == CodeAlreadyApplied || a.Result.ActionID != a.Context.ActionID || a.Result.AuditSequence != a.Sequence || a.Result.AppliedPosition != a.Position || a.Result.QueueUID != "" {
		return errors.New("会话审计基本链无效")
	}
	allowed := AuditRecord{ServiceLifecycleDigest: a.ServiceLifecycleDigest, Sequence: a.Sequence, Position: a.Position, Context: a.Context, Kind: a.Kind, Fingerprint: a.Fingerprint, Result: a.Result, BeforeServiceSession: a.BeforeServiceSession, AfterServiceSession: a.AfterServiceSession, ServiceSessionRequest: a.ServiceSessionRequest, ActionConflict: a.ActionConflict}
	if !reflect.DeepEqual(a, allowed) {
		return errors.New("会话审计混入其他业务摘要")
	}
	if a.BeforeServiceSession != nil && (a.BeforeServiceSession.Validate() != nil || a.BeforeServiceSession.NodeUID != a.ServiceSessionRequest.NodeUID || a.BeforeServiceSession.ClaimPosition.Compare(a.Position) >= 0) {
		return errors.New("会话Before损坏")
	}
	if a.ActionConflict != nil {
		if a.Result.Code != CodeConflict || a.Result.NodeUID != "" || a.Result.Revision != 0 || a.BeforeServiceSession != nil || a.AfterServiceSession != nil || a.ActionConflict.OriginalFingerprint == a.ActionConflict.AttemptedFingerprint || a.ActionConflict.ActionID != a.Context.ActionID || a.ActionConflict.OriginalFingerprint == ([32]byte{}) || a.ActionConflict.AttemptedFingerprint != a.Fingerprint {
			return errors.New("会话动作冲突审计无效")
		}
		return nil
	}
	if a.Result.NodeUID != a.ServiceSessionRequest.NodeUID {
		return errors.New("会话结果节点不匹配")
	}
	if a.Result.Code != CodeApplied {
		if a.AfterServiceSession != nil {
			return errors.New("拒绝接管不能产生After")
		}
		if a.BeforeServiceSession == nil && a.Result.Revision != 0 || a.BeforeServiceSession != nil && a.Result.Revision != a.BeforeServiceSession.Epoch {
			return errors.New("拒绝接管代次不匹配")
		}
		return nil
	}
	r := a.AfterServiceSession
	if r == nil || r.Validate() != nil || r.NodeUID != a.Result.NodeUID || r.Epoch != a.Result.Revision || r.ClaimActionID != a.Context.ActionID || r.ClaimPosition != a.Position {
		return errors.New("成功会话声明与审计不匹配")
	}
	in := a.ServiceSessionRequest
	if in.NodeUID != r.NodeUID || in.Start.Identity != (ServiceBootIdentity{NodeUID: r.Instance.NodeUID, BootID: r.Instance.BootID}) || in.Start.PublicKey != r.PublicKey {
		return errors.New("成功会话与原输入不匹配")
	}
	if a.BeforeServiceSession == nil {
		if r.Epoch != 1 || in.ExpectedEpoch != 0 {
			return errors.New("首次会话代次不匹配")
		}
	} else {
		p := a.BeforeServiceSession
		if p.ClusterUID != r.ClusterUID || p.NodeUID != r.NodeUID || p.Epoch == ^uint64(0) || r.Epoch != p.Epoch+1 || r.RetiredEpoch != p.Epoch || r.RetiredInstance != p.Instance || in.ExpectedEpoch != p.Epoch || in.ExpectedBootID != p.Instance.BootID {
			return errors.New("会话接管CAS或退役链不匹配")
		}
	}
	return nil
}
func validateServiceSessionMutation(b MutationBatch) error {
	if b.MetaWrite == nil || b.MetaWrite.Validate() != nil || len(b.AuditWrites) != 1 {
		return errors.New("会话mutation缺少原子Meta/审计/动作")
	}
	a := b.AuditWrites[0]
	if a.Kind != CmdBeginServiceTakeover || validateServiceSessionAudit(a) != nil || b.MetaWrite.AppliedPosition != a.Position || b.MetaWrite.AuditSequence != a.Sequence {
		return errors.New("会话mutation审计链无效")
	}
	other := b
	other.MetaWrite = nil
	other.AuditWrites = nil
	other.ActionWrites = nil
	other.ServiceSessionWrites = nil
	other.ServiceLifecycle = nil
	if len(b.EnforcementWrites) != 0 {
		if a.Result.Code != CodeApplied || b.ServiceLifecycle == nil || b.ServiceLifecycle.Retirement == nil || len(b.ServiceLifecycle.Retirement.Targets) != 0 {
			return errors.New("接管的enforcement完成必须来自原始空闭包")
		}
		r := b.ServiceLifecycle.Retirement
		if err := validateRetirementEnforcementWrites(b.EnforcementWrites, r.Subject.Instance, r.Digest, r.Successor.Position); err != nil {
			return err
		}
		other.EnforcementWrites = nil
	}
	if !other.Empty() {
		return errors.New("会话mutation混入其他写族")
	}
	cmd := Command{Kind: a.Kind, ClusterUID: b.MetaWrite.ClusterUID, MetaGroupUID: b.MetaWrite.MetaGroupUID, Admin: &a.Context, BeginServiceTakeover: a.ServiceSessionRequest}
	if a.ServiceSessionRequest.Validate(b.MetaWrite.ClusterUID, b.MetaWrite.MetaGroupUID, a.Context) != nil {
		return errors.New("会话原始启动证明无效")
	}
	fp, e := AdminFingerprint(cmd)
	if e != nil || fp != a.Fingerprint {
		return errors.New("会话原命令摘要无效")
	}
	if a.BeforeServiceSession != nil && a.BeforeServiceSession.ClusterUID != b.MetaWrite.ClusterUID {
		return errors.New("会话Before属于其他集群")
	}
	if a.ActionConflict != nil {
		if len(b.ServiceSessionWrites) != 0 || len(b.ActionWrites) != 0 {
			return errors.New("动作冲突不能改会话或首次回执")
		}
		return nil
	}
	if len(b.ActionWrites) != 1 {
		return errors.New("会话缺少首次回执")
	}
	if b.ActionWrites[0] != (ActionReceipt{ActionID: a.Context.ActionID, Fingerprint: a.Fingerprint, AuditSequence: a.Sequence, FirstResult: a.Result}) {
		return errors.New("会话首次结果不匹配")
	}
	if a.Result.Code == CodeApplied {
		if len(b.ServiceSessionWrites) != 1 || a.AfterServiceSession == nil || b.ServiceSessionWrites[0] != *a.AfterServiceSession || b.ServiceSessionWrites[0].ClusterUID != b.MetaWrite.ClusterUID {
			return errors.New("会话写与After不匹配")
		}
	} else if len(b.ServiceSessionWrites) != 0 {
		return errors.New("拒绝接管不能写会话")
	}
	return nil
}

func validateRetirementEnforcementWrites(records []EnforcementRecord, instance ServiceInstanceID, digest [32]byte, at queue.Position) error {
	if len(records) > maxPendingEnforcements || len(records) != 0 && at.Index == 0 {
		return errors.New("退休enforcement候选超限或缺少最终位置")
	}
	want := ServiceRetirementCompletion{Digest: digest, Position: at}
	for i, r := range records {
		if r.Validate() != nil || r.CommitPosition.Compare(at) >= 0 || i > 0 && records[i-1].ActionID >= r.ActionID {
			return errors.New("退休enforcement候选顺序或原始范围无效")
		}
		match := false
		for _, target := range r.Targets {
			if target.Instance == instance && target.Fenced != nil && *target.Fenced == want {
				match = true
				break
			}
		}
		if !match {
			return errors.New("enforcement未关联本次准确退休完成")
		}
	}
	return nil
}
