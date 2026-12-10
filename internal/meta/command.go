package meta

import (
	"errors"
	"unicode/utf8"

	"github.com/dong123444/RivetMQ/internal/queue"
)

type CommandKind string

const (
	CmdRecordServiceTarget      CommandKind = "RECORD_SERVICE_TARGET"
	CmdGrantServiceData         CommandKind = "GRANT_SERVICE_DATA"
	CmdGenesis                  CommandKind = "META_GENESIS"
	CmdRegisterNode             CommandKind = "REGISTER_NODE"
	CmdUpdateNodeEndpoints      CommandKind = "UPDATE_NODE_ENDPOINTS"
	CmdCreateQueue              CommandKind = "CREATE_QUEUE"
	CmdUpdateQueuePolicy        CommandKind = "UPDATE_QUEUE_POLICY"
	CmdActivateNode             CommandKind = "ACTIVATE_NODE"
	CmdBeginQueueCreation       CommandKind = "BEGIN_QUEUE_CREATION"
	CmdRecordReplicaReady       CommandKind = "RECORD_REPLICA_READY"
	CmdActivateQueueCreation    CommandKind = "ACTIVATE_QUEUE_CREATION"
	CmdBootstrapSecurity        CommandKind = "BOOTSTRAP_SECURITY"
	CmdCreateCredential         CommandKind = "CREATE_CREDENTIAL"
	CmdRevokeCredential         CommandKind = "REVOKE_CREDENTIAL"
	CmdReplaceCredentialRoles   CommandKind = "REPLACE_CREDENTIAL_ROLES"
	CmdUpsertRole               CommandKind = "UPSERT_ROLE"
	CmdBeginServiceTakeover     CommandKind = "BEGIN_SERVICE_TAKEOVER"
	CmdRegisterService          CommandKind = "REGISTER_SERVICE"
	CmdRecordServiceInstall     CommandKind = "RECORD_SERVICE_INSTALL"
	CmdRecordServiceStop        CommandKind = "RECORD_SERVICE_STOP"
	CmdUpdateQueuePolicyRollout CommandKind = "UPDATE_QUEUE_POLICY_ROLLOUT"
	CmdRecordPolicyObservation  CommandKind = "RECORD_POLICY_OBSERVATION"
	CmdBeginReplicaReplacement  CommandKind = "BEGIN_REPLICA_REPLACEMENT"
	CmdEnableControlCatalog     CommandKind = "ENABLE_CONTROL_CATALOG"
	CmdEnrollDataNode           CommandKind = "ENROLL_DATA_NODE"
)

type AdminContext struct {
	ActionID         ActionID
	Principal        string
	Reason           string
	RequestID        string
	Source           string
	ObservedWallTime string
}

type GenesisInput struct {
	FormatVersion   uint16
	BootstrapDigest [32]byte        `json:",omitzero"`
	InitialCatalog  *InitialCatalog `json:",omitempty"`
}
type RegisterNodeInput struct{ Node NodeRecord }
type UpdateNodeEndpointsInput struct {
	NodeUID          NodeUID
	ExpectedRevision uint64
	Endpoints        EndpointSet
	Binding          CertificateBinding
}
type CreateQueueInput struct {
	Definition QueueDefinition
	Partitions []PartitionDefinition
}
type UpdateQueuePolicyInput struct {
	QueueUID         queue.QueueUID
	ExpectedRevision uint64
	Policy           queue.TaskPolicySnapshot
}

type EnableControlCatalogInput struct {
	ExpectedFeatureRevision uint64
	Attributes              []NodeAttributes
}

type Command struct {
	RecordServiceRetirement   *ServiceRetirementEvidence
	AdvanceReplicaReplacement *AdvanceReplicaReplacementInput
	ExecutionOrigin           *ExecutionOrigin
	RecordServiceTarget       *RecordServiceTargetInput
	GrantServiceData          *GrantServiceDataInput
	BeginServiceTakeover      *BeginServiceTakeoverInput
	Kind                      CommandKind
	ClusterUID                ClusterUID
	MetaGroupUID              MetaGroupUID
	Admin                     *AdminContext
	Genesis                   *GenesisInput
	RegisterNode              *RegisterNodeInput
	UpdateNodeEndpoints       *UpdateNodeEndpointsInput
	CreateQueue               *CreateQueueInput
	UpdateQueuePolicy         *UpdateQueuePolicyInput
	ActivateNode              *ActivateNodeInput
	BeginQueueCreation        *BeginQueueCreationInput
	RecordReplicaReady        *RecordReplicaReadyInput
	ActivateQueueCreation     *ActivateQueueCreationInput
	BootstrapSecurity         *BootstrapSecurityInput
	CreateCredential          *CreateCredentialInput
	RevokeCredential          *RevokeCredentialInput
	ReplaceCredentialRoles    *ReplaceCredentialRolesInput
	UpsertRole                *UpsertRoleInput
	RegisterService           *RegisterServiceInput
	RecordServiceInstall      *RecordServiceInstallInput
	RecordServiceStop         *RecordServiceStopInput
	UpdateQueuePolicyRollout  *UpdateQueuePolicyRolloutInput
	RecordPolicyObservation   *RecordPolicyObservationInput
	BeginReplicaReplacement   *BeginReplicaReplacementInput
	EnableControlCatalog      *EnableControlCatalogInput
	EnrollDataNode            *EnrollDataNodeInput
}

// Validate 校验管理员审计上下文。后三个字段只作展示，不用于裁决。
func (a AdminContext) Validate() error {
	if err := validateMetaText(string(a.ActionID), 1, 128); err != nil {
		return errors.New("Action ID 无效: " + err.Error())
	}
	if err := validateMetaText(a.Principal, 1, 256); err != nil {
		return errors.New("管理员 principal 无效: " + err.Error())
	}
	if err := validateMetaText(a.Reason, 1, 1024); err != nil {
		return errors.New("审计 reason 无效: " + err.Error())
	}
	for _, field := range []struct {
		name, value string
		max         int
	}{
		{"request ID", a.RequestID, 128}, {"source", a.Source, 256}, {"observed wall time", a.ObservedWallTime, 128},
	} {
		if !utf8.ValidString(field.value) || len(field.value) > field.max {
			return errors.New(field.name + " 必须是范围内的 UTF-8 文本")
		}
	}
	return nil
}

// Validate 校验作用域、单一载荷及载荷内部的静态约束。
func (c Command) Validate() error {
	if err := validateMetaText(string(c.ClusterUID), 1, 128); err != nil {
		return errors.New("Cluster UID 无效: " + err.Error())
	}
	if err := validateMetaText(string(c.MetaGroupUID), 1, 128); err != nil {
		return errors.New("MetaGroup UID 无效: " + err.Error())
	}
	payloadCount := 0
	if c.RecordServiceRetirement != nil {
		payloadCount++
	}
	if c.AdvanceReplicaReplacement != nil {
		payloadCount++
	}
	if c.RecordServiceTarget != nil {
		payloadCount++
	}
	if c.GrantServiceData != nil {
		payloadCount++
	}
	if c.BeginServiceTakeover != nil {
		payloadCount++
	}
	if c.Genesis != nil {
		payloadCount++
	}
	if c.RegisterNode != nil {
		payloadCount++
	}
	if c.UpdateNodeEndpoints != nil {
		payloadCount++
	}
	if c.CreateQueue != nil {
		payloadCount++
	}
	if c.UpdateQueuePolicy != nil {
		payloadCount++
	}
	if c.ActivateNode != nil {
		payloadCount++
	}
	if c.BeginQueueCreation != nil {
		payloadCount++
	}
	if c.RecordReplicaReady != nil {
		payloadCount++
	}
	if c.ActivateQueueCreation != nil {
		payloadCount++
	}
	if c.BootstrapSecurity != nil {
		payloadCount++
	}
	if c.CreateCredential != nil {
		payloadCount++
	}
	if c.RevokeCredential != nil {
		payloadCount++
	}
	if c.ReplaceCredentialRoles != nil {
		payloadCount++
	}
	if c.UpsertRole != nil {
		payloadCount++
	}
	if c.RegisterService != nil {
		payloadCount++
	}
	if c.RecordServiceInstall != nil {
		payloadCount++
	}
	if c.RecordServiceStop != nil {
		payloadCount++
	}
	if c.UpdateQueuePolicyRollout != nil {
		payloadCount++
	}
	if c.RecordPolicyObservation != nil {
		payloadCount++
	}
	if c.BeginReplicaReplacement != nil {
		payloadCount++
	}
	if c.EnableControlCatalog != nil {
		payloadCount++
	}
	if c.EnrollDataNode != nil {
		payloadCount++
	}
	if payloadCount != 1 {
		return errors.New("Meta 命令必须恰有一个载荷")
	}
	switch c.Kind {
	case CmdRecordServiceRetirement:
		if c.Admin != nil || c.ExecutionOrigin != nil || c.RecordServiceRetirement == nil || c.RecordServiceRetirement.Control.Subject.ClusterUID != c.ClusterUID || c.RecordServiceRetirement.Control.Subject.MetaGroupUID != c.MetaGroupUID {
			return errors.New("退休记录只接受同域的内部签名证据")
		}
		return c.RecordServiceRetirement.Verify()
	case CmdAdvanceReplicaReplacement:
		if c.Admin != nil || c.ExecutionOrigin != nil || c.AdvanceReplicaReplacement == nil {
			return errors.New("副本推进只接受内部签名证据")
		}
		return c.AdvanceReplicaReplacement.validate(c.ClusterUID, c.MetaGroupUID)
	case CmdRecordServiceTarget:
		if c.RecordServiceTarget == nil || c.Admin == nil || c.Admin.Validate() != nil || c.RecordServiceTarget.Coordinator.ClusterUID != c.ClusterUID || c.RecordServiceTarget.Coordinator.MetaGroupUID != c.MetaGroupUID {
			return errors.New("目标观察缺少完整原请求或scope不符")
		}
		return c.RecordServiceTarget.Validate()
	case CmdGrantServiceData:
		if c.GrantServiceData == nil || c.Admin == nil {
			return errors.New("数据授权必须携带原请求与完整Admin")
		}
		if c.GrantServiceData.Claim.ClusterUID != c.ClusterUID || c.GrantServiceData.Claim.MetaGroupUID != c.MetaGroupUID {
			return errors.New("数据授权原请求与命令scope不一致")
		}
		return c.GrantServiceData.Validate(*c.Admin)
	case CmdGenesis:
		if c.Genesis == nil || c.Admin != nil {
			return errors.New("Genesis 必须单独携带 Genesis 载荷且不能带管理员上下文")
		}
		if c.Genesis.FormatVersion != 1 {
			return errors.New("Genesis 格式版本必须为 1")
		}
		if c.Genesis.InitialCatalog != nil {
			catalog := c.Genesis.InitialCatalog
			if err := catalog.Validate(); err != nil {
				return err
			}
			if catalog.ClusterUID != c.ClusterUID || catalog.MetaGroupUID != c.MetaGroupUID {
				return errors.New("Genesis InitialCatalog scope 不匹配")
			}
			digest, err := catalog.Digest()
			if err != nil || digest != c.Genesis.BootstrapDigest {
				return errors.New("Genesis InitialCatalog 摘要与 BootstrapDigest 不匹配")
			}
		}
		return nil
	case CmdRegisterNode:
		if c.RegisterNode == nil || c.Admin == nil {
			return errors.New("节点登记必须恰有登记载荷和管理员上下文")
		}
		if err := c.Admin.Validate(); err != nil {
			return err
		}
		n := c.RegisterNode.Node
		if err := n.Validate(); err != nil {
			return err
		}
		if n.Revision != 1 || n.State != NodeJoining {
			return errors.New("新登记节点必须为 revision 1 且处于 JOINING")
		}
		return nil
	case CmdUpdateNodeEndpoints:
		if c.UpdateNodeEndpoints == nil || c.Admin == nil {
			return errors.New("节点端点更新必须恰有更新载荷和管理员上下文")
		}
		if err := c.Admin.Validate(); err != nil {
			return err
		}
		in := c.UpdateNodeEndpoints
		if err := validateMetaText(string(in.NodeUID), 1, 128); err != nil {
			return errors.New("Node UID 无效: " + err.Error())
		}
		if in.ExpectedRevision == 0 {
			return errors.New("ExpectedRevision 必须大于零")
		}
		if err := in.Endpoints.Validate(); err != nil {
			return err
		}
		return in.Binding.Validate()
	case CmdCreateQueue:
		if c.CreateQueue == nil || c.Admin == nil {
			return errors.New("队列创建必须恰有创建载荷和管理员上下文")
		}
		if err := c.Admin.Validate(); err != nil {
			return err
		}
		in := c.CreateQueue
		if err := in.Definition.Validate(); err != nil {
			return err
		}
		if in.Definition.Revision != 1 || in.Definition.Policy.PolicyVersion != 1 || in.Definition.LifecycleEpoch != 1 || in.Definition.Mode != queue.ModeCreating {
			return errors.New("新队列必须为 revision、策略版本和 lifecycle 1 且处于 CREATING")
		}
		if len(in.Partitions) != len(in.Definition.Partitions) {
			return errors.New("创建载荷必须包含队列的全部分区")
		}
		owners := make(map[queue.OwnerGroupUID]struct{}, len(in.Partitions))
		replicaIDs := make(map[uint64]struct{})
		for i, p := range in.Partitions {
			if err := p.ValidateFor(in.Definition); err != nil {
				return err
			}
			if p.UID != in.Definition.Partitions[i] {
				return errors.New("创建分区必须与队列 UID 列表同序")
			}
			if p.PlacementEpoch != 1 || p.State != PartitionCreating {
				return errors.New("新分区必须 placement epoch 1 且处于 CREATING")
			}
			if _, ok := owners[p.OwnerGroupUID]; ok {
				return errors.New("同一命令不能重复使用 OwnerGroup UID")
			}
			owners[p.OwnerGroupUID] = struct{}{}
			for _, replica := range p.Replicas {
				if _, ok := replicaIDs[replica.ReplicaID]; ok {
					return errors.New("同一命令不能重复使用 Replica ID")
				}
				replicaIDs[replica.ReplicaID] = struct{}{}
			}
		}
		return nil
	case CmdUpdateQueuePolicy:
		if c.UpdateQueuePolicy == nil || c.Admin == nil {
			return errors.New("策略更新必须恰有更新载荷和管理员上下文")
		}
		if err := c.Admin.Validate(); err != nil {
			return err
		}
		in := c.UpdateQueuePolicy
		if err := validateMetaText(string(in.QueueUID), 1, 128); err != nil {
			return errors.New("Queue UID 无效: " + err.Error())
		}
		if in.ExpectedRevision == 0 {
			return errors.New("ExpectedRevision 必须大于零")
		}
		return in.Policy.Validate()
	case CmdActivateNode:
		if c.ActivateNode == nil || c.Admin == nil {
			return errors.New("节点激活必须恰有载荷和管理员上下文")
		}
		if err := c.Admin.Validate(); err != nil {
			return err
		}
		if err := validateMetaText(string(c.ActivateNode.NodeUID), 1, 128); err != nil {
			return err
		}
		if c.ActivateNode.ExpectedRevision == 0 {
			return errors.New("ExpectedRevision 必须大于零")
		}
		if c.ActivateNode.Receipt.NodeUID != c.ActivateNode.NodeUID || c.ActivateNode.Receipt.Revision != c.ActivateNode.ExpectedRevision {
			return errors.New("初始化回执身份或 revision 与输入不匹配")
		}
		return c.ActivateNode.Receipt.Validate()
	case CmdBeginQueueCreation:
		if c.BeginQueueCreation == nil || c.Admin == nil {
			return errors.New("创建尝试开始必须恰有载荷和管理员上下文")
		}
		if err := c.Admin.Validate(); err != nil {
			return err
		}
		if err := validateMetaText(string(c.BeginQueueCreation.QueueUID), 1, 128); err != nil {
			return err
		}
		if c.BeginQueueCreation.ExpectedRevision == 0 || c.BeginQueueCreation.AttemptID == (AttemptID{}) || c.BeginQueueCreation.PlanDigest == ([32]byte{}) {
			return errors.New("创建尝试输入字段无效")
		}
		return nil
	case CmdRecordReplicaReady:
		if c.RecordReplicaReady == nil || c.Admin == nil {
			return errors.New("副本回执登记必须恰有载荷和管理员上下文")
		}
		if err := c.Admin.Validate(); err != nil {
			return err
		}
		return c.RecordReplicaReady.Receipt.Validate()
	case CmdActivateQueueCreation:
		if c.ActivateQueueCreation == nil || c.Admin == nil {
			return errors.New("队列创建激活必须恰有载荷和管理员上下文")
		}
		if err := c.Admin.Validate(); err != nil {
			return err
		}
		in := c.ActivateQueueCreation
		if err := validateMetaText(string(in.QueueUID), 1, 128); err != nil {
			return err
		}
		if in.AttemptID == (AttemptID{}) || in.ExpectedRevision == 0 || in.ReceiptDigest == ([32]byte{}) {
			return errors.New("队列创建激活输入字段无效")
		}
		return nil
	case CmdBootstrapSecurity, CmdCreateCredential, CmdRevokeCredential, CmdReplaceCredentialRoles, CmdUpsertRole:
		return c.validateSecurityCommand()
	case CmdBeginServiceTakeover, CmdRegisterService, CmdRecordServiceInstall, CmdRecordServiceStop:
		return c.validateServiceCommand()
	case CmdUpdateQueuePolicyRollout, CmdRecordPolicyObservation:
		return c.validatePolicyWorkflowCommand()
	case CmdBeginReplicaReplacement:
		if c.BeginReplicaReplacement == nil || c.Admin == nil {
			return errors.New("成员替换意图必须恰有载荷和管理员上下文")
		}
		if err := c.Admin.Validate(); err != nil {
			return err
		}
		return c.BeginReplicaReplacement.Validate()
	case CmdEnableControlCatalog:
		if c.EnableControlCatalog == nil || c.Admin == nil {
			return errors.New("控制目录启用必须恰有载荷和管理员上下文")
		}
		if err := c.Admin.Validate(); err != nil {
			return err
		}
		return c.EnableControlCatalog.Validate()
	case CmdEnrollDataNode:
		if c.EnrollDataNode == nil || c.Admin == nil {
			return errors.New("数据节点登记必须恰有登记载荷和管理员上下文")
		}
		if err := c.Admin.Validate(); err != nil {
			return err
		}
		return c.EnrollDataNode.Validate()
	default:
		return errors.New("未知 Meta 命令种类")
	}
}

// Clone 深复制命令及所有指针载荷和可变 slice。
func (c Command) Clone() Command {
	if c.RecordServiceRetirement != nil {
		x := c.RecordServiceRetirement.Clone()
		c.RecordServiceRetirement = &x
	}
	if c.RecordServiceTarget != nil {
		x := c.RecordServiceTarget.Clone()
		c.RecordServiceTarget = &x
	}
	c.ExecutionOrigin = c.ExecutionOrigin.Clone()
	clone := c
	if c.AdvanceReplicaReplacement != nil {
		i := c.AdvanceReplicaReplacement.Clone()
		clone.AdvanceReplicaReplacement = &i
	}
	if c.GrantServiceData != nil {
		r := c.GrantServiceData.Clone()
		clone.GrantServiceData = &r
	}
	if c.BeginServiceTakeover != nil {
		x := c.BeginServiceTakeover.Clone()
		clone.BeginServiceTakeover = &x
	}
	if c.Admin != nil {
		admin := *c.Admin
		clone.Admin = &admin
	}
	if c.Genesis != nil {
		input := *c.Genesis
		if c.Genesis.InitialCatalog != nil {
			catalog := c.Genesis.InitialCatalog.Clone()
			input.InitialCatalog = &catalog
		}
		clone.Genesis = &input
	}
	if c.RegisterNode != nil {
		input := *c.RegisterNode
		input.Node = c.RegisterNode.Node.Clone()
		clone.RegisterNode = &input
	}
	if c.UpdateNodeEndpoints != nil {
		input := *c.UpdateNodeEndpoints
		clone.UpdateNodeEndpoints = &input
	}
	if c.CreateQueue != nil {
		input := *c.CreateQueue
		input.Definition = c.CreateQueue.Definition.Clone()
		if c.CreateQueue.Partitions != nil {
			input.Partitions = make([]PartitionDefinition, len(c.CreateQueue.Partitions))
			for i := range c.CreateQueue.Partitions {
				input.Partitions[i] = c.CreateQueue.Partitions[i].Clone()
			}
		}
		clone.CreateQueue = &input
	}
	if c.UpdateQueuePolicy != nil {
		input := *c.UpdateQueuePolicy
		clone.UpdateQueuePolicy = &input
	}
	if c.ActivateNode != nil {
		input := *c.ActivateNode
		clone.ActivateNode = &input
	}
	if c.BeginQueueCreation != nil {
		input := *c.BeginQueueCreation
		clone.BeginQueueCreation = &input
	}
	if c.RecordReplicaReady != nil {
		input := *c.RecordReplicaReady
		input.Receipt = c.RecordReplicaReady.Receipt.Clone()
		clone.RecordReplicaReady = &input
	}
	if c.ActivateQueueCreation != nil {
		input := *c.ActivateQueueCreation
		clone.ActivateQueueCreation = &input
	}
	if c.BootstrapSecurity != nil {
		input := *c.BootstrapSecurity
		input.Credential = input.Credential.Clone()
		input.Role = input.Role.Clone()
		clone.BootstrapSecurity = &input
	}
	if c.CreateCredential != nil {
		input := *c.CreateCredential
		input.Credential = input.Credential.Clone()
		clone.CreateCredential = &input
	}
	if c.RevokeCredential != nil {
		input := *c.RevokeCredential
		clone.RevokeCredential = &input
	}
	if c.ReplaceCredentialRoles != nil {
		input := *c.ReplaceCredentialRoles
		input.Roles = append([]RoleID(nil), input.Roles...)
		clone.ReplaceCredentialRoles = &input
	}
	if c.UpsertRole != nil {
		input := *c.UpsertRole
		input.Role = input.Role.Clone()
		clone.UpsertRole = &input
	}
	if c.RegisterService != nil {
		input := *c.RegisterService
		input.ProofSignature = append([]byte(nil), input.ProofSignature...)
		clone.RegisterService = &input
	}
	if c.RecordServiceInstall != nil {
		input := *c.RecordServiceInstall
		input.Receipt = input.Receipt.Clone()
		clone.RecordServiceInstall = &input
	}
	if c.RecordServiceStop != nil {
		input := *c.RecordServiceStop
		input.Receipt = input.Receipt.Clone()
		clone.RecordServiceStop = &input
	}
	if c.UpdateQueuePolicyRollout != nil {
		input := *c.UpdateQueuePolicyRollout
		clone.UpdateQueuePolicyRollout = &input
	}
	if c.RecordPolicyObservation != nil {
		input := *c.RecordPolicyObservation
		input.Observation = input.Observation.Clone()
		clone.RecordPolicyObservation = &input
	}
	if c.BeginReplicaReplacement != nil {
		input := c.BeginReplicaReplacement.Clone()
		clone.BeginReplicaReplacement = &input
	}
	if c.EnableControlCatalog != nil {
		input := c.EnableControlCatalog.Clone()
		clone.EnableControlCatalog = &input
	}
	if c.EnrollDataNode != nil {
		input := *c.EnrollDataNode
		clone.EnrollDataNode = &input
	}
	return clone
}
