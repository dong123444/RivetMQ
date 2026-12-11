package metastore

import (
	"errors"
	"fmt"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/queue"
)

type QueryKind string

const (
	QueryServiceDataPlan            QueryKind = "SERVICE_DATA_PLAN"
	QueryServiceRetirement          QueryKind = "SERVICE_RETIREMENT"
	QueryPendingServiceRetirement   QueryKind = "PENDING_SERVICE_RETIREMENT"
	QueryMeta                       QueryKind = "META"
	QueryPartitionCatalog           QueryKind = "PARTITION_CATALOG"
	QueryNode                       QueryKind = "NODE"
	QueryNodeBootstrap              QueryKind = "NODE_BOOTSTRAP"
	QueryQueue                      QueryKind = "QUEUE"
	QueryPartition                  QueryKind = "PARTITION"
	QueryQueueName                  QueryKind = "QUEUE_NAME"
	QueryAction                     QueryKind = "ACTION"
	QueryAudit                      QueryKind = "AUDIT"
	QueryQueueTopology              QueryKind = "QUEUE_TOPOLOGY"
	QueryQueueDataRoute             QueryKind = "QUEUE_DATA_ROUTE"
	QueryNodeAssignments            QueryKind = "NODE_ASSIGNMENTS"
	QueryClusterNodes               QueryKind = "CLUSTER_NODES"
	QueryAuthSnapshot               QueryKind = "AUTH_SNAPSHOT"
	QueryCredential                 QueryKind = "CREDENTIAL"
	QueryRole                       QueryKind = "ROLE"
	QueryService                    QueryKind = "SERVICE"
	QueryServiceSession             QueryKind = "SERVICE_SESSION"
	QueryEnforcement                QueryKind = "ENFORCEMENT"
	QueryPolicyRollout              QueryKind = "POLICY_ROLLOUT"
	QueryPendingEnforcements        QueryKind = "PENDING_ENFORCEMENTS"
	QueryPendingPolicyRollouts      QueryKind = "PENDING_POLICY_ROLLOUTS"
	QueryReplicaReplacement         QueryKind = "REPLICA_REPLACEMENT"
	QueryActiveReplicaReplacement   QueryKind = "ACTIVE_REPLICA_REPLACEMENT"
	QueryPendingReplicaReplacements QueryKind = "PENDING_REPLICA_REPLACEMENTS"
	QueryOperation                  QueryKind = "OPERATION"
	QueryControlCatalog             QueryKind = "CONTROL_CATALOG"
	QueryInitialCatalog             QueryKind = "INITIAL_CATALOG"
)

// Query 描述一个有界、类型明确的单对象查询。
type Query struct {
	Kind              QueryKind
	NodeUID           meta.NodeUID
	QueueUID          queue.QueueUID
	PartitionUID      queue.PartitionUID
	Name              string
	ActionID          meta.ActionID
	AuditSequence     uint64
	Cursor            *AssignmentCursor
	WorkflowCursor    *WorkflowCursor
	ReplacementCursor *ReplacementCursor
	Limit             uint32
	KeyID             meta.KeyID
	RoleID            meta.RoleID
	Instance          meta.ServiceInstanceID
	Authority         *AuthorityQuery
	OwnDataControl    *OwnDataControlQuery
	// ManagementClaim 是受信管理入口固定的来源；零值只供内部协调读取。
	ManagementClaim meta.ServiceClaim
}

// WorkflowCursor 绑定单个 workflow 的revision和当前 Meta applied index。
type WorkflowCursor struct {
	Kind         QueryKind
	ActionID     meta.ActionID
	Revision     uint64
	AppliedIndex uint64
	Offset       uint32
}

// ReplacementCursor 绑定 pending replacement 查询种类、applied index 和最后一个 action。
type ReplacementCursor struct {
	Kind         QueryKind
	AppliedIndex uint64
	LastActionID meta.ActionID
}

// ReplicaReplacementPage 是有界、按 ActionID 顺序返回的待执行替换意图页。
type ReplicaReplacementPage struct {
	Records      []meta.ReplicaReplacementRecord
	AppliedIndex uint64
	Next         *ReplacementCursor
}

// EnforcementPage 返回 enforcement 的全量状态和有界 missing 切片。
type EnforcementPage struct {
	ActionID       meta.ActionID
	Revision       uint64
	AppliedIndex   uint64
	CommitPosition queue.Position
	SecurityEpoch  uint64
	SecurityDigest [32]byte
	Status         meta.WorkflowStatus
	TargetCount    uint32
	MissingCount   uint32
	Missing        []meta.ServiceInstanceID
	Next           *WorkflowCursor
}

// PolicyRolloutPage 返回策略 rollout 的全量状态和有界 missing 切片。
type PolicyRolloutPage struct {
	ActionID           meta.ActionID
	Revision           uint64
	AppliedIndex       uint64
	CommitPosition     queue.Position
	QueueUID           queue.QueueUID
	DefinitionRevision uint64
	PolicyDigest       [32]byte
	Status             meta.WorkflowStatus
	TargetCount        uint32
	MissingCount       uint32
	Missing            []queue.PartitionUID
	Next               *WorkflowCursor
}

// Validate 校验查询类型与目标字段是否匹配。
func (q Query) Validate() error {
	if q.ManagementClaim != (meta.ServiceClaim{}) {
		if err := q.ManagementClaim.Validate(); err != nil {
			return err
		}
	}
	targets := 0
	if q.NodeUID != "" {
		targets++
	}
	if q.QueueUID != "" {
		targets++
	}
	if q.PartitionUID != "" {
		targets++
	}
	if q.Name != "" {
		targets++
	}
	if q.ActionID != "" {
		targets++
	}
	if q.AuditSequence != 0 {
		targets++
	}
	if q.KeyID != "" {
		targets++
	}
	if q.RoleID != "" {
		targets++
	}
	if q.Instance != (meta.ServiceInstanceID{}) {
		targets++
	}
	if q.Authority != nil && q.Kind != QueryAuthSnapshot && q.Kind != QueryOwnDataAssignments && q.Kind != QueryOwnDataTopology && q.Kind != QueryOwnDataControl && q.Kind != QueryOwnDataPolicy && q.Kind != QueryOwnReplicaReplacement && q.Kind != QueryOwnReplicaRetirement {
		return errors.New("Authority 只能用于 AUTH_SNAPSHOT 查询")
	}
	if q.OwnDataControl != nil && q.Kind != QueryOwnDataControl {
		return errors.New("本机目标控制载荷只能用于专用查询")
	}
	if q.WorkflowCursor != nil && q.Kind != QueryEnforcement && q.Kind != QueryPolicyRollout {
		return errors.New("WorkflowCursor 只能用于 Enforcement 或 PolicyRollout 查询")
	}
	if q.ReplacementCursor != nil && q.Kind != QueryPendingReplicaReplacements {
		return errors.New("ReplacementCursor 只能用于 PendingReplicaReplacements 查询")
	}
	validateText := func(value string) error {
		if !utf8.ValidString(value) || len(value) > 128 || value == "" {
			return errors.New("目标字段必须是 1 到 128 字节的 UTF-8 文本")
		}
		for _, r := range value {
			if unicode.IsControl(r) {
				return errors.New("目标字段不能包含控制字符")
			}
		}
		if strings.TrimSpace(value) != value {
			return errors.New("目标字段不能有首尾空白")
		}
		return nil
	}
	switch q.Kind {
	case QueryServiceDirectory, QueryServiceQueueTopology, QueryServiceQueueName:
		if q.ManagementClaim == (meta.ServiceClaim{}) || q.Authority != nil || q.Cursor != nil || q.WorkflowCursor != nil || q.ReplacementCursor != nil || q.Limit != 0 {
			return errors.New("受控发现只允许完整管理来源和明确发现目标")
		}
		if q.Kind == QueryServiceDirectory {
			if targets != 0 {
				return errors.New("目录发现不能混入目标")
			}
			return nil
		}
		if targets != 1 {
			return errors.New("队列发现只允许一个目标")
		}
		if q.Kind == QueryServiceQueueName {
			return validateText(q.Name)
		}
		return validateText(string(q.QueueUID))
	case QueryOwnDataAssignments, QueryOwnDataTopology, QueryOwnDataControl, QueryOwnDataPolicy, QueryOwnReplicaReplacement, QueryOwnReplicaRetirement:
		if q.ManagementClaim != (meta.ServiceClaim{}) || q.Authority == nil || q.Authority.Validate() != nil || q.Authority.Use != meta.AuthorityManagement || len(q.Authority.QueueUIDs) != 0 || q.WorkflowCursor != nil || q.ReplacementCursor != nil {
			return errors.New("自身布局只允许完整当前claim及固定内部管理用途")
		}
		if q.Kind == QueryOwnDataPolicy {
			if targets != 0 || q.Cursor != nil || q.Limit != 0 {
				return errors.New("自身策略不允许混入其他目标")
			}
			return nil
		}
		if q.Kind == QueryOwnReplicaReplacement || q.Kind == QueryOwnReplicaRetirement {
			if targets != 1 || q.ActionID == "" || q.Cursor != nil || q.Limit != 0 {
				return errors.New("自身替换只允许单个原动作")
			}
			return validateText(string(q.ActionID))
		}
		if q.Kind == QueryOwnDataControl {
			if targets != 0 || q.Cursor != nil || q.Limit != 0 || q.OwnDataControl == nil {
				return errors.New("本机目标控制不得混入一般查询目标")
			}
			return q.OwnDataControl.Validate(q.Authority.Claim)
		}
		if q.Kind == QueryOwnDataAssignments {
			if targets != 0 || q.Limit == 0 || q.Limit > MaxOwnDataAssignmentPage {
				return errors.New("自身分配只允许1..32条固定分页")
			}
			if q.Cursor != nil {
				return validateText(string(q.Cursor.PartitionUID))
			}
			return nil
		}
		if targets != 1 || q.QueueUID == "" || q.Cursor != nil || q.Limit != 0 {
			return errors.New("自身拓扑只允许单个明确队列")
		}
		return validateText(string(q.QueueUID))
	case QueryMeta:
		if targets != 0 || q.Cursor != nil || q.Limit != 0 {
			return errors.New("META 查询不能包含目标字段")
		}
	case QueryNode:
		if targets != 1 || q.NodeUID == "" {
			return errors.New("NODE 查询必须且只能包含 Node UID")
		}
		return validateText(string(q.NodeUID))
	case QueryServiceDataPlan, QueryServiceRetirement, QueryPendingServiceRetirement:
		if q.Kind == QueryPendingServiceRetirement && targets == 0 && q.ManagementClaim == (meta.ServiceClaim{}) && q.Cursor == nil && q.WorkflowCursor == nil && q.ReplacementCursor == nil && q.Limit == 0 && q.Authority == nil {
			return nil
		}
		if targets != 1 || q.Instance.Validate() != nil || q.ManagementClaim != (meta.ServiceClaim{}) || q.Cursor != nil || q.WorkflowCursor != nil || q.ReplacementCursor != nil || q.Limit != 0 || q.Authority != nil {
			return errors.New("服务计划或退休只允许内部完整实例查询")
		}
		return nil
	case QueryServiceSession:
		if targets != 1 || q.NodeUID == "" || q.Cursor != nil || q.WorkflowCursor != nil || q.ReplacementCursor != nil || q.Limit != 0 || q.Authority != nil {
			return errors.New("SERVICE_SESSION必须且只能包含NodeUID")
		}
		return validateText(string(q.NodeUID))
	case QueryNodeBootstrap:
		if targets != 1 || q.NodeUID == "" || q.Cursor != nil || q.WorkflowCursor != nil || q.ReplacementCursor != nil || q.Limit != 0 || q.Authority != nil {
			return errors.New("NODE_BOOTSTRAP 查询必须仅包含 Node UID")
		}
		return validateText(string(q.NodeUID))
	case QueryClusterNodes:
		if targets != 0 || q.Cursor != nil || q.WorkflowCursor != nil || q.Limit != 0 || q.Authority != nil {
			return errors.New("CLUSTER_NODES 查询不能包含目标或分页字段")
		}
	case QueryQueue:
		if targets != 1 || q.QueueUID == "" {
			return errors.New("QUEUE 查询必须且只能包含 Queue UID")
		}
		return validateText(string(q.QueueUID))
	case QueryPartition:
		if targets != 1 || q.PartitionUID == "" {
			return errors.New("PARTITION 查询必须且只能包含 Partition UID")
		}
		return validateText(string(q.PartitionUID))
	case QueryQueueName:
		if targets != 1 || q.Name == "" {
			return errors.New("QUEUE_NAME 查询必须且只能包含名称")
		}
		if err := validateText(q.Name); err != nil {
			return err
		}
	case QueryAction:
		if targets != 1 || q.ActionID == "" {
			return errors.New("ACTION 查询必须且只能包含 Action ID")
		}
		return validateText(string(q.ActionID))
	case QueryOperation:
		if targets != 1 || q.ActionID == "" || q.Cursor != nil || q.WorkflowCursor != nil || q.ReplacementCursor != nil || q.Limit != 0 || q.Authority != nil {
			return errors.New("OPERATION 查询必须仅包含 ActionID")
		}
		return validateText(string(q.ActionID))
	case QueryControlCatalog:
		if targets != 0 || q.Cursor != nil || q.WorkflowCursor != nil || q.ReplacementCursor != nil || q.Limit != 0 || q.Authority != nil {
			return errors.New("CONTROL_CATALOG 查询不能包含目标或分页字段")
		}
	case QueryInitialCatalog:
		if targets != 0 || q.Cursor != nil || q.WorkflowCursor != nil || q.ReplacementCursor != nil || q.Limit != 0 || q.Authority != nil {
			return errors.New("INITIAL_CATALOG 查询不能包含目标或分页字段")
		}
	case QueryAudit:
		if targets != 1 || q.AuditSequence == 0 || q.Cursor != nil || q.Limit != 0 {
			return errors.New("AUDIT 查询必须且只能包含非零序号")
		}
	case QueryQueueTopology:
		if targets != 1 || q.QueueUID == "" || q.Cursor != nil || q.Limit != 0 {
			return errors.New("QUEUE_TOPOLOGY 查询必须仅包含 Queue UID")
		}
		return validateText(string(q.QueueUID))
	case QueryQueueDataRoute:
		if targets != 1 || q.QueueUID == "" || q.ManagementClaim != (meta.ServiceClaim{}) || q.Cursor != nil || q.Limit != 0 {
			return errors.New("QUEUE_DATA_ROUTE 仅供固定 Meta 成员按 Queue UID 读取数据路由")
		}
		return validateText(string(q.QueueUID))
	case QueryPartitionCatalog:
		if targets != 0 || q.ManagementClaim != (meta.ServiceClaim{}) || q.Limit == 0 || q.Limit > 128 || q.WorkflowCursor != nil || q.ReplacementCursor != nil || q.Authority != nil {
			return errors.New("PARTITION_CATALOG只供有界内部全局发现")
		}
		if q.Cursor != nil {
			return validateText(string(q.Cursor.PartitionUID))
		}
		return nil
	case QueryNodeAssignments:
		if targets != 1 || q.NodeUID == "" || q.Limit == 0 || q.Limit > 128 {
			return errors.New("NODE_ASSIGNMENTS 查询必须包含 Node UID 和 1..128 limit")
		}
		if err := validateText(string(q.NodeUID)); err != nil {
			return err
		}
		if q.Cursor != nil {
			if err := validateText(string(q.Cursor.PartitionUID)); err != nil {
				return err
			}
		}
		return nil
	case QueryAuthSnapshot:
		if targets != 0 || q.Cursor != nil || q.Limit != 0 || q.Authority == nil {
			return errors.New("AUTH_SNAPSHOT 查询必须仅包含 Authority 参数")
		}
		return q.Authority.Validate()
	case QueryCredential:
		if targets != 1 || q.KeyID == "" || q.Cursor != nil || q.Limit != 0 {
			return errors.New("CREDENTIAL 查询必须仅包含 KeyID")
		}
	case QueryRole:
		if targets != 1 || q.RoleID == "" || q.Cursor != nil || q.Limit != 0 {
			return errors.New("ROLE 查询必须仅包含 RoleID")
		}
	case QueryService:
		if targets != 1 || q.Instance == (meta.ServiceInstanceID{}) || q.Cursor != nil || q.Limit != 0 {
			return errors.New("SERVICE 查询必须仅包含实例")
		}
	case QueryEnforcement, QueryPolicyRollout:
		if targets != 1 || q.ActionID == "" || q.Cursor != nil || q.Authority != nil {
			return errors.New("Workflow 查询必须仅包含 ActionID 与专用游标")
		}
		if err := validateText(string(q.ActionID)); err != nil {
			return err
		}
		if q.Limit == 0 {
			if q.WorkflowCursor != nil {
				return errors.New("完整 Workflow 查询不能带分页游标")
			}
			return nil
		}
		if q.Limit > 128 {
			return errors.New("Workflow 分页 limit 必须在 1..128")
		}
		if q.WorkflowCursor != nil {
			cursor := q.WorkflowCursor
			if cursor.Kind != q.Kind || cursor.ActionID != q.ActionID || cursor.Revision == 0 || cursor.AppliedIndex == 0 || cursor.Offset == 0 {
				return errors.New("Workflow 游标与查询目标绑定无效")
			}
		}
	case QueryPendingEnforcements, QueryPendingPolicyRollouts:
		if targets != 0 || q.Cursor != nil || q.WorkflowCursor != nil || q.Limit != 0 || q.Authority != nil {
			return errors.New("pending workflows 查询不能包含目标或分页字段")
		}
	case QueryReplicaReplacement:
		if targets != 1 || q.ActionID == "" || q.Cursor != nil || q.WorkflowCursor != nil || q.ReplacementCursor != nil || q.Limit != 0 {
			return errors.New("REPLICA_REPLACEMENT 查询必须仅包含 ActionID")
		}
		return validateText(string(q.ActionID))
	case QueryActiveReplicaReplacement:
		if targets != 1 || q.PartitionUID == "" || q.Cursor != nil || q.WorkflowCursor != nil || q.ReplacementCursor != nil || q.Limit != 0 {
			return errors.New("ACTIVE_REPLICA_REPLACEMENT 查询必须仅包含 PartitionUID")
		}
		return validateText(string(q.PartitionUID))
	case QueryPendingReplicaReplacements:
		if targets != 0 || q.Cursor != nil || q.WorkflowCursor != nil || q.Authority != nil || q.Limit == 0 || q.Limit > 128 {
			return errors.New("PENDING_REPLICA_REPLACEMENTS 查询必须仅包含 1..128 limit 和 replacement 游标")
		}
		if q.ReplacementCursor != nil {
			cursor := q.ReplacementCursor
			if cursor.Kind != QueryPendingReplicaReplacements || cursor.AppliedIndex == 0 || cursor.LastActionID == "" {
				return errors.New("ReplacementCursor 与 pending 查询绑定无效")
			}
			return validateText(string(cursor.LastActionID))
		}
	default:
		return fmt.Errorf("未知查询类型 %q", q.Kind)
	}
	return nil
}

// Clone 深复制查询中的指针和目标集合。
func (q Query) Clone() Query {
	if q.OwnDataControl != nil {
		x := q.OwnDataControl.Clone()
		q.OwnDataControl = &x
	}
	if q.Cursor != nil {
		x := *q.Cursor
		q.Cursor = &x
	}
	if q.Authority != nil {
		x := q.Authority.Clone()
		q.Authority = &x
	}
	if q.WorkflowCursor != nil {
		x := *q.WorkflowCursor
		q.WorkflowCursor = &x
	}
	if q.ReplacementCursor != nil {
		x := *q.ReplacementCursor
		q.ReplacementCursor = &x
	}
	return q
}

// ReadValue 是 Query 返回的一个类型化对象快照。
type ReadValue struct {
	ServiceRetirement      *ServiceRetirementStatus      `json:",omitempty"`
	EnforcementRetirements *EnforcementRetirementDetails `json:",omitempty"`
	ReplicaRetirement      *ReplicaRetirementView        `json:",omitempty"`
	ReplicaJoin            *ReplicaJoinView              `json:",omitempty"`
	OwnDataControl         *OwnDataControlContext        `json:",omitempty"`
	ServiceDataPlan        *ServiceDataPlan              `json:",omitempty"`
	Found                  bool
	Meta                   meta.StateMeta
	Node                   *meta.NodeRecord
	BootstrapNode          *NodeBootstrapView
	Nodes                  []meta.NodeRecord
	NodeAttributes         []meta.NodeDirectoryAttributes
	Queue                  *meta.QueueDefinition
	Partition              *meta.PartitionDefinition
	QueueUID               queue.QueueUID
	Action                 *meta.ActionReceipt
	Operation              *meta.OperationView
	Audit                  *meta.AuditRecord
	Topology               *QueueTopology
	Assignments            *NodeAssignments
	AuthSnapshot           *AuthSnapshot
	Credential             *meta.CredentialRecord
	Role                   *meta.RoleRecord
	Service                *meta.ServiceInstanceRecord
	ServiceSession         *meta.ServiceSessionRecord
	Enforcement            *meta.EnforcementRecord
	PolicyRollout          *meta.PolicyRolloutRecord
	EnforcementPage        *EnforcementPage
	PolicyRolloutPage      *PolicyRolloutPage
	PendingEnforcements    []meta.EnforcementRecord
	PendingPolicyRollouts  []meta.PolicyRolloutRecord
	ReplicaReplacement     *meta.ReplicaReplacementRecord
	ReplicaReplacementPage *ReplicaReplacementPage
	Catalog                *meta.CatalogSnapshot
	InitialCatalog         *meta.InitialCatalog
}

// Clone 深复制查询结果，避免调用者改写存储视图。
func (v ReadValue) Clone() ReadValue {
	clone := v
	if v.ServiceRetirement != nil {
		p := v.ServiceRetirement.Clone()
		clone.ServiceRetirement = &p
	}
	if v.EnforcementRetirements != nil {
		details := v.EnforcementRetirements.Clone()
		clone.EnforcementRetirements = &details
	}
	if v.ReplicaRetirement != nil {
		copy := v.ReplicaRetirement.Clone()
		clone.ReplicaRetirement = &copy
	}
	if v.ReplicaJoin != nil {
		copy := v.ReplicaJoin.Clone()
		clone.ReplicaJoin = &copy
	}
	if v.OwnDataControl != nil {
		x := *v.OwnDataControl
		x.CoordinatorNode = x.CoordinatorNode.Clone()
		clone.OwnDataControl = &x
	}
	if v.ServiceDataPlan != nil {
		p := v.ServiceDataPlan.Clone()
		clone.ServiceDataPlan = &p
	}
	if v.BootstrapNode != nil {
		node := v.BootstrapNode.Clone()
		clone.BootstrapNode = &node
	}
	if v.NodeAttributes != nil {
		clone.NodeAttributes = append([]meta.NodeDirectoryAttributes(nil), v.NodeAttributes...)
	}
	if v.Node != nil {
		node := v.Node.Clone()
		clone.Node = &node
	}
	if v.Nodes != nil {
		clone.Nodes = append([]meta.NodeRecord(nil), v.Nodes...)
	}
	if v.Queue != nil {
		definition := v.Queue.Clone()
		clone.Queue = &definition
	}
	if v.Partition != nil {
		definition := v.Partition.Clone()
		clone.Partition = &definition
	}
	if v.Action != nil {
		receipt := *v.Action
		clone.Action = &receipt
	}
	if v.Operation != nil {
		operation := v.Operation.Clone()
		clone.Operation = &operation
	}
	if v.Audit != nil {
		audit := v.Audit.Clone()
		clone.Audit = &audit
	}
	if v.Topology != nil {
		topology := v.Topology.Clone()
		clone.Topology = &topology
	}
	if v.Assignments != nil {
		assignments := v.Assignments.Clone()
		clone.Assignments = &assignments
	}
	if v.AuthSnapshot != nil {
		x := v.AuthSnapshot.Clone()
		clone.AuthSnapshot = &x
	}
	if v.Credential != nil {
		x := v.Credential.Clone()
		clone.Credential = &x
	}
	if v.Role != nil {
		x := v.Role.Clone()
		clone.Role = &x
	}
	if v.Service != nil {
		x := v.Service.Clone()
		clone.Service = &x
	}
	if v.Enforcement != nil {
		x := v.Enforcement.Clone()
		clone.Enforcement = &x
	}
	if v.PolicyRollout != nil {
		x := v.PolicyRollout.Clone()
		clone.PolicyRollout = &x
	}
	if v.ReplicaReplacement != nil {
		record := v.ReplicaReplacement.Clone()
		clone.ReplicaReplacement = &record
	}
	if v.ReplicaReplacementPage != nil {
		page := *v.ReplicaReplacementPage
		if v.ReplicaReplacementPage.Records != nil {
			page.Records = make([]meta.ReplicaReplacementRecord, len(v.ReplicaReplacementPage.Records))
			for i := range page.Records {
				page.Records[i] = v.ReplicaReplacementPage.Records[i].Clone()
			}
		}
		if v.ReplicaReplacementPage.Next != nil {
			x := *v.ReplicaReplacementPage.Next
			page.Next = &x
		}
		clone.ReplicaReplacementPage = &page
	}
	if v.Catalog != nil {
		snapshot := v.Catalog.Clone()
		clone.Catalog = &snapshot
	}
	if v.InitialCatalog != nil {
		snapshot := v.InitialCatalog.Clone()
		clone.InitialCatalog = &snapshot
	}
	if v.EnforcementPage != nil {
		page := *v.EnforcementPage
		page.Missing = append([]meta.ServiceInstanceID(nil), v.EnforcementPage.Missing...)
		if v.EnforcementPage.Next != nil {
			x := *v.EnforcementPage.Next
			page.Next = &x
		}
		clone.EnforcementPage = &page
	}
	if v.PolicyRolloutPage != nil {
		page := *v.PolicyRolloutPage
		page.Missing = append([]queue.PartitionUID(nil), v.PolicyRolloutPage.Missing...)
		if v.PolicyRolloutPage.Next != nil {
			x := *v.PolicyRolloutPage.Next
			page.Next = &x
		}
		clone.PolicyRolloutPage = &page
	}
	clone.PendingEnforcements = append([]meta.EnforcementRecord(nil), v.PendingEnforcements...)
	for i := range clone.PendingEnforcements {
		clone.PendingEnforcements[i] = clone.PendingEnforcements[i].Clone()
	}
	clone.PendingPolicyRollouts = append([]meta.PolicyRolloutRecord(nil), v.PendingPolicyRollouts...)
	for i := range clone.PendingPolicyRollouts {
		clone.PendingPolicyRollouts[i] = clone.PendingPolicyRollouts[i].Clone()
	}
	return clone
}
