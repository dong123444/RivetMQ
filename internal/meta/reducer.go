package meta

import (
	"errors"
	"fmt"
	"reflect"
	"strconv"

	"github.com/dong123444/RivetMQ/internal/queue"
)

func invalidView(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrInvalidView, fmt.Sprintf(format, args...))
}

func invalidCommand(err error) error { return fmt.Errorf("%w: %v", ErrInvalidCommand, err) }
func invalidContext(err error) error { return fmt.Errorf("%w: %v", ErrInvalidContext, err) }

// Reduce 对一条已提交 Meta 命令生成确定性、不可变的候选 mutation。
func Reduce(view ReadView, cmd Command, ctx ApplyContext) (MutationBatch, Result, error) {
	batch, result, err := reduceCommandWithOrigin(view, cmd, ctx)
	if err == nil {
		for i := range batch.AuditWrites {
			batch.AuditWrites[i].ExecutionOrigin = cmd.ExecutionOrigin.Clone()
		}
	}
	return batch, result, err
}
func reduceCommandWithOrigin(view ReadView, cmd Command, ctx ApplyContext) (MutationBatch, Result, error) {
	if err := cmd.Validate(); err != nil {
		return MutationBatch{}, Result{}, invalidCommand(err)
	}
	if err := ctx.Validate(); err != nil {
		return MutationBatch{}, Result{}, invalidContext(err)
	}
	if cmd.ClusterUID != ctx.ClusterUID || cmd.MetaGroupUID != ctx.MetaGroupUID {
		return MutationBatch{}, Result{}, invalidContext(errors.New("命令与应用上下文 scope 不一致"))
	}
	if nilReadView(view) {
		return MutationBatch{}, Result{}, invalidView("ReadView 缺失")
	}

	meta := view.Meta()
	if err := meta.Validate(); err != nil {
		return MutationBatch{}, Result{}, invalidView("Meta 元数据无效: %v", err)
	}
	if meta == (StateMeta{}) {
		if cmd.Kind != CmdGenesis {
			return MutationBatch{}, Result{}, invalidView("未初始化 Meta 只接受 Genesis")
		}
		return reduceGenesis(meta, cmd, ctx)
	}
	if cmd.ClusterUID != meta.ClusterUID || cmd.MetaGroupUID != meta.MetaGroupUID || ctx.ClusterUID != meta.ClusterUID || ctx.MetaGroupUID != meta.MetaGroupUID {
		return MutationBatch{}, Result{}, invalidContext(errors.New("命令或应用上下文与已初始化 Meta scope 不一致"))
	}
	if ctx.Position.Compare(meta.AppliedPosition) <= 0 {
		return MutationBatch{}, Result{}, invalidContext(errors.New("应用位置必须严格晚于当前 AppliedPosition"))
	}
	if cmd.Kind == CmdGenesis {
		if meta.BootstrapDigest != cmd.Genesis.BootstrapDigest {
			return MutationBatch{}, Result{}, invalidContext(errors.New("重复 Genesis BootstrapDigest 与首次 Genesis 不一致"))
		}
		if meta.InitialCatalogPresent != (cmd.Genesis.InitialCatalog != nil) {
			return MutationBatch{}, Result{}, invalidContext(errors.New("重复 Genesis InitialCatalog 存在性与首次 Genesis 不一致"))
		}
		if err := validateMetaOwnerReservation(view, meta); err != nil {
			return MutationBatch{}, Result{}, err
		}
		next := meta
		next.AppliedPosition = ctx.Position
		batch := MutationBatch{MetaWrite: &next}
		if err := batch.Validate(); err != nil {
			return MutationBatch{}, Result{}, invalidView("重复 Genesis mutation 无效: %v", err)
		}
		return batch.Clone(), Result{Code: CodeAlreadyApplied, AppliedPosition: ctx.Position}, nil
	}
	if err := validateMetaOwnerReservation(view, meta); err != nil {
		return MutationBatch{}, Result{}, err
	}

	if cmd.Kind == CmdAdvanceReplicaReplacement {
		return reduceReplacementExecution(view, meta, *cmd.AdvanceReplicaReplacement, ctx.Position)
	}
	if cmd.Kind == CmdRecordServiceRetirement {
		return reduceServiceRetirement(view, meta, *cmd.RecordServiceRetirement, ctx.Position)
	}
	fingerprint, err := AdminFingerprint(cmd)
	if err != nil {
		return MutationBatch{}, Result{}, invalidCommand(err)
	}
	if cmd.ExecutionOrigin != nil {
		if _, replayed := view.Action(cmd.Admin.ActionID); !replayed {
			code, originErr := validateExecutionOrigin(view, cmd)
			if originErr != nil {
				return MutationBatch{}, Result{}, originErr
			}
			if code != CodeApplied {
				return executionOriginRejection(view, meta, cmd, ctx, fingerprint, code)
			}
		}
	}
	if cmd.Kind == CmdRecordServiceTarget {
		return reduceServiceTargetRecord(view, meta, cmd, ctx, fingerprint)
	}
	if cmd.Kind == CmdGrantServiceData {
		return reduceServiceDataGrant(view, meta, cmd, ctx, fingerprint)
	}
	if cmd.Kind == CmdEnableControlCatalog {
		catalog, ok := view.(CatalogView)
		if !ok || nilReadView(catalog) {
			return MutationBatch{}, Result{}, invalidView("控制目录命令要求 CatalogView")
		}
		return reduceEnableControlCatalog(catalog, meta, cmd, ctx, fingerprint)
	}
	if cmd.Kind == CmdEnrollDataNode {
		enrollment, ok := view.(EnrollmentView)
		if !ok || nilReadView(enrollment) {
			return MutationBatch{}, Result{}, invalidView("数据节点登记命令要求 EnrollmentView")
		}
		return reduceEnrollDataNode(enrollment, meta, cmd, ctx, fingerprint)
	}
	if cmd.Kind == CmdBeginReplicaReplacement {
		membershipView, ok := view.(MembershipView)
		if !ok || nilReadView(membershipView) {
			return MutationBatch{}, Result{}, invalidView("成员替换命令要求 MembershipView")
		}
		return reduceReplicaReplacement(membershipView, meta, cmd, ctx, fingerprint)
	}
	if isSecurityCommand(cmd.Kind) || isServiceCommand(cmd.Kind) || isPolicyWorkflowCommand(cmd.Kind) {
		return reduceNewMetaCommand(view, meta, cmd, ctx, fingerprint)
	}
	if isCreationCommand(cmd.Kind) {
		readinessView, ok := view.(ReadinessView)
		if !ok || nilReadView(readinessView) {
			return MutationBatch{}, Result{}, invalidView("新 readiness 命令要求 ReadinessView")
		}
		return reduceCreation(readinessView, meta, cmd, ctx, fingerprint)
	}
	actionID := cmd.Admin.ActionID
	if receipt, exists := view.Action(actionID); exists {
		if receipt.ActionID != actionID || receipt.AuditSequence == 0 || receipt.AuditSequence > meta.AuditSequence {
			return MutationBatch{}, Result{}, invalidView("ActionReceipt key 或序号不一致: %q", actionID)
		}
		audit, found := view.Audit(receipt.AuditSequence)
		if !found || audit.Sequence != receipt.AuditSequence || audit.Context.ActionID != actionID || audit.Fingerprint != receipt.Fingerprint || audit.Result != receipt.FirstResult {
			return MutationBatch{}, Result{}, invalidView("ActionReceipt 与首次 Audit 链不一致: %q", actionID)
		}
		if err := validateStoredAudit(audit, meta); err != nil {
			return MutationBatch{}, Result{}, err
		}
		if receipt.Fingerprint == fingerprint {
			if err := validateAuditMatchesCommand(audit, cmd, receipt.FirstResult); err != nil {
				return MutationBatch{}, Result{}, err
			}
			if err := validateReplayTarget(view, cmd, receipt.FirstResult); err != nil {
				return MutationBatch{}, Result{}, err
			}
			result := receipt.FirstResult
			if result.Code == CodeApplied {
				result.Code = CodeAlreadyApplied
			}
			next := meta
			next.AppliedPosition = ctx.Position
			batch := MutationBatch{MetaWrite: &next}
			if err := batch.Validate(); err != nil {
				return MutationBatch{}, Result{}, invalidView("action 重放 mutation 无效: %v", err)
			}
			return batch.Clone(), result, nil
		}
		return reduceActionConflict(view, meta, cmd, ctx, fingerprint)
	}
	if cmd.Kind == CmdRegisterNode || cmd.Kind == CmdUpdateNodeEndpoints {
		enabled, err := catalogFeatureEnabled(view)
		if err != nil {
			return MutationBatch{}, Result{}, invalidView("读取控制目录状态失败: %v", err)
		}
		if enabled && cmd.Kind == CmdRegisterNode {
			return catalogRejectLegacyNodeWrite(view, meta, cmd, ctx, fingerprint)
		}
	}
	return reduceFirstAction(view, meta, cmd, ctx, fingerprint)
}

func validateReplayTarget(view ReadView, cmd Command, first Result) error {
	switch cmd.Kind {
	case CmdBeginServiceTakeover:
		if first.Code == CodeApplied {
			sessions, ok := view.(ServiceSessionView)
			if !ok {
				return invalidView("会话重放缺少读取面")
			}
			current, found := sessions.ServiceSession(cmd.BeginServiceTakeover.NodeUID)
			if !found || current.Validate() != nil || current.NodeUID != cmd.BeginServiceTakeover.NodeUID || current.ClusterUID != cmd.ClusterUID || current.Epoch < first.Revision || current.ClaimPosition.Compare(view.Meta().AppliedPosition) > 0 {
				return invalidView("会话重放当前状态缺失或倒退")
			}
			if current.Epoch == first.Revision && (current.Instance != (ServiceInstanceID{NodeUID: cmd.BeginServiceTakeover.Start.Identity.NodeUID, ServiceEpoch: first.Revision, BootID: cmd.BeginServiceTakeover.Start.Identity.BootID}) || current.PublicKey != cmd.BeginServiceTakeover.Start.PublicKey || current.ClaimActionID != cmd.Admin.ActionID || current.ClaimPosition != first.AppliedPosition) {
				return invalidView("会话重放当前同代次事实与原结果不符")
			}
		}
	case CmdRegisterNode:
		node, found, err := readOptionalNode(view, cmd.RegisterNode.Node.UID)
		if err != nil {
			return err
		}
		if first.Code == CodeApplied && !found {
			return invalidView("成功 RegisterNode 的 Node 记录缺失: %q", cmd.RegisterNode.Node.UID)
		}
		if found && node.UID != cmd.RegisterNode.Node.UID {
			return invalidView("RegisterNode 重放目标 key 不一致")
		}
	case CmdUpdateNodeEndpoints:
		node, found, err := readOptionalNode(view, cmd.UpdateNodeEndpoints.NodeUID)
		if err != nil {
			return err
		}
		if first.Code == CodeApplied && !found {
			return invalidView("成功 UpdateNodeEndpoints 的 Node 记录缺失: %q", cmd.UpdateNodeEndpoints.NodeUID)
		}
		if found && node.UID != cmd.UpdateNodeEndpoints.NodeUID {
			return invalidView("UpdateNodeEndpoints 重放目标 key 不一致")
		}
	case CmdCreateQueue:
		q, found, err := readOptionalQueueGraph(view, cmd.CreateQueue.Definition.UID)
		if err != nil {
			return err
		}
		if first.Code == CodeApplied && !found {
			return invalidView("成功 CreateQueue 的 Queue 记录缺失: %q", cmd.CreateQueue.Definition.UID)
		}
		if found && q.UID != cmd.CreateQueue.Definition.UID {
			return invalidView("CreateQueue 重放目标 key 不一致")
		}
	case CmdUpdateQueuePolicy:
		q, found, err := readOptionalQueueGraph(view, cmd.UpdateQueuePolicy.QueueUID)
		if err != nil {
			return err
		}
		if first.Code == CodeApplied && !found {
			return invalidView("成功 UpdateQueuePolicy 的 Queue 记录缺失: %q", cmd.UpdateQueuePolicy.QueueUID)
		}
		if found && q.UID != cmd.UpdateQueuePolicy.QueueUID {
			return invalidView("UpdateQueuePolicy 重放目标 key 不一致")
		}
	}
	return nil
}

func nilReadView(view ReadView) bool {
	if view == nil {
		return true
	}
	v := reflect.ValueOf(view)
	switch v.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return v.IsNil()
	default:
		return false
	}
}

func reduceGenesis(meta StateMeta, cmd Command, ctx ApplyContext) (MutationBatch, Result, error) {
	if meta != (StateMeta{}) || cmd.Kind != CmdGenesis {
		return MutationBatch{}, Result{}, invalidView("Meta Genesis precondition 失效")
	}
	initialized := StateMeta{
		FormatVersion:         cmd.Genesis.FormatVersion,
		ClusterUID:            cmd.ClusterUID,
		MetaGroupUID:          cmd.MetaGroupUID,
		BootstrapDigest:       cmd.Genesis.BootstrapDigest,
		InitialCatalogPresent: cmd.Genesis.InitialCatalog != nil,
		GenesisPosition:       ctx.Position,
		AppliedPosition:       ctx.Position,
	}
	if err := initialized.Validate(); err != nil {
		return MutationBatch{}, Result{}, invalidView("Genesis 构造的 Meta 无效: %v", err)
	}
	batch := MutationBatch{MetaWrite: &initialized, UsedIDWrites: []UsedID{{Kind: IDOwnerGroup, Value: string(initialized.MetaGroupUID)}}}
	if cmd.Genesis.InitialCatalog != nil {
		catalog := cmd.Genesis.InitialCatalog.Clone()
		batch.InitialCatalogWrite = &catalog
		for _, member := range catalog.Members {
			batch.NodeWrites = append(batch.NodeWrites, NodeRecord{UID: member.NodeUID, Revision: 1, Endpoints: EndpointSet{Raft: member.Endpoint}, Binding: CertificateBinding{SAN: member.SAN, Fingerprint: member.Fingerprint}, State: NodeJoining})
			batch.UsedIDWrites = append(batch.UsedIDWrites, UsedID{Kind: IDNode, Value: string(member.NodeUID)})
		}
	}
	if batch.InitialCatalogWrite != nil {
		if err := genesisCatalogMutation(&batch); err != nil {
			return MutationBatch{}, Result{}, err
		}
	}
	if err := batch.Validate(); err != nil {
		return MutationBatch{}, Result{}, invalidView("Genesis mutation 无效: %v", err)
	}
	return batch.Clone(), Result{Code: CodeApplied, AppliedPosition: ctx.Position}, nil
}

func validateMetaOwnerReservation(view ReadView, meta StateMeta) error {
	reserved := UsedID{Kind: IDOwnerGroup, Value: string(meta.MetaGroupUID)}
	if !view.IDUsed(reserved) {
		return invalidView("MetaGroup OwnerGroup 永久 ID 缺失: %q", meta.MetaGroupUID)
	}
	if pid, found := view.OwnerGroupPartition(queue.OwnerGroupUID(meta.MetaGroupUID)); found {
		part, err := readPartition(view, pid)
		if err != nil {
			return err
		}
		if part.OwnerGroupUID != queue.OwnerGroupUID(meta.MetaGroupUID) {
			return invalidView("MetaGroup OwnerGroup 反查指向错误分区")
		}
		return invalidView("数据 Partition 占用了 MetaGroup OwnerGroup ID")
	}
	return nil
}

func validateStoredAudit(audit AuditRecord, meta StateMeta) error {
	if audit.Sequence == 0 || audit.Position.Index == 0 || audit.Position.Compare(meta.GenesisPosition) <= 0 || audit.Position.Compare(meta.AppliedPosition) > 0 || audit.Position.Ordinal != 0 {
		return invalidView("Audit 位置或序号无效: %d", audit.Sequence)
	}
	if err := validateAuditResult(audit); err != nil {
		return invalidView("Audit 记录自校验失败: %v", err)
	}
	if audit.Result.Code == CodeApplied {
		switch audit.Kind {
		case CmdRegisterNode, CmdUpdateNodeEndpoints:
			if audit.AfterNode == nil || audit.Result.Revision != audit.AfterNode.Revision {
				return invalidView("成功 Node Audit 的 Revision 与 AfterNode 不一致")
			}
		case CmdCreateQueue, CmdUpdateQueuePolicy:
			if audit.AfterQueue == nil || audit.Result.Revision != audit.AfterQueue.Revision {
				return invalidView("成功 Queue Audit 的 Revision 与 AfterQueue 不一致")
			}
		}
	}
	if audit.Result.Code != CodeApplied {
		if (audit.BeforeNode != nil || audit.AfterNode != nil) && (audit.BeforeNode == nil || audit.AfterNode == nil || !reflect.DeepEqual(audit.BeforeNode, audit.AfterNode)) {
			return invalidView("拒绝 Audit 的 Node 摘要不成对或不相等")
		}
		if (audit.BeforeQueue != nil || audit.AfterQueue != nil) && (audit.BeforeQueue == nil || audit.AfterQueue == nil || !reflect.DeepEqual(audit.BeforeQueue, audit.AfterQueue)) {
			return invalidView("拒绝 Audit 的 Queue 摘要不成对或不相等")
		}
		if audit.BeforeNode != nil && audit.Result.Revision != audit.BeforeNode.Revision || audit.BeforeQueue != nil && audit.Result.Revision != audit.BeforeQueue.Revision {
			return invalidView("拒绝 Audit 的结果 Revision 与旧对象摘要不一致")
		}
	}
	return nil
}

// validateAuditMatchesCommand 将首次审计摘要绑定到其指纹对应的原命令语义。
func validateAuditMatchesCommand(audit AuditRecord, cmd Command, first Result) error {
	if audit.Kind != cmd.Kind || audit.Context.Principal != cmd.Admin.Principal || audit.Context.Reason != cmd.Admin.Reason {
		return invalidView("首次 Audit 的命令种类或管理员语义与重放命令不一致")
	}
	if first.ActionID != cmd.Admin.ActionID {
		return invalidView("首次结果的 ActionID 与重放命令不一致")
	}
	if cmd.Kind == CmdRegisterService || cmd.Kind == CmdRecordServiceInstall || cmd.Kind == CmdRecordServiceStop || cmd.Kind == CmdRecordPolicyObservation {
		if !reflect.DeepEqual(audit.ServiceRequest, ServiceControlRequestFromCommand(cmd)) {
			return invalidView("首次服务控制 Audit 原请求与重放命令不一致")
		}
		fp, err := AdminFingerprint(cmd)
		if err != nil || fp != audit.Fingerprint {
			return invalidView("首次服务控制 Audit fingerprint 与命令不一致")
		}
	}
	switch cmd.Kind {
	case CmdBeginServiceTakeover:
		if audit.ServiceSessionRequest == nil || !reflect.DeepEqual(*audit.ServiceSessionRequest, *cmd.BeginServiceTakeover) || first.NodeUID != cmd.BeginServiceTakeover.NodeUID {
			return invalidView("会话原审计输入或目标不符")
		}
		if first.Code == CodeApplied && (audit.AfterServiceSession == nil || first.Revision != audit.AfterServiceSession.Epoch) {
			return invalidView("会话首次代次不符")
		}

	case CmdRegisterNode:
		want := cmd.RegisterNode.Node
		if first.NodeUID != want.UID {
			return invalidView("首次 RegisterNode 结果目标与原命令不一致")
		}
		if first.Code == CodeApplied {
			if audit.AfterNode == nil || !reflect.DeepEqual(*audit.AfterNode, want) || first.Revision != want.Revision {
				return invalidView("首次 RegisterNode 摘要与原命令载荷不一致")
			}
		}
	case CmdCreateQueue:
		want := cmd.CreateQueue.Definition
		if first.QueueUID != want.UID {
			return invalidView("首次 CreateQueue 结果目标与原命令不一致")
		}
		if first.Code == CodeApplied {
			if audit.AfterQueue == nil || !reflect.DeepEqual(*audit.AfterQueue, want) || first.Revision != want.Revision {
				return invalidView("首次 CreateQueue 摘要与原命令载荷不一致")
			}
		}
	case CmdUpdateNodeEndpoints:
		in := cmd.UpdateNodeEndpoints
		if first.NodeUID != in.NodeUID {
			return invalidView("首次 UpdateNodeEndpoints 结果目标与原命令不一致")
		}
		if first.Code == CodeApplied {
			if audit.BeforeNode == nil || audit.AfterNode == nil || audit.BeforeNode.Revision != in.ExpectedRevision || in.ExpectedRevision == ^uint64(0) {
				return invalidView("首次 UpdateNodeEndpoints 摘要版本与原命令不一致")
			}
			want := audit.BeforeNode.Clone()
			want.Endpoints, want.Binding, want.Revision = in.Endpoints, in.Binding, in.ExpectedRevision+1
			if !reflect.DeepEqual(*audit.AfterNode, want) || first.Revision != want.Revision {
				return invalidView("首次 UpdateNodeEndpoints 摘要与原命令载荷不一致")
			}
		}
	case CmdUpdateQueuePolicy:
		in := cmd.UpdateQueuePolicy
		if first.QueueUID != in.QueueUID {
			return invalidView("首次 UpdateQueuePolicy 结果目标与原命令不一致")
		}
		if first.Code == CodeApplied {
			if audit.BeforeQueue == nil || audit.AfterQueue == nil || audit.BeforeQueue.Revision != in.ExpectedRevision || in.ExpectedRevision == ^uint64(0) {
				return invalidView("首次 UpdateQueuePolicy 摘要版本与原命令不一致")
			}
			want := audit.BeforeQueue.Clone()
			want.Policy, want.Revision = in.Policy, in.ExpectedRevision+1
			if !reflect.DeepEqual(*audit.AfterQueue, want) || first.Revision != want.Revision {
				return invalidView("首次 UpdateQueuePolicy 摘要与原命令载荷不一致")
			}
		}
	case CmdBeginReplicaReplacement:
		return replicaReplacementAuditMatchesCommand(audit, cmd, first)
	}
	return nil
}

func reduceActionConflict(view ReadView, meta StateMeta, cmd Command, ctx ApplyContext, fingerprint [32]byte) (MutationBatch, Result, error) {
	if meta.AuditSequence == ^uint64(0) {
		return MutationBatch{}, Result{}, invalidView("AuditSequence 溢出")
	}
	base := resultForCommand(cmd, CodeConflict, ctx.Position)
	var beforeNode, afterNode *NodeRecord
	var beforeQueue, afterQueue *QueueDefinition
	switch cmd.Kind {
	case CmdRegisterNode:
		node, found, err := readOptionalNode(view, cmd.RegisterNode.Node.UID)
		if err != nil {
			return MutationBatch{}, Result{}, err
		}
		if found {
			beforeNode, afterNode = nodePtr(node), nodePtr(node)
			base.Revision = node.Revision
		}
	case CmdUpdateNodeEndpoints:
		node, found, err := readOptionalNode(view, cmd.UpdateNodeEndpoints.NodeUID)
		if err != nil {
			return MutationBatch{}, Result{}, err
		}
		if found {
			beforeNode, afterNode = nodePtr(node), nodePtr(node)
			base.Revision = node.Revision
		}
	case CmdCreateQueue:
		q, found, err := readOptionalQueueGraph(view, cmd.CreateQueue.Definition.UID)
		if err != nil {
			return MutationBatch{}, Result{}, err
		}
		if found {
			beforeQueue, afterQueue = queuePtr(q), queuePtr(q)
			base.Revision = q.Revision
		}
	case CmdUpdateQueuePolicy:
		q, found, err := readOptionalQueueGraph(view, cmd.UpdateQueuePolicy.QueueUID)
		if err != nil {
			return MutationBatch{}, Result{}, err
		}
		if found {
			beforeQueue, afterQueue = queuePtr(q), queuePtr(q)
			base.Revision = q.Revision
		}
	}
	batch, result := adminBatch(MutationBatch{}, meta, cmd, ctx, fingerprint, base, beforeNode, afterNode, beforeQueue, afterQueue)
	// action 冲突只追加审计，首次 receipt 必须保持不变。
	batch.ActionWrites = nil
	if err := batch.Validate(); err != nil {
		return MutationBatch{}, Result{}, invalidView("Reducer 生成了不合法 action 冲突 mutation: %v", err)
	}
	return batch, result, nil
}

func reduceFirstAction(view ReadView, meta StateMeta, cmd Command, ctx ApplyContext, fingerprint [32]byte) (MutationBatch, Result, error) {
	if meta.AuditSequence == ^uint64(0) {
		return MutationBatch{}, Result{}, invalidView("AuditSequence 溢出")
	}
	result := resultForCommand(cmd, CodeApplied, ctx.Position)
	var batch MutationBatch
	var beforeNode, afterNode *NodeRecord
	var beforeQueue, afterQueue *QueueDefinition
	switch cmd.Kind {
	case CmdRegisterNode:
		n := cmd.RegisterNode.Node.Clone()
		stored, exists, err := readOptionalNode(view, n.UID)
		if err != nil {
			return MutationBatch{}, Result{}, err
		}
		used := view.IDUsed(UsedID{Kind: IDNode, Value: string(n.UID)})
		if exists || used {
			if exists {
				beforeNode, afterNode = nodePtr(stored), nodePtr(stored)
				result.Revision = stored.Revision
			}
			result.Code = CodeConflict
		} else {
			result.NodeUID, result.Revision = n.UID, n.Revision
			afterNode = nodePtr(n)
			batch.NodeWrites = []NodeRecord{n.Clone()}
			batch.UsedIDWrites = append(batch.UsedIDWrites, UsedID{Kind: IDNode, Value: string(n.UID)})
		}
	case CmdUpdateNodeEndpoints:
		in := cmd.UpdateNodeEndpoints
		n, exists, err := readOptionalNode(view, in.NodeUID)
		if err != nil {
			return MutationBatch{}, Result{}, err
		}
		result.NodeUID = in.NodeUID
		if !exists {
			if view.IDUsed(UsedID{Kind: IDNode, Value: string(in.NodeUID)}) {
				return MutationBatch{}, Result{}, invalidView("Node 永久 ID 存在但記錄缺失: %q", in.NodeUID)
			}
			result.Code = CodeNotFound
			break
		}
		result.Revision = n.Revision
		beforeNode, afterNode = nodePtr(n), nodePtr(n)
		switch {
		case n.Revision != in.ExpectedRevision:
			result.Code = CodeStaleFence
		case n.State == NodeRemoved:
			result.Code = CodeInvalidState
		case n.Revision == ^uint64(0):
			result.Code = CodeConflict
		default:
			n.Endpoints, n.Binding = in.Endpoints, in.Binding
			n.Revision++
			result.Code, result.Revision = CodeApplied, n.Revision
			batch.NodeWrites = []NodeRecord{n.Clone()}
			beforeNode, afterNode = nodePtr(*beforeNode), nodePtr(n)
		}
	case CmdCreateQueue:
		in := cmd.CreateQueue
		q := in.Definition.Clone()
		result.QueueUID = q.UID
		gatesEnabled, err := catalogEnrollmentGatesEnabled(view)
		if err != nil {
			return MutationBatch{}, Result{}, err
		}
		if gatesEnabled {
			invalidPlacement, err := hasInvalidCreateQueuePlacement(view, in.Partitions)
			if err != nil {
				return MutationBatch{}, Result{}, err
			}
			if invalidPlacement {
				result.Code = CodeInvalidState
				break
			}
		}
		if err := checkCreateQueue(view, q, in.Partitions); err != nil {
			return MutationBatch{}, Result{}, err
		}
		code, oldQ, err := classifyQueueCreation(view, q, in.Partitions)
		if err != nil {
			return MutationBatch{}, Result{}, err
		}
		result.Code = code
		if oldQ != nil {
			beforeQueue, afterQueue = queuePtr(*oldQ), queuePtr(*oldQ)
			result.Revision = oldQ.Revision
		}
		if code == CodeApplied {
			result.Revision = q.Revision
			afterQueue = queuePtr(q)
			batch.QueueWrites = []QueueDefinition{q.Clone()}
			batch.NameWrites = []NameMapping{{Name: q.Name, QueueUID: q.UID}}
			batch.UsedIDWrites = append(batch.UsedIDWrites, UsedID{Kind: IDQueue, Value: string(q.UID)})
			for _, p := range in.Partitions {
				part := p.Clone()
				batch.PartitionWrites = append(batch.PartitionWrites, part)
				batch.UsedIDWrites = append(batch.UsedIDWrites,
					UsedID{Kind: IDPartition, Value: string(part.UID)},
					UsedID{Kind: IDOwnerGroup, Value: string(part.OwnerGroupUID)},
				)
				for _, r := range part.Replicas {
					batch.UsedIDWrites = append(batch.UsedIDWrites, UsedID{Kind: IDReplica, Value: strconv.FormatUint(r.ReplicaID, 10)})
				}
			}
		}
	case CmdUpdateQueuePolicy:
		in := cmd.UpdateQueuePolicy
		result.QueueUID = in.QueueUID
		q, exists, err := readOptionalQueueGraph(view, in.QueueUID)
		if err != nil {
			return MutationBatch{}, Result{}, err
		}
		if !exists {
			if view.IDUsed(UsedID{Kind: IDQueue, Value: string(in.QueueUID)}) {
				return MutationBatch{}, Result{}, invalidView("Queue 永久 ID 存在但記錄缺失: %q", in.QueueUID)
			}
			result.Code = CodeNotFound
			break
		}
		result.Revision = q.Revision
		beforeQueue, afterQueue = queuePtr(q), queuePtr(q)
		switch {
		case q.Revision != in.ExpectedRevision:
			result.Code = CodeStaleFence
		case q.Mode == queue.ModeDeleted:
			result.Code = CodeInvalidState
		case q.Revision == ^uint64(0) || q.Policy.PolicyVersion == ^uint64(0):
			result.Code = CodeConflict
		case in.Policy.PolicyVersion != q.Policy.PolicyVersion+1:
			result.Code = CodeStaleFence
		default:
			q.Policy = in.Policy
			q.Revision++
			result.Code, result.Revision = CodeApplied, q.Revision
			batch.QueueWrites = []QueueDefinition{q.Clone()}
			beforeQueue, afterQueue = queuePtr(*beforeQueue), queuePtr(q)
		}
	}
	batch, result = adminBatch(batch, meta, cmd, ctx, fingerprint, result, beforeNode, afterNode, beforeQueue, afterQueue)
	if err := evolveNodeCatalogMutation(view, &batch); err != nil {
		return MutationBatch{}, Result{}, err
	}
	result = batch.AuditWrites[0].Result
	if err := batch.Validate(); err != nil {
		return MutationBatch{}, Result{}, invalidView("Reducer 生成了不合法 mutation: %v", err)
	}
	return batch.Clone(), result, nil
}

func checkCreateQueue(view ReadView, q QueueDefinition, partitions []PartitionDefinition) error {
	for _, p := range partitions {
		for _, r := range p.Replicas {
			n, found, err := readOptionalNode(view, r.NodeUID)
			if err != nil {
				return err
			}
			if found {
				if n.UID != r.NodeUID {
					return invalidView("Node key 与记录 UID 不一致: %q", r.NodeUID)
				}
			}
			if !found && view.IDUsed(UsedID{Kind: IDNode, Value: string(r.NodeUID)}) {
				return invalidView("Replica Node 永久 ID 存在但记录缺失: %q", r.NodeUID)
			}
		}
	}
	return nil
}

func classifyQueueCreation(view ReadView, q QueueDefinition, partitions []PartitionDefinition) (ResultCode, *QueueDefinition, error) {
	conflict := false
	missingNode, removedNode := false, false
	var oldQueue *QueueDefinition
	if existing, found, err := readOptionalQueueGraph(view, q.UID); err != nil {
		return "", nil, err
	} else if found {
		conflict = true
		oldQueue = queuePtr(existing)
	} else if view.IDUsed(UsedID{Kind: IDQueue, Value: string(q.UID)}) {
		conflict = true
	}
	if mapped, found := view.QueueByName(q.Name); found {
		if err := validateMetaText(string(mapped), 1, 128); err != nil {
			return "", nil, invalidView("Queue name mapping 指向无效 UID: %v", err)
		}
		existing, exists, err := readOptionalQueueGraph(view, mapped)
		if err != nil {
			return "", nil, err
		}
		if !exists || existing.Name != q.Name {
			return "", nil, invalidView("Queue name mapping 与目标记录不一致: %q", q.Name)
		}
		conflict = true
	}
	for _, p := range partitions {
		if existing, found := view.Partition(p.UID); found {
			stored, err := readPartition(view, p.UID)
			if err != nil {
				return "", nil, err
			}
			if !reflect.DeepEqual(existing, stored) {
				return "", nil, invalidView("Partition read key 与记录 UID 不一致: %q", p.UID)
			}
			conflict = true
		} else if view.IDUsed(UsedID{Kind: IDPartition, Value: string(p.UID)}) {
			conflict = true
		}
		if existing, found := view.OwnerGroupPartition(p.OwnerGroupUID); found {
			stored, err := readPartition(view, existing)
			if err != nil {
				return "", nil, err
			}
			if stored.OwnerGroupUID != p.OwnerGroupUID {
				return "", nil, invalidView("OwnerGroup 反查 key 与分区内容不一致: %q", p.OwnerGroupUID)
			}
			conflict = true
		} else if view.IDUsed(UsedID{Kind: IDOwnerGroup, Value: string(p.OwnerGroupUID)}) {
			conflict = true
		}
		for _, replica := range p.Replicas {
			if existing, found := view.ReplicaPartition(replica.ReplicaID); found {
				stored, err := readPartition(view, existing)
				if err != nil {
					return "", nil, err
				}
				foundID := false
				for _, r := range stored.Replicas {
					if r.ReplicaID == replica.ReplicaID {
						foundID = true
						break
					}
				}
				if !foundID {
					return "", nil, invalidView("Replica 反查 key 与分区内容不一致: %d", replica.ReplicaID)
				}
				conflict = true
			} else if view.IDUsed(UsedID{Kind: IDReplica, Value: strconv.FormatUint(replica.ReplicaID, 10)}) {
				conflict = true
			}
			node, found, err := readOptionalNode(view, replica.NodeUID)
			if err != nil {
				return "", nil, err
			}
			if !found {
				missingNode = true
			} else if node.State == NodeRemoved {
				removedNode = true
			}
		}
	}
	if conflict {
		return CodeConflict, oldQueue, nil
	}
	if removedNode {
		return CodeInvalidState, nil, nil
	}
	if missingNode {
		return CodeNotFound, nil, nil
	}
	return CodeApplied, nil, nil
}

func resultForCommand(cmd Command, code ResultCode, position queue.Position) Result {
	result := Result{Code: code, AppliedPosition: position}
	switch cmd.Kind {
	case CmdRegisterNode:
		result.NodeUID = cmd.RegisterNode.Node.UID
	case CmdUpdateNodeEndpoints:
		result.NodeUID = cmd.UpdateNodeEndpoints.NodeUID
	case CmdCreateQueue:
		result.QueueUID = cmd.CreateQueue.Definition.UID
	case CmdUpdateQueuePolicy:
		result.QueueUID = cmd.UpdateQueuePolicy.QueueUID
	}
	return result
}

func adminBatch(batch MutationBatch, meta StateMeta, cmd Command, ctx ApplyContext, fingerprint [32]byte, result Result, beforeNode, afterNode *NodeRecord, beforeQueue, afterQueue *QueueDefinition) (MutationBatch, Result) {
	sequence := meta.AuditSequence + 1
	result.ActionID = cmd.Admin.ActionID
	result.AuditSequence = sequence
	result.AppliedPosition = ctx.Position
	next := meta
	next.AppliedPosition = ctx.Position
	next.AuditSequence = sequence
	audit := AuditRecord{
		Sequence: sequence, Position: ctx.Position, Context: *cmd.Admin, Kind: cmd.Kind,
		Fingerprint: fingerprint, BeforeNode: cloneNodePointer(beforeNode), AfterNode: cloneNodePointer(afterNode),
		BeforeQueue: cloneQueuePointer(beforeQueue), AfterQueue: cloneQueuePointer(afterQueue), Result: result,
	}
	batch.MetaWrite = &next
	batch.AuditWrites = []AuditRecord{audit}
	batch.ActionWrites = []ActionReceipt{{ActionID: cmd.Admin.ActionID, Fingerprint: fingerprint, AuditSequence: sequence, FirstResult: result}}
	return batch, result
}

func cloneNodePointer(node *NodeRecord) *NodeRecord {
	if node == nil {
		return nil
	}
	x := node.Clone()
	return &x
}

func cloneQueuePointer(definition *QueueDefinition) *QueueDefinition {
	if definition == nil {
		return nil
	}
	x := definition.Clone()
	return &x
}

func nodePtr(node NodeRecord) *NodeRecord                  { x := node.Clone(); return &x }
func queuePtr(definition QueueDefinition) *QueueDefinition { x := definition.Clone(); return &x }

func readOptionalNode(view ReadView, id NodeUID) (NodeRecord, bool, error) {
	node, found := view.Node(id)
	if !found {
		return NodeRecord{}, false, nil
	}
	if node.UID != id || node.Validate() != nil {
		return NodeRecord{}, false, invalidView("Node key 或内容无效: %q", id)
	}
	if !view.IDUsed(UsedID{Kind: IDNode, Value: string(id)}) {
		return NodeRecord{}, false, invalidView("Node 缺少永久 UsedID: %q", id)
	}
	return node.Clone(), true, nil
}

func readOptionalQueueGraph(view ReadView, id queue.QueueUID) (QueueDefinition, bool, error) {
	definition, found := view.Queue(id)
	if !found {
		return QueueDefinition{}, false, nil
	}
	if definition.UID != id || definition.Validate() != nil {
		return QueueDefinition{}, false, invalidView("Queue key 或内容无效: %q", id)
	}
	if !view.IDUsed(UsedID{Kind: IDQueue, Value: string(id)}) {
		return QueueDefinition{}, false, invalidView("Queue 缺少永久 UsedID: %q", id)
	}
	mapped, hasName := view.QueueByName(definition.Name)
	if !hasName || mapped != id {
		return QueueDefinition{}, false, invalidView("Queue 名称映射缺失或指向错误 Queue: %q", definition.Name)
	}
	for _, pid := range definition.Partitions {
		part, found := view.Partition(pid)
		if !found {
			return QueueDefinition{}, false, invalidView("Queue 引用的 Partition 缺失: %q", pid)
		}
		if part.UID != pid || part.ValidateFor(definition) != nil {
			return QueueDefinition{}, false, invalidView("Queue 与 Partition 关联或 key 无效: %q", pid)
		}
		if _, err := readPartition(view, pid); err != nil {
			return QueueDefinition{}, false, err
		}
	}
	return definition.Clone(), true, nil
}

func readPartition(view ReadView, id queue.PartitionUID) (PartitionDefinition, error) {
	part, found := view.Partition(id)
	if !found || part.UID != id || part.Validate() != nil {
		return PartitionDefinition{}, invalidView("Partition key 或内容无效: %q", id)
	}
	if !view.IDUsed(UsedID{Kind: IDPartition, Value: string(id)}) {
		return PartitionDefinition{}, invalidView("Partition 缺少永久 UsedID: %q", id)
	}
	definition, found, err := readQueueShallow(view, part.QueueUID)
	if err != nil {
		return PartitionDefinition{}, err
	}
	if !found || part.ValidateFor(definition) != nil {
		return PartitionDefinition{}, invalidView("Partition 的 Queue 关联无效: %q", id)
	}
	if !view.IDUsed(UsedID{Kind: IDOwnerGroup, Value: string(part.OwnerGroupUID)}) {
		return PartitionDefinition{}, invalidView("Partition OwnerGroup 缺少永久 UsedID: %q", part.OwnerGroupUID)
	}
	reverse, ok := view.OwnerGroupPartition(part.OwnerGroupUID)
	if !ok || reverse != id {
		return PartitionDefinition{}, invalidView("OwnerGroup 反查与 Partition 库不一致: %q", part.OwnerGroupUID)
	}
	for _, replica := range part.Replicas {
		if !view.IDUsed(UsedID{Kind: IDReplica, Value: strconv.FormatUint(replica.ReplicaID, 10)}) {
			return PartitionDefinition{}, invalidView("Replica 缺少永久 UsedID: %d", replica.ReplicaID)
		}
		indexed, ok := view.ReplicaPartition(replica.ReplicaID)
		if !ok || indexed != id {
			return PartitionDefinition{}, invalidView("Replica 反查与 Partition 库不一致: %d", replica.ReplicaID)
		}
		if _, found, err := readOptionalNode(view, replica.NodeUID); err != nil {
			return PartitionDefinition{}, err
		} else if !found {
			return PartitionDefinition{}, invalidView("Partition 引用的 Node 缺失: %q", replica.NodeUID)
		}
	}
	return part.Clone(), nil
}

func readQueueShallow(view ReadView, id queue.QueueUID) (QueueDefinition, bool, error) {
	definition, found := view.Queue(id)
	if !found {
		return QueueDefinition{}, false, nil
	}
	if definition.UID != id || definition.Validate() != nil {
		return QueueDefinition{}, false, invalidView("Queue key 或内容无效: %q", id)
	}
	if !view.IDUsed(UsedID{Kind: IDQueue, Value: string(id)}) {
		return QueueDefinition{}, false, invalidView("Queue 缺少永久 UsedID: %q", id)
	}
	mapped, ok := view.QueueByName(definition.Name)
	if !ok || mapped != id {
		return QueueDefinition{}, false, invalidView("Queue 名称映射缺失或指向错误 Queue: %q", definition.Name)
	}
	return definition.Clone(), true, nil
}

func executionOriginRejection(view ReadView, state StateMeta, cmd Command, ctx ApplyContext, fp [32]byte, code ResultCode) (MutationBatch, Result, error) {
	if cmd.Kind == CmdCreateQueue || cmd.Kind == CmdUpdateQueuePolicy {
		result := resultForCommand(cmd, code, ctx.Position)
		batch, outcome := adminBatch(MutationBatch{}, state, cmd, ctx, fp, result, nil, nil, nil, nil)
		return batch, outcome, nil
	}
	if cmd.Kind == CmdBeginReplicaReplacement {
		return replicaReplacementOutcome(state, cmd, ctx, fp, code, "execution origin", 0)
	}

	if cmd.Kind == CmdEnrollDataNode {
		return enrollmentOutcome(state, cmd, ctx, fp, code, nil, nil)
	}
	return reduceV3Outcome(state, cmd, ctx, fp, code, "execution origin")
}
