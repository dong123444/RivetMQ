package meta

import (
	"errors"
	"reflect"
	"sort"

	"github.com/dong123444/RivetMQ/internal/queue"
)

func reduceNewMetaCommand(view ReadView, state StateMeta, cmd Command, ctx ApplyContext, fingerprint [32]byte) (MutationBatch, Result, error) {
	if cmd.Kind == CmdBeginServiceTakeover {
		return reduceServiceTakeover(view, state, cmd, ctx, fingerprint)
	}
	if isSecurityCommand(cmd.Kind) {
		return reduceSecurityCommand(view, state, cmd, ctx, fingerprint)
	}
	sv, ok := view.(SecurityView)
	if !ok || nilReadView(sv) {
		return MutationBatch{}, Result{}, invalidView("内部服务及策略命令需要完整 SecurityView")
	}
	if batch, result, done, err := v3Replay(view, state, cmd, ctx, fingerprint); done || err != nil {
		return batch, result, err
	}
	switch cmd.Kind {
	case CmdRegisterService, CmdRecordServiceInstall, CmdRecordServiceStop:
		return reduceServiceCommand(sv, state, cmd, ctx, fingerprint)
	case CmdUpdateQueuePolicyRollout, CmdRecordPolicyObservation:
		return reducePolicyWorkflowCommand(sv, state, cmd, ctx, fingerprint)
	default:
		return MutationBatch{}, Result{}, invalidCommand(errors.New("未知 v3 命令"))
	}
}

func reduceV3Outcome(meta StateMeta, cmd Command, ctx ApplyContext, fp [32]byte, code ResultCode, target string) (MutationBatch, Result, error) {
	return reduceV3OutcomeWithResult(meta, cmd, ctx, fp, code, target, Result{})
}

func reduceV3OutcomeWithResult(meta StateMeta, cmd Command, ctx ApplyContext, fp [32]byte, code ResultCode, target string, resultFields Result) (MutationBatch, Result, error) {
	if meta.AuditSequence == ^uint64(0) {
		return MutationBatch{}, Result{}, invalidView("AuditSequence 溢出")
	}
	result := resultFields
	result.Code, result.ActionID, result.AuditSequence, result.AppliedPosition = code, cmd.Admin.ActionID, meta.AuditSequence+1, ctx.Position
	outcome := V3OutcomeSummary{Kind: cmd.Kind, Target: target, Code: code}
	next := meta
	next.AppliedPosition = ctx.Position
	next.AuditSequence++
	audit := AuditRecord{Sequence: next.AuditSequence, Position: ctx.Position, Context: *cmd.Admin, Kind: cmd.Kind, Fingerprint: fp, ServiceRequest: ServiceControlRequestFromCommand(cmd), Outcome: &outcome, Result: result}
	b := MutationBatch{MetaWrite: &next, AuditWrites: []AuditRecord{audit}, ActionWrites: []ActionReceipt{{ActionID: cmd.Admin.ActionID, Fingerprint: fp, AuditSequence: next.AuditSequence, FirstResult: result}}}
	if err := b.Validate(); err != nil {
		return MutationBatch{}, Result{}, invalidView("v3 outcome mutation 无效: %v", err)
	}
	return b.Clone(), result, nil
}

func reducePolicyWorkflowOutcome(meta StateMeta, cmd Command, ctx ApplyContext, fp [32]byte, code ResultCode, target string, queueUID queue.QueueUID, revision uint64) (MutationBatch, Result, error) {
	return reduceV3OutcomeWithResult(meta, cmd, ctx, fp, code, target, Result{QueueUID: queueUID, Revision: revision})
}

func v3Replay(view ReadView, meta StateMeta, cmd Command, ctx ApplyContext, fp [32]byte) (MutationBatch, Result, bool, error) {
	if receipt, ok := view.Action(cmd.Admin.ActionID); ok {
		if receipt.ActionID != cmd.Admin.ActionID || receipt.AuditSequence == 0 || receipt.AuditSequence > meta.AuditSequence {
			return MutationBatch{}, Result{}, true, invalidView("v3 ActionReceipt 无效")
		}
		audit, found := view.Audit(receipt.AuditSequence)
		if !found || audit.Fingerprint != receipt.Fingerprint || audit.Result != receipt.FirstResult || audit.Context.ActionID != receipt.ActionID {
			return MutationBatch{}, Result{}, true, invalidView("v3 ActionReceipt 与 Audit 不匹配")
		}
		if err := validateStoredAudit(audit, meta); err != nil {
			return MutationBatch{}, Result{}, true, err
		}
		if receipt.Fingerprint != fp {
			b, r, e := reduceV3ActionConflict(view, meta, cmd, ctx, fp)
			return b, r, true, e
		}
		if err := validateAuditMatchesCommand(audit, cmd, receipt.FirstResult); err != nil {
			return MutationBatch{}, Result{}, true, err
		}
		if err := validateReplayTarget(view, cmd, receipt.FirstResult); err != nil {
			return MutationBatch{}, Result{}, true, err
		}
		result := receipt.FirstResult
		if result.Code == CodeApplied {
			result.Code = CodeAlreadyApplied
		}
		next := meta
		next.AppliedPosition = ctx.Position
		b := MutationBatch{MetaWrite: &next}
		return b, result, true, nil
	}
	return MutationBatch{}, Result{}, false, nil
}

func reduceServiceCommand(view SecurityView, meta StateMeta, cmd Command, ctx ApplyContext, fp [32]byte) (MutationBatch, Result, error) {
	if meta.AuditSequence == ^uint64(0) {
		return MutationBatch{}, Result{}, invalidView("AuditSequence 溢出")
	}
	// 服务历史由分页/恢复路径验证；单条服务命令只读取它实际引用的实例，
	// 避免历史闭合增长后每次登记/回执都被全历史预算阻断。
	readInstance := func(id ServiceInstanceID) (ServiceInstanceRecord, bool, error) {
		s, exists := view.ServiceInstance(id)
		if !exists {
			return ServiceInstanceRecord{}, false, nil
		}
		if err := s.Validate(); err != nil {
			return ServiceInstanceRecord{}, false, invalidView("服务实例损坏: %v", err)
		}
		if s.ClusterUID != meta.ClusterUID || s.ID != id {
			return ServiceInstanceRecord{}, false, invalidView("服务实例身份或集群不匹配")
		}
		return s.Clone(), true, nil
	}
	var before, after *ServiceInstanceRecord
	code := CodeApplied
	var write *ServiceInstanceRecord
	var err error
	switch cmd.Kind {
	case CmdRegisterService:
		in := cmd.RegisterService
		id := in.Instance
		if err := VerifyServiceRegistrationProof(meta.ClusterUID, *in); err != nil {
			return reduceV3Outcome(meta, cmd, ctx, fp, CodeInvalidState, string(id.NodeUID))
		}
		if n, exists := view.Node(id.NodeUID); !exists {
			return reduceV3Outcome(meta, cmd, ctx, fp, CodeNotFound, string(id.NodeUID))
		} else if n.State != NodeActive {
			return reduceV3Outcome(meta, cmd, ctx, fp, CodeInvalidState, string(id.NodeUID))
		}
		if !serviceClaimIsCurrent(view, meta, in.Claim) {
			return reduceV3Outcome(meta, cmd, ctx, fp, CodeStaleFence, string(id.NodeUID))
		}
		previous, exists, readErr := readInstance(id)
		if readErr != nil {
			return MutationBatch{}, Result{}, readErr
		}
		if exists {
			old := previous.Clone()
			before = &old
			if previous.PublicKey != in.PublicKey {
				code = CodeConflict
			} else {
				code = CodeConflict
			}
		} else {
			// 兼容尚未接入 ActiveServiceBudgetView 的纯内存历史视图；
			// 持久化 apply 必须实现该接口并由活动索引裁决，不能扫描全历史。
			if _, bounded := view.(ServiceActiveBudgetView); !bounded {
				services, e := view.ServiceInstances()
				if e != nil {
					return MutationBatch{}, Result{}, invalidView("服务实例数量检查失败: %v", e)
				}
				if len(services) >= maxServiceInstances {
					return reduceV3Outcome(meta, cmd, ctx, fp, CodeConflict, string(id.NodeUID))
				}
			}
			r := ServiceInstanceRecord{ClusterUID: meta.ClusterUID, ID: id, PublicKey: in.PublicKey, RegisteredPosition: ctx.Position}
			write = &r
			x := r.Clone()
			after = &x
		}
	case CmdRecordServiceInstall:
		r := cmd.RecordServiceInstall.Receipt
		if err := VerifyServiceInstallReceipt(r); err != nil {
			return reduceV3Outcome(meta, cmd, ctx, fp, CodeInvalidState, string(r.Instance.NodeUID))
		}
		old, exists, readErr := readInstance(r.Instance)
		if readErr != nil {
			return MutationBatch{}, Result{}, readErr
		}
		if !exists {
			return reduceV3Outcome(meta, cmd, ctx, fp, CodeNotFound, string(r.Instance.NodeUID))
		}
		if r.ClusterUID != meta.ClusterUID || r.PublicKey != old.PublicKey {
			return reduceV3Outcome(meta, cmd, ctx, fp, CodeInvalidState, string(r.Instance.NodeUID))
		}
		if r.ReadIndex < old.RegisteredPosition.Index || r.ReadIndex > ctx.Position.Index || r.AppliedIndex > ctx.Position.Index || r.CommitIndex > ctx.Position.Index {
			return reduceV3Outcome(meta, cmd, ctx, fp, CodeStaleFence, string(r.Instance.NodeUID))
		}
		security, ok := view.Security()
		if !ok {
			return MutationBatch{}, Result{}, invalidView("安全状态缺失")
		}
		epoch, found := view.Epoch(r.SecurityEpoch)
		if !found || epoch.Digest != r.SecurityDigest || epoch.Position.Index > r.ReadIndex {
			return reduceV3Outcome(meta, cmd, ctx, fp, CodeStaleFence, string(r.Instance.NodeUID))
		}
		if old.Stop != nil {
			return reduceV3Outcome(meta, cmd, ctx, fp, CodeInvalidState, string(r.Instance.NodeUID))
		}
		if !serviceClaimIsCurrent(view, meta, r.Claim) {
			return reduceV3Outcome(meta, cmd, ctx, fp, CodeStaleFence, string(r.Instance.NodeUID))
		}

		original, originErr := registeredServiceClaimMatches(view, meta, old, r.Claim)
		if originErr != nil {
			return MutationBatch{}, Result{}, originErr
		}
		if !original {
			return reduceV3Outcome(meta, cmd, ctx, fp, CodeStaleFence, string(r.Instance.NodeUID))
		}
		if r.Use == AuthorityData {
			lifecycle := view.(ServiceLifecycleView)
			ledger, _ := lifecycle.ServiceGrantLedger(r.Instance)
			grant, exists := lifecycle.ServiceDataGrant(ledger.Latest.ActionID)
			floor, witnessed := ServiceDataWitnessReadFloor(ledger, grant)
			if !exists || !witnessed || r.ReadIndex < floor || grant.SecurityEpoch != security.Epoch || grant.SecurityDigest != security.Digest || r.SecurityEpoch != grant.SecurityEpoch || r.SecurityDigest != grant.SecurityDigest {
				return reduceV3Outcome(meta, cmd, ctx, fp, CodeStaleFence, string(r.Instance.NodeUID))
			}
		}
		previous := old.Installation(r.Use)
		if previous != nil && (r.SecurityEpoch < previous.SecurityEpoch || r.ReadIndex < previous.ReadIndex) {
			return reduceV3Outcome(meta, cmd, ctx, fp, CodeStaleFence, string(r.Instance.NodeUID))
		}
		if r.SecurityEpoch > security.Epoch {
			return reduceV3Outcome(meta, cmd, ctx, fp, CodeStaleFence, string(r.Instance.NodeUID))
		}
		if previous != nil && reflect.DeepEqual(*previous, r) {
			return reduceV3Outcome(meta, cmd, ctx, fp, CodeConflict, string(r.Instance.NodeUID))
		}
		prior := old.Clone()
		before = &prior
		o := old.Clone()
		if r.Use == AuthorityManagement {
			o.ManagementInstall = ptrInstall(r)
		} else {
			o.DataInstall = ptrInstall(r)
		}
		write = &o
		x := o.Clone()
		after = &x
	case CmdRecordServiceStop:
		r := cmd.RecordServiceStop.Receipt
		if err := VerifyServiceStopReceipt(r); err != nil {
			return reduceV3Outcome(meta, cmd, ctx, fp, CodeInvalidState, string(r.Instance.NodeUID))
		}
		old, exists, readErr := readInstance(r.Instance)
		if readErr != nil {
			return MutationBatch{}, Result{}, readErr
		}
		if !exists {
			return reduceV3Outcome(meta, cmd, ctx, fp, CodeNotFound, string(r.Instance.NodeUID))
		}
		if r.ClusterUID != meta.ClusterUID || r.Claim.MetaGroupUID != meta.MetaGroupUID || r.PublicKey != old.PublicKey || r.ReadIndex < old.RegisteredPosition.Index || r.ReadIndex > ctx.Position.Index {
			if r.ClusterUID != meta.ClusterUID || r.Claim.MetaGroupUID != meta.MetaGroupUID || r.PublicKey != old.PublicKey {
				return reduceV3Outcome(meta, cmd, ctx, fp, CodeInvalidState, string(r.Instance.NodeUID))
			}
			return reduceV3Outcome(meta, cmd, ctx, fp, CodeStaleFence, string(r.Instance.NodeUID))
		}
		original, originErr := registeredServiceClaimMatches(view, meta, old, r.Claim)
		if originErr != nil {
			return MutationBatch{}, Result{}, originErr
		}
		if !original {
			return reduceV3Outcome(meta, cmd, ctx, fp, CodeStaleFence, string(r.Instance.NodeUID))
		}
		prior := old.Clone()
		before = &prior
		o := old.Clone()
		if old.Stop != nil {
			return reduceV3Outcome(meta, cmd, ctx, fp, CodeInvalidState, string(r.Instance.NodeUID))
		} else {
			o.Stop = ptrStop(r)
			write = &o
			x := o.Clone()
			after = &x
		}
	}
	var enforcementUpdates []EnforcementRecord
	if write != nil && (cmd.Kind == CmdRecordServiceInstall || cmd.Kind == CmdRecordServiceStop) {
		var install *ServiceInstallReceipt
		var stop *ServiceStopReceipt
		if cmd.Kind == CmdRecordServiceInstall {
			install = ptrInstall(cmd.RecordServiceInstall.Receipt)
		}
		if write.Stop != nil {
			stop = write.Stop
		}
		enforcementUpdates, err = advanceEnforcements(view, write.ID, install, stop)
		if err != nil {
			return MutationBatch{}, Result{}, invalidView("推进 enforcement 失败: %v", err)
		}
	}
	result := Result{Code: code, ActionID: cmd.Admin.ActionID, AuditSequence: meta.AuditSequence + 1, AppliedPosition: ctx.Position}
	next := meta
	next.AppliedPosition = ctx.Position
	next.AuditSequence++
	audit := AuditRecord{Sequence: next.AuditSequence, Position: ctx.Position, Context: *cmd.Admin, Kind: cmd.Kind, Fingerprint: fp, ServiceRequest: ServiceControlRequestFromCommand(cmd), BeforeService: before, AfterService: after, Result: result}
	if len(enforcementUpdates) > 0 {
		audit.AfterEnforcements = enforcementUpdates
	}
	batch := MutationBatch{MetaWrite: &next, AuditWrites: []AuditRecord{audit}, ActionWrites: []ActionReceipt{{ActionID: cmd.Admin.ActionID, Fingerprint: fp, AuditSequence: next.AuditSequence, FirstResult: result}}}
	if write != nil {
		batch.ServiceWrites = []ServiceInstanceRecord{*write}
	}
	if len(enforcementUpdates) > 0 {
		batch.EnforcementWrites = enforcementUpdates
	}
	if err := evolveEnrollmentManagement(view, &batch, cmd); err != nil {
		return MutationBatch{}, Result{}, err
	}
	if err := batch.Validate(); err != nil {
		return MutationBatch{}, Result{}, invalidView("service reducer mutation 无效: %v", err)
	}
	if allowed, err := CheckActiveServiceBudget(view, batch); err != nil {
		return MutationBatch{}, Result{}, invalidView("service活动闭包预算检查失败: %v", err)
	} else if !allowed {
		return reduceV3Outcome(view.Meta(), cmd, ctx, fp, CodeResourceLimit, "活动服务闭包容量")
	}
	return batch.Clone(), result, nil
}
func ptrInstall(r ServiceInstallReceipt) *ServiceInstallReceipt { x := r.Clone(); return &x }
func ptrStop(r ServiceStopReceipt) *ServiceStopReceipt          { x := r.Clone(); return &x }

func reducePolicyWorkflowCommand(view SecurityView, meta StateMeta, cmd Command, ctx ApplyContext, fp [32]byte) (MutationBatch, Result, error) {
	if meta.AuditSequence == ^uint64(0) {
		return MutationBatch{}, Result{}, invalidView("AuditSequence 溢出")
	}
	var queueBefore, queueAfter *QueueDefinition
	var rollout *PolicyRolloutRecord
	var result Result
	switch cmd.Kind {
	case CmdUpdateQueuePolicyRollout:
		in := cmd.UpdateQueuePolicyRollout
		pv, ok := view.(PolicyRolloutView)
		if !ok {
			return MutationBatch{}, Result{}, invalidView("策略 rollout 创建要求完整 PolicyRolloutView")
		}
		pending, err := pv.PendingPolicyRollouts()
		if err != nil {
			return MutationBatch{}, Result{}, invalidView("策略 rollout 无法完整枚举: %v", err)
		}
		if len(pending) > maxPendingEnforcements {
			return MutationBatch{}, Result{}, invalidView("待处理策略 rollout 超出数量上限")
		}
		sort.Slice(pending, func(i, j int) bool { return pending[i].ActionID < pending[j].ActionID })
		for i := range pending {
			if err := pending[i].Validate(); err != nil || pending[i].Status() != WorkflowPending {
				return MutationBatch{}, Result{}, invalidView("PendingPolicyRollouts 含损坏或已完成记录")
			}
			if i > 0 && pending[i-1].ActionID == pending[i].ActionID {
				return MutationBatch{}, Result{}, invalidView("PendingPolicyRollouts 含重复 ActionID")
			}
		}
		q, found, err := readOptionalQueueGraph(view, in.QueueUID)
		if err != nil {
			return MutationBatch{}, Result{}, err
		}
		if !found {
			return reducePolicyWorkflowOutcome(meta, cmd, ctx, fp, CodeNotFound, string(in.QueueUID), in.QueueUID, 0)
		}
		if q.Revision != in.ExpectedRevision || q.Mode == queue.ModeDeleted || q.Revision == ^uint64(0) || q.Policy.PolicyVersion == ^uint64(0) || in.Policy.PolicyVersion != q.Policy.PolicyVersion+1 {
			return reducePolicyWorkflowOutcome(meta, cmd, ctx, fp, CodeConflict, string(in.QueueUID), q.UID, q.Revision)
		}
		if len(pending) >= maxPendingEnforcements {
			return reducePolicyWorkflowOutcome(meta, cmd, ctx, fp, CodeConflict, string(in.QueueUID), q.UID, q.Revision)
		}
		result = Result{Code: CodeApplied, ActionID: cmd.Admin.ActionID, AuditSequence: meta.AuditSequence + 1, AppliedPosition: ctx.Position, QueueUID: in.QueueUID, Revision: q.Revision}
		old := q.Clone()
		queueBefore = &old
		q.Policy = in.Policy
		q.Revision++
		result.Revision = q.Revision
		queueAfter = &q
		targets := make([]PolicyTarget, 0, len(q.Partitions))
		for _, pid := range q.Partitions {
			p, err := readPartition(view, pid)
			if err != nil {
				return MutationBatch{}, Result{}, err
			}
			targets = append(targets, PolicyTarget{PartitionUID: pid, OwnerGroupUID: p.OwnerGroupUID})
		}
		if len(targets) > maxWorkflowTargets {
			return MutationBatch{}, Result{}, invalidView("rollout partition targets 超出上限")
		}
		d := policyDigest(in.Policy)
		record := PolicyRolloutRecord{ActionID: cmd.Admin.ActionID, Revision: 1, QueueUID: q.UID, DefinitionRevision: q.Revision, PolicyDigest: d, CommitPosition: ctx.Position, Targets: targets}
		rollout = &record
	case CmdRecordPolicyObservation:
		in := cmd.RecordPolicyObservation
		obs := in.Observation
		if err := VerifyPolicyObservation(obs); err != nil {
			return reduceV3Outcome(meta, cmd, ctx, fp, CodeInvalidState, string(obs.PartitionUID))
		}
		record, found := view.PolicyRollout(in.ActionID)
		if !found {
			return reduceV3Outcome(meta, cmd, ctx, fp, CodeNotFound, string(in.ActionID))
		}
		if err := record.Validate(); err != nil {
			return MutationBatch{}, Result{}, invalidView("策略 rollout 损坏: %v", err)
		}
		if obs.ClusterUID != meta.ClusterUID || obs.Claim.MetaGroupUID != meta.MetaGroupUID || obs.QueueUID != record.QueueUID || obs.DefinitionRevision != record.DefinitionRevision || obs.PolicyDigest != record.PolicyDigest || obs.MetaReadIndex < record.CommitPosition.Index || obs.MetaReadIndex > ctx.Position.Index {
			return reducePolicyWorkflowOutcome(meta, cmd, ctx, fp, CodeStaleFence, string(obs.PartitionUID), record.QueueUID, record.DefinitionRevision)
		}
		instance := obs.Claim.Instance
		service, exists := view.ServiceInstance(instance)
		if !exists || service.PublicKey != obs.PublicKey || service.Stop != nil {
			return reducePolicyWorkflowOutcome(meta, cmd, ctx, fp, CodeInvalidState, string(instance.NodeUID), record.QueueUID, record.DefinitionRevision)
		}
		original, originErr := registeredServiceClaimMatches(view, meta, service, obs.Claim)
		if originErr != nil {
			return MutationBatch{}, Result{}, originErr
		}
		if !original || !serviceClaimIsCurrent(view, meta, obs.Claim) {
			return reducePolicyWorkflowOutcome(meta, cmd, ctx, fp, CodeStaleFence, string(instance.NodeUID), record.QueueUID, record.DefinitionRevision)
		}
		var index = -1
		for i, t := range record.Targets {
			if t.PartitionUID == obs.PartitionUID && t.OwnerGroupUID == obs.OwnerGroupUID {
				index = i
				break
			}
		}
		if index < 0 {
			return reducePolicyWorkflowOutcome(meta, cmd, ctx, fp, CodeNotFound, string(obs.PartitionUID), record.QueueUID, record.DefinitionRevision)
		}
		part, err := readPartition(view, obs.PartitionUID)
		if err != nil {
			return MutationBatch{}, Result{}, err
		}
		voter := false
		for _, replica := range part.Replicas {
			if replica.NodeUID == obs.NodeUID && replica.ReplicaID == obs.ReplicaID {
				voter = true
				break
			}
		}
		if !voter {
			return reducePolicyWorkflowOutcome(meta, cmd, ctx, fp, CodeInvalidState, string(instance.NodeUID), record.QueueUID, record.DefinitionRevision)
		}
		if record.Targets[index].Observation != nil {
			if reflect.DeepEqual(*record.Targets[index].Observation, obs) {
				return reducePolicyWorkflowOutcome(meta, cmd, ctx, fp, CodeConflict, string(obs.PartitionUID), record.QueueUID, record.DefinitionRevision)
			}
			return reducePolicyWorkflowOutcome(meta, cmd, ctx, fp, CodeConflict, string(obs.PartitionUID), record.QueueUID, record.DefinitionRevision)
		}
		record.Targets[index].Observation = ptrObservation(obs)
		record.Revision++
		rollout = &record
		result = Result{Code: CodeApplied, ActionID: cmd.Admin.ActionID, AuditSequence: meta.AuditSequence + 1, AppliedPosition: ctx.Position, QueueUID: obs.QueueUID, Revision: obs.DefinitionRevision}
	}
	next := meta
	next.AppliedPosition = ctx.Position
	next.AuditSequence++
	audit := AuditRecord{Sequence: next.AuditSequence, Position: ctx.Position, Context: *cmd.Admin, Kind: cmd.Kind, Fingerprint: fp, ServiceRequest: ServiceControlRequestFromCommand(cmd), BeforeQueue: queueBefore, AfterQueue: queueAfter, AfterPolicyRollout: rollout, Result: result}
	batch := MutationBatch{MetaWrite: &next, AuditWrites: []AuditRecord{audit}, ActionWrites: []ActionReceipt{{ActionID: cmd.Admin.ActionID, Fingerprint: fp, AuditSequence: next.AuditSequence, FirstResult: result}}}
	if queueAfter != nil {
		batch.QueueWrites = []QueueDefinition{queueAfter.Clone()}
	}
	if rollout != nil && result.Code == CodeApplied {
		batch.PolicyRolloutWrites = []PolicyRolloutRecord{rollout.Clone()}
	}
	if err := batch.Validate(); err != nil {
		return MutationBatch{}, Result{}, invalidView("policy workflow mutation 无效: %v", err)
	}
	return batch.Clone(), result, nil
}
func ptrObservation(o PolicyObservation) *PolicyObservation { x := o.Clone(); return &x }

var _ = reflect.DeepEqual

func reduceServiceTakeover(view ReadView, state StateMeta, cmd Command, ctx ApplyContext, fp [32]byte) (MutationBatch, Result, error) {
	if state.AuditSequence == ^uint64(0) {
		return MutationBatch{}, Result{}, invalidView("AuditSequence溢出")
	}
	in := cmd.BeginServiceTakeover
	if prior, found := view.Action(cmd.Admin.ActionID); found {
		if prior.Fingerprint == fp {
			b, r, _, e := v3Replay(view, state, cmd, ctx, fp)
			return b, r, e
		}
		if prior.ActionID != cmd.Admin.ActionID || prior.Fingerprint == ([32]byte{}) || prior.AuditSequence == 0 || prior.AuditSequence > state.AuditSequence || prior.FirstResult.ActionID != prior.ActionID {
			return MutationBatch{}, Result{}, invalidView("会话冲突原回执损坏")
		}
		original, found := view.Audit(prior.AuditSequence)
		if !found || validateStoredAudit(original, state) != nil || original.Sequence != prior.AuditSequence || original.Context.ActionID != prior.ActionID || original.Fingerprint != prior.Fingerprint || original.Result != prior.FirstResult {
			return MutationBatch{}, Result{}, invalidView("会话冲突原审计损坏")
		}
		next := state
		next.AppliedPosition = ctx.Position
		next.AuditSequence++
		result := Result{Code: CodeConflict, ActionID: cmd.Admin.ActionID, AuditSequence: next.AuditSequence, AppliedPosition: ctx.Position}
		request := in.Clone()
		audit := AuditRecord{Sequence: next.AuditSequence, Position: ctx.Position, Context: *cmd.Admin, Kind: cmd.Kind, Fingerprint: fp, ServiceRequest: ServiceControlRequestFromCommand(cmd), Result: result, ServiceSessionRequest: &request, ActionConflict: &ActionConflictSummary{ActionID: cmd.Admin.ActionID, OriginalFingerprint: prior.Fingerprint, AttemptedFingerprint: fp}}
		batch := MutationBatch{MetaWrite: &next, AuditWrites: []AuditRecord{audit}}
		if e := batch.Validate(); e != nil {
			return MutationBatch{}, Result{}, invalidView("会话冲突候选无效: %v", e)
		}
		return batch, result, nil
	}
	sessions, ok := view.(ServiceSessionView)
	if !ok {
		return MutationBatch{}, Result{}, invalidView("接管需要ServiceSessionView")
	}
	previous, found := sessions.ServiceSession(in.NodeUID)
	if found && (previous.Validate() != nil || previous.NodeUID != in.NodeUID || previous.ClusterUID != state.ClusterUID || previous.ClaimPosition.Compare(state.AppliedPosition) > 0) {
		return MutationBatch{}, Result{}, invalidView("当前会话记录损坏")
	}
	var before, after *ServiceSessionRecord
	if found {
		v := previous
		before = &v
	}
	code := CodeApplied
	node, exists := view.Node(in.NodeUID)
	catalog, ok := view.(CatalogView)
	if !exists {
		code = CodeNotFound
	} else if !ok {
		return MutationBatch{}, Result{}, invalidView("接管需要CatalogView")
	} else {
		attrs, present := catalog.CatalogAttributes(in.NodeUID)
		if node.Validate() != nil || !present || attrs.Validate() != nil || attrs.NodeUID != node.UID || attrs.NodeRevision != node.Revision || attrs.Roles == 0 || attrs.Roles&^catalogKnownRoles != 0 {
			return MutationBatch{}, Result{}, invalidView("当前节点属性损坏或缺失")
		}
		if node.State != NodeActive {
			code = CodeInvalidState
		} else if in.Receipt.Revision != node.Revision || in.Receipt.Endpoints != node.Endpoints || in.Receipt.Binding != node.Binding {
			code = CodeStaleFence
		} else if !found && in.ExpectedEpoch != 0 || found && (in.ExpectedEpoch != previous.Epoch || in.ExpectedBootID != previous.Instance.BootID) {
			code = CodeConflict
		} else if found && previous.Epoch == ^uint64(0) {
			code = CodeInvalidState
		}
	}
	next := state
	next.AppliedPosition = ctx.Position
	next.AuditSequence++
	result := Result{Code: code, ActionID: cmd.Admin.ActionID, AuditSequence: next.AuditSequence, AppliedPosition: ctx.Position, NodeUID: in.NodeUID}
	if before != nil {
		result.Revision = before.Epoch
	}
	request := in.Clone()
	audit := AuditRecord{Sequence: next.AuditSequence, Position: ctx.Position, Context: *cmd.Admin, Kind: cmd.Kind, Fingerprint: fp, Result: result, BeforeServiceSession: before, ServiceSessionRequest: &request}
	batch := MutationBatch{MetaWrite: &next}
	if code == CodeApplied {
		record := ServiceSessionRecord{ClusterUID: state.ClusterUID, NodeUID: in.NodeUID, Epoch: 1, Instance: ServiceInstanceID{NodeUID: in.Start.Identity.NodeUID, BootID: in.Start.Identity.BootID}, PublicKey: in.Start.PublicKey, Phase: ServiceSessionClaimed, ClaimActionID: cmd.Admin.ActionID, ClaimPosition: ctx.Position}
		if found {
			record.Epoch = previous.Epoch + 1
			record.RetiredEpoch = previous.Epoch
			record.RetiredInstance = previous.Instance
		}
		record.Instance.ServiceEpoch = record.Epoch
		after = &record
		result.Revision = record.Epoch
		audit.Result = result
		audit.AfterServiceSession = after
		batch.ServiceSessionWrites = []ServiceSessionRecord{record}
		lifecycle, ok := view.(ServiceLifecycleView)
		if !ok {
			return MutationBatch{}, Result{}, invalidView("接管需要完整ServiceLifecycleView")
		}
		claim := claimFromSession(state.MetaGroupUID, record)
		root, err := NewServiceDataLedger(claim)
		if err != nil {
			return MutationBatch{}, Result{}, err
		}
		write := ServiceLifecycleMutation{Ledgers: []ServiceDataLedger{root}}
		if found {
			previousLedger, exists := lifecycle.ServiceGrantLedger(previous.Instance)
			if !exists || previousLedger.Claim != claimFromSession(state.MetaGroupUID, previous) {
				return MutationBatch{}, Result{}, invalidView("接管前代缺原始授权账本")
			}
			frozen, retirement, status, err := FreezeServiceDataLedger(previousLedger, claim)
			if err != nil || status != CodeApplied {
				return MutationBatch{}, Result{}, invalidView("前代授权账本冻结失败: %v", err)
			}
			write.Ledgers = []ServiceDataLedger{frozen, root}
			write.Retirement = &retirement
			if len(retirement.Targets) == 0 {
				batch.EnforcementWrites, err = advanceRetirementEnforcements(view, retirement.Subject.Instance, ServiceRetirementCompletion{Digest: retirement.Digest, Position: ctx.Position})
				if err != nil {
					return MutationBatch{}, Result{}, err
				}
			}
		}
		digest, err := ServiceLifecycleMutationDigest(write)
		if err != nil {
			return MutationBatch{}, Result{}, err
		}
		audit.ServiceLifecycleDigest = digest
		batch.ServiceLifecycle = &write
	}
	batch.AuditWrites = []AuditRecord{audit}
	batch.ActionWrites = []ActionReceipt{{ActionID: cmd.Admin.ActionID, Fingerprint: fp, AuditSequence: next.AuditSequence, FirstResult: result}}
	if e := batch.Validate(); e != nil {
		return MutationBatch{}, Result{}, invalidView("会话候选无效: %v", e)
	}
	if allowed, e := CheckActiveServiceBudget(view, batch); e != nil {
		return MutationBatch{}, Result{}, invalidView("接管活动闭包预算检查失败: %v", e)
	} else if !allowed && code == CodeApplied {
		result.Code, result.Revision = CodeResourceLimit, 0
		if before != nil {
			result.Revision = before.Epoch
		}
		audit.Result, audit.AfterServiceSession, audit.ServiceLifecycleDigest = result, nil, [32]byte{}
		batch = MutationBatch{MetaWrite: &next, AuditWrites: []AuditRecord{audit}, ActionWrites: []ActionReceipt{{ActionID: cmd.Admin.ActionID, Fingerprint: fp, AuditSequence: next.AuditSequence, FirstResult: result}}}
		if err := batch.Validate(); err != nil {
			return MutationBatch{}, Result{}, err
		}
	}
	return batch.Clone(), result, nil
}
