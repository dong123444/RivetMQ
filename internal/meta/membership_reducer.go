package meta

import (
	"errors"
	"reflect"
	"sort"
	"strconv"

	"github.com/dong123444/RivetMQ/internal/queue"
)

func reduceReplicaReplacement(view MembershipView, logical StateMeta, cmd Command, ctx ApplyContext, fingerprint [32]byte) (MutationBatch, Result, error) {
	if nilReadView(view) {
		return MutationBatch{}, Result{}, invalidView("MembershipView 缺失")
	}
	if receipt, exists := view.Action(cmd.Admin.ActionID); exists {
		if receipt.ActionID != cmd.Admin.ActionID || receipt.AuditSequence == 0 || receipt.AuditSequence > logical.AuditSequence {
			return MutationBatch{}, Result{}, invalidView("成员替换 ActionReceipt key 或序号无效")
		}
		audit, found := view.Audit(receipt.AuditSequence)
		if !found || audit.Sequence != receipt.AuditSequence || audit.Context.ActionID != cmd.Admin.ActionID || audit.Fingerprint != receipt.Fingerprint || audit.Result != receipt.FirstResult {
			return MutationBatch{}, Result{}, invalidView("成员替换 ActionReceipt 与首次 Audit 链不一致")
		}
		if err := validateStoredAudit(audit, logical); err != nil {
			return MutationBatch{}, Result{}, err
		}
		if receipt.Fingerprint == fingerprint {
			if err := validateAuditMatchesCommand(audit, cmd, receipt.FirstResult); err != nil {
				return MutationBatch{}, Result{}, err
			}
			if receipt.FirstResult.Code == CodeApplied {
				stored, ok := view.ReplicaReplacement(cmd.Admin.ActionID)
				if !ok || audit.AfterReplicaReplacement == nil || !reflect.DeepEqual(stored, *audit.AfterReplicaReplacement) {
					return MutationBatch{}, Result{}, invalidView("已接纳的 replacement record 缺失或与首次 Audit 不同")
				}
				active, activeOK := view.ActiveReplicaReplacement(stored.PartitionUID)
				if !activeOK || !reflect.DeepEqual(active, stored) {
					history, ok := view.(replicaFencedView)
					if !ok {
						return MutationBatch{}, Result{}, invalidView("已接纳的 replacement 活动分区索引缺失或不匹配")
					}
					if ended, ok := history.ReplacementFenced(stored.ActionID); !ok || ended.Validate() != nil {
						return MutationBatch{}, Result{}, invalidView("已接纳的 replacement 缺少可验证终态")
					}
				}
				usedID := UsedID{Kind: IDReplica, Value: strconv.FormatUint(stored.TargetReplicaID, 10)}
				if !view.IDUsed(usedID) || view.MetaReplicaIDUsed(stored.TargetReplicaID) {
					return MutationBatch{}, Result{}, invalidView("已接纳的 replacement target 永久 ReplicaID 预留缺失或冲突")
				}
				cutover := false
				if ev, ok := view.(ReplacementExecutionView); ok {
					execution, exists := ev.ReplacementExecution(stored.ActionID)
					cutover = exists && execution.Evidence.Report.Record.Phase == queue.ReplicaMembershipSwitched
				}
				where, present := view.ReplicaPartition(stored.TargetReplicaID)
				if cutover != present || present && where != stored.PartitionUID {
					return MutationBatch{}, Result{}, invalidView("replacement target 反查与已提交的配置切换事实不符")
				}
			} else if _, ok := view.ReplicaReplacement(cmd.Admin.ActionID); ok {
				return MutationBatch{}, Result{}, invalidView("拒绝的 replacement action 意外存在记录")
			}
			result := receipt.FirstResult
			if result.Code == CodeApplied {
				result.Code = CodeAlreadyApplied
			}
			next := logical
			next.AppliedPosition = ctx.Position
			batch := MutationBatch{MetaWrite: &next}
			if err := batch.Validate(); err != nil {
				return MutationBatch{}, Result{}, invalidView("成员替换重放位置 mutation 无效: %v", err)
			}
			return batch.Clone(), result, nil
		}
		return reduceReplicaReplacementActionConflict(logical, cmd, ctx, fingerprint, receipt.Fingerprint)
	}
	if record, exists := view.ReplicaReplacement(cmd.Admin.ActionID); exists {
		if record.ActionID != cmd.Admin.ActionID || record.Validate() != nil {
			return MutationBatch{}, Result{}, invalidView("孤立 replacement record 无效")
		}
		return MutationBatch{}, Result{}, invalidView("replacement record 缺少首次 ActionReceipt")
	}
	if _, err := catalogEnrollmentGatesEnabled(view); err != nil {
		return MutationBatch{}, Result{}, err
	}
	return reduceFirstReplicaReplacement(view, logical, cmd, ctx, fingerprint)
}

func reduceReplicaReplacementActionConflict(logical StateMeta, cmd Command, ctx ApplyContext, fingerprint, original [32]byte) (MutationBatch, Result, error) {
	if logical.AuditSequence == ^uint64(0) {
		return MutationBatch{}, Result{}, invalidView("AuditSequence 溢出")
	}
	in := cmd.BeginReplicaReplacement
	sequence := logical.AuditSequence + 1
	result := Result{Code: CodeConflict, ActionID: cmd.Admin.ActionID, AuditSequence: sequence, AppliedPosition: ctx.Position, QueueUID: in.QueueUID}
	next := logical
	next.AppliedPosition, next.AuditSequence = ctx.Position, sequence
	audit := AuditRecord{
		Sequence: sequence, Position: ctx.Position, Context: *cmd.Admin, Kind: cmd.Kind, Fingerprint: fingerprint,
		ActionConflict: &ActionConflictSummary{ActionID: cmd.Admin.ActionID, OriginalFingerprint: original, AttemptedFingerprint: fingerprint}, Result: result,
	}
	batch := MutationBatch{MetaWrite: &next, AuditWrites: []AuditRecord{audit}}
	if err := batch.Validate(); err != nil {
		return MutationBatch{}, Result{}, invalidView("成员替换 ActionConflict mutation 无效: %v", err)
	}
	return batch.Clone(), result, nil
}

func reduceFirstReplicaReplacement(view MembershipView, logical StateMeta, cmd Command, ctx ApplyContext, fingerprint [32]byte) (MutationBatch, Result, error) {
	if logical.AuditSequence == ^uint64(0) {
		return MutationBatch{}, Result{}, invalidView("AuditSequence 溢出")
	}
	in := cmd.BeginReplicaReplacement
	queueDef, queueFound, err := readOptionalQueueGraph(view, in.QueueUID)
	if err != nil {
		return MutationBatch{}, Result{}, err
	}
	if !queueFound {
		if view.IDUsed(UsedID{Kind: IDQueue, Value: string(in.QueueUID)}) {
			return MutationBatch{}, Result{}, invalidView("Queue 永久 ID 存在但对象缺失: %q", in.QueueUID)
		}
		return replicaReplacementOutcome(logical, cmd, ctx, fingerprint, CodeNotFound, string(in.QueueUID), 0)
	}
	if queueDef.Revision != in.ExpectedQueueRevision || queueDef.LifecycleEpoch != in.ExpectedLifecycleEpoch {
		return replicaReplacementOutcome(logical, cmd, ctx, fingerprint, CodeStaleFence, string(queueDef.UID), queueDef.Revision)
	}
	if queueDef.Mode != queue.ModeActive || queueDef.RF != 3 || queueDef.DevelopmentSingleNode {
		return replicaReplacementOutcome(logical, cmd, ctx, fingerprint, CodeInvalidState, string(queueDef.UID), queueDef.Revision)
	}

	partition, found := view.Partition(in.PartitionUID)
	if !found {
		if view.IDUsed(UsedID{Kind: IDPartition, Value: string(in.PartitionUID)}) {
			return MutationBatch{}, Result{}, invalidView("Partition 永久 ID 存在但对象缺失: %q", in.PartitionUID)
		}
		return replicaReplacementOutcome(logical, cmd, ctx, fingerprint, CodeNotFound, string(in.PartitionUID), queueDef.Revision)
	}
	partition, err = readPartition(view, in.PartitionUID)
	if err != nil {
		return MutationBatch{}, Result{}, err
	}
	if partition.QueueUID != queueDef.UID || partition.OwnerGroupUID != in.OwnerGroupUID {
		return replicaReplacementOutcome(logical, cmd, ctx, fingerprint, CodeConflict, string(partition.UID), queueDef.Revision)
	}
	if partition.State != PartitionActive {
		return replicaReplacementOutcome(logical, cmd, ctx, fingerprint, CodeInvalidState, string(partition.UID), queueDef.Revision)
	}
	if partition.PlacementEpoch != in.ExpectedPlacementEpoch {
		return replicaReplacementOutcome(logical, cmd, ctx, fingerprint, CodeStaleFence, string(partition.UID), queueDef.Revision)
	}
	if len(partition.Replicas) != 3 {
		return replicaReplacementOutcome(logical, cmd, ctx, fingerprint, CodeInvalidState, string(partition.UID), queueDef.Revision)
	}
	oldMatches := 0
	for _, replica := range partition.Replicas {
		if replica.NodeUID == in.OldNodeUID && replica.ReplicaID == in.OldReplicaID {
			oldMatches++
		}
	}
	if oldMatches != 1 {
		return replicaReplacementOutcome(logical, cmd, ctx, fingerprint, CodeConflict, string(partition.UID), queueDef.Revision)
	}

	targetNode, targetFound, err := readOptionalNode(view, in.TargetNodeUID)
	if err != nil {
		return MutationBatch{}, Result{}, err
	}
	if !targetFound {
		if view.IDUsed(UsedID{Kind: IDNode, Value: string(in.TargetNodeUID)}) {
			return MutationBatch{}, Result{}, invalidView("target Node 永久 ID 存在但对象缺失: %q", in.TargetNodeUID)
		}
		return replicaReplacementOutcome(logical, cmd, ctx, fingerprint, CodeNotFound, string(in.TargetNodeUID), queueDef.Revision)
	}
	if targetNode.Revision != in.ExpectedTargetNodeRevision {
		return replicaReplacementOutcome(logical, cmd, ctx, fingerprint, CodeStaleFence, string(targetNode.UID), queueDef.Revision)
	}
	if targetNode.State != NodeActive {
		return replicaReplacementOutcome(logical, cmd, ctx, fingerprint, CodeInvalidState, string(targetNode.UID), queueDef.Revision)
	}
	gatesEnabled, err := catalogEnrollmentGatesEnabled(view)
	if err != nil {
		return MutationBatch{}, Result{}, err
	}
	if gatesEnabled {
		eligible, err := catalogDataNodeEligible(view, targetNode.UID)
		if err != nil {
			return MutationBatch{}, Result{}, err
		}
		if !eligible {
			return replicaReplacementOutcome(logical, cmd, ctx, fingerprint, CodeInvalidState, string(targetNode.UID), queueDef.Revision)
		}
	}
	for _, replica := range partition.Replicas {
		if replica.NodeUID == in.TargetNodeUID {
			return replicaReplacementOutcome(logical, cmd, ctx, fingerprint, CodeConflict, string(partition.UID), queueDef.Revision)
		}
	}
	if used, err := replicaReplacementIDUsed(view, in.TargetReplicaID); err != nil {
		return MutationBatch{}, Result{}, err
	} else if used {
		return replicaReplacementOutcome(logical, cmd, ctx, fingerprint, CodeConflict, string(partition.UID), queueDef.Revision)
	}
	if active, exists := view.ActiveReplicaReplacement(partition.UID); exists {
		if active.Validate() != nil || active.PartitionUID != partition.UID || active.ActionID == "" {
			return MutationBatch{}, Result{}, invalidView("Partition 活动 replacement 索引损坏")
		}
		stored, ok := view.ReplicaReplacement(active.ActionID)
		if !ok || !reflect.DeepEqual(stored, active) {
			return MutationBatch{}, Result{}, invalidView("活动 replacement 索引与记录不一致")
		}
		return replicaReplacementOutcome(logical, cmd, ctx, fingerprint, CodeConflict, string(partition.UID), queueDef.Revision)
	}
	count, err := view.ReplicaReplacementCount()
	if err != nil {
		return MutationBatch{}, Result{}, invalidView("读取 replacement 记录数量失败: %v", err)
	}
	if count > maxReplicaReplacementRecords {
		return MutationBatch{}, Result{}, invalidView("replacement 记录数量超过固定上限: %d", count)
	}
	if count == maxReplicaReplacementRecords {
		return replicaReplacementOutcome(logical, cmd, ctx, fingerprint, CodeInvalidState, string(partition.UID), queueDef.Revision)
	}
	if partition.PlacementEpoch == ^uint64(0) {
		return replicaReplacementOutcome(logical, cmd, ctx, fingerprint, CodeInvalidState, string(partition.UID), queueDef.Revision)
	}

	sourceReplicas := append([]ReplicaPlacement(nil), partition.Replicas...)
	targetReplicas := make([]ReplicaPlacement, 0, len(partition.Replicas))
	for _, replica := range partition.Replicas {
		if replica.NodeUID != in.OldNodeUID || replica.ReplicaID != in.OldReplicaID {
			targetReplicas = append(targetReplicas, replica)
		}
	}
	targetReplicas = append(targetReplicas, ReplicaPlacement{NodeUID: in.TargetNodeUID, ReplicaID: in.TargetReplicaID})
	sort.Slice(targetReplicas, func(i, j int) bool { return targetReplicas[i].ReplicaID < targetReplicas[j].ReplicaID })
	record := ReplicaReplacementRecord{
		ActionID: cmd.Admin.ActionID, AttemptID: in.AttemptID, Revision: 1, CommitPosition: ctx.Position,
		ClusterUID: logical.ClusterUID, MetaGroupUID: logical.MetaGroupUID,
		QueueUID: queueDef.UID, PartitionUID: partition.UID, OwnerGroupUID: partition.OwnerGroupUID,
		QueueRevision: queueDef.Revision, LifecycleEpoch: queueDef.LifecycleEpoch,
		SourcePlacementEpoch: partition.PlacementEpoch, TargetPlacementEpoch: partition.PlacementEpoch + 1,
		OldNodeUID: in.OldNodeUID, OldReplicaID: in.OldReplicaID,
		TargetNodeUID: targetNode.UID, TargetReplicaID: in.TargetReplicaID, TargetNodeRevision: targetNode.Revision,
		TargetEndpoints: targetNode.Endpoints, TargetBinding: targetNode.Binding,
		SourceReplicas: sourceReplicas, TargetReplicas: targetReplicas, Status: ReplicaReplacementPlanned,
	}
	record.TargetBindingDigest = replicaReplacementBindingDigest(record.TargetNodeUID, record.TargetNodeRevision, record.TargetEndpoints, record.TargetBinding)
	record.PlanDigest = replicaReplacementPlanDigest(record)
	if err := record.Validate(); err != nil {
		return MutationBatch{}, Result{}, invalidView("Reducer 生成了无效 replacement record: %v", err)
	}
	result := Result{Code: CodeApplied, QueueUID: queueDef.UID, Revision: queueDef.Revision}
	batch, result := adminBatch(MutationBatch{
		ReplicaReplacementWrites: []ReplicaReplacementRecord{record.Clone()},
		UsedIDWrites:             []UsedID{{Kind: IDReplica, Value: strconv.FormatUint(in.TargetReplicaID, 10)}},
	}, logical, cmd, ctx, fingerprint, result, nil, nil, nil, nil)
	after := record.Clone()
	batch.AuditWrites[0].AfterReplicaReplacement = &after
	if err := batch.Validate(); err != nil {
		return MutationBatch{}, Result{}, invalidView("Reducer 生成了不合法 replacement mutation: %v", err)
	}
	return batch.Clone(), result, nil
}

func replicaReplacementIDUsed(view MembershipView, id uint64) (bool, error) {
	if view.MetaReplicaIDUsed(id) || view.IDUsed(UsedID{Kind: IDReplica, Value: strconv.FormatUint(id, 10)}) {
		return true, nil
	}
	if partitionID, found := view.ReplicaPartition(id); found {
		partition, err := readPartition(view, partitionID)
		if err != nil {
			return false, err
		}
		for _, replica := range partition.Replicas {
			if replica.ReplicaID == id {
				return true, nil
			}
		}
		return false, invalidView("ReplicaPartition 反查不包含 key: %d", id)
	}
	return false, nil
}

func replicaReplacementOutcome(logical StateMeta, cmd Command, ctx ApplyContext, fingerprint [32]byte, code ResultCode, target string, revision uint64) (MutationBatch, Result, error) {
	if logical.AuditSequence == ^uint64(0) {
		return MutationBatch{}, Result{}, invalidView("AuditSequence 溢出")
	}
	in := cmd.BeginReplicaReplacement
	base := Result{Code: code, QueueUID: in.QueueUID, Revision: revision}
	batch, result := adminBatch(MutationBatch{}, logical, cmd, ctx, fingerprint, base, nil, nil, nil, nil)
	batch.AuditWrites[0].Outcome = &V3OutcomeSummary{Kind: cmd.Kind, Target: target, Code: code}
	if err := batch.Validate(); err != nil {
		return MutationBatch{}, Result{}, invalidView("Reducer 生成了不合法 replacement 拒绝: %v", err)
	}
	return batch.Clone(), result, nil
}

func validReplicaReplacementCommandRecord(record ReplicaReplacementRecord, cmd Command) error {
	in := cmd.BeginReplicaReplacement
	if record.ActionID != cmd.Admin.ActionID || record.AttemptID != in.AttemptID || record.ClusterUID != cmd.ClusterUID || record.MetaGroupUID != cmd.MetaGroupUID || record.QueueUID != in.QueueUID || record.PartitionUID != in.PartitionUID || record.OwnerGroupUID != in.OwnerGroupUID || record.QueueRevision != in.ExpectedQueueRevision || record.LifecycleEpoch != in.ExpectedLifecycleEpoch || record.SourcePlacementEpoch != in.ExpectedPlacementEpoch || record.OldNodeUID != in.OldNodeUID || record.OldReplicaID != in.OldReplicaID || record.TargetNodeUID != in.TargetNodeUID || record.TargetReplicaID != in.TargetReplicaID || record.TargetNodeRevision != in.ExpectedTargetNodeRevision {
		return errors.New("首次 replacement record 与命令输入不匹配")
	}
	return nil
}

func replicaReplacementAuditMatchesCommand(audit AuditRecord, cmd Command, first Result) error {
	if audit.Kind != cmd.Kind || audit.Context.Principal != cmd.Admin.Principal || audit.Context.Reason != cmd.Admin.Reason || first.ActionID != cmd.Admin.ActionID || first.QueueUID != cmd.BeginReplicaReplacement.QueueUID {
		return invalidView("replacement 首次 Audit 与原命令语义不一致")
	}
	if first.Code == CodeApplied {
		if audit.AfterReplicaReplacement == nil || first.Revision != audit.AfterReplicaReplacement.QueueRevision {
			return invalidView("replacement 首次 Audit 缺少匹配记录或 Queue revision")
		}
		if err := validReplicaReplacementCommandRecord(*audit.AfterReplicaReplacement, cmd); err != nil {
			return invalidView("%v", err)
		}
	} else if audit.Outcome == nil || audit.Outcome.Kind != cmd.Kind || audit.Outcome.Code != first.Code {
		return invalidView("replacement 首次拒绝 Audit 缺少原命令 Outcome")
	}
	return nil
}
