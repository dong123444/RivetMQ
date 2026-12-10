package meta

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"reflect"
	"sort"

	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/queue"
)

func reduceCreation(view ReadinessView, logical StateMeta, cmd Command, ctx ApplyContext, fingerprint [32]byte) (MutationBatch, Result, error) {
	if cmd.Kind == CmdActivateNode {
		if _, err := catalogFeatureEnabled(view); err != nil {
			return MutationBatch{}, Result{}, invalidView("读取控制目录状态失败: %v", err)
		}
	}
	if logical.AuditSequence == ^uint64(0) {
		return MutationBatch{}, Result{}, invalidView("AuditSequence 溢出")
	}
	if receipt, found := view.Action(cmd.Admin.ActionID); found {
		if receipt.ActionID != cmd.Admin.ActionID || receipt.AuditSequence == 0 || receipt.AuditSequence > logical.AuditSequence {
			return MutationBatch{}, Result{}, invalidView("ActionReceipt key 或序号无效")
		}
		audit, ok := view.Audit(receipt.AuditSequence)
		if !ok || audit.Context.ActionID != cmd.Admin.ActionID || audit.Fingerprint != receipt.Fingerprint || audit.Result != receipt.FirstResult || audit.Validate() != nil {
			return MutationBatch{}, Result{}, invalidView("ActionReceipt 与首次 readiness Audit 不一致")
		}
		if receipt.Fingerprint == fingerprint {
			if audit.Kind != cmd.Kind || audit.Context.Principal != cmd.Admin.Principal || audit.Context.Reason != cmd.Admin.Reason {
				return MutationBatch{}, Result{}, invalidView("readiness 首次审计语义与重放命令不一致")
			}
			if err := validateCreationReplayTarget(view, cmd, receipt.FirstResult); err != nil {
				return MutationBatch{}, Result{}, err
			}
			result := receipt.FirstResult
			if result.Code == CodeApplied {
				result.Code = CodeAlreadyApplied
			}
			next := logical
			next.AppliedPosition = ctx.Position
			batch := MutationBatch{MetaWrite: &next}
			if err := batch.Validate(); err != nil {
				return MutationBatch{}, Result{}, invalidView("readiness replay mutation 无效: %v", err)
			}
			return batch.Clone(), result, nil
		}
		return creationAuditOnly(logical, cmd, ctx, fingerprint, CodeConflict, nil, nil, nil, nil, nil, nil, nil, nil)
	}
	if logical.AuditSequence == ^uint64(0) {
		return MutationBatch{}, Result{}, invalidView("AuditSequence 溢出")
	}
	result := Result{Code: CodeApplied, ActionID: cmd.Admin.ActionID, AuditSequence: logical.AuditSequence + 1, AppliedPosition: ctx.Position}
	batch := MutationBatch{}
	var beforeNode, afterNode *NodeRecord
	var beforeCreation, afterCreation *CreationRecord
	var beforeReady, afterReady *ReplicaReadiness
	var beforePartitionsDigest, afterPartitionsDigest *[32]byte
	switch cmd.Kind {
	case CmdActivateNode:
		in := cmd.ActivateNode
		result.NodeUID = in.NodeUID
		node, found, err := readOptionalNode(view, in.NodeUID)
		if err != nil {
			return MutationBatch{}, Result{}, err
		}
		if !found {
			if view.IDUsed(UsedID{Kind: IDNode, Value: string(in.NodeUID)}) {
				return MutationBatch{}, Result{}, invalidView("Node 永久 ID 存在但记录缺失")
			}
			result.Code = CodeNotFound
			break
		}
		result.Revision = node.Revision
		beforeNode, afterNode = nodePtr(node), nodePtr(node)
		switch {
		case node.Revision != in.ExpectedRevision:
			result.Code = CodeStaleFence
		case node.State != NodeJoining:
			result.Code = CodeInvalidState
		case node.Revision == ^uint64(0):
			result.Code = CodeConflict
		case in.Receipt.NodeUID != node.UID || in.Receipt.Revision != node.Revision || in.Receipt.Endpoints != node.Endpoints || in.Receipt.Binding != node.Binding:
			result.Code = CodeStaleFence
		default:
			node.State, node.Revision = NodeActive, node.Revision+1
			result.Code, result.Revision = CodeApplied, node.Revision
			batch.NodeWrites = []NodeRecord{node.Clone()}
			beforeNode, afterNode = nodePtr(*beforeNode), nodePtr(node)
		}
	case CmdBeginQueueCreation:
		in := cmd.BeginQueueCreation
		result.QueueUID = in.QueueUID
		q, parts, found, err := readQueuePlan(view, in.QueueUID)
		if err != nil {
			return MutationBatch{}, Result{}, err
		}
		if !found {
			result.Code = CodeNotFound
			break
		}
		result.Revision = q.Revision
		if q.Mode != queue.ModeCreating {
			result.Code = CodeInvalidState
			break
		}
		if q.Revision != in.ExpectedRevision {
			result.Code = CodeStaleFence
			break
		}
		plan, err := PlanDigest(q, parts)
		if err != nil {
			return MutationBatch{}, Result{}, invalidView("Queue placement plan 无效: %v", err)
		}
		if plan != in.PlanDigest {
			result.Code = CodeStaleFence
			break
		}
		if _, exists := view.CreationAttempt(in.QueueUID, in.AttemptID); exists {
			result.Code = CodeConflict
			break
		}
		current, hasCurrent := view.Creation(in.QueueUID)
		if hasCurrent && current.Number == ^uint64(0) {
			result.Code = CodeConflict
			break
		}
		number := uint64(1)
		if hasCurrent {
			number = current.Number + 1
		}
		var target uint32
		for _, part := range parts {
			target += uint32(len(part.Replicas))
		}
		creation := CreationRecord{QueueUID: in.QueueUID, AttemptID: in.AttemptID, Number: number, DefinitionRevision: q.Revision, PlanDigest: plan, TargetCount: target}
		batch.CreationWrites = []CreationRecord{creation}
		afterCreation = &creation
	case CmdRecordReplicaReady:
		in := cmd.RecordReplicaReady.Receipt
		result.QueueUID = queue.QueueUID(in.Scope.QueueUID)
		current, exists := view.Creation(result.QueueUID)
		if !exists {
			result.Code = CodeNotFound
			break
		}
		if current.AttemptID != in.AttemptID {
			result.Code = CodeStaleFence
			break
		}
		q, parts, found, err := readQueuePlan(view, result.QueueUID)
		if err != nil {
			return MutationBatch{}, Result{}, err
		}
		if !found {
			return MutationBatch{}, Result{}, invalidView("创建回执引用的 Queue 缺失")
		}
		if q.Mode != queue.ModeCreating || q.Revision != current.DefinitionRevision {
			result.Code = CodeStaleFence
			break
		}
		part, ok := findPartition(parts, in.Scope.PartitionUID)
		if !ok || in.Scope.ClusterUID != string(logical.ClusterUID) || in.Scope.QueueUID != q.UID || in.Scope.OwnerGroupUID != part.OwnerGroupUID || in.PlacementEpoch != part.PlacementEpoch {
			result.Code = CodeStaleFence
			break
		}
		matched := false
		peers := make([]uint64, 0, len(part.Replicas))
		for _, placement := range part.Replicas {
			peers = append(peers, placement.ReplicaID)
			if placement.ReplicaID == in.ReplicaID && placement.NodeUID == in.NodeUID {
				matched = true
			}
		}
		if !matched {
			result.Code = CodeStaleFence
			break
		}
		sortUint64s(peers)
		if !reflect.DeepEqual(in.ConfState.Voters, peers) {
			result.Code = CodeInvalidState
			break
		}
		genesisDigest, err := GenesisDigest(in.Scope, peers)
		if err != nil {
			return MutationBatch{}, Result{}, invalidView("Genesis scope/成员计划无效: %v", err)
		}
		if in.GenesisDigest != genesisDigest {
			result.Code = CodeInvalidState
			break
		}
		old, hasOld := view.Readiness(in.AttemptID, in.Scope.PartitionUID, in.ReplicaID)
		if hasOld {
			if !reflect.DeepEqual(old, in) {
				result.Code = CodeConflict
				beforeReady, afterReady = readyPtr(old), readyPtr(old)
				break
			}
			result.Code = CodeAlreadyApplied
			afterReady = readyPtr(old)
			beforeReady = readyPtr(old)
			break
		}
		batch.ReadinessWrites = []ReplicaReadiness{in.Clone()}
		afterReady = readyPtr(in)
	case CmdActivateQueueCreation:
		in := cmd.ActivateQueueCreation
		result.QueueUID = in.QueueUID
		q, parts, found, err := readQueuePlan(view, in.QueueUID)
		if err != nil {
			return MutationBatch{}, Result{}, err
		}
		if !found {
			result.Code = CodeNotFound
			break
		}
		result.Revision = q.Revision
		creation, exists := view.Creation(in.QueueUID)
		if !exists {
			result.Code = CodeNotFound
			break
		}
		beforeCreation = creationPtr(creation)
		afterCreation = creationPtr(creation)
		if q.Mode != queue.ModeCreating || creation.AttemptID != in.AttemptID {
			result.Code = CodeInvalidState
			break
		}
		if q.Revision != in.ExpectedRevision || creation.DefinitionRevision != q.Revision {
			result.Code = CodeStaleFence
			break
		}
		plan, err := PlanDigest(q, parts)
		if err != nil {
			return MutationBatch{}, Result{}, invalidView("当前 Queue plan 无效: %v", err)
		}
		if plan != creation.PlanDigest {
			result.Code = CodeStaleFence
			break
		}
		readies := make([]ReplicaReadiness, 0, creation.TargetCount)
		invalidReceipts := false
		for _, part := range parts {
			wantVoters := make([]uint64, 0, len(part.Replicas))
			for _, p := range part.Replicas {
				wantVoters = append(wantVoters, p.ReplicaID)
			}
			sortUint64s(wantVoters)
			scope := logcodec.Scope{ClusterUID: string(logical.ClusterUID), QueueUID: q.UID, PartitionUID: part.UID, OwnerGroupUID: part.OwnerGroupUID}
			expectedGenesis, digestErr := GenesisDigest(scope, wantVoters)
			if digestErr != nil {
				return MutationBatch{}, Result{}, invalidView("Genesis scope/成员计划无效: %v", digestErr)
			}
			var baseline *ReplicaReadiness
			for _, placement := range part.Replicas {
				receipt, ok := view.Readiness(in.AttemptID, part.UID, placement.ReplicaID)
				if !ok {
					invalidReceipts = true
					continue
				}
				if receipt.NodeUID != placement.NodeUID || receipt.Scope.ClusterUID != string(logical.ClusterUID) || receipt.Scope.QueueUID != q.UID || receipt.Scope.OwnerGroupUID != part.OwnerGroupUID || receipt.PlacementEpoch != part.PlacementEpoch || !reflect.DeepEqual(receipt.ConfState.Voters, wantVoters) || receipt.GenesisDigest != expectedGenesis {
					invalidReceipts = true
					continue
				}
				if baseline == nil {
					copy := receipt.Clone()
					baseline = &copy
				} else if receipt.GenesisPosition != baseline.GenesisPosition || receipt.GenesisDigest != baseline.GenesisDigest {
					invalidReceipts = true
				}
				readies = append(readies, receipt)
			}
		}
		if invalidReceipts || len(readies) != int(creation.TargetCount) {
			result.Code = CodeInvalidState
			break
		}
		digest, err := ReadinessDigest(readies)
		if err != nil {
			return MutationBatch{}, Result{}, invalidView("持久 readiness 集合损坏: %v", err)
		}
		if digest != in.ReceiptDigest {
			result.Code = CodeStaleFence
			break
		}
		qBefore := q.Clone()
		q.Mode = queue.ModeActive
		q.Revision++
		if q.Revision == 0 {
			return MutationBatch{}, Result{}, invalidView("Queue revision 溢出")
		}
		batch.QueueWrites = []QueueDefinition{q.Clone()}
		result.Code, result.Revision = CodeApplied, q.Revision
		for i := range parts {
			parts[i].State = PartitionActive
			batch.PartitionWrites = append(batch.PartitionWrites, parts[i].Clone())
		}
		afterCreation = creationPtr(creation)
		beforeDigest, err := partitionDigestFromState(view, qBefore.Partitions)
		if err != nil {
			return MutationBatch{}, Result{}, err
		}
		afterDigest, err := partitionDigest(parts)
		if err != nil {
			return MutationBatch{}, Result{}, err
		}
		beforePartitionsDigest, afterPartitionsDigest = &beforeDigest, &afterDigest
	default:
		return MutationBatch{}, Result{}, invalidCommand(errors.New("非 readiness 命令被派发到 creation reducer"))
	}
	batch, result = adminBatch(batch, logical, cmd, ctx, fingerprint, result, beforeNode, afterNode, nil, nil)
	if len(batch.CreationWrites) > 0 {
		c := batch.CreationWrites[0]
		afterCreation = &c
	}
	if len(batch.ReadinessWrites) > 0 {
		r := batch.ReadinessWrites[0].Clone()
		afterReady = &r
	}
	audit := &batch.AuditWrites[0]
	audit.BeforeCreation, audit.AfterCreation = cloneCreation(beforeCreation), cloneCreation(afterCreation)
	audit.BeforeReadiness, audit.AfterReadiness = cloneReadiness(beforeReady), cloneReadiness(afterReady)
	audit.BeforePartitionsDigest, audit.AfterPartitionsDigest = cloneDigest(beforePartitionsDigest), cloneDigest(afterPartitionsDigest)
	if err := evolveNodeCatalogMutation(view, &batch); err != nil {
		return MutationBatch{}, Result{}, err
	}
	if err := evolveEnrollmentActivation(view, &batch, cmd); err != nil {
		return MutationBatch{}, Result{}, err
	}
	result = batch.AuditWrites[0].Result
	if err := batch.Validate(); err != nil {
		return MutationBatch{}, Result{}, invalidView("Reducer 生成了不合法 readiness mutation: %v", err)
	}
	return batch.Clone(), result, nil
}

func creationAuditOnly(logical StateMeta, cmd Command, ctx ApplyContext, fingerprint [32]byte, code ResultCode, beforeNode, afterNode *NodeRecord, beforeCreation, afterCreation *CreationRecord, beforeReady, afterReady *ReplicaReadiness, beforeParts, afterParts *[32]byte) (MutationBatch, Result, error) {
	if logical.AuditSequence == ^uint64(0) {
		return MutationBatch{}, Result{}, invalidView("AuditSequence 溢出")
	}
	result := Result{Code: code, ActionID: cmd.Admin.ActionID, AuditSequence: logical.AuditSequence + 1, AppliedPosition: ctx.Position}
	switch cmd.Kind {
	case CmdActivateNode:
		result.NodeUID = cmd.ActivateNode.NodeUID
	case CmdBeginQueueCreation:
		result.QueueUID = cmd.BeginQueueCreation.QueueUID
	case CmdRecordReplicaReady:
		result.QueueUID = queue.QueueUID(cmd.RecordReplicaReady.Receipt.Scope.QueueUID)
	case CmdActivateQueueCreation:
		result.QueueUID = cmd.ActivateQueueCreation.QueueUID
	}
	if beforeNode != nil {
		result.Revision = beforeNode.Revision
	}
	next := logical
	next.AppliedPosition, next.AuditSequence = ctx.Position, result.AuditSequence
	audit := AuditRecord{Sequence: result.AuditSequence, Position: ctx.Position, Context: *cmd.Admin, Kind: cmd.Kind, Fingerprint: fingerprint, Result: result, BeforeNode: cloneNodePointer(beforeNode), AfterNode: cloneNodePointer(afterNode), BeforeCreation: cloneCreation(beforeCreation), AfterCreation: cloneCreation(afterCreation), BeforeReadiness: cloneReadiness(beforeReady), AfterReadiness: cloneReadiness(afterReady), BeforePartitionsDigest: cloneDigest(beforeParts), AfterPartitionsDigest: cloneDigest(afterParts)}
	batch := MutationBatch{MetaWrite: &next, AuditWrites: []AuditRecord{audit}}
	if code != CodeConflict {
		batch.ActionWrites = []ActionReceipt{{ActionID: cmd.Admin.ActionID, Fingerprint: fingerprint, AuditSequence: result.AuditSequence, FirstResult: result}}
	}
	if err := batch.Validate(); err != nil {
		return MutationBatch{}, Result{}, invalidView("生成 readiness 审计失败: %v", err)
	}
	return batch.Clone(), result, nil
}

func validateCreationReplayTarget(view ReadinessView, cmd Command, first Result) error {
	if first.Code != CodeApplied {
		return nil
	}
	switch cmd.Kind {
	case CmdActivateNode:
		n, ok := view.Node(cmd.ActivateNode.NodeUID)
		if !ok || n.State != NodeActive || n.Revision < first.Revision {
			return invalidView("ActivateNode replay target 缺失或回退")
		}
	case CmdBeginQueueCreation:
		c, ok := view.CreationAttempt(cmd.BeginQueueCreation.QueueUID, cmd.BeginQueueCreation.AttemptID)
		if !ok || c.PlanDigest != cmd.BeginQueueCreation.PlanDigest {
			return invalidView("BeginQueueCreation replay target 不一致")
		}
	case CmdRecordReplicaReady:
		in := cmd.RecordReplicaReady.Receipt
		c, ok := view.CreationAttempt(queue.QueueUID(in.Scope.QueueUID), in.AttemptID)
		r, has := view.Readiness(in.AttemptID, in.Scope.PartitionUID, in.ReplicaID)
		if !ok || c.AttemptID != in.AttemptID || !has || !reflect.DeepEqual(r, in) {
			return invalidView("RecordReplicaReady replay target 不一致")
		}
	case CmdActivateQueueCreation:
		q, ok := view.Queue(cmd.ActivateQueueCreation.QueueUID)
		if !ok || q.LifecycleEpoch != 1 || q.Revision < first.Revision {
			return invalidView("ActivateQueueCreation replay target 不一致")
		}
	}
	return nil
}

func readQueuePlan(view ReadView, uid queue.QueueUID) (QueueDefinition, []PartitionDefinition, bool, error) {
	q, found, err := readOptionalQueueGraph(view, uid)
	if err != nil || !found {
		return q, nil, found, err
	}
	parts := make([]PartitionDefinition, 0, len(q.Partitions))
	for _, id := range q.Partitions {
		part, err := readPartition(view, id)
		if err != nil {
			return QueueDefinition{}, nil, false, err
		}
		if part.QueueUID != uid {
			return QueueDefinition{}, nil, false, invalidView("Queue partition 关联不一致")
		}
		parts = append(parts, part)
	}
	return q, parts, true, nil
}
func findPartition(parts []PartitionDefinition, id queue.PartitionUID) (PartitionDefinition, bool) {
	for _, p := range parts {
		if p.UID == id {
			return p, true
		}
	}
	return PartitionDefinition{}, false
}
func readyPtr(r ReplicaReadiness) *ReplicaReadiness { c := r.Clone(); return &c }
func creationPtr(r CreationRecord) *CreationRecord  { c := r; return &c }
func cloneCreation(r *CreationRecord) *CreationRecord {
	if r == nil {
		return nil
	}
	c := *r
	return &c
}
func cloneReadiness(r *ReplicaReadiness) *ReplicaReadiness {
	if r == nil {
		return nil
	}
	c := r.Clone()
	return &c
}
func cloneDigest(d *[32]byte) *[32]byte {
	if d == nil {
		return nil
	}
	c := *d
	return &c
}
func sortUint64s(values []uint64) {
	sort.Slice(values, func(i, j int) bool { return values[i] < values[j] })
}
func partitionDigest(parts []PartitionDefinition) ([32]byte, error) {
	data, err := json.Marshal(parts)
	if err != nil {
		return [32]byte{}, err
	}
	return sha256.Sum256(data), nil
}
func partitionDigestFromState(view ReadView, ids []queue.PartitionUID) ([32]byte, error) {
	parts := make([]PartitionDefinition, 0, len(ids))
	for _, id := range ids {
		p, err := readPartition(view, id)
		if err != nil {
			return [32]byte{}, err
		}
		parts = append(parts, p)
	}
	return partitionDigest(parts)
}
