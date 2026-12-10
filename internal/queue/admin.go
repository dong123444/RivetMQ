package queue

import (
	"errors"
	"math"
)

func reduceMarkEligible(task TaskRecord, cmd Command, ctx ApplyContext) (MutationBatch, Result, Effects, error) {
	if task.DLQPosition != cmd.Eligible.ExpectedDLQPosition {
		return reduceReject(CodeStaleFence)
	}
	if task.State != StateDLQ {
		return reduceReject(CodeInvalidState)
	}
	if task.RedriveEligible {
		return MutationBatch{}, Result{Code: CodeAlreadyApplied, EntryID: task.ID, Generation: task.Generation, DeliveryCount: task.DeliveryCount, RetryGeneration: task.RetryGeneration, AppliedPosition: task.RedriveEligiblePosition}, Effects{}, nil
	}
	next := task.Clone()
	next.RedriveEligible, next.RedriveEligiblePosition = true, ctx.Position
	return reduceTransition(task, next, cmd, ctx)
}

// 管理命令在允许的作用域中先读取首次 action；因此重投后的旧 generation 可以取回历史结果。
func reduceAdmin(view ReadView, cmd Command, ctx ApplyContext) (MutationBatch, Result, Effects, error) {
	queue := view.Queue()
	fingerprint, err := AdminFingerprint(cmd)
	if err != nil {
		return reduceReject(CodeInvalidCommand)
	}
	state, err := retentionSnapshot(view)
	if err != nil {
		return reduceInternal("管理保留流损坏", err)
	}
	receipt, hasAction := view.AdminAction(cmd.Admin.Audit.ActionID)
	if hasAction {
		if receipt.ActionID != cmd.Admin.Audit.ActionID {
			return reduceInternal("管理 action 读取 key 不一致", nil)
		}
		if err := reduceValidateAction(view, state, receipt); err != nil {
			return reduceInternal("管理首次回执损坏", err)
		}
	}
	boundary := ResultCode("")
	if cmd.QueueUID != queue.QueueUID || cmd.PartitionUID != queue.PartitionUID {
		boundary = CodeQueueIDMismatch
	} else if queue.OwnerState == OwnerArchived || queue.Fence.Mode == ModeDeleted {
		boundary = CodeQueueDeleted
	} else if queue.Fence.Mode == ModeCreating {
		boundary = CodeInvalidState
	}
	if boundary != "" && hasAction && receipt.Fingerprint == fingerprint {
		return reduceReject(boundary)
	}
	if boundary == "" && hasAction && receipt.Fingerprint == fingerprint {
		result := receipt.FirstResult
		if result.Code == CodeApplied {
			result.Code = CodeAlreadyApplied
		}
		return MutationBatch{}, result, Effects{}, nil
	}
	task, found := view.Task(cmd.EntryID)
	if found {
		if task.ID != cmd.EntryID || task.QueueUID != queue.QueueUID || task.ID.PartitionUID != queue.PartitionUID {
			return reduceInternal("管理目标逻辑身份损坏", nil)
		}
		if err := task.Validate(); err != nil {
			return reduceInternal("管理目标逻辑记录损坏", err)
		}
		if err := reduceValidateReceipts(view, task); err != nil {
			return reduceInternal("管理目标关联证明损坏", err)
		}
	} else {
		_, renew := view.RenewReceipt(cmd.EntryID)
		_, completion := view.CompletionReceipt(cmd.EntryID)
		_, disposition := view.DispositionReceipt(cmd.EntryID)
		if renew || completion || disposition {
			return reduceInternal("管理目标缺失但租约证明残留", nil)
		}
	}
	if boundary != "" {
		return reduceAdminRecord(view, cmd, ctx, state, fingerprint, task, found, boundary, !hasAction, MutationBatch{}, Effects{}, Result{})
	}
	if hasAction {
		return reduceAdminRecord(view, cmd, ctx, state, fingerprint, task, found, CodeConflict, false, MutationBatch{}, Effects{}, Result{})
	}
	code := ResultCode("")
	switch {
	case queue.Fence.Mode == ModePausedAll && cmd.Kind != CmdDiscard:
		code = CodeInvalidState
	case !found:
		code = CodeNotFound
	case cmd.Generation != task.Generation:
		code = CodeStaleFence
	case task.State != cmd.Admin.ExpectedState:
		code = CodeInvalidState
	case cmd.Kind == CmdRedrive && !task.RedriveEligible:
		code = CodeInvalidState
	case cmd.Kind != CmdDiscard && task.Generation == math.MaxUint64:
		code = CodeConflict
	}
	if code != "" {
		return reduceAdminRecord(view, cmd, ctx, state, fingerprint, task, found, code, true, MutationBatch{}, Effects{}, Result{})
	}
	next := task.Clone()
	reduceClearLease(&next)
	next.HasLateAckToken, next.LateAckTokenHash = false, TokenHash{}
	next.DLQPosition, next.RedriveEligible, next.RedriveEligiblePosition, next.TerminalSequence = Position{}, false, Position{}, 0
	next.ReadySequence, next.RetryDelay = Position{}, 0
	var terminal RetentionSequence
	if cmd.Kind == CmdDiscard {
		next.State = StateDiscarded
		state, terminal, err = allocateRetention(state, RetentionTerminal)
		if err != nil {
			return reduceInternal("终态流序号无法分配", err)
		}
		next.TerminalSequence = terminal
	} else {
		next.Generation++
		next.Policy = cmd.Admin.NewPolicy
		next.State, next.DeliveryCount, next.ReadySequence = StateAvailable, 0, ctx.Position
		next.RetryGeneration = 0
	}
	batch, result, effects, err := reduceTransition(task, next, cmd, ctx)
	if err != nil {
		return batch, result, effects, err
	}
	if cmd.Kind == CmdDiscard {
		batch.TerminalWrites = []TerminalReceipt{{OwnerGroupUID: queue.OwnerGroupUID, Sequence: terminal, EntryID: task.ID, Generation: task.Generation, State: StateDiscarded, SourcePosition: ctx.Position, RetainFor: task.Policy.TerminalResultRetention}}
	} else {
		batch.LeaseReceiptDeletes = []EntryID{task.ID}
	}
	return reduceAdminRecord(view, cmd, ctx, state, fingerprint, task, true, CodeApplied, true, batch, effects, result)
}

// 审计、首次 action、业务转换以及终态证明共享同一个候选批，失败时不返回部分写入。
func reduceAdminRecord(view ReadView, cmd Command, ctx ApplyContext, state RetentionState, fingerprint [32]byte, task TaskRecord, found bool, code ResultCode, createAction bool, batch MutationBatch, effects Effects, result Result) (MutationBatch, Result, Effects, error) {
	var auditSeq, actionSeq RetentionSequence
	var err error
	state, auditSeq, err = allocateRetention(state, RetentionAudit)
	if err != nil {
		return reduceInternal("审计流序号无法分配", err)
	}
	if createAction {
		state, actionSeq, err = allocateRetention(state, RetentionAction)
		if err != nil {
			return reduceInternal("管理 action 序号无法分配", err)
		}
	}
	if code != CodeApplied {
		result = Result{Code: code, EntryID: cmd.EntryID, Generation: cmd.Generation, AppliedPosition: ctx.Position}
		if found {
			result.DeliveryCount = task.DeliveryCount
			result.LeaseRevision = task.LeaseRevision
			result.LeaseDuration = task.LeaseDuration
			result.RetryGeneration = task.RetryGeneration
			result.RetryDelay = task.RetryDelay
		}
	}
	result.ActionID = cmd.Admin.Audit.ActionID
	result.AuditID = AuditID{OwnerGroupUID: view.Queue().OwnerGroupUID, Position: ctx.Position}
	audit := AuditRecord{ID: result.AuditID, Sequence: auditSeq, Context: cmd.Admin.Audit, TargetFound: found, Result: result}
	if found {
		audit.BeforeState, audit.AfterState = task.State, task.State
		if len(batch.TaskWrites) > 0 {
			audit.AfterState = batch.TaskWrites[0].State
		}
	}
	batch.AuditWrites = []AuditRecord{audit}
	if createAction {
		batch.AdminActionWrites = []AdminActionReceipt{{OwnerGroupUID: view.Queue().OwnerGroupUID, ActionID: result.ActionID, Sequence: actionSeq, Fingerprint: fingerprint, AuditID: result.AuditID, AuditSequence: auditSeq, RetainFor: cmd.Admin.Audit.Policy.RetainFor, FirstResult: result}}
	}
	if len(batch.TerminalWrites) > 0 {
		batch.TerminalWrites[0].FirstResult = result
	}
	batch.RetentionWrite = &state
	return batch, result, effects, nil
}

func reduceValidateAction(view ReadView, state RetentionState, receipt AdminActionReceipt) error {
	if err := receipt.Validate(); err != nil {
		return err
	}
	if receipt.OwnerGroupUID != view.Queue().OwnerGroupUID || receipt.Sequence <= state.Action.PrunedThrough || receipt.Sequence > state.Action.LastSequence || receipt.AuditSequence > state.Audit.LastSequence {
		return errors.New("action 作用域或序号不一致")
	}
	if receipt.FirstResult.AppliedPosition != receipt.AuditID.Position || receipt.FirstResult.EntryID.Validate() != nil {
		return errors.New("action 首次结果与审计位置或目标不一致")
	}
	switch receipt.FirstResult.Code {
	case CodeApplied, CodeStaleFence, CodeConflict, CodeInvalidState, CodeNotFound, CodeQueueIDMismatch, CodeQueueDeleted:
	default:
		return errors.New("action 首次结果码非法")
	}
	indexed, exists := view.AdminActionBySequence(receipt.Sequence)
	if !exists || indexed != receipt {
		return errors.New("action 双索引不一致")
	}
	audit, exists := view.AuditRecord(receipt.AuditSequence)
	if receipt.AuditSequence <= state.Audit.PrunedThrough {
		if exists {
			return errors.New("已清理审计仍残留记录")
		}
		return nil
	}
	if !exists || audit.Validate() != nil || audit.ID != receipt.AuditID || audit.Sequence != receipt.AuditSequence || audit.Result != receipt.FirstResult || audit.Context.ActionID != receipt.ActionID || receipt.RetainFor != audit.Context.Policy.RetainFor {
		return errors.New("action 缺少匹配的首次审计")
	}
	semantic := Command{Kind: audit.Context.Operation, QueueUID: audit.Context.Target.QueueUID, PartitionUID: audit.Context.Target.PartitionUID, EntryID: audit.Context.Target.EntryID, Generation: audit.Context.Target.Generation, Admin: &AdminInput{ExpectedState: audit.Context.Target.ExpectedState, Audit: audit.Context}}
	if semantic.Kind != CmdDiscard {
		semantic.Admin.NewPolicy = DefaultTaskPolicy(1)
	}
	fp, err := AdminFingerprint(semantic)
	if err != nil || fp != receipt.Fingerprint {
		return errors.New("action fingerprint 与首次审计不一致")
	}
	return nil
}
