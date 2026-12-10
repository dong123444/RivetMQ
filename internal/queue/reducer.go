package queue

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"math"
)

// Reduce 只生成确定性写入和意图；外层运行器负责原子应用及实际副作用。
func Reduce(view ReadView, cmd Command, ctx ApplyContext) (MutationBatch, Result, Effects, error) {
	if err := ctx.Validate(); err != nil {
		return reduceInternal("应用上下文不合法", err)
	}
	if view == nil {
		return reduceInternal("逻辑视图缺失", nil)
	}
	queue := view.Queue()
	if err := queue.Validate(); err != nil {
		return reduceInternal("队列逻辑记录不合法", err)
	}
	if ctx.QueueUID != queue.QueueUID || ctx.PartitionUID != queue.PartitionUID {
		return reduceInternal("应用上下文与逻辑视图身份不一致", nil)
	}
	if err := cmd.Validate(); err != nil {
		return reduceReject(CodeInvalidCommand)
	}
	if cmd.Admin != nil {
		if cmd.Admin.Audit.OwnerGroupUID != queue.OwnerGroupUID {
			return reduceInternal("管理审计与实际 OwnerGroup 作用域不一致", nil)
		}
		return reduceAdmin(view, cmd, ctx)
	}
	if cmd.Prune != nil {
		return reducePrune(view, cmd, ctx)
	}
	if cmd.QueueUID != queue.QueueUID || cmd.PartitionUID != queue.PartitionUID {
		return reduceReject(CodeQueueIDMismatch)
	}
	if queue.OwnerState == OwnerArchived || queue.Fence.Mode == ModeDeleted {
		return reduceReject(CodeQueueDeleted)
	}
	if queue.Fence.Mode == ModeCreating {
		return reduceReject(CodeInvalidState)
	}
	if cmd.Kind == CmdPublish && (queue.Fence.Mode == ModePausedPublish || queue.Fence.Mode == ModePausedAll || queue.Fence.Mode == ModeDraining) || cmd.Kind == CmdClaim && (queue.Fence.Mode == ModePausedClaim || queue.Fence.Mode == ModePausedAll) {
		return reduceReject(CodeInvalidState)
	}
	switch cmd.Kind {
	case CmdPublish:
		return reducePublish(view, cmd, ctx)
	case CmdQueueFence:
		return reduceQueueFence(queue, cmd, ctx)
	default:
		task, found := view.Task(cmd.EntryID)
		if !found {
			_, renew := view.RenewReceipt(cmd.EntryID)
			_, completion := view.CompletionReceipt(cmd.EntryID)
			_, disposition := view.DispositionReceipt(cmd.EntryID)
			if renew || completion || disposition {
				return reduceInternal("回执对应的任务记录缺失", nil)
			}
			return reduceReject(CodeNotFound)
		}
		if task.ID != cmd.EntryID || task.QueueUID != queue.QueueUID || task.ID.PartitionUID != queue.PartitionUID {
			return reduceInternal("任务逻辑记录身份不一致", nil)
		}
		if err := task.Validate(); err != nil {
			return reduceInternal("任务逻辑记录不合法", err)
		}
		if cmd.Generation != task.Generation {
			return reduceReject(CodeStaleFence)
		}
		if err := reduceValidateReceipts(view, task); err != nil {
			return reduceInternal("关联回执与逻辑视图不一致", err)
		}
		switch cmd.Kind {
		case CmdClaim:
			return reduceClaim(task, cmd, ctx)
		case CmdRenew:
			return reduceRenew(view, task, cmd, ctx)
		case CmdACK:
			return reduceACK(view, task, cmd, ctx)
		case CmdExpire:
			return reduceExpire(task, cmd, ctx)
		case CmdRetryableNACK, CmdPermanentNACK:
			return reduceNACK(view, task, cmd, ctx)
		case CmdRetryReady:
			return reduceRetryReady(task, cmd, ctx)
		case CmdMarkRedriveEligible:
			return reduceMarkEligible(task, cmd, ctx)
		}
		return reduceReject(CodeInvalidState)
	}
}

// 这里检查当前应当存在的证明，不把正常缺失回执当成未执行证明。
func reduceValidateReceipts(view ReadView, task TaskRecord) error {
	check := func(id EntryID, generation uint64, result Result) error {
		if id != task.ID || generation != task.Generation || result.EntryID != id || result.Generation != generation || result.Code != CodeApplied {
			return errors.New("回执身份或首次结果身份错误")
		}
		if result.AppliedPosition.Validate() != nil || result.AppliedPosition.Compare(task.ID.Position) < 0 || result.DeliveryCount == 0 || result.DeliveryCount > task.DeliveryCount {
			return errors.New("回执首次位置或投递次数错误")
		}
		return nil
	}
	renew, hasRenew := view.RenewReceipt(task.ID)
	if hasRenew {
		if err := check(renew.EntryID, renew.Generation, renew.FirstResult); err != nil {
			return err
		}
		if renew.FromRevision == 0 || renew.FromRevision == math.MaxUint64 || renew.ToRevision != renew.FromRevision+1 || renew.Duration != task.Policy.LeaseDuration || renew.FirstResult.LeaseRevision != renew.ToRevision || renew.FirstResult.LeaseDuration != renew.Duration || renew.FirstResult.RetryDelay != 0 || renew.FirstResult.RetryGeneration > task.RetryGeneration {
			return errors.New("Renew 回执的 revision 或时长不一致")
		}
		semantic := Command{Kind: CmdRenew, QueueUID: task.QueueUID, PartitionUID: task.ID.PartitionUID, EntryID: task.ID, Generation: task.Generation, Renew: &RenewInput{TokenHash: renew.TokenHash, ExpectedRevision: renew.FromRevision, LeaseDuration: renew.Duration}}
		fingerprint, err := RenewFingerprint(semantic)
		if err != nil || fingerprint != renew.Fingerprint {
			return errors.New("Renew 回执的语义 fingerprint 不一致")
		}
	}
	if task.State == StateLeased && task.LeaseRevision > 1 && (!hasRenew || renew.TokenHash != task.ActiveTokenHash || renew.ToRevision != task.LeaseRevision || renew.FirstResult.DeliveryCount != task.DeliveryCount || renew.FirstResult.RetryGeneration != task.RetryGeneration) {
		return errors.New("当前续租缺少匹配的最近成功证明")
	}
	completion, hasCompletion := view.CompletionReceipt(task.ID)
	if hasCompletion {
		if err := check(completion.EntryID, completion.Generation, completion.FirstResult); err != nil {
			return err
		}
		if task.State != StateCompleted || completion.FirstResult.DeliveryCount != task.DeliveryCount || completion.FirstResult.LeaseRevision != 0 || completion.FirstResult.LeaseDuration != 0 || completion.FirstResult.RetryDelay != 0 || completion.FirstResult.RetryGeneration != task.RetryGeneration {
			return errors.New("完成回执与当前完成状态不一致")
		}
	}
	if task.State == StateCompleted && !hasCompletion {
		return errors.New("当前完成状态缺少完成证明")
	}
	if task.State == StateCompleted || task.State == StateDiscarded {
		state, err := retentionSnapshot(view)
		if err != nil {
			return err
		}
		terminal, exists := view.TerminalReceipt(task.TerminalSequence)
		if !exists || terminal.Validate() != nil || terminal.OwnerGroupUID != view.Queue().OwnerGroupUID || terminal.Sequence != task.TerminalSequence || terminal.Sequence <= state.Terminal.PrunedThrough || terminal.Sequence > state.Terminal.LastSequence || terminal.EntryID != task.ID || terminal.Generation != task.Generation || terminal.State != task.State || terminal.RetainFor != task.Policy.TerminalResultRetention || terminal.FirstResult.DeliveryCount != task.DeliveryCount || terminal.FirstResult.RetryGeneration != task.RetryGeneration {
			return errors.New("当前终态缺少匹配的保留证明")
		}
		if task.State == StateCompleted && terminal.FirstResult != completion.FirstResult {
			return errors.New("ACK 终态证明与完成回执不一致")
		}
	}
	disposition, hasDisposition := view.DispositionReceipt(task.ID)
	if hasDisposition {
		if err := check(disposition.EntryID, disposition.Generation, disposition.FirstResult); err != nil {
			return err
		}
		if disposition.FromRevision == 0 || (disposition.Kind != CmdRetryableNACK && disposition.Kind != CmdPermanentNACK) || disposition.FirstResult.LeaseRevision != 0 || disposition.FirstResult.LeaseDuration != 0 || disposition.FirstResult.RetryDelay < 0 || disposition.FirstResult.RetryDelay > task.Policy.RetryMaxDelay || disposition.FirstResult.RetryGeneration > task.RetryGeneration {
			return errors.New("NACK 回执字段或首次结果不一致")
		}
		if disposition.Kind == CmdPermanentNACK && disposition.FirstResult.RetryDelay != 0 {
			return errors.New("永久 NACK 回执不能产生重试等待")
		}
	}
	// RetryReady 只清等待值，当前主动重试的证明必须继续保留到新的 Claim。
	if !task.HasLateAckToken && (task.State == StateRetryPending || task.State == StateAvailable && task.DeliveryCount > 0) {
		if !hasDisposition || disposition.Kind != CmdRetryableNACK || disposition.FirstResult.DeliveryCount != task.DeliveryCount || disposition.FirstResult.RetryGeneration != task.RetryGeneration || task.State == StateRetryPending && disposition.FirstResult.RetryDelay != task.RetryDelay {
			return errors.New("当前主动重试缺少匹配的 NACK 证明")
		}
	}
	return nil
}

func reduceReject(code ResultCode) (MutationBatch, Result, Effects, error) {
	return MutationBatch{}, Result{Code: code}, Effects{}, nil
}

func reduceInternal(category string, cause error) (MutationBatch, Result, Effects, error) {
	// 错误只包含校验类别；不能格式化整个命令或任务中的敏感数据。
	if cause != nil {
		return MutationBatch{}, Result{}, Effects{}, fmt.Errorf("%s：%w", category, cause)
	}
	return MutationBatch{}, Result{}, Effects{}, errors.New(category)
}

func reducePublish(view ReadView, cmd Command, ctx ApplyContext) (MutationBatch, Result, Effects, error) {
	id := EntryID{PartitionUID: cmd.PartitionUID, Position: ctx.Position}
	if _, exists := view.Task(id); exists {
		return reduceReject(CodeConflict)
	}
	input := cmd.Publish
	task := TaskRecord{QueueUID: cmd.QueueUID, ID: id, Metadata: input.Envelope.Metadata.Clone(), Body: BodyIdentity{Checksum: sha256.Sum256(input.Envelope.Body), SizeBytes: uint64(len(input.Envelope.Body))}, State: StateAvailable, Policy: input.Policy, ReadySequence: ctx.Position}
	return reduceTransition(TaskRecord{}, task, cmd, ctx)
}

func reduceQueueFence(queue QueueState, cmd Command, ctx ApplyContext) (MutationBatch, Result, Effects, error) {
	if cmd.Fence.Epoch < queue.Fence.Epoch {
		return reduceReject(CodeStaleFence)
	}
	if cmd.Fence.Epoch == queue.Fence.Epoch {
		if cmd.Fence.Mode != queue.Fence.Mode {
			return reduceReject(CodeConflict)
		}
		return MutationBatch{}, Result{Code: CodeAlreadyApplied, AppliedPosition: queue.Fence.Position}, Effects{}, nil
	}
	fence := QueueFence{Epoch: cmd.Fence.Epoch, Mode: cmd.Fence.Mode, Position: ctx.Position}
	return MutationBatch{FenceWrite: &fence}, Result{Code: CodeApplied, AppliedPosition: ctx.Position}, Effects{}, nil
}

func reduceTransition(old, task TaskRecord, cmd Command, ctx ApplyContext) (MutationBatch, Result, Effects, error) {
	if err := task.Validate(); err != nil {
		return reduceInternal("转换后的逻辑记录不合法", err)
	}
	result := Result{Code: CodeApplied, EntryID: task.ID, Generation: task.Generation, DeliveryCount: task.DeliveryCount, LeaseRevision: task.LeaseRevision, LeaseDuration: task.LeaseDuration, RetryGeneration: task.RetryGeneration, RetryDelay: task.RetryDelay, AppliedPosition: ctx.Position}
	effects := Effects{Events: []TransitionEvent{{QueueUID: task.QueueUID, PartitionUID: task.ID.PartitionUID, EntryID: task.ID, Generation: task.Generation, Position: ctx.Position, Command: cmd.Kind, FromState: old.State, ToState: task.State, DeliveryCount: task.DeliveryCount, LeaseRevision: task.LeaseRevision, Code: CodeApplied}}}
	if old.State == StateLeased {
		effects.Timers = append(effects.Timers, TimerEffect{Kind: TimerCancelLease, EntryID: old.ID, Generation: old.Generation, TokenHash: old.ActiveTokenHash, LeaseRevision: old.LeaseRevision})
	}
	if old.State == StateRetryPending {
		effects.Timers = append(effects.Timers, TimerEffect{Kind: TimerCancelRetry, EntryID: old.ID, Generation: old.Generation, RetryGeneration: old.RetryGeneration})
	}
	if task.State == StateLeased {
		effects.Timers = append(effects.Timers, TimerEffect{Kind: TimerStartLease, EntryID: task.ID, Generation: task.Generation, TokenHash: task.ActiveTokenHash, LeaseRevision: task.LeaseRevision, Duration: task.LeaseDuration})
	}
	if task.State == StateRetryPending {
		effects.Timers = append(effects.Timers, TimerEffect{Kind: TimerStartRetry, EntryID: task.ID, Generation: task.Generation, RetryGeneration: task.RetryGeneration, Duration: task.RetryDelay})
	}
	if old.State == StateDLQ && (task.State != StateDLQ || !old.RedriveEligible && task.RedriveEligible) {
		effects.Timers = append(effects.Timers, TimerEffect{Kind: TimerCancelRedriveCooldown, EntryID: old.ID, Generation: old.Generation, OriginPosition: old.DLQPosition})
	}
	if old.State != StateDLQ && task.State == StateDLQ {
		effects.Timers = append(effects.Timers, TimerEffect{Kind: TimerStartRedriveCooldown, EntryID: task.ID, Generation: task.Generation, OriginPosition: task.DLQPosition, Duration: task.Policy.RedriveCooldown})
	}
	if task.State == StateAvailable {
		effects.NotifyReady = []EntryID{task.ID}
	}
	return MutationBatch{TaskWrites: []TaskRecord{task.Clone()}}, result, effects, nil
}
