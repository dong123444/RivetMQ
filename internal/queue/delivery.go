package queue

import "math"

func reduceClaim(task TaskRecord, cmd Command, ctx ApplyContext) (MutationBatch, Result, Effects, error) {
	if task.State != StateAvailable || task.DeliveryCount >= task.Policy.MaxDeliveryAttempts {
		return reduceReject(CodeInvalidState)
	}
	if cmd.Claim.ExpectedReadySequence != task.ReadySequence {
		return reduceReject(CodeStaleFence)
	}
	if cmd.Claim.LeaseDuration != task.Policy.LeaseDuration {
		return reduceReject(CodeConflict)
	}
	next := task.Clone()
	next.State = StateLeased
	next.DeliveryCount++
	next.ReadySequence = Position{}
	next.HasActiveToken, next.ActiveTokenHash = true, cmd.Claim.TokenHash
	next.LeaseRevision, next.LeaseDuration = 1, cmd.Claim.LeaseDuration
	next.HasLateAckToken, next.LateAckTokenHash = false, TokenHash{}
	return reduceTransition(task, next, cmd, ctx)
}

func reduceRenew(view ReadView, task TaskRecord, cmd Command, ctx ApplyContext) (MutationBatch, Result, Effects, error) {
	fingerprint, err := RenewFingerprint(cmd)
	if err != nil {
		return reduceReject(CodeInvalidCommand)
	}
	if receipt, exists := view.RenewReceipt(task.ID); exists && receipt.Generation == cmd.Generation && receipt.TokenHash == cmd.Renew.TokenHash && receipt.FromRevision == cmd.Renew.ExpectedRevision {
		if receipt.Fingerprint != fingerprint {
			return reduceReject(CodeConflict)
		}
		return reduceHistorical(receipt.FirstResult)
	}
	if task.State != StateLeased {
		return reduceReject(CodeInvalidState)
	}
	if task.ActiveTokenHash != cmd.Renew.TokenHash || task.LeaseRevision != cmd.Renew.ExpectedRevision {
		return reduceReject(CodeStaleFence)
	}
	if cmd.Renew.LeaseDuration != task.Policy.LeaseDuration || task.LeaseRevision == math.MaxUint64 {
		return reduceReject(CodeConflict)
	}
	next := task.Clone()
	next.LeaseRevision++
	next.LeaseDuration = cmd.Renew.LeaseDuration
	batch, result, effects, err := reduceTransition(task, next, cmd, ctx)
	if err != nil {
		return batch, result, effects, err
	}
	batch.RenewReceiptWrites = []RenewReceipt{{EntryID: task.ID, Generation: task.Generation, TokenHash: task.ActiveTokenHash, FromRevision: task.LeaseRevision, ToRevision: next.LeaseRevision, Duration: next.LeaseDuration, Fingerprint: fingerprint, FirstResult: result}}
	return batch, result, effects, nil
}

func reduceACK(view ReadView, task TaskRecord, cmd Command, ctx ApplyContext) (MutationBatch, Result, Effects, error) {
	if receipt, exists := view.CompletionReceipt(task.ID); exists {
		if receipt.TokenHash != cmd.ACK.TokenHash {
			return reduceReject(CodeConflict)
		}
		return reduceHistorical(receipt.FirstResult)
	}
	switch task.State {
	case StateLeased:
		if task.ActiveTokenHash != cmd.ACK.TokenHash {
			return reduceReject(CodeStaleFence)
		}
	case StateAvailable, StateRetryPending:
		if !task.HasLateAckToken || task.LateAckTokenHash != cmd.ACK.TokenHash {
			return reduceReject(CodeStaleFence)
		}
	default:
		return reduceReject(CodeInvalidState)
	}
	next := task.Clone()
	next.State = StateCompleted
	reduceClearLease(&next)
	next.HasLateAckToken, next.LateAckTokenHash = false, TokenHash{}
	next.ReadySequence, next.RetryDelay = Position{}, 0
	state, err := retentionSnapshot(view)
	if err != nil {
		return reduceInternal("ACK 保留流损坏", err)
	}
	state, sequence, err := allocateRetention(state, RetentionTerminal)
	if err != nil {
		return reduceInternal("ACK 终态流序号无法分配", err)
	}
	next.TerminalSequence = sequence
	batch, result, effects, err := reduceTransition(task, next, cmd, ctx)
	if err != nil {
		return batch, result, effects, err
	}
	batch.CompletionReceiptWrites = []CompletionReceipt{{EntryID: task.ID, Generation: task.Generation, TokenHash: cmd.ACK.TokenHash, FirstResult: result}}
	batch.TerminalWrites = []TerminalReceipt{{OwnerGroupUID: view.Queue().OwnerGroupUID, Sequence: sequence, EntryID: task.ID, Generation: task.Generation, State: StateCompleted, SourcePosition: ctx.Position, RetainFor: task.Policy.TerminalResultRetention, FirstResult: result}}
	batch.RetentionWrite = &state
	return batch, result, effects, nil
}

func reduceClearLease(task *TaskRecord) {
	task.HasActiveToken, task.ActiveTokenHash = false, TokenHash{}
	task.LeaseRevision, task.LeaseDuration = 0, 0
}

func reduceHistorical(result Result) (MutationBatch, Result, Effects, error) {
	result.Code = CodeAlreadyApplied
	return MutationBatch{}, result, Effects{}, nil
}
