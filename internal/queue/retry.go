package queue

import (
	"math"
	"time"
)

func reduceExpire(task TaskRecord, cmd Command, ctx ApplyContext) (MutationBatch, Result, Effects, error) {
	if task.State != StateLeased {
		return reduceReject(CodeInvalidState)
	}
	if task.ActiveTokenHash != cmd.Expire.TokenHash || task.LeaseRevision != cmd.Expire.ExpectedRevision {
		return reduceReject(CodeStaleFence)
	}
	return reduceFailure(task, cmd, ctx, cmd.Expire.RetryDelay, cmd.Expire.NextRetryGeneration)
}

func reduceNACK(view ReadView, task TaskRecord, cmd Command, ctx ApplyContext) (MutationBatch, Result, Effects, error) {
	fingerprint, err := NackFingerprint(cmd)
	if err != nil {
		return reduceReject(CodeInvalidCommand)
	}
	if receipt, exists := view.DispositionReceipt(task.ID); exists && receipt.Generation == cmd.Generation && receipt.TokenHash == cmd.NACK.TokenHash && receipt.FromRevision == cmd.NACK.ExpectedRevision {
		if receipt.Fingerprint != fingerprint || receipt.Kind != cmd.Kind {
			return reduceReject(CodeConflict)
		}
		return reduceHistorical(receipt.FirstResult)
	}
	if task.State != StateLeased {
		return reduceReject(CodeInvalidState)
	}
	if task.ActiveTokenHash != cmd.NACK.TokenHash || task.LeaseRevision != cmd.NACK.ExpectedRevision {
		return reduceReject(CodeStaleFence)
	}
	batch, result, effects, err := reduceFailure(task, cmd, ctx, cmd.NACK.RetryDelay, cmd.NACK.NextRetryGeneration)
	if err != nil || result.Code != CodeApplied {
		return batch, result, effects, err
	}
	batch.DispositionReceiptWrites = []DispositionReceipt{{EntryID: task.ID, Generation: task.Generation, TokenHash: task.ActiveTokenHash, FromRevision: task.LeaseRevision, Kind: cmd.Kind, Fingerprint: fingerprint, FirstResult: result}}
	return batch, result, effects, nil
}

func reduceFailure(task TaskRecord, cmd Command, ctx ApplyContext, delay time.Duration, retryGeneration uint64) (MutationBatch, Result, Effects, error) {
	wantRetry := cmd.Kind != CmdPermanentNACK && task.DeliveryCount < task.Policy.MaxDeliveryAttempts
	if wantRetry {
		if delay > task.Policy.RetryMaxDelay {
			return reduceReject(CodeInvalidCommand)
		}
		if task.RetryGeneration == math.MaxUint64 {
			return reduceReject(CodeConflict)
		}
		if retryGeneration != task.RetryGeneration+1 {
			return reduceReject(CodeStaleFence)
		}
	}
	next := task.Clone()
	next.State = StateDLQ
	reduceClearLease(&next)
	next.HasLateAckToken, next.LateAckTokenHash = false, TokenHash{}
	next.ReadySequence, next.RetryDelay = Position{}, 0
	// 最后机会和永久 NACK 不使用重试参数，也不改变历史计数。
	if wantRetry {
		next.State, next.RetryGeneration, next.RetryDelay = StateRetryPending, retryGeneration, delay
		if cmd.Kind == CmdExpire {
			next.HasLateAckToken, next.LateAckTokenHash = true, task.ActiveTokenHash
		}
	}
	if next.State == StateDLQ {
		next.DLQPosition = ctx.Position
		next.RedriveEligible, next.RedriveEligiblePosition = false, Position{}
	}
	return reduceTransition(task, next, cmd, ctx)
}

func reduceRetryReady(task TaskRecord, cmd Command, ctx ApplyContext) (MutationBatch, Result, Effects, error) {
	if task.State != StateRetryPending || task.RetryGeneration != cmd.RetryReady.ExpectedRetryGeneration {
		return reduceReject(CodeStaleFence)
	}
	next := task.Clone()
	next.State, next.ReadySequence, next.RetryDelay = StateAvailable, ctx.Position, 0
	return reduceTransition(task, next, cmd, ctx)
}
