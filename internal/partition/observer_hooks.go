package partition

import (
	"context"
	"sync"
	"unicode/utf8"

	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/queue"
)

// ObservationOperation 是可进入分布式trace的有限操作集合。
type ObservationOperation string

const (
	ObservePublish    ObservationOperation = "publish"
	ObserveClaim      ObservationOperation = "claim"
	ObserveRenew      ObservationOperation = "renew"
	ObserveACK        ObservationOperation = "ack"
	ObserveNACK       ObservationOperation = "nack"
	ObserveExpire     ObservationOperation = "expire"
	ObserveRedrive    ObservationOperation = "redrive"
	ObserveSettlement ObservationOperation = "settlement"
	ObserveQuery      ObservationOperation = "query"
	ObserveRaftApply  ObservationOperation = "raft_apply"
	ObserveSnapshot   ObservationOperation = "snapshot"
	ObserveRepair     ObservationOperation = "repair"
	ObserveAdmission  ObservationOperation = "admission"
)

// ObservationResult 是span结束时允许导出的固定结果集合。
type ObservationResult string

const (
	ObserveApplied           ObservationResult = "applied"
	ObserveRejected          ObservationResult = "rejected"
	ObserveUnknown           ObservationResult = "unknown"
	ObserveFailed            ObservationResult = "failed"
	ObserveAccepted          ObservationResult = "accepted"
	ObserveNotLeader         ObservationResult = "not_leader"
	ObserveNodeOverloaded    ObservationResult = "node_overloaded"
	ObserveApplyBackpressure ObservationResult = "apply_backpressure"
	ObserveTooManyWaiters    ObservationResult = "too_many_waiters"
	ObserveRateLimited       ObservationResult = "rate_limited"
)

// OperationSpan只记录白名单位置与固定结果，不接收错误文本或任意属性。
type OperationSpan interface {
	End(result ObservationResult, position queue.Position, term uint64)
}

// OperationObserver.StartOperation必须是本地、有界且非阻塞的；它不得调用网络或任意Writer。
type OperationObserver interface {
	StartOperation(ctx context.Context, operation ObservationOperation, scope logcodec.Scope) (context.Context, OperationSpan)
}

type SnapshotObservationPhase string

const (
	SnapshotPhaseTransfer SnapshotObservationPhase = "transfer"
	SnapshotPhaseInstall  SnapshotObservationPhase = "install"
)

// SnapshotOperationObserver允许快照工作记录固定phase属性，仍复用本机有界observer。
type SnapshotOperationObserver interface {
	StartSnapshot(ctx context.Context, scope logcodec.Scope, phase SnapshotObservationPhase) OperationSpan
}

func validObservationOperation(operation ObservationOperation) bool {
	switch operation {
	case ObservePublish, ObserveClaim, ObserveRenew, ObserveACK, ObserveNACK, ObserveExpire,
		ObserveRedrive, ObserveSettlement, ObserveQuery, ObserveRaftApply, ObserveSnapshot, ObserveRepair, ObserveAdmission:
		return true
	default:
		return false
	}
}

func startSnapshotOperation(observer OperationObserver, ctx context.Context, scope logcodec.Scope, phase SnapshotObservationPhase) (span *guardedOperationSpan) {
	if observer == nil || ctx == nil || !validObserverScope(scope) || phase != SnapshotPhaseTransfer && phase != SnapshotPhaseInstall {
		return nil
	}
	snapshotObserver, ok := observer.(SnapshotOperationObserver)
	if !ok {
		return nil
	}
	defer func() {
		if recover() != nil {
			span = nil
		}
	}()
	inner := snapshotObserver.StartSnapshot(ctx, scope, phase)
	if inner == nil {
		return nil
	}
	return &guardedOperationSpan{span: inner}
}

func validObservationResult(result ObservationResult) bool {
	switch result {
	case ObserveApplied, ObserveRejected, ObserveUnknown, ObserveFailed, ObserveAccepted, ObserveNotLeader,
		ObserveNodeOverloaded, ObserveApplyBackpressure, ObserveTooManyWaiters, ObserveRateLimited:
		return true
	default:
		return false
	}
}

func validObserverScope(scope logcodec.Scope) bool {
	queueUID, partitionUID := string(scope.QueueUID), string(scope.PartitionUID)
	return queueUID != "" && partitionUID != "" && len(queueUID) <= 128 && len(partitionUID) <= 128 && utf8.ValidString(queueUID) && utf8.ValidString(partitionUID)
}

func observationOperationForCommand(kind queue.CommandKind) ObservationOperation {
	switch kind {
	case queue.CmdPublish, queue.CmdPublishBatch:
		return ObservePublish
	case queue.CmdClaim:
		return ObserveClaim
	case queue.CmdRenew, queue.CmdRenewBatch:
		return ObserveRenew
	case queue.CmdACK, queue.CmdACKBatch:
		return ObserveACK
	case queue.CmdRetryableNACK, queue.CmdPermanentNACK, queue.CmdNACKBatch:
		return ObserveNACK
	case queue.CmdExpire, queue.CmdRetryReady:
		return ObserveExpire
	case queue.CmdRedrive, queue.CmdForceRedrive, queue.CmdMarkRedriveEligible:
		return ObserveRedrive
	case queue.CmdQueueFence, queue.CmdDiscard, queue.CmdPruneTerminalReceipts, queue.CmdPruneAuditRecords, queue.CmdPruneAdminActions:
		return ObserveSettlement
	default:
		return ""
	}
}

func observationResultForCode(code queue.ResultCode) ObservationResult {
	switch code {
	case queue.CodeApplied, queue.CodeAlreadyApplied:
		return ObserveApplied
	case queue.CodeInvalidCommand, queue.CodeInvalidState, queue.CodeConflict, queue.CodeStaleFence,
		queue.CodeNotFound, queue.CodeQueueIDMismatch, queue.CodeQueueDeleted:
		return ObserveRejected
	default:
		return ObserveFailed
	}
}

type guardedOperationSpan struct {
	span OperationSpan
	once sync.Once
}

// startOperationObserver隔离observer panic；调用者只允许传入本机Recorder适配器。
func startOperationObserver(observer OperationObserver, ctx context.Context, operation ObservationOperation, scope logcodec.Scope) (child context.Context, span *guardedOperationSpan) {
	if observer == nil || ctx == nil || !validObservationOperation(operation) || !validObserverScope(scope) {
		return ctx, nil
	}
	defer func() {
		if recover() != nil {
			child, span = ctx, nil
		}
	}()
	child, inner := observer.StartOperation(ctx, operation, scope)
	if child == nil {
		child = ctx
	}
	if inner == nil {
		return child, nil
	}
	return child, &guardedOperationSpan{span: inner}
}

func (s *guardedOperationSpan) end(result ObservationResult, position queue.Position, term uint64) {
	if s == nil || s.span == nil || !validObservationResult(result) {
		return
	}
	s.once.Do(func() {
		defer func() { _ = recover() }()
		s.span.End(result, position, term)
	})
}

func (r *Runner) startObservedOperation(origin logcodec.Origin, ctx context.Context, operation ObservationOperation) {
	if r == nil || r.options.OperationObserver == nil || !validObservationOperation(operation) || !validObserverScope(r.identity.Scope) {
		return
	}
	limit := 256
	if r.options.AdmissionLimits != nil {
		limit = int(r.options.AdmissionLimits.PendingEntries)
	}
	if limit <= 0 || len(r.operationSpans) >= limit {
		return
	}
	_, span := startOperationObserver(r.options.OperationObserver, ctx, operation, r.identity.Scope)
	if span == nil {
		return
	}
	if r.operationSpans == nil {
		r.operationSpans = make(map[logcodec.Origin]*guardedOperationSpan)
	}
	r.operationSpans[origin] = span
}

func (r *Runner) endObservedOperation(origin logcodec.Origin, result ObservationResult, position queue.Position, term uint64) {
	if r == nil || len(r.operationSpans) == 0 {
		return
	}
	span := r.operationSpans[origin]
	delete(r.operationSpans, origin)
	span.end(result, position, term)
}

func (r *Runner) endAllObservedOperations(result ObservationResult) {
	if r == nil {
		return
	}
	for origin := range r.operationSpans {
		r.endObservedOperation(origin, result, queue.Position{}, 0)
	}
}

func batchObservationResult(result queue.BatchResult) ObservationResult {
	if len(result.Items) == 0 {
		return ObserveFailed
	}
	for _, item := range result.Items {
		if item.Code != queue.CodeApplied && item.Code != queue.CodeAlreadyApplied {
			return ObserveRejected
		}
	}
	return ObserveApplied
}
