package partition

import (
	"context"
	"errors"

	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/queue"
	"go.etcd.io/raft/v3"
)

const maxPendingBatchFrameBytes uint64 = 16 << 20

// BatchOutcome 是同一批次命令完成后的完整结果。
type BatchOutcome struct {
	Result queue.BatchResult
	Err    error
}

// BatchProposal 表示一条批次 Raft 提议及其完整完成通知。
type BatchProposal struct {
	Origin logcodec.Origin
	Done   <-chan BatchOutcome
}

// ProposeBatch 提交一条受信的内部批次命令。
func (r *Runner) ProposeBatch(ctx context.Context, command queue.BatchCommand) (BatchProposal, error) {
	if r == nil || ctx == nil || ctx.Err() != nil {
		return BatchProposal{}, ErrNotAdmitted
	}
	if command.QueueUID != r.identity.Scope.QueueUID || command.PartitionUID != r.identity.Scope.PartitionUID {
		return BatchProposal{}, ErrNotAdmitted
	}
	if err := logcodec.CheckBatchCommandBudget(command); err != nil {
		return BatchProposal{}, errors.Join(ErrNotAdmitted, err)
	}
	return r.proposeBatchOwned(ctx, command, auth.Session{}, false, 0)
}

// proposeBatchOwned 只接收已完成有界预检的值，再复制并生成唯一帧。
func (r *Runner) proposeBatchOwned(ctx context.Context, command queue.BatchCommand, session auth.Session, authorized bool, policyGeneration uint64) (BatchProposal, error) {
	if !r.runtime.enabled.Load() {
		return BatchProposal{}, ErrStopped
	}
	owned := command.Clone()
	sequence := r.sequence.Add(1)
	if sequence == 0 {
		r.fail(ErrStopped)
		return BatchProposal{}, ErrStopped
	}
	origin := logcodec.Origin{ReplicaID: r.identity.ReplicaID, RunID: r.directory.RunID(), Sequence: sequence}
	frame, err := logcodec.Encode(logcodec.Frame{Kind: logcodec.KindBatch, Scope: r.identity.Scope, Origin: origin, Batch: &owned})
	if err != nil {
		return BatchProposal{}, errors.Join(ErrNotAdmitted, err)
	}
	if uint64(len(frame)) > maxPendingBatchFrameBytes {
		return BatchProposal{}, errors.Join(ErrNotAdmitted, errors.New("批次帧超过 pending 字节预算"))
	}
	reply, err := r.callBatchSynchronous(ownerRequest{
		kind: requestProposeBatch, ctx: ctx, frame: frame,
		session: session, authorized: authorized, policyGeneration: policyGeneration,
	})
	return reply.batchProposal, err
}

// callBatchSynchronous 入队后只在 owner 实际答复或真实关闭后返回。
func (r *Runner) callBatchSynchronous(request ownerRequest) (ownerReply, error) {
	if request.ctx == nil {
		return ownerReply{}, errors.New("请求context不能为空")
	}
	if !r.runtime.enabled.Load() {
		return ownerReply{}, ErrStopped
	}
	if err := request.ctx.Err(); err != nil {
		return ownerReply{}, errors.Join(ErrNotAdmitted, err)
	}
	request.epoch = r.runtime.epoch()
	request.reply = make(chan ownerReply, 1)
	select {
	case r.inbox <- request:
	default:
		return ownerReply{}, ErrNotAdmitted
	}
	select {
	case reply := <-request.reply:
		return reply, reply.err
	case <-r.done:
		select {
		case reply := <-request.reply:
			return reply, reply.err
		default:
			return ownerReply{}, ErrStopped
		}
	}
}

func (r *Runner) admitBatch(data []byte, ctx context.Context, epoch uint64, session auth.Session, authorized bool, policyGeneration uint64) (BatchProposal, error) {
	frame, err := logcodec.Decode(data)
	if err != nil {
		return BatchProposal{}, errors.Join(ErrNotAdmitted, err)
	}
	if frame.Kind != logcodec.KindBatch || frame.Batch == nil || frame.Scope != r.identity.Scope || frame.Origin.ReplicaID != r.identity.ReplicaID || frame.Origin.RunID != r.directory.RunID() || frame.ExecutionSource != nil {
		return BatchProposal{}, ErrNotAdmitted
	}
	if err := frame.Batch.Validate(); err != nil {
		return BatchProposal{}, errors.Join(ErrNotAdmitted, err)
	}
	if !authorized {
		return BatchProposal{}, ErrNotAdmitted
	}
	class, classified := classifyBatch(frame.Batch.Kind)
	if !classified {
		return BatchProposal{}, ErrNotAdmitted
	}
	if ctx.Err() != nil {
		return BatchProposal{}, errors.Join(ErrNotAdmitted, ctx.Err())
	}
	metaState, err := r.state.Meta()
	if err != nil {
		return BatchProposal{}, err
	}
	status := r.node.Status()
	termAtCommit, _ := r.memory.Term(status.Commit)
	var authAdmission auth.Admission
	var creationAdmission CreationAdmission
	var expectedExecution queue.ServiceExecution
	if r.options.CreationGate != nil || authorized {
		facts, stateErr := r.state.ReplicaState()
		if stateErr != nil {
			return BatchProposal{}, stateErr
		}
		creationAdmission = CreationAdmission{Scope: r.identity.Scope, RunID: r.directory.RunID(), LifecycleEpoch: uint64(facts.Queue.Fence.Epoch), RuntimeEpoch: epoch}
		if authorized {
			permissions, permissionErr := auth.PermissionsForQueueCommand(frame.Batch.Kind)
			if permissionErr != nil || facts.Queue.QueueUID != r.identity.Scope.QueueUID || facts.Queue.PartitionUID != r.identity.Scope.PartitionUID || facts.Queue.OwnerGroupUID != r.identity.Scope.OwnerGroupUID || frame.Batch.QueueUID != facts.Queue.QueueUID || frame.Batch.PartitionUID != facts.Queue.PartitionUID {
				return BatchProposal{}, auth.ErrPermissionDenied
			}
			authAdmission = auth.Admission{Scope: auth.ScopeData, QueueUID: facts.Queue.QueueUID, PartitionUID: facts.Queue.PartitionUID, OwnerGroupUID: facts.Queue.OwnerGroupUID, LifecycleEpoch: uint64(facts.Queue.Fence.Epoch), Operation: frame.Batch.Kind, Permissions: permissions}
			target, targetErr := r.dataServiceTarget(uint64(facts.Queue.Fence.Epoch), r.dataTarget.PlacementEpoch)
			if targetErr != nil {
				return BatchProposal{}, targetErr
			}
			expectedExecution, err = r.options.AuthGate.DataExecution(session, target)
			if err != nil {
				return BatchProposal{}, err
			}
			frame.ExecutionSource = &queue.DataExecutionSource{Service: &expectedExecution}
			data, err = logcodec.Encode(frame)
			if err != nil {
				return BatchProposal{}, errors.Join(ErrNotAdmitted, err)
			}
		}
	}
	done := make(chan BatchOutcome, 1)
	frameBytes := uint64(len(data))
	err = r.runtime.run(epoch, func() error {
		if ctx.Err() != nil {
			return errors.Join(ErrNotAdmitted, ctx.Err())
		}
		if r.runtime.epoch() != epoch || !r.runtime.enabled.Load() {
			return ErrStopped
		}
		if status.RaftState != raft.StateLeader {
			return ErrNotLeader
		}
		if !r.timerReady || metaState.GenesisPosition.Index == 0 || termAtCommit != status.Term || metaState.AppliedIndex != status.Commit {
			return ErrNotReady
		}
		if frameBytes > maxPendingBatchFrameBytes {
			return ErrNotAdmitted
		}
		if r.options.AdmissionLimits == nil {
			if len(r.pending) >= 256 || r.batchPendingBytes > maxPendingBatchFrameBytes-frameBytes {
				return ErrNotAdmitted
			}
		} else if reason := r.publicAdmissionReason(class, frameBytes, false); reason != AdmissionRejectNone {
			r.noteAdmissionReject(reason)
			return admissionError(reason)
		}
		appendProposal := func() error {
			if ctx.Err() != nil || r.runtime.epoch() != epoch || !r.runtime.enabled.Load() {
				return errors.Join(ErrNotAdmitted, ctx.Err(), ErrStopped)
			}
			publishBytes := uint64(0)
			if r.options.AdmissionLimits != nil && frame.Batch.Kind == queue.CmdPublishBatch {
				if !r.options.PublishBudget.TryAcquire(frameBytes) {
					r.noteAdmissionReject(AdmissionRejectNodePublishBytes)
					return ErrNotAdmitted
				}
				publishBytes = frameBytes
			}
			if err := r.node.Propose(data); err != nil {
				if publishBytes != 0 {
					r.options.PublishBudget.Release(publishBytes)
				}
				return errors.Join(ErrNotAdmitted, err)
			}
			r.startObservedOperation(frame.Origin, ctx, observationOperationForCommand(frame.Batch.Kind))
			p := pendingProposal{batchDone: done, ctx: ctx, batchFrameBytes: frameBytes, admissionClass: class, frameBytes: frameBytes, publishBytes: publishBytes, publicReservation: r.options.AdmissionLimits != nil}
			r.pending[frame.Origin] = p
			r.batchPendingBytes += frameBytes
			p.stopCancel = context.AfterFunc(ctx, func() { r.signalBatchCancel() })
			r.pending[frame.Origin] = p
			r.admissionRejectReason = AdmissionRejectNone
			return nil
		}
		finalAppend := appendProposal
		if policyGeneration != 0 {
			current := r.policyStatus(metaState, status, termAtCommit)
			old := finalAppend
			finalAppend = func() error { return r.policyGate.admit(policyGeneration, current, old) }
		}
		if r.options.CreationGate != nil {
			old := finalAppend
			finalAppend = func() error { return r.options.CreationGate.Admit(creationAdmission, old) }
		}
		if authorized {
			return r.options.AuthGate.AdmitDataExecution(session, authAdmission, expectedExecution, finalAppend)
		}
		return finalAppend()
	})
	if err != nil {
		return BatchProposal{}, err
	}
	return BatchProposal{Origin: frame.Origin, Done: done}, nil
}

func (r *Runner) signalBatchCancel() {
	if r.batchCancelWake == nil {
		return
	}
	select {
	case r.batchCancelWake <- struct{}{}:
	default:
	}
}

func (r *Runner) completeCanceledBatches() {
	origins := make([]logcodec.Origin, 0)
	for origin, pending := range r.pending {
		if pending.ctx != nil && pending.ctx.Err() != nil && (pending.batchDone != nil || pending.publicReservation) {
			origins = append(origins, origin)
		}
	}
	for _, origin := range origins {
		if pending, ok := r.pending[origin]; ok && pending.batchDone != nil {
			r.completeBatchUnknown(origin)
		} else {
			r.notifyPendingUnknown(origin)
		}
	}
}

func (r *Runner) abandonBatchPending() {
	origins := make([]logcodec.Origin, 0)
	for origin, pending := range r.pending {
		if pending.batchDone != nil || pending.publicReservation {
			origins = append(origins, origin)
		}
	}
	for _, origin := range origins {
		if pending, ok := r.pending[origin]; ok && pending.batchDone != nil {
			r.completeBatchUnknown(origin)
		} else {
			r.notifyPendingUnknown(origin)
		}
	}
}

func (r *Runner) completeBatchUnknown(origin logcodec.Origin) {
	pending, ok := r.pending[origin]
	if !ok || pending.batchDone == nil {
		return
	}
	if pending.publicReservation {
		if pending.unknownNotified {
			return
		}
		pending.unknownNotified = true
		r.pending[origin] = pending
	} else {
		r.releasePending(origin, pending)
	}
	select {
	case pending.batchDone <- BatchOutcome{Err: ErrUnknown}:
	default:
	}
}

func (r *Runner) notifyPendingUnknown(origin logcodec.Origin) {
	pending, ok := r.pending[origin]
	if !ok {
		return
	}
	if pending.publicReservation {
		if pending.unknownNotified {
			return
		}
		pending.unknownNotified = true
		r.pending[origin] = pending
	} else {
		return
	}
	if pending.batchDone != nil {
		select {
		case pending.batchDone <- BatchOutcome{Err: ErrUnknown}:
		default:
		}
	} else if pending.done != nil {
		select {
		case pending.done <- Outcome{Err: ErrUnknown}:
		default:
		}
	}
}

func (r *Runner) resetPublicPending() {
	r.endAllObservedOperations(ObserveUnknown)
	for origin, pending := range r.pending {
		if !pending.publicReservation {
			continue
		}
		r.notifyPendingUnknown(origin)
		if current, ok := r.pending[origin]; ok {
			r.releasePending(origin, current)
		}
	}
}

func (r *Runner) releaseAllPendingAtClose() {
	for origin, pending := range r.pending {
		if !pending.publicReservation {
			continue
		}
		r.notifyPendingUnknown(origin)
		if current, ok := r.pending[origin]; ok {
			r.releasePending(origin, current)
		}
	}
}

func (r *Runner) completeBatch(origin logcodec.Origin, result queue.BatchResult) {
	pending, ok := r.pending[origin]
	if !ok || pending.batchDone == nil {
		return
	}
	r.releasePending(origin, pending)
	outcome := BatchOutcome{Result: result.Clone()}
	if pending.ctx != nil && pending.ctx.Err() != nil {
		outcome = BatchOutcome{Err: ErrUnknown}
	}
	select {
	case pending.batchDone <- outcome:
	default:
	}
}

func (r *Runner) releasePending(origin logcodec.Origin, pending pendingProposal) {
	current, ok := r.pending[origin]
	if !ok {
		return
	}
	pending = current
	delete(r.pending, origin)
	if pending.claimCount != 0 && !pending.claimReservationsReleased {
		if pending.claimCount >= r.reserved {
			r.reserved = 0
		} else {
			r.reserved -= pending.claimCount
		}
	} else if pending.claim {
		if r.reserved > 0 {
			r.reserved--
		}
	}
	if pending.claimCount != 0 {
		r.releaseClaimPending(origin)
	}
	if pending.claim || pending.claimCount != 0 {
		for id, reservedOrigin := range r.claimReservations {
			if reservedOrigin == origin {
				delete(r.claimReservations, id)
			}
		}
	}
	delete(r.timerPending, pending.timerKey)
	if pending.batchFrameBytes != 0 {
		if pending.batchFrameBytes >= r.batchPendingBytes {
			r.batchPendingBytes = 0
		} else {
			r.batchPendingBytes -= pending.batchFrameBytes
		}
	}
	if pending.publishBytes != 0 && r.options.PublishBudget != nil {
		r.options.PublishBudget.Release(pending.publishBytes)
		pending.publishBytes = 0
	}
	if pending.stopCancel != nil {
		pending.stopCancel()
	}
}
