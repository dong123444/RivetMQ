package partition

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"time"

	"github.com/dong123444/RivetMQ/internal/apicontract"
	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/dataquery"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/storage"
	"go.etcd.io/raft/v3"
)

const dataReadCapacity = 64

const dataReadBeforeQueryPoint storage.Point = "before_data_read_query"

const dataReadBeforeAuthorityViewPoint storage.Point = "before_data_read_authority_view"

const dataReadBeforeReadIndexPoint storage.Point = "before_data_read_readindex"

const dataReadAfterRegisterPoint storage.Point = "after_data_read_registered"

const dataReadAfterReadStatePoint storage.Point = "after_data_read_readstate"

type pendingDataRead struct {
	request  ownerRequest
	proof    DataReadProof
	ctx      [48]byte
	read     uint64
	reserved bool
	resource auth.ResourceRequest
	claim    *pendingClaim
	outcome  apicontract.ClaimOutcome
	body     *pendingServiceBodyRead
}

func (r *Runner) notifyDataReadOwner() {
	select {
	case r.dataReadWake <- struct{}{}:
	default:
	}
}

func (r *Runner) beginDataRead(request ownerRequest) ownerReply {
	if request.ctx == nil {
		return ownerReply{err: context.Canceled}
	}
	if err := request.ctx.Err(); err != nil {
		return ownerReply{err: err}
	}
	if err := request.query.Validate(); err != nil {
		return ownerReply{err: err}
	}
	if request.serviceReadExecution != nil {
		return ownerReply{err: auth.ErrPermissionDenied}
	}
	if request.dataReadAuthorized {
		return r.startServiceAuthorityReadIO(request)
	}
	if localPartitionStatusRead(request) {
		return r.startLocalStatusRead(request, auth.ResourceRequest{})
	}
	return r.registerDataRead(&pendingDataRead{request: request})
}

// registerDataRead仅登记有界ReadIndex，owner继续处理Raft，不等待网络返回。
func (r *Runner) registerDataRead(p *pendingDataRead) ownerReply {
	request := p.request
	if err := request.ctx.Err(); err != nil {
		return ownerReply{err: err}
	}
	status := r.node.Status()
	if status.RaftState != raft.StateLeader || !r.timerReady || r.session == 0 || !r.runtime.enabled.Load() {
		return ownerReply{err: ErrNotLeader}
	}
	if len(r.dataReads)+r.serviceReadCount() >= dataReadCapacity || len(r.dataReadReservations)+r.serviceReadCount() >= dataReadCapacity || r.dataReadSequence == ^uint64(0) {
		return ownerReply{err: ErrNotAdmitted}
	}
	r.dataReadSequence++
	requestID, err := randomNonzeroReadID()
	if err != nil {
		return ownerReply{err: err}
	}
	runID := r.directory.RunID()
	ctxBytes := dataReadContext(runID, r.session, r.dataReadSequence, requestID)
	p.ctx, p.reserved = ctxBytes, true
	p.proof = DataReadProof{Scope: r.identity.Scope, ReplicaID: r.identity.ReplicaID, RunID: runID, RequestID: requestID, LeaderSession: r.session, RuntimeEpoch: request.epoch, ObservedTerm: status.Term, Consistency: request.query.Consistency}
	key := string(ctxBytes[:])
	r.dataReads[requestID] = p
	r.dataReadReservations[key] = p
	if r.options.Hook != nil {
		if err := r.options.Hook(dataReadBeforeReadIndexPoint); err != nil {
			delete(r.dataReads, requestID)
			delete(r.dataReadReservations, key)
			r.fail(err)
			return ownerReply{err: err}
		}
	}
	if err := r.runtime.run(request.epoch, func() error { r.node.ReadIndex(ctxBytes[:]); return nil }); err != nil {
		delete(r.dataReads, requestID)
		delete(r.dataReadReservations, key)
		return ownerReply{err: err}
	}
	if r.options.Hook != nil {
		if err := r.options.Hook(dataReadAfterRegisterPoint); err != nil {
			delete(r.dataReads, requestID)
			return ownerReply{err: err}
		}
	}
	return ownerReply{deferred: true}
}

func (r *Runner) processDataReadWake() {
	for id, pending := range r.dataReads {
		ctxErr := error(nil)
		if pending.request.ctx != nil {
			ctxErr = pending.request.ctx.Err()
		}
		stale := pending.request.epoch != r.runtime.epoch() || !r.runtime.enabled.Load()
		if ctxErr == nil && !stale {
			continue
		}
		err := ctxErr
		if err == nil {
			err = ErrStopped
		}
		r.finishDataRead(id, ownerReply{err: err})
	}
}

func (r *Runner) consumeDataReadStates(states []raft.ReadState) {
	for _, state := range states {
		if len(state.RequestCtx) != 48 || state.Index == 0 {
			continue
		}
		pending := r.dataReadReservations[string(state.RequestCtx)]
		if pending == nil || !pending.reserved || string(state.RequestCtx) != string(pending.ctx[:]) {
			continue
		}
		delete(r.dataReadReservations, string(pending.ctx[:]))
		pending.reserved = false
		pending.read = state.Index
	}
}

func (r *Runner) completeDataReads() {
	status := r.node.Status()
	for id, pending := range r.dataReads {
		if pending.reserved || pending.read == 0 {
			continue
		}
		// 该水位只推进到数据库事务成功提交之后；最终proof仍取QueryData同事务的meta。
		if r.runtime.progress.Load().index < pending.read || status.Commit < pending.read {
			continue
		}
		if pending.request.reply == nil {
			delete(r.dataReads, id)
			continue
		}
		if err := pending.request.ctx.Err(); err != nil {
			r.finishDataRead(id, ownerReply{err: err})
			continue
		}
		if !r.runtime.enabled.Load() || pending.proof.RuntimeEpoch != r.runtime.epoch() || status.RaftState != raft.StateLeader || status.Term != pending.proof.ObservedTerm || r.session != pending.proof.LeaderSession || status.Commit < pending.read {
			r.finishDataRead(id, ownerReply{err: ErrStopped})
			continue
		}
		if pending.claim != nil {
			reply := r.startServiceQueryReadTask(pending, serviceReadClaimRelease)
			if reply.deferred {
				delete(r.dataReads, id)
			} else {
				r.finishDataRead(id, reply)
			}
			continue
		}
		if pending.request.retirementRead != nil {
			reply := r.startServiceQueryReadTask(pending, serviceReadRetirementFence)
			if reply.deferred {
				delete(r.dataReads, id)
			} else {
				r.finishDataRead(id, reply)
			}
			continue
		}
		if pending.request.capabilityRead != nil {
			reply := r.startServiceQueryReadTask(pending, serviceReadCapability)
			if reply.deferred {
				delete(r.dataReads, id)
			} else {
				r.finishDataRead(id, reply)
			}
			continue
		}
		if pending.body != nil {
			reply := r.startServiceQueryReadTask(pending, serviceReadBodyRelease)
			if reply.deferred {
				delete(r.dataReads, id)
			} else {
				r.finishDataRead(id, reply)
			}
			continue
		}
		reply := r.startServiceQueryReadIO(pending)
		if reply.deferred {
			// IO仍在真实运行，取消/关闭必须等worker退出后再答复和归还预算。
			delete(r.dataReads, id)
		} else {
			r.finishDataRead(id, reply)
		}
	}
}

func (r *Runner) finishDataRead(id [16]byte, reply ownerReply) {
	pending := r.dataReads[id]
	if pending == nil {
		return
	}
	delete(r.dataReads, id)
	if body := pending.body; body != nil {
		clear(body.data)
		r.options.ClaimBudget.releaseBytes(body.charge)
		pending.body = nil
	}
	if pc := pending.claim; pc != nil {
		pending.claim, pending.outcome = nil, apicontract.ClaimOutcome{}
		pending.request.reply = nil
		if !reply.delivered {
			r.replyClaimUnknown(pc)
		}
		if proposal, ok := r.pending[pc.origin]; ok {
			r.releasePending(pc.origin, proposal)
		}
		return
	}
	if pending.request.reply != nil && !reply.delivered {
		replyOwner(pending.request, reply)
	}
	pending.request.reply = nil
}

func (r *Runner) invalidateDataReads(err error, clearReservations bool) {
	if clearReservations {
		clear(r.dataReadReservations)
	}
	for id, pending := range r.dataReads {
		if clearReservations && pending.reserved {
			pending.reserved = false
		}
		if clearReservations || !pending.reserved {
			if pending.request.reply != nil {
				r.finishDataRead(id, ownerReply{err: err})
			} else {
				delete(r.dataReads, id)
			}
		}
	}
}

func (r *Runner) releaseDataReadValue(request ownerRequest, resource auth.ResourceRequest, readIndex uint64, original *DataReadProof, metaState storage.StateMeta, queueState queue.QueueState, value dataquery.Value, source *serviceReadSourceObservation) ownerReply {
	var err error
	requestID := [16]byte{}
	if original == nil {
		var idErr error
		requestID, idErr = randomNonzeroReadID()
		if idErr != nil {
			return ownerReply{err: idErr}
		}
	}
	proof := DataReadProof{Scope: r.identity.Scope, ReplicaID: r.identity.ReplicaID, RunID: r.directory.RunID(), RequestID: requestID, LeaderSession: r.session, RuntimeEpoch: request.epoch, ReadIndex: readIndex, Consistency: request.query.Consistency, Value: value.Clone()}
	if original != nil {
		proof.RequestID = original.RequestID
		proof.LeaderSession = original.LeaderSession
		proof.ObservedTerm = original.ObservedTerm
		proof.RunID = original.RunID
	}
	status := r.node.Status()
	proof.ObservedTerm = status.Term
	proof.CommitIndex = status.Commit
	proof.AppliedIndex = metaState.AppliedIndex
	validateRelease := func() error {
		if ctxErr := request.ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		if !r.runtime.enabled.Load() || r.runtime.epoch() != request.epoch {
			return ErrStopped
		}
		current := r.node.Status()
		if (request.query.Consistency == dataquery.ConsistencyLinearizable || readIndex != 0) && (current.RaftState != raft.StateLeader || current.Term != proof.ObservedTerm || current.Term != r.leaderTerm || original != nil && (current.Term != original.ObservedTerm || r.session != original.LeaderSession) || current.Commit < readIndex || current.Commit < proof.CommitIndex || metaState.AppliedIndex < readIndex || r.session != proof.LeaderSession) {
			return ErrNotLeader
		}
		if queueState.QueueUID != r.identity.Scope.QueueUID || queueState.PartitionUID != r.identity.Scope.PartitionUID || queueState.OwnerGroupUID != r.identity.Scope.OwnerGroupUID || request.dataReadAuthorized && uint64(queueState.Fence.Epoch) != resource.LifecycleEpoch {
			return auth.ErrPermissionDenied
		}
		if request.statusLifecycleEpoch != 0 && (request.query.Kind != dataquery.KindPartitionStatus || uint64(queueState.Fence.Epoch) != request.statusLifecycleEpoch) {
			return auth.ErrPermissionDenied
		}
		return nil
	}
	if request.dataReadAuthorized {
		if request.serviceReadExecution != nil {
			// owner只在当前版本使用工作任务的持久核查结果，不进行二次原生IO。
			if err := r.validateServiceReadSource(*request.serviceReadExecution, source); err != nil {
				return ownerReply{err: err}
			}
		}
		release := func() error {
			if err := validateRelease(); err != nil {
				return err
			}
			r.recordDataQuorumObservation(request, proof)
			replyOwner(request, ownerReply{dataRead: proof})
			return nil
		}
		if request.serviceReadExecution != nil {
			err = r.options.AuthGate.ReleaseDataExecution(request.session, resource, *request.serviceReadExecution, release)
		} else {
			err = r.options.AuthGate.Release(request.session, resource, release)
		}
		if err != nil {
			var fault *storage.Fault
			if errors.As(err, &fault) && (fault.Code == storage.FaultCorrupt || fault.Code == storage.FaultIO) {
				r.fail(err)
			}
			return ownerReply{err: err}
		}
		return ownerReply{delivered: true}
	}
	if err = validateRelease(); err != nil {
		return ownerReply{err: err}
	}
	r.recordDataQuorumObservation(request, proof)
	return ownerReply{dataRead: proof}
}

func (r *Runner) recordDataQuorumObservation(request ownerRequest, proof DataReadProof) {
	if proof.ReadIndex == 0 || proof.RuntimeEpoch != request.epoch || proof.LeaderSession == 0 || proof.ObservedTerm == 0 || proof.AppliedIndex < proof.ReadIndex || proof.CommitIndex < proof.ReadIndex {
		return
	}
	status := r.node.Status()
	if !r.runtime.enabled.Load() || r.runtime.epoch() != request.epoch || status.RaftState != raft.StateLeader || status.Term != proof.ObservedTerm || r.session != proof.LeaderSession || status.Commit < proof.ReadIndex {
		return
	}
	now := r.options.Clock.Now()
	if now < request.startedAt {
		return
	}
	r.quorumReadIndex = proof.ReadIndex
	r.quorumTerm = proof.ObservedTerm
	r.quorumLeaderSession = proof.LeaderSession
	r.quorumEpoch = proof.RuntimeEpoch
	r.quorumRequestStarted = request.startedAt
}

func (r *Runner) checkDataReadIOWatchdog() {
	r.checkServiceReadIOWatchdog()
	started := r.dataReadIOStarted.Load()
	if started == 0 {
		return
	}
	startedAt := time.Duration(started - 1)
	now := r.runtime.clock.Now()
	if now < startedAt || now-startedAt < r.runtime.stallLimit || !r.dataReadIOStarted.CompareAndSwap(started, 0) {
		return
	}
	code := storage.FaultIO
	r.runtime.disable(code)
	r.notifyDataReadOwner()
}

func (r *Runner) beginDataReadIO() func() {
	startedAt := int64(r.runtime.clock.Now())
	if startedAt < 0 {
		startedAt = 0
	}
	// 0保留为未活动哨兵；饱和边界下少计1ns，避免编码溢出。
	if startedAt == int64(^uint64(0)>>1) {
		startedAt--
	}
	started := startedAt + 1
	r.dataReadIOStarted.Store(started)
	return func() { r.dataReadIOStarted.CompareAndSwap(started, 0) }
}

// authorizeDataReadView只在owner内消费已读出的事实，不打开数据库事务。
func (r *Runner) authorizeDataReadView(request ownerRequest, state storage.ReplicaState) (auth.ResourceRequest, error) {
	if err := request.ctx.Err(); err != nil {
		return auth.ResourceRequest{}, err
	}
	if !r.runtime.enabled.Load() || r.runtime.epoch() != request.epoch {
		return auth.ResourceRequest{}, ErrStopped
	}
	q := state.Queue
	if q.QueueUID != r.identity.Scope.QueueUID || q.PartitionUID != r.identity.Scope.PartitionUID || q.OwnerGroupUID != r.identity.Scope.OwnerGroupUID {
		return auth.ResourceRequest{}, auth.ErrPermissionDenied
	}
	permission := meta.PermissionQueueInspect
	scope := auth.ScopeData
	if request.query.Kind == dataquery.KindAudit || request.query.Kind == dataquery.KindAdminAction {
		permission = meta.PermissionAuditRead
	}
	if request.query.Kind == dataquery.KindDeliveryStatus {
		permission = meta.PermissionQueueConsume
		scope = auth.ScopeDelivery
	}
	resource := auth.ResourceRequest{Scope: scope, QueueUIDs: []queue.QueueUID{q.QueueUID}, PartitionUID: q.PartitionUID, OwnerGroupUID: q.OwnerGroupUID, LifecycleEpoch: uint64(q.Fence.Epoch), Permission: auth.Permission(permission)}
	if scope == auth.ScopeData {
		admission := auth.Admission{Scope: auth.ScopeData, QueueUID: q.QueueUID, PartitionUID: q.PartitionUID, OwnerGroupUID: q.OwnerGroupUID, LifecycleEpoch: uint64(q.Fence.Epoch), Permission: auth.Permission(permission)}
		if err := r.options.AuthGate.Admit(request.session, admission, func() error { return nil }); err != nil {
			return auth.ResourceRequest{}, err
		}
	} else if err := r.options.AuthGate.Release(request.session, resource, func() error { return nil }); err != nil {
		return auth.ResourceRequest{}, err
	}
	return resource, nil
}

func dataReadContext(runID [16]byte, session, sequence uint64, requestID [16]byte) [48]byte {
	var context [48]byte
	copy(context[:16], runID[:])
	putUint64(context[16:24], session)
	putUint64(context[24:32], sequence)
	copy(context[32:], requestID[:])
	return context
}

func putUint64(dst []byte, value uint64) { binary.BigEndian.PutUint64(dst, value) }

func randomNonzeroReadID() ([16]byte, error) {
	var id [16]byte
	for id == ([16]byte{}) {
		if _, err := rand.Read(id[:]); err != nil {
			return [16]byte{}, err
		}
	}
	return id, nil
}
