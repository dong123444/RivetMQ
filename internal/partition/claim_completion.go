package partition

import (
	"errors"

	"github.com/dong123444/RivetMQ/internal/apicontract"
	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/dataquery"
	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/storage"
	"go.etcd.io/raft/v3"
)

type claimDeliveryData struct {
	rawToken []byte
	envelope queue.MessageEnvelope
}

type pendingClaim struct {
	origin         logcodec.Origin
	request        ownerRequest
	target         apicontract.Target
	term           uint64
	session        uint64
	epoch          uint64
	lifecycleEpoch uint64
	deliveries     []claimDeliveryData
	entryIDs       []queue.EntryID
	itemCount      int
	activeBytes    uint64
	applyIndex     uint64
	callerGone     bool
	callerCanceled bool
	execution      queue.ServiceExecution
	releaseReadID  [16]byte
	releaseIO      bool // owner持有；原生释放读取退出前保留敏感预算
}

func (r *Runner) completeClaim(origin logcodec.Origin, result queue.BatchResult) {
	proposal, ok := r.pending[origin]
	pc := r.claimPending[origin]
	if !ok || proposal.claimCount == 0 || pc == nil {
		return
	}
	if len(result.Items) != pc.itemCount {
		r.fail(&storage.Fault{Code: storage.FaultCorrupt, Cause: errors.New("ClaimBatch apply 结果与输入项数不匹配")})
		r.replyClaimUnknown(pc)
		r.releasePending(origin, proposal)
		return
	}
	for i, item := range result.Items {
		if item.Code == queue.CodeApplied && (item.AppliedPosition != (queue.Position{Index: pc.applyIndex, Ordinal: uint32(i)}) || item.EntryID != pc.entryIDs[i]) {
			r.fail(&storage.Fault{Code: storage.FaultCorrupt, Cause: errors.New("ClaimBatch apply 位置或 EntryID 与原输入不匹配")})
			r.replyClaimUnknown(pc)
			r.releasePending(origin, proposal)
			return
		}
	}
	if pc.callerGone {
		r.releasePending(origin, proposal)
		return
	}
	outcome := apicontract.ClaimOutcome{}
	var successful int
	for i, item := range result.Items {
		if item.Code != queue.CodeApplied {
			continue
		}
		delivery, err := apicontract.NewClaimDelivery(item, pc.deliveries[i].envelope, pc.deliveries[i].rawToken)
		if err != nil {
			r.fail(&storage.Fault{Code: storage.FaultCorrupt, Cause: errors.Join(errors.New("ClaimBatch APPLIED 结果不符合 Delivery 合同"), err)})
			r.replyClaimUnknown(pc)
			r.releasePending(origin, proposal)
			return
		}
		outcome.Deliveries = append(outcome.Deliveries, delivery)
		successful++
	}
	if successful > 0 {
		outcome.Result = queue.Result{Code: queue.CodeApplied, AppliedPosition: queue.Position{Index: pc.applyIndex}}
	} else {
		failure := queue.Result{Code: queue.CodeInvalidState, AppliedPosition: queue.Position{Index: pc.applyIndex}}
		if len(result.Items) != 0 && result.Items[0].Code != "" {
			failure.Code = result.Items[0].Code
		}
		outcome.Result = failure
	}
	if pc.callerGone || pc.request.ctx == nil || pc.request.ctx.Err() != nil {
		r.replyClaimUnknown(pc)
		r.releasePending(origin, proposal)
		return
	}
	// 正文IO和实际apply均已完成；再取得本次独立多数派屏障才允许释放。
	request := pc.request
	request.query.Consistency = dataquery.ConsistencyLinearizable
	pending := &pendingDataRead{request: request}
	if reply := r.registerDataRead(pending); !reply.deferred {
		r.replyClaimUnknown(pc)
		r.releasePending(origin, proposal)
		return
	}
	pending.claim, pending.outcome = pc, outcome
	pc.releaseReadID = pending.proof.RequestID
}

func (r *Runner) deliverClaimOutcome(pc *pendingClaim, outcome apicontract.ClaimOutcome, readIndex uint64, state storage.ReplicaState, current bool) {
	if pc == nil || pc.request.reply == nil || pc.callerGone {
		return
	}
	if !current {
		r.replyClaimUnknown(pc)
		return
	}
	ownedOutcome := outcome.Clone()
	validate := func() error {
		if err := pc.request.ctx.Err(); err != nil {
			return err
		}
		if !r.runtime.enabled.Load() || r.runtime.epoch() != pc.epoch {
			return ErrStopped
		}
		status := r.node.Status()
		if readIndex == 0 || readIndex < pc.applyIndex || status.RaftState != raft.StateLeader || status.Term != pc.term || r.leaderTerm != pc.term || r.session != pc.session || status.Commit < readIndex || state.Meta.AppliedIndex < readIndex {
			return ErrNotLeader
		}
		q := state.Queue
		if q.QueueUID != r.identity.Scope.QueueUID || q.PartitionUID != r.identity.Scope.PartitionUID || q.OwnerGroupUID != r.identity.Scope.OwnerGroupUID || uint64(q.Fence.Epoch) != pc.lifecycleEpoch {
			return auth.ErrPermissionDenied
		}
		return nil
	}
	if pc.request.authorized {
		if r.options.AuthGate == nil {
			r.replyClaimUnknown(pc)
			return
		}
		resource := auth.ResourceRequest{Scope: auth.ScopeData, QueueUIDs: []queue.QueueUID{state.Queue.QueueUID}, PartitionUID: state.Queue.PartitionUID, OwnerGroupUID: state.Queue.OwnerGroupUID, LifecycleEpoch: uint64(state.Queue.Fence.Epoch), Operation: queue.CmdClaim}
		if err := r.runtime.run(pc.epoch, func() error {
			return r.options.AuthGate.ReleaseDataExecution(pc.request.session, resource, pc.execution, func() error {
				if err := validate(); err != nil {
					return err
				}
				replyOwner(pc.request, ownerReply{claimOutcome: ownedOutcome})
				return nil
			})
		}); err != nil {
			r.replyClaimUnknown(pc)
		}
		return
	}
	if err := r.runtime.run(pc.epoch, func() error {
		if err := validate(); err != nil {
			return err
		}
		replyOwner(pc.request, ownerReply{claimOutcome: ownedOutcome})
		return nil
	}); err != nil {
		r.replyClaimUnknown(pc)
		return
	}
}

func (r *Runner) replyClaimUnknown(pc *pendingClaim) {
	if pc == nil || pc.callerGone || pc.request.reply == nil {
		return
	}
	pc.callerGone = true
	replyOwner(pc.request, ownerReply{err: ErrUnknown})
	clearClaimDeliveryData(pc.deliveries)
	pc.deliveries = nil
}

// releaseClaimSensitiveBudget 在实际处理路径退出后释放敏感暂存预算。
// Raft proposal 仍不确定时，pending 与 EntryID reservation 继续保留。
func (r *Runner) releaseClaimSensitiveBudget(pc *pendingClaim) {
	if pc == nil || pc.activeBytes == 0 || pc.releaseIO {
		return
	}
	r.options.ClaimBudget.releaseBytes(pc.activeBytes)
	pc.activeBytes = 0
}

func (r *Runner) releaseClaimPending(origin logcodec.Origin) {
	pc := r.claimPending[origin]
	if pc == nil {
		return
	}
	delete(r.claimPending, origin)
	// 换主/快照/关闭也可先结束proposal；丢弃其延后释放，保留轻量ReadState占位。
	if read := r.dataReads[pc.releaseReadID]; read != nil && read.claim == pc {
		delete(r.dataReads, pc.releaseReadID)
		read.claim, read.outcome = nil, apicontract.ClaimOutcome{}
		read.request.reply = nil
	}
	for id, reservedOrigin := range r.claimReservations {
		if reservedOrigin == origin {
			delete(r.claimReservations, id)
		}
	}
	clearClaimDeliveryData(pc.deliveries)
	r.releaseClaimSensitiveBudget(pc)
	if pc.request.ctx != nil && pc.request.ctx.Err() != nil {
		r.replyClaimUnknown(pc)
	}
	r.signalClaimWake()
}
