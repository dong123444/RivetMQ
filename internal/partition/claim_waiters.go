package partition

import (
	"context"
	"time"

	"github.com/dong123444/RivetMQ/internal/apicontract"
	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/storage"
	"go.etcd.io/raft/v3"
)

const claimBeforeAuthorityViewPoint storage.Point = "before_claim_authority_view"

type claimWaiter struct {
	request        ownerRequest
	target         apicontract.Target
	epoch          uint64
	lifecycleEpoch uint64
	deadline       time.Duration
	resource       auth.ResourceRequest
	ticket         *auth.WaitTicket
	stopContext    func() bool
	timer          *time.Timer
	ticketStop     chan struct{}
	ticketDone     chan struct{}
	finished       bool
	io             *serviceReadIO
	prepared       *claimPreparation
	authorityReady bool
	emptyAtTerm    uint64
	emptyAtIndex   uint64
}

func (r *Runner) signalClaimWake() {
	if r.claimWake == nil {
		return
	}
	select {
	case r.claimWake <- struct{}{}:
	default:
	}
}

func (r *Runner) processClaimWake() {
	r.cancelClaimCallerWait()
	claimsInvalid := !r.runtime.enabled.Load()
	if !claimsInvalid {
		currentEpoch := r.runtime.epoch()
		for _, pc := range r.claimPending {
			if pc.epoch != currentEpoch {
				claimsInvalid = true
				break
			}
		}
	}
	if claimsInvalid {
		r.abandonClaimPending(ErrUnknown)
	}
	for i := 0; i < len(r.claimWaiters); {
		w := r.claimWaiters[i]
		// 原生读取在途时只通知取消；由真实退出的完成事件负责收尾。
		if w.io != nil {
			i++
			continue
		}
		if w.deadline != 0 && r.runtime.clock.Now() >= w.deadline {
			r.finishClaimWaiter(i, ownerReply{claimOutcome: apicontract.ClaimOutcome{Empty: true}})
			continue
		}
		if err := r.claimWaiterState(w); err != nil {
			r.finishClaimWaiter(i, ownerReply{err: err})
			continue
		}
		if w.ticket != nil {
			select {
			case <-w.ticket.Done():
				w.ticket.Cancel()
				w.ticket = nil
				r.stopClaimTicketWatcher(w)
				if err := r.refreshClaimAuthority(w); err != nil {
					r.finishClaimWaiter(i, ownerReply{err: err})
					continue
				}
			default:
			}
		}
		i++
	}
	r.processClaimWaiters()
}

func (r *Runner) processClaimWaiters() {
	for len(r.claimWaiters) != 0 && r.runtime.enabled.Load() {
		w := r.claimWaiters[0]
		if w.io != nil {
			return
		}
		if w.deadline != 0 && r.runtime.clock.Now() >= w.deadline {
			r.finishClaimWaiter(0, ownerReply{claimOutcome: apicontract.ClaimOutcome{Empty: true}})
			continue
		}
		if err := r.claimWaiterState(w); err != nil {
			r.finishClaimWaiter(0, ownerReply{err: err})
			continue
		}
		if !w.authorityReady {
			if err := r.refreshClaimAuthority(w); err != nil {
				r.finishClaimWaiter(0, ownerReply{err: err})
				continue
			}
			if w.io != nil {
				return
			}
		}
		if w.ticket != nil {
			select {
			case <-w.ticket.Done():
				w.ticket.Cancel()
				w.ticket = nil
				r.stopClaimTicketWatcher(w)
				if err := r.refreshClaimAuthority(w); err != nil {
					r.finishClaimWaiter(0, ownerReply{err: err})
					continue
				}
			default:
			}
		}
		status := r.node.Status()
		if w.io != nil {
			return
		}
		if status.RaftState != raft.StateLeader || status.Term != r.leaderTerm {
			r.finishClaimWaiter(0, ownerReply{err: ErrNotLeader})
			continue
		}
		if !r.claimReady() {
			if w.request.claimRequest.WaitTimeout() == 0 {
				r.finishClaimWaiter(0, ownerReply{err: ErrNotReady})
				continue
			}
			return
		}
		outcome, proposed, wait, err := r.tryClaimWaiter(w)
		if w.io != nil {
			return
		}
		if err != nil {
			r.finishClaimWaiter(0, ownerReply{err: err})
			continue
		}
		if wait {
			if w.request.claimRequest.WaitTimeout() == 0 {
				r.finishClaimWaiter(0, ownerReply{err: ErrClaimOverloaded})
				continue
			}
			return
		}
		if proposed {
			r.finishClaimWaiter(0, ownerReply{deferred: true})
			if err := r.drainReady(); err != nil {
				r.fail(err)
				r.abandonClaimPending(ErrUnknown)
				return
			}
			continue
		}
		r.finishClaimWaiter(0, ownerReply{claimOutcome: outcome})
	}
}

func (r *Runner) claimReady() bool {
	status := r.node.Status()
	return r.runtime.enabled.Load() && status.RaftState == raft.StateLeader && status.Term == r.leaderTerm && r.leaderTerm != 0 && r.timerReady
}

func (r *Runner) claimWaiterState(w *claimWaiter) error {
	if w.request.ctx == nil {
		return context.Canceled
	}
	if err := w.request.ctx.Err(); err != nil {
		return err
	}
	if !r.runtime.enabled.Load() || w.epoch != r.runtime.epoch() {
		return ErrStopped
	}
	status := r.node.Status()
	if status.RaftState != raft.StateLeader || status.Term != r.leaderTerm || r.leaderTerm == 0 {
		return ErrNotLeader
	}
	return nil
}

func (r *Runner) refreshClaimAuthority(w *claimWaiter) error {
	w.emptyAtTerm, w.emptyAtIndex = 0, 0
	if !w.request.authorized {
		w.authorityReady = true
		return nil
	}
	// 已退出的旧准备结果不能跟随新授权继续使用。
	if w.prepared != nil {
		r.releaseClaimPreparation(w.prepared)
		w.prepared = nil
	}
	// 替换授权 ticket 前先取消并 join 旧 watcher，避免旧 goroutine 触碰新 ticket 的完成通道。
	if w.ticket != nil {
		w.ticket.Cancel()
		w.ticket = nil
	}
	if w.ticketStop != nil {
		r.stopClaimTicketWatcher(w)
	}
	if r.options.AuthGate == nil {
		return auth.ErrAuthorityUnavailable
	}
	if err := r.options.AuthGate.CheckSession(w.request.session); err != nil {
		return err
	}
	w.authorityReady = false
	return r.startClaimAdmissionIO(w, claimReadAuthority, nil, 0)
}

func (r *Runner) installClaimAuthorityView(w *claimWaiter, state storage.ReplicaState) error {
	q := state.Queue
	if q.QueueUID != r.identity.Scope.QueueUID || q.PartitionUID != r.identity.Scope.PartitionUID || q.OwnerGroupUID != r.identity.Scope.OwnerGroupUID {
		return auth.ErrPermissionDenied
	}
	if w.lifecycleEpoch != 0 && w.lifecycleEpoch != uint64(q.Fence.Epoch) {
		return auth.ErrPermissionDenied
	}
	w.lifecycleEpoch = uint64(q.Fence.Epoch)
	w.resource = auth.ResourceRequest{Scope: auth.ScopeData, QueueUIDs: []queue.QueueUID{q.QueueUID}, PartitionUID: q.PartitionUID, OwnerGroupUID: q.OwnerGroupUID, LifecycleEpoch: uint64(q.Fence.Epoch), Operation: queue.CmdClaim}
	admission := auth.Admission{Scope: auth.ScopeData, QueueUID: q.QueueUID, PartitionUID: q.PartitionUID, OwnerGroupUID: q.OwnerGroupUID, LifecycleEpoch: uint64(q.Fence.Epoch), Operation: queue.CmdClaim}
	if err := r.options.AuthGate.Admit(w.request.session, admission, func() error { return nil }); err != nil {
		return err
	}
	ticket, err := r.options.AuthGate.NewWaitTicket(w.request.session, w.resource)
	if err != nil {
		return err
	}
	w.ticket = ticket
	w.authorityReady = true
	w.ticketStop = make(chan struct{})
	w.ticketDone = make(chan struct{})
	ticketStop, ticketDone := w.ticketStop, w.ticketDone
	go func(done <-chan struct{}, stop <-chan struct{}, finished chan struct{}) {
		defer close(finished)
		select {
		case <-done:
			r.signalClaimWake()
		case <-stop:
		}
	}(ticket.Done(), ticketStop, ticketDone)
	return nil
}

func (r *Runner) finishClaimWaiter(index int, reply ownerReply) {
	if index < 0 || index >= len(r.claimWaiters) {
		return
	}
	w := r.claimWaiters[index]
	r.claimWaiters = append(r.claimWaiters[:index], r.claimWaiters[index+1:]...)
	r.releaseClaimWaiter(w)
	if reply.deferred {
		return
	}
	if w.request.reply != nil {
		replyOwner(w.request, reply)
	}
}

func (r *Runner) releaseClaimWaiter(w *claimWaiter) {
	if w == nil || w.finished {
		return
	}
	w.finished = true
	if w.prepared != nil {
		r.releaseClaimPreparation(w.prepared)
		w.prepared = nil
	}
	if w.stopContext != nil {
		w.stopContext()
	}
	if w.timer != nil {
		w.timer.Stop()
	}
	if w.ticket != nil {
		w.ticket.Cancel()
	}
	if w.ticketStop != nil {
		r.stopClaimTicketWatcher(w)
	}
	r.options.ClaimBudget.releaseWaiter()
}

func (r *Runner) stopClaimTicketWatcher(w *claimWaiter) {
	if w.ticketStop == nil {
		return
	}
	close(w.ticketStop)
	<-w.ticketDone
	w.ticketStop = nil
	w.ticketDone = nil
}
