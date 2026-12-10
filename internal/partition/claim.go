package partition

import (
	"context"
	"errors"
	"math"
	"time"

	"github.com/dong123444/RivetMQ/internal/apicontract"
	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/storage"
)

// Claim 在真实 owner 中处理一个单分区领取请求。
func (r *Runner) Claim(ctx context.Context, request apicontract.ClaimRequest) (apicontract.ClaimOutcome, error) {
	return r.claim(ctx, auth.Session{}, false, request)
}

// ClaimAuthorized 在真实 owner 中处理一个已认证领取请求。
func (r *Runner) ClaimAuthorized(ctx context.Context, session auth.Session, request apicontract.ClaimRequest) (apicontract.ClaimOutcome, error) {
	return r.claim(ctx, session, true, request)
}

func (r *Runner) claim(ctx context.Context, session auth.Session, authorized bool, request apicontract.ClaimRequest) (apicontract.ClaimOutcome, error) {
	if r == nil || ctx == nil || ctx.Err() != nil {
		return apicontract.ClaimOutcome{}, ErrNotAdmitted
	}
	target := request.Target()
	if string(target.ClusterUID) != r.identity.Scope.ClusterUID || target.QueueUID != r.identity.Scope.QueueUID || target.PartitionUID != r.identity.Scope.PartitionUID || target.PlacementEpoch == 0 {
		return apicontract.ClaimOutcome{}, ErrNotAdmitted
	}
	if request.MaxMessages() < 1 || request.MaxMessages() > 32 || request.WaitTimeout() < 0 || request.WaitTimeout() > 30*time.Second || request.MaxResponseBytes() == 0 || request.MaxResponseBytes() > 4<<20 {
		return apicontract.ClaimOutcome{}, ErrNotAdmitted
	}
	reply, err := r.callClaimSynchronous(ownerRequest{
		kind:         requestClaim,
		ctx:          ctx,
		claimRequest: request,
		session:      session,
		authorized:   authorized,
	})
	return reply.claimOutcome, err
}

func (r *Runner) claimPlacementEpoch() uint64 {
	if r.dataTarget.PlacementEpoch != 0 {
		return r.dataTarget.PlacementEpoch
	}
	if r.options.PlacementEpoch != 0 {
		return r.options.PlacementEpoch
	}
	if r.options.CreationGate == nil {
		return 1
	}
	return 0
}

// callClaimSynchronous 入队后等 owner 的实际结果或真实退出，取消仅通知 owner。
func (r *Runner) callClaimSynchronous(request ownerRequest) (ownerReply, error) {
	if request.ctx == nil {
		return ownerReply{}, ErrNotAdmitted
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
	case <-r.ownerQuiesced:
		select {
		case reply := <-request.reply:
			return reply, reply.err
		default:
			return ownerReply{}, ErrStopped
		}
	case <-r.done:
		select {
		case reply := <-request.reply:
			return reply, reply.err
		default:
			return ownerReply{}, ErrStopped
		}
	}
}

func (r *Runner) beginClaim(request ownerRequest) ownerReply {
	if request.ctx == nil {
		return ownerReply{err: ErrNotAdmitted}
	}
	if !request.authorized {
		return ownerReply{err: ErrNotAdmitted}
	}
	if request.claimRequest.Target().PlacementEpoch != r.claimPlacementEpoch() {
		return ownerReply{err: ErrNotAdmitted}
	}
	if err := request.ctx.Err(); err != nil {
		return ownerReply{err: err}
	}
	if len(r.claimWaiters) >= maxPartitionClaimWaiters || !r.options.ClaimBudget.acquireWaiter() {
		return ownerReply{err: ErrTooManyClaimWaiters}
	}
	w := &claimWaiter{request: request, target: request.claimRequest.Target(), epoch: request.epoch}
	w.stopContext = context.AfterFunc(request.ctx, r.signalClaimWake)
	if timeout := request.claimRequest.WaitTimeout(); timeout > 0 {
		now := r.runtime.clock.Now()
		if now > time.Duration(math.MaxInt64)-timeout {
			w.deadline = time.Duration(math.MaxInt64)
		} else {
			w.deadline = now + timeout
		}
		w.timer = time.AfterFunc(timeout, r.signalClaimWake)
	}
	r.claimWaiters = append(r.claimWaiters, w)
	return ownerReply{deferred: true}
}

// claimBeforeCandidatesPoint 在新实现中标记 owner 查询候选前的可阻塞测试点。
const claimBeforeCandidatesPoint storage.Point = "before_claim_candidates"

// claimBeforeBodyReadPoint 在新实现中标记读取候选正文前的可阻塞测试点。
const claimBeforeBodyReadPoint storage.Point = "before_claim_body_read"
