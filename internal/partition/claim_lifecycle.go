package partition

// closeClaimOwner 在 owner 的同步 I/O 已真实退出后结束等待者和未完成 proposal。
func (r *Runner) closeClaimOwner() {
	for len(r.claimWaiters) != 0 {
		r.finishClaimWaiter(0, ownerReply{err: ErrStopped})
	}
	r.closeAllClaimPending()
}

// abandonClaimPending 在持久化或应用路径故障后回复未知结果并清理敏感暂存。
// proposal 尚未被 Raft apply 或真实 reset 收敛时，保留 pending、帧预算与 EntryID reservation。
func (r *Runner) abandonClaimPending(reason error) {
	for origin, pending := range r.pending {
		if pending.claimCount == 0 {
			continue
		}
		pc := r.claimPending[origin]
		if pc == nil {
			continue
		}
		if !pc.callerCanceled {
			r.replyClaimUnknown(pc)
			r.releaseClaimSensitiveBudget(pc)
		}
	}
	_ = reason
}

// resetClaimsForSnapshot 清理本地 Claim，调用点必须位于真实 snapshot 替换边界。
func (r *Runner) resetClaimsForSnapshot() {
	r.resetClaimsForLeadershipLoss()
}

// resetClaimsForLeadershipLoss 真实 Raft 任期/角色重置后释放本地未完成 proposal。
func (r *Runner) resetClaimsForLeadershipLoss() {
	for origin, pending := range r.pending {
		if pending.claimCount == 0 {
			continue
		}
		if pc := r.claimPending[origin]; pc != nil {
			r.replyClaimUnknown(pc)
		}
		r.releasePending(origin, pending)
	}
}

// cancelClaimCallerWait 只结束已接纳 Claim 的 caller 响应，不释放 Raft reservation。
func (r *Runner) cancelClaimCallerWait() {
	for _, pc := range r.claimPending {
		if pc.request.ctx != nil && pc.request.ctx.Err() != nil {
			pc.callerCanceled = true
			r.replyClaimUnknown(pc)
		}
	}
}

// closeAllClaimPending 在 owner 退出前释放仍登记的 Claim pending。
func (r *Runner) closeAllClaimPending() {
	for origin, pending := range r.pending {
		if pending.claimCount == 0 {
			continue
		}
		if pc := r.claimPending[origin]; pc != nil {
			r.replyClaimUnknown(pc)
		}
		r.releasePending(origin, pending)
	}
}
