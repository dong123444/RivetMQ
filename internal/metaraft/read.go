package metaraft

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"

	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metastore"
	raft "go.etcd.io/raft/v3"
)

// ReadRequest 是一条独立的线性读取请求。
type ReadRequest struct {
	RequestID [16]byte
	Query     metastore.Query
}

// IsTransientReadError 仅分类线性一致读的结果。重新读取时必须使用新的请求标识。
func IsTransientReadError(err error) bool {
	return errors.Is(err, ErrNotLeader) || errors.Is(err, ErrClosed) ||
		errors.Is(err, ErrResourceBlocked) || errors.Is(err, ErrUnknown)
}

// ReadProof 记录一次已越过 quorum ReadIndex 与本机 applied 的读取事实。
type ReadProof struct {
	RequestID    [16]byte
	ClusterUID   meta.ClusterUID
	MetaGroupUID meta.MetaGroupUID
	ReplicaID    uint64
	RunID        [16]byte
	ReadIndex    uint64
	ObservedTerm uint64
	CommitIndex  uint64
	AppliedIndex uint64
	// ManagementClaim 仅在同一状态事务核验当前来源后返回。
	ManagementClaim meta.ServiceClaim
	Value           metastore.ReadValue
}

// LocalRead 是不含 ReadIndex 证明的本地 applied 读取。
type LocalRead struct {
	AppliedIndex uint64
	AppliedTerm  uint64
	Value        metastore.ReadValue
}

func (r *Runner) registerReadState(s raft.ReadState) {
	if len(s.RequestCtx) != 48 {
		return
	}
	var run, req [16]byte
	copy(run[:], s.RequestCtx[:16])
	copy(req[:], s.RequestCtx[32:])
	session := binary.BigEndian.Uint64(s.RequestCtx[16:24])
	seq := binary.BigEndian.Uint64(s.RequestCtx[24:32])
	if reservation, ok := r.readReservations[seq]; ok && run == r.runID && session == r.leaderSession && bytes.Equal(reservation[:], s.RequestCtx) {
		delete(r.readReservations, seq)
	}
	p := r.pendingReads[seq]
	if p == nil || p.readIndex != 0 || p.runID != run || p.requestID != req || p.session != session || run != r.runID || session != r.leaderSession || p.epoch != r.epoch {
		return
	}
	if r.options.Hook != nil {
		if e := r.guardCall(metastore.FaultIO, string(metastore.AfterReadState), func() error { return r.options.Hook(metastore.AfterReadState) }); e != nil {
			r.cancelRead(seq, e)
			return
		}
	}
	p.readIndex = s.Index
}
func (r *Runner) deliverReadyReads() error {
	for seq, p := range r.pendingReads {
		if p.readIndex == 0 || p.readIndex > r.appliedIndex || p.readIndex > r.raw.BasicStatus().Commit {
			continue
		}
		if e := contextError(p.ctx); e != nil {
			r.cancelRead(seq, e)
			continue
		}
		if r.options.Hook != nil {
			if e := r.guardCall(metastore.FaultIO, string(metastore.BeforeReadQuery), func() error { return r.options.Hook(metastore.BeforeReadQuery) }); e != nil {
				r.cancelRead(seq, e)
				continue
			}
		}
		var state metastore.StateMeta
		var value metastore.ReadValue
		var queryErr error
		e := r.guardCall(metastore.FaultApply, "query_linearizable", func() error {
			state, value, queryErr = r.store.Query(p.query)
			// 过时来源是正常拒绝，不能把授权撤销升级为Raft故障。
			if errors.Is(queryErr, metastore.ErrManagementReadStale) {
				return nil
			}
			return queryErr
		})
		if e == nil && errors.Is(queryErr, metastore.ErrManagementReadStale) {
			r.cancelRead(seq, queryErr)
			continue
		}
		if e != nil {
			return e
		}
		bs := r.raw.BasicStatus()
		if e = contextError(p.ctx); e != nil {
			r.cancelRead(seq, e)
			continue
		}
		if r.closingRequested() || bs.Lead != r.identity.ReplicaID || bs.Term != p.term || r.leaderSession != p.session || r.epoch != p.epoch || state.AppliedIndex < p.readIndex || bs.Commit < p.readIndex {
			r.cancelRead(seq, errUnknown)
			continue
		}
		r.quorumReadIndex = p.readIndex
		r.quorumTerm = bs.Term
		r.quorumLeaderSession = p.session
		r.quorumEpoch = p.epoch
		r.quorumRequestStarted = p.startedAt
		r.updateStatus()
		r.resolveRead(p.reply, readReply{proof: ReadProof{RequestID: p.requestID, ClusterUID: r.identity.ClusterUID, MetaGroupUID: r.identity.MetaGroupUID, ReplicaID: r.identity.ReplicaID, RunID: r.runID, ReadIndex: p.readIndex, ObservedTerm: bs.Term, CommitIndex: bs.Commit, AppliedIndex: state.AppliedIndex, ManagementClaim: p.query.ManagementClaim, Value: value.Clone()}})
		delete(r.pendingReads, seq)
	}
	r.updateStatus()
	return nil
}
func (r *Runner) handleLinearRead(c linearReadCommand) {
	if e := contextError(c.ctx); e != nil {
		c.reply <- readReply{err: e}
		return
	}
	if c.read.RequestID == ([16]byte{}) {
		c.reply <- readReply{err: errors.New("RequestID 不能为零")}
		return
	}
	if e := c.read.Query.Validate(); e != nil {
		c.reply <- readReply{err: e}
		return
	}
	bs := r.raw.BasicStatus()
	if r.closing || r.checkActive() != nil || bs.Lead != r.identity.ReplicaID || !r.genesisApplied() {
		c.reply <- readReply{err: errNotLeader}
		return
	}
	if len(r.readReservations) >= r.options.Limits.MaxPendingReads {
		c.reply <- readReply{err: errResourceBlocked}
		return
	}
	if r.sequence == math.MaxUint64 {
		c.reply <- readReply{err: errors.New("MetaRaft本机序号耗尽")}
		return
	}
	r.sequence++
	seq := r.sequence
	ctx := make([]byte, 48)
	copy(ctx[:16], r.runID[:])
	binary.BigEndian.PutUint64(ctx[16:24], r.leaderSession)
	binary.BigEndian.PutUint64(ctx[24:32], seq)
	copy(ctx[32:], c.read.RequestID[:])
	var reservation [48]byte
	copy(reservation[:], ctx)
	r.readReservations[seq] = reservation
	r.pendingReads[seq] = &pendingRead{requestID: c.read.RequestID, sequence: seq, runID: r.runID, session: r.leaderSession, epoch: r.epoch, term: bs.Term, startedAt: c.startedAt, ctx: c.ctx, query: c.read.Query, reply: c.reply}
	r.waiterMu.Lock()
	r.readWaiters[c.reply] = struct{}{}
	r.waiterMu.Unlock()
	r.updateStatus()
	r.raw.ReadIndex(ctx)
}
func (r *Runner) handleLocalRead(c localReadCommand) {
	if e := contextError(c.ctx); e != nil {
		c.reply <- localReadReply{err: e}
		return
	}
	if e := c.query.Validate(); e != nil {
		c.reply <- localReadReply{err: e}
		return
	}
	var s metastore.StateMeta
	var v metastore.ReadValue
	var queryErr error
	e := r.guardCall(metastore.FaultApply, "query_local", func() error {
		s, v, queryErr = r.store.Query(c.query)
		if errors.Is(queryErr, metastore.ErrManagementReadStale) {
			return nil
		}
		return queryErr
	})
	if e == nil {
		e = queryErr
	}
	if e == nil {
		e = contextError(c.ctx)
	}
	if e != nil {
		c.reply <- localReadReply{err: e}
		return
	}
	c.reply <- localReadReply{read: LocalRead{AppliedIndex: s.AppliedIndex, AppliedTerm: s.AppliedTerm, Value: v.Clone()}}
}
func (r *Runner) cancelRead(seq uint64, e error) {
	if p := r.pendingReads[seq]; p != nil {
		r.resolveRead(p.reply, readReply{err: e})
		delete(r.pendingReads, seq)
	}
}

func (r *Runner) cancelReadByReply(reply chan readReply, err error) {
	for seq, pending := range r.pendingReads {
		if pending.reply == reply {
			r.cancelRead(seq, err)
			return
		}
	}
}

func (r *Runner) expireCanceledReads() {
	for seq, pending := range r.pendingReads {
		if err := contextError(pending.ctx); err != nil {
			r.cancelRead(seq, err)
		}
	}
	r.updateStatus()
}

func (r *Runner) resolveRead(reply chan readReply, result readReply) {
	r.waiterMu.Lock()
	defer r.waiterMu.Unlock()
	if _, ok := r.readWaiters[reply]; !ok {
		return
	}
	delete(r.readWaiters, reply)
	reply <- result
}
