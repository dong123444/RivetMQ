package metaraft

import (
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/dong123444/RivetMQ/internal/metastore"
	"go.etcd.io/raft/v3/raftpb"
)

// Limits 限制 MetaRaft 运行时持有的请求、消息和日志资源。
type Limits struct {
	InboxCapacity       int
	MaxPendingProposals int
	MaxPendingReads     int
	MaxMessageEntries   int
	MaxPendingBytes     uint64
	MaxUncommittedBytes uint64
	MaxMessageBytes     uint64
	OperationTimeout    time.Duration
	Store               metastore.Limits
}

// DefaultLimits 返回 MetaRaft 的默认资源上限。
func DefaultLimits() Limits {
	return Limits{
		InboxCapacity:       128,
		MaxPendingProposals: 128,
		MaxPendingReads:     256,
		MaxMessageEntries:   256,
		MaxPendingBytes:     16 << 20,
		MaxUncommittedBytes: 16 << 20,
		MaxMessageBytes:     16 << 20,
		OperationTimeout:    60 * time.Second,
		Store:               metastore.DefaultLimits(),
	}
}

// Status 是不等待 owner 或原生 I/O 的运行状态快照。
type Status struct {
	Enabled              bool
	Leader               bool
	LeaderID             uint64
	Ready                bool
	QuorumKnown          bool
	ResourceBlocked      bool
	RunID                [16]byte
	Epoch                uint64
	LeaderSession        uint64
	Term                 uint64
	LocalElections       uint64
	QuorumReadIndex      uint64
	QuorumTerm           uint64
	QuorumLeaderSession  uint64
	QuorumEpoch          uint64
	QuorumRequestStarted time.Duration
	QuorumRemaining      time.Duration
	CommitIndex          uint64
	AppliedIndex         uint64
	PersistedIndex       uint64
	Fault                *metastore.Fault
	PendingProposals     int
	PendingReads         int
	PendingBytes         uint64
	ConfState            raftpb.ConfState
}

// guardCall 将可能阻塞的本地 I/O 放在独立调用栈中，由 owner 外的计时器停用服务。
func (r *Runner) guardCall(code metastore.FaultCode, operationName string, operation func() error) error {
	return r.guardProgress(code, operationName, func(func()) error { return operation() })
}

// guardProgress 只接受操作自身报告的实际进展。单次 I/O 没有进展回调，仍按一次预算执行。
func (r *Runner) guardProgress(code metastore.FaultCode, operationName string, operation func(advance func()) error) error {
	if fault := r.guardFault.Load(); fault != nil {
		return fault
	}
	done := make(chan error, 1)
	started := time.Now()
	r.ioWG.Add(1)
	var lastProgress atomic.Int64
	go func() {
		defer r.ioWG.Done()
		done <- operation(func() { lastProgress.Store(int64(time.Since(started))) })
	}()
	timer := time.NewTimer(r.options.Limits.OperationTimeout)
	defer timer.Stop()
	for {
		select {
		case err := <-done:
			if fault := r.guardFault.Load(); fault != nil {
				return fault
			}
			return err
		case <-timer.C:
			// 按最后一条已校验记录的时间重新计算，避免进度通知堆积掩盖真正的阻塞。
			elapsed := time.Since(started)
			idle := elapsed - time.Duration(lastProgress.Load())
			if remaining := r.options.Limits.OperationTimeout - idle; remaining > 0 {
				timer.Reset(remaining)
				continue
			}
			fault := &metastore.Fault{
				Code:             code,
				LastTrustedIndex: r.appliedIndex,
				Cause: fmt.Errorf("MetaRaft 本地操作超过进度预算: operation=%s elapsed=%s idle=%s limit=%s",
					operationName, elapsed.Round(time.Millisecond), idle.Round(time.Millisecond), r.options.Limits.OperationTimeout),
			}
			if r.guardFault.CompareAndSwap(nil, fault) {
				r.wireEpoch.Add(1)
				r.statusMu.Lock()
				r.status.Enabled = false
				r.status.Ready = false
				r.status.Epoch++
				r.status.Fault = fault
				r.statusMu.Unlock()
				r.failAllWaiters(errors.Join(errUnknown, fault))
			}
			if current := r.guardFault.Load(); current != nil {
				return current
			}
			return fault
		}
	}
}

func cloneRaftMessage(message raftpb.Message) raftpb.Message {
	clone := message
	clone.Entries = append([]raftpb.Entry(nil), message.Entries...)
	for i := range clone.Entries {
		clone.Entries[i].Data = append([]byte(nil), message.Entries[i].Data...)
	}
	clone.Context = append([]byte(nil), message.Context...)
	if message.Snapshot != nil {
		snapshot := *message.Snapshot
		snapshot.Data = append([]byte(nil), message.Snapshot.Data...)
		snapshot.Metadata.ConfState.Voters = append([]uint64(nil), message.Snapshot.Metadata.ConfState.Voters...)
		snapshot.Metadata.ConfState.Learners = append([]uint64(nil), message.Snapshot.Metadata.ConfState.Learners...)
		snapshot.Metadata.ConfState.VotersOutgoing = append([]uint64(nil), message.Snapshot.Metadata.ConfState.VotersOutgoing...)
		snapshot.Metadata.ConfState.LearnersNext = append([]uint64(nil), message.Snapshot.Metadata.ConfState.LearnersNext...)
		clone.Snapshot = &snapshot
	}
	return clone
}

func (r *Runner) genesisApplied() bool { return r.genesisReady }

func (r *Runner) closingRequested() bool {
	select {
	case <-r.stopOwner:
		return true
	default:
		return false
	}
}

func (r *Runner) checkActive() error {
	if fault := r.guardFault.Load(); fault != nil {
		return fault
	}
	if r.fault != nil {
		return r.fault
	}
	return nil
}

func (r *Runner) stopWithFault(code metastore.FaultCode, cause error) error {
	var underlying *metastore.Fault
	if errors.As(cause, &underlying) && underlying != nil {
		code = underlying.Code
	}
	r.epoch++
	r.wireEpoch.Store(r.epoch)
	r.fault = &metastore.Fault{Code: code, LastTrustedIndex: r.appliedIndex, Cause: cause}
	r.failPending(errors.Join(errUnknown, cause))
	r.updateStatus()
	return r.fault
}

func (r *Runner) updateStatus() {
	fault := r.fault
	if f := r.guardFault.Load(); f != nil {
		fault = f
	}
	resourceBlocked := r.resourceBlocked || (fault != nil && fault.Code == metastore.FaultResource) || len(r.pendingProposals) >= r.options.Limits.MaxPendingProposals || r.pendingBytes >= r.options.Limits.MaxPendingBytes || len(r.readReservations) >= r.options.Limits.MaxPendingReads
	s := Status{Enabled: fault == nil && !r.closing && !r.closingRequested(), ResourceBlocked: resourceBlocked, RunID: r.runID, Epoch: r.epoch, LeaderSession: r.leaderSession, LocalElections: r.localElections, QuorumReadIndex: r.quorumReadIndex, QuorumTerm: r.quorumTerm, QuorumLeaderSession: r.quorumLeaderSession, QuorumEpoch: r.quorumEpoch, QuorumRequestStarted: r.quorumRequestStarted, AppliedIndex: r.appliedIndex, PersistedIndex: r.persistedIndex, Fault: fault, PendingProposals: len(r.pendingProposals), PendingReads: len(r.pendingReads), PendingBytes: r.pendingBytes, ConfState: cloneMetaConfState(r.confState)}
	if r.raw != nil {
		b := r.raw.BasicStatus()
		s.LeaderID = b.Lead
		s.Leader = b.Lead == r.identity.ReplicaID && b.Lead != 0
		s.Term = b.Term
		s.CommitIndex = b.Commit
		s.Ready = s.Enabled && r.genesisApplied()
	}
	r.statusMu.Lock()
	r.status = s
	r.statusMu.Unlock()
}

// Status 返回不阻塞 owner 或本机 I/O 的状态副本。
func (r *Runner) Status() Status {
	if r == nil {
		return Status{}
	}
	r.statusMu.RLock()
	status := r.status
	r.statusMu.RUnlock()
	if status.Fault != nil {
		fault := *status.Fault
		status.Fault = &fault
	}
	status.ConfState = cloneMetaConfState(status.ConfState)
	if r.guardFault.Load() != nil || r.closingRequested() {
		status.Enabled = false
		status.Ready = false
	}
	refreshMetaQuorumStatus(&status, time.Since(r.processStartedAt))
	return status
}

func refreshMetaQuorumStatus(status *Status, now time.Duration) {
	status.QuorumKnown = false
	status.QuorumRemaining = 0
	if status.QuorumReadIndex == 0 || !status.Enabled || !status.Ready || !status.Leader || status.Epoch != status.QuorumEpoch || status.Term != status.QuorumTerm || status.LeaderSession == 0 || status.LeaderSession != status.QuorumLeaderSession || now < status.QuorumRequestStarted {
		return
	}
	age := now - status.QuorumRequestStarted
	if age < 0 || age >= 5*time.Second {
		return
	}
	status.QuorumRemaining = 5*time.Second - age
	status.QuorumKnown = status.QuorumRemaining > 0 && status.QuorumRemaining <= 5*time.Second
}
