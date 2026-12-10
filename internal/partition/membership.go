package partition

import (
	"context"
	"errors"
	"math"
	"slices"

	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/queue"
	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
)

// ReplicaMembershipAdmission完整绑定本次owner追加；门禁必须同步复核当前原Meta意图。
// 晋升Joint还须核验目标当前Claim/Run的持久追平证明，覆盖RequiredCatchUpIndex。
type ReplicaMembershipAdmission struct {
	Scope                                    logcodec.Scope
	RunID                                    [16]byte
	RuntimeEpoch, Term, RequiredCatchUpIndex uint64
	Plan                                     queue.ReplicaMembershipPlan
	Phase                                    queue.ReplicaMembershipPhase
}

type ReplicaMembershipGate interface {
	AdmitReplicaMembership(ReplicaMembershipAdmission, func() error) error
}

// ReplicaMembershipAppend只证明本地接纳，不证明多数派提交。
// AlreadyApplied时AppliedRecord才是本机已持久应用的原事实；普通接纳后须观察原合同的持久进度。
type ReplicaMembershipAppend struct {
	Admission      ReplicaMembershipAdmission
	AlreadyApplied bool
	AppliedRecord  queue.ReplicaMembershipRecord
}

type replicaMembershipRequest struct {
	plan  queue.ReplicaMembershipPlan
	phase queue.ReplicaMembershipPhase
	gate  ReplicaMembershipGate
}

// ObserveReplicaMembership只读本机已持久的精确合同，不是quorum证书、签名回执或业务READY。
// 独立保留原Genesis与实际过渡配置，供节点在当前Claim/Run下签署持久追平事实。
func (r *Runner) ObserveReplicaMembership(ctx context.Context, plan queue.ReplicaMembershipPlan) (ReplicaFacts, queue.ReplicaMembershipRecord, error) {
	if r == nil || ctx == nil || plan.Validate() != nil {
		return ReplicaFacts{}, queue.ReplicaMembershipRecord{}, ErrNotAdmitted
	}
	reply, err := r.call(ownerRequest{kind: requestReplicaMembershipFacts, ctx: ctx, membership: &replicaMembershipRequest{plan: plan}})
	if err != nil {
		return ReplicaFacts{}, queue.ReplicaMembershipRecord{}, err
	}
	return cloneReplicaFacts(reply.facts), reply.membershipRecord, nil
}

func (r *Runner) captureReplicaMembershipFacts(request ownerRequest) ownerReply {
	if request.membership == nil || request.membership.plan.Validate() != nil {
		return ownerReply{err: ErrNotAdmitted}
	}
	state, err := r.state.ReplicaState()
	if err != nil {
		return ownerReply{err: err}
	}
	record := state.Meta.Membership
	if record.Validate() != nil || record.Plan != request.membership.plan || !peerConfMember(state.Meta.ConfState, r.identity.ReplicaID) {
		return ownerReply{err: ErrNotReady}
	}
	facts, err := r.captureReplicaFactsState(state, true)
	if err != nil {
		return ownerReply{err: err}
	}
	return ownerReply{facts: facts, membershipRecord: record}
}

// ProposeReplicaMembership只提供四个固定步骤，拒绝任意ConfChange或无来源的成员改变。
// UNKNOWN没有重发行为；调用方查询原合同及实际持久阶段决定后续步骤。
func (r *Runner) ProposeReplicaMembership(ctx context.Context, plan queue.ReplicaMembershipPlan, phase queue.ReplicaMembershipPhase, gate ReplicaMembershipGate) (ReplicaMembershipAppend, error) {
	if r == nil || ctx == nil || gate == nil || plan.Validate() != nil || phase < queue.ReplicaMembershipPrepared || phase > queue.ReplicaMembershipSwitched {
		return ReplicaMembershipAppend{}, ErrNotAdmitted
	}
	reply, err := r.call(ownerRequest{kind: requestReplicaMembership, ctx: ctx, membership: &replicaMembershipRequest{plan: plan, phase: phase, gate: gate}})
	if err != nil {
		return ReplicaMembershipAppend{}, err
	}
	return reply.membershipAppend, nil
}

func (r *Runner) admitReplicaMembership(request ownerRequest) ownerReply {
	v := request.membership
	if v == nil || v.gate == nil || v.plan.Validate() != nil {
		return ownerReply{err: ErrNotAdmitted}
	}
	p := v.plan
	t := p.SourceTarget
	if t.ClusterUID != r.identity.Scope.ClusterUID || t.QueueUID != r.identity.Scope.QueueUID || t.PartitionUID != r.identity.Scope.PartitionUID || t.OwnerGroupUID != r.identity.Scope.OwnerGroupUID || !slices.Equal(p.GenesisPeers[:], r.identity.InitialPeers) {
		return ownerReply{err: ErrNotAdmitted}
	}
	localSource := false
	for _, member := range p.Source {
		localSource = localSource || member.ReplicaID == r.identity.ReplicaID
	}
	status := r.node.Status()
	if status.RaftState != raft.StateLeader {
		return ownerReply{err: ErrNotLeader}
	}
	m, _, err := r.state.CommittedView()
	if err != nil {
		return ownerReply{err: err}
	}
	term, err := r.memory.Term(status.Commit)
	if err != nil || !r.timerReady || m.GenesisPosition != p.GenesisPosition || m.AppliedIndex != status.Commit || term != status.Term {
		return ownerReply{err: ErrNotReady}
	}
	current := m.Membership
	// 新投票副本在 joint 中也可能赢得选举，只能继续同一份已提交的合同。
	if !localSource && !(v.phase == queue.ReplicaMembershipSwitched && current.Plan == p && current.Phase >= queue.ReplicaMembershipJoint && p.NewReplicaID == r.identity.ReplicaID) {
		return ownerReply{err: ErrNotAdmitted}
	}
	already := current.Plan == p && current.Phase >= v.phase && current.Validate() == nil
	last, err := r.memory.LastIndex()
	if err != nil {
		return ownerReply{err: err}
	}
	if !already {
		// 有未提交日志时不接纳另一成员动作，避免RawNode把重复或冲突ConfChange改写为空项。
		if last != status.Commit || last == math.MaxUint64 {
			return ownerReply{err: ErrNotReady}
		}
		if v.phase == queue.ReplicaMembershipPrepared {
			if current.Phase != 0 && (current.Phase != queue.ReplicaMembershipSwitched || current.Floor != p.SourceTarget || current.Plan.OperationID == p.OperationID) {
				return ownerReply{err: ErrNotAdmitted}
			}
			if len(m.ConfState.Voters) != 3 || len(m.ConfState.Learners)+len(m.ConfState.VotersOutgoing)+len(m.ConfState.LearnersNext) != 0 || m.ConfState.AutoLeave {
				return ownerReply{err: ErrNotAdmitted}
			}
			for i, id := range m.ConfState.Voters {
				if id != p.Source[i].ReplicaID {
					return ownerReply{err: ErrNotAdmitted}
				}
			}
		} else {
			if current.Plan != p || current.Phase+1 != v.phase {
				return ownerReply{err: ErrNotAdmitted}
			}
			if v.phase == queue.ReplicaMembershipJoint {
				progress, ok := status.Progress[p.NewReplicaID]
				if !ok || !progress.IsLearner || progress.Match < status.Commit {
					return ownerReply{err: ErrNotReady}
				}
			}
		}
	}
	// 编码和原生来源读取在短runtime门禁外完成；owner串行保证中间没有另一个应用。
	var data []byte
	var cc raftpb.ConfChangeV2
	if !already {
		if v.phase == queue.ReplicaMembershipPrepared {
			sequence := r.sequence.Add(1)
			if sequence == 0 {
				return ownerReply{err: ErrStopped}
			}
			data, err = logcodec.Encode(logcodec.Frame{Kind: logcodec.KindReplicaMembership, Scope: r.identity.Scope, Origin: logcodec.Origin{ReplicaID: r.identity.ReplicaID, RunID: r.directory.RunID(), Sequence: sequence}, Membership: &p})
		} else {
			cc, err = logcodec.ReplicaMembershipChange(p, v.phase)
			if err == nil {
				data, err = cc.Marshal()
			}
			if err == nil {
				err = r.state.CheckReplicaMembershipConfChange(raftpb.Entry{Index: last + 1, Term: status.Term, Type: raftpb.EntryConfChangeV2, Data: data})
			}
		}
		if err != nil {
			return ownerReply{err: errors.Join(ErrNotAdmitted, err)}
		}
	}
	floor := status.Commit
	if v.phase == queue.ReplicaMembershipJoint {
		floor = current.Learner.Index
	}
	if v.phase == queue.ReplicaMembershipSwitched {
		floor = current.Joint.Index
	}
	a := ReplicaMembershipAdmission{Scope: r.identity.Scope, RunID: r.directory.RunID(), RuntimeEpoch: request.epoch, Term: status.Term, RequiredCatchUpIndex: floor, Plan: p, Phase: v.phase}
	entered, appended := false, false
	err = r.runtime.run(request.epoch, func() error {
		return v.gate.AdmitReplicaMembership(a, func() error {
			if entered {
				return ErrNotAdmitted
			}
			entered = true
			if err := request.ctx.Err(); err != nil {
				return errors.Join(ErrNotAdmitted, err)
			}
			if already {
				return nil
			}
			if v.phase == queue.ReplicaMembershipPrepared {
				if err = r.node.Propose(data); err != nil {
					return errors.Join(ErrNotAdmitted, err)
				}
			} else {
				if err = r.node.ProposeConfChange(cc); err != nil {
					return errors.Join(ErrNotAdmitted, err)
				}
			}
			appended = true
			return nil
		})
	})
	if err == nil && !entered {
		err = ErrNotAdmitted
	}
	if err != nil {
		if appended {
			err = errors.Join(ErrUnknown, err)
		}
		return ownerReply{err: err, membershipAppended: appended}
	}
	receipt := ReplicaMembershipAppend{Admission: a, AlreadyApplied: already}
	if already {
		receipt.AppliedRecord = current
	}
	return ownerReply{membershipAppend: receipt, membershipAppended: appended}
}
