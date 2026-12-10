package partition

import (
	"context"
	"errors"
	"fmt"

	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/storage"
	"go.etcd.io/raft/v3/raftpb"
)

type PeerBinding struct {
	NodeUID   string
	ReplicaID uint64
}

type PeerContext struct {
	NodeUID string
	Scope   logcodec.Scope
}

var ErrPeerRejected = errors.New("认证Raft peer未通过数据owner核验")

func validatePeerBindings(identity storage.Identity, bindings []PeerBinding) error {
	if len(bindings) == 0 {
		return nil
	}
	byNode := make(map[string]uint64, len(bindings))
	byReplica := make(map[uint64]string, len(bindings))
	for _, binding := range bindings {
		if binding.NodeUID == "" || binding.ReplicaID == 0 || byNode[binding.NodeUID] != 0 || byReplica[binding.ReplicaID] != "" {
			return errors.Join(ErrPeerRejected, errors.New("peer binding为空或重复"))
		}
		byNode[binding.NodeUID] = binding.ReplicaID
		byReplica[binding.ReplicaID] = binding.NodeUID
	}
	if identity.Join != nil {
		// 后来副本的来源是当前三个源成员，不能用原Genesis集合替代；完整绑定由加入Gate复核。
		if len(bindings) != 3 || byReplica[identity.ReplicaID] != "" {
			return errors.Join(ErrPeerRejected, errors.New("加入绑定必须为三个非本机源成员"))
		}
		return nil
	}
	if len(byReplica) != len(identity.InitialPeers) {
		return errors.Join(ErrPeerRejected, errors.New("peer binding必须精确覆盖固定初始成员"))
	}
	for _, id := range identity.InitialPeers {
		if byReplica[id] == "" {
			return errors.Join(ErrPeerRejected, fmt.Errorf("初始成员%d没有NodeUID绑定", id))
		}
	}
	return nil
}

func (r *Runner) StepPeer(ctx context.Context, peer PeerContext, message raftpb.Message) error {
	if r == nil || ctx == nil {
		return ErrPeerRejected
	}
	epoch := r.runtime.epoch()
	if err := r.validatePeerHeader(peer, message, epoch, false); err != nil {
		return err
	}
	copy, err := cloneMessage(message)
	if err != nil {
		return err
	}
	_, err = r.call(ownerRequest{kind: requestPeerStep, ctx: ctx, epoch: epoch, peer: peer, message: &copy})
	return err
}

// ReportUnreachable把认证传输层的失败反馈交给Raft owner；它不修改存储健康状态。
func (r *Runner) ReportUnreachable(ctx context.Context, peer uint64, epoch uint64) error {
	if r == nil || ctx == nil || peer == 0 || epoch == 0 || !r.runtime.enabled.Load() || r.runtime.epoch() != epoch {
		return ErrPeerRejected
	}
	_, err := r.call(ownerRequest{kind: requestPeerUnreachable, ctx: ctx, epoch: epoch, peerReplicaID: peer})
	return err
}

func (r *Runner) validatePeerMessage(peer PeerContext, message raftpb.Message, epoch uint64) error {
	if err := r.validatePeerHeader(peer, message, epoch, false); err != nil {
		return err
	}
	meta, err := r.state.Meta()
	if err != nil {
		return errors.Join(ErrPeerRejected, err)
	}
	return r.admitAppliedPeer(meta, peer, message, false, func() error { return nil })
}

func (r *Runner) validatePeerHeader(peer PeerContext, message raftpb.Message, epoch uint64, allowSnapshot bool) error {
	if r == nil || !r.runtime.enabled.Load() || epoch == 0 || r.runtime.epoch() != epoch || peer.NodeUID == "" || peer.Scope != r.identity.Scope || message.From == 0 || message.From == r.identity.ReplicaID || message.To != r.identity.ReplicaID || !allowedPeerMessage(message.Type, allowSnapshot) {
		return ErrPeerRejected
	}
	// header只读已发布的不可变提交视图；禁止在网络入场处读取原生DB。
	r.bodyStoreMu.RLock()
	m, _, err := r.state.CommittedView()
	r.bodyStoreMu.RUnlock()
	if err != nil {
		return errors.Join(ErrPeerRejected, err)
	}
	return r.admitAppliedPeer(m, peer, message, allowSnapshot, func() error { return nil })
}

func (r *Runner) peerBinding(meta storage.StateMeta, node string) uint64 {
	if meta.Membership != (queue.ReplicaMembershipRecord{}) {
		for _, members := range [2][3]queue.ReplicaMember{meta.Membership.Plan.Source, meta.Membership.Plan.Target} {
			for _, member := range members {
				if member.NodeUID == node {
					return member.ReplicaID
				}
			}
		}
		return 0
	}
	for _, binding := range r.options.PeerBindings {
		if binding.NodeUID == node {
			return binding.ReplicaID
		}
	}
	return 0
}

func (r *Runner) admitAppliedPeer(m storage.StateMeta, peer PeerContext, message raftpb.Message, allowSnapshot bool, step func() error) error {
	bound := r.peerBinding(m, peer.NodeUID)
	if bound == 0 || bound != message.From {
		return ErrPeerRejected
	}
	if validateAppliedPeerMember(m.ConfState, r.identity.ReplicaID, bound) == nil {
		return step()
	}
	if message.Type == raftpb.MsgSnap && allowSnapshot {
		return r.admitJoiningSnapshot(m, peer, message, nil, step)
	}
	// 普通追赶只接收复制或心跳；快照有独立的完整候选核验。
	if r.identity.Join == nil || peerConfMember(m.ConfState, r.identity.ReplicaID) || (message.Type != raftpb.MsgApp && message.Type != raftpb.MsgHeartbeat) || allowSnapshot {
		return ErrPeerRejected
	}
	gate, ok := r.options.JoinGate.(ReplicaCatchUpGate)
	if !ok {
		return ErrPeerRejected
	}
	if len(m.ConfState.Voters) != 0 && !peerConfMember(m.ConfState, bound) {
		return ErrPeerRejected
	}
	a := ReplicaJoinAdmission{Scope: r.identity.Scope, ReplicaID: r.identity.ReplicaID, Origin: *r.identity.Join, InitialPeers: append([]uint64(nil), r.identity.InitialPeers...), SourceBindings: append([]PeerBinding(nil), r.options.PeerBindings...)}
	called := false
	err := gate.AdmitReplicaCatchUp(a, peer, message.Type, func() error {
		if called {
			return ErrPeerRejected
		}
		called = true
		return step()
	})
	if err == nil && !called {
		return ErrPeerRejected
	}
	return err
}

// admitJoiningSnapshot的nil候选只供传输入场；真正Step必须另带已核验的完整候选状态。
func (r *Runner) admitJoiningSnapshot(current storage.StateMeta, peer PeerContext, message raftpb.Message, candidate *storage.StateMeta, step func() error) error {
	gate, ok := r.options.JoinGate.(ReplicaJoinSnapshotGate)
	if !ok || r.identity.Join == nil || peerConfMember(current.ConfState, r.identity.ReplicaID) || message.Snapshot == nil ||
		(len(current.ConfState.Voters) != 0 && !peerConfMember(current.ConfState, message.From)) {
		return ErrPeerRejected
	}
	conf := message.Snapshot.Metadata.ConfState
	if storage.ValidateRaftConfState(conf) != nil || !peerConfMember(conf, r.identity.ReplicaID) || !peerConfMember(conf, message.From) {
		return ErrPeerRejected
	}
	a := ReplicaJoinAdmission{Scope: r.identity.Scope, ReplicaID: r.identity.ReplicaID, Origin: *r.identity.Join, InitialPeers: append([]uint64(nil), r.identity.InitialPeers...), SourceBindings: append([]PeerBinding(nil), r.options.PeerBindings...)}
	called := false
	err := gate.AdmitReplicaJoinSnapshot(a, peer, func(plan queue.ReplicaMembershipPlan) error {
		if called || plan.NewReplicaID != a.ReplicaID || plan.OperationID != a.Origin.OperationID || plan.AttemptID != a.Origin.AttemptID || plan.MetaPlanDigest != a.Origin.PlanDigest || !storage.ReplicaJoinSnapshotConf(plan, conf) {
			return ErrPeerRejected
		}
		if candidate != nil {
			record := candidate.Membership
			if record.Plan != plan || record.Phase < queue.ReplicaMembershipLearner ||
				candidate.AppliedIndex != message.Snapshot.Metadata.Index || candidate.AppliedTerm != message.Snapshot.Metadata.Term ||
				candidate.ConfState.Equivalent(conf) != nil || storage.ValidateReplicaMembershipSnapshotFloor(current, *candidate) != nil {
				return ErrPeerRejected
			}
		}
		called = true
		return step()
	})
	if !called && err == nil {
		return ErrPeerRejected
	}
	return err
}

func (r *Runner) admitVerifiedSnapshot(current storage.StateMeta, peer PeerContext, message raftpb.Message, candidate *storage.StateMeta, step func() error) error {
	if candidate == nil || r.peerBinding(current, peer.NodeUID) != message.From {
		return ErrPeerRejected
	}
	if err := storage.ValidateReplicaMembershipSnapshotFloor(current, *candidate); err != nil {
		return err
	}
	if validateAppliedPeerMember(current.ConfState, r.identity.ReplicaID, message.From) == nil {
		return step()
	}
	return r.admitJoiningSnapshot(current, peer, message, candidate, step)
}

func (r *Runner) stepPeerMessage(peer PeerContext, message raftpb.Message, epoch uint64) error {
	if err := r.validatePeerHeader(peer, message, epoch, false); err != nil {
		return err
	}
	m, err := r.state.Meta()
	if err != nil {
		return errors.Join(ErrPeerRejected, err)
	}
	return r.runtime.run(epoch, func() error {
		return r.admitAppliedPeer(m, peer, message, false, func() error { return r.node.Step(message) })
	})
}

func allowedPeerMessage(kind raftpb.MessageType, allowSnapshot bool) bool {
	switch kind {
	case raftpb.MsgApp, raftpb.MsgAppResp, raftpb.MsgVote, raftpb.MsgVoteResp, raftpb.MsgPreVote, raftpb.MsgPreVoteResp, raftpb.MsgHeartbeat, raftpb.MsgHeartbeatResp:
		return true
	case raftpb.MsgSnap:
		return allowSnapshot
	default:
		return false
	}
}

func validateAppliedPeerMember(conf raftpb.ConfState, local, peer uint64) error {
	if local == 0 || peer == 0 || local == peer || storage.ValidateRaftConfState(conf) != nil || !peerConfMember(conf, local) || !peerConfMember(conf, peer) {
		return ErrPeerRejected
	}
	return nil
}

func peerConfMember(conf raftpb.ConfState, id uint64) bool {
	for _, list := range [][]uint64{conf.Voters, conf.VotersOutgoing, conf.Learners, conf.LearnersNext} {
		for _, member := range list {
			if member == id {
				return true
			}
		}
	}
	return false
}
