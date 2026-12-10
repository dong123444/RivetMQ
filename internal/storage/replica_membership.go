package storage

import (
	"bytes"
	"errors"
	"reflect"
	"slices"

	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/queue"
	bolt "go.etcd.io/bbolt"
	"go.etcd.io/raft/v3/raftpb"
)

// ApplyReplicaMembershipConfState只接受原持久合同的下一固定步骤，并同步实际配置及floor。
func advanceMembershipEntry(current queue.ReplicaMembershipRecord, entry raftpb.Entry) (queue.ReplicaMembershipRecord, error) {
	if entry.Type != raftpb.EntryConfChangeV2 {
		return queue.ReplicaMembershipRecord{}, errors.New("成员步骤必须是ConfChangeV2")
	}
	var change raftpb.ConfChangeV2
	if err := change.Unmarshal(entry.Data); err != nil {
		return queue.ReplicaMembershipRecord{}, err
	}
	step, err := logcodec.DecodeReplicaMembershipStep(change.Context)
	if err != nil {
		return queue.ReplicaMembershipRecord{}, err
	}
	if current == (queue.ReplicaMembershipRecord{}) || current.Plan.OperationID != step.OperationID || current.Digest != step.PlanDigest {
		return queue.ReplicaMembershipRecord{}, errors.New("成员步骤没有原准备来源")
	}
	expected, err := logcodec.ReplicaMembershipChange(current.Plan, step.Phase)
	if err != nil {
		return queue.ReplicaMembershipRecord{}, err
	}
	encoded, err := expected.Marshal()
	if err != nil || !bytes.Equal(encoded, entry.Data) {
		return queue.ReplicaMembershipRecord{}, errors.New("成员步骤混入未知或其他配置变化")
	}
	return current.Advance(step.Phase, queue.Position{Index: entry.Index})
}

// CheckReplicaMembershipConfChange在修改RawNode配置前核验持久来源和固定下一步。
func (s *StateStore) CheckReplicaMembershipConfChange(entry raftpb.Entry) error {
	meta, err := s.Meta()
	if err != nil {
		return err
	}
	if err := validateMembershipIdentity(meta, s.identity); err != nil {
		return err
	}
	_, err = advanceMembershipEntry(meta.Membership, entry)
	return err
}

func (s *StateStore) ApplyReplicaMembershipConfState(entry raftpb.Entry, conf raftpb.ConfState) (queue.ReplicaMembershipRecord, error) {
	var result queue.ReplicaMembershipRecord
	err := s.update(entry, func(_ *bolt.Tx, meta *StateMeta) error {
		if err := validateMembershipIdentity(*meta, s.identity); err != nil {
			return err
		}
		next, err := advanceMembershipEntry(meta.Membership, entry)
		if err != nil {
			return err
		}
		candidate := *meta
		candidate.Membership = next
		candidate.ConfState = conf
		candidate.AppliedIndex = entry.Index
		candidate.AppliedTerm = entry.Term
		if err := validateMembershipIdentity(candidate, s.identity); err != nil {
			return err
		}
		canonical, err := canonicalSnapshotConf(conf)
		if err != nil {
			return err
		}
		meta.Membership = next
		meta.ConfState = canonical
		result = next
		return nil
	})
	if err != nil {
		return queue.ReplicaMembershipRecord{}, err
	}
	return result, nil
}

func membershipConf(p queue.ReplicaMembershipPlan, phase queue.ReplicaMembershipPhase) raftpb.ConfState {
	old, next := make([]uint64, 3), make([]uint64, 3)
	for i := 0; i < 3; i++ {
		old[i] = p.Source[i].ReplicaID
		next[i] = p.Target[i].ReplicaID
	}
	switch phase {
	case queue.ReplicaMembershipPrepared:
		return raftpb.ConfState{Voters: old}
	case queue.ReplicaMembershipLearner:
		return raftpb.ConfState{Voters: old, Learners: []uint64{p.NewReplicaID}}
	case queue.ReplicaMembershipJoint:
		return raftpb.ConfState{Voters: next, VotersOutgoing: old}
	case queue.ReplicaMembershipSwitched:
		return raftpb.ConfState{Voters: next}
	}
	return raftpb.ConfState{}
}

// ReplicaJoinSnapshotConf接受当前替换中实际含新副本的三个阶段。
func ReplicaJoinSnapshotConf(plan queue.ReplicaMembershipPlan, conf raftpb.ConfState) bool {
	if plan.Validate() != nil || ValidateRaftConfState(conf) != nil {
		return false
	}
	for _, phase := range []queue.ReplicaMembershipPhase{queue.ReplicaMembershipLearner, queue.ReplicaMembershipJoint, queue.ReplicaMembershipSwitched} {
		if conf.Equivalent(membershipConf(plan, phase)) == nil {
			return true
		}
	}
	return false
}

// membershipTargetAllows同时约束持久目标和该阶段正式业务成员；learner本身不获得业务资格。
func membershipTargetAllows(meta StateMeta, target queue.ServiceTarget, node string) bool {
	r := meta.Membership
	if r == (queue.ReplicaMembershipRecord{}) {
		return true
	}
	if target != r.Floor {
		return false
	}
	members := r.Plan.Source
	if r.Phase == queue.ReplicaMembershipSwitched {
		members = r.Plan.Target
	}
	for _, member := range members {
		if member.NodeUID == node {
			return true
		}
	}
	return false
}

func validateMembershipMeta(meta StateMeta) error {
	r := meta.Membership
	if r == (queue.ReplicaMembershipRecord{}) {
		return nil
	}
	if r.Validate() != nil || r.LastPosition().Index > meta.AppliedIndex || r.Plan.GenesisPosition != meta.GenesisPosition {
		return errors.New("成员合同位置或原Genesis与applied不一致")
	}
	actual, err := canonicalSnapshotConf(meta.ConfState)
	if err != nil {
		return err
	}
	want, err := canonicalSnapshotConf(membershipConf(r.Plan, r.Phase))
	if err != nil || !reflect.DeepEqual(actual, want) {
		return errors.New("成员合同阶段与实际配置不一致")
	}
	return nil
}

func validateMembershipIdentity(meta StateMeta, id Identity) error {
	if err := validateMembershipMeta(meta); err != nil {
		return err
	}
	if meta.Membership == (queue.ReplicaMembershipRecord{}) {
		return nil
	}
	p := meta.Membership.Plan
	t := p.SourceTarget
	if t.ClusterUID != id.Scope.ClusterUID || t.QueueUID != id.Scope.QueueUID || t.PartitionUID != id.Scope.PartitionUID || t.OwnerGroupUID != id.Scope.OwnerGroupUID || !slices.Equal(p.GenesisPeers[:], id.InitialPeers) {
		return errors.New("成员合同不属于实际副本原始身份")
	}
	if birth := id.Join; birth != nil && t.PlacementEpoch == birth.SourcePlacementEpoch {
		if p.OperationID != birth.OperationID || p.AttemptID != birth.AttemptID || p.MetaPlanDigest != birth.PlanDigest || p.NewReplicaID != id.ReplicaID || p.GenesisPosition.Index != birth.GenesisIndex ||
			!slices.Contains(p.Target[:], queue.ReplicaMember{NodeUID: birth.NodeUID, ReplicaID: id.ReplicaID}) {
			return errors.New("成员合同与本机加入出生来源不一致")
		}
	}
	return nil
}

// ValidateReplicaMembershipSnapshotFloor防止新位置上的快照抹除已有成员步骤、改变历史位置或回退放置。
func ValidateReplicaMembershipSnapshotFloor(current, incoming StateMeta) error {
	if current.GenesisPosition.Index != 0 && current.GenesisPosition != incoming.GenesisPosition {
		return ErrSnapshotConflict
	}
	if err := validateMembershipMeta(incoming); err != nil {
		return errors.Join(ErrSnapshotConflict, err)
	}
	old, next := current.Membership, incoming.Membership
	if old.Phase == 0 {
		return nil
	}
	if next.Phase == 0 || next.Floor.PlacementEpoch < old.Floor.PlacementEpoch {
		return ErrSnapshotConflict
	}
	if next.Plan == old.Plan {
		if next.Phase < old.Phase || old.Prepared != next.Prepared ||
			(old.Learner.Index != 0 && old.Learner != next.Learner) ||
			(old.Joint.Index != 0 && old.Joint != next.Joint) ||
			(old.Switched.Index != 0 && old.Switched != next.Switched) {
			return ErrSnapshotConflict
		}
		return nil
	}
	if next.Plan.OperationID == old.Plan.OperationID || next.Prepared.Index <= old.LastPosition().Index ||
		next.Plan.SourceTarget.PlacementEpoch < old.Plan.TargetTarget.PlacementEpoch ||
		(next.Plan.SourceTarget.PlacementEpoch == old.Plan.TargetTarget.PlacementEpoch && next.Plan.SourceTarget != old.Plan.TargetTarget) {
		return ErrSnapshotConflict
	}
	return nil
}

// ApplyReplicaMembership把完整准备合同与真实applied位置原子提交；不改变实际配置或提前推进floor。
func (s *StateStore) ApplyReplicaMembership(entry raftpb.Entry, plan queue.ReplicaMembershipPlan) (queue.ReplicaMembershipRecord, error) {
	if entry.Type != raftpb.EntryNormal {
		return queue.ReplicaMembershipRecord{}, errors.New("成员准备必须是固定Normal帧")
	}
	frame, err := logcodec.Decode(entry.Data)
	if err != nil || frame.Kind != logcodec.KindReplicaMembership || frame.Membership == nil || *frame.Membership != plan || frame.Scope != s.identity.Scope {
		return queue.ReplicaMembershipRecord{}, errors.New("成员准备与实际日志或scope不一致")
	}
	allowed := false
	for _, member := range plan.Source {
		allowed = allowed || member.ReplicaID == frame.Origin.ReplicaID
	}
	if !allowed {
		return queue.ReplicaMembershipRecord{}, errors.New("成员准备不是源副本提议")
	}
	var result queue.ReplicaMembershipRecord
	err = s.update(entry, func(_ *bolt.Tx, meta *StateMeta) error {
		if err := validateMembershipIdentity(*meta, s.identity); err != nil {
			return err
		}
		current := meta.Membership
		if current != (queue.ReplicaMembershipRecord{}) {
			if current.Plan == plan {
				result = current
				return nil
			}
			if current.Plan.OperationID == plan.OperationID || current.Phase != queue.ReplicaMembershipSwitched || current.Floor != plan.SourceTarget {
				return errors.New("成员准备覆盖未闭合合同或回退floor")
			}
		}
		next, err := queue.NewReplicaMembershipRecord(plan, queue.Position{Index: entry.Index})
		if err != nil {
			return err
		}
		candidate := *meta
		candidate.Membership = next
		candidate.AppliedIndex = entry.Index
		candidate.AppliedTerm = entry.Term
		if err := validateMembershipIdentity(candidate, s.identity); err != nil {
			return err
		}
		meta.Membership = next
		result = next
		return nil
	})
	if err != nil {
		return queue.ReplicaMembershipRecord{}, err
	}
	return result, nil
}
