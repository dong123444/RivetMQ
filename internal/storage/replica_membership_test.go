package storage

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/queue"
	"go.etcd.io/raft/v3/raftpb"
)

func membershipStorageFixture(t *testing.T) (*StateStore, Identity, queue.ReplicaMembershipPlan) {
	t.Helper()
	id := validIdentity()
	id.InitialPeers = []uint64{11, 12, 13}
	id.ReplicaID = 11
	id.DevelopmentSingleNode = false
	s, err := OpenFreshState(filepath.Join(t.TempDir(), "state.db"), id, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	})
	for i := 1; i <= 3; i++ {
		if err := s.ApplyConfState(raftpb.Entry{Index: uint64(i), Term: 1, Type: raftpb.EntryConfChange}, raftpb.ConfState{Voters: id.InitialPeers[:i]}); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.ApplyGenesis(raftpb.Entry{Index: 4, Term: 1}, logcodec.Genesis{Scope: id.Scope, InitialPeers: id.InitialPeers}); err != nil {
		t.Fatal(err)
	}
	source := [3]queue.ReplicaMember{{NodeUID: "A", ReplicaID: 11}, {NodeUID: "B", ReplicaID: 12}, {NodeUID: "C", ReplicaID: 13}}
	target := [3]queue.ReplicaMember{{NodeUID: "A", ReplicaID: 11}, {NodeUID: "B", ReplicaID: 12}, {NodeUID: "D", ReplicaID: 14}}
	old := queue.ServiceTarget{ClusterUID: id.Scope.ClusterUID, MetaGroupUID: "meta", QueueUID: id.Scope.QueueUID, PartitionUID: id.Scope.PartitionUID, OwnerGroupUID: id.Scope.OwnerGroupUID, LifecycleEpoch: 1, PlacementEpoch: 1}
	old.PlacementDigest, _ = queue.ReplicaPlacementDigest(old.QueueUID, old.PartitionUID, old.OwnerGroupUID, 1, "ACTIVE", source[:])
	next := old
	next.PlacementEpoch = 2
	next.PlacementDigest, _ = queue.ReplicaPlacementDigest(next.QueueUID, next.PartitionUID, next.OwnerGroupUID, 2, "ACTIVE", target[:])
	p := queue.ReplicaMembershipPlan{OperationID: "replace", AttemptID: [16]byte{1}, MetaPlanDigest: [32]byte{2}, MetaPosition: queue.Position{Index: 2}, SourceTarget: old, TargetTarget: next, Source: source, Target: target, OldReplicaID: 13, NewReplicaID: 14, GenesisPosition: queue.Position{Index: 4}, GenesisPeers: [3]uint64{11, 12, 13}}
	return s, id, p
}

func membershipPreparationEntry(t *testing.T, id Identity, p queue.ReplicaMembershipPlan, index uint64) raftpb.Entry {
	t.Helper()
	data, err := logcodec.Encode(logcodec.Frame{Kind: logcodec.KindReplicaMembership, Scope: id.Scope, Origin: logcodec.Origin{ReplicaID: 11, RunID: [16]byte{1}, Sequence: index}, Membership: &p})
	if err != nil {
		t.Fatal(err)
	}
	return raftpb.Entry{Index: index, Term: 1, Data: data}
}

func TestReplicaMembershipSnapshotPreservesCommittedPositionsAndBirth(t *testing.T) {
	_, id, plan := membershipStorageFixture(t)
	prepared, err := queue.NewReplicaMembershipRecord(plan, queue.Position{Index: 5})
	if err != nil {
		t.Fatal(err)
	}
	learner, err := prepared.Advance(queue.ReplicaMembershipLearner, queue.Position{Index: 7})
	if err != nil {
		t.Fatal(err)
	}
	makeMeta := func(r queue.ReplicaMembershipRecord) StateMeta {
		return StateMeta{AppliedIndex: 10, AppliedTerm: 1, GenesisPosition: plan.GenesisPosition, ConfState: membershipConf(plan, r.Phase), Membership: r}
	}
	prior := makeMeta(learner)
	joint, err := learner.Advance(queue.ReplicaMembershipJoint, queue.Position{Index: 9})
	if err != nil {
		t.Fatal(err)
	}
	next := makeMeta(joint)
	if err := ValidateReplicaMembershipSnapshotFloor(prior, next); err != nil {
		t.Fatal(err)
	}
	altered := joint
	altered.Prepared.Index++
	for _, v := range []StateMeta{makeMeta(prepared), makeMeta(altered), {GenesisPosition: plan.GenesisPosition, AppliedIndex: 100}} {
		if !errors.Is(ValidateReplicaMembershipSnapshotFloor(prior, v), ErrSnapshotConflict) {
			t.Fatal("快照清除或改写已提交的成员步骤", v.Membership)
		}
	}
	id.ReplicaID = plan.NewReplicaID
	for _, m := range plan.Target {
		if m.ReplicaID == id.ReplicaID {
			id.Join = &ReplicaJoinOrigin{OperationID: plan.OperationID, AttemptID: plan.AttemptID, PlanDigest: plan.MetaPlanDigest, NodeUID: m.NodeUID, SourcePlacementEpoch: plan.SourceTarget.PlacementEpoch, GenesisIndex: plan.GenesisPosition.Index}
		}
	}
	if err := validateMembershipIdentity(next, id); err != nil {
		t.Fatal(err)
	}
	id.Join.AttemptID[0]++
	if err := validateMembershipIdentity(next, id); err == nil {
		t.Fatal("同源代次另一出生的持久合同被接受")
	}
	if ReplicaJoinSnapshotConf(plan, membershipConf(plan, queue.ReplicaMembershipPrepared)) || !ReplicaJoinSnapshotConf(plan, next.ConfState) {
		t.Fatal("加入快照未区分原配置与含D配置")
	}
}

func TestReplicaMembershipPreparationPersistsAndSnapshotsExactSource(t *testing.T) {
	s, id, plan := membershipStorageFixture(t)
	before, err := s.Meta()
	if err != nil {
		t.Fatal(err)
	}
	oldJSON, err := json.Marshal(before)
	if err != nil {
		t.Fatal(err)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(oldJSON, &fields); err != nil {
		t.Fatal(err)
	}
	if _, ok := fields["Membership"]; ok {
		t.Fatal("未启用成员合同改变旧元数据布局")
	}
	record, err := s.ApplyReplicaMembership(membershipPreparationEntry(t, id, plan, 5), plan)
	if err != nil || record.Phase != queue.ReplicaMembershipPrepared || record.Floor != plan.SourceTarget {
		t.Fatal("准备记录未持久应用", err)
	}
	meta, err := s.Meta()
	if err != nil || meta.Membership != record || meta.AppliedIndex != 5 {
		t.Fatal("准备与applied未同事务", err)
	}
	rows := sfRows(t, s)
	path := sfPath(t)
	if _, err := WriteStateSnapshotFile(context.Background(), path, id, rows, DefaultStateSnapshotFileLimits()); err != nil {
		t.Fatal("合法成员合同快照失败", err)
	}
	if read := sfIndependentRows(t, path, id); !reflect.DeepEqual(read.Info.Meta.Membership, record) {
		t.Fatal("快照丢失完整成员来源")
	}
	replay, err := s.ApplyReplicaMembership(membershipPreparationEntry(t, id, plan, 6), plan)
	if err != nil || replay != record {
		t.Fatal("原准备重放改写初始位置或floor", err)
	}
	conflict := plan
	conflict.MetaPlanDigest[0]++
	if _, err := s.ApplyReplicaMembership(membershipPreparationEntry(t, id, conflict, 7), conflict); err == nil {
		t.Fatal("同动作不同来源覆盖原合同")
	}
	after, err := s.Meta()
	if err != nil || after.AppliedIndex != 6 || after.Membership != record {
		t.Fatal("拒绝后元数据变化", err)
	}
}

func TestReplicaMembershipPreparationCommitFailuresPreserveTruth(t *testing.T) {
	for _, point := range []Point{BeforeDBCommit, AfterDBCommit} {
		t.Run(string(point), func(t *testing.T) {
			s, id, p := membershipStorageFixture(t)
			sentinel := errors.New("membership commit probe")
			s.hook = func(at Point) error {
				if at == point {
					return sentinel
				}
				return nil
			}
			if _, err := s.ApplyReplicaMembership(membershipPreparationEntry(t, id, p, 5), p); !errors.Is(err, sentinel) {
				t.Fatal("提交故障未保留", err)
			}
			meta, err := s.Meta()
			if err != nil {
				t.Fatal(err)
			}
			if point == BeforeDBCommit {
				if meta.AppliedIndex != 4 || meta.Membership != (queue.ReplicaMembershipRecord{}) {
					t.Fatal("失败事务留下准备", meta)
				}
			} else if meta.AppliedIndex != 5 || meta.Membership.Phase != queue.ReplicaMembershipPrepared {
				t.Fatal("提交后错误被当作回滚", meta)
			}
		})
	}
}

func TestReplicaMembershipConfStepsAtomicallyPersistActualConfigurationAndFloor(t *testing.T) {
	s, id, p := membershipStorageFixture(t)
	if _, err := s.ApplyReplicaMembership(membershipPreparationEntry(t, id, p, 5), p); err != nil {
		t.Fatal(err)
	}
	states := []raftpb.ConfState{{Voters: []uint64{11, 12, 13}, Learners: []uint64{14}}, {Voters: []uint64{11, 12, 14}, VotersOutgoing: []uint64{11, 12, 13}}, {Voters: []uint64{11, 12, 14}}}
	for i, phase := range []queue.ReplicaMembershipPhase{queue.ReplicaMembershipLearner, queue.ReplicaMembershipJoint, queue.ReplicaMembershipSwitched} {
		cc, err := logcodec.ReplicaMembershipChange(p, phase)
		if err != nil {
			t.Fatal(err)
		}
		data, err := cc.Marshal()
		if err != nil {
			t.Fatal(err)
		}
		entry := raftpb.Entry{Type: raftpb.EntryConfChangeV2, Index: uint64(6 + i), Term: 1, Data: data}
		bad := states[i]
		bad.Voters = []uint64{11, 12, 99}
		if _, err := s.ApplyReplicaMembershipConfState(entry, bad); err == nil {
			t.Fatal("伪造实际配置被接受")
		}
		record, err := s.ApplyReplicaMembershipConfState(entry, states[i])
		if err != nil || record.Phase != phase {
			t.Fatal("真实配置步骤未应用", err)
		}
		meta, err := s.Meta()
		if err != nil || meta.AppliedIndex != entry.Index || meta.Membership != record {
			t.Fatal("配置和合同未同事务", err)
		}
		if phase == queue.ReplicaMembershipSwitched {
			if record.Floor != p.TargetTarget {
				t.Fatal("稳定新配置没有持久floor")
			}
		} else if record.Floor != p.SourceTarget {
			t.Fatal("未完成joint提前换floor")
		}
	}
	rows := sfRows(t, s)
	path := sfPath(t)
	if _, err := WriteStateSnapshotFile(context.Background(), path, id, rows, DefaultStateSnapshotFileLimits()); err != nil {
		t.Fatal("新配置和floor不能进入快照", err)
	}
	if got := sfIndependentRows(t, path, id); got.Info.Meta.Membership.Phase != queue.ReplicaMembershipSwitched || got.Info.Meta.Membership.Floor != p.TargetTarget {
		t.Fatal("快照丢失稳定配置或floor")
	}
}

func TestReplicaMembershipStableFloorRejectsOldExecutionAndRemovedOwner(t *testing.T) {
	s, id, p := membershipStorageFixture(t)
	if _, err := s.ApplyReplicaMembership(membershipPreparationEntry(t, id, p, 5), p); err != nil {
		t.Fatal(err)
	}
	input := storageCapabilityInput()
	input.Target = p.SourceTarget
	input.Fence.Token.NodeUID = "A"
	input.Fence.Token.MetaGroupUID = p.SourceTarget.MetaGroupUID
	if err := input.Validate(); err != nil {
		t.Fatal("测试能力来源不合法", err)
	}
	if got, err := s.ApplyServiceCapability(raftpb.Entry{Index: 6, Term: 1}, input); err != nil || got.Code != queue.ServiceFenceApplied {
		t.Fatal("原source能力不是合法正例", got, err)
	}
	if current, err := s.ServiceExecutionCurrent(*storageExecution(input).Service); err != nil || !current {
		t.Fatal("原source执行未通过", err)
	}
	states := []raftpb.ConfState{{Voters: []uint64{11, 12, 13}, Learners: []uint64{14}}, {Voters: []uint64{11, 12, 14}, VotersOutgoing: []uint64{11, 12, 13}}, {Voters: []uint64{11, 12, 14}}}
	for i, phase := range []queue.ReplicaMembershipPhase{queue.ReplicaMembershipLearner, queue.ReplicaMembershipJoint, queue.ReplicaMembershipSwitched} {
		cc, _ := logcodec.ReplicaMembershipChange(p, phase)
		data, _ := cc.Marshal()
		if _, err := s.ApplyReplicaMembershipConfState(raftpb.Entry{Type: raftpb.EntryConfChangeV2, Index: uint64(7 + i), Term: 1, Data: data}, states[i]); err != nil {
			t.Fatal(err)
		}
		current, err := s.ServiceExecutionCurrent(*storageExecution(input).Service)
		if err != nil || current != (phase != queue.ReplicaMembershipSwitched) {
			t.Fatal("资格未跟随已持久实际floor", phase, current, err)
		}
	}
	if got, err := s.ApplyServiceCapability(raftpb.Entry{Index: 10, Term: 1}, input); err != nil || got.Code != queue.ServiceFenceStale {
		t.Fatal("稳定切换后重装旧目标能力", got, err)
	}
	next := input
	next.Target = p.TargetTarget
	next.GrantActionID = "new-grant"
	next.GrantPosition.Index++
	if got, err := s.ApplyServiceCapability(raftpb.Entry{Index: 11, Term: 1}, next); err != nil || got.Code != queue.ServiceFenceApplied {
		t.Fatal("同源新目标能力被拒绝", got, err)
	}
	if current, err := s.ServiceExecutionCurrent(*storageExecution(next).Service); err != nil || !current {
		t.Fatal("新目标执行资格未恢复", err)
	}
	removed := next
	removed.Fence.Token.NodeUID = "C"
	removed.GrantActionID = "removed-owner"
	if got, err := s.ApplyServiceCapability(raftpb.Entry{Index: 12, Term: 1}, removed); err != nil || got.Code != queue.ServiceFenceStale {
		t.Fatal("被移除C取得新目标资格", got, err)
	}
}
