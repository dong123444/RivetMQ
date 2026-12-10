package queue

import (
	"reflect"
	"testing"
)

func membershipPlanFixture(t *testing.T) ReplicaMembershipPlan {
	t.Helper()
	source := []ReplicaMember{{NodeUID: "A", ReplicaID: 11}, {NodeUID: "B", ReplicaID: 12}, {NodeUID: "C", ReplicaID: 13}}
	target := []ReplicaMember{{NodeUID: "A", ReplicaID: 11}, {NodeUID: "B", ReplicaID: 12}, {NodeUID: "D", ReplicaID: 14}}
	old := ServiceTarget{ClusterUID: "cluster", MetaGroupUID: "meta", QueueUID: "q", PartitionUID: "p", OwnerGroupUID: "g", LifecycleEpoch: 1, PlacementEpoch: 1}
	var err error
	old.PlacementDigest, err = ReplicaPlacementDigest(old.QueueUID, old.PartitionUID, old.OwnerGroupUID, old.PlacementEpoch, "ACTIVE", source)
	if err != nil {
		t.Fatal(err)
	}
	next := old
	next.PlacementEpoch++
	next.PlacementDigest, err = ReplicaPlacementDigest(next.QueueUID, next.PartitionUID, next.OwnerGroupUID, next.PlacementEpoch, "ACTIVE", target)
	if err != nil {
		t.Fatal(err)
	}
	return ReplicaMembershipPlan{OperationID: "replace-C-with-D", AttemptID: [16]byte{1}, MetaPlanDigest: [32]byte{2}, MetaPosition: Position{Index: 2}, SourceTarget: old, TargetTarget: next, Source: [3]ReplicaMember(source), Target: [3]ReplicaMember(target), OldReplicaID: 13, NewReplicaID: 14, GenesisPosition: Position{Index: 5}, GenesisPeers: [3]uint64{11, 12, 13}}
}

func TestReplicaMembershipPlanBindsCompleteFixedReplacement(t *testing.T) {
	base := membershipPlanFixture(t)
	digest, err := base.Digest()
	if err != nil {
		t.Fatal(err)
	}
	copy := base.Clone()
	copy.Source[0].NodeUID = "changed"
	copy.GenesisPeers[0] = 99
	if base.Source[0].NodeUID != "A" || base.GenesisPeers[0] != 11 {
		t.Fatal("合同共享可变集合")
	}
	for name, mutate := range map[string]func(*ReplicaMembershipPlan){
		"control action":    func(p *ReplicaMembershipPlan) { p.OperationID = "replace\x00other" },
		"scope":             func(p *ReplicaMembershipPlan) { p.TargetTarget.PartitionUID = "other" },
		"epoch":             func(p *ReplicaMembershipPlan) { p.TargetTarget.PlacementEpoch = 1 },
		"source digest":     func(p *ReplicaMembershipPlan) { p.SourceTarget.PlacementDigest[0]++ },
		"target digest":     func(p *ReplicaMembershipPlan) { p.TargetTarget.PlacementDigest[0]++ },
		"wrong old":         func(p *ReplicaMembershipPlan) { p.OldReplicaID = 12 },
		"wrong new":         func(p *ReplicaMembershipPlan) { p.NewReplicaID = 99 },
		"two replacements":  func(p *ReplicaMembershipPlan) { p.Target[0].NodeUID = "other" },
		"reuse node":        func(p *ReplicaMembershipPlan) { p.Target[2].NodeUID = "C" },
		"reuse original ID": func(p *ReplicaMembershipPlan) { p.NewReplicaID = 13 },
		"original peers":    func(p *ReplicaMembershipPlan) { p.GenesisPeers = [3]uint64{11, 11, 13} },
		"original position": func(p *ReplicaMembershipPlan) { p.GenesisPosition.Ordinal = 1 },
		"meta position":     func(p *ReplicaMembershipPlan) { p.MetaPosition.Index = 0 },
		"meta plan":         func(p *ReplicaMembershipPlan) { p.MetaPlanDigest = [32]byte{} },
	} {
		t.Run(name, func(t *testing.T) {
			candidate := base.Clone()
			mutate(&candidate)
			if candidate.Validate() == nil {
				t.Fatal("损坏固定合同通过")
			}
		})
	}
	copy = base.Clone()
	copy.OperationID = "another-operation"
	changed, err := copy.Digest()
	if err != nil || digest == changed {
		t.Fatal("合同摘要未绑定原动作", err)
	}
}

func TestReplicaMembershipStagesAdvanceFloorOnlyWithStableSwitch(t *testing.T) {
	plan := membershipPlanFixture(t)
	record, err := NewReplicaMembershipRecord(plan, Position{Index: 9})
	if err != nil {
		t.Fatal(err)
	}
	if record.Floor != plan.SourceTarget {
		t.Fatal("准备阶段提前切换floor")
	}
	for i, phase := range []ReplicaMembershipPhase{ReplicaMembershipLearner, ReplicaMembershipJoint, ReplicaMembershipSwitched} {
		before := record.Clone()
		if _, err := record.Advance(phase+1, Position{Index: uint64(10 + i)}); err == nil {
			t.Fatal("跳阶段被允许")
		}
		if _, err := record.Advance(phase, record.LastPosition()); err == nil {
			t.Fatal("旧位置被允许")
		}
		next, err := record.Advance(phase, Position{Index: uint64(10 + i)})
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(before, record) {
			t.Fatal("推进改写原记录")
		}
		if phase == ReplicaMembershipSwitched {
			if next.Floor != plan.TargetTarget {
				t.Fatal("稳定新配置未同步floor")
			}
		} else if next.Floor != plan.SourceTarget {
			t.Fatal("learner/joint提前切换floor")
		}
		record = next
	}
	bad := record.Clone()
	bad.Floor = plan.SourceTarget
	if bad.Validate() == nil {
		t.Fatal("稳定新配置floor回退被接受")
	}
}
