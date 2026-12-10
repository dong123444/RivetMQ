package logcodec

import (
	"bytes"
	"reflect"
	"strings"
	"testing"

	"github.com/dong123444/RivetMQ/internal/queue"
	"go.etcd.io/raft/v3/raftpb"
)

func TestReplicaMembershipFrameAcceptsMaximumValidTextShape(t *testing.T) {
	f := membershipFrameFixture(t)
	p := f.Membership
	text := func(suffix string) string { return strings.Repeat("<", 127) + suffix }
	p.OperationID = text("x")
	p.SourceTarget.ClusterUID = text("c")
	p.SourceTarget.MetaGroupUID = text("m")
	p.SourceTarget.QueueUID = queue.QueueUID(text("q"))
	p.SourceTarget.PartitionUID = queue.PartitionUID(text("p"))
	p.SourceTarget.OwnerGroupUID = queue.OwnerGroupUID(text("g"))
	for i := range p.Source {
		p.Source[i].NodeUID = text(string(rune('A' + i)))
	}
	p.Target[0], p.Target[1] = p.Source[0], p.Source[1]
	p.Target[2].NodeUID = text("D")
	p.SourceTarget.PlacementDigest, _ = queue.ReplicaPlacementDigest(p.SourceTarget.QueueUID, p.SourceTarget.PartitionUID, p.SourceTarget.OwnerGroupUID, 1, "ACTIVE", p.Source[:])
	p.TargetTarget = p.SourceTarget
	p.TargetTarget.PlacementEpoch = 2
	p.TargetTarget.PlacementDigest, _ = queue.ReplicaPlacementDigest(p.TargetTarget.QueueUID, p.TargetTarget.PartitionUID, p.TargetTarget.OwnerGroupUID, 2, "ACTIVE", p.Target[:])
	f.Scope = Scope{ClusterUID: p.SourceTarget.ClusterUID, QueueUID: p.SourceTarget.QueueUID, PartitionUID: p.SourceTarget.PartitionUID, OwnerGroupUID: p.SourceTarget.OwnerGroupUID}
	if err := p.Validate(); err != nil {
		t.Fatal("最大合法文本shape不合法", err)
	}
	if _, err := p.Digest(); err != nil {
		t.Fatal("最大合法合同不能计算持久摘要", err)
	}
	data, err := Encode(f)
	if err != nil {
		t.Fatal("固定预算拒绝合法最大shape", err)
	}
	decoded, err := Decode(data)
	if err != nil || !reflect.DeepEqual(decoded, f) {
		t.Fatal("最大shape往返失败", err)
	}
}

func membershipFrameFixture(t *testing.T) Frame {
	t.Helper()
	scope := Scope{ClusterUID: "cluster", QueueUID: "q", PartitionUID: "p", OwnerGroupUID: "g"}
	source := []queue.ReplicaMember{{NodeUID: "A", ReplicaID: 11}, {NodeUID: "B", ReplicaID: 12}, {NodeUID: "C", ReplicaID: 13}}
	target := []queue.ReplicaMember{{NodeUID: "A", ReplicaID: 11}, {NodeUID: "B", ReplicaID: 12}, {NodeUID: "D", ReplicaID: 14}}
	old := queue.ServiceTarget{ClusterUID: "cluster", MetaGroupUID: "meta", QueueUID: "q", PartitionUID: "p", OwnerGroupUID: "g", LifecycleEpoch: 1, PlacementEpoch: 1}
	old.PlacementDigest, _ = queue.ReplicaPlacementDigest("q", "p", "g", 1, "ACTIVE", source)
	next := old
	next.PlacementEpoch = 2
	next.PlacementDigest, _ = queue.ReplicaPlacementDigest("q", "p", "g", 2, "ACTIVE", target)
	plan := queue.ReplicaMembershipPlan{OperationID: "replace", AttemptID: [16]byte{1}, MetaPlanDigest: [32]byte{2}, MetaPosition: queue.Position{Index: 2}, SourceTarget: old, TargetTarget: next, Source: [3]queue.ReplicaMember(source), Target: [3]queue.ReplicaMember(target), OldReplicaID: 13, NewReplicaID: 14, GenesisPosition: queue.Position{Index: 5}, GenesisPeers: [3]uint64{11, 12, 13}}
	return Frame{Kind: KindReplicaMembership, Scope: scope, Origin: Origin{ReplicaID: 11, RunID: [16]byte{3}, Sequence: 1}, Membership: &plan}
}

func TestReplicaMembershipConfChangesAreFixedAndBoundToPlan(t *testing.T) {
	p := *membershipFrameFixture(t).Membership
	for _, phase := range []queue.ReplicaMembershipPhase{queue.ReplicaMembershipLearner, queue.ReplicaMembershipJoint, queue.ReplicaMembershipSwitched} {
		change, err := ReplicaMembershipChange(p, phase)
		if err != nil {
			t.Fatal(err)
		}
		step, err := DecodeReplicaMembershipStep(change.Context)
		digest, _ := p.Digest()
		if err != nil || step.OperationID != p.OperationID || step.PlanDigest != digest || step.Phase != phase {
			t.Fatal("配置步骤来源未完整绑定", err)
		}
		switch phase {
		case queue.ReplicaMembershipLearner:
			if len(change.Changes) != 1 || change.Changes[0] != (raftpb.ConfChangeSingle{Type: raftpb.ConfChangeAddLearnerNode, NodeID: 14}) {
				t.Fatal("不是固定添加learner")
			}
		case queue.ReplicaMembershipJoint:
			if change.Transition != raftpb.ConfChangeTransitionJointExplicit || len(change.Changes) != 2 || change.Changes[0].NodeID != 14 || change.Changes[1].NodeID != 13 {
				t.Fatal("不是固定显式joint替换")
			}
		case queue.ReplicaMembershipSwitched:
			if len(change.Changes) != 0 {
				t.Fatal("退出joint仍夹带成员变化")
			}
		}
		bad := bytes.Replace(change.Context, []byte(`"Phase":`), []byte(`"Unknown":0,"Phase":`), 1)
		if _, err := DecodeReplicaMembershipStep(bad); err == nil {
			t.Fatal("配置context接受未知字段")
		}
	}
	if _, err := ReplicaMembershipChange(p, queue.ReplicaMembershipPrepared); err == nil {
		t.Fatal("把PREPARE当作任意配置入口")
	}
}

func TestReplicaMembershipFrameUsesFixedVersionAndExactUnion(t *testing.T) {
	frame := membershipFrameFixture(t)
	data, err := Encode(frame)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := Decode(data)
	if err != nil || !reflect.DeepEqual(decoded, frame) {
		t.Fatal("固定成员帧往返失败", err)
	}
	decoded.Membership.Source[0].NodeUID = "changed"
	if frame.Membership.Source[0].NodeUID != "A" {
		t.Fatal("成员帧共享可变集合")
	}
	canonical, _ := Encode(frame)
	if !bytes.Equal(data, canonical) {
		t.Fatal("成员帧编码不稳定")
	}
	for _, mutate := range []func(*Frame){
		func(f *Frame) { f.Command = &queue.Command{} }, func(f *Frame) {
			f.Kind = KindGenesis
			f.Genesis = &Genesis{Scope: f.Scope, InitialPeers: []uint64{11, 12, 13}}
		}, func(f *Frame) { f.Scope.PartitionUID = "other" }, func(f *Frame) { f.Origin = Origin{} },
	} {
		copy := cloneFrame(frame)
		mutate(&copy)
		if _, err := Encode(copy); err == nil {
			t.Fatal("成员合同混入普通帧或其他scope")
		}
	}
	payload := data[frameHeaderBytes:]
	bad := append([]byte(nil), payload...)
	bad = bytes.Replace(bad, []byte(`"OperationID":"replace"`), []byte(`"OperationID":"replace","unknown":1`), 1)
	if _, err := Decode(makeFrame(frameV6Version, bad)); err == nil {
		t.Fatal("成员帧允许未知字段")
	}
	if _, err := Decode(makeFrame(frameV6Version, append([]byte(" "), payload...))); err == nil {
		t.Fatal("成员帧接受非规范JSON")
	}
	if _, err := Decode(makeFrame(frameV5Version, payload)); err == nil {
		t.Fatal("成员帧借用旧版本")
	}
}
