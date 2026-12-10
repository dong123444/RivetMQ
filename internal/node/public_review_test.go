package node

import (
	"testing"

	"github.com/dong123444/RivetMQ/internal/dataquery"
	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/partition"
	"github.com/dong123444/RivetMQ/internal/queue"
	"go.etcd.io/raft/v3/raftpb"
)

// 分页必须保留原查询身份，不能把其他 action 或查询种类的 cursor 重新绑定。
func TestReviewWorkflowCursorKeepsOriginalQueryBinding(t *testing.T) {
	original := &metastore.WorkflowCursor{Kind: metastore.QueryEnforcement, ActionID: "action-a", Revision: 2, AppliedIndex: 12, Offset: 1}
	raw := encodeWorkflowCursor(original)
	decoded, err := decodeWorkflowCursor(raw, original.Kind, original.ActionID)
	if err != nil || decoded == nil || *decoded != *original {
		t.Fatalf("原查询 cursor 无法往返: got=%+v err=%v", decoded, err)
	}
	for _, query := range []metastore.WorkflowCursor{
		{Kind: metastore.QueryEnforcement, ActionID: "action-b"},
		{Kind: metastore.QueryPolicyRollout, ActionID: "action-a"},
	} {
		if _, err := decodeWorkflowCursor(raw, query.Kind, query.ActionID); err == nil {
			t.Errorf("cursor 被重新绑定到其他查询: kind=%v action=%s", query.Kind, query.ActionID)
		}
	}
}

func TestPublicDiscoveryMatchesPersistedMembershipFloorAndNativeConfState(t *testing.T) {
	source := [3]queue.ReplicaMember{{NodeUID: "a", ReplicaID: 11}, {NodeUID: "b", ReplicaID: 12}, {NodeUID: "c", ReplicaID: 13}}
	target := [3]queue.ReplicaMember{{NodeUID: "a", ReplicaID: 11}, {NodeUID: "b", ReplicaID: 12}, {NodeUID: "d", ReplicaID: 14}}
	old := queue.ServiceTarget{ClusterUID: "cluster", MetaGroupUID: "meta", QueueUID: "q", PartitionUID: "p", OwnerGroupUID: "g", LifecycleEpoch: 1, PlacementEpoch: 4}
	var err error
	old.PlacementDigest, err = queue.ReplicaPlacementDigest(old.QueueUID, old.PartitionUID, old.OwnerGroupUID, old.PlacementEpoch, "ACTIVE", source[:])
	if err != nil {
		t.Fatal(err)
	}
	next := old
	next.PlacementEpoch++
	next.PlacementDigest, err = queue.ReplicaPlacementDigest(next.QueueUID, next.PartitionUID, next.OwnerGroupUID, next.PlacementEpoch, "ACTIVE", target[:])
	if err != nil {
		t.Fatal(err)
	}
	plan := queue.ReplicaMembershipPlan{OperationID: "replace-c", AttemptID: [16]byte{1}, MetaPlanDigest: [32]byte{2}, MetaPosition: queue.Position{Index: 2}, SourceTarget: old, TargetTarget: next, Source: source, Target: target, OldReplicaID: 13, NewReplicaID: 14, GenesisPosition: queue.Position{Index: 1}, GenesisPeers: [3]uint64{11, 12, 13}}
	prepared, err := queue.NewReplicaMembershipRecord(plan, queue.Position{Index: 3})
	if err != nil {
		t.Fatal(err)
	}
	learner, err := prepared.Advance(queue.ReplicaMembershipLearner, queue.Position{Index: 4})
	if err != nil {
		t.Fatal(err)
	}
	joint, err := learner.Advance(queue.ReplicaMembershipJoint, queue.Position{Index: 5})
	if err != nil {
		t.Fatal(err)
	}
	switched, err := joint.Advance(queue.ReplicaMembershipSwitched, queue.Position{Index: 6})
	if err != nil {
		t.Fatal(err)
	}
	states := map[string]struct {
		record queue.ReplicaMembershipRecord
		conf   raftpb.ConfState
	}{
		"prepared": {prepared, raftpb.ConfState{Voters: []uint64{11, 12, 13}}},
		"learner":  {learner, raftpb.ConfState{Voters: []uint64{11, 12, 13}, Learners: []uint64{14}}},
		"joint":    {joint, raftpb.ConfState{Voters: []uint64{11, 12, 14}, VotersOutgoing: []uint64{11, 12, 13}}},
		"switched": {switched, raftpb.ConfState{Voters: []uint64{11, 12, 14}}},
	}
	for name, entry := range states {
		t.Run(name, func(t *testing.T) {
			if !publicConfStateMatchesMembership(entry.conf, entry.record) {
				t.Fatal("合法原生配置未匹配持久membership阶段")
			}
		})
	}
	bad := states["joint"].conf
	bad.AutoLeave = true
	if publicConfStateMatchesMembership(bad, joint) {
		t.Fatal("AutoLeave joint被当作固定受控阶段")
	}
	bad = states["joint"].conf
	bad.Voters = append(bad.Voters, 13)
	if publicConfStateMatchesMembership(bad, joint) {
		t.Fatal("joint voter错误混入source/target union")
	}
	definition := meta.PartitionDefinition{UID: "p", QueueUID: "q", OwnerGroupUID: "g", PlacementEpoch: 4, State: meta.PartitionActive, Replicas: []meta.ReplicaPlacement{{NodeUID: "a", ReplicaID: 11}, {NodeUID: "b", ReplicaID: 12}, {NodeUID: "c", ReplicaID: 13}}}
	if !publicDefinitionAtMembershipFloor(definition, 1, old, joint) {
		t.Fatal("Joint阶段不应降低source正式floor")
	}
	definition.PlacementEpoch = 5
	definition.Replicas = []meta.ReplicaPlacement{{NodeUID: "a", ReplicaID: 11}, {NodeUID: "b", ReplicaID: 12}, {NodeUID: "d", ReplicaID: 14}}
	if !publicDefinitionAtMembershipFloor(definition, 1, next, switched) {
		t.Fatal("Switched floor未随正式Meta placement提升")
	}
	definition.PlacementEpoch = 4
	if publicDefinitionAtMembershipFloor(definition, 1, next, switched) {
		t.Fatal("source floor与持久Switched target floor混淆")
	}
}

// Data proof 只证明一个 Data owner 的位置，不能同时标称 Meta group 的观测。
func TestReviewPartitionObservationNamesOnlyDataOwner(t *testing.T) {
	rt := &Runtime{options: Options{NodeUID: "node", MetaGroupUID: "meta"}}
	proof := partition.DataReadProof{Scope: logcodec.Scope{ClusterUID: "cluster", QueueUID: "queue", PartitionUID: "partition", OwnerGroupUID: "owner"}, ObservedTerm: 2, CommitIndex: 10, AppliedIndex: 10, ReadIndex: 9, Consistency: dataquery.ConsistencyLinearizable}
	observation := publicPartitionObservation(rt, proof)
	if observation.GetOwnerGroupUid() != "owner" || observation.GetMetaGroupUid() != "" {
		t.Fatalf("Data observation 作用域混淆: %+v", observation)
	}
}
