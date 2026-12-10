package node

import (
	"fmt"
	"testing"

	"github.com/dong123444/RivetMQ/internal/raftplane"
	"go.etcd.io/raft/v3/raftpb"
)

func TestDataRouteLearnerJointAndStableMembership(t *testing.T) {
	r := newRouteRegistry()
	scope := raftplane.GroupScope{Kind: "DATA", ClusterUID: "cluster", QueueUID: "q", PartitionUID: "p", OwnerGroupUID: "g"}
	all := map[uint64]string{1: "a", 2: "b", 3: "c", 4: "d"}
	for i, conf := range []raftpb.ConfState{
		{Voters: []uint64{1, 2, 3}, Learners: []uint64{4}},
		{Voters: []uint64{1, 2, 4}, VotersOutgoing: []uint64{1, 2, 3}},
		{Voters: []uint64{1, 2, 4}},
	} {
		bindings := map[uint64]string{1: "a", 2: "b", 4: "d"}
		if i < 2 {
			bindings[3] = "c"
		}
		peers := make([]raftplane.Peer, 0, len(bindings))
		for id, node := range bindings {
			peers = append(peers, raftplane.Peer{NodeUID: node, Endpoint: fmt.Sprintf("127.0.0.1:%d", id), SAN: "127.0.0.1", Fingerprint: [32]byte{byte(id)}})
		}
		if err := r.publish(scope, conf, bindings, [16]byte{1}, uint64(i+1), peers...); err != nil {
			t.Fatalf("真实阶段%d成员被拒绝:%v", i, err)
		}
		if _, err := r.dataPeer(scope, "d"); err != nil {
			t.Fatal("合法D无scope信任", err)
		}
		if _, err := r.dataPeer(scope, "c"); (i < 2) != (err == nil) {
			t.Fatal("C的outgoing/移除边界错误", i, err)
		}
		foreign := scope
		foreign.PartitionUID = "other"
		if _, err := r.dataPeer(foreign, "d"); err == nil {
			t.Fatal("D信任扩散至其他分区")
		}
	}
	if err := r.publish(scope, raftpb.ConfState{Voters: []uint64{1, 2, 4}}, all, [16]byte{1}, 4); err == nil {
		t.Fatal("正式移除后旧binding仍被接受")
	}
	if err := r.publish(scope, raftpb.ConfState{Voters: []uint64{1, 2, 4}, Learners: []uint64{4}}, map[uint64]string{1: "a", 2: "b", 4: "d"}, [16]byte{1}, 4); err == nil {
		t.Fatal("角色损坏被接受")
	}
	if !r.current(scope, [16]byte{1}, 3) {
		t.Fatal("拒绝发布损坏已有route")
	}
	metaScope := raftplane.GroupScope{Kind: "META", ClusterUID: "cluster", MetaGroupUID: "meta"}
	if err := r.publish(metaScope, raftpb.ConfState{Voters: []uint64{1, 2, 4}, VotersOutgoing: []uint64{1, 2, 3}}, all, [16]byte{1}, 1); err == nil {
		t.Fatal("DATA改动意外开放Meta成员变更")
	}
}

func TestRouteRegistryPublishesOnlyCompleteActualMembershipAndClones(t *testing.T) {
	registry := newRouteRegistry()
	scope := raftplane.GroupScope{Kind: "META", ClusterUID: "cluster", MetaGroupUID: "meta"}
	run := [16]byte{1}
	bindings := map[uint64]string{1: "a", 2: "b", 3: "c"}
	if err := registry.publish(scope, raftpb.ConfState{Voters: []uint64{1, 2}}, bindings, run, 1); err == nil {
		t.Fatal("incomplete actual membership was published")
	}
	if _, ok := registry.resolve(scope); ok {
		t.Fatal("rejected membership left a route")
	}
	if err := registry.publish(scope, raftpb.ConfState{Voters: []uint64{1, 2, 3}}, bindings, run, 1); err != nil {
		t.Fatal(err)
	}
	route, ok := registry.resolve(scope)
	if !ok || route.Bindings[2] != "b" {
		t.Fatalf("published route mismatch: %+v, %t", route, ok)
	}
	route.Bindings[2] = "corrupt"
	if !registry.current(scope, run, 1) {
		t.Fatal("same local run was not current")
	}
	copyRoute, _ := registry.resolve(scope)
	if copyRoute.Bindings[2] != "b" {
		t.Fatal("caller mutated published bindings")
	}
	if registry.current(scope, run, 2) || registry.current(scope, [16]byte{2}, 1) {
		t.Fatal("stale run or epoch accepted")
	}
	if err := registry.publish(scope, raftpb.ConfState{Voters: []uint64{1, 2, 3}, VotersOutgoing: []uint64{4}}, bindings, run, 2); err == nil {
		t.Fatal("joint membership was published")
	}
}

func TestDataRouteTrustFollowsActualMembershipAndRemoval(t *testing.T) {
	r := newRouteRegistry()
	scope := raftplane.GroupScope{Kind: "DATA", ClusterUID: "cluster", QueueUID: "q", PartitionUID: "p", OwnerGroupUID: "g"}
	peers := []raftplane.Peer{{NodeUID: "a", Endpoint: "127.0.0.1:1", SAN: "127.0.0.1", Fingerprint: [32]byte{1}}, {NodeUID: "d", Endpoint: "127.0.0.1:2", SAN: "127.0.0.1", Fingerprint: [32]byte{2}}}
	bindings := map[uint64]string{11: "a", 44: "d"}
	if err := r.publish(scope, raftpb.ConfState{Voters: []uint64{11}}, bindings, [16]byte{1}, 1, peers...); err == nil {
		t.Fatal("未应用完整ConfState便发布TLS信任")
	}
	if _, err := r.dataHandshakePeer("d"); err == nil {
		t.Fatal("拒绝的route留下握手身份")
	}
	if err := r.publish(scope, raftpb.ConfState{Voters: []uint64{11, 44}}, bindings, [16]byte{1}, 1, peers...); err != nil {
		t.Fatal(err)
	}
	peers[1].Fingerprint[0]++
	bound, err := r.dataPeer(scope, "d")
	if err != nil || bound.Fingerprint != ([32]byte{2}) {
		t.Fatal("成员绑定未复制", err)
	}
	foreign := scope
	foreign.PartitionUID = "foreign"
	if _, err := r.dataPeer(foreign, "d"); err == nil {
		t.Fatal("握手身份扩散为其他分区权限")
	}
	if _, err := r.dataPeer(raftplane.GroupScope{Kind: "META", ClusterUID: "cluster", MetaGroupUID: "meta"}, "d"); err == nil {
		t.Fatal("DATA成员成为Meta成员")
	}
	r.remove(scope)
	if _, err := r.dataPeer(scope, "d"); err == nil {
		t.Fatal("移除route后仍有scope信任")
	}
	if _, err := r.dataHandshakePeer("d"); err == nil {
		t.Fatal("移除所有route后仍有握手候选")
	}
}
