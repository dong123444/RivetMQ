package partition

import (
	"reflect"
	"testing"

	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
)

func TestStableEntriesStorageCapsOnlyEachReadBatch(t *testing.T) {
	memory := raft.NewMemoryStorage()
	entries := make([]raftpb.Entry, 300)
	for i := range entries {
		entries[i] = raftpb.Entry{Index: uint64(i + 1), Term: 1}
	}
	if err := memory.Append(entries); err != nil {
		t.Fatal(err)
	}
	stable := stableEntriesStorage{Storage: memory}
	first, err := stable.Entries(1, 301, ^uint64(0))
	if err != nil {
		t.Fatal(err)
	}
	if len(first) != 256 || first[0].Index != 1 || first[len(first)-1].Index != 256 {
		t.Fatalf("首批未限制为256条连续entry: len=%d first=%d last=%d", len(first), first[0].Index, first[len(first)-1].Index)
	}
	second, err := stable.Entries(257, 301, ^uint64(0))
	if err != nil || len(second) != 44 || second[0].Index != 257 || second[len(second)-1].Index != 300 {
		t.Fatalf("第二批丢失合法entry: len=%d err=%v", len(second), err)
	}
}

func TestRunnerExposesActualReplicaFactsForFollowers(t *testing.T) {
	if _, ok := reflect.TypeOf((*Runner)(nil)).MethodByName("ReplicaFacts"); !ok {
		t.Fatal("Runner缺少ReplicaFacts；follower初始化事实不能由leader-only Status.Ready替代")
	}
}

func TestFollowerReplicaFactsDoNotRequireLeaderReady(t *testing.T) {
	h := newHarness(t, []uint64{1, 2, 3})
	defer h.close(t)
	leader := h.leader(t)
	var follower *Runner
	for _, candidate := range h.nodes {
		if candidate != leader {
			follower = candidate
			break
		}
	}
	if follower == nil || follower.Status().Ready || follower.Status().Leader {
		t.Fatalf("测试目标不是follower: %+v", follower.Status())
	}
	facts, err := follower.ReplicaFacts(h.ctx)
	if err != nil {
		t.Fatalf("已完整应用Genesis的follower未提供facts: %v", err)
	}
	if facts.Scope != follower.identity.Scope || facts.ReplicaID != follower.identity.ReplicaID || facts.GenesisPosition.Index == 0 || facts.AppliedIndex < facts.GenesisPosition.Index || facts.CommitIndex < facts.AppliedIndex || facts.PersistedIndex < facts.AppliedIndex || facts.GenesisDigest == ([32]byte{}) || !facts.Enabled || !facts.RebuildComplete || !reflect.DeepEqual(facts.ConfState.Voters, []uint64{1, 2, 3}) {
		t.Fatalf("follower事实不完整或伪造: %+v", facts)
	}
	facts.ConfState.Voters[0] = 99
	again, err := follower.ReplicaFacts(h.ctx)
	if err != nil || !reflect.DeepEqual(again.ConfState.Voters, []uint64{1, 2, 3}) {
		t.Fatalf("ReplicaFacts返回了可修改内部ConfState的别名: %+v %v", again.ConfState, err)
	}
}
