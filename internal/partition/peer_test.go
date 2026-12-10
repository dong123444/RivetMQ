package partition

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/queue"
	"go.etcd.io/raft/v3/raftpb"
)

func TestManagedPeerStepHasAuthenticatedOwnerEntry(t *testing.T) {
	runner := reflect.TypeOf((*Runner)(nil))
	if _, ok := runner.MethodByName("StepPeer"); !ok {
		t.Fatal("Runner缺少StepPeer；普通可信Step无法在owner内复核认证节点、scope、From/To、ConfState与epoch")
	}
	if _, ok := runner.MethodByName("ReceivePeerSnapshot"); !ok {
		t.Fatal("Runner缺少ReceivePeerSnapshot最终成员复检桥接")
	}
}

func TestPeerConfigurationMembershipJoint(t *testing.T) {
	joint := raftpb.ConfState{Voters: []uint64{1, 2, 4}, VotersOutgoing: []uint64{1, 2, 3}}
	for _, tc := range []struct {
		name        string
		conf        raftpb.ConfState
		local, peer uint64
		allowed     bool
	}{
		{"joint outgoing peer", joint, 1, 3, true},
		{"joint outgoing local", joint, 3, 1, true},
		{"joint incoming peer", joint, 1, 4, true},
		{"joint demotion", raftpb.ConfState{Voters: []uint64{1, 2, 4}, VotersOutgoing: []uint64{1, 2, 3}, LearnersNext: []uint64{3}, AutoLeave: true}, 1, 3, true},
		{"stable learner", raftpb.ConfState{Voters: []uint64{1, 2, 3}, Learners: []uint64{4}}, 1, 4, true},
		{"local learner", raftpb.ConfState{Voters: []uint64{1, 2, 3}, Learners: []uint64{4}}, 4, 1, true},
		{"removed peer", raftpb.ConfState{Voters: []uint64{1, 2, 4}}, 1, 3, false},
		{"removed local", raftpb.ConfState{Voters: []uint64{1, 2, 4}}, 3, 1, false},
		{"unknown peer", joint, 1, 5, false},
		{"missing incoming", raftpb.ConfState{VotersOutgoing: []uint64{1, 2, 3}}, 1, 2, false},
		{"orphan next", raftpb.ConfState{Voters: []uint64{1, 2}, LearnersNext: []uint64{3}}, 1, 2, false},
		{"orphan autoleave", raftpb.ConfState{Voters: []uint64{1, 2}, AutoLeave: true}, 1, 2, false},
		{"overlapping role", raftpb.ConfState{Voters: []uint64{1, 2}, Learners: []uint64{2}}, 1, 2, false},
		{"outgoing learner overlap", raftpb.ConfState{Voters: []uint64{1, 2}, VotersOutgoing: []uint64{1, 3}, Learners: []uint64{3}}, 1, 2, false},
		{"zero member", raftpb.ConfState{Voters: []uint64{0, 1, 2}}, 1, 2, false},
		{"duplicate member", raftpb.ConfState{Voters: []uint64{1, 2, 2}}, 1, 2, false},
		{"self peer", joint, 1, 1, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := validateAppliedPeerMember(tc.conf, tc.local, tc.peer)
			if (err == nil) != tc.allowed {
				t.Fatalf("实际配置成员裁决不符: allowed=%t err=%v", tc.allowed, err)
			}
		})
	}
}

func TestStepPeerJointConfigurationWALRecovery(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	h := &harness{nodes: make(map[uint64]*Runner), transport: &harnessTransport{links: make(map[[2]uint64]bool)}, ctx: ctx, cancel: cancel}
	defer h.close(t)
	bindings := []PeerBinding{{NodeUID: "n1", ReplicaID: 1}, {NodeUID: "n2", ReplicaID: 2}, {NodeUID: "n3", ReplicaID: 3}}
	for _, id := range []uint64{1, 2, 3} {
		r, err := Open(Options{DataDir: t.TempDir(), Identity: runnerIdentity([]uint64{1, 2, 3}, id), ManualTicks: true, Transport: h.transport, PeerBindings: bindings})
		if err != nil {
			t.Fatal(err)
		}
		h.nodes[id] = r
	}
	pump := func() {
		t.Helper()
		for count := 0; count < 10000; count++ {
			h.transport.mu.Lock()
			if len(h.transport.messages) == 0 {
				h.transport.mu.Unlock()
				return
			}
			message := h.transport.messages[0]
			h.transport.messages = h.transport.messages[1:]
			h.transport.mu.Unlock()
			target := h.nodes[message.To]
			if target == nil {
				continue
			}
			err := target.StepPeer(ctx, PeerContext{NodeUID: fmt.Sprintf("n%d", message.From), Scope: target.identity.Scope}, message)
			if err != nil {
				// 稳定新集合已移除3后，在途旧响应必须被认证入口拒绝。
				if errors.Is(err, ErrPeerRejected) && message.From == 3 && !peerConfMember(target.Status().ConfState, 3) {
					continue
				}
				t.Fatalf("真实成员通信失败: from=%d to=%d kind=%s err=%v", message.From, message.To, message.Type, err)
			}
		}
		t.Fatal("认证消息泵超过有界次数")
	}
	leader := h.nodes[1]
	if err := leader.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	pump()
	if !leader.Status().Ready {
		t.Fatal("真实RF3未形成就绪leader")
	}
	propose := func(change raftpb.ConfChangeV2) {
		t.Helper()
		if err := leader.Read(ctx, func(queue.ReadView) error {
			return leader.runtime.run(leader.runtime.epoch(), func() error { return leader.node.ProposeConfChange(change) })
		}); err != nil {
			t.Fatal(err)
		}
		pump()
	}
	propose(raftpb.ConfChangeV2{Transition: raftpb.ConfChangeTransitionJointExplicit, Changes: []raftpb.ConfChangeSingle{{Type: raftpb.ConfChangeRemoveNode, NodeID: 3}}})
	joint := leader.Status()
	if !reflect.DeepEqual(joint.ConfState.Voters, []uint64{1, 2}) || !reflect.DeepEqual(joint.ConfState.VotersOutgoing, []uint64{1, 2, 3}) || joint.ConfState.AutoLeave {
		t.Fatal("实际配置日志未进入明确joint", joint.ConfState)
	}
	message := raftpb.Message{Type: raftpb.MsgHeartbeatResp, From: 3, To: 1, Term: joint.Term}
	if err := leader.StepPeer(ctx, PeerContext{NodeUID: "n3", Scope: leader.identity.Scope}, message); err != nil {
		t.Fatal("joint期实际outgoing响应被拒绝", err)
	}
	options := leader.options
	if err := leader.Close(ctx); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(options)
	if err != nil {
		t.Fatal("joint WAL重开失败", err)
	}
	h.nodes[1] = reopened
	leader = reopened
	if got := leader.Status().ConfState; !reflect.DeepEqual(got, joint.ConfState) {
		t.Fatal("joint WAL恢复丢失实际outgoing配置", got)
	}
	if err := leader.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	pump()
	// 手动tick夹具必须真实推进现存副本的选举租期，不能重开后就假定立即可选。
	for ticks := 0; ticks < 50 && !leader.Status().Ready; ticks++ {
		for _, id := range []uint64{1, 2} {
			if err := h.nodes[id].Tick(ctx); err != nil {
				t.Fatal(err)
			}
		}
		pump()
		for _, id := range []uint64{1, 2} {
			if h.nodes[id].Status().Ready {
				leader = h.nodes[id]
				break
			}
		}
	}
	if !leader.Status().Ready {
		t.Fatal("joint恢复未重新取得实际quorum")
	}
	propose(raftpb.ConfChangeV2{})
	stable := leader.Status()
	if !reflect.DeepEqual(stable.ConfState.Voters, []uint64{1, 2}) || len(stable.ConfState.VotersOutgoing) != 0 || stable.ConfState.AutoLeave {
		t.Fatal("未退出joint", stable.ConfState)
	}
	before := leader.node.Status()
	message.To = leader.identity.ReplicaID
	message.Term = before.Term + 1
	if err := leader.StepPeer(ctx, PeerContext{NodeUID: "n3", Scope: leader.identity.Scope}, message); !errors.Is(err, ErrPeerRejected) {
		t.Fatal("稳定新配置未拒绝旧成员", err)
	}
	if after := leader.node.Status(); after.Term != before.Term || after.Commit != before.Commit {
		t.Fatal("旧成员拒绝前已影响RawNode")
	}
	options = leader.options
	stableLeaderID := leader.identity.ReplicaID
	if err := leader.Close(ctx); err != nil {
		t.Fatal(err)
	}
	reopened, err = Open(options)
	if err != nil {
		t.Fatal("稳定配置WAL重开失败", err)
	}
	h.nodes[stableLeaderID] = reopened
	leader = reopened
	if got := leader.Status().ConfState; !reflect.DeepEqual(got, stable.ConfState) {
		t.Fatal("退出joint后恢复了旧成员", got)
	}
}

func TestStepPeerRejectsWrongIdentityScopeTypeAndReplicaWithoutRaftEffects(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	identity := runnerIdentity([]uint64{1, 2, 3}, 1)
	r, err := Open(Options{DataDir: t.TempDir(), Identity: identity, ManualTicks: true, PeerBindings: []PeerBinding{{NodeUID: "n1", ReplicaID: 1}, {NodeUID: "n2", ReplicaID: 2}, {NodeUID: "n3", ReplicaID: 3}}})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = r.Close(ctx) }()
	before := r.node.Status()
	beforeLast, _ := r.memory.LastIndex()
	stateBefore, err := r.state.Meta()
	if err != nil {
		t.Fatal(err)
	}
	valid := PeerContext{NodeUID: "n2", Scope: identity.Scope}
	for _, test := range []struct {
		name string
		peer PeerContext
		msg  raftpb.Message
	}{
		{"wrong_node", PeerContext{NodeUID: "forged", Scope: identity.Scope}, raftpb.Message{Type: raftpb.MsgHeartbeat, From: 2, To: 1, Term: 2}},
		{"wrong_scope", PeerContext{NodeUID: "n2", Scope: logcodec.Scope{ClusterUID: "other", QueueUID: "q", OwnerGroupUID: "g", PartitionUID: "p"}}, raftpb.Message{Type: raftpb.MsgHeartbeat, From: 2, To: 1, Term: 2}},
		{"wrong_replica", valid, raftpb.Message{Type: raftpb.MsgHeartbeat, From: 3, To: 1, Term: 2}},
		{"unknown_replica", PeerContext{NodeUID: "n4", Scope: identity.Scope}, raftpb.Message{Type: raftpb.MsgHeartbeat, From: 4, To: 1, Term: 2}},
		{"local_control", valid, raftpb.Message{Type: raftpb.MsgHup, From: 2, To: 1, Term: 2}},
	} {
		t.Run(test.name, func(t *testing.T) {
			if err := r.StepPeer(ctx, test.peer, test.msg); !errors.Is(err, ErrPeerRejected) {
				t.Fatalf("非法peer消息未拒绝: %v", err)
			}
			after := r.node.Status()
			afterLast, _ := r.memory.LastIndex()
			stateAfter, stateErr := r.state.Meta()
			if stateErr != nil || after.Term != before.Term || after.Commit != before.Commit || afterLast != beforeLast || stateAfter.AppliedIndex != stateBefore.AppliedIndex {
				t.Fatalf("拒绝消息仍改变Raft或DB事实: before=%+v after=%+v meta=%+v/%+v err=%v", before, after, stateBefore, stateAfter, stateErr)
			}
		})
	}
}

func TestStepPeerRechecksCurrentOwnerConfStateAfterPreflight(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	identity := runnerIdentity([]uint64{1, 2, 3}, 1)
	r, err := Open(Options{DataDir: t.TempDir(), Identity: identity, ManualTicks: true, PeerBindings: []PeerBinding{{NodeUID: "n1", ReplicaID: 1}, {NodeUID: "n2", ReplicaID: 2}, {NodeUID: "n3", ReplicaID: 3}}})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = r.Close(ctx) }()
	if got := r.Status().ConfState.Voters; !reflect.DeepEqual(got, []uint64{1, 2, 3}) {
		t.Fatalf("bootstrap实际ConfState未发布: %v", got)
	}
	// 模拟owner实际配置在预检缓存更新前发生改变；owner必须读取派生状态再裁决。
	meta, err := r.state.Meta()
	if err != nil {
		t.Fatal(err)
	}
	if err = r.state.ApplyConfState(raftpb.Entry{Index: meta.AppliedIndex + 1, Term: meta.AppliedTerm, Type: raftpb.EntryConfChangeV2}, raftpb.ConfState{Voters: []uint64{1, 3}}); err != nil {
		t.Fatal(err)
	}
	before := r.node.Status()
	beforeLast, _ := r.memory.LastIndex()
	message := raftpb.Message{Type: raftpb.MsgHeartbeat, From: 2, To: 1, Term: before.Term + 1}
	err = r.StepPeer(ctx, PeerContext{NodeUID: "n2", Scope: identity.Scope}, message)
	if !errors.Is(err, ErrPeerRejected) {
		t.Fatalf("owner未按最新ConfState拒绝已离组peer: %v", err)
	}
	after := r.node.Status()
	afterLast, _ := r.memory.LastIndex()
	if after.Term != before.Term || after.Commit != before.Commit || afterLast != beforeLast {
		t.Fatalf("owner拒绝前已把消息交给RawNode: status=%+v", r.node.Status())
	}
}

func TestStatusConfStateIsAnIndependentDeepClone(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	id := runnerIdentity([]uint64{1, 2, 3}, 1)
	r, err := Open(Options{DataDir: t.TempDir(), Identity: id, ManualTicks: true})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = r.Close(ctx) }()
	view := r.Status()
	view.ConfState.Voters[0] = 99
	if got := r.Status().ConfState.Voters[0]; got != 1 {
		t.Fatalf("Status返回的ConfState可修改runner内部发布视图: voters=%v", r.Status().ConfState.Voters)
	}
}

func TestStepPeerAcceptsElectionAfterAppliedBootstrapBeforeGenesis(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	id := runnerIdentity([]uint64{1, 2, 3}, 1)
	r, err := Open(Options{DataDir: t.TempDir(), Identity: id, ManualTicks: true, PeerBindings: []PeerBinding{{NodeUID: "n1", ReplicaID: 1}, {NodeUID: "n2", ReplicaID: 2}, {NodeUID: "n3", ReplicaID: 3}}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = r.Close(context.Background()) })
	state, err := r.state.Meta()
	if err != nil || state.GenesisPosition.Index != 0 || !reflect.DeepEqual(state.ConfState.Voters, id.InitialPeers) {
		t.Fatalf("夹具必须有真实已应用初始成员、尚无Genesis: %+v %v", state, err)
	}
	before := r.Status()
	if err := r.StepPeer(ctx, PeerContext{NodeUID: "n2", Scope: id.Scope}, raftpb.Message{Type: raftpb.MsgVote, From: 2, To: 1, Term: before.Term + 1, Index: state.AppliedIndex, LogTerm: state.AppliedTerm}); err != nil {
		t.Fatalf("实际成员选举必须先于Genesis通信: %v", err)
	}
	if r.Status().Term <= before.Term || !r.Status().Enabled {
		t.Fatalf("合法选举未到达实际RawNode: before=%+v after=%+v", before, r.Status())
	}
	if _, err := r.ReplicaFacts(ctx); !errors.Is(err, ErrNotReady) {
		t.Fatalf("无Genesis应未readiness，不能伪造IO故障: %v", err)
	}
}
