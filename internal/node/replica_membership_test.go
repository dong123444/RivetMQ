package node

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/partition"
	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/raftplane"
	"go.etcd.io/raft/v3/raftpb"
)

func TestReplicaJoinRoutesAreSeparateFreshAndScoped(t *testing.T) {
	r := newRouteRegistry()
	scope := raftplane.GroupScope{Kind: "DATA", ClusterUID: "c", QueueUID: "q", PartitionUID: "p", OwnerGroupUID: "g"}
	bindings := map[uint64]string{1: "A", 2: "B", 3: "C", 4: "D"}
	peers := []raftplane.Peer{}
	for i, node := range []string{"A", "B", "C", "D"} {
		peers = append(peers, raftplane.Peer{NodeUID: node, Endpoint: "127.0.0.1:1", SAN: "127.0.0.1", Fingerprint: [32]byte{byte(i + 1)}})
	}
	fresh := true
	if err := r.publishJoining(scope, bindings, [16]byte{1}, 2, peers, func() bool { return fresh }); err != nil {
		t.Fatal(err)
	}
	if _, ok := r.resolveActual(scope); ok {
		t.Fatal("出生通信候选冒充实际成员配置")
	}
	if route, ok := r.resolve(scope); !ok || route.Bindings[4] != "D" {
		t.Fatal("新鲜候选不能形成受控响应映射")
	}
	if !r.current(scope, [16]byte{1}, 2) || r.current(scope, [16]byte{1}, 3) {
		t.Fatal("出生候选没有绑定Run/epoch")
	}
	if _, err := r.dataPeer(scope, "A"); err != nil {
		t.Fatal("同源pin缺失", err)
	}
	other := scope
	other.PartitionUID = "other"
	if _, err := r.dataPeer(other, "A"); err == nil {
		t.Fatal("出生信任扩散其他scope")
	}
	fresh = false
	if _, ok := r.resolve(scope); ok {
		t.Fatal("过期出生候选仍可发送")
	}
	if _, err := r.dataPeer(scope, "A"); err == nil {
		t.Fatal("过期出生pin仍可接收")
	}
	if _, err := r.dataHandshakePeer("A"); err == nil {
		t.Fatal("过期出生pin仍参与握手")
	}
	fresh = true
	if err := r.publish(scope, raftpb.ConfState{Voters: []uint64{1, 2, 4}}, map[uint64]string{1: "A", 2: "B", 4: "D"}, [16]byte{1}, 2, peers[0], peers[1], peers[3]); err != nil {
		t.Fatal(err)
	}
	if _, err := r.dataPeer(scope, "C"); err == nil {
		t.Fatal("实际成员发布后仍回退到旧出生C")
	}
	r.remove(scope)
	if _, ok := r.resolve(scope); ok {
		t.Fatal("关闭后重新出现出生候选")
	}
}

func exerciseRuntimeReplicaLearner(t *testing.T, ctx context.Context, nodes []*Runtime, action meta.ActionID, uid queue.QueueUID, part queue.PartitionUID) {
	t.Helper()
	joined, err := nodes[3].openReplicaJoin(ctx, action)
	if err != nil {
		t.Fatal("Runtime不能正式管理目标出生", err)
	}
	if nodes[3].groupForQueuePart(uid, part) != joined || joined.runner.Status().Commit != 0 || joined.runner.Status().Ready || nodes[3].dataAuthorityInstalled.Load() {
		t.Fatal("Runtime加入被误作正式业务服务")
	}
	// DATA-only pending group冷开时，目录必须由自身受限Meta proof纳入库存，
	// 不能依赖异步replacement worker先打开group来改变known目录集合。
	oldRunID := joined.runner.Status().RunID
	joined.joinGate.stop()
	nodes[3].routes.remove(groupRouteScope(joined.plan.scope))
	nodes[3].groupsMu.Lock()
	delete(nodes[3].groups, joined.plan.scope)
	joined.closed = true
	nodes[3].groupsMu.Unlock()
	if err := joined.runner.Close(ctx); err != nil {
		t.Fatal("关闭pending birth DATA group失败", err)
	}
	nodes[3].replacementPausedForTest.Store(true)
	if err := nodes[3].reconcileDataAssignments(ctx); err != nil {
		t.Fatal("DATA-only pending birth库存未由当前自身Meta证明恢复", err)
	}
	if nodes[3].groupForQueuePart(uid, part) != nil {
		t.Fatal("暂停替换worker时库存核验意外打开pending birth")
	}
	joined, err = nodes[3].openReplicaJoin(ctx, action)
	if err != nil || joined == nil || joined.plan.identity.ReplicaID != 34 || joined.runner.Status().RunID == oldRunID {
		t.Fatal("DATA-only pending birth冷开后未凭当前Meta来源恢复原副本身份", joined, err)
	}
	// 可控过期模拟慢追赶；旧候选必须先拒绝，只有重新取得同一原Meta来源才恢复。
	joined.joinGate.mu.Lock()
	joined.joinGate.started = time.Now().Add(-creationProofTTL)
	joined.joinGate.mu.Unlock()
	if _, ok := nodes[3].routes.resolve(groupRouteScope(joined.plan.scope)); ok {
		t.Fatal("出生证明过期后仍保留通信候选")
	}
	if err := nodes[3].reconcileDataAssignments(ctx); err != nil {
		t.Fatal("已核验的受控加入目录阻断自身分配和出生证明刷新", err)
	}
	if _, ok := nodes[3].routes.resolve(groupRouteScope(joined.plan.scope)); !ok {
		t.Fatal("相同原意图的新鲜证明未恢复受控通信候选")
	}
	var owner *Runtime
	var group *managedGroup
	for _, node := range nodes[:3] {
		candidate := node.groupForQueuePart(uid, part)
		if candidate != nil && candidate.runner.Status().Leader {
			owner = node
			group = candidate
			break
		}
	}
	if owner == nil {
		t.Fatal("真实源缺少Data leader")
	}
	for _, phase := range []queue.ReplicaMembershipPhase{queue.ReplicaMembershipPrepared, queue.ReplicaMembershipLearner, queue.ReplicaMembershipJoint, queue.ReplicaMembershipSwitched} {
		var plan queue.ReplicaMembershipPlan
		var gate partition.ReplicaMembershipGate
		if phase <= queue.ReplicaMembershipLearner {
			plan, gate, err = owner.loadReplicaMembershipPreparation(ctx, action, group)
		} else {
			plan, gate, err = owner.loadReplicaPromotionGate(ctx, action, group, phase)
		}
		if err != nil {
			t.Fatal(err)
		}
		if _, err := group.runner.ProposeReplicaMembership(ctx, plan, phase, gate); err != nil {
			t.Fatal("真实TLS成员步骤未接纳", phase, err)
		}
		for {
			complete := true
			for i, node := range nodes {
				if i == 3 && phase == queue.ReplicaMembershipPrepared || i == 2 && phase == queue.ReplicaMembershipSwitched {
					continue
				}
				g := node.groupForQueuePart(uid, part)
				if g == nil {
					complete = false
					continue
				}
				f, record, err := g.runner.ObserveReplicaMembership(ctx, plan)
				if err != nil || record.Phase != phase || !f.RebuildComplete || f.PersistedIndex < f.AppliedIndex {
					complete = false
				}
			}
			if complete {
				break
			}
			select {
			case <-ctx.Done():
				t.Fatal("真实TLS源与D未落同一成员步骤", phase, ctx.Err())
			case <-time.After(20 * time.Millisecond):
			}
		}
		if phase == queue.ReplicaMembershipLearner && (joined.runner.Status().Completed < 3 || joined.runner.Status().Ready || nodes[3].dataAuthorityInstalled.Load()) {
			t.Fatal("真实TLS加入未复制已完成消息，或错误授予DATA资格", joined.runner.Status())
		}
	}
	q, report, err := nodes[3].readReplicaCatchUp(ctx, action, joined, queue.ReplicaMembershipSwitched)
	if err != nil || meta.VerifyReplicaCatchUpReport(q, report) != nil || report.Record.Floor != q.Plan.TargetTarget {
		t.Fatal("稳定新配置缺少目标签名的持久切换事实", err)
	}
	different := q.Clone()
	different.Nonce[0] ^= 1
	different, err = nodes[3].sessionSigner.SignReplicaCatchUpRequest(different)
	if err != nil {
		t.Fatal(err)
	}
	if meta.VerifyReplicaCatchUpReport(different, report) == nil {
		t.Fatal("另一次请求重用了签名结果")
	}
	// D 持有本机私钥也不能签出一个尚未被 Meta 授予的新会话代次。
	future := q.Clone()
	future.Source.Instance.ServiceEpoch++
	future.Target = future.Source
	future, err = nodes[3].sessionSigner.SignReplicaCatchUpRequest(future)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := nodes[3].HandleReplicaCatchUp(ctx, joined.plan.joinPeer, future); !errors.Is(err, partition.ErrPeerRejected) {
		t.Fatal("未登记的未来代次被当成当前进程", err)
	}
	for name, mutate := range map[string]func(*meta.ReplicaCatchUpReport){
		"正文待重建":  func(v *meta.ReplicaCatchUpReport) { v.RebuildComplete = false },
		"持久位置不足": func(v *meta.ReplicaCatchUpReport) { v.PersistedIndex = v.Record.Switched.Index - 1 },
		"其他运行实例": func(v *meta.ReplicaCatchUpReport) { v.RunID[0] ^= 1 },
		"错误投票集合": func(v *meta.ReplicaCatchUpReport) { v.Configuration.Voters[0] = q.Plan.OldReplicaID },
	} {
		v := report.Clone()
		mutate(&v)
		if meta.VerifyReplicaCatchUpReport(q, v) == nil {
			t.Fatalf("%s仍获接受", name)
		}
	}
}

func TestReplicaMembershipPreparationGateBindsOwnerAndCurrentProof(t *testing.T) {
	scope := logcodec.Scope{ClusterUID: "c", QueueUID: "q", PartitionUID: "p", OwnerGroupUID: "g"}
	plan := queue.ReplicaMembershipPlan{OperationID: "replace", MetaPlanDigest: [32]byte{1}}
	claim := meta.ServiceClaim{ActionID: "current-claim"}
	started := time.Unix(100, 0)
	for _, name := range []string{"valid prepare", "valid learner", "joint without target proof", "switched without target proof", "contract", "scope", "run", "epoch", "term", "floor", "expired", "rollback", "claim changed", "callback error", "closed"} {
		t.Run(name, func(t *testing.T) {
			now := started.Add(time.Second)
			current := true
			g := &replicaMembershipPreparationGate{plan: plan, scope: scope, run: [16]byte{1}, epoch: 2, claim: claim, started: started, now: func() time.Time { return now }, current: func(meta.ServiceClaim) bool { return current }}
			a := partition.ReplicaMembershipAdmission{Plan: plan, Scope: scope, RunID: g.run, RuntimeEpoch: 2, Term: 3, RequiredCatchUpIndex: 10, Phase: queue.ReplicaMembershipPrepared}
			switch name {
			case "valid learner":
				a.Phase = queue.ReplicaMembershipLearner
			case "joint without target proof":
				a.Phase = queue.ReplicaMembershipJoint
			case "switched without target proof":
				a.Phase = queue.ReplicaMembershipSwitched
			case "contract":
				a.Plan.MetaPlanDigest[0]++
			case "scope":
				a.Scope.PartitionUID = "other"
			case "run":
				a.RunID[0]++
			case "epoch":
				a.RuntimeEpoch++
			case "term":
				a.Term = 0
			case "floor":
				a.RequiredCatchUpIndex = 0
			case "expired":
				now = started.Add(creationProofTTL)
			case "rollback":
				now = started.Add(-time.Second)
			case "claim changed":
				current = false
			case "closed":
				g.stop()
			}
			calls := 0
			sentinel := errors.New("fixed append rejected")
			err := g.AdmitReplicaMembership(a, func() error {
				calls++
				if name == "callback error" {
					return sentinel
				}
				return nil
			})
			if name == "valid prepare" || name == "valid learner" {
				if err != nil || calls != 1 {
					t.Fatal(err, calls)
				}
			} else if name == "callback error" {
				if !errors.Is(err, sentinel) || calls != 1 {
					t.Fatal(err, calls)
				}
			} else if err == nil || calls != 0 {
				t.Fatal("错误来源进入固定成员追加", name, err, calls)
			}
		})
	}
}

func TestReplicaMembershipPreparedPinsPublishOnlyActualMembers(t *testing.T) {
	p := &replicaMembershipRouting{bindings: []partition.PeerBinding{{NodeUID: "A", ReplicaID: 1}, {NodeUID: "B", ReplicaID: 2}, {NodeUID: "C", ReplicaID: 3}, {NodeUID: "D", ReplicaID: 4}}}
	for i, node := range []string{"A", "B", "C", "D"} {
		p.peers = append(p.peers, raftplane.Peer{NodeUID: node, Endpoint: "127.0.0.1:1", SAN: "127.0.0.1", Fingerprint: [32]byte{byte(i + 1)}})
	}
	registry := newRouteRegistry()
	scope := raftplane.GroupScope{Kind: "DATA", ClusterUID: "c", QueueUID: "q", PartitionUID: "p", OwnerGroupUID: "g"}
	for _, conf := range []raftpb.ConfState{{Voters: []uint64{1, 2, 3}}, {Voters: []uint64{1, 2, 3}, Learners: []uint64{4}}, {Voters: []uint64{1, 2, 4}, VotersOutgoing: []uint64{1, 2, 3}}, {Voters: []uint64{1, 2, 4}}} {
		bindings, peers, err := p.forConfiguration(conf)
		if err != nil {
			t.Fatal(err)
		}
		if err := registry.publish(scope, conf, bindings, [16]byte{1}, 1, peers...); err != nil {
			t.Fatal(err)
		}
		wantD := len(conf.Learners) > 0 || conf.Voters[2] == 4
		if _, err := registry.dataPeer(scope, "D"); (err == nil) != wantD {
			t.Fatal("准备pin被当作成员或实际D缺失", conf, err)
		}
		wantC := conf.Voters[2] == 3 || len(conf.VotersOutgoing) > 0
		if _, err := registry.dataPeer(scope, "C"); (err == nil) != wantC {
			t.Fatal("旧C在退出后继续拥有成员信任", conf, err)
		}
	}
	if _, _, err := p.forConfiguration(raftpb.ConfState{Voters: []uint64{1, 2, 5}}); err == nil {
		t.Fatal("缺失已批准pin的实际成员被发布")
	}
}
