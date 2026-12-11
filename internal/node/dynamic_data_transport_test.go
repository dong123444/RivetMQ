package node

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/partition"
	"github.com/dong123444/RivetMQ/internal/queue"
)

// 使用一个固定Meta节点和两个在线登记DATA节点，避免固定peer清单掩盖动态通信缺口。
func TestDynamicDataRF3ReplicatesFailsOverAndReopensWAL(t *testing.T) {
	network := newProcessNetwork(t, 3)
	nodes := make([]*Runtime, 3)
	for i := range nodes {
		nodes[i] = openDataRuntimeFixture(t, dataRuntimeOptions(t, network, i, 1))
	}
	ctx, cancel := context.WithTimeout(context.Background(), 55*time.Second)
	defer cancel()
	a := nodes[0]
	for !a.MetaStatus().Ready {
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(20 * time.Millisecond):
		}
	}
	activateServiceControllerForTest(t, ctx, a, a)
	waitServiceOwnedForTest(t, ctx, a)
	for i := 1; i < len(nodes); i++ {
		peer := network.peers[i]
		proposal, err := a.meta.Load().Propose(ctx, meta.Command{Kind: meta.CmdEnrollDataNode, ClusterUID: a.options.ClusterUID, MetaGroupUID: a.options.MetaGroupUID, Admin: &meta.AdminContext{ActionID: meta.ActionID(fmt.Sprintf("dynamic-enroll-%d", i)), Principal: "test", Reason: "RF3动态成员"}, EnrollDataNode: &meta.EnrollDataNodeInput{NodeUID: nodes[i].options.NodeUID, Endpoints: meta.EndpointSet{Raft: peer.Endpoint}, Binding: meta.CertificateBinding{SAN: peer.SAN, Fingerprint: peer.Fingerprint}, FaultDomain: peer.FaultDomain}})
		if err != nil {
			t.Fatal(err)
		}
		if out := waitMetaOutcome(t, ctx, proposal.Done); out.Err != nil || out.Result.Code != meta.CodeApplied {
			t.Fatal(out)
		}
		receipt, err := nodes[i].localInitReceipt(ctx, randomNonce())
		if err != nil {
			t.Fatal(err)
		}
		if result, err := a.ActivateDataNode(ctx, meta.AdminContext{ActionID: meta.ActionID(fmt.Sprintf("dynamic-activate-%d", i)), Principal: "test", Reason: "真实反向挑战"}, receipt); err != nil || result.Code != meta.CodeApplied {
			t.Fatal(result, err)
		}
		waitServiceOwnedForTest(t, ctx, nodes[i])
		if err := nodes[i].registerService(ctx); err != nil {
			t.Fatal(err)
		}
		nodes[i].serviceDataPausedForTest.Store(false)
	}
	if err := a.registerService(ctx); err != nil {
		t.Fatal(err)
	}
	definition := meta.QueueDefinition{UID: "dynamic-rf3-q", Name: "dynamic-rf3-q", Revision: 1, Policy: queue.DefaultTaskPolicy(1), RF: 3, LifecycleEpoch: 1, Mode: queue.ModeCreating, Partitions: []queue.PartitionUID{"dynamic-rf3-p"}}
	part := meta.PartitionDefinition{UID: definition.Partitions[0], QueueUID: definition.UID, OwnerGroupUID: "dynamic-rf3-g", PlacementEpoch: 1, State: meta.PartitionCreating}
	for i, r := range nodes {
		part.Replicas = append(part.Replicas, meta.ReplicaPlacement{NodeUID: r.options.NodeUID, ReplicaID: uint64(11 + i)})
	}
	proposal, err := a.ProposeMeta(ctx, meta.Command{Kind: meta.CmdCreateQueue, ClusterUID: a.options.ClusterUID, MetaGroupUID: a.options.MetaGroupUID, Admin: &meta.AdminContext{ActionID: "dynamic-create", Principal: "test", Reason: "真实动态RF3复制"}, CreateQueue: &meta.CreateQueueInput{Definition: definition, Partitions: []meta.PartitionDefinition{part}}})
	if err != nil {
		t.Fatal(err)
	}
	if out := waitMetaOutcome(t, ctx, proposal.Done); out.Err != nil || out.Result.Code != meta.CodeApplied {
		t.Fatal(out)
	}
	waitFacts := func(indices []int, floor uint64) []partition.ReplicaFacts {
		t.Helper()
		deadline := time.Now().Add(12 * time.Second)
		for time.Now().Before(deadline) && ctx.Err() == nil {
			facts := make([]partition.ReplicaFacts, len(indices))
			ready := true
			for j, i := range indices {
				g := nodes[i].groupForQueuePart(definition.UID, part.UID)
				if g == nil {
					ready = false
					break
				}
				readCtx, stop := context.WithTimeout(ctx, 300*time.Millisecond)
				f, err := g.runner.ReplicaFacts(readCtx)
				stop()
				if err != nil || f.AppliedIndex < floor || f.PersistedIndex < f.AppliedIndex || len(f.ConfState.Voters) != 3 || f.GenesisPosition.Index == 0 {
					ready = false
					break
				}
				facts[j] = f
			}
			if ready {
				return facts
			}
			time.Sleep(25 * time.Millisecond)
		}
		for _, i := range indices {
			if g := nodes[i].groupForQueuePart(definition.UID, part.UID); g != nil {
				t.Logf("node%d: %+v", i, g.runner.Status())
			}
		}
		t.Fatal("动态RF3没有形成完整实际复制事实", ctx.Err())
		return nil
	}
	facts := waitFacts([]int{0, 1, 2}, 1)
	activeDeadline := time.Now().Add(8 * time.Second)
	active := false
	for time.Now().Before(activeDeadline) {
		proof, err := a.ReadMeta(ctx, metastore.Query{Kind: metastore.QueryQueueTopology, QueueUID: definition.UID})
		if err != nil {
			t.Fatal(err)
		}
		if proof.Value.Topology != nil && proof.Value.Topology.Definition.Mode == queue.ModeActive {
			if len(proof.Value.Topology.Receipts) != 3 {
				t.Fatal("ACTIVE没有三个实际成员readiness")
			}
			active = true
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if !active {
		t.Fatal("动态RF3仅有Raft，创建readiness链路未贯通到ACTIVE")
	}
	for _, f := range facts {
		if f.GenesisDigest != facts[0].GenesisDigest || f.GenesisPosition != facts[0].GenesisPosition {
			t.Fatal("三份WAL的Genesis不一致")
		}
	}
	leader := -1
	var term, index uint64
	for i, r := range nodes {
		s := r.groupForQueuePart(definition.UID, part.UID).runner.Status()
		if s.Leader {
			leader, term, index = i, s.Term, s.Commit
		}
	}
	if leader < 0 {
		t.Fatal("没有实际DATA leader")
	}
	followerIndex := (leader + 1) % len(nodes)
	follower := nodes[followerIndex]
	followerGroup := follower.groupForQueuePart(definition.UID, part.UID)
	followerStatus := followerGroup.runner.Status()
	if !followerStatus.Enabled || followerStatus.Leader || followerStatus.Applied == 0 || followerStatus.Applied != followerStatus.Commit || followerStatus.PersistedIndex < followerStatus.Applied {
		t.Fatalf("未取得已追平的实际DATA跟随副本：%+v", followerStatus)
	}
	follower.runSnapshotMaintenancePass(1)
	follower.snapshotMaintainMu.Lock()
	observed, tracked := follower.snapshotLastTick[followerGroup.plan.scope]
	follower.snapshotMaintainMu.Unlock()
	if !tracked || observed.applied < followerStatus.Applied {
		t.Fatalf("周期维护未观察已追平的跟随副本：tracked=%v applied=%d", tracked, observed.applied)
	}
	manifest, err := follower.CreateSnapshot(ctx, followerGroup.plan.scope)
	if err != nil || manifest.Index < followerStatus.Applied {
		t.Fatalf("跟随副本无法发布并压缩本地快照：index=%d error=%v", manifest.Index, err)
	}
	if got := followerGroup.runner.Status(); got.SnapshotIndex != manifest.Index || got.Term != followerStatus.Term || got.Leader {
		t.Fatalf("本地快照变更了跟随副本的角色或任期：%+v", got)
	}
	followerOptions := follower.options
	if err := follower.Close(ctx); err != nil {
		t.Fatal("关闭已压缩跟随副本失败", err)
	}
	nodes[followerIndex] = openDataRuntimeFixture(t, followerOptions)
	waitServiceOwnedForTest(t, ctx, nodes[followerIndex])
	nodes[followerIndex].serviceDataPausedForTest.Store(false)
	waitFacts([]int{followerIndex}, manifest.Index)
	if got := nodes[followerIndex].groupForQueuePart(definition.UID, part.UID).runner.Status(); got.SnapshotIndex != manifest.Index {
		t.Fatalf("跟随副本未从自己的持久快照恢复：%+v", got)
	}
	old := nodes[leader]
	options := old.options
	if err := old.Close(ctx); err != nil {
		t.Fatal("关闭实际leader失败", err)
	}
	remaining := []int{}
	for i := range nodes {
		if i != leader {
			remaining = append(remaining, i)
		}
	}
	deadline := time.Now().Add(10 * time.Second)
	var after uint64
	for time.Now().Before(deadline) {
		for _, i := range remaining {
			s := nodes[i].groupForQueuePart(definition.UID, part.UID).runner.Status()
			if s.Leader && s.Term > term && s.Commit > index {
				after = s.Commit
			}
		}
		if after > index {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if after <= index {
		t.Fatal("移除leader后两个实际成员未继续提交新任期日志")
	}
	waitFacts(remaining, after)
	nodes[leader] = openDataRuntimeFixture(t, options)
	waitServiceOwnedForTest(t, ctx, nodes[leader])
	nodes[leader].serviceDataPausedForTest.Store(false)
	restored := waitFacts([]int{0, 1, 2}, after)
	if restored[leader].RunID == facts[leader].RunID || nodes[leader].bootID == old.bootID {
		t.Fatal("重开没有更换真实运行身份")
	}
	for _, r := range nodes {
		if r != nodes[0] && r.meta.Load() != nil {
			t.Fatal("动态数据节点意外变成Meta voter")
		}
		if r.dataAuthorityInstalled.Load() {
			t.Fatal("Raft成员身份冒充消息DATA资格")
		}
	}
}
