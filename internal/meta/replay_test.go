package meta

import (
	"reflect"
	"testing"

	"github.com/dong123444/RivetMQ/internal/queue"
)

type metaSemanticState struct {
	meta     StateMeta
	nodes    map[NodeUID]NodeRecord
	queues   map[queue.QueueUID]QueueDefinition
	parts    map[queue.PartitionUID]PartitionDefinition
	names    map[string]queue.QueueUID
	used     map[UsedID]bool
	owners   map[queue.OwnerGroupUID]queue.PartitionUID
	replicas map[uint64]queue.PartitionUID
	actions  map[ActionID]ActionReceipt
	audits   map[uint64]AuditRecord
}

func metaSemanticSnapshot(v *metaTestView) metaSemanticState {
	s := metaSemanticState{meta: v.meta, nodes: map[NodeUID]NodeRecord{}, queues: map[queue.QueueUID]QueueDefinition{}, parts: map[queue.PartitionUID]PartitionDefinition{}, names: map[string]queue.QueueUID{}, used: map[UsedID]bool{}, owners: map[queue.OwnerGroupUID]queue.PartitionUID{}, replicas: map[uint64]queue.PartitionUID{}, actions: map[ActionID]ActionReceipt{}, audits: map[uint64]AuditRecord{}}
	for k, x := range v.nodes {
		s.nodes[k] = x.Clone()
	}
	for k, x := range v.queues {
		s.queues[k] = x.Clone()
	}
	for k, x := range v.parts {
		s.parts[k] = x.Clone()
	}
	for k, x := range v.names {
		s.names[k] = x
	}
	for k := range v.used {
		s.used[k] = true
	}
	for k, x := range v.owners {
		s.owners[k] = x
	}
	for k, x := range v.replicas {
		s.replicas[k] = x
	}
	for k, x := range v.actions {
		s.actions[k] = x
	}
	for k, x := range v.audits {
		s.audits[k] = x.Clone()
	}
	return s
}

func TestMetaReplayGenesisNodesQueuePoliciesAndOldActions(t *testing.T) {
	build := func(t *testing.T) (*metaTestView, []Result) {
		v := metaTestGenesisView(t)
		metaTestRegisterNodes(t, v)
		q := metaTestQueue("queue-replay", "replay", []queue.PartitionUID{"part-a", "part-b"})
		create := metaTestCreate(v, "create-replay", q, metaTestPartitions(q, 500, []NodeUID{"node-a", "node-b", "node-c"}))
		createResult := metaTestReduceApply(t, v, create)
		created, ok := v.Queue(q.UID)
		if !ok || created.Mode != queue.ModeCreating || len(created.Partitions) != 2 || created.Policy.PolicyVersion != 1 {
			t.Fatalf("初始 Queue 期望计划不完整: %+v", created)
		}
		for _, pid := range created.Partitions {
			p, ok := v.Partition(pid)
			if !ok || p.State != PartitionCreating || len(p.Replicas) != 3 {
				t.Fatalf("初始分区必须是完整 RF3 CREATING 计划: %+v", p)
			}
		}
		v2 := created.Policy
		v2.PolicyVersion = 2
		v2.MaxDeliveryAttempts++
		policy2 := Command{Kind: CmdUpdateQueuePolicy, ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Admin: metaTestAdmin("policy-v2"), UpdateQueuePolicy: &UpdateQueuePolicyInput{QueueUID: q.UID, ExpectedRevision: 1, Policy: v2}}
		policy2Result := metaTestReduceApply(t, v, policy2)
		oldCreateReplay := metaTestReduceApply(t, v, create)
		if oldCreateReplay.Code != CodeAlreadyApplied || oldCreateReplay.Revision != createResult.Revision || oldCreateReplay.AppliedPosition != createResult.AppliedPosition || oldCreateReplay.AuditSequence != createResult.AuditSequence {
			t.Fatalf("旧 Create action 没返回首次结果: first=%+v replay=%+v", createResult, oldCreateReplay)
		}
		v3 := v2
		v3.PolicyVersion = 3
		v3.MaxDeliveryAttempts++
		policy3 := Command{Kind: CmdUpdateQueuePolicy, ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Admin: metaTestAdmin("policy-v3"), UpdateQueuePolicy: &UpdateQueuePolicyInput{QueueUID: q.UID, ExpectedRevision: 2, Policy: v3}}
		policy3Result := metaTestReduceApply(t, v, policy3)
		oldPolicyReplay := metaTestReduceApply(t, v, policy2)
		if oldPolicyReplay.Code != CodeAlreadyApplied || oldPolicyReplay.Revision != policy2Result.Revision || oldPolicyReplay.AppliedPosition != policy2Result.AppliedPosition || oldPolicyReplay.AuditSequence != policy2Result.AuditSequence {
			t.Fatalf("旧 policy action 没返回首次结果: first=%+v replay=%+v", policy2Result, oldPolicyReplay)
		}
		final, _ := v.Queue(q.UID)
		if final.Revision != 3 || final.Policy != v3 || final.LifecycleEpoch != 1 || final.RF != 3 || !reflect.DeepEqual(final.Partitions, q.Partitions) {
			t.Fatalf("policy 序列改变了冻结身份或版本: %+v", final)
		}
		if v.meta.AuditSequence != 6 {
			t.Fatalf("首次管理结果应有六条审计，重复旧 action 不增加序号: %d", v.meta.AuditSequence)
		}
		if len(v.audits) != 6 || len(v.actions) != 6 {
			t.Fatalf("审计/回执数应是三个登记、Create 与两个 policy: %d/%d", len(v.audits), len(v.actions))
		}
		return v, []Result{createResult, policy2Result, policy3Result, oldCreateReplay, oldPolicyReplay}
	}

	left, results := build(t)
	right, _ := build(t)
	if !reflect.DeepEqual(metaSemanticSnapshot(left), metaSemanticSnapshot(right)) {
		t.Fatal("相同提交序列在独立初始视图重放后状态不同")
	}
	if results[3].Code != CodeAlreadyApplied || results[4].Code != CodeAlreadyApplied {
		t.Fatalf("历史 action 重放码不正确: %+v", results)
	}
}

func TestMetaReplayRejectedCreateLeavesNoPartialQueueOrIdentity(t *testing.T) {
	v := metaTestGenesisView(t)
	metaTestNodes(t, v)
	q := metaTestQueue("queue-unknown", "unknown-node", []queue.PartitionUID{"part-unknown"})
	parts := metaTestPartitions(q, 700, []NodeUID{"node-a", "missing-node", "node-c"})
	cmd := metaTestCreate(v, "unknown-node-create", q, parts)
	beforeQueues, beforeParts, beforeNames, beforeUsed := len(v.queues), len(v.parts), len(v.names), len(v.used)
	ctx := metaTestContext(v, v.meta.AppliedPosition.Index+1)
	b, result, err := Reduce(v, cmd, ctx)
	if err != nil {
		t.Fatalf("未知节点应是可审计的业务拒绝: %v", err)
	}
	if result.Code != CodeNotFound || len(b.QueueWrites)+len(b.PartitionWrites)+len(b.NameWrites) != 0 {
		t.Fatalf("未知节点拒绝产生部分 Queue 写入: result=%+v batch=%+v", result, b)
	}
	if err := v.apply(b); err != nil {
		t.Fatalf("应用拒绝回执: %v", err)
	}
	if len(v.queues) != beforeQueues || len(v.parts) != beforeParts || len(v.names) != beforeNames || len(v.used) != beforeUsed {
		t.Fatal("业务拒绝留下了队列、分区、名称或永久身份")
	}
}

func TestMetaReplayReturnedCommandBatchAndViewAreDeeplyIndependent(t *testing.T) {
	v := metaTestGenesisView(t)
	metaTestNodes(t, v)
	q := metaTestQueue("queue-alias", "alias", []queue.PartitionUID{"part-alias"})
	parts := metaTestPartitions(q, 800, []NodeUID{"node-a", "node-b", "node-c"})
	cmd := metaTestCreate(v, "alias-create", q, parts)
	viewBefore := metaSemanticSnapshot(v)
	b, _, err := Reduce(v, cmd, metaTestContext(v, v.meta.AppliedPosition.Index+1))
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if !reflect.DeepEqual(viewBefore, metaSemanticSnapshot(v)) {
		t.Fatal("Reduce 修改了输入视图")
	}
	if b.QueueWrites[0].Partitions[0] != q.Partitions[0] || b.PartitionWrites[0].Replicas[0] != parts[0].Replicas[0] {
		t.Fatalf("batch 没包含完整计划: %+v", b)
	}
	if err := v.apply(b); err != nil {
		t.Fatalf("应用候选: %v", err)
	}
	// 修改调用方命令、源切片和已返回候选，不应反向污染视图。
	cmd.CreateQueue.Definition.Partitions[0] = "command-mutated"
	cmd.CreateQueue.Partitions[0].Replicas[0].NodeUID = "command-mutated"
	q.Partitions[0] = "source-mutated"
	parts[0].Replicas[0].NodeUID = "source-mutated"
	b.QueueWrites[0].Partitions[0] = "batch-mutated"
	b.PartitionWrites[0].Replicas[0].NodeUID = "batch-mutated"
	got, _ := v.Queue("queue-alias")
	part, _ := v.Partition("part-alias")
	if got.Partitions[0] != "part-alias" || part.Replicas[0].NodeUID != "node-a" {
		t.Fatalf("命令/输入/输出别名污染应用视图: q=%+v p=%+v", got, part)
	}
}
