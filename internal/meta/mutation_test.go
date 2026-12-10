package meta

import (
	"testing"

	"github.com/dong123444/RivetMQ/internal/queue"
)

func metaTestValidBatch() MutationBatch {
	cmd := metaBTestCreateCommand()
	definition := cmd.CreateQueue.Definition
	definition.Partitions = append([]queue.PartitionUID(nil), definition.Partitions...)
	parts := make([]PartitionDefinition, len(cmd.CreateQueue.Partitions))
	for i, part := range cmd.CreateQueue.Partitions {
		parts[i] = part
		parts[i].Replicas = append([]ReplicaPlacement(nil), part.Replicas...)
	}
	ctx := *cmd.Admin
	position := queue.Position{Index: 2}
	result := Result{Code: CodeApplied, ActionID: ctx.ActionID, AuditSequence: 1, AppliedPosition: position, QueueUID: definition.UID, Revision: 1}
	fingerprint := [32]byte{1}
	afterQueue := definition
	afterQueue.Partitions = append([]queue.PartitionUID(nil), definition.Partitions...)
	audit := AuditRecord{Sequence: 1, Position: position, Context: ctx, Kind: CmdCreateQueue, Fingerprint: fingerprint, AfterQueue: &afterQueue, Result: result}
	receipt := ActionReceipt{ActionID: ctx.ActionID, Fingerprint: fingerprint, AuditSequence: 1, FirstResult: result}
	return MutationBatch{
		MetaWrite:   &StateMeta{FormatVersion: 1, ClusterUID: "cluster-a", MetaGroupUID: "meta-a", GenesisPosition: queue.Position{Index: 1}, AppliedPosition: position, AuditSequence: 1},
		QueueWrites: []QueueDefinition{definition}, PartitionWrites: parts,
		NameWrites: []NameMapping{{Name: definition.Name, QueueUID: definition.UID}},
		UsedIDWrites: []UsedID{{Kind: IDQueue, Value: string(definition.UID)}, {Kind: IDOwnerGroup, Value: "owner-a"}, {Kind: IDOwnerGroup, Value: "owner-b"},
			{Kind: IDPartition, Value: "part-a"}, {Kind: IDPartition, Value: "part-b"},
			{Kind: IDReplica, Value: "1"}, {Kind: IDReplica, Value: "2"}, {Kind: IDReplica, Value: "3"}, {Kind: IDReplica, Value: "4"}, {Kind: IDReplica, Value: "5"}, {Kind: IDReplica, Value: "6"}},
		AuditWrites: []AuditRecord{audit}, ActionWrites: []ActionReceipt{receipt},
	}
}

func TestMetaMutationEmptyChecksAllFields(t *testing.T) {
	if !(MutationBatch{}).Empty() {
		t.Fatal("零 mutation 应为空")
	}
	batch := MutationBatch{MetaWrite: &StateMeta{}}
	if batch.Empty() {
		t.Fatal("MetaWrite 应使 mutation 非空")
	}
	checks := []func(*MutationBatch){
		func(b *MutationBatch) { b.NodeWrites = []NodeRecord{{}} },
		func(b *MutationBatch) { b.QueueWrites = []QueueDefinition{{}} },
		func(b *MutationBatch) { b.PartitionWrites = []PartitionDefinition{{}} },
		func(b *MutationBatch) { b.NameWrites = []NameMapping{{}} },
		func(b *MutationBatch) { b.UsedIDWrites = []UsedID{{}} },
		func(b *MutationBatch) { b.AuditWrites = []AuditRecord{{}} },
		func(b *MutationBatch) { b.ActionWrites = []ActionReceipt{{}} },
	}
	for i, check := range checks {
		b := MutationBatch{}
		check(&b)
		if b.Empty() {
			t.Fatalf("字段 %d 应使 mutation 非空", i)
		}
	}
}

func TestMetaMutationValidBatchStructure(t *testing.T) {
	if err := metaTestValidBatch().Validate(); err != nil {
		t.Fatalf("独立构造的完整候选 batch 被拒绝: %v", err)
	}
}

func TestMetaMutationRejectsEmptyAndMissingMeta(t *testing.T) {
	if err := (MutationBatch{}).Validate(); err == nil {
		t.Fatal("空 batch 未被拒绝")
	}
	b := metaTestValidBatch()
	b.MetaWrite = nil
	if err := b.Validate(); err == nil {
		t.Fatal("缺 MetaWrite 的候选 batch 未被拒绝")
	}
	b = metaTestValidBatch()
	b.MetaWrite = &StateMeta{}
	if err := b.Validate(); err == nil {
		t.Fatal("零值 MetaWrite 不能作为已初始化 mutation 提交")
	}
}

func TestMetaMutationRejectsDuplicateKeys(t *testing.T) {
	cases := []struct {
		name string
		edit func(*MutationBatch)
	}{
		{"重复Queue", func(b *MutationBatch) {
			q := b.QueueWrites[0]
			q.Partitions = append([]queue.PartitionUID(nil), q.Partitions...)
			b.QueueWrites = append(b.QueueWrites, q)
		}},
		{"重复Partition", func(b *MutationBatch) {
			p := b.PartitionWrites[0]
			p.Replicas = append([]ReplicaPlacement(nil), p.Replicas...)
			b.PartitionWrites = append(b.PartitionWrites, p)
		}},
		{"重复Name", func(b *MutationBatch) { b.NameWrites = append(b.NameWrites, b.NameWrites[0]) }},
		{"重复UsedID", func(b *MutationBatch) { b.UsedIDWrites = append(b.UsedIDWrites, b.UsedIDWrites[0]) }},
		{"重复Audit", func(b *MutationBatch) { b.AuditWrites = append(b.AuditWrites, b.AuditWrites[0]) }},
		{"重复Action", func(b *MutationBatch) { b.ActionWrites = append(b.ActionWrites, b.ActionWrites[0]) }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			b := metaTestValidBatch()
			tc.edit(&b)
			if err := b.Validate(); err == nil {
				t.Fatal("重复 key 未被拒绝")
			}
		})
	}
}

func TestMetaMutationRejectsBrokenReferencesAndReceipts(t *testing.T) {
	cases := []struct {
		name string
		edit func(*MutationBatch)
	}{
		{"Name未指向本批Queue", func(b *MutationBatch) { b.NameWrites[0].QueueUID = "queue-missing" }},
		{"Partition归属错配", func(b *MutationBatch) { b.PartitionWrites[0].QueueUID = "queue-missing" }},
		{"未知ResultCode", func(b *MutationBatch) { b.AuditWrites[0].Result.Code = "UNKNOWN" }},
		{"审计Action不一致", func(b *MutationBatch) { b.AuditWrites[0].Result.ActionID = "action-other" }},
		{"结果目标身份缺失", func(b *MutationBatch) { b.AuditWrites[0].Result.QueueUID = "" }},
		{"审计摘要与回执不一致", func(b *MutationBatch) { b.AuditWrites[0].Fingerprint[0] = 2 }},
		{"成功Create缺少AfterQueue", func(b *MutationBatch) { b.AuditWrites[0].AfterQueue = nil }},
		{"审计序号不一致", func(b *MutationBatch) { b.AuditWrites[0].Result.AuditSequence = 2 }},
		{"回执Action不一致", func(b *MutationBatch) { b.ActionWrites[0].FirstResult.ActionID = "action-other" }},
		{"回执序号不一致", func(b *MutationBatch) { b.ActionWrites[0].AuditSequence = 2 }},
		{"回执结果与审计不一致", func(b *MutationBatch) { b.ActionWrites[0].FirstResult.Revision = 9 }},
		{"审计位置与结果不一致", func(b *MutationBatch) { b.AuditWrites[0].Position = queue.Position{Index: 3} }},
		{"非法Meta", func(b *MutationBatch) { b.MetaWrite.FormatVersion = 2 }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			b := metaTestValidBatch()
			tc.edit(&b)
			if err := b.Validate(); err == nil {
				t.Fatal("结构不一致的候选 batch 未被拒绝")
			}
		})
	}
}

func TestMetaMutationCloneDeepCopiesAllSlices(t *testing.T) {
	b := metaTestValidBatch()
	cloned := b.Clone()
	if cloned.MetaWrite == nil || len(cloned.QueueWrites) == 0 || len(cloned.QueueWrites[0].Partitions) == 0 || len(cloned.PartitionWrites) == 0 || len(cloned.PartitionWrites[0].Replicas) == 0 || len(cloned.NameWrites) == 0 || len(cloned.UsedIDWrites) == 0 || len(cloned.AuditWrites) == 0 || len(cloned.ActionWrites) == 0 {
		t.Fatal("Clone 未保留完整 mutation")
	}
	cloned.MetaWrite.ClusterUID = "changed"
	cloned.QueueWrites[0].Partitions[0] = "changed"
	cloned.PartitionWrites[0].Replicas[0].NodeUID = "changed"
	cloned.NameWrites[0].Name = "changed"
	cloned.UsedIDWrites[0].Value = "changed"
	cloned.AuditWrites[0].Context.Reason = "changed"
	cloned.ActionWrites[0].FirstResult.QueueUID = "changed"
	if b.MetaWrite.ClusterUID != "cluster-a" || b.QueueWrites[0].Partitions[0] != "part-a" || b.PartitionWrites[0].Replicas[0].NodeUID != "node-a" || b.NameWrites[0].Name != "orders" || b.UsedIDWrites[0].Value == "changed" || b.AuditWrites[0].Context.Reason != "初始配置" || b.ActionWrites[0].FirstResult.QueueUID != "queue-a" {
		t.Fatal("MutationBatch.Clone 修改污染了原 batch")
	}
}

func TestMetaMutationAuditRecordCloneDeepCopiesSummaries(t *testing.T) {
	afterQueue := metaBTestCreateCommand().CreateQueue.Definition
	afterQueue.Partitions = append([]queue.PartitionUID(nil), afterQueue.Partitions...)
	a := AuditRecord{AfterQueue: &afterQueue}
	cloned := a.Clone()
	if cloned.AfterQueue == nil || len(cloned.AfterQueue.Partitions) == 0 {
		t.Fatal("审计 Clone 丢失 AfterQueue")
	}
	cloned.AfterQueue.Partitions[0] = "changed"
	if afterQueue.Partitions[0] != "part-a" {
		t.Fatal("审计 Clone 的队列摘要与原记录共享分区 slice")
	}
}

func TestMetaMutationAuditSnapshotRules(t *testing.T) {
	admin := *metaBTestAdmin()
	position := queue.Position{Index: 3}
	nodeBefore := NodeRecord{UID: "node-a", Revision: 1, Endpoints: EndpointSet{Raft: "127.0.0.1:9001"}, Binding: CertificateBinding{SAN: "node-a", Fingerprint: [32]byte{1}}, State: NodeJoining}
	queueBefore := metaBTestCreateCommand().CreateQueue.Definition

	t.Run("duplicate Register rejection retains equal summaries", func(t *testing.T) {
		result := Result{Code: CodeConflict, ActionID: admin.ActionID, AuditSequence: 1, AppliedPosition: position, NodeUID: nodeBefore.UID}
		audit := AuditRecord{Sequence: 1, Position: position, Context: admin, Kind: CmdRegisterNode, Result: result, BeforeNode: &nodeBefore, AfterNode: &nodeBefore}
		if err := validateAuditResult(audit); err != nil {
			t.Fatalf("重复登记的拒绝审计应允许保留相同旧新节点摘要: %v", err)
		}
		changed := nodeBefore.Clone()
		changed.Revision++
		audit.AfterNode = &changed
		if err := validateAuditResult(audit); err == nil {
			t.Fatal("重复登记拒绝审计的旧新节点摘要不同却未被拒绝")
		}
	})

	t.Run("duplicate Create rejection retains equal summaries", func(t *testing.T) {
		result := Result{Code: CodeConflict, ActionID: admin.ActionID, AuditSequence: 1, AppliedPosition: position, QueueUID: queueBefore.UID}
		audit := AuditRecord{Sequence: 1, Position: position, Context: admin, Kind: CmdCreateQueue, Result: result, BeforeQueue: &queueBefore, AfterQueue: &queueBefore}
		if err := validateAuditResult(audit); err != nil {
			t.Fatalf("重复创建的拒绝审计应允许保留相同旧新队列摘要: %v", err)
		}
		changed := queueBefore.Clone()
		changed.Revision++
		audit.AfterQueue = &changed
		if err := validateAuditResult(audit); err == nil {
			t.Fatal("重复创建拒绝审计的旧新队列摘要不同却未被拒绝")
		}
	})

	t.Run("successful endpoint update requires both summaries", func(t *testing.T) {
		after := nodeBefore.Clone()
		after.Revision = 2
		after.Endpoints.Raft = "127.0.0.1:9002"
		result := Result{Code: CodeApplied, ActionID: admin.ActionID, AuditSequence: 1, AppliedPosition: position, NodeUID: nodeBefore.UID, Revision: after.Revision}
		audit := AuditRecord{Sequence: 1, Position: position, Context: admin, Kind: CmdUpdateNodeEndpoints, Result: result, AfterNode: &after}
		if err := validateAuditResult(audit); err == nil {
			t.Fatal("缺少 BeforeNode 的成功地址更新未被拒绝")
		}
		audit.BeforeNode = &nodeBefore
		if err := validateAuditResult(audit); err != nil {
			t.Fatalf("含完整前后节点摘要的成功更新被拒绝: %v", err)
		}
	})
}

func TestMetaMutationConflictAuditRetainsExistingReceipt(t *testing.T) {
	base := metaTestValidBatch()
	definition := base.QueueWrites[0]
	result := Result{Code: CodeConflict, ActionID: "action-1", AuditSequence: 2, AppliedPosition: queue.Position{Index: 2}, QueueUID: definition.UID, Revision: 1}
	audit := AuditRecord{Sequence: 2, Position: queue.Position{Index: 2}, Context: *metaBTestAdmin(), Kind: CmdCreateQueue,
		Fingerprint: [32]byte{2}, BeforeQueue: &definition, AfterQueue: &definition, Result: result}
	batch := MutationBatch{
		MetaWrite:   &StateMeta{FormatVersion: 1, ClusterUID: "cluster-a", MetaGroupUID: "meta-a", GenesisPosition: queue.Position{Index: 1}, AppliedPosition: queue.Position{Index: 2}, AuditSequence: 2},
		AuditWrites: []AuditRecord{audit},
	}
	t.Run("同action不同摘要不覆盖旧回执", func(t *testing.T) {
		if err := batch.Validate(); err != nil {
			t.Fatalf("同 action 不同 fingerprint 的冲突审计应保留原回执且不写新 ActionReceipt: %v", err)
		}
	})

	t.Run("审计位置必须等于AppliedPosition", func(t *testing.T) {
		invalid := base.Clone()
		invalid.AuditWrites[0].Position = queue.Position{Index: 1}
		invalid.AuditWrites[0].Result.AppliedPosition = queue.Position{Index: 1}
		invalid.ActionWrites[0].FirstResult.AppliedPosition = queue.Position{Index: 1}
		if err := invalid.Validate(); err == nil {
			t.Fatal("早于 MetaWrite.AppliedPosition 的新审计未被拒绝")
		}
	})
}

func TestMetaMutationAuditSnapshotsAreSelfConsistent(t *testing.T) {
	admin := *metaBTestAdmin()
	position := queue.Position{Index: 3}
	node := NodeRecord{UID: "node-a", Revision: 1, Endpoints: EndpointSet{Raft: "127.0.0.1:9001"}, Binding: CertificateBinding{SAN: "node-a", Fingerprint: [32]byte{1}}, State: NodeJoining}
	definition := metaBTestCreateCommand().CreateQueue.Definition

	t.Run("successful node result revision matches AfterNode", func(t *testing.T) {
		result := Result{Code: CodeApplied, ActionID: admin.ActionID, AuditSequence: 1, AppliedPosition: position, NodeUID: node.UID, Revision: 9}
		audit := AuditRecord{Sequence: 1, Position: position, Context: admin, Kind: CmdRegisterNode, Result: result, AfterNode: &node}
		if err := validateAuditResult(audit); err == nil {
			t.Fatal("成功节点结果 revision 与 AfterNode 不同却未被拒绝")
		}
	})

	t.Run("successful queue result revision matches AfterQueue", func(t *testing.T) {
		result := Result{Code: CodeApplied, ActionID: admin.ActionID, AuditSequence: 1, AppliedPosition: position, QueueUID: definition.UID, Revision: 9}
		audit := AuditRecord{Sequence: 1, Position: position, Context: admin, Kind: CmdCreateQueue, Result: result, AfterQueue: &definition}
		if err := validateAuditResult(audit); err == nil {
			t.Fatal("成功队列结果 revision 与 AfterQueue 不同却未被拒绝")
		}
	})

	queueAudit := func(before, after *QueueDefinition) AuditRecord {
		result := Result{Code: CodeStaleFence, ActionID: admin.ActionID, AuditSequence: 1, AppliedPosition: position, QueueUID: definition.UID}
		return AuditRecord{Sequence: 1, Position: position, Context: admin, Kind: CmdUpdateQueuePolicy, Result: result, BeforeQueue: before, AfterQueue: after}
	}
	endpointAudit := func(before, after *NodeRecord) AuditRecord {
		result := Result{Code: CodeStaleFence, ActionID: admin.ActionID, AuditSequence: 1, AppliedPosition: position, NodeUID: node.UID}
		return AuditRecord{Sequence: 1, Position: position, Context: admin, Kind: CmdUpdateNodeEndpoints, Result: result, BeforeNode: before, AfterNode: after}
	}
	assertRejected := func(t *testing.T, audit AuditRecord, label string) {
		t.Helper()
		if err := validateAuditResult(audit); err == nil {
			t.Fatalf("%s 的拒绝审计摘要结构不自洽却未被拒绝", label)
		}
	}

	t.Run("stale policy summaries must be paired and equal", func(t *testing.T) {
		changed := definition.Clone()
		changed.Revision++
		for _, tc := range []struct {
			name          string
			before, after *QueueDefinition
		}{
			{"新旧队列不同", &definition, &changed},
			{"只有旧队列", &definition, nil},
			{"只有新队列", nil, &definition},
		} {
			t.Run(tc.name, func(t *testing.T) { assertRejected(t, queueAudit(tc.before, tc.after), tc.name) })
		}
	})

	t.Run("stale endpoint summaries must be paired and equal", func(t *testing.T) {
		changed := node.Clone()
		changed.Revision++
		for _, tc := range []struct {
			name          string
			before, after *NodeRecord
		}{
			{"新旧节点不同", &node, &changed},
			{"只有旧节点", &node, nil},
			{"只有新节点", nil, &node},
		} {
			t.Run(tc.name, func(t *testing.T) { assertRejected(t, endpointAudit(tc.before, tc.after), tc.name) })
		}
	})
}

func TestMetaMutationUsedIDValidation(t *testing.T) {
	valid := []UsedID{{Kind: IDNode, Value: "node-a"}, {Kind: IDQueue, Value: "queue-a"}, {Kind: IDPartition, Value: "part-a"}, {Kind: IDOwnerGroup, Value: "owner-a"}, {Kind: IDReplica, Value: "18446744073709551615"}}
	for _, id := range valid {
		if err := id.Validate(); err != nil {
			t.Fatalf("合法永久ID被拒绝 (%+v): %v", id, err)
		}
	}
	invalid := []UsedID{{Kind: "OTHER", Value: "id"}, {Kind: IDNode, Value: " node"}, {Kind: IDReplica, Value: "0"}, {Kind: IDReplica, Value: "01"}, {Kind: IDReplica, Value: "+1"}, {Kind: IDReplica, Value: "18446744073709551616"}}
	for _, id := range invalid {
		if err := id.Validate(); err == nil {
			t.Fatalf("非法永久ID未被拒绝: %+v", id)
		}
	}
}
