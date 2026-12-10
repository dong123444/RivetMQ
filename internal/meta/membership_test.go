package meta

import (
	"testing"

	"github.com/dong123444/RivetMQ/internal/queue"
)

func TestBeginReplicaReplacementCommandCloneOwnsItsPayload(t *testing.T) {
	v := newMembershipTestView(t)
	command := membershipTestCommand(v, "clone-command")
	if err := command.Validate(); err != nil {
		t.Fatalf("有效替换命令应通过静态校验: %v", err)
	}
	clone := command.Clone()
	if clone.BeginReplicaReplacement == command.BeginReplicaReplacement || clone.Admin == command.Admin {
		t.Fatal("命令 Clone 必须复制载荷及管理员上下文指针")
	}
	clone.BeginReplicaReplacement.TargetReplicaID++
	clone.Admin.Reason = "mutated"
	if command.BeginReplicaReplacement.TargetReplicaID != 44 || command.Admin.Reason == "mutated" {
		t.Fatal("修改克隆后的命令不得污染原命令")
	}
}

func TestLegacyAuditRejectsReplicaReplacementDigestFields(t *testing.T) {
	v := metaTestGenesisView(t)
	metaTestRegisterNodes(t, v)
	node, ok := v.Node("node-a")
	if !ok {
		t.Fatal("测试 Node 缺失")
	}
	command := Command{
		Kind: CmdRegisterNode, ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID,
		Admin: metaTestAdmin("legacy-audit-extra-replacement"), RegisterNode: &RegisterNodeInput{Node: node},
	}
	position := v.meta.AppliedPosition.Index + 1
	batch, result, err := Reduce(v, command, ApplyContext{ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Position: queue.Position{Index: position}})
	if err != nil || result.Code != CodeConflict {
		t.Fatalf("准备旧格式合法 conflict audit 失败: result=%+v err=%v", result, err)
	}
	record := validMembershipRecordForAuditTest()
	batch.AuditWrites[0].AfterReplicaReplacement = &record
	if err := batch.AuditWrites[0].Validate(); err == nil {
		t.Fatal("旧格式 RegisterNode audit 不得夹带 replacement 摘要")
	}
	if err := batch.Validate(); err == nil {
		t.Fatal("MutationBatch.Validate 必须拒绝旧 command audit 夹带 replacement 摘要")
	}
}

func TestReplicaReplacementAuditRejectsOtherTypedSummaries(t *testing.T) {
	foreignSummaries := []struct {
		name   string
		mutate func(*AuditRecord)
	}{
		{name: "BeforeNode", mutate: func(a *AuditRecord) {
			n := NodeRecord{UID: "node-a", Revision: 1, Endpoints: EndpointSet{Raft: "127.0.0.1:9101"}, Binding: CertificateBinding{SAN: "node-a", Fingerprint: [32]byte{1}}, State: NodeActive}
			a.BeforeNode = &n
		}},
		{name: "AfterNode", mutate: func(a *AuditRecord) {
			n := NodeRecord{UID: "node-a", Revision: 1, Endpoints: EndpointSet{Raft: "127.0.0.1:9101"}, Binding: CertificateBinding{SAN: "node-a", Fingerprint: [32]byte{1}}, State: NodeActive}
			a.AfterNode = &n
		}},
		{name: "BeforeQueue", mutate: func(a *AuditRecord) {
			q := QueueDefinition{UID: "queue-a", Name: "a", Revision: 7, Policy: queue.DefaultTaskPolicy(1), RF: 3, LifecycleEpoch: 4, Mode: queue.ModeActive, Partitions: []queue.PartitionUID{"part-a"}}
			a.BeforeQueue = &q
		}},
		{name: "AfterQueue", mutate: func(a *AuditRecord) {
			q := QueueDefinition{UID: "queue-a", Name: "a", Revision: 7, Policy: queue.DefaultTaskPolicy(1), RF: 3, LifecycleEpoch: 4, Mode: queue.ModeActive, Partitions: []queue.PartitionUID{"part-a"}}
			a.AfterQueue = &q
		}},
		{name: "BeforeSecurity", mutate: func(a *AuditRecord) { v := SecurityState{Epoch: 1, Digest: [32]byte{1}}; a.BeforeSecurity = &v }},
		{name: "AfterSecurity", mutate: func(a *AuditRecord) { v := SecurityState{Epoch: 1, Digest: [32]byte{1}}; a.AfterSecurity = &v }},
		{name: "BeforeCreation", mutate: func(a *AuditRecord) { a.BeforeCreation = &CreationRecord{} }},
		{name: "AfterReadiness", mutate: func(a *AuditRecord) { a.AfterReadiness = &ReplicaReadiness{} }},
		{name: "AfterCredential", mutate: func(a *AuditRecord) { a.AfterCredential = &CredentialRecord{} }},
		{name: "AfterService", mutate: func(a *AuditRecord) { a.AfterService = &ServiceInstanceRecord{} }},
		{name: "AfterEnforcement", mutate: func(a *AuditRecord) { a.AfterEnforcement = &EnforcementRecord{} }},
		{name: "AfterPolicyRollout", mutate: func(a *AuditRecord) { a.AfterPolicyRollout = &PolicyRolloutRecord{} }},
	}
	for _, mode := range []struct {
		name string
		code ResultCode
	}{
		{name: "success", code: CodeApplied},
		{name: "business reject", code: CodeInvalidState},
		{name: "action conflict", code: CodeConflict},
	} {
		for _, foreign := range foreignSummaries {
			t.Run(mode.name+"/"+foreign.name, func(t *testing.T) {
				audit := validReplicaReplacementAuditForTest(mode.code)
				if err := audit.Validate(); err != nil {
					t.Fatalf("基准 replacement audit 应合法: %v", err)
				}
				foreign.mutate(&audit)
				if err := audit.Validate(); err == nil {
					t.Fatalf("replacement audit %s 不得夹带 %s", mode.name, foreign.name)
				}
			})
		}
	}
}

func validReplicaReplacementAuditForTest(code ResultCode) AuditRecord {
	record := validMembershipRecordForAuditTest()
	admin := *metaTestAdmin(string(record.ActionID))
	position := record.CommitPosition
	audit := AuditRecord{
		Sequence: 1, Position: position, Context: admin, Kind: CmdBeginReplicaReplacement,
		Fingerprint: [32]byte{2},
		Result:      Result{Code: code, ActionID: record.ActionID, AuditSequence: 1, AppliedPosition: position, QueueUID: record.QueueUID, Revision: record.QueueRevision},
	}
	switch code {
	case CodeApplied:
		audit.AfterReplicaReplacement = &record
	case CodeConflict:
		audit.ActionConflict = &ActionConflictSummary{ActionID: record.ActionID, OriginalFingerprint: [32]byte{1}, AttemptedFingerprint: audit.Fingerprint}
	default:
		audit.Outcome = &V3OutcomeSummary{Kind: CmdBeginReplicaReplacement, Target: string(record.QueueUID), Code: code}
	}
	return audit
}

func validMembershipRecordForAuditTest() ReplicaReplacementRecord {
	record := ReplicaReplacementRecord{
		ActionID: "audit-record", AttemptID: AttemptID{1}, Revision: 1, CommitPosition: queue.Position{Index: 21},
		ClusterUID: "cluster-a", MetaGroupUID: "meta-group-a", QueueUID: "queue-a", PartitionUID: "part-a", OwnerGroupUID: "owner-a",
		QueueRevision: 7, LifecycleEpoch: 4, SourcePlacementEpoch: 9, TargetPlacementEpoch: 10,
		OldNodeUID: "node-a", OldReplicaID: 11, TargetNodeUID: "node-d", TargetReplicaID: 44, TargetNodeRevision: 1,
		TargetEndpoints: EndpointSet{Raft: "127.0.0.1:9104"},
		TargetBinding:   CertificateBinding{SAN: "node-d", Fingerprint: [32]byte{4}},
		SourceReplicas:  []ReplicaPlacement{{NodeUID: "node-a", ReplicaID: 11}, {NodeUID: "node-b", ReplicaID: 22}, {NodeUID: "node-c", ReplicaID: 33}},
		TargetReplicas:  []ReplicaPlacement{{NodeUID: "node-b", ReplicaID: 22}, {NodeUID: "node-c", ReplicaID: 33}, {NodeUID: "node-d", ReplicaID: 44}},
		Status:          ReplicaReplacementPlanned,
	}
	record.TargetBindingDigest = replicaReplacementBindingDigest(record.TargetNodeUID, record.TargetNodeRevision, record.TargetEndpoints, record.TargetBinding)
	record.PlanDigest = replicaReplacementPlanDigest(record)
	return record
}

func TestReplicaReplacementRecordValidateAndCloneOwnReplicaSets(t *testing.T) {
	v := newMembershipTestView(t)
	command := membershipTestCommand(v, "record-clone")
	batch, _, err := Reduce(v, command, membershipTestContext(v, v.meta.AppliedPosition.Index+1))
	if err != nil {
		t.Fatalf("构造真实 PLANNED 记录失败: %v", err)
	}
	if len(batch.ReplicaReplacementWrites) != 1 {
		t.Fatalf("预期一条 replacement 记录，得到 %d", len(batch.ReplicaReplacementWrites))
	}
	record := batch.ReplicaReplacementWrites[0]
	if err := record.Validate(); err != nil {
		t.Fatalf("Reducer 生成的完整记录应通过独立记录校验: %v", err)
	}
	clone := record.Clone()
	if &clone.SourceReplicas[0] == &record.SourceReplicas[0] || &clone.TargetReplicas[0] == &record.TargetReplicas[0] {
		t.Fatal("记录 Clone 必须分别深复制两组副本集合")
	}
	clone.SourceReplicas[0].ReplicaID++
	clone.TargetReplicas[0].NodeUID = "mutated"
	if record.SourceReplicas[0].ReplicaID != 11 || record.TargetReplicas[0].NodeUID != "node-b" {
		t.Fatal("修改记录克隆不得污染原记录")
	}

	badBinding := record.Clone()
	badBinding.TargetBindingDigest[0] ^= 0xff
	if err := badBinding.Validate(); err == nil {
		t.Fatal("目标节点绑定摘要不匹配时记录必须无效")
	}
	badPlan := record.Clone()
	badPlan.PlanDigest[0] ^= 0xff
	if err := badPlan.Validate(); err == nil {
		t.Fatal("计划摘要不匹配时记录必须无效")
	}
	badOrder := record.Clone()
	badOrder.TargetReplicas[0], badOrder.TargetReplicas[1] = badOrder.TargetReplicas[1], badOrder.TargetReplicas[0]
	if err := badOrder.Validate(); err == nil {
		t.Fatal("非规范 ReplicaID 顺序必须无效")
	}
}
