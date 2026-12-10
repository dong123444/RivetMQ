package meta

import (
	"crypto/ed25519"
	"errors"
	"fmt"
	"testing"

	"github.com/dong123444/RivetMQ/internal/queue"
)

func enrolledTestView(t *testing.T) *metaTestView {
	t.Helper()
	v, attrs := catalogTestView(t)
	if got := metaTestReduceApply(t, v, catalogTestCommand(v, "catalog-for-enrollment-test", attrs)); got.Code != CodeApplied {
		t.Fatalf("启用测试目录失败: %s", got.Code)
	}
	return v
}

func TestEnrollmentServiceGateCompatibilityAndReplay(t *testing.T) {
	v := newSecurityReplayView(t)
	metaTestNodes(t, v.metaTestView)
	for uid, node := range v.nodes {
		node.State = NodeActive
		v.nodes[uid] = node
	}
	v.voterNodes = []NodeUID{"node-a", "node-b"}
	attrs := []NodeAttributes{
		{NodeUID: "node-a", NodeRevision: 1, Roles: NodeRoleController | NodeRoleData},
		{NodeUID: "node-b", NodeRevision: 1, Roles: NodeRoleController},
		{NodeUID: "node-c", NodeRevision: 1, Roles: NodeRoleData},
	}
	if got := metaTestReduceApply(t, v.metaTestView, catalogTestCommand(v.metaTestView, "catalog-service-gate", attrs)); got.Code != CodeApplied {
		t.Fatal(got.Code)
	}
	makeCommand := func(action ActionID, uid NodeUID, boot byte) Command {
		priv := ed25519.NewKeyFromSeed([]byte("0123456789abcdef0123456789abcdef"))
		var key [32]byte
		copy(key[:], priv.Public().(ed25519.PublicKey))
		in := RegisterServiceInput{Instance: ServiceInstanceID{NodeUID: uid, ServiceEpoch: 1, BootID: [16]byte{boot}}, PublicKey: key, ProofNonce: [16]byte{boot}}
		in.Claim = metaTestServiceClaim(v.meta.ClusterUID, v.meta.MetaGroupUID, in.Instance, key, ActionID("claim-"+string(uid)), 2)
		metaTestInstallServiceClaim(v.metaTestView, in.Claim)
		in.ProofSignature = ed25519.Sign(priv, ServiceRegistrationSigningBytes(v.meta.ClusterUID, in))
		return Command{Kind: CmdRegisterService, ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Admin: metaTestAdmin(string(action)), RegisterService: &in}
	}
	apply := func(command Command, want ResultCode) Result {
		t.Helper()
		ctx := metaTestContext(v.metaTestView, v.meta.AppliedPosition.Index+1)
		batch, result, err := Reduce(v, command, ctx)
		if err != nil || result.Code != want {
			t.Fatalf("RegisterService %s: result=%+v err=%v", want, result, err)
		}
		if result.Code != CodeApplied && len(batch.ServiceWrites) != 0 {
			t.Fatal("service 拒绝不得写 ServiceInstance")
		}
		if err := v.applySecurity(batch); err != nil {
			t.Fatalf("apply service batch: %v", err)
		}
		return result
	}
	legacyController := makeCommand("service-before-enrollment", "node-b", 1)
	apply(legacyController, CodeApplied)
	if got := metaTestReduceApply(t, v.metaTestView, enrollmentTestCommand(v.metaTestView, "service-gate-enrollment", "node-d")); got.Code != CodeApplied {
		t.Fatal(got.Code)
	}
	ctx := metaTestContext(v.metaTestView, v.meta.AppliedPosition.Index+1)
	batch, replayed, err := Reduce(v, legacyController.Clone(), ctx)
	if err != nil || replayed.Code != CodeAlreadyApplied {
		t.Fatalf("旧 ActionID 应先于新门禁重放: result=%+v err=%v", replayed, err)
	}
	if err := v.applySecurity(batch); err != nil {
		t.Fatal(err)
	}
	apply(makeCommand("service-joining-denied", "node-d", 2), CodeInvalidState)
	apply(makeCommand("service-controller-after-enrollment", "node-b", 3), CodeApplied)
	apply(makeCommand("service-data-after-enrollment", "node-c", 4), CodeApplied)
}

func TestEnrollmentReplacementGateAppliesWithCatalogAndReplays(t *testing.T) {
	v := newMembershipTestView(t)
	nodeE := NodeRecord{UID: "node-e", Revision: 1, Endpoints: EndpointSet{Raft: "127.0.0.1:9110"}, Binding: CertificateBinding{SAN: "node-e", Fingerprint: [32]byte{10}}, State: NodeActive}
	v.nodes[nodeE.UID] = nodeE
	v.used[UsedID{Kind: IDNode, Value: string(nodeE.UID)}] = struct{}{}
	// 为测试保留一个可替换的三副本分区，并让 node-b 成为不在该分区的 controller-only 目标。
	partition := v.parts["part-a"]
	partition.Replicas = []ReplicaPlacement{{NodeUID: "node-a", ReplicaID: 11}, {NodeUID: "node-c", ReplicaID: 33}, {NodeUID: "node-d", ReplicaID: 34}}
	v.parts[partition.UID] = partition
	delete(v.used, UsedID{Kind: IDReplica, Value: "22"})
	v.used[UsedID{Kind: IDReplica, Value: "34"}] = struct{}{}
	if err := v.rebuildReverseIndexes(); err != nil {
		t.Fatal(err)
	}
	v.voterNodes = []NodeUID{"node-a", "node-b"}
	attrs := []NodeAttributes{
		{NodeUID: "node-a", NodeRevision: 1, Roles: NodeRoleController | NodeRoleData},
		{NodeUID: "node-b", NodeRevision: 1, Roles: NodeRoleController},
		{NodeUID: "node-c", NodeRevision: 1, Roles: NodeRoleData},
		{NodeUID: "node-d", NodeRevision: 1, Roles: NodeRoleData},
		{NodeUID: "node-e", NodeRevision: 1, Roles: NodeRoleData},
	}
	if got := metaTestReduceApply(t, v.metaTestView, catalogTestCommand(v.metaTestView, "catalog-replacement-gate", attrs)); got.Code != CodeApplied {
		t.Fatal(got.Code)
	}
	command := membershipTestCommand(v, "replacement-controller-before-enrollment")
	command.BeginReplicaReplacement.OldNodeUID = "node-a"
	command.BeginReplicaReplacement.TargetNodeUID = "node-b"
	command.BeginReplicaReplacement.TargetReplicaID = 44
	firstBatch, first, err := Reduce(v, command, membershipTestContext(v, v.meta.AppliedPosition.Index+1))
	if err != nil || first.Code != CodeInvalidState || len(firstBatch.ReplicaReplacementWrites) != 0 {
		t.Fatalf("目录存在时 controller-only target 必须无副作用拒绝: result=%+v err=%v", first, err)
	}
	v.applyMembership(t, firstBatch)
	enroll := enrollmentTestCommand(v.metaTestView, "replacement-gate-enrollment", "node-f")
	enrollBatch, _, err := Reduce(v.metaTestView, enroll, metaTestContext(v.metaTestView, v.meta.AppliedPosition.Index+1))
	if err != nil {
		t.Fatal(err)
	}
	// membershipTestView owns additional permanent replacement indexes, so publish the validated Meta enrollment batch directly without its unrelated test-only whole-view validator.
	v.metaTestView.meta = *enrollBatch.MetaWrite
	for _, x := range enrollBatch.NodeWrites {
		v.nodes[x.UID] = x
	}
	for _, x := range enrollBatch.UsedIDWrites {
		v.used[x] = struct{}{}
	}
	for _, x := range enrollBatch.CatalogAttributeWrites {
		v.catalogAttributes[x.NodeUID] = x
	}
	for _, x := range enrollBatch.EnrollmentIntentWrites {
		v.enrollmentIntents[x.OperationID] = x
	}
	for _, x := range enrollBatch.EnrollmentExecutionWrites {
		v.enrollmentExecutions[x.OperationID] = x
	}
	for _, x := range enrollBatch.EnrollmentNodeIndexWrites {
		v.enrollmentNodeIndexes[x.NodeUID] = x.OperationID
	}
	for _, x := range enrollBatch.AuditWrites {
		v.audits[x.Sequence] = x
	}
	for _, x := range enrollBatch.ActionWrites {
		v.actions[x.ActionID] = x
	}
	if enrollBatch.CatalogStateWrite != nil {
		x := *enrollBatch.CatalogStateWrite
		v.catalogState = &x
	}
	ctx := membershipTestContext(v, v.meta.AppliedPosition.Index+1)
	replayBatch, replayed, err := Reduce(v, command.Clone(), ctx)
	if err != nil || replayed.Code != CodeInvalidState || replayed.Revision != first.Revision || replayed.AppliedPosition != first.AppliedPosition {
		t.Fatalf("既有拒绝结果重放未保留首次回执: result=%+v first=%+v err=%v", replayed, first, err)
	}
	v.applyMembership(t, replayBatch)
	denied := membershipTestCommand(v, "replacement-controller-denied")
	denied.BeginReplicaReplacement.TargetNodeUID = "node-b"
	denied.BeginReplicaReplacement.TargetReplicaID = 45
	batch, result, err := Reduce(v, denied, membershipTestContext(v, v.meta.AppliedPosition.Index+1))
	if err != nil || result.Code != CodeInvalidState || len(batch.ReplicaReplacementWrites) != 0 || len(batch.UsedIDWrites) != 0 {
		t.Fatalf("目录存在时 controller-only target 必须无副作用拒绝: result=%+v batch=%+v err=%v", result, batch, err)
	}
	deniedJoin := membershipTestCommand(v, "replacement-joining-denied")
	deniedJoin.BeginReplicaReplacement.TargetNodeUID = "node-f"
	deniedJoin.BeginReplicaReplacement.TargetReplicaID = 46
	batch, result, err = Reduce(v, deniedJoin, membershipTestContext(v, v.meta.AppliedPosition.Index+1))
	if err != nil || result.Code != CodeInvalidState || len(batch.ReplicaReplacementWrites) != 0 || len(batch.UsedIDWrites) != 0 {
		t.Fatalf("目录存在时 JOINING target 必须无副作用拒绝: result=%+v err=%v", result, err)
	}
	eligibleView := newMembershipTestView(t)
	eligibleView.nodes["node-e"] = nodeE
	eligibleView.used[UsedID{Kind: IDNode, Value: "node-e"}] = struct{}{}
	eligibleView.parts["part-a"] = partition
	delete(eligibleView.used, UsedID{Kind: IDReplica, Value: "22"})
	eligibleView.used[UsedID{Kind: IDReplica, Value: "34"}] = struct{}{}
	if err := eligibleView.rebuildReverseIndexes(); err != nil {
		t.Fatal(err)
	}
	eligibleView.voterNodes = []NodeUID{"node-a", "node-b"}
	if got := metaTestReduceApply(t, eligibleView.metaTestView, catalogTestCommand(eligibleView.metaTestView, "catalog-eligible-target", attrs)); got.Code != CodeApplied {
		t.Fatal(got.Code)
	}
	if got := metaTestReduceApply(t, eligibleView.metaTestView, enrollmentTestCommand(eligibleView.metaTestView, "enroll-eligible-target", "node-f")); got.Code != CodeApplied {
		t.Fatal(got.Code)
	}
	eligible := membershipTestCommand(eligibleView, "replacement-data-eligible")
	eligible.BeginReplicaReplacement.TargetNodeUID = "node-e"
	eligible.BeginReplicaReplacement.TargetReplicaID = 47
	batch, result, err = Reduce(eligibleView, eligible, membershipTestContext(eligibleView, eligibleView.meta.AppliedPosition.Index+1))
	if err != nil || result.Code != CodeApplied || len(batch.ReplicaReplacementWrites) != 1 {
		t.Fatalf("v6 后 ACTIVE/data 目标应正常受理: result=%+v err=%v", result, err)
	}
}

func TestEnrollmentCrossKindActionIDConflict(t *testing.T) {
	t.Run("旧 action 先占用 ID", func(t *testing.T) {
		v := enrolledTestView(t)
		old := Command{Kind: CmdUpdateNodeEndpoints, ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Admin: metaTestAdmin("cross-kind-a"), UpdateNodeEndpoints: &UpdateNodeEndpointsInput{NodeUID: "node-a", ExpectedRevision: 1, Endpoints: EndpointSet{Raft: "127.0.0.1:9991"}, Binding: v.nodes["node-a"].Binding}}
		if got := metaTestReduceApply(t, v, old); got.Code != CodeApplied {
			t.Fatalf("目录后的端点更新应按有效revision应用，得到 %s", got.Code)
		}
		firstReceipt := v.actions[old.Admin.ActionID]
		if got := metaTestReduceApply(t, v, old.Clone()); got.Code != CodeAlreadyApplied {
			t.Fatalf("端点更新原Action重放未保留首次结果，得到 %s", got.Code)
		}
		newCommand := enrollmentTestCommand(v, old.Admin.ActionID, "node-z")
		if got := metaTestReduceApply(t, v, newCommand); got.Code != CodeConflict {
			t.Fatalf("跨 kind ActionID 应为 CONFLICT，得到 %s", got.Code)
		}
		if v.actions[old.Admin.ActionID] != firstReceipt {
			t.Fatal("跨 kind 冲突覆盖了旧首次回执")
		}
	})
	t.Run("登记 action 先占用 ID", func(t *testing.T) {
		v := enrolledTestView(t)
		newCommand := enrollmentTestCommand(v, "cross-kind-b", "node-z")
		if got := metaTestReduceApply(t, v, newCommand); got.Code != CodeApplied {
			t.Fatalf("登记失败: %s", got.Code)
		}
		firstReceipt := v.actions[newCommand.Admin.ActionID]
		old := Command{Kind: CmdUpdateNodeEndpoints, ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Admin: metaTestAdmin("cross-kind-b"), UpdateNodeEndpoints: &UpdateNodeEndpointsInput{NodeUID: "node-a", ExpectedRevision: 1, Endpoints: EndpointSet{Raft: "127.0.0.1:9992"}, Binding: v.nodes["node-a"].Binding}}
		if got := metaTestReduceApply(t, v, old); got.Code != CodeConflict {
			t.Fatalf("反向跨 kind ActionID 应为 CONFLICT，得到 %s", got.Code)
		}
		if v.actions[newCommand.Admin.ActionID] != firstReceipt {
			t.Fatal("旧命令冲突覆盖了登记首次回执")
		}
	})
}

func TestEnrollmentDistinctUIDsAndExclusiveUIDIndex(t *testing.T) {
	for _, order := range [][]NodeUID{{"node-d", "node-e"}, {"node-e", "node-d"}} {
		t.Run(string(order[0])+"-first", func(t *testing.T) {
			v := enrolledTestView(t)
			for i, uid := range order {
				if got := metaTestReduceApply(t, v, enrollmentTestCommand(v, ActionID("enroll-"+string(uid)), uid)); got.Code != CodeApplied {
					t.Fatalf("不同 UID 的第 %d 次登记应成功，得到 %s", i+1, got.Code)
				}
			}
			if len(v.enrollmentIntents) != 2 || len(v.enrollmentNodeIndexes) != 2 {
				t.Fatal("两个 UID 的登记对象没有完整建立")
			}
		})
	}
	for _, order := range [][]NodeUID{{"node-d", "node-e"}, {"node-e", "node-d"}} {
		v := enrolledTestView(t)
		uid := order[0]
		if got := metaTestReduceApply(t, v, enrollmentTestCommand(v, "same-first", uid)); got.Code != CodeApplied {
			t.Fatal(got.Code)
		}
		if got := metaTestReduceApply(t, v, enrollmentTestCommand(v, "same-second", uid)); got.Code != CodeConflict {
			t.Fatalf("同一 UID 后续登记必须冲突: %s", got.Code)
		}
	}
}

func TestEnrollmentFailsClosedOnOrphansAndMissingVoter(t *testing.T) {
	for _, mutate := range []struct {
		name  string
		apply func(*metaTestView)
	}{
		{"orphan execution", func(v *metaTestView) {
			v.enrollmentExecutions["orphan"] = EnrollmentExecution{OperationID: "orphan", Revision: 1, Phase: EnrollmentPhaseEnrolled, CommitPosition: v.meta.AppliedPosition}
		}},
		{"missing voter", func(v *metaTestView) { v.voterNodes = []NodeUID{"missing-voter"} }},
	} {
		t.Run(mutate.name, func(t *testing.T) {
			v := enrolledTestView(t)
			mutate.apply(v)
			_, _, err := Reduce(v, enrollmentTestCommand(v, "fail-closed-probe", "node-new"), metaTestContext(v, v.meta.AppliedPosition.Index+1))
			if !errors.Is(err, ErrInvalidView) {
				t.Fatalf("损坏登记/目录视图必须失败关闭，得到 %v", err)
			}
		})
	}
}

func TestEnrollmentRejectedBeforeCatalogKeepsFirstReceipt(t *testing.T) {
	v, attrs := catalogTestView(t)
	command := enrollmentTestCommand(v, "enroll-before-catalog", "node-before-catalog")
	if got := metaTestReduceApply(t, v, command); got.Code != CodeInvalidState {
		t.Fatalf("未启用目录时登记必须拒绝，得到 %s", got.Code)
	}
	if _, ok := v.Node(command.EnrollDataNode.NodeUID); ok || len(v.enrollmentIntents) != 0 || len(v.enrollmentExecutions) != 0 || len(v.enrollmentNodeIndexes) != 0 || v.IDUsed(UsedID{Kind: IDNode, Value: string(command.EnrollDataNode.NodeUID)}) {
		t.Fatal("目录未启用的拒绝留下登记对象或永久 UID")
	}
	if got := metaTestReduceApply(t, v, catalogTestCommand(v, "catalog-after-rejected-enrollment", attrs)); got.Code != CodeApplied {
		t.Fatal(got.Code)
	}
	if got := metaTestReduceApply(t, v, command.Clone()); got.Code != CodeInvalidState {
		t.Fatalf("原拒绝 action 重放必须保留首次结果，得到 %s", got.Code)
	}
	if len(v.enrollmentIntents) != 0 || len(v.enrollmentNodeIndexes) != 0 {
		t.Fatal("首次拒绝 action 后续不能隐式登记")
	}
}

func TestEnrollmentNodeLimitIsAuditedWithoutPartialWrites(t *testing.T) {
	v := enrolledTestView(t)
	for i := 0; i < 61; i++ {
		uid := NodeUID(fmt.Sprintf("node-added-%02d", i))
		command := enrollmentTestCommand(v, ActionID("enroll-limit-"+string(uid)), uid)
		if got := metaTestReduceApply(t, v, command); got.Code != CodeApplied {
			t.Fatalf("第 %d 个新节点登记失败: %s", i+1, got.Code)
		}
	}
	stateBefore, _ := v.CatalogState()
	command := enrollmentTestCommand(v, "enroll-over-limit", "node-over-limit")
	result := metaTestReduceApply(t, v, command)
	stateAfter, _ := v.CatalogState()
	if result.Code != CodeInvalidState || stateAfter != stateBefore {
		t.Fatalf("64 节点上限必须审计拒绝且不推进目录: result=%+v before=%+v after=%+v", result, stateBefore, stateAfter)
	}
	if _, found := v.Node("node-over-limit"); found || v.IDUsed(UsedID{Kind: IDNode, Value: "node-over-limit"}) || len(v.enrollmentIntents) != 61 || len(v.enrollmentExecutions) != 61 || len(v.enrollmentNodeIndexes) != 61 {
		t.Fatal("超限拒绝写入了部分登记状态")
	}
}

func TestEnrollmentOperationProjection(t *testing.T) {
	v := enrolledTestView(t)
	command := enrollmentTestCommand(v, "operation-enrollment", "node-op")
	result := metaTestReduceApply(t, v, command)
	receipt := v.actions[command.Admin.ActionID]
	audit := v.audits[result.AuditSequence]
	intent := v.enrollmentIntents[command.Admin.ActionID]
	execution := v.enrollmentExecutions[command.Admin.ActionID]
	operation, err := ProjectEnrollmentOperation(v.meta.ClusterUID, v.meta.MetaGroupUID, receipt, audit, &intent, &execution)
	if err != nil {
		t.Fatal(err)
	}
	if operation.Source != OperationSourceControlOperation || operation.Execution == nil || operation.Execution.Phase != EnrollmentPhaseEnrolled || operation.Execution.Completed {
		t.Fatalf("登记操作投影错误: %+v", operation)
	}
	command = enrollmentTestCommand(v, "operation-rejected", "node-op")
	result = metaTestReduceApply(t, v, command)
	receipt, audit = v.actions[command.Admin.ActionID], v.audits[result.AuditSequence]
	operation, err = ProjectEnrollmentOperation(v.meta.ClusterUID, v.meta.MetaGroupUID, receipt, audit, nil, nil)
	if err != nil || operation.Execution != nil || operation.FirstResult.Code != CodeConflict {
		t.Fatalf("拒绝登记不得伪造 execution: op=%+v err=%v", operation, err)
	}
}

func TestEnrollmentQueuePlacementRequiresEligibleCatalogNodes(t *testing.T) {
	makeQueue := func(v *metaTestView, action ActionID, target NodeUID) Command {
		definition := QueueDefinition{UID: queue.QueueUID("queue-" + string(action)), Name: string(action), Revision: 1, Policy: queue.DefaultTaskPolicy(1), RF: 1, DevelopmentSingleNode: true, LifecycleEpoch: 1, Mode: queue.ModeCreating, Partitions: []queue.PartitionUID{queue.PartitionUID("part-" + string(action))}}
		part := PartitionDefinition{UID: definition.Partitions[0], QueueUID: definition.UID, OwnerGroupUID: queue.OwnerGroupUID("owner-" + string(action)), PlacementEpoch: 1, State: PartitionCreating, Replicas: []ReplicaPlacement{{NodeUID: target, ReplicaID: uint64(len(v.parts) + 100)}}}
		return metaTestCreate(v, action, definition, []PartitionDefinition{part})
	}
	v, attrs := catalogTestView(t)
	if got := metaTestReduceApply(t, v, catalogTestCommand(v, "catalog-queue-boundary", attrs)); got.Code != CodeApplied {
		t.Fatal(got.Code)
	}
	if got := metaTestReduceApply(t, v, makeQueue(v, "controller-only-before-enrollment", "node-b")); got.Code != CodeInvalidState {
		t.Fatalf("v5 後、首個 v6 前 controller-only placement 必須保留舊語義，得到 %s", got.Code)
	}
	if got := metaTestReduceApply(t, v, enrollmentTestCommand(v, "queue-boundary-enrollment", "node-d")); got.Code != CodeApplied {
		t.Fatal(got.Code)
	}
	for _, target := range []NodeUID{"node-b", "node-d"} {
		command := makeQueue(v, ActionID("after-enrollment-"+string(target)), target)
		beforeQueues, beforeParts := len(v.queues), len(v.parts)
		if got := metaTestReduceApply(t, v, command); got.Code != CodeInvalidState {
			t.Fatalf("目录存在时目标 %s 应为 INVALID_STATE，得到 %s", target, got.Code)
		}
		if len(v.queues) != beforeQueues || len(v.parts) != beforeParts {
			t.Fatalf("拒绝目标 %s 仍写入队列/分区", target)
		}
	}
}
