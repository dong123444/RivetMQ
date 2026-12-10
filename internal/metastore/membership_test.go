package metastore

import (
	"errors"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/queue"
	bolt "go.etcd.io/bbolt"
	"go.etcd.io/raft/v3/raftpb"
)

type membershipFixture struct {
	store *StateStore
	index uint64
}

func newMembershipFixture(t *testing.T, hook Hook) membershipFixture {
	return newMembershipFixtureWithTargetBinding(t, hook, false)
}

func newMembershipFixtureWithTargetBinding(t *testing.T, hook Hook, alternateTargetBinding bool) membershipFixture {
	t.Helper()
	return membershipFixtureForIdentity(t, hook, alternateTargetBinding, testMetaIdentity(1))
}

func membershipFixtureForIdentity(t *testing.T, hook Hook, alternateTargetBinding bool, identity Identity) membershipFixture {
	t.Helper()
	store, err := OpenFreshState(filepath.Join(t.TempDir(), "membership.db"), identity, hook)
	if err != nil {
		t.Fatalf("打开真实 Meta 状态库失败: %v", err)
	}
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Errorf("关闭真实 Meta 状态库失败: %v", err)
		}
	})
	if _, err := store.ApplyCommand(1, 1, stateTestGenesis()); err != nil {
		t.Fatalf("应用 Genesis 失败: %v", err)
	}

	nodes := []meta.NodeUID{"node-a", "node-b", "node-c", "node-d", "node-e"}
	index := uint64(2)
	for i, nodeUID := range nodes {
		register := stateTestRegisterNode(meta.ActionID("membership-register-"+string(nodeUID)), nodeUID)
		if nodeUID == "node-d" && alternateTargetBinding {
			register.RegisterNode.Node.Endpoints.Raft = "node-d-alternate.example:9000"
			register.RegisterNode.Node.Binding.SAN = "node-d-alternate.example"
			register.RegisterNode.Node.Binding.Fingerprint[0]++
		}
		if result, err := store.ApplyCommand(index, 1, register); err != nil || result.Code != meta.CodeApplied {
			t.Fatalf("登记节点 %s 失败: result=%+v err=%v", nodeUID, result, err)
		}
		index++
		init := register.RegisterNode.Node
		activate := meta.Command{
			Kind: meta.CmdActivateNode, ClusterUID: "cluster", MetaGroupUID: "meta",
			Admin: &meta.AdminContext{ActionID: meta.ActionID("membership-activate-" + string(nodeUID)), Principal: "operator", Reason: "metastore membership fixture"},
			ActivateNode: &meta.ActivateNodeInput{
				NodeUID: nodeUID, ExpectedRevision: init.Revision,
				Receipt: meta.InitReceipt{
					NodeUID: nodeUID, Revision: init.Revision, Endpoints: init.Endpoints, Binding: init.Binding,
					BootID: [16]byte{byte(i + 1)}, Nonce: [16]byte{byte(i + 11)}, Capacity: 1,
				},
			},
		}
		if result, err := store.ApplyCommand(index, 1, activate); err != nil || result.Code != meta.CodeApplied {
			t.Fatalf("激活节点 %s 失败: result=%+v err=%v", nodeUID, result, err)
		}
		index++
	}

	definition := meta.QueueDefinition{
		UID: "queue-a", Name: "membership-jobs", Revision: 1,
		Policy: queue.DefaultTaskPolicy(1), RF: 3, LifecycleEpoch: 1,
		Mode: queue.ModeCreating, Partitions: []queue.PartitionUID{"partition-a", "partition-b"},
	}
	partitions := []meta.PartitionDefinition{
		{UID: "partition-a", QueueUID: definition.UID, OwnerGroupUID: "owner-a", PlacementEpoch: 1, State: meta.PartitionCreating, Replicas: []meta.ReplicaPlacement{{NodeUID: "node-a", ReplicaID: 11}, {NodeUID: "node-b", ReplicaID: 12}, {NodeUID: "node-c", ReplicaID: 13}}},
		{UID: "partition-b", QueueUID: definition.UID, OwnerGroupUID: "owner-b", PlacementEpoch: 1, State: meta.PartitionCreating, Replicas: []meta.ReplicaPlacement{{NodeUID: "node-a", ReplicaID: 21}, {NodeUID: "node-b", ReplicaID: 22}, {NodeUID: "node-c", ReplicaID: 23}}},
	}
	create := meta.Command{
		Kind: meta.CmdCreateQueue, ClusterUID: "cluster", MetaGroupUID: "meta",
		Admin:       &meta.AdminContext{ActionID: "membership-create-queue", Principal: "operator", Reason: "metastore membership fixture"},
		CreateQueue: &meta.CreateQueueInput{Definition: definition, Partitions: partitions},
	}
	if result, err := store.ApplyCommand(index, 1, create); err != nil || result.Code != meta.CodeApplied {
		t.Fatalf("创建 CREATING 队列失败: result=%+v err=%v", result, err)
	}
	index++
	planDigest, err := meta.PlanDigest(definition, partitions)
	if err != nil {
		t.Fatalf("计算 queue plan digest 失败: %v", err)
	}
	attempt := meta.AttemptID{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}
	begin := meta.Command{
		Kind: meta.CmdBeginQueueCreation, ClusterUID: "cluster", MetaGroupUID: "meta",
		Admin:              &meta.AdminContext{ActionID: "membership-begin-creation", Principal: "operator", Reason: "metastore membership fixture"},
		BeginQueueCreation: &meta.BeginQueueCreationInput{QueueUID: definition.UID, ExpectedRevision: 1, AttemptID: attempt, PlanDigest: planDigest},
	}
	if result, err := store.ApplyCommand(index, 1, begin); err != nil || result.Code != meta.CodeApplied {
		t.Fatalf("开始 Queue creation 失败: result=%+v err=%v", result, err)
	}
	index++

	var readiness []meta.ReplicaReadiness
	for partitionIndex, partition := range partitions {
		ids := make([]uint64, 0, len(partition.Replicas))
		for _, placement := range partition.Replicas {
			ids = append(ids, placement.ReplicaID)
		}
		scope := logcodec.Scope{ClusterUID: "cluster", QueueUID: definition.UID, OwnerGroupUID: partition.OwnerGroupUID, PartitionUID: partition.UID}
		genesisDigest, err := meta.GenesisDigest(scope, ids)
		if err != nil {
			t.Fatalf("计算分区 %s genesis digest 失败: %v", partition.UID, err)
		}
		for replicaIndex, placement := range partition.Replicas {
			receipt := meta.ReplicaReadiness{
				AttemptID: attempt, Scope: scope, NodeUID: placement.NodeUID, ReplicaID: placement.ReplicaID,
				PlacementEpoch: partition.PlacementEpoch,
				BootID:         [16]byte{byte(partitionIndex*3 + replicaIndex + 1)}, RunID: [16]byte{byte(partitionIndex*3 + replicaIndex + 7)}, Nonce: [16]byte{byte(partitionIndex*3 + replicaIndex + 13)},
				RuntimeEpoch: 1, CommitIndex: 4, AppliedIndex: 3, PersistedIndex: 3,
				GenesisPosition: queue.Position{Index: 2}, AppliedTerm: 1, GenesisDigest: genesisDigest,
				ConfState: raftpb.ConfState{Voters: append([]uint64(nil), ids...)}, Enabled: true, RebuildComplete: true,
			}
			readiness = append(readiness, receipt)
			command := meta.Command{
				Kind: meta.CmdRecordReplicaReady, ClusterUID: "cluster", MetaGroupUID: "meta",
				Admin:              &meta.AdminContext{ActionID: meta.ActionID("membership-ready-" + string(rune('a'+partitionIndex*3+replicaIndex))), Principal: "operator", Reason: "metastore membership fixture"},
				RecordReplicaReady: &meta.RecordReplicaReadyInput{Receipt: receipt},
			}
			if result, err := store.ApplyCommand(index, 1, command); err != nil || result.Code != meta.CodeApplied {
				t.Fatalf("记录 %s replica %d readiness 失败: result=%+v err=%v", partition.UID, placement.ReplicaID, result, err)
			}
			index++
		}
	}
	readinessDigest, err := meta.ReadinessDigest(readiness)
	if err != nil {
		t.Fatalf("计算 readiness digest 失败: %v", err)
	}
	activate := meta.Command{
		Kind: meta.CmdActivateQueueCreation, ClusterUID: "cluster", MetaGroupUID: "meta",
		Admin:                 &meta.AdminContext{ActionID: "membership-activate-queue", Principal: "operator", Reason: "metastore membership fixture"},
		ActivateQueueCreation: &meta.ActivateQueueCreationInput{QueueUID: definition.UID, AttemptID: attempt, ExpectedRevision: 1, ReceiptDigest: readinessDigest},
	}
	if result, err := store.ApplyCommand(index, 1, activate); err != nil || result.Code != meta.CodeApplied {
		t.Fatalf("激活 RF3 queue 失败: result=%+v err=%v", result, err)
	}
	_, topology, err := store.Query(Query{Kind: QueryQueueTopology, QueueUID: definition.UID})
	if err != nil || !topology.Found || topology.Topology == nil || topology.Topology.Definition.Mode != queue.ModeActive || len(topology.Topology.Partitions) != 2 {
		t.Fatalf("fixture 未构造真实 ACTIVE RF3 queue: topology=%+v err=%v", topology.Topology, err)
	}
	return membershipFixture{store: store, index: index}
}

func membershipReplacementCommand(action meta.ActionID, partition queue.PartitionUID, owner queue.OwnerGroupUID, oldIDs [2]uint64, target meta.NodeUID, targetReplica uint64) meta.Command {
	return meta.Command{
		Kind: meta.CmdBeginReplicaReplacement, ClusterUID: "cluster", MetaGroupUID: "meta",
		Admin: &meta.AdminContext{ActionID: action, Principal: "operator", Reason: "replace one replica"},
		BeginReplicaReplacement: &meta.BeginReplicaReplacementInput{
			QueueUID: "queue-a", PartitionUID: partition, OwnerGroupUID: owner,
			ExpectedQueueRevision: 2, ExpectedLifecycleEpoch: 1, ExpectedPlacementEpoch: 1,
			OldNodeUID: "node-a", OldReplicaID: oldIDs[0], TargetNodeUID: target,
			ExpectedTargetNodeRevision: 2, TargetReplicaID: targetReplica,
			AttemptID: meta.AttemptID{9, 8, 7, 6, 5, 4, 3, 2, 1, 2, 3, 4, 5, 6, 7, 8},
		},
	}
}

func TestStateStoreAppliesReplicaReplacementAtomicallyAndPreservesPlannedSnapshot(t *testing.T) {
	fixture := newMembershipFixture(t, nil)
	store := fixture.store
	command := membershipReplacementCommand("membership-replace-a", "partition-a", "owner-a", [2]uint64{11, 12}, "node-d", 14)
	applyIndex := fixture.index + 1
	result, err := store.ApplyCommand(applyIndex, 1, command)
	if err != nil || result.Code != meta.CodeApplied {
		t.Fatalf("StateStore 未原子接纳替换意图: result=%+v err=%v", result, err)
	}

	_, stored, err := store.Query(Query{Kind: QueryReplicaReplacement, ActionID: command.Admin.ActionID})
	if err != nil || !stored.Found || stored.ReplicaReplacement == nil {
		t.Fatalf("按 action 查询已接纳记录失败: record=%+v err=%v", stored.ReplicaReplacement, err)
	}
	original := stored.ReplicaReplacement.Clone()
	if original.ActionID != command.Admin.ActionID || original.CommitPosition != (queue.Position{Index: applyIndex}) || len(original.SourceReplicas) != 3 || len(original.TargetReplicas) != 3 {
		t.Fatalf("记录未保存原提交位置和 RF3 集合: %+v", original)
	}
	if reflect.DeepEqual(original.SourceReplicas, original.TargetReplicas) || original.SourcePlacementEpoch != 1 || original.TargetPlacementEpoch != 2 {
		t.Fatalf("记录未表达单副本替换计划: %+v", original)
	}
	_, partition, err := store.Query(Query{Kind: QueryPartition, PartitionUID: "partition-a"})
	if err != nil || !partition.Found || partition.Partition == nil || partition.Partition.PlacementEpoch != 1 || partition.Partition.Replicas[0].ReplicaID != 11 {
		t.Fatalf("PLANNED 意图错误改变了当前 Partition 定义: partition=%+v err=%v", partition.Partition, err)
	}
	// 节点 D 后续更新不能改变已固定记录，也不能使其查询或原 action 重放失败。
	_, target, err := store.Query(Query{Kind: QueryNode, NodeUID: "node-d"})
	if err != nil || !target.Found || target.Node == nil {
		t.Fatalf("查询替换目标节点失败: node=%+v err=%v", target.Node, err)
	}
	updatedEndpoints := target.Node.Endpoints
	updatedEndpoints.Raft = "node-d-updated.example:9000"
	updatedBinding := target.Node.Binding
	updatedBinding.SAN = "node-d-updated.example"
	updatedBinding.Fingerprint[0]++
	update := meta.Command{
		Kind: meta.CmdUpdateNodeEndpoints, ClusterUID: "cluster", MetaGroupUID: "meta",
		Admin:               &meta.AdminContext{ActionID: "membership-update-target", Principal: "operator", Reason: "update target after plan"},
		UpdateNodeEndpoints: &meta.UpdateNodeEndpointsInput{NodeUID: "node-d", ExpectedRevision: target.Node.Revision, Endpoints: updatedEndpoints, Binding: updatedBinding},
	}
	if updated, err := store.ApplyCommand(applyIndex+1, 1, update); err != nil || updated.Code != meta.CodeApplied {
		t.Fatalf("更新已选目标节点应不影响历史计划: result=%+v err=%v", updated, err)
	}
	_, queriedAgain, err := store.Query(Query{Kind: QueryReplicaReplacement, ActionID: command.Admin.ActionID})
	if err != nil || !queriedAgain.Found || queriedAgain.ReplicaReplacement == nil || !reflect.DeepEqual(original, *queriedAgain.ReplicaReplacement) {
		t.Fatalf("目标节点后续更新改变了历史计划查询: record=%+v err=%v", queriedAgain.ReplicaReplacement, err)
	}
	replay, err := store.ApplyCommand(applyIndex+2, 1, command)
	if err != nil || replay.Code != meta.CodeAlreadyApplied {
		t.Fatalf("相同 action 重放应返回首次接纳结果: result=%+v err=%v", replay, err)
	}
	_, replayedRecord, err := store.Query(Query{Kind: QueryReplicaReplacement, ActionID: command.Admin.ActionID})
	if err != nil || replayedRecord.ReplicaReplacement == nil || replayedRecord.ReplicaReplacement.CommitPosition != (queue.Position{Index: applyIndex}) {
		t.Fatalf("重放改变了 replacement 首次提交位置: record=%+v err=%v", replayedRecord.ReplicaReplacement, err)
	}
}

func TestStateStoreReplicaReplacementBeforeCommitFailureLeavesNoPartialState(t *testing.T) {
	failCommit := false
	fixture := newMembershipFixture(t, func(point Point) error {
		if point == BeforeDBCommit && failCommit {
			return errors.New("inject replacement commit failure")
		}
		return nil
	})
	store := fixture.store
	command := membershipReplacementCommand("membership-replace-fail", "partition-a", "owner-a", [2]uint64{11, 12}, "node-d", 14)
	failCommit = true
	if _, err := store.ApplyCommand(fixture.index+1, 1, command); err == nil {
		t.Fatal("BeforeDBCommit 故障未使替换意图事务失败")
	}
	failCommit = false
	current, err := store.Meta()
	if err != nil || current.AppliedIndex != fixture.index {
		t.Fatalf("失败事务推进了 applied 位置: meta=%+v err=%v", current, err)
	}
	for _, query := range []Query{
		{Kind: QueryReplicaReplacement, ActionID: command.Admin.ActionID},
		{Kind: QueryActiveReplicaReplacement, PartitionUID: "partition-a"},
		{Kind: QueryAction, ActionID: command.Admin.ActionID},
	} {
		_, value, queryErr := store.Query(query)
		if queryErr != nil || value.Found {
			t.Fatalf("失败事务留下部分 record/active/action: query=%+v value=%+v err=%v", query, value, queryErr)
		}
	}
	if err := store.db.View(func(tx *bolt.Tx) error {
		key, err := encodeUsedID(meta.UsedID{Kind: meta.IDReplica, Value: "14"})
		if err != nil {
			return err
		}
		if tx.Bucket(bucketUsedIDs).Get(key) != nil {
			return errors.New("失败事务留下 target ReplicaID 永久预留")
		}
		if tx.Bucket(bucketReplicaParts).Get(encodeReplicaID(14)) != nil {
			return errors.New("待执行 target ReplicaID 错误进入当前成员反查")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestBoltMembershipViewWithoutIdentityFailsClosed(t *testing.T) {
	fixture := newMembershipFixture(t, nil)
	if err := fixture.store.db.View(func(tx *bolt.Tx) error {
		view := newBoltReadView(tx)
		if !view.MetaReplicaIDUsed(fixture.store.identity.InitialPeers[0].ReplicaID) || view.Error() == nil {
			return errors.New("未绑定 identity 的 membership view 必须 sticky error 并 fail closed")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestPendingReplicaReplacementPagesAreOrderedClonedAndStaleAcrossAppliedIndex(t *testing.T) {
	fixture := newMembershipFixture(t, nil)
	store := fixture.store
	first := membershipReplacementCommand("membership-replace-a", "partition-a", "owner-a", [2]uint64{11, 12}, "node-d", 14)
	second := membershipReplacementCommand("membership-replace-b", "partition-b", "owner-b", [2]uint64{21, 22}, "node-e", 24)
	for i, command := range []meta.Command{first, second} {
		if result, err := store.ApplyCommand(fixture.index+1+uint64(i), 1, command); err != nil || result.Code != meta.CodeApplied {
			t.Fatalf("接纳 pending 记录失败: action=%s result=%+v err=%v", command.Admin.ActionID, result, err)
		}
	}
	query := Query{Kind: QueryPendingReplicaReplacements, Limit: 1}
	_, firstPage, err := store.Query(query)
	if err != nil || !firstPage.Found || firstPage.ReplicaReplacementPage == nil {
		t.Fatalf("读取第一页失败: page=%+v err=%v", firstPage.ReplicaReplacementPage, err)
	}
	page := firstPage.ReplicaReplacementPage
	if len(page.Records) != 1 || page.Records[0].ActionID != "membership-replace-a" || page.Next == nil {
		t.Fatalf("第一页没有按 action 排序或缺少 next: %+v", page)
	}
	cursor := *page.Next
	page.Records[0].TargetNodeUID = "caller-corruption"
	page.Next.LastActionID = "caller-corruption"
	query.ReplacementCursor = &cursor
	_, secondPage, err := store.Query(query)
	if err != nil || secondPage.ReplicaReplacementPage == nil || len(secondPage.ReplicaReplacementPage.Records) != 1 || secondPage.ReplicaReplacementPage.Records[0].ActionID != "membership-replace-b" || secondPage.ReplicaReplacementPage.Next != nil {
		t.Fatalf("后续页未由游标正确绑定并返回深复制记录: page=%+v err=%v", secondPage.ReplicaReplacementPage, err)
	}
	if err := store.Advance(fixture.index+3, 1, nil); err != nil {
		t.Fatalf("推进观察 applied 位置失败: %v", err)
	}
	_, _, err = store.Query(Query{Kind: QueryPendingReplicaReplacements, Limit: 1, ReplacementCursor: &cursor})
	if !errors.Is(err, ErrStaleWorkflowCursor) {
		t.Fatalf("跨 applied 状态的游标应保留可 errors.Is 判断的 stale 错误，got=%v", err)
	}
	current, err := store.Meta()
	if err != nil {
		t.Fatalf("读取当前 applied index 失败: %v", err)
	}
	missingCursor := ReplacementCursor{Kind: QueryPendingReplicaReplacements, AppliedIndex: current.AppliedIndex, LastActionID: "missing-action"}
	_, _, err = store.Query(Query{Kind: QueryPendingReplicaReplacements, Limit: 1, ReplacementCursor: &missingCursor})
	if !errors.Is(err, ErrStaleWorkflowCursor) {
		t.Fatalf("同一 snapshot 中不存在的 LastActionID 游标应为可判断的 stale 错误，got=%v", err)
	}
}
