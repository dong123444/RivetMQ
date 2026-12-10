package meta

import (
	"fmt"
	"reflect"
	"testing"

	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/queue"
	"go.etcd.io/raft/v3/raftpb"
)

func TestCreationCommandFingerprintsUseSeparateVersionedDomain(t *testing.T) {
	command := Command{
		Kind: CmdBeginQueueCreation, ClusterUID: "cluster", MetaGroupUID: "meta", Admin: &AdminContext{ActionID: "begin", Principal: "operator", Reason: "test"},
		BeginQueueCreation: &BeginQueueCreationInput{QueueUID: "q", ExpectedRevision: 1, AttemptID: AttemptID{1}, PlanDigest: [32]byte{2}},
	}
	if err := command.Validate(); err != nil {
		t.Fatal(err)
	}
	v2, err := AdminFingerprint(command)
	if err != nil {
		t.Fatal(err)
	}
	policy := queue.DefaultTaskPolicy(1)
	old := Command{Kind: CmdUpdateQueuePolicy, ClusterUID: command.ClusterUID, MetaGroupUID: command.MetaGroupUID, Admin: command.Admin, UpdateQueuePolicy: &UpdateQueuePolicyInput{QueueUID: "q", ExpectedRevision: 1, Policy: policy}}
	v1, err := AdminFingerprint(old)
	if err != nil {
		t.Fatal(err)
	}
	if v1 == v2 {
		t.Fatal("readiness fingerprint 不得与旧 AdminFingerprint v1 共用摘要")
	}
}

func TestRecordReplicaReadyStaticInvalidityRemainsCommandValidation(t *testing.T) {
	command := Command{
		Kind: CmdRecordReplicaReady, ClusterUID: "cluster", MetaGroupUID: "meta", Admin: &AdminContext{ActionID: "ready", Principal: "operator", Reason: "test"},
		RecordReplicaReady: &RecordReplicaReadyInput{Receipt: ReplicaReadiness{
			AttemptID: AttemptID{1}, Scope: queueReadinessScope(), NodeUID: "node-a", ReplicaID: 11,
			PlacementEpoch: 1, BootID: [16]byte{1}, RunID: [16]byte{2}, Nonce: [16]byte{3}, RuntimeEpoch: 1,
			CommitIndex: 4, AppliedIndex: 3, PersistedIndex: 3, GenesisPosition: queue.Position{Index: 2}, AppliedTerm: 1, GenesisDigest: [32]byte{4},
			ConfState: testConfState(), Enabled: true, RebuildComplete: true,
		}},
	}
	if err := command.Validate(); err != nil {
		t.Fatalf("完整的静态回执应通过 Command.Validate: %v", err)
	}
	command.RecordReplicaReady.Receipt.Nonce = [16]byte{}
	if err := command.Validate(); err == nil {
		t.Fatal("零挑战nonce属于静态坏载荷，必须在 Reduce 前拒绝")
	}
}

func queueReadinessScope() logcodec.Scope {
	return logcodec.Scope{ClusterUID: "cluster", QueueUID: "q", PartitionUID: "p", OwnerGroupUID: "owner"}
}

func testConfState() raftpb.ConfState { return raftpb.ConfState{Voters: []uint64{11}} }

type creationReducerView struct {
	*metaTestView
	current   map[queue.QueueUID]AttemptID
	attempts  map[string]CreationRecord
	readiness map[string]ReplicaReadiness
}

func newCreationReducerView(base *metaTestView) *creationReducerView {
	return &creationReducerView{metaTestView: base, current: map[queue.QueueUID]AttemptID{}, attempts: map[string]CreationRecord{}, readiness: map[string]ReplicaReadiness{}}
}

func (v *creationReducerView) Creation(uid queue.QueueUID) (CreationRecord, bool) {
	attempt, ok := v.current[uid]
	if !ok {
		return CreationRecord{}, false
	}
	return v.CreationAttempt(uid, attempt)
}
func (v *creationReducerView) CreationAttempt(uid queue.QueueUID, attempt AttemptID) (CreationRecord, bool) {
	value, ok := v.attempts[creationKey(uid, attempt)]
	return value, ok
}
func (v *creationReducerView) Readiness(attempt AttemptID, part queue.PartitionUID, replica uint64) (ReplicaReadiness, bool) {
	value, ok := v.readiness[readinessKey(attempt, part, replica)]
	return value.Clone(), ok
}

func (v *creationReducerView) applyCreation(batch MutationBatch) error {
	if err := batch.Validate(); err != nil {
		return err
	}
	if batch.MetaWrite != nil {
		v.meta = *batch.MetaWrite
	}
	for _, node := range batch.NodeWrites {
		v.nodes[node.UID] = node.Clone()
	}
	for _, definition := range batch.QueueWrites {
		v.queues[definition.UID] = definition.Clone()
	}
	for _, partition := range batch.PartitionWrites {
		v.parts[partition.UID] = partition.Clone()
	}
	for _, id := range batch.UsedIDWrites {
		v.used[id] = struct{}{}
	}
	for _, audit := range batch.AuditWrites {
		v.audits[audit.Sequence] = audit.Clone()
	}
	for _, action := range batch.ActionWrites {
		v.actions[action.ActionID] = action
	}
	for _, creation := range batch.CreationWrites {
		v.attempts[creationKey(creation.QueueUID, creation.AttemptID)] = creation
		v.current[creation.QueueUID] = creation.AttemptID
	}
	for _, receipt := range batch.ReadinessWrites {
		v.readiness[readinessKey(receipt.AttemptID, receipt.Scope.PartitionUID, receipt.ReplicaID)] = receipt.Clone()
	}
	return nil
}

func TestCreationReducerReplayAfterNewAttemptPreservesOldReceipt(t *testing.T) {
	base := metaTestGenesisView(t)
	metaTestRegisterNodes(t, base)
	definition := QueueDefinition{UID: "q", Name: "q", Revision: 1, Policy: queue.DefaultTaskPolicy(1), RF: 1, DevelopmentSingleNode: true, LifecycleEpoch: 1, Mode: queue.ModeCreating, Partitions: []queue.PartitionUID{"p"}}
	part := PartitionDefinition{UID: "p", QueueUID: definition.UID, OwnerGroupUID: "owner", PlacementEpoch: 1, State: PartitionCreating, Replicas: []ReplicaPlacement{{NodeUID: "node-a", ReplicaID: 11}}}
	create := Command{Kind: CmdCreateQueue, ClusterUID: base.meta.ClusterUID, MetaGroupUID: base.meta.MetaGroupUID, Admin: metaTestAdmin("creation-queue"), CreateQueue: &CreateQueueInput{Definition: definition, Partitions: []PartitionDefinition{part}}}
	metaTestReduceApply(t, base, create)
	view := newCreationReducerView(base)
	plan, err := PlanDigest(definition, []PartitionDefinition{part})
	if err != nil {
		t.Fatal(err)
	}
	var firstID, secondID AttemptID
	firstID[0], firstID[15] = 1, 2
	secondID[0], secondID[15] = 3, 4
	begin := func(id string, attempt AttemptID) {
		t.Helper()
		command := Command{Kind: CmdBeginQueueCreation, ClusterUID: view.meta.ClusterUID, MetaGroupUID: view.meta.MetaGroupUID, Admin: metaTestAdmin(id), BeginQueueCreation: &BeginQueueCreationInput{QueueUID: definition.UID, ExpectedRevision: 1, AttemptID: attempt, PlanDigest: plan}}
		reduceCreationCommandForTest(t, view, command)
	}
	begin("begin-first", firstID)
	scope := logcodec.Scope{ClusterUID: string(view.meta.ClusterUID), QueueUID: definition.UID, PartitionUID: part.UID, OwnerGroupUID: part.OwnerGroupUID}
	digest, err := GenesisDigest(scope, []uint64{11})
	if err != nil {
		t.Fatal(err)
	}
	receipt := ReplicaReadiness{AttemptID: firstID, Scope: scope, NodeUID: "node-a", ReplicaID: 11, PlacementEpoch: 1, BootID: [16]byte{1}, RunID: [16]byte{2}, Nonce: [16]byte{3}, RuntimeEpoch: 1, CommitIndex: 2, AppliedIndex: 1, PersistedIndex: 1, GenesisPosition: queue.Position{Index: 1}, AppliedTerm: 1, GenesisDigest: digest, ConfState: raftpb.ConfState{Voters: []uint64{11}}, Enabled: true, RebuildComplete: true}
	record := Command{Kind: CmdRecordReplicaReady, ClusterUID: view.meta.ClusterUID, MetaGroupUID: view.meta.MetaGroupUID, Admin: metaTestAdmin("record-first"), RecordReplicaReady: &RecordReplicaReadyInput{Receipt: receipt}}
	first, err := reduceCreationCommandForTest(t, view, record)
	if err != nil || first.Code != CodeApplied {
		t.Fatalf("初次记录回执失败: result=%+v err=%v", first, err)
	}
	firstAction := view.actions[record.Admin.ActionID]
	begin("begin-second", secondID)
	replayed, err := reduceCreationCommandForTest(t, view, record)
	if err != nil || replayed.Code != CodeAlreadyApplied {
		t.Fatalf("新attempt后重放已提交的旧receipt不应故障: result=%+v err=%v", replayed, err)
	}
	if got := view.actions[record.Admin.ActionID]; got != firstAction {
		t.Fatalf("旧RECORD首次ActionReceipt被重放覆盖: got=%+v first=%+v", got, firstAction)
	}
	if current, ok := view.Creation(definition.UID); !ok || current.AttemptID != secondID || current.Number != 2 {
		t.Fatalf("新attempt current指针丢失: %+v %t", current, ok)
	}
	if stored, ok := view.Readiness(firstID, part.UID, 11); !ok || !reflect.DeepEqual(stored, receipt) {
		t.Fatalf("旧attempt回执被清理或改写: %+v %t", stored, ok)
	}
	conflicting := record.Clone()
	conflicting.RecordReplicaReady.Receipt.Nonce[0]++
	conflict, err := reduceCreationCommandForTest(t, view, conflicting)
	if err != nil || conflict.Code != CodeConflict {
		t.Fatalf("复用RECORD action的不同载荷应为冲突审计: result=%+v err=%v", conflict, err)
	}
	if got := view.actions[record.Admin.ActionID]; got != firstAction {
		t.Fatalf("action conflict覆盖了首次回执: got=%+v first=%+v", got, firstAction)
	}
}

func reduceCreationCommandForTest(t *testing.T, view *creationReducerView, command Command) (Result, error) {
	t.Helper()
	fingerprint, err := AdminFingerprint(command)
	if err != nil {
		return Result{}, err
	}
	index := view.meta.AppliedPosition.Index + 1
	batch, result, err := Reduce(view, command.Clone(), ApplyContext{ClusterUID: view.meta.ClusterUID, MetaGroupUID: view.meta.MetaGroupUID, Position: queue.Position{Index: index}})
	if err != nil {
		return Result{}, err
	}
	if batch.AuditWrites != nil && batch.AuditWrites[0].Fingerprint != fingerprint {
		return Result{}, fmt.Errorf("reducer fingerprint 不匹配")
	}
	return result, view.applyCreation(batch)
}

func TestRecordReplicaReadyRejectsConfStateDifferentFromPlacement(t *testing.T) {
	for _, voters := range [][]uint64{{12}, {11, 12, 13}} {
		t.Run(fmt.Sprint(voters), func(t *testing.T) {
			base := metaTestGenesisView(t)
			metaTestRegisterNodes(t, base)
			definition := QueueDefinition{UID: "q", Name: "q", Revision: 1, Policy: queue.DefaultTaskPolicy(1), RF: 1, DevelopmentSingleNode: true, LifecycleEpoch: 1, Mode: queue.ModeCreating, Partitions: []queue.PartitionUID{"p"}}
			part := PartitionDefinition{UID: "p", QueueUID: "q", OwnerGroupUID: "owner", PlacementEpoch: 1, State: PartitionCreating, Replicas: []ReplicaPlacement{{NodeUID: "node-a", ReplicaID: 11}}}
			metaTestReduceApply(t, base, Command{Kind: CmdCreateQueue, ClusterUID: base.meta.ClusterUID, MetaGroupUID: base.meta.MetaGroupUID, Admin: metaTestAdmin("conf-queue"), CreateQueue: &CreateQueueInput{Definition: definition, Partitions: []PartitionDefinition{part}}})
			view := newCreationReducerView(base)
			plan, err := PlanDigest(definition, []PartitionDefinition{part})
			if err != nil {
				t.Fatal(err)
			}
			attempt := AttemptID{9}
			if _, err = reduceCreationCommandForTest(t, view, Command{Kind: CmdBeginQueueCreation, ClusterUID: view.meta.ClusterUID, MetaGroupUID: view.meta.MetaGroupUID, Admin: metaTestAdmin("conf-begin"), BeginQueueCreation: &BeginQueueCreationInput{QueueUID: "q", ExpectedRevision: 1, AttemptID: attempt, PlanDigest: plan}}); err != nil {
				t.Fatal(err)
			}
			scope := queueReadinessScope()
			scope.ClusterUID = string(view.meta.ClusterUID)
			genesis, err := GenesisDigest(scope, []uint64{11})
			if err != nil {
				t.Fatal(err)
			}
			receipt := ReplicaReadiness{AttemptID: attempt, Scope: scope, NodeUID: "node-a", ReplicaID: 11, PlacementEpoch: 1, BootID: [16]byte{1}, RunID: [16]byte{2}, Nonce: [16]byte{3}, RuntimeEpoch: 1, CommitIndex: 2, AppliedIndex: 1, PersistedIndex: 1, GenesisPosition: queue.Position{Index: 1}, AppliedTerm: 1, GenesisDigest: genesis, ConfState: raftpb.ConfState{Voters: voters}, Enabled: true, RebuildComplete: true}
			command := Command{Kind: CmdRecordReplicaReady, ClusterUID: view.meta.ClusterUID, MetaGroupUID: view.meta.MetaGroupUID, Admin: metaTestAdmin("conf-ready"), RecordReplicaReady: &RecordReplicaReadyInput{Receipt: receipt}}
			if err = command.Validate(); err != nil {
				t.Fatalf("夹具必须是静态合法载荷: %v", err)
			}
			result, err := reduceCreationCommandForTest(t, view, command)
			if err != nil || result.Code != CodeInvalidState {
				t.Fatalf("与placement不同的实际成员必须审计拒绝: result=%+v err=%v", result, err)
			}
			if _, found := view.Readiness(attempt, "p", 11); found {
				t.Fatal("拒绝的实际成员回执被持久化")
			}
			if action, found := view.Action(command.Admin.ActionID); !found || action.FirstResult.Code != CodeInvalidState {
				t.Fatalf("缺少首次拒绝审计: %+v %v", action, found)
			}
			// 拒绝不毒化Meta；同一attempt的完整成员随后可以被保存。
			command.Admin = metaTestAdmin("conf-ready-valid")
			command.RecordReplicaReady.Receipt.ConfState.Voters = []uint64{11}
			result, err = reduceCreationCommandForTest(t, view, command)
			if err != nil || result.Code != CodeApplied {
				t.Fatalf("完整成员未能随后保存: %+v %v", result, err)
			}
		})
	}
}
