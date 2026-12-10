package meta

import (
	"encoding/hex"
	"reflect"
	"testing"

	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/queue"
	"go.etcd.io/raft/v3/raftpb"
)

func TestGenesisDigestMatchesDataOwnerSemanticContract(t *testing.T) {
	scope := logcodec.Scope{ClusterUID: "cluster", QueueUID: "q", OwnerGroupUID: "o", PartitionUID: "p"}
	got, err := GenesisDigest(scope, []uint64{3, 1, 2})
	if err != nil {
		t.Fatal(err)
	}
	const want = "a71504f43f4ec17920c95f7801c36affb0c799c42efb0f39083bc40d3c6efee0"
	if hex.EncodeToString(got[:]) != want {
		t.Fatalf("Meta GenesisDigest 与 data owner 固定规范不一致: got=%x want=%s", got, want)
	}
	if _, err := GenesisDigest(scope, []uint64{1, 1}); err == nil {
		t.Fatal("重复初始 ReplicaID 必须拒绝")
	}
}

func TestReadinessDigestIsStableAndRejectsDuplicateTarget(t *testing.T) {
	makeReceipt := func(replica uint64, node NodeUID) ReplicaReadiness {
		return ReplicaReadiness{
			AttemptID: AttemptID{1}, Scope: logcodec.Scope{ClusterUID: "cluster", QueueUID: "q", OwnerGroupUID: "o", PartitionUID: "p"},
			NodeUID: node, ReplicaID: replica, PlacementEpoch: 1, BootID: [16]byte{1}, RunID: [16]byte{2}, Nonce: [16]byte{byte(replica)}, RuntimeEpoch: 1,
			CommitIndex: 5, AppliedIndex: 4, PersistedIndex: 4, GenesisPosition: queue.Position{Index: 3}, AppliedTerm: 1, GenesisDigest: [32]byte{9},
			ConfState: raftpb.ConfState{Voters: []uint64{11, 12}}, Enabled: true, RebuildComplete: true,
		}
	}
	a, b := makeReceipt(11, "node-a"), makeReceipt(12, "node-b")
	first, err := ReadinessDigest([]ReplicaReadiness{a, b})
	if err != nil {
		t.Fatal(err)
	}
	second, err := ReadinessDigest([]ReplicaReadiness{b, a})
	if err != nil || first != second {
		t.Fatalf("回执集合摘要依赖输入顺序: first=%x second=%x err=%v", first, second, err)
	}
	if _, err := ReadinessDigest([]ReplicaReadiness{a, a}); err == nil {
		t.Fatal("重复分区/Replica目标必须拒绝")
	}
}

func TestActivationAuditRequiresImmutableCreationHeader(t *testing.T) {
	admin := AdminContext{ActionID: "activate", Principal: "operator", Reason: "test"}
	creation := CreationRecord{QueueUID: "q", AttemptID: AttemptID{1}, Number: 1, DefinitionRevision: 1, PlanDigest: [32]byte{2}, TargetCount: 1}
	beforeParts, afterParts := [32]byte{3}, [32]byte{4}
	audit := AuditRecord{
		Sequence: 1, Position: queue.Position{Index: 5}, Context: admin, Kind: CmdActivateQueueCreation,
		BeforeCreation: &creation, AfterCreation: &creation,
		BeforePartitionsDigest: &beforeParts, AfterPartitionsDigest: &afterParts,
		Result: Result{Code: CodeApplied, ActionID: admin.ActionID, AuditSequence: 1, AppliedPosition: queue.Position{Index: 5}, QueueUID: "q", Revision: 2},
	}
	if err := audit.Validate(); err != nil {
		t.Fatalf("固定创建头的合法激活审计被拒绝: %v", err)
	}
	mutated := audit.Clone()
	mutated.AfterCreation.DefinitionRevision++
	if err := mutated.Validate(); err == nil {
		t.Fatal("ACTIVATE 改写固定 CreationRecord 头必须拒绝")
	}
	if reflect.DeepEqual(audit.BeforeCreation, mutated.AfterCreation) {
		t.Fatal("测试未实际改动 attempt header")
	}
}
