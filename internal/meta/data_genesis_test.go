package meta

import (
	"reflect"
	"testing"

	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/queue"
	"go.etcd.io/raft/v3/raftpb"
)

func dataGenesisReceipts(t *testing.T) []ReplicaReadiness {
	t.Helper()
	scope := logcodec.Scope{ClusterUID: "cluster", QueueUID: "q", PartitionUID: "p", OwnerGroupUID: "g"}
	digest, err := GenesisDigest(scope, []uint64{11, 12, 13})
	if err != nil {
		t.Fatal(err)
	}
	out := make([]ReplicaReadiness, 3)
	for i := range out {
		out[i] = ReplicaReadiness{AttemptID: AttemptID{1}, Scope: scope, NodeUID: NodeUID(string(rune('A' + i))), ReplicaID: uint64(11 + i), PlacementEpoch: 1, BootID: [16]byte{byte(i + 1)}, RunID: [16]byte{4}, Nonce: [16]byte{5}, RuntimeEpoch: 1, CommitIndex: 7, AppliedIndex: 6, PersistedIndex: 6, GenesisPosition: queue.Position{Index: 5}, AppliedTerm: 1, GenesisDigest: digest, ConfState: raftpb.ConfState{Voters: []uint64{11, 12, 13}}, Enabled: true, RebuildComplete: true}
	}
	return out
}

func TestDataGenesisOriginUsesCompleteOriginalReadiness(t *testing.T) {
	receipts := dataGenesisReceipts(t)
	scope, attempt := receipts[0].Scope, receipts[0].AttemptID
	origin, err := DataGenesisFromReadiness(scope, attempt, receipts)
	if err != nil {
		t.Fatal("完整原始来源被拒绝", err)
	}
	if origin.Scope != scope || origin.AttemptID != attempt || origin.Position != receipts[0].GenesisPosition || origin.Digest != receipts[0].GenesisDigest || !reflect.DeepEqual(origin.Replicas, []ReplicaPlacement{{NodeUID: "A", ReplicaID: 11}, {NodeUID: "B", ReplicaID: 12}, {NodeUID: "C", ReplicaID: 13}}) {
		t.Fatal("原组出生来源不完整", origin)
	}
	receipts[0], receipts[2] = receipts[2], receipts[0]
	other, err := DataGenesisFromReadiness(scope, attempt, receipts)
	if err != nil || !reflect.DeepEqual(origin, other) {
		t.Fatal("来源依赖输入次序", err)
	}
	copy := origin.Clone()
	copy.Replicas[0].NodeUID = "D"
	if origin.Replicas[0].NodeUID != "A" {
		t.Fatal("Genesis共享可变映射")
	}
	for name, change := range map[string]func([]ReplicaReadiness) []ReplicaReadiness{
		"missing":   func(r []ReplicaReadiness) []ReplicaReadiness { return r[:2] },
		"duplicate": func(r []ReplicaReadiness) []ReplicaReadiness { r[0] = r[1].Clone(); return r },
		"scope":     func(r []ReplicaReadiness) []ReplicaReadiness { r[0].Scope.PartitionUID = "other"; return r },
		"attempt":   func(r []ReplicaReadiness) []ReplicaReadiness { r[0].AttemptID[0]++; return r },
		"position":  func(r []ReplicaReadiness) []ReplicaReadiness { r[0].GenesisPosition.Index--; return r },
		"epoch":     func(r []ReplicaReadiness) []ReplicaReadiness { r[0].PlacementEpoch++; return r },
		"digest": func(r []ReplicaReadiness) []ReplicaReadiness {
			for i := range r {
				r[i].GenesisDigest[0]++
			}
			return r
		},
		"member":        func(r []ReplicaReadiness) []ReplicaReadiness { r[0].ReplicaID = 99; return r },
		"node":          func(r []ReplicaReadiness) []ReplicaReadiness { r[0].NodeUID = r[1].NodeUID; return r },
		"configuration": func(r []ReplicaReadiness) []ReplicaReadiness { r[0].ConfState.Voters = []uint64{11, 12, 99}; return r },
	} {
		t.Run(name, func(t *testing.T) {
			r := change(dataGenesisReceipts(t))
			if _, err := DataGenesisFromReadiness(scope, attempt, r); err == nil {
				t.Fatal("篡改原Genesis来源被接受")
			}
		})
	}
}
