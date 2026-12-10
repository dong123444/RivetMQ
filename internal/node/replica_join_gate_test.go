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
	"github.com/dong123444/RivetMQ/internal/storage"
	"go.etcd.io/raft/v3/raftpb"
)

func TestReplicaJoinGateCatchUpRestrictsSourceKindsAndCurrentClaim(t *testing.T) {
	started := time.Unix(100, 0)
	a := partition.ReplicaJoinAdmission{Scope: logcodec.Scope{ClusterUID: "c", QueueUID: "q", PartitionUID: "p", OwnerGroupUID: "g"}, ReplicaID: 4, InitialPeers: []uint64{1, 2, 3}, SourceBindings: []partition.PeerBinding{{NodeUID: "A", ReplicaID: 1}, {NodeUID: "B", ReplicaID: 2}, {NodeUID: "C", ReplicaID: 3}}, Origin: storage.ReplicaJoinOrigin{OperationID: "replace", NodeUID: "D", AttemptID: [16]byte{1}, PlanDigest: [32]byte{2}, SourcePlacementEpoch: 1, GenesisIndex: 6}}
	for _, name := range []string{"append", "heartbeat", "vote", "prevote", "append response", "snapshot", "wrong source", "wrong scope", "wrong contract", "expired", "claim changed", "closed", "callback error"} {
		t.Run(name, func(t *testing.T) {
			now := started.Add(time.Second)
			current := true
			g := &replicaJoinGate{expected: a, started: started, now: func() time.Time { return now }, current: func(meta.ServiceClaim) bool { return current }}
			candidate := a
			peer := partition.PeerContext{Scope: a.Scope, NodeUID: "A"}
			kind := raftpb.MsgApp
			switch name {
			case "heartbeat":
				kind = raftpb.MsgHeartbeat
			case "vote":
				kind = raftpb.MsgVote
			case "prevote":
				kind = raftpb.MsgPreVote
			case "append response":
				kind = raftpb.MsgAppResp
			case "snapshot":
				kind = raftpb.MsgSnap
			case "wrong source":
				peer.NodeUID = "E"
			case "wrong scope":
				peer.Scope.QueueUID = "other"
			case "wrong contract":
				candidate.Origin.PlanDigest[0]++
			case "expired":
				now = started.Add(creationProofTTL)
			case "claim changed":
				current = false
			case "closed":
				g.stop()
			}
			calls := 0
			sentinel := errors.New("catchup callback failed")
			err := g.AdmitReplicaCatchUp(candidate, peer, kind, func() error {
				calls++
				if name == "callback error" {
					return sentinel
				}
				return nil
			})
			if name == "append" || name == "heartbeat" {
				if err != nil || calls != 1 {
					t.Fatal(err, calls)
				}
			} else if name == "callback error" {
				if !errors.Is(err, sentinel) || calls != 1 {
					t.Fatal(err, calls)
				}
			} else if err == nil || calls != 0 {
				t.Fatal("错源或旧代进入复制owner", err, calls)
			}
		})
	}
}

func exerciseReplicaJoinBirth(t *testing.T, ctx context.Context, r *Runtime, action meta.ActionID) {
	t.Helper()
	root := t.TempDir()
	for run := 0; run < 2; run++ {
		plan, gate, err := r.loadReplicaJoinPlan(ctx, action)
		if err != nil {
			t.Fatal("实际当前签名证明不能构建目标加入计划", err)
		}
		if plan.identity.Join == nil || plan.identity.Join.OperationID != string(action) || len(plan.bindings) != 3 {
			t.Fatal("目标出生未绑定原操作和源集合")
		}
		owner, err := partition.Open(partition.Options{DataDir: root, Identity: plan.identity, PeerBindings: plan.bindings, JoinGate: gate, ManualTicks: true})
		if err != nil {
			t.Fatal("受控目标出生未打开真实WAL/owner", err)
		}
		state := owner.Status()
		if state.Ready || state.Leader || state.Commit != 0 || state.Applied != 0 || len(state.ConfState.Voters) != 0 {
			t.Fatal("空加入副本自行Bootstrap或获得业务资格", state)
		}
		if err := owner.Close(ctx); err != nil {
			t.Fatal("空加入owner未join关闭", err)
		}
		gate.stop()
		if err := gate.AdmitReplicaJoin(gate.expected, func() error { t.Fatal("封口Gate再次进入打开"); return nil }); err == nil {
			t.Fatal("封口加入Gate仍有效")
		}
	}
}

func TestReplicaJoinGateBindsBirthAndCurrentSession(t *testing.T) {
	started := time.Unix(100, 0)
	claim := meta.ServiceClaim{ClusterUID: "cluster", MetaGroupUID: "meta", Instance: meta.ServiceInstanceID{NodeUID: "D", BootID: [16]byte{1}, ServiceEpoch: 1}, PublicKey: [32]byte{1}, ActionID: "claim", Position: queue.Position{Index: 1}}
	admission := partition.ReplicaJoinAdmission{Scope: logcodec.Scope{ClusterUID: "cluster", QueueUID: "q", PartitionUID: "p", OwnerGroupUID: "g"}, ReplicaID: 4, InitialPeers: []uint64{1, 2, 3}, SourceBindings: []partition.PeerBinding{{NodeUID: "A", ReplicaID: 1}, {NodeUID: "B", ReplicaID: 2}, {NodeUID: "C", ReplicaID: 3}}, Origin: storage.ReplicaJoinOrigin{OperationID: "replace", AttemptID: [16]byte{1}, PlanDigest: [32]byte{2}, NodeUID: "D", SourcePlacementEpoch: 1, GenesisIndex: 5}}
	for _, name := range []string{"valid", "scope", "replica", "genesis peers", "source node", "source replica", "action", "plan", "boot changed", "expired", "clock rollback", "closed", "callback failure", "expires during open"} {
		t.Run(name, func(t *testing.T) {
			now := started.Add(time.Second)
			current := true
			g := &replicaJoinGate{expected: admission, claim: claim, started: started, now: func() time.Time { return now }, current: func(meta.ServiceClaim) bool { return current }}
			candidate := admission
			candidate.InitialPeers = append([]uint64(nil), admission.InitialPeers...)
			candidate.SourceBindings = append([]partition.PeerBinding(nil), admission.SourceBindings...)
			switch name {
			case "scope":
				candidate.Scope.PartitionUID = "other"
			case "replica":
				candidate.ReplicaID++
			case "genesis peers":
				candidate.InitialPeers[2] = 4
			case "source node":
				candidate.SourceBindings[2].NodeUID = "E"
			case "source replica":
				candidate.SourceBindings[2].ReplicaID = 5
			case "action":
				candidate.Origin.OperationID = "other"
			case "plan":
				candidate.Origin.PlanDigest[0]++
			case "boot changed":
				current = false
			case "expired":
				now = started.Add(creationProofTTL)
			case "clock rollback":
				now = started.Add(-time.Second)
			case "closed":
				g.stop()
			}
			calls := 0
			sentinel := errors.New("open rejected")
			err := g.AdmitReplicaJoin(candidate, func() error {
				calls++
				if name == "expires during open" {
					now = started.Add(creationProofTTL)
				}
				if name == "callback failure" {
					return sentinel
				}
				return nil
			})
			if name == "valid" {
				if err != nil || calls != 1 {
					t.Fatal(err, calls)
				}
			} else if name == "callback failure" {
				if !errors.Is(err, sentinel) || calls != 1 {
					t.Fatal(err, calls)
				}
			} else if name == "expires during open" {
				if err == nil || calls != 1 {
					t.Fatal("打开期间过期未拒绝", err, calls)
				}
			} else if err == nil || calls != 0 {
				t.Fatal("旧代或错源进入打开回调", err, calls)
			}
		})
	}
}
