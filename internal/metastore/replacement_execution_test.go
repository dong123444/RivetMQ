package metastore

import (
	"crypto/ed25519"
	"crypto/sha256"
	"errors"
	"reflect"
	"testing"

	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metalog"
	"github.com/dong123444/RivetMQ/internal/queue"
	bolt "go.etcd.io/bbolt"
	"go.etcd.io/raft/v3/raftpb"
)

func TestReplacementExecutionCommitsSignedPlacementAndOriginalHistory(t *testing.T) {
	fail := false
	f := membershipFixtureForIdentity(t, func(point Point) error {
		if fail && point == BeforeDBCommit {
			return errors.New("切换提交前故障")
		}
		return nil
	}, false, catalogTestIdentity())
	apply := func(cmd meta.Command, code meta.ResultCode) meta.Result {
		t.Helper()
		f.index++
		result, err := f.store.ApplyCommand(f.index, 1, cmd)
		if err != nil || result.Code != code {
			t.Fatalf("%s want %s got %+v err %v (%v)", cmd.Kind, code, result, err, errors.Unwrap(err))
		}
		return result
	}
	query := func(q Query) ReadValue {
		t.Helper()
		_, v, err := f.store.Query(q)
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	d := query(Query{Kind: QueryNode, NodeUID: "node-d"}).Node
	enable := catalogTestEnableCommand(*d)
	enable.EnableControlCatalog.Attributes = nil
	for _, uid := range []meta.NodeUID{"node-a", "node-b", "node-c", "node-d", "node-e"} {
		node := query(Query{Kind: QueryNode, NodeUID: uid}).Node
		roles := meta.NodeRoleData
		if uid == "node-a" {
			roles |= meta.NodeRoleController
		}
		enable.EnableControlCatalog.Attributes = append(enable.EnableControlCatalog.Attributes, meta.NodeAttributes{NodeUID: uid, NodeRevision: node.Revision, Roles: roles, FaultDomain: string(uid)})
	}
	apply(enable, meta.CodeApplied)
	type signer struct {
		claim meta.ServiceClaim
		priv  ed25519.PrivateKey
	}
	claim := func(uid meta.NodeUID, boot byte) signer {
		node := query(Query{Kind: QueryNode, NodeUID: uid}).Node
		id := meta.ActionID("take-" + string(uid))
		cmd := serviceSessionStoreCommand(t, *node, id, 0, 0, boot)
		result := apply(cmd, meta.CodeApplied)
		_, _, priv := serviceSessionStoreStart(*node, id, 0, 0, boot)
		return signer{meta.ServiceClaim{ClusterUID: "cluster", MetaGroupUID: "meta", Instance: meta.ServiceInstanceID{NodeUID: uid, BootID: [16]byte{boot}, ServiceEpoch: 1}, ActionID: id, Position: result.AppliedPosition, PublicKey: cmd.BeginServiceTakeover.Start.PublicKey}, priv}
	}
	source, target := claim("node-b", 7), claim("node-d", 8)
	old := claim("node-a", 9)
	begin := membershipReplacementCommand("execute", "partition-a", "owner-a", [2]uint64{11, 12}, "node-d", 14)
	first := apply(begin, meta.CodeApplied)
	joinQuery := Query{Kind: QueryOwnReplicaReplacement, ActionID: begin.Admin.ActionID, Authority: authSnapshotQuery(target.claim)}
	if v := query(joinQuery); !v.Found || v.ReplicaJoin == nil || v.ReplicaJoin.Replacement.ActionID != begin.Admin.ActionID {
		t.Fatal("提交新放置前缺少有效准备投影", v)
	}
	var intent meta.ReplicaReplacementRecord
	var genesis meta.DataGenesisOrigin
	err := f.store.db.View(func(tx *bolt.Tx) error {
		v := newBoltReadView(tx, f.store.identity)
		intent, _ = v.ReplicaReplacement("execute")
		genesis, _ = v.ReplacementGenesis(intent)
		return v.Error()
	})
	if err != nil {
		t.Fatal(err)
	}
	p := queue.ReplicaMembershipPlan{OperationID: string(intent.ActionID), AttemptID: [16]byte(intent.AttemptID), MetaPlanDigest: intent.PlanDigest, MetaPosition: intent.CommitPosition, GenesisPosition: genesis.Position, OldReplicaID: 11, NewReplicaID: 14}
	for i := range p.Source {
		p.GenesisPeers[i] = genesis.Replicas[i].ReplicaID
		p.Source[i] = queue.ReplicaMember{NodeUID: string(intent.SourceReplicas[i].NodeUID), ReplicaID: intent.SourceReplicas[i].ReplicaID}
		p.Target[i] = queue.ReplicaMember{NodeUID: string(intent.TargetReplicas[i].NodeUID), ReplicaID: intent.TargetReplicas[i].ReplicaID}
	}
	p.SourceTarget = queue.ServiceTarget{ClusterUID: "cluster", MetaGroupUID: "meta", QueueUID: "queue-a", PartitionUID: "partition-a", OwnerGroupUID: "owner-a", LifecycleEpoch: 1, PlacementEpoch: 1}
	p.TargetTarget = p.SourceTarget
	p.TargetTarget.PlacementEpoch++
	p.SourceTarget.PlacementDigest, _ = queue.ReplicaPlacementDigest("queue-a", "partition-a", "owner-a", 1, "ACTIVE", p.Source[:])
	p.TargetTarget.PlacementDigest, _ = queue.ReplicaPlacementDigest("queue-a", "partition-a", "owner-a", 2, "ACTIVE", p.Target[:])
	record, err := queue.NewReplicaMembershipRecord(p, queue.Position{Index: genesis.Position.Index + 10})
	if err != nil {
		t.Fatal(err)
	}
	previous := queue.ReplicaMembershipPhase(0)
	for _, phase := range []queue.ReplicaMembershipPhase{queue.ReplicaMembershipLearner, queue.ReplicaMembershipJoint, queue.ReplicaMembershipSwitched} {
		record, err = record.Advance(phase, queue.Position{Index: record.LastPosition().Index + 1})
		if err != nil {
			t.Fatal(err)
		}
		req := meta.ReplicaCatchUpRequest{Plan: p, Source: source.claim, Target: target.claim, SourceRun: [16]byte{4}, SourceEpoch: 1, SourceTerm: 2, MinimumIndex: record.LastPosition().Index, Nonce: [16]byte{byte(phase)}, Phase: phase}
		msg, err := meta.ReplicaCatchUpRequestSigningBytes(req)
		if err != nil {
			t.Fatal(err)
		}
		req.Signature = ed25519.Sign(source.priv, msg)
		conf := raftpb.ConfState{Voters: []uint64{12, 13, 14}}
		if phase == queue.ReplicaMembershipLearner {
			conf = raftpb.ConfState{Voters: []uint64{11, 12, 13}, Learners: []uint64{14}}
		}
		if phase == queue.ReplicaMembershipJoint {
			conf.VotersOutgoing = []uint64{11, 12, 13}
		}
		report := meta.ReplicaCatchUpReport{RequestDigest: sha256.Sum256(msg), Reporter: target.claim, RunID: [16]byte{1}, RuntimeEpoch: 2, ReplicaID: 14, AppliedIndex: req.MinimumIndex, CommitIndex: req.MinimumIndex, PersistedIndex: req.MinimumIndex, AppliedTerm: 2, GenesisDigest: genesis.Digest, Record: record, Configuration: conf, RebuildComplete: true}
		msg, err = meta.ReplicaCatchUpReportSigningBytes(req, report)
		if err != nil {
			t.Fatal(err)
		}
		report.Signature = ed25519.Sign(target.priv, msg)
		cmd := meta.Command{Kind: meta.CmdAdvanceReplicaReplacement, ClusterUID: "cluster", MetaGroupUID: "meta", AdvanceReplicaReplacement: &meta.AdvanceReplicaReplacementInput{Request: req, Report: report}}
		frame := metalog.Frame{Command: cmd, Scope: metalog.Scope{ClusterUID: "cluster", MetaGroupUID: "meta"}, Origin: metalog.Origin{ReplicaID: 1, RunID: [16]byte{1}, Sequence: f.index}}
		data, err := metalog.Encode(frame)
		if err != nil {
			t.Fatal(err)
		}
		recovered, err := metalog.Decode(data)
		if err != nil || !reflect.DeepEqual(recovered, frame) {
			t.Fatal("切换证据未完整往返", err)
		}
		if phase == queue.ReplicaMembershipSwitched {
			fail = true
			if _, err := f.store.ApplyCommand(f.index+1, 1, recovered.Command); err == nil {
				t.Fatal("提交前注入未生效")
			}
			fail = false
			topology := query(Query{Kind: QueryQueueTopology, QueueUID: "queue-a"}).Topology
			op := query(Query{Kind: QueryOperation, ActionID: "execute"}).Operation
			if topology.Partitions[0].PlacementEpoch != 1 || len(topology.Cutovers) != 0 || op.Execution.Revision != uint64(previous) {
				t.Fatal("切换事务回滚丢失", op)
			}
		}
		apply(recovered.Command, meta.CodeApplied)
		apply(cmd, meta.CodeAlreadyApplied)
		op := query(Query{Kind: QueryOperation, ActionID: "execute"}).Operation
		if op.FirstResult != first || op.Execution.Revision != uint64(phase) || op.Execution.Completed {
			t.Fatal("操作的首次结果或执行进度错误", op)
		}
		previous = phase
	}
	topology := query(Query{Kind: QueryQueueTopology, QueueUID: "queue-a"}).Topology
	if len(topology.Cutovers) != 1 || topology.Cutovers[0].Validate(topology.Partitions[0], genesis) != nil || len(topology.Receipts) != 6 || topology.Receipts[0].ReplicaID != 11 {
		t.Fatal("新正式放置未与原 Genesis 一起恢复", topology)
	}
	if v := query(Query{Kind: QueryActiveReplicaReplacement, PartitionUID: intent.PartitionUID}); !v.Found || v.ReplicaReplacement == nil || v.ReplicaReplacement.ActionID != begin.Admin.ActionID {
		t.Fatal("旧副本封口前缺少活动替换记录", v)
	}
	for _, participant := range []meta.ServiceClaim{source.claim, target.claim, old.claim} {
		joinQuery.Authority = authSnapshotQuery(participant)
		if v := query(joinQuery); v.Found || v.ReplicaJoin != nil || v.Topology != nil {
			t.Fatal("正式切换后仍暴露准备权限", participant.Instance.NodeUID, v)
		}
	}
	apply(begin, meta.CodeAlreadyApplied)
	cut := topology.Cutovers[0].Execution
	fence := meta.ReplicaFencedReceipt{Claim: old.claim, ActionID: intent.ActionID, AttemptID: intent.AttemptID, PlanDigest: intent.PlanDigest, OldReplicaID: intent.OldReplicaID, Cutover: cut.Position, Nonce: [16]byte{2}}
	fenceCommand := func(receipt meta.ReplicaFencedReceipt, private ed25519.PrivateKey) meta.Command {
		t.Helper()
		b, err := meta.ReplicaFencedSigningBytes(receipt)
		if err != nil {
			t.Fatal(err)
		}
		receipt.Signature = ed25519.Sign(private, b)
		return meta.Command{Kind: meta.CmdAdvanceReplicaReplacement, ClusterUID: "cluster", MetaGroupUID: "meta", AdvanceReplicaReplacement: &meta.AdvanceReplicaReplacementInput{Fenced: &receipt}}
	}
	forged := fence
	forged.Claim = source.claim
	apply(fenceCommand(forged, source.priv), meta.CodeConflict)
	bad := fence
	bad.Cutover.Index++
	apply(fenceCommand(bad, old.priv), meta.CodeConflict)
	if op := query(Query{Kind: QueryOperation, ActionID: begin.Admin.ActionID}).Operation; op.Execution.Completed {
		t.Fatal("错误来源提前推进完成")
	}
	apply(fenceCommand(fence, old.priv), meta.CodeApplied)
	apply(fenceCommand(fence, old.priv), meta.CodeAlreadyApplied)
	if op := query(Query{Kind: QueryOperation, ActionID: begin.Admin.ActionID}).Operation; op.FirstResult != first || op.Execution.Revision != 5 || !op.Execution.Completed {
		t.Fatal("封口完成修改首次结果或未推进完成", op)
	}
	if query(Query{Kind: QueryActiveReplicaReplacement, PartitionUID: "partition-a"}).Found || len(query(Query{Kind: QueryPendingReplicaReplacements, Limit: 2}).ReplicaReplacementPage.Records) != 0 {
		t.Fatal("已封口替换仍占活动预算")
	}
	if topology := query(Query{Kind: QueryQueueTopology, QueueUID: "queue-a"}).Topology; len(topology.Cutovers) != 1 || len(topology.Births) != 1 {
		t.Fatal("历史切换丢失当前恢复来源", topology)
	}
	apply(begin, meta.CodeAlreadyApplied)
	next := membershipReplacementCommand("second-execute", "partition-a", "owner-a", [2]uint64{12, 13}, "node-e", 15)
	next.BeginReplicaReplacement.ExpectedPlacementEpoch = 2
	next.BeginReplicaReplacement.OldNodeUID = "node-b"
	next.BeginReplicaReplacement.AttemptID[0]++
	apply(next, meta.CodeApplied)
	if v := query(Query{Kind: QueryActiveReplicaReplacement, PartitionUID: "partition-a"}); v.ReplicaReplacement == nil || v.ReplicaReplacement.ActionID != next.Admin.ActionID {
		t.Fatal("已闭合操作阻塞下一次替换", v)
	}
	apply(begin, meta.CodeAlreadyApplied)
}
