package meta_test

import (
	"bytes"
	"errors"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metalog"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/queue"
	"go.etcd.io/raft/v3/raftpb"
)

func TestMixedV1V2WALRecoveryReplaysCreationAndKeepsMetaHealthy(t *testing.T) {
	root := t.TempDir()
	identity := metastore.Identity{
		FormatVersion: 1, ClusterUID: "cluster", MetaGroupUID: "meta", NodeUID: "node-a", ReplicaID: 1,
		InitialPeers: []metastore.Peer{{NodeUID: "node-a", ReplicaID: 1}}, DevelopmentSingleNode: true,
	}
	commands, readiness := mixedCreationCommands(t)
	bootstrapChange := raftpb.ConfChange{Type: raftpb.ConfChangeAddNode, NodeID: 1}
	bootstrapBytes, err := bootstrapChange.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	entries := make([]raftpb.Entry, len(commands)+1)
	entries[0] = raftpb.Entry{Type: raftpb.EntryConfChange, Term: 1, Index: 1, Data: bootstrapBytes}
	versions := make([]uint16, len(commands))
	for i, command := range commands {
		frame := metalog.Frame{Scope: metalog.Scope{ClusterUID: command.ClusterUID, MetaGroupUID: command.MetaGroupUID}, Command: command}
		if command.Kind == meta.CmdGenesis {
			frame.InitialPeers = []uint64{1}
		} else {
			frame.Origin = metalog.Origin{ReplicaID: 1, RunID: [16]byte{1, 2, 3}, Sequence: uint64(i)}
		}
		encoded, err := metalog.Encode(frame)
		if err != nil {
			t.Fatalf("编码 %s: %v", command.Kind, err)
		}
		versions[i] = uint16(encoded[8])<<8 | uint16(encoded[9])
		entries[i+1] = raftpb.Entry{Type: raftpb.EntryNormal, Term: 1, Index: uint64(i + 2), Data: encoded}
	}
	seenV1, seenV2 := false, false
	for _, version := range versions {
		seenV1 = seenV1 || version == 1
		seenV2 = seenV2 || version == 2
	}
	if !seenV1 || !seenV2 {
		t.Fatalf("WAL fixture 必须混合 v1/v2，versions=%v", versions)
	}

	walRoot := filepath.Join(root, "wal")
	directory, err := metastore.OpenDirectory(walRoot, identity)
	if err != nil {
		t.Fatal(err)
	}
	wal, _, err := metastore.OpenWAL(directory, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := wal.Persist(raftpb.HardState{Term: 1, Vote: 1, Commit: uint64(len(entries))}, entries); err != nil {
		_ = wal.Close()
		_ = directory.Close()
		t.Fatalf("写入混合WAL: %v; cause=%v", err, errors.Unwrap(err))
	}
	if err := wal.Close(); err != nil {
		t.Fatal(err)
	}
	if err := directory.Close(); err != nil {
		t.Fatal(err)
	}

	directory, err = metastore.OpenDirectory(walRoot, identity)
	if err != nil {
		t.Fatal(err)
	}
	wal, recovered, err := metastore.OpenWAL(directory, nil)
	if err != nil {
		t.Fatal(err)
	}
	if recovered.New || recovered.HardState.Commit != uint64(len(entries)) || len(recovered.Entries) != len(entries) {
		t.Fatalf("混合 WAL 重开结果不符: new=%v commit=%d entries=%d", recovered.New, recovered.HardState.Commit, len(recovered.Entries))
	}
	store, err := metastore.OpenFreshState(filepath.Join(root, "state.db"), identity, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	var results []meta.Result
	for i, entry := range recovered.Entries {
		if entry.Type == raftpb.EntryConfChange {
			if i != 0 || entry.Index != 1 {
				t.Fatalf("Meta bootstrap 必须是首条 WAL entry: %+v", entry)
			}
			conf := raftpb.ConfChange{}
			if err := conf.Unmarshal(entry.Data); err != nil || conf.Type != raftpb.ConfChangeAddNode || conf.NodeID != 1 {
				t.Fatalf("Meta bootstrap 配置无效: conf=%+v err=%v", conf, err)
			}
			if err := store.Advance(entry.Index, entry.Term, &raftpb.ConfState{Voters: []uint64{1}}); err != nil {
				t.Fatalf("应用真实 bootstrap: %v", err)
			}
			continue
		}
		frame, err := metalog.Decode(entry.Data)
		if err != nil {
			t.Fatalf("恢复帧 %d decode 失败: %v", i, err)
		}
		canonical, err := metalog.Encode(frame)
		if err != nil || !bytes.Equal(canonical, entry.Data) {
			t.Fatalf("恢复帧 %d 不保持原版本规范字节: err=%v", i, err)
		}
		if frame.Command.Kind == meta.CmdRecordReplicaReady && frame.Command.Admin.ActionID != "record-bad-genesis" {
			receipt := frame.Command.RecordReplicaReady.Receipt
			wantGenesis, digestErr := meta.GenesisDigest(receipt.Scope, []uint64{11, 12, 13})
			if digestErr != nil || wantGenesis != receipt.GenesisDigest {
				t.Fatalf("WAL readiness Genesis 摘要变化: index=%d got=%x want=%x err=%v", entry.Index, receipt.GenesisDigest, wantGenesis, digestErr)
			}
		}
		result, err := store.ApplyCommand(entry.Index, entry.Term, frame.Command)
		if err != nil {
			t.Fatalf("恢复应用 index=%d kind=%s: %v", entry.Index, frame.Command.Kind, err)
		}
		results = append(results, result)
	}
	if err := wal.Close(); err != nil {
		t.Fatal(err)
	}
	if err := directory.Close(); err != nil {
		t.Fatal(err)
	}
	for i := 4; i <= 6; i++ {
		if results[i].Code != meta.CodeApplied {
			t.Fatalf("ActivateNode 未推进登记节点: result[%d]=%+v", i, results[i])
		}
	}
	if results[9].Code != meta.CodeInvalidState {
		t.Fatalf("缺失回执的激活必须形成确定性拒绝审计: %+v", results[9])
	}
	if results[10].Code != meta.CodeInvalidState {
		t.Fatalf("三字段非零但不符合Genesis语义的回执必须被审计拒绝: %+v", results[10])
	}
	for i := 11; i <= 13; i++ {
		if results[i].Code != meta.CodeApplied {
			t.Fatalf("有效readiness未被记录，result[%d]=%+v", i, results[i])
		}
	}
	if results[14].Code != meta.CodeStaleFence {
		t.Fatalf("错误回执摘要的激活必须被拒绝: %+v", results[14])
	}
	if results[15].Code != meta.CodeApplied {
		t.Fatalf("合法激活未成功: %+v", results[15])
	}
	if results[16].Code != meta.CodeApplied {
		t.Fatalf("拒绝后 Meta 未继续应用合法策略更新: %+v", results[16])
	}
	_, topology, err := store.Query(metastore.Query{Kind: metastore.QueryQueueTopology, QueueUID: "queue-a"})
	if err != nil || !topology.Found || topology.Topology == nil {
		t.Fatalf("激活后 topology 查询失败: found=%v err=%v", topology.Found, err)
	}
	if topology.Topology.Definition.Mode != queue.ModeActive || topology.Topology.Definition.Revision != 3 || topology.Topology.Definition.LifecycleEpoch != 1 {
		t.Fatalf("激活/后续 policy 更新的 queue revision/lifecycle 无效: %+v", topology.Topology.Definition)
	}
	if topology.Topology.Creation == nil || topology.Topology.Creation.DefinitionRevision != 1 || topology.Topology.Creation.AttemptID != readiness.AttemptID {
		t.Fatalf("ACTIVATE 不得改写固定 attempt header: %+v", topology.Topology.Creation)
	}
	if len(topology.Topology.Receipts) != 3 {
		t.Fatalf("完整回执未从恢复状态中保留: %d", len(topology.Topology.Receipts))
	}
}

func mixedCreationCommands(t *testing.T) ([]meta.Command, meta.ReplicaReadiness) {
	t.Helper()
	admin := func(id string) *meta.AdminContext {
		return &meta.AdminContext{ActionID: meta.ActionID(id), Principal: "test-coordinator", Reason: "mixed WAL replay", RequestID: "request-" + id, Source: "test", ObservedWallTime: "2026-10-13T00:00:00Z"}
	}
	commands := []meta.Command{{Kind: meta.CmdGenesis, ClusterUID: "cluster", MetaGroupUID: "meta", Genesis: &meta.GenesisInput{FormatVersion: 1}}}
	for i, node := range []meta.NodeUID{"node-a", "node-b", "node-c"} {
		record := meta.NodeRecord{
			UID: node, Revision: 1, Endpoints: meta.EndpointSet{Raft: string(node) + ".example:9000"},
			Binding: meta.CertificateBinding{SAN: string(node) + ".example", Fingerprint: [32]byte{byte(len(node))}}, State: meta.NodeJoining,
		}
		commands = append(commands, meta.Command{Kind: meta.CmdRegisterNode, ClusterUID: "cluster", MetaGroupUID: "meta", Admin: admin("register-" + string(node)), RegisterNode: &meta.RegisterNodeInput{Node: record}})
		commands = append(commands, meta.Command{Kind: meta.CmdActivateNode, ClusterUID: "cluster", MetaGroupUID: "meta", Admin: admin("activate-node-" + string(node)), ActivateNode: &meta.ActivateNodeInput{NodeUID: node, ExpectedRevision: 1, Receipt: meta.InitReceipt{NodeUID: node, Revision: 1, Endpoints: record.Endpoints, Binding: record.Binding, BootID: [16]byte{byte(i + 1)}, Nonce: [16]byte{byte(i + 4)}, Capacity: 1}}})
	}
	definition := meta.QueueDefinition{UID: "queue-a", Name: "jobs", Revision: 1, Policy: queue.DefaultTaskPolicy(1), RF: 3, LifecycleEpoch: 1, Mode: queue.ModeCreating, Partitions: []queue.PartitionUID{"partition-a"}}
	part := meta.PartitionDefinition{UID: "partition-a", QueueUID: definition.UID, OwnerGroupUID: "owner-a", PlacementEpoch: 1, State: meta.PartitionCreating, Replicas: []meta.ReplicaPlacement{{NodeUID: "node-a", ReplicaID: 11}, {NodeUID: "node-b", ReplicaID: 12}, {NodeUID: "node-c", ReplicaID: 13}}}
	commands = append(commands, meta.Command{Kind: meta.CmdCreateQueue, ClusterUID: "cluster", MetaGroupUID: "meta", Admin: admin("create-queue"), CreateQueue: &meta.CreateQueueInput{Definition: definition, Partitions: []meta.PartitionDefinition{part}}})
	plan, err := meta.PlanDigest(definition, []meta.PartitionDefinition{part})
	if err != nil {
		t.Fatal(err)
	}
	var attempt meta.AttemptID
	attempt[0], attempt[5], attempt[15] = 7, 8, 9
	commands = append(commands, meta.Command{Kind: meta.CmdBeginQueueCreation, ClusterUID: "cluster", MetaGroupUID: "meta", Admin: admin("begin"), BeginQueueCreation: &meta.BeginQueueCreationInput{QueueUID: definition.UID, ExpectedRevision: 1, AttemptID: attempt, PlanDigest: plan}})
	commands = append(commands, meta.Command{Kind: meta.CmdActivateQueueCreation, ClusterUID: "cluster", MetaGroupUID: "meta", Admin: admin("activate-missing-receipt"), ActivateQueueCreation: &meta.ActivateQueueCreationInput{QueueUID: definition.UID, AttemptID: attempt, ExpectedRevision: 1, ReceiptDigest: [32]byte{77}}})
	scope := logcodec.Scope{ClusterUID: "cluster", QueueUID: definition.UID, PartitionUID: part.UID, OwnerGroupUID: part.OwnerGroupUID}
	genesisDigest, err := meta.GenesisDigest(scope, []uint64{13, 11, 12})
	if err != nil {
		t.Fatal(err)
	}
	base := meta.ReplicaReadiness{AttemptID: attempt, Scope: scope, PlacementEpoch: 1, BootID: [16]byte{1}, RunID: [16]byte{2}, Nonce: [16]byte{3}, RuntimeEpoch: 1, CommitIndex: 10, AppliedIndex: 10, PersistedIndex: 10, GenesisPosition: queue.Position{Index: 1}, AppliedTerm: 1, GenesisDigest: genesisDigest, ConfState: raftpb.ConfState{Voters: []uint64{11, 12, 13}}, Enabled: true, RebuildComplete: true}
	bad := base.Clone()
	bad.NodeUID, bad.ReplicaID = "node-a", 11
	bad.GenesisDigest = [32]byte{99}
	commands = append(commands, meta.Command{Kind: meta.CmdRecordReplicaReady, ClusterUID: "cluster", MetaGroupUID: "meta", Admin: admin("record-bad-genesis"), RecordReplicaReady: &meta.RecordReplicaReadyInput{Receipt: bad}})
	readiness := base.Clone()
	for i, pair := range []struct {
		node    meta.NodeUID
		replica uint64
	}{{"node-a", 11}, {"node-b", 12}, {"node-c", 13}} {
		receipt := base.Clone()
		receipt.NodeUID, receipt.ReplicaID = pair.node, pair.replica
		receipt.BootID[0] = byte(i + 1)
		receipt.RunID[0] = byte(i + 4)
		receipt.Nonce[0] = byte(i + 7)
		commands = append(commands, meta.Command{Kind: meta.CmdRecordReplicaReady, ClusterUID: "cluster", MetaGroupUID: "meta", Admin: admin(fmt.Sprintf("record-%d", pair.replica)), RecordReplicaReady: &meta.RecordReplicaReadyInput{Receipt: receipt}})
		if i == 0 {
			readiness = receipt.Clone()
		}
	}
	// 组装ACTIVATE使用的摘要，同时保留一次确定性摘要错误来证明拒绝后可继续应用。
	receipts := make([]meta.ReplicaReadiness, 0, 3)
	for _, pair := range []struct {
		node    meta.NodeUID
		replica uint64
	}{{"node-a", 11}, {"node-b", 12}, {"node-c", 13}} {
		receipt := base.Clone()
		receipt.NodeUID, receipt.ReplicaID = pair.node, pair.replica
		receipt.BootID[0] = map[uint64]byte{11: 1, 12: 2, 13: 3}[pair.replica]
		receipt.RunID[0] = map[uint64]byte{11: 4, 12: 5, 13: 6}[pair.replica]
		receipt.Nonce[0] = map[uint64]byte{11: 7, 12: 8, 13: 9}[pair.replica]
		receipts = append(receipts, receipt)
	}
	receiptDigest, err := meta.ReadinessDigest(receipts)
	if err != nil {
		t.Fatal(err)
	}
	commands = append(commands,
		meta.Command{Kind: meta.CmdActivateQueueCreation, ClusterUID: "cluster", MetaGroupUID: "meta", Admin: admin("activate-stale-digest"), ActivateQueueCreation: &meta.ActivateQueueCreationInput{QueueUID: definition.UID, AttemptID: attempt, ExpectedRevision: 1, ReceiptDigest: [32]byte{88}}},
		meta.Command{Kind: meta.CmdActivateQueueCreation, ClusterUID: "cluster", MetaGroupUID: "meta", Admin: admin("activate"), ActivateQueueCreation: &meta.ActivateQueueCreationInput{QueueUID: definition.UID, AttemptID: attempt, ExpectedRevision: 1, ReceiptDigest: receiptDigest}},
	)
	updated := queue.DefaultTaskPolicy(1)
	updated.PolicyVersion = 2
	commands = append(commands, meta.Command{Kind: meta.CmdUpdateQueuePolicy, ClusterUID: "cluster", MetaGroupUID: "meta", Admin: admin("policy-after-activation"), UpdateQueuePolicy: &meta.UpdateQueuePolicyInput{QueueUID: definition.UID, ExpectedRevision: 2, Policy: updated}})
	for _, command := range commands {
		if err := command.Validate(); err != nil {
			t.Fatalf("测试命令 %s 无效: %v", command.Kind, err)
		}
	}
	return commands, readiness
}
