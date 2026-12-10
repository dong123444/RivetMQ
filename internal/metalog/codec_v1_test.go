package metalog_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"testing"

	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metalog"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/queue"
	"go.etcd.io/raft/v3/raftpb"
)

// TestCaptureMetaV1Baseline 在任何旧命令或codec变更前冻结真实v1行为。
func TestCaptureMetaV1Baseline(t *testing.T) {
	admin := func(id string) *meta.AdminContext {
		return &meta.AdminContext{ActionID: meta.ActionID(id), Principal: "baseline-admin", Reason: "M2c v1冻结", RequestID: "baseline-request", Source: "A-baseline", ObservedWallTime: "2026-10-13T00:00:00Z"}
	}
	policy := queue.DefaultTaskPolicy(1)
	definition := meta.QueueDefinition{UID: "q-v1", Name: "queue-v1", Revision: 1, Policy: policy, RF: 1, DevelopmentSingleNode: true, LifecycleEpoch: 1, Mode: queue.ModeCreating, Partitions: []queue.PartitionUID{"p-v1"}}
	partition := meta.PartitionDefinition{UID: "p-v1", QueueUID: definition.UID, OwnerGroupUID: "owner-v1", PlacementEpoch: 1, State: meta.PartitionCreating, Replicas: []meta.ReplicaPlacement{{NodeUID: "node-v1", ReplicaID: 1}}}
	commands := []meta.Command{
		{Kind: meta.CmdGenesis, ClusterUID: "cluster-v1", MetaGroupUID: "meta-v1", Genesis: &meta.GenesisInput{FormatVersion: 1}},
		{Kind: meta.CmdRegisterNode, ClusterUID: "cluster-v1", MetaGroupUID: "meta-v1", Admin: admin("a-register"), RegisterNode: &meta.RegisterNodeInput{Node: meta.NodeRecord{UID: "node-v1", Revision: 1, Endpoints: meta.EndpointSet{Client: "127.0.0.1:7001", Admin: "127.0.0.1:7002", Raft: "127.0.0.1:7003"}, Binding: meta.CertificateBinding{SAN: "node-v1", Fingerprint: [32]byte{1}}, State: meta.NodeJoining}}},
		{Kind: meta.CmdUpdateNodeEndpoints, ClusterUID: "cluster-v1", MetaGroupUID: "meta-v1", Admin: admin("a-endpoints"), UpdateNodeEndpoints: &meta.UpdateNodeEndpointsInput{NodeUID: "node-v1", ExpectedRevision: 1, Endpoints: meta.EndpointSet{Client: "127.0.0.1:7011", Admin: "127.0.0.1:7012", Raft: "127.0.0.1:7013"}, Binding: meta.CertificateBinding{SAN: "node-v1-new", Fingerprint: [32]byte{2}}}},
		{Kind: meta.CmdCreateQueue, ClusterUID: "cluster-v1", MetaGroupUID: "meta-v1", Admin: admin("a-create"), CreateQueue: &meta.CreateQueueInput{Definition: definition, Partitions: []meta.PartitionDefinition{partition}}},
		{Kind: meta.CmdUpdateQueuePolicy, ClusterUID: "cluster-v1", MetaGroupUID: "meta-v1", Admin: admin("a-policy"), UpdateQueuePolicy: &meta.UpdateQueuePolicyInput{QueueUID: definition.UID, ExpectedRevision: 1, Policy: func() queue.TaskPolicySnapshot { p := policy; p.PolicyVersion = 2; return p }()}},
	}
	type item struct {
		Kind             string `json:"kind"`
		FrameHex         string `json:"frame_hex"`
		FrameSHA256      string `json:"frame_sha256"`
		AdminFingerprint string `json:"admin_fingerprint,omitempty"`
	}
	items := make([]item, 0, len(commands))
	entries := make([]raftpb.Entry, 0, len(commands)+1)
	bootstrapChange := raftpb.ConfChange{Type: raftpb.ConfChangeAddNode, NodeID: 1}
	bootstrap, err := bootstrapChange.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	entries = append(entries, raftpb.Entry{Type: raftpb.EntryConfChange, Term: 1, Index: 1, Data: bootstrap})
	for i, command := range commands {
		frame := metalog.Frame{Scope: metalog.Scope{ClusterUID: command.ClusterUID, MetaGroupUID: command.MetaGroupUID}, Command: command}
		if i == 0 {
			frame.InitialPeers = []uint64{1}
		} else {
			frame.Origin = metalog.Origin{ReplicaID: 1, RunID: [16]byte{1, 2, 3}, Sequence: uint64(i)}
		}
		encoded, err := metalog.Encode(frame)
		if err != nil {
			t.Fatalf("编码%s: %v", command.Kind, err)
		}
		entry := raftpb.Entry{Type: raftpb.EntryNormal, Term: 1, Index: uint64(i + 2), Data: encoded}
		entries = append(entries, entry)
		item := item{Kind: string(command.Kind), FrameHex: hex.EncodeToString(encoded), FrameSHA256: fmt.Sprintf("%x", sha256.Sum256(encoded))}
		if command.Kind != meta.CmdGenesis {
			fingerprint, err := meta.AdminFingerprint(command)
			if err != nil {
				t.Fatalf("fingerprint %s: %v", command.Kind, err)
			}
			item.AdminFingerprint = hex.EncodeToString(fingerprint[:])
		}
		items = append(items, item)
	}
	// 这些摘要来自旧源码真实运行输出，避免升级后重生成 fixture 自证。
	wantFrames := []string{
		"cb77fad574042f645e7d87ecfdbf35772a1f153d70b400c5f2ece44583db9211",
		"ea8719e71b8e5f8a8efc4cccdfcbe7aaa98f031d25f247471fcd11ee2970d1d1",
		"6549cdde9cdac0181308013f4f065f31fa2a7fff145f35c06e297af59420a972",
		"504e14b6aa3698e0e01ece1ec1e5f41ece244f59da4c72081883b2d3f249bb86",
		"118c45d0c8d849a3c81b59c07d10c780529f0c0d1dff87f9a6cb518bcc987702",
	}
	wantFingerprints := []string{"", "b0731b224c41bb20011fccd9e7efa748a4d0f91e5a35a85d6d608ad9452bb051", "04b3e1cfd0e49df1ca467f0f6faeaccf130ce668f0ceca2ff4944e74f17ed91d", "86cf2697247a9000078662cab64f56c67a692c32871d42d83ffcbeb4e3f6253f", "fb742c0862d30865122a57fec01949357360fbf822fdd76aced5ad5bafedfba1"}
	for i := range items {
		if items[i].FrameSHA256 != wantFrames[i] || items[i].AdminFingerprint != wantFingerprints[i] {
			t.Fatalf("v1 fixture %s 发生变化: frame=%s fingerprint=%s", items[i].Kind, items[i].FrameSHA256, items[i].AdminFingerprint)
		}
	}
	root := os.Getenv("RIVETMQ_M2C_V1_WAL_ROOT")
	if root == "" {
		root = filepath.Join(t.TempDir(), "wal-root")
	}
	if _, err := os.Lstat(root); !os.IsNotExist(err) {
		t.Fatalf("冻结WAL目标必须是不存在的新路径: %s", root)
	}
	identity := metastore.Identity{FormatVersion: 1, ClusterUID: "cluster-v1", MetaGroupUID: "meta-v1", NodeUID: "node-v1", ReplicaID: 1, InitialPeers: []metastore.Peer{{NodeUID: "node-v1", ReplicaID: 1}}, DevelopmentSingleNode: true}
	directory, err := metastore.OpenDirectory(root, identity)
	if err != nil {
		t.Fatal(err)
	}
	store, _, err := metastore.OpenWAL(directory, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err := store.Persist(raftpb.HardState{Term: 1, Vote: 1, Commit: uint64(len(entries))}, entries); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	if err := directory.Close(); err != nil {
		t.Fatal(err)
	}
	directory, err = metastore.OpenDirectory(root, identity)
	if err != nil {
		t.Fatal(err)
	}
	defer directory.Close()
	store, recovered, err := metastore.OpenWAL(directory, nil)
	if err != nil {
		t.Fatalf("真实WAL重开失败: %v", err)
	}
	defer store.Close()
	if recovered.New || recovered.HardState.Commit != uint64(len(entries)) || len(recovered.Entries) != len(entries) {
		t.Fatalf("真实WAL重开结果不符: new=%v hard=%+v entries=%d", recovered.New, recovered.HardState, len(recovered.Entries))
	}
	for i, entry := range recovered.Entries {
		if entry.Index != entries[i].Index || string(entry.Data) != string(entries[i].Data) {
			t.Fatalf("WAL恢复条目%d与实际fixture不同", i)
		}
		if i > 0 {
			if _, err := metalog.Decode(entry.Data); err != nil {
				t.Fatalf("WAL条目%d无法重放Decode: %v", i, err)
			}
		}
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	if err := directory.Close(); err != nil {
		t.Fatal(err)
	}
	type fileHash struct {
		Path   string `json:"path"`
		SHA256 string `json:"sha256"`
	}
	var walFiles []fileHash
	if err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if entry.IsDir() {
			return nil
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		walFiles = append(walFiles, fileHash{Path: rel, SHA256: fmt.Sprintf("%x", sha256.Sum256(data))})
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	fixture := struct {
		Items     []item     `json:"items"`
		WALFiles  []fileHash `json:"wal_files"`
		WALReopen string     `json:"wal_reopen"`
		Entries   int        `json:"entries"`
		Commit    uint64     `json:"commit"`
	}{items, walFiles, "PASS", len(recovered.Entries), recovered.HardState.Commit}
	encoded, err := json.MarshalIndent(fixture, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	t.Log(string(encoded))
	if path := os.Getenv("RIVETMQ_M2C_EVIDENCE_FILE"); path != "" {
		if err := os.WriteFile(path, append(encoded, '\n'), 0o600); err != nil {
			t.Fatalf("写基线证据: %v", err)
		}
	}
}

func TestReadinessCommandsUseCanonicalV2AndRemainRejectedByV1(t *testing.T) {
	command := meta.Command{
		Kind: meta.CmdBeginQueueCreation, ClusterUID: "cluster", MetaGroupUID: "meta",
		Admin:              &meta.AdminContext{ActionID: "begin-v2", Principal: "operator", Reason: "test"},
		BeginQueueCreation: &meta.BeginQueueCreationInput{QueueUID: "queue", ExpectedRevision: 1, AttemptID: meta.AttemptID{1}, PlanDigest: [32]byte{2}},
	}
	frame := metalog.Frame{Scope: metalog.Scope{ClusterUID: command.ClusterUID, MetaGroupUID: command.MetaGroupUID}, Origin: metalog.Origin{ReplicaID: 1, RunID: [16]byte{1}, Sequence: 1}, Command: command}
	encoded, err := metalog.Encode(frame)
	if err != nil {
		t.Fatal(err)
	}
	if got := uint16(encoded[8])<<8 | uint16(encoded[9]); got != 2 {
		t.Fatalf("readiness command frame version=%d, want v2", got)
	}
	decoded, err := metalog.Decode(encoded)
	if err != nil {
		t.Fatal(err)
	}
	reencoded, err := metalog.Encode(decoded)
	if err != nil || !bytes.Equal(encoded, reencoded) {
		t.Fatalf("v2 frame round-trip changed canonical bytes: err=%v", err)
	}
	downgraded := append([]byte(nil), encoded...)
	downgraded[8], downgraded[9] = 0, 1
	if _, err := metalog.Decode(downgraded); err == nil {
		t.Fatal("v2 creation payload must not be accepted as frozen v1")
	}
}

func TestReadinessFrameEstimateBoundsReplicaVectorsBeforeEncoding(t *testing.T) {
	command := meta.Command{
		Kind: meta.CmdRecordReplicaReady, ClusterUID: "cluster", MetaGroupUID: "meta",
		Admin: &meta.AdminContext{ActionID: "ready-large", Principal: "operator", Reason: "test"},
		RecordReplicaReady: &meta.RecordReplicaReadyInput{Receipt: meta.ReplicaReadiness{
			AttemptID: meta.AttemptID{1}, Scope: logcodec.Scope{ClusterUID: "cluster", QueueUID: "q", OwnerGroupUID: "o", PartitionUID: "p"},
			NodeUID: "node", ReplicaID: 1, PlacementEpoch: 1, BootID: [16]byte{1}, RunID: [16]byte{2}, Nonce: [16]byte{3}, RuntimeEpoch: 1,
			CommitIndex: 1, AppliedIndex: 1, PersistedIndex: 1, GenesisPosition: queue.Position{Index: 1}, AppliedTerm: 1, GenesisDigest: [32]byte{1},
			ConfState: raftpb.ConfState{Voters: make([]uint64, 1<<20)}, Enabled: true, RebuildComplete: true,
		}},
	}
	if _, err := metalog.Encode(metalog.Frame{Scope: metalog.Scope{ClusterUID: "cluster", MetaGroupUID: "meta"}, Origin: metalog.Origin{ReplicaID: 1, RunID: [16]byte{1}, Sequence: 1}, Command: command}); err == nil {
		t.Fatal("过大Replica向量必须在JSON编码前被限制")
	}
}
