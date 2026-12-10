package storage

import (
	"path/filepath"
	"testing"

	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/queue"
	"go.etcd.io/raft/v3/raftpb"
)

func writeMixedBatchWAL(t *testing.T, root string) (Identity, []raftpb.Entry) {
	t.Helper()
	id := validIdentity()
	directory, err := OpenDirectory(root, id)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := directory.Close(); err != nil {
			t.Error("关闭WAL目录", err)
		}
	}()
	writer, recovered, err := OpenWAL(directory, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := writer.Close(); err != nil {
			t.Error("关闭测试WAL", err)
		}
	}()
	if !recovered.New {
		t.Fatal("测试根目录应创建新WAL")
	}
	genesis := logcodec.Genesis{Scope: id.Scope, InitialPeers: id.InitialPeers}
	genesisData, err := logcodec.Encode(logcodec.Frame{Kind: logcodec.KindGenesis, Scope: id.Scope, Genesis: &genesis})
	if err != nil {
		t.Fatal(err)
	}
	command := batchPublishCommand()
	batchData, err := logcodec.Encode(logcodec.Frame{
		Kind: logcodec.KindBatch, Scope: id.Scope,
		Origin: logcodec.Origin{ReplicaID: id.ReplicaID, RunID: [16]byte{1}, Sequence: 1},
		Batch:  &command,
	})
	if err != nil {
		t.Fatal(err)
	}
	entries := []raftpb.Entry{
		{Type: raftpb.EntryNormal, Term: 1, Index: 1, Data: genesisData},
		{Type: raftpb.EntryNormal, Term: 1, Index: 2, Data: batchData},
	}
	if err := writer.Persist(raftpb.HardState{Term: 1, Vote: id.ReplicaID, Commit: 2}, entries); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	return id, entries
}

func openBatchRecoveryRun(t *testing.T, root string, id Identity) (*Directory, RaftLogStore, CatalogStores, RecoveredLog) {
	t.Helper()
	directory, err := OpenDirectory(root, id)
	if err != nil {
		t.Fatal(err)
	}
	writer, recovered, err := OpenWAL(directory, nil)
	if err != nil {
		_ = directory.Close()
		t.Fatal(err)
	}
	stores, err := OpenFreshCatalogStores(
		filepath.Join(directory.RunDir(), "state.db"),
		filepath.Join(directory.RunDir(), "body"), id, DefaultBodyCatalogLimits(), nil,
	)
	if err != nil {
		_ = writer.Close()
		_ = directory.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if stores.State != nil {
			if err := stores.State.Close(); err != nil {
				t.Error("关闭恢复状态", err)
			}
		}
		if stores.Body != nil {
			if err := stores.Body.Close(); err != nil {
				t.Error("关闭恢复正文", err)
			}
		}
		if err := writer.Close(); err != nil {
			t.Error("关闭重开WAL", err)
		}
		if err := directory.Close(); err != nil {
			t.Error("关闭恢复目录", err)
		}
	})
	return directory, writer, stores, recovered
}

func applyMixedBatchEntries(t *testing.T, stores CatalogStores, entries []raftpb.Entry) {
	t.Helper()
	if len(entries) != 2 {
		t.Fatalf("恢复条目数=%d，期望2", len(entries))
	}
	genesisFrame, err := logcodec.Decode(entries[0].Data)
	if err != nil || genesisFrame.Kind != logcodec.KindGenesis || genesisFrame.Genesis == nil {
		t.Fatalf("混合WAL的v1 Genesis无法解码: %+v %v", genesisFrame, err)
	}
	if err := stores.State.ApplyGenesis(entries[0], *genesisFrame.Genesis); err != nil {
		t.Fatal(err)
	}
	batchFrame, err := logcodec.Decode(entries[1].Data)
	if err != nil || batchFrame.Kind != logcodec.KindBatch || batchFrame.Batch == nil {
		t.Fatalf("混合WAL的v2 Batch无法解码: %+v %v", batchFrame, err)
	}
	got, err := applyKernelBatchCommand(stores.State, entries[1], *batchFrame.Batch, stores.Body)
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Result.Items) != 2 || got.Result.Items[0].Code != queue.CodeApplied || got.Result.Items[1].Code != queue.CodeApplied {
		t.Fatalf("重建后的批量结果错误: %+v", got.Result.Items)
	}
}

func TestBatchRecoveryReopensMixedV1V2WALIntoNewRun(t *testing.T) {
	root := t.TempDir()
	id, _ := writeMixedBatchWAL(t, root)
	_, _, stores, recovered := openBatchRecoveryRun(t, root, id)
	if recovered.New || recovered.Anchor.Index != 0 || recovered.Anchor.Term != 0 || recovered.Anchor.ConfState != nil || len(recovered.Entries) != 2 || recovered.HardState.Commit != 2 {
		t.Fatalf("重开没有读到权威混合WAL: %+v", recovered)
	}
	metaBefore, err := stores.State.Meta()
	if err != nil || metaBefore.AppliedIndex != 0 {
		t.Fatalf("新Run不应继承旧派生状态: %+v %v", metaBefore, err)
	}
	applyMixedBatchEntries(t, stores, recovered.Entries)
	refs := liveTaskRefs(t, stores.State)
	if len(refs) != 2 || refs[0].EntryID.Position != (queue.Position{Index: 2, Ordinal: 0}) || refs[1].EntryID.Position != (queue.Position{Index: 2, Ordinal: 1}) {
		t.Fatalf("新Run未从混合WAL重建批量正文引用: %+v", refs)
	}
}
