package partition

import (
	"context"
	"errors"
	"os"
	"reflect"
	"testing"

	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/storage"
	"go.etcd.io/etcd/server/v3/storage/wal/walpb"
	"go.etcd.io/raft/v3/raftpb"
)

// 夹具仅操作本测试临时树，以真实WAL、状态和完整正文建立恢复generation。
func snapshotRecoveryFixture(t *testing.T) (string, storage.Identity, *recoveryResources, *storage.SnapshotRepository) {
	t.Helper()
	root, id := t.TempDir(), recoveryTestIdentity()
	writeRecoveryFixture(t, root, id, true)
	res, err := recoverResources(root, id, nil, 10, 1)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if e := closeRecoveryResources(res); e != nil {
			t.Error(e)
		}
	})
	repo, err := storage.OpenSnapshotRepository(res.directory, storage.DefaultSnapshotRepositoryLimits())
	if err != nil {
		t.Fatal(err)
	}
	return root, id, res, repo
}

func snapshotRecoveryPublish(t *testing.T, res *recoveryResources, repo *storage.SnapshotRepository, gen byte, marker bool) storage.SnapshotManifest {
	t.Helper()
	view, err := res.state.BeginSnapshotRead(storage.DefaultStateSnapshotReadLimits())
	if err != nil {
		t.Fatal(err)
	}
	rows, rowsErr := view.Rows(context.Background(), storage.DefaultStateSnapshotRowsLimits())
	if err = errors.Join(rowsErr, view.Close()); err != nil {
		t.Fatal(err)
	}
	if _, err = res.body.CutForSnapshot(); err != nil {
		t.Fatal(err)
	}
	bodies := make([]storage.SnapshotBody, 0)
	seen := make(map[[16]byte]bool)
	for _, ref := range rows.BodyRefs {
		if seen[ref.SegmentID] {
			continue
		}
		seen[ref.SegmentID] = true
		refs := make([]storage.BodyRef, 0)
		for _, r := range rows.BodyRefs {
			if r.SegmentID == ref.SegmentID {
				refs = append(refs, r)
			}
		}
		check, e := res.body.SealSegment(res.directory.Identity().Scope, ref.SegmentID, refs, storage.DefaultBodyVerifyLimits())
		if e != nil {
			t.Fatal(e)
		}
		bodies = append(bodies, check.Descriptor)
	}
	generation := [16]byte{gen}
	path, err := repo.StateCandidatePath(generation)
	if err != nil {
		t.Fatal(err)
	}
	check, err := storage.WriteStateSnapshotFile(context.Background(), path, res.directory.Identity(), rows, storage.DefaultStateSnapshotFileLimits())
	if err != nil {
		t.Fatal(err)
	}
	m := storage.SnapshotManifest{FormatVersion: 1, Scope: rows.Info.Scope, Generation: generation,
		Index: rows.Info.Meta.AppliedIndex, Term: rows.Info.Meta.AppliedTerm, ConfState: rows.Info.Meta.ConfState,
		State: storage.SnapshotFile{Name: storage.SnapshotStateName(generation), Size: check.Size, Checksum: check.Checksum}, Bodies: bodies}
	m, err = repo.Publish(context.Background(), m, path, res.directory.RunDir()+string(os.PathSeparator)+"body")
	if err != nil {
		t.Fatal(err)
	}
	if marker {
		if err = res.log.(storage.SnapshotLogStore).SaveSnapshot(walpb.Snapshot{Index: m.Index, Term: m.Term, ConfState: &m.ConfState}); err != nil {
			t.Fatal(err)
		}
	}
	return m
}

func TestSnapshotRecoveryAnchorReplaysBusinessAndConfiguration(t *testing.T) {
	root, id, res, repo := snapshotRecoveryFixture(t)
	m := snapshotRecoveryPublish(t, res, repo, 0x41, true)
	change, err := (&raftpb.ConfChange{Type: raftpb.ConfChangeRemoveNode, NodeID: 3}).Marshal()
	if err != nil {
		t.Fatal(err)
	}
	suffix := []raftpb.Entry{{Index: m.Index + 1, Term: 2, Data: recoveryPublishFrame(t, id, "suffix-message", "suffix-body", 8)},
		{Index: m.Index + 2, Term: 2, Type: raftpb.EntryConfChange, Data: change}}
	if err = res.log.Persist(raftpb.HardState{Term: 2, Vote: 1, Commit: m.Index + 2}, suffix); err != nil {
		t.Fatal(err)
	}
	if err = closeRecoveryResources(res); err != nil {
		t.Fatal(err)
	}
	recovered, err := recoverResources(root, id, nil, 10, 1)
	if err != nil {
		t.Fatalf("非零锚点恢复失败: %v", err)
	}
	defer func() {
		if e := closeRecoveryResources(recovered); e != nil {
			t.Error(e)
		}
	}()
	meta, err := recovered.state.Meta()
	if err != nil || meta.AppliedIndex != m.Index+2 || !reflect.DeepEqual(meta.ConfState.Voters, []uint64{1, 2}) {
		t.Fatalf("后缀位置/配置没有应用: %+v %v", meta, err)
	}
	var messages []string
	if err = recovered.state.VisitTasks(func(task queue.TaskRecord, ref storage.BodyRef) error {
		b, e := recovered.body.Read(ref)
		if e == nil {
			messages = append(messages, task.Metadata.MessageID+":"+string(b))
		}
		return e
	}); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(messages, []string{"committed-message:committed-body", "suffix-message:suffix-body"}) {
		t.Fatalf("快照及后缀正文错误: %v", messages)
	}
	if recovered.catalog.Stats().Rebuilding || recovered.catalog.Stats().Blocked {
		t.Fatalf("完整恢复后仍未开放门禁: %+v", recovered.catalog.Stats())
	}
	snap, snapErr := recovered.memory.Snapshot()
	key, keyErr := storage.SnapshotLookupKey(id.Scope, m.Index, m.Term, m.ConfState)
	if snapErr != nil || keyErr != nil || string(snap.Data) != key {
		t.Fatalf("恢复的MsgSnap generation定位丢失: %q %v %v", snap.Data, snapErr, keyErr)
	}
}

func TestSnapshotRecoveryRawNodeStartsAtAnchor(t *testing.T) {
	cs := raftpb.ConfState{Voters: []uint64{1, 2, 3}}
	log := storage.RecoveredLog{Anchor: walpb.Snapshot{Index: 100, Term: 2, ConfState: &cs}, HardState: raftpb.HardState{Term: 3, Commit: 102}, Entries: []raftpb.Entry{{Index: 101, Term: 3}, {Index: 102, Term: 3}}}
	node, memory, err := rawFromLog(1, log)
	if err != nil {
		t.Fatal("非零锚点被完整长度检查错误拒绝", err)
	}
	snap, err := memory.Snapshot()
	if err != nil || snap.Metadata.Index != 100 || snap.Metadata.Term != 2 || snap.Metadata.ConfState.Equivalent(cs) != nil {
		t.Fatalf("内存锚点错误: %+v %v", snap, err)
	}
	ready := node.Ready()
	if len(ready.CommittedEntries) != 2 || ready.CommittedEntries[0].Index != 101 {
		t.Fatalf("RawNode未从S+1开始应用: %+v", ready.CommittedEntries)
	}
	log.HardState.Commit = 103
	if _, _, err = rawFromLog(1, log); err == nil {
		t.Fatal("锚点后commit缺条目仍被接受")
	}
}

func TestSnapshotRecoveryRetainedGenerationRootsSurviveMissingOldState(t *testing.T) {
	root, id, res, repo := snapshotRecoveryFixture(t)
	old := snapshotRecoveryPublish(t, res, repo, 0x51, true)
	e := raftpb.Entry{Index: old.Index + 1, Term: old.Term}
	if err := res.log.Persist(raftpb.HardState{Term: e.Term, Vote: 1, Commit: e.Index}, []raftpb.Entry{e}); err != nil {
		t.Fatal(err)
	}
	if err := res.state.ApplyNoop(e); err != nil {
		t.Fatal(err)
	}
	latest := snapshotRecoveryPublish(t, res, repo, 0x52, true)
	if err := closeRecoveryResources(res); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(repo.StatePath(old.Generation)); err != nil {
		t.Fatal(err)
	}
	next, err := recoverResources(root, id, nil, 10, 1)
	if err != nil {
		t.Fatalf("历史state缺失不应阻最新锚点: %v", err)
	}
	defer func() {
		if e := closeRecoveryResources(next); e != nil {
			t.Error(e)
		}
	}()
	if len(next.snapshotRoots) != 2 || len(next.snapshotRootManifests) != 2 {
		t.Fatalf("未重建全部generation roots: %d/%d", len(next.snapshotRoots), len(next.snapshotRootManifests))
	}
	for _, m := range []storage.SnapshotManifest{old, latest} {
		root, ok := next.snapshotRoots[m.Generation]
		if !ok {
			t.Fatal("generation root遗漏", m.Generation)
		}
		members, e := next.catalog.Members(root)
		if e != nil || len(members) != len(m.Bodies) {
			t.Fatalf("generation成员错误: %v %v", members, e)
		}
	}
	view, err := next.catalog.View(old.Bodies[0].SegmentID)
	if err != nil || view.References < 3 || next.catalog.Stats().Rebuilding {
		t.Fatalf("active和两个generation保护不完整: %+v %+v %v", view, next.catalog.Stats(), err)
	}
}

func TestSnapshotRecoveryUnmarkedManifestKeepsRoot(t *testing.T) {
	root, id, res, repo := snapshotRecoveryFixture(t)
	m := snapshotRecoveryPublish(t, res, repo, 0x61, false)
	if err := closeRecoveryResources(res); err != nil {
		t.Fatal(err)
	}
	next, err := recoverResources(root, id, nil, 10, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if e := closeRecoveryResources(next); e != nil {
			t.Error(e)
		}
	}()
	rootPin, ok := next.snapshotRoots[m.Generation]
	if !ok {
		t.Fatal("未匹配marker的保留manifest root被忽略")
	}
	ids, err := next.catalog.Members(rootPin)
	if err != nil || len(ids) != 1 || ids[0] != m.Bodies[0].SegmentID {
		t.Fatalf("未匹配generation root错误: %v %v", ids, err)
	}
	snap, err := next.memory.Snapshot()
	if err != nil || snap.Metadata.Index != 0 {
		t.Fatalf("未匹配manifest错误替代WAL锚点: %+v %v", snap, err)
	}
}
