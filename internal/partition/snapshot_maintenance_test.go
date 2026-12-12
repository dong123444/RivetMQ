package partition

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/storage"
	"go.etcd.io/raft/v3/raftpb"
)

func TestSnapshotRecoveryTimingComparison(t *testing.T) {
	if os.Getenv("RIVETMQ_SNAPSHOT_TIMING") != "1" {
		t.Skip("设置 RIVETMQ_SNAPSHOT_TIMING=1 运行隔离恢复耗时对照")
	}
	const prefix, suffix = 1200, 120
	id := runnerIdentity([]uint64{1}, 1)
	fullRoot, snapshotRoot := t.TempDir(), t.TempDir()
	ctx := context.Background()
	body := strings.Repeat("r", 1024)
	var anchor uint64
	for _, root := range []string{fullRoot, snapshotRoot} {
		seed := writeCapabilityWAL(t, root, id, true, false, false)
		anchor = seed[len(seed)-1].Index + prefix
		appendRecoveryTimingPublishes(t, root, id, anchor-prefix+1, anchor, body)
	}
	makeSnapshot := func() storage.SnapshotManifest {
		r, err := Open(Options{DataDir: snapshotRoot, Identity: id, ManualTicks: true})
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := r.Close(ctx); err != nil {
				t.Error(err)
			}
		}()
		started := time.Now()
		manifest, err := r.CreateSnapshot(ctx, DefaultSnapshotCandidateLimits())
		if err != nil || manifest.Index != anchor {
			t.Fatalf("快照锚点=%d，预期=%d，错误=%v", manifest.Index, anchor, err)
		}
		if err := r.Compact(ctx, manifest.Index); err != nil {
			t.Fatal(err)
		}
		first, err := r.memory.FirstIndex()
		if err != nil || first != anchor+1 {
			t.Fatalf("压缩后首条=%d，错误=%v", first, err)
		}
		t.Logf("SNAPSHOT_TIMING build_compact_ms=%.3f anchor=%d state_bytes=%d", float64(time.Since(started))/float64(time.Millisecond), anchor, manifest.State.Size)
		return manifest
	}
	manifest := makeSnapshot()
	for _, root := range []string{fullRoot, snapshotRoot} {
		appendRecoveryTimingPublishes(t, root, id, anchor+1, anchor+suffix, body)
	}
	for run := 1; run <= 3; run++ {
		var digests [2][sha256.Size]byte
		for offset := range digests {
			mode := (run - 1 + offset) % 2
			root, label, expectedAnchor := fullRoot, "replay", uint64(0)
			if mode == 1 {
				root, label, expectedAnchor = snapshotRoot, "snapshot", manifest.Index
			}
			started := time.Now()
			res, err := recoverResources(root, id, nil, 10, 1)
			elapsed := time.Since(started)
			if err != nil {
				t.Fatal(err)
			}
			func() {
				defer func() {
					if err := closeRecoveryResources(res); err != nil {
						t.Error(err)
					}
				}()
				meta, counts, err := res.state.CommittedView()
				if err != nil || res.anchor.Index != expectedAnchor || meta.AppliedIndex != anchor+suffix || counts.Available != 1+prefix+suffix {
					t.Fatalf("恢复位置或计数错误: anchor=%d applied=%d counts=%+v error=%v", res.anchor.Index, meta.AppliedIndex, counts, err)
				}
				hash := sha256.New()
				if err := res.state.VisitTasks(func(task queue.TaskRecord, ref storage.BodyRef) error {
					value, err := res.body.Read(ref)
					if err != nil {
						return err
					}
					fmt.Fprintf(hash, "%d:%d:%s:%s\n", task.ID.Position.Index, task.ID.Position.Ordinal, task.Metadata.MessageID, value)
					return nil
				}); err != nil {
					t.Fatal(err)
				}
				copy(digests[mode][:], hash.Sum(nil))
				t.Logf("SNAPSHOT_TIMING run=%d mode=%s recovery_ms=%.3f replay_entries=%d count=%d", run, label, float64(elapsed)/float64(time.Millisecond), meta.AppliedIndex-expectedAnchor, counts.Available)
			}()
		}
		if digests[0] != digests[1] {
			t.Fatalf("两种恢复得到的消息 ID 或正文不一致: %x vs %x", digests[0], digests[1])
		}
	}
}

func appendRecoveryTimingPublishes(t *testing.T, root string, id storage.Identity, first, last uint64, body string) {
	t.Helper()
	dir, err := storage.OpenDirectory(root, id)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := dir.Close(); err != nil {
			t.Error(err)
		}
	}()
	log, _, err := storage.OpenWAL(dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := log.Close(); err != nil {
			t.Error(err)
		}
	}()
	source := capabilityWALSource(capabilityWALInput(id))
	entries := make([]raftpb.Entry, 0, last-first+1)
	for index := first; index <= last; index++ {
		command := runnerPublish()
		command.QueueUID, command.PartitionUID = id.Scope.QueueUID, id.Scope.PartitionUID
		command.Publish.Envelope.Metadata.MessageID = fmt.Sprintf("recover-%06d", index)
		command.Publish.Envelope.Body = []byte(body)
		encoded, err := logcodec.Encode(logcodec.Frame{Kind: logcodec.KindCommand, Scope: id.Scope, Origin: logcodec.Origin{ReplicaID: id.ReplicaID, RunID: [16]byte{1}, Sequence: index}, Command: &command, ExecutionSource: source})
		if err != nil {
			t.Fatal(err)
		}
		entries = append(entries, raftpb.Entry{Index: index, Term: 1, Data: encoded})
	}
	if err := log.Persist(raftpb.HardState{Term: 1, Vote: 1, Commit: last}, entries); err != nil {
		t.Fatal(err)
	}
}

func TestSnapshotMaintenanceCompactsMemoryAndReleasesOnlyWALLock(t *testing.T) {
	r, root, _, ctx, cancel := snapshotSingleNode(t, nil)
	defer cancel()
	snapshotCommit(t, r, ctx, runnerPublish())
	manifest, err := r.CreateSnapshot(ctx, DefaultSnapshotCandidateLimits())
	if err != nil {
		t.Fatalf("发布generation: %v", err)
	}
	if err = r.Compact(ctx, manifest.Index); err != nil {
		t.Fatalf("安全压缩及释放锁: %v", err)
	}
	first, err := r.memory.FirstIndex()
	if err != nil || first != manifest.Index+1 {
		t.Fatalf("MemoryStorage压缩前缀未推进: first=%d err=%v", first, err)
	}
	if err = r.Close(ctx); err != nil {
		t.Fatal(err)
	}
	files, err := filepath.Glob(filepath.Join(root, "wal", "*.wal"))
	if err != nil || len(files) == 0 {
		t.Fatalf("锁释放不代表删除WAL证据，预期旧WAL仍在: %v %v", files, err)
	}
	if _, err = os.Stat(files[0]); err != nil {
		t.Fatalf("释放WAL锁时物理WAL不应删除: %v", err)
	}
}

func TestSnapshotMaintenanceRejectsBeyondAppliedAndCurrentAnchorRetirement(t *testing.T) {
	r, _, _, ctx, cancel := snapshotSingleNode(t, nil)
	defer func() { _ = r.Close(ctx); cancel() }()
	if err := r.Compact(ctx, r.Status().Applied+1); !errors.Is(err, ErrSnapshotMaintenanceUnsupported) {
		t.Fatalf("尚无耐久generation覆盖时拒绝越界compact: %v", err)
	}
	if err := r.ReleaseSnapshotLogLock(ctx, r.Status().Applied+1); !errors.Is(err, ErrSnapshotMaintenanceUnsupported) {
		t.Fatalf("未建立generation时拒绝释放旧WAL锁: %v", err)
	}
}

// snapshotRetireCounts返回退休前/后持有的generation数（持锁读取，测试专用）。
func snapshotRetireCount(r *Runner) int {
	r.snapshotRootsMu.Lock()
	defer r.snapshotRootsMu.Unlock()
	return len(r.snapshotRoots)
}

// snapshotRetireGenerations快照当前持有的generation集合。
func snapshotRetireGenerations(r *Runner) map[[16]byte]bool {
	r.snapshotRootsMu.Lock()
	defer r.snapshotRootsMu.Unlock()
	out := make(map[[16]byte]bool, len(r.snapshotRoots))
	for g := range r.snapshotRoots {
		out[g] = true
	}
	return out
}

func snapshotManifestFiles(t *testing.T, dir string) ([]string, []string) {
	t.Helper()
	manifests, _ := filepath.Glob(filepath.Join(dir, "snapshots", "manifests", "*.manifest"))
	retired, _ := filepath.Glob(filepath.Join(dir, "snapshots", "manifests", ".retired-*"))
	return manifests, retired
}

func TestSnapshotRetirementExcludesExportsUntilReleased(t *testing.T) {
	r, _, _, ctx, cancel := snapshotSingleNode(t, nil)
	defer cancel()
	defer func() {
		if err := r.Close(ctx); err != nil {
			t.Error(err)
		}
	}()
	limits := DefaultSnapshotCandidateLimits()
	snapshotCommit(t, r, ctx, runnerPublish())
	old, err := r.CreateSnapshot(ctx, limits)
	if err != nil {
		t.Fatal(err)
	}
	snapshotCommit(t, r, ctx, runnerPublish())
	if _, err = r.CreateSnapshot(ctx, limits); err != nil {
		t.Fatal(err)
	}
	r.snapshotRootsMu.Lock()
	root := r.snapshotRoots[old.Generation]
	r.snapshotRootsMu.Unlock()
	if !r.reserveSnapshotRetirement(old.Generation, root) {
		t.Fatal("无读取保护的旧代应允许登记退役")
	}
	if _, err = r.OpenSnapshotExport(ctx, old); !errors.Is(err, storage.ErrBodyCatalogHeld) {
		t.Fatalf("退役期间不应发放新导出：%v", err)
	}
	if _, err = r.SnapshotManifest(ctx, old.Index); !errors.Is(err, storage.ErrBodyCatalogHeld) {
		t.Fatalf("退役期间不应读取旧代：%v", err)
	}
	r.endSnapshotRetirement(old.Generation)
	// 在登记成功后由正文保护拒绝退役，验证错误退出不遗留独占标记。
	build, err := r.BeginSnapshotBuild(ctx, limits.State.Read)
	if err != nil {
		t.Fatal(err)
	}
	defer build.Close()
	if err = r.RetireSnapshotGeneration(ctx, old.Generation); !errors.Is(err, storage.ErrBodyCatalogHeld) {
		t.Fatalf("构建中的正文保护失效：%v", err)
	}
	if err = build.Close(); err != nil {
		t.Fatal(err)
	}
	export, err := r.OpenSnapshotExport(ctx, old)
	if err != nil {
		t.Fatalf("退役失败后读者未恢复：%v", err)
	}
	defer export.Close(ctx)
	if err = r.RetireSnapshotGeneration(ctx, old.Generation); !errors.Is(err, storage.ErrBodyCatalogHeld) {
		t.Fatalf("正在导出的旧代不应退休：%v", err)
	}
	if err = export.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if err = r.RetireSnapshotGeneration(ctx, old.Generation); err != nil {
		t.Fatal(err)
	}
	if snapshotRetireCount(r) != 1 {
		t.Fatal("退役后仍持有旧代根")
	}
}

// TestSnapshotRetireAnchoredGenerationsLive验证空闲退休仅移除早于锚点的旧代，
// 物理删除其manifest/state，保留锚点代与共享正文，且rebuildSnapshotRoots重启可重建。
func TestSnapshotRetireAnchoredGenerationsLive(t *testing.T) {
	r, root, id, ctx, cancel := snapshotSingleNode(t, nil)
	defer cancel()
	var gens []storage.SnapshotManifest
	for stage := 0; stage < 3; stage++ {
		for c := 0; c <= stage; c++ {
			snapshotCommit(t, r, ctx, runnerPublish())
		}
		m, err := r.CreateSnapshot(ctx, DefaultSnapshotCandidateLimits())
		if err != nil {
			t.Fatalf("stage%d发布generation失败: %v", stage, err)
		}
		gens = append(gens, m)
	}
	final := gens[len(gens)-1]
	if final.Index <= gens[0].Index {
		t.Fatalf("代际索引未递增: %d..%d", gens[0].Index, final.Index)
	}
	if snapshotRetireCount(r) < len(gens) {
		t.Fatalf("退休前generation roots不足: %d/%d", snapshotRetireCount(r), len(gens))
	}
	if err := r.retireAnchoredSnapshotGenerations(ctx, 8); err != nil {
		t.Fatalf("退休失败: %v", err)
	}
	if stopped := r.snapshotRetireStopped(); stopped != nil {
		t.Fatalf("退休意外停用本分区维护: %v", stopped)
	}
	if st := r.Status(); !st.Enabled || st.SnapshotMaintenanceStopped || r.catalog.Stats().Blocked {
		t.Fatalf("退休影响副本健康: %+v blocked=%v", st, r.catalog.Stats().Blocked)
	}
	remaining := snapshotRetireGenerations(r)
	if !remaining[final.Generation] {
		t.Fatal("锚点代被误退休")
	}
	for _, m := range gens[:len(gens)-1] {
		if remaining[m.Generation] {
			t.Fatalf("旧代未退休: %x idx=%d", m.Generation, m.Index)
		}
	}
	// 物理层：仅锚点manifest存活，无.retired-残留，且锚点state存在。
	manifests, retired := snapshotManifestFiles(t, root)
	if len(manifests) != 1 {
		t.Fatalf("退休后manifest数量=%d 预期1: %v", len(manifests), manifests)
	}
	if len(retired) != 0 {
		t.Fatalf("退休后仍有.retired-残留: %v", retired)
	}
	// 退休不得触发物理WAL截断。
	wals, _ := filepath.Glob(filepath.Join(root, "wal", "*.wal"))
	if len(wals) == 0 {
		t.Fatal("退休意外删除了物理WAL")
	}
	if err := r.Close(ctx); err != nil {
		t.Fatal(err)
	}
	res, err := recoverResources(root, id, nil, 10, 1)
	if err != nil {
		t.Fatalf("退休后恢复(rebuildSnapshotRoots)失败: %v", err)
	}
	defer func() { _ = closeRecoveryResources(res) }()
	if res.anchor.Index != final.Index {
		t.Fatalf("恢复锚点=%d 预期=%d", res.anchor.Index, final.Index)
	}
	if len(res.snapshotRoots) != 1 || len(res.snapshotRootManifests) != 1 {
		t.Fatalf("恢复后generation=%d/%d 预期1", len(res.snapshotRoots), len(res.snapshotRootManifests))
	}
	rootPin, ok := res.snapshotRoots[final.Generation]
	if !ok {
		t.Fatal("恢复后丢失锚点generation root")
	}
	if members, e := res.catalog.Members(rootPin); e != nil || len(members) != len(final.Bodies) {
		t.Fatalf("锚点代正文保护错误: members=%v err=%v 预期=%d", members, e, len(final.Bodies))
	}
	meta, counts, err := res.state.CommittedView()
	if err != nil || meta.AppliedIndex != final.Index || counts.Available == 0 {
		t.Fatalf("恢复后状态异常: applied=%d counts=%+v err=%v", meta.AppliedIndex, counts, err)
	}
}

// buildRetirementFixture用相同的提交/快照序列建立一个仓库；retire决定是否退休旧代。
// 返回恢复后的apply位点、available计数、状态digest与WAL段数。
func buildRetirementFixture(t *testing.T, retire bool) (applied, available uint64, digest [sha256.Size]byte, walSegments int) {
	t.Helper()
	r, root, id, ctx, cancel := snapshotSingleNode(t, nil)
	defer cancel()
	for stage := 0; stage < 3; stage++ {
		for c := 0; c <= stage; c++ {
			snapshotCommit(t, r, ctx, runnerPublish())
		}
		if _, err := r.CreateSnapshot(ctx, DefaultSnapshotCandidateLimits()); err != nil {
			t.Fatal(err)
		}
	}
	if retire {
		if err := r.retireAnchoredSnapshotGenerations(ctx, 8); err != nil {
			t.Fatal(err)
		}
	}
	if err := r.Close(ctx); err != nil {
		t.Fatal(err)
	}
	files, _ := filepath.Glob(filepath.Join(root, "wal", "*.wal"))
	walSegments = len(files)
	res, err := recoverResources(root, id, nil, 10, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = closeRecoveryResources(res) }()
	meta, counts, err := res.state.CommittedView()
	if err != nil {
		t.Fatal(err)
	}
	applied, available = meta.AppliedIndex, counts.Available
	hash := sha256.New()
	if err := res.state.VisitTasks(func(task queue.TaskRecord, ref storage.BodyRef) error {
		value, err := res.body.Read(ref)
		if err != nil {
			return err
		}
		fmt.Fprintf(hash, "%d:%d:%s:%s\n", task.ID.Position.Index, task.ID.Position.Ordinal, task.Metadata.MessageID, value)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	copy(digest[:], hash.Sum(nil))
	return applied, available, digest, walSegments
}

// TestSnapshotRetirementRecoveryTiming对照退休与未退休两条路径的恢复digest与耗时。
func TestSnapshotRetirementRecoveryTiming(t *testing.T) {
	if os.Getenv("RIVETMQ_SNAPSHOT_TIMING") != "1" {
		t.Skip("设置 RIVETMQ_SNAPSHOT_TIMING=1 运行退休恢复对照与计时")
	}
	started := time.Now()
	aApplied, aAvail, aDigest, aSegs := buildRetirementFixture(t, true)
	retireMS := float64(time.Since(started)) / float64(time.Millisecond)
	started = time.Now()
	bApplied, bAvail, bDigest, bSegs := buildRetirementFixture(t, false)
	controlMS := float64(time.Since(started)) / float64(time.Millisecond)
	t.Logf("SNAPSHOT_TIMING retired applied=%d available=%d wal_segments=%d elapsed_ms=%.3f", aApplied, aAvail, aSegs, retireMS)
	t.Logf("SNAPSHOT_TIMING control applied=%d available=%d wal_segments=%d elapsed_ms=%.3f", bApplied, bAvail, bSegs, controlMS)
	if aApplied != bApplied || aAvail != bAvail || aDigest != bDigest {
		t.Fatalf("退休改变了可恢复状态: retired=%d/%d/%x vs control=%d/%d/%x", aApplied, aAvail, aDigest, bApplied, bAvail, bDigest)
	}
}
