package storage

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"go.etcd.io/etcd/server/v3/storage/wal/walpb"
	"go.etcd.io/raft/v3/raftpb"
)

func TestSnapshotRetirementCurrentAndMalformedKeepFiles(t *testing.T) {
	d, r := snapshotRepositoryOpenTest(t, "C:")
	m := snapshotFixture()
	m.Scope = d.Identity().Scope
	for _, dir := range []string{r.states, r.manifests, r.bodies} {
		if err := os.MkdirAll(dir, 0700); err != nil {
			t.Fatal(err)
		}
	}
	path := r.StatePath(m.Generation)
	if err := os.WriteFile(path, []byte("当前锚点证据"), 0600); err != nil {
		t.Fatal(err)
	}
	before := bodyGCFileBytes(t, path)
	marker := snapshotMarker(m)
	if err := r.RetireGeneration(context.Background(), m, marker); !errors.Is(err, ErrSnapshotRetirementCurrent) {
		t.Fatal("当前锚点未明确拒绝", err)
	}
	lower := marker
	lower.Index--
	if err := r.RetireGeneration(context.Background(), m, lower); !errors.Is(err, ErrSnapshotRetirementCurrent) {
		t.Fatal("更高候选未拒绝", err)
	}
	invalid := m
	invalid.Generation = [16]byte{}
	if err := r.RetireGeneration(context.Background(), invalid, marker); !errors.Is(err, ErrSnapshotRetirementArgument) {
		t.Fatal("非法generation未拒绝", err)
	}
	if err := r.RetireGeneration(context.Background(), m, walpb.Snapshot{}); !errors.Is(err, ErrSnapshotRetirementArgument) {
		t.Fatal("零锚点未拒绝", err)
	}
	if err := r.RetireGeneration(nil, m, marker); !errors.Is(err, ErrSnapshotRetirementArgument) {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := r.RetireGeneration(ctx, m, marker); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if !bytes.Equal(before, bodyGCFileBytes(t, path)) {
		t.Fatal("退休拒绝改变证据")
	}
}

func TestSnapshotRetirementGenerationPinsAndRootNeverReleased(t *testing.T) {
	c := catalogFixture(t, DefaultBodyCatalogLimits())
	id := catalogRegister(t, c, 1)
	root := catalogProtect(t, c, BodyRootGeneration, id)
	if err := c.CheckGenerationRetirement(root); err != nil {
		t.Fatal("无临时pin却拒绝资格检查", err)
	}
	for _, kind := range []BodyProtectionKind{BodyPinBuild, BodyPinReader, BodyPinTransfer, BodyPinCompaction, BodyPinClose} {
		pin := catalogProtect(t, c, kind, id)
		if err := c.CheckGenerationRetirement(root); !errors.Is(err, ErrBodyCatalogHeld) {
			t.Fatalf("相交pin %d未拒绝: %v", kind, err)
		}
		members, err := c.Members(root)
		if err != nil || len(members) != 1 || members[0] != id {
			t.Fatalf("检查擅自撤root: %v %v", members, err)
		}
		if kind != BodyPinClose {
			if err := c.Release(pin); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := c.Release(root); !errors.Is(err, ErrBodyCatalogHeld) {
		t.Fatal("通用Release绕过退休", err)
	}
}

func TestSnapshotRetirementNonOverlappingPinsAndInvalidRoots(t *testing.T) {
	c := catalogFixture(t, DefaultBodyCatalogLimits())
	a, b := catalogRegister(t, c, 1), catalogRegister(t, c, 2)
	root := catalogProtect(t, c, BodyRootGeneration, a)
	_ = catalogProtect(t, c, BodyPinReader, b)
	_ = catalogProtect(t, c, BodyRootActiveState, a)
	_ = catalogProtect(t, c, BodyRootGeneration, a)
	if err := c.CheckGenerationRetirement(root); err != nil {
		t.Fatal("其他段pin或活根阻止旧generation资格检查", err)
	}
	nonGeneration := catalogProtect(t, c, BodyPinBuild, a)
	if err := c.CheckGenerationRetirement(nonGeneration); !errors.Is(err, ErrBodyCatalogHandle) {
		t.Fatal("非generation句柄未拒绝", err)
	}
	if err := c.CheckGenerationRetirement(BodyProtection{}); !errors.Is(err, ErrBodyCatalogHandle) {
		t.Fatal(err)
	}
	other := catalogFixture(t, DefaultBodyCatalogLimits())
	if err := other.CheckGenerationRetirement(root); !errors.Is(err, ErrBodyCatalogHandle) {
		t.Fatal("跨Catalog句柄被接受", err)
	}
	if err := c.Freeze(root); err != nil {
		t.Fatal(err)
	}
	if err := c.CheckGenerationRetirement(root); !errors.Is(err, ErrBodyCatalogHeld) {
		t.Fatal("冻结root被接受", err)
	}
}

func TestSnapshotRetirementOldUnprovenKeepsRepositoryAndRoots(t *testing.T) {
	_, r := snapshotRepositoryOpenTest(t, "C:")
	f, _, old, candidate := snapshotRepositoryCandidateTest(t, r)
	// 真实发布建立旧代，后续仅本测试自有树可被读取或回收。
	published, err := r.Publish(context.Background(), old, candidate, f.body.dir)
	if err != nil {
		t.Fatal(err)
	}
	current := published
	current.Index++
	current.Generation = [16]byte{0x52}
	current.State.Name = SnapshotStateName(current.Generation)
	if err := f.s.ApplyNoop(raftpb.Entry{Index: current.Index, Term: current.Term}); err != nil {
		t.Fatal(err)
	}
	rows := sfRows(t, f.s)
	statePath, err := r.StateCandidatePath(current.Generation)
	if err != nil {
		t.Fatal(err)
	}
	check, err := WriteStateSnapshotFile(context.Background(), statePath, f.s.identity, rows, DefaultStateSnapshotFileLimits())
	if err != nil {
		t.Fatal(err)
	}
	current.State.Size, current.State.Checksum = check.Size, check.Checksum
	current, err = r.Publish(context.Background(), current, statePath, f.body.dir)
	if err != nil {
		t.Fatal(err)
	}
	c := catalogFixture(t, DefaultBodyCatalogLimits())
	for _, body := range published.Bodies {
		if err := c.RegisterSealed(body); err != nil {
			t.Fatal(err)
		}
	}
	ids := make([][16]byte, len(published.Bodies))
	for i, body := range published.Bodies {
		ids[i] = body.SegmentID
	}
	root, err := c.Protect(BodyRootGeneration, ids)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.CheckGenerationRetirement(root); err != nil {
		t.Fatal(err)
	}
	// 旧代与当前锚点共享正文段：退休旧代必须删除其manifest与state，但保留共享正文与当前锚点。
	if err := r.RetireGeneration(context.Background(), published, snapshotMarker(current)); err != nil {
		t.Fatalf("旧代退休应成功，实得: %v", err)
	}
	if snapshotTestPathExists(t, testManifestPath(r, published)) {
		t.Fatal("退休后旧代manifest仍存活")
	}
	if snapshotTestPathExists(t, r.StatePath(published.Generation)) {
		t.Fatal("退休后旧代state仍存活")
	}
	if !snapshotTestPathExists(t, testManifestPath(r, current)) {
		t.Fatal("退休误删当前锚点manifest")
	}
	if !snapshotTestPathExists(t, r.StatePath(current.Generation)) {
		t.Fatal("退休误删当前锚点state")
	}
	for _, body := range published.Bodies {
		if !snapshotTestPathExists(t, r.BodyPath(body.SegmentID)) {
			t.Fatal("退休误删被当前锚点共享的正文段")
		}
	}
	// 幂等重放：manifest已消失，state/retired残留亦不报错，且不得改动幸存文件。
	if err := r.RetireGeneration(context.Background(), published, snapshotMarker(current)); err != nil {
		t.Fatalf("退休重放应幂等成功，实得: %v", err)
	}
	if !snapshotTestPathExists(t, testManifestPath(r, current)) || !snapshotTestPathExists(t, r.StatePath(current.Generation)) {
		t.Fatal("重放破坏当前锚点")
	}
	// RetireGeneration仅做仓库耐久删除，不触及catalog根：根仍在，需由分区层releaseGenerationRoot释放。
	if members, err := c.Members(root); err != nil || len(members) != 1 || members[0] != ids[0] {
		t.Fatalf("退休擅自释放generation根: %v %v", members, err)
	}
	// 当前代权威正文坏时，必须先校验拒绝，不得静默退休。
	badGen := current
	badGen.Index++
	badGen.Generation = [16]byte{0x53}
	badGen.State.Name = SnapshotStateName(badGen.Generation)
	if err := f.s.ApplyNoop(raftpb.Entry{Index: badGen.Index, Term: badGen.Term}); err != nil {
		t.Fatal(err)
	}
	rows = sfRows(t, f.s)
	statePath, err = r.StateCandidatePath(badGen.Generation)
	if err != nil {
		t.Fatal(err)
	}
	check, err = WriteStateSnapshotFile(context.Background(), statePath, f.s.identity, rows, DefaultStateSnapshotFileLimits())
	if err != nil {
		t.Fatal(err)
	}
	badGen.State.Size, badGen.State.Checksum = check.Size, check.Checksum
	badGen, err = r.Publish(context.Background(), badGen, statePath, f.body.dir)
	if err != nil {
		t.Fatal(err)
	}
	path := r.BodyPath(current.Bodies[0].SegmentID)
	data := bodyGCFileBytes(t, path)
	data[len(data)-1] ^= 1
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	// 以badGen为锚点退休current：current正文已坏，ReadGeneration(*latest)必须先校验拒绝。
	if err := r.RetireGeneration(context.Background(), current, snapshotMarker(badGen)); err == nil {
		t.Fatal("坏恢复链退休未先校验拒绝")
	}
	if !bytes.Equal(data, bodyGCFileBytes(t, path)) {
		t.Fatal("坏恢复链证据改变")
	}
}

// testManifestPath推导某manifest的规范manifest文件路径（仅测试用）。
func testManifestPath(r *SnapshotRepository, m SnapshotManifest) string {
	key, err := SnapshotLookupKey(m.Scope, m.Index, m.Term, m.ConfState)
	if err != nil {
		return ""
	}
	return filepath.Join(r.manifests, key+".manifest")
}

// testRetiredManifestPath推导候选退休提交后的.retired-残留manifest路径。
func testRetiredManifestPath(r *SnapshotRepository, m SnapshotManifest) string {
	key, _ := SnapshotLookupKey(m.Scope, m.Index, m.Term, m.ConfState)
	return filepath.Join(r.manifests, retiredManifestPrefix+key+".manifest")
}

// freshRetirementGenerations建立两个共享正文段的代际：published（旧）与current（当前锚点）。
func freshRetirementGenerations(t *testing.T) (*SnapshotRepository, SnapshotManifest, SnapshotManifest) {
	t.Helper()
	_, r := snapshotRepositoryOpenTest(t, "C:")
	ctx := context.Background()
	f, _, old, candidate := snapshotRepositoryCandidateTest(t, r)
	published, err := r.Publish(ctx, old, candidate, f.body.dir)
	if err != nil {
		t.Fatal(err)
	}
	current := published
	current.Index++
	current.Generation = [16]byte{0x52}
	current.State.Name = SnapshotStateName(current.Generation)
	if err := f.s.ApplyNoop(raftpb.Entry{Index: current.Index, Term: current.Term}); err != nil {
		t.Fatal(err)
	}
	rows := sfRows(t, f.s)
	statePath, err := r.StateCandidatePath(current.Generation)
	if err != nil {
		t.Fatal(err)
	}
	check, err := WriteStateSnapshotFile(ctx, statePath, f.s.identity, rows, DefaultStateSnapshotFileLimits())
	if err != nil {
		t.Fatal(err)
	}
	current.State.Size, current.State.Checksum = check.Size, check.Checksum
	current, err = r.Publish(ctx, current, statePath, f.body.dir)
	if err != nil {
		t.Fatal(err)
	}
	return r, published, current
}

func TestSnapshotRetirementReplayCannotRemoveAnotherGeneration(t *testing.T) {
	for _, marked := range []bool{false, true} {
		name := "已完成"
		if marked {
			name = "已改名"
		}
		t.Run(name, func(t *testing.T) {
			r, old, current := freshRetirementGenerations(t)
			ctx := context.Background()
			if marked {
				if err := os.Rename(testManifestPath(r, old), testRetiredManifestPath(r, old)); err != nil {
					t.Fatal(err)
				}
			} else if err := r.RetireGeneration(ctx, old, snapshotMarker(current)); err != nil {
				t.Fatal(err)
			}
			// 保留旧索引，却误传了恢复锚点的代号与状态描述。
			wrong := old
			wrong.Generation, wrong.State = current.Generation, current.State
			err := r.RetireGeneration(ctx, wrong, snapshotMarker(current))
			if !errors.Is(err, ErrSnapshotConflict) {
				t.Errorf("不匹配的重放应拒绝，实际为 %v", err)
			}
			if _, err := r.ReadGeneration(ctx, current); err != nil {
				t.Fatalf("重放破坏了当前恢复锚点 %v", err)
			}
			if marked && (!snapshotTestPathExists(t, testRetiredManifestPath(r, old)) || !snapshotTestPathExists(t, r.StatePath(old.Generation))) {
				t.Fatal("拒绝错误重放时丢失了旧代的恢复材料")
			}
			if err := r.RetireGeneration(ctx, old, snapshotMarker(current)); err != nil {
				t.Fatalf("合法重放失败 %v", err)
			}
		})
	}
}

func TestSnapshotRetirementResidueCleanupReplay(t *testing.T) {
	r, published, current := freshRetirementGenerations(t)
	// 模拟崩溃：候选manifest已rename到.retired-，但state与残留尚未清理。
	if err := os.Rename(testManifestPath(r, published), testRetiredManifestPath(r, published)); err != nil {
		t.Fatal(err)
	}
	if !snapshotTestPathExists(t, r.StatePath(published.Generation)) {
		t.Fatal("构造前置失败：候选state应仍在")
	}
	if err := r.RetireGeneration(context.Background(), published, snapshotMarker(current)); err != nil {
		t.Fatalf("崩溃重放退休失败: %v", err)
	}
	if snapshotTestPathExists(t, testRetiredManifestPath(r, published)) {
		t.Fatal("退休后.retired-残留未清理")
	}
	if snapshotTestPathExists(t, r.StatePath(published.Generation)) {
		t.Fatal("退休后候选state未删除")
	}
	if !snapshotTestPathExists(t, testManifestPath(r, current)) || !snapshotTestPathExists(t, r.StatePath(current.Generation)) {
		t.Fatal("重放破坏当前锚点")
	}
}

func TestSnapshotRetirementOrphanBodyRemoved(t *testing.T) {
	r, published, current := freshRetirementGenerations(t)
	// 合法命名与尺寸、但不被任何存活manifest引用的孤儿段，退休须删除它。
	var orphanID [16]byte
	for i := range orphanID {
		orphanID[i] = byte(0xa0 + i)
	}
	orphanPath := filepath.Join(r.bodies, segmentFilename(orphanID))
	if err := os.WriteFile(orphanPath, make([]byte, bodyHeaderSize+8), 0600); err != nil {
		t.Fatal(err)
	}
	// .tmp-前缀临时文件既被inventory跳过，也被退休清理跳过，必须原样保留。
	tmpPath := filepath.Join(r.bodies, ".tmp-not-yet")
	if err := os.WriteFile(tmpPath, make([]byte, bodyHeaderSize+8), 0600); err != nil {
		t.Fatal(err)
	}
	if err := r.RetireGeneration(context.Background(), published, snapshotMarker(current)); err != nil {
		t.Fatalf("退休失败: %v", err)
	}
	if snapshotTestPathExists(t, orphanPath) {
		t.Fatal("孤儿正文段未被清理")
	}
	if !snapshotTestPathExists(t, tmpPath) {
		t.Fatal("退休误删.tmp-临时文件")
	}
	for _, body := range current.Bodies {
		if !snapshotTestPathExists(t, r.BodyPath(body.SegmentID)) {
			t.Fatal("退休误删存活引用的正文段")
		}
	}
}

func TestSnapshotRetirementCrashInjection(t *testing.T) {
	injected := errors.New("注入退休失败")
	wrapped := func(err error) bool { return err != nil && errors.Is(err, ErrWALSnapshotUnknown) }

	// rename提交点失败：候选manifest与state必须保持原样。
	t.Run("rename", func(t *testing.T) {
		r, published, _ := freshRetirementGenerations(t)
		ops := snapshotRetirementOps{
			rename: func(context.Context, string, string) error { return injected },
			remove: func(string) error { t.Error("rename失败后不应删除"); return injected },
			fsync:  func(string) error { return nil },
		}
		err := r.retireGenerationFiles(context.Background(), ops, published, testManifestPath(r, published), testRetiredManifestPath(r, published), true, false)
		if !wrapped(err) {
			t.Fatalf("rename注入未包装ErrWALSnapshotUnknown: %v", err)
		}
		if !snapshotTestPathExists(t, testManifestPath(r, published)) || !snapshotTestPathExists(t, r.StatePath(published.Generation)) {
			t.Fatal("rename失败改变了文件")
		}
	})
	// 提交后state删除失败：retired残留必须保留以便重放续删。
	t.Run("remove", func(t *testing.T) {
		r, published, _ := freshRetirementGenerations(t)
		ops := snapshotRetirementOps{
			rename: func(_ context.Context, src, dst string) error { return os.Rename(src, dst) },
			remove: func(string) error { return injected },
			fsync:  func(string) error { return nil },
		}
		err := r.retireGenerationFiles(context.Background(), ops, published, testManifestPath(r, published), testRetiredManifestPath(r, published), true, false)
		if !wrapped(err) {
			t.Fatalf("remove注入未包装: %v", err)
		}
		if snapshotTestPathExists(t, testManifestPath(r, published)) {
			t.Fatal("提交后候选manifest应已移走")
		}
		if !snapshotTestPathExists(t, testRetiredManifestPath(r, published)) {
			t.Fatal("提交点retired残留应保留")
		}
	})
	// 目录耐久屏障失败：退休不得报成功。
	t.Run("fsync", func(t *testing.T) {
		r, published, _ := freshRetirementGenerations(t)
		if err := os.Rename(testManifestPath(r, published), testRetiredManifestPath(r, published)); err != nil {
			t.Fatal(err)
		}
		ops := snapshotRetirementOps{
			rename: func(context.Context, string, string) error { t.Error("已提交重放不应rename"); return injected },
			remove: func(string) error { return nil },
			fsync:  func(string) error { return injected },
		}
		err := r.retireGenerationFiles(context.Background(), ops, published, testManifestPath(r, published), testRetiredManifestPath(r, published), false, true)
		if !wrapped(err) || !errors.Is(err, injected) {
			t.Fatalf("fsync注入未包装: %v", err)
		}
	})
	// 默认管线在注入失败后仍可完成真实退休。
	t.Run("replay", func(t *testing.T) {
		r, published, current := freshRetirementGenerations(t)
		if err := r.RetireGeneration(context.Background(), published, snapshotMarker(current)); err != nil {
			t.Fatalf("真实退休应成功: %v", err)
		}
		if snapshotTestPathExists(t, testManifestPath(r, published)) || snapshotTestPathExists(t, r.StatePath(published.Generation)) {
			t.Fatal("真实退休未清理候选")
		}
	})
}

func TestSnapshotRetirementReplayRequiresReadableAnchor(t *testing.T) {
	r, old, current := freshRetirementGenerations(t)
	// 模拟重放时旧清单已消失，当前恢复清单也无法找到。
	for _, m := range []SnapshotManifest{old, current} {
		if err := os.Remove(testManifestPath(r, m)); err != nil {
			t.Fatal(err)
		}
	}
	state := r.StatePath(old.Generation)
	body := r.BodyPath(current.Bodies[0].SegmentID)
	oldState := bodyGCFileBytes(t, state)
	currentBody := bodyGCFileBytes(t, body)
	if err := r.RetireGeneration(context.Background(), old, snapshotMarker(current)); !errors.Is(err, ErrSnapshotMissing) {
		t.Fatalf("缺失恢复锚点时应终止退休: %v", err)
	}
	if !bytes.Equal(oldState, bodyGCFileBytes(t, state)) || !bytes.Equal(currentBody, bodyGCFileBytes(t, body)) {
		t.Fatal("未能验证恢复锚点时改变了状态或正文")
	}
}

func snapshotTestPathExists(t *testing.T, path string) bool {
	t.Helper()
	exists, err := snapshotPathExists(path)
	if err != nil {
		t.Fatal(err)
	}
	return exists
}

func TestSnapshotRetirementResumeAfterProcessExit(t *testing.T) {
	const child = "RIVETMQ_TEST_RETIREMENT_CRASH"
	const crashExit = 79
	ctx := context.Background()
	if root := os.Getenv(child); root != "" {
		d, err := OpenDirectory(root, validIdentity())
		if err != nil {
			t.Fatal(err)
		}
		r, err := OpenSnapshotRepository(d, DefaultSnapshotRepositoryLimits())
		if err != nil {
			t.Fatal(err)
		}
		candidates, err := r.Candidates(ctx)
		if err != nil || len(candidates) != 2 {
			t.Fatal("子进程未见两个存活代", err)
		}
		var old SnapshotManifest
		for _, c := range candidates {
			m, err := DecodeSnapshotManifest(c.Manifest)
			if err != nil {
				t.Fatal(err)
			}
			if old.Index == 0 || m.Index < old.Index {
				old = m
			}
		}
		// 沿真实管线耐久改名，第一次删除前强制退出，不执行任何延迟关闭。
		ops := defaultSnapshotRetirementOps(r)
		ops.remove = func(string) error {
			os.Exit(crashExit)
			return nil
		}
		t.Fatal(r.retireGenerationFiles(ctx, ops, old, testManifestPath(r, old), testRetiredManifestPath(r, old), true, false))
	}

	r, old, current := freshRetirementGenerations(t)
	root := r.directory.root
	if err := r.directory.Close(); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestSnapshotRetirementResumeAfterProcessExit$")
	cmd.Env = append(os.Environ(), child+"="+root)
	output, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != crashExit {
		t.Fatalf("子进程未在改名后退出: %v %s", err, output)
	}
	d, err := OpenDirectory(root, validIdentity())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := d.Close(); err != nil {
			t.Error(err)
		}
	})
	limits := DefaultSnapshotRepositoryLimits()
	limits.MaxGenerations = 2
	r, err = OpenSnapshotRepository(d, limits)
	if err != nil {
		t.Fatal(err)
	}
	state, marker := r.StatePath(old.Generation), testRetiredManifestPath(r, old)
	if !snapshotTestPathExists(t, state) || !snapshotTestPathExists(t, marker) || snapshotTestPathExists(t, testManifestPath(r, old)) {
		t.Fatal("重开后未保留退役提交点和旧状态")
	}
	if err := r.validateAdditionalGenerationBudget(ctx); !errors.Is(err, ErrSnapshotRepositoryLimit) {
		t.Fatal("遗留状态未占满预算", err)
	}
	for i := 0; i < 2; i++ {
		if err := r.ResumeRetirements(ctx, snapshotMarker(current)); err != nil {
			t.Fatal(err)
		}
		if snapshotTestPathExists(t, state) || snapshotTestPathExists(t, marker) {
			t.Fatal("重放未清理旧状态与退役标记")
		}
		if err := r.validateAdditionalGenerationBudget(ctx); err != nil {
			t.Fatal("代数预算未恢复", err)
		}
		if _, err := r.ReadGeneration(ctx, current); err != nil {
			t.Fatal("锚点或共享正文受损", err)
		}
	}
}

func TestSnapshotRetirementResumeProtectsReadersAndEvidence(t *testing.T) {
	r, old, current := freshRetirementGenerations(t)
	ctx := context.Background()
	anchor := snapshotMarker(current)
	reader, err := r.OpenExport(ctx, old)
	if err != nil {
		t.Fatal(err)
	}
	marker := testRetiredManifestPath(r, old)
	if err := r.durableRetireManifest(ctx, testManifestPath(r, old), marker); err != nil {
		t.Fatal(err)
	}
	if err := r.ResumeRetirements(ctx, anchor); !errors.Is(err, ErrBodyCatalogHeld) {
		t.Fatal("未保护已打开的快照导出", err)
	}
	if _, err := reader.ReadAt(ctx, SnapshotFileID{Kind: SnapshotFileState, ID: old.Generation}, make([]byte, 8), 0); err != nil {
		t.Fatal(err)
	}
	if err := reader.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if err := r.ResumeRetirements(ctx, walpb.Snapshot{}); !errors.Is(err, ErrSnapshotRetirementArgument) {
		t.Fatal("接受了零锚点", err)
	}
	missing := anchor
	missing.Index++
	if err := r.ResumeRetirements(ctx, missing); !errors.Is(err, ErrSnapshotMissing) {
		t.Fatal("接受了缺失的锚点", err)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if err := r.ResumeRetirements(canceled, anchor); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	state := r.StatePath(old.Generation)
	for _, path := range []string{marker, state, r.StatePath(current.Generation), r.BodyPath(current.Bodies[0].SegmentID)} {
		data := bodyGCFileBytes(t, path)
		bad := bytes.Clone(data)
		bad[len(bad)-1] ^= 1
		if err := os.WriteFile(path, bad, 0600); err != nil {
			t.Fatal(err)
		}
		if err := r.ResumeRetirements(ctx, anchor); err == nil {
			t.Fatal("内容损坏仍清理", path)
		}
		if !bytes.Equal(bodyGCFileBytes(t, path), bad) || !snapshotTestPathExists(t, state) || !snapshotTestPathExists(t, marker) {
			t.Fatal("内容损坏时改变证据", path)
		}
		if err := os.WriteFile(path, data, 0600); err != nil {
			t.Fatal(err)
		}
	}
	// 即使重新编码通过校验，也不能让旧标记指向存活代的状态。
	alias := old
	alias.Generation, alias.State = current.Generation, current.State
	data, err := EncodeSnapshotManifest(alias)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(marker, data, 0600); err != nil {
		t.Fatal(err)
	}
	if err := r.ResumeRetirements(ctx, anchor); !errors.Is(err, ErrSnapshotConflict) {
		t.Fatal("未拒绝代际冲突", err)
	}
	if _, err := r.ReadGeneration(ctx, current); err != nil {
		t.Fatal(err)
	}
}

func TestSnapshotRetirementResumeAfterStateRemoval(t *testing.T) {
	r, old, current := freshRetirementGenerations(t)
	ctx := context.Background()
	addSegment := func(id [16]byte) SnapshotBody {
		data := append(makeBodyHeader(old.Scope.PartitionUID, id), bodyVerifyRecord(1, 0, []byte("旧正文"))...)
		if err := os.WriteFile(r.BodyPath(id), data, 0600); err != nil {
			t.Fatal(err)
		}
		return SnapshotBody{SegmentID: id, Size: uint64(len(data)), Checksum: sha256.Sum256(data)}
	}
	private := addSegment([16]byte{0x21})
	unrelated := addSegment([16]byte{0x22})
	old.Bodies = append(old.Bodies, private)
	data, err := EncodeSnapshotManifest(old)
	if err != nil {
		t.Fatal(err)
	}
	marker := testRetiredManifestPath(r, old)
	if err := os.WriteFile(marker, data, 0600); err != nil {
		t.Fatal(err)
	}
	// 存活键与退役键并存时不得继续，哪怕两个清单都能通过各自的内容校验。
	if err := r.ResumeRetirements(ctx, snapshotMarker(current)); !errors.Is(err, ErrSnapshotConflict) {
		t.Fatal("未拒绝存活同键", err)
	}
	for _, path := range []string{testManifestPath(r, old), r.StatePath(old.Generation)} {
		if err := durableRemoveFile(path); err != nil {
			t.Fatal(err)
		}
	}
	// 状态已删，不能再靠旧状态验证正文。正文自身合法但与旧标记不符时必须保留。
	privatePath := r.BodyPath(private.SegmentID)
	before := bodyGCFileBytes(t, privatePath)
	replaced := append(makeBodyHeader(old.Scope.PartitionUID, private.SegmentID), bodyVerifyRecord(1, 0, []byte("新正文"))...)
	if err := os.WriteFile(privatePath, replaced, 0600); err != nil {
		t.Fatal(err)
	}
	if err := r.ResumeRetirements(ctx, snapshotMarker(current)); !errors.Is(err, ErrSnapshotConflict) {
		t.Fatal("未拒绝替换过的合法段", err)
	}
	if !snapshotTestPathExists(t, marker) || !bytes.Equal(bodyGCFileBytes(t, privatePath), replaced) {
		t.Fatal("正文不匹配时改变证据")
	}
	if err := os.WriteFile(privatePath, before, 0600); err != nil {
		t.Fatal(err)
	}
	if err := r.ResumeRetirements(ctx, snapshotMarker(current)); err != nil {
		t.Fatal(err)
	}
	if snapshotTestPathExists(t, marker) || snapshotTestPathExists(t, r.BodyPath(private.SegmentID)) ||
		!snapshotTestPathExists(t, r.BodyPath(unrelated.SegmentID)) {
		t.Fatal("未精确回收已退役的私有段")
	}
	if _, err := r.ReadGeneration(ctx, current); err != nil {
		t.Fatal("共享正文受损", err)
	}
}
