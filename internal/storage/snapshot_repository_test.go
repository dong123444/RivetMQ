//go:build (windows || linux) && amd64

package storage

import (
	"context"
	"errors"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"testing"

	"go.etcd.io/raft/v3/raftpb"
)

func snapshotRepositoryTestRoot(t *testing.T, drive string) string {
	t.Helper()
	if runtime.GOOS != "windows" {
		return t.TempDir()
	}
	if drive == "C:" {
		dir := t.TempDir()
		if filepath.VolumeName(dir) != drive {
			t.Fatalf("系统临时目录卷不是%s: %s", drive, dir)
		}
		return dir
	}
	return snapshotRepositoryOwnTemp(t, snapshotRepositoryProjectRoot(t))
}

func snapshotRepositoryProjectRoot(t *testing.T) string {
	t.Helper()
	wd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	root := filepath.Clean(filepath.Join(wd, "..", ".."))
	if _, err := os.Stat(filepath.Join(root, "go.mod")); err != nil {
		t.Fatalf("未从storage工作目录定位项目根: %v", err)
	}
	return root
}

func snapshotRepositoryOwnTemp(t *testing.T, root string) string {
	t.Helper()
	dir, err := os.MkdirTemp(root, ".snapshot-repository-test-")
	if err != nil {
		t.Fatal(err)
	}
	abs, err := filepath.Abs(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		resolvedRoot, rootErr := filepath.EvalSymlinks(root)
		if rootErr != nil {
			t.Error(rootErr)
			return
		}
		resolvedDir, dirErr := filepath.EvalSymlinks(abs)
		if dirErr != nil {
			t.Error(dirErr)
			return
		}
		rel, relErr := filepath.Rel(resolvedRoot, resolvedDir)
		if relErr != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || !strings.HasPrefix(filepath.Base(resolvedDir), ".snapshot-repository-test-") {
			t.Errorf("拒绝清理非本测试目录 rel=%q path=%q", rel, resolvedDir)
			return
		}
		if err := os.RemoveAll(resolvedDir); err != nil {
			t.Error("自建目录清理失败", err)
		}
	})
	return abs
}

func snapshotProbeOpen(path string) error {
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	return f.Close()
}

func snapshotRepositoryOpenTest(t *testing.T, drive string) (*Directory, *SnapshotRepository) {
	t.Helper()
	root := snapshotRepositoryTestRoot(t, drive)
	dir, err := OpenDirectory(root, validIdentity())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := dir.Close(); err != nil {
			t.Error(err)
		}
	})
	repo, err := OpenSnapshotRepository(dir, DefaultSnapshotRepositoryLimits())
	if err != nil {
		t.Fatal(err)
	}
	return dir, repo
}

func snapshotRepositoryCandidateTest(t *testing.T, repo *SnapshotRepository) (*stateRowsFixture, StateSnapshotRows, SnapshotManifest, string) {
	t.Helper()
	f := stateRowsFull(t)
	rows := sfRows(t, f.s)
	segmentID, err := f.body.CutForSnapshot()
	if err != nil || segmentID == ([16]byte{}) {
		t.Fatalf("正文段切分失败: %x %v", segmentID, err)
	}
	bodyCheck, err := f.body.SealSegment(f.s.identity.Scope, segmentID, rows.BodyRefs, DefaultBodyVerifyLimits())
	if err != nil {
		t.Fatal(err)
	}
	generation := [16]byte{0x51}
	candidate, err := repo.StateCandidatePath(generation)
	if err != nil {
		t.Fatal(err)
	}
	stateCheck, err := WriteStateSnapshotFile(context.Background(), candidate, f.s.identity, rows, DefaultStateSnapshotFileLimits())
	if err != nil {
		t.Fatal(err)
	}
	manifest := SnapshotManifest{
		FormatVersion: snapshotFormatVersion,
		Scope:         f.s.identity.Scope,
		Generation:    generation,
		Index:         rows.Info.Meta.AppliedIndex,
		Term:          rows.Info.Meta.AppliedTerm,
		ConfState:     rows.Info.Meta.ConfState,
		State: SnapshotFile{
			Name: SnapshotStateName(generation), Size: stateCheck.Size, Checksum: stateCheck.Checksum,
		},
		Bodies: []SnapshotBody{bodyCheck.Descriptor},
	}
	return f, rows, manifest, candidate
}

func TestSnapshotRepositoryLimitsAndPathNames(t *testing.T) {
	limits := DefaultSnapshotRepositoryLimits()
	if limits.MaxGenerations != 64 || limits.MaxBodyBytes != 1<<30 || limits.State != DefaultStateSnapshotFileLimits() || limits.Body != DefaultBodyVerifyLimits() {
		t.Fatalf("默认仓库预算错误: %+v", limits)
	}
	for _, generationCount := range []int{1, snapshotRepositoryMaxGenerations} {
		candidate := limits
		candidate.MaxGenerations = generationCount
		if err := validateSnapshotRepositoryLimits(candidate); err != nil {
			t.Fatalf("合法代数边界被拒绝: %d %v", generationCount, err)
		}
	}
	for _, bodyBytes := range []uint64{snapshotRepositoryMinBodyBytes, snapshotRepositoryMaxBodyBytes} {
		candidate := limits
		candidate.MaxBodyBytes = bodyBytes
		if err := validateSnapshotRepositoryLimits(candidate); err != nil {
			t.Fatalf("合法正文总预算边界被拒绝: %d %v", bodyBytes, err)
		}
	}
	for _, candidate := range []SnapshotRepositoryLimits{
		{State: limits.State, Body: limits.Body, MaxGenerations: 0, MaxBodyBytes: limits.MaxBodyBytes},
		{State: limits.State, Body: limits.Body, MaxGenerations: snapshotRepositoryMaxGenerations + 1, MaxBodyBytes: limits.MaxBodyBytes},
		{State: limits.State, Body: limits.Body, MaxGenerations: limits.MaxGenerations, MaxBodyBytes: snapshotRepositoryMinBodyBytes - 1},
		{State: limits.State, Body: limits.Body, MaxGenerations: limits.MaxGenerations, MaxBodyBytes: snapshotRepositoryMaxBodyBytes + 1},
	} {
		if err := validateSnapshotRepositoryLimits(candidate); err == nil {
			t.Fatalf("非法仓库预算被接受: %+v", candidate)
		}
	}
	var id [16]byte
	id[15] = 0xab
	repo := &SnapshotRepository{directory: &Directory{root: `C:\data`}, states: `C:\data\snapshots\states`, bodies: `C:\data\snapshots\bodies`}
	candidate, err := repo.StateCandidatePath(id)
	if err != nil || candidate != filepath.Join(repo.states, ".tmp-000000000000000000000000000000ab.state") {
		t.Fatalf("候选 state 路径错误: %s %v", candidate, err)
	}
	if got := repo.StatePath(id); got != filepath.Join(repo.states, SnapshotStateName(id)) {
		t.Fatalf("canonical state 路径错误: %s", got)
	}
	if got := repo.BodyPath(id); got != filepath.Join(repo.bodies, segmentFilename(id)) {
		t.Fatalf("canonical body 路径错误: %s", got)
	}
	if _, err := repo.StateCandidatePath([16]byte{}); !errors.Is(err, ErrSnapshotRepositoryArgument) || repo.StatePath([16]byte{}) != "" || repo.BodyPath([16]byte{}) != "" {
		t.Fatalf("零ID路径未拒绝: %v", err)
	}
	if _, err := snapshotRepositoryBodyBudget(limits, []SnapshotBody{{Size: math.MaxUint64}, {Size: 1}}); !errors.Is(err, ErrSnapshotRepositoryLimit) {
		t.Fatalf("正文累加溢出未拒绝: %v", err)
	}
}

func TestSnapshotRepositoryOpenLookupAndCandidates(t *testing.T) {
	for _, drive := range []string{"C:", "D:"} {
		t.Run(drive, func(t *testing.T) {
			_, repo := snapshotRepositoryOpenTest(t, drive)
			if got, err := repo.Lookup(context.Background(), 10, 1, raftpb.ConfState{Voters: []uint64{1}}); err != nil || got != nil {
				t.Fatalf("不存在的lookup应返回nil: %+v %v", got, err)
			}
			candidates, err := repo.Candidates(context.Background())
			if err != nil || len(candidates) != 0 {
				t.Fatalf("空仓库候选错误: %+v %v", candidates, err)
			}
			if _, err := OpenSnapshotRepository(nil, DefaultSnapshotRepositoryLimits()); !errors.Is(err, ErrSnapshotRepositoryArgument) {
				t.Fatalf("nil Directory未拒绝: %v", err)
			}
		})
	}
}

func TestSnapshotRepositoryPublishDeduplicatesBodyAndRejectsConflictingLookup(t *testing.T) {
	_, repo := snapshotRepositoryOpenTest(t, "D:")
	f, rows, manifest, candidate := snapshotRepositoryCandidateTest(t, repo)
	defer func() {
		_ = f.s.Close()
		_ = f.body.Close()
	}()
	published, err := repo.Publish(context.Background(), manifest, candidate, f.body.dir)
	if err != nil || !reflect.DeepEqual(published, manifest) {
		t.Fatalf("generation发布失败: %+v %v", published, err)
	}
	statePath := repo.StatePath(manifest.Generation)
	bodyPath := repo.BodyPath(manifest.Bodies[0].SegmentID)
	bodyInfo, err := os.Stat(bodyPath)
	if err != nil {
		t.Fatal(err)
	}
	bodyBytes, err := os.ReadFile(bodyPath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = os.Stat(statePath); err != nil {
		t.Fatal(err)
	}
	if _, err = os.Stat(bodyPath); err != nil {
		t.Fatal(err)
	}
	if err = snapshotProbeOpen(statePath); err != nil {
		t.Fatalf("state发布句柄未关闭: %v", err)
	}
	if err = snapshotProbeOpen(bodyPath); err != nil {
		t.Fatalf("正文发布句柄未关闭: %v", err)
	}
	if got, err := repo.Lookup(context.Background(), manifest.Index, manifest.Term, manifest.ConfState); err != nil || got == nil || !reflect.DeepEqual(*got, manifest) {
		t.Fatalf("发布后lookup不一致: %+v %v", got, err)
	}

	// 第二代复用同一不可变正文段，但推进状态锚点；已有正文必须逐字节复验后复用。
	rows.Info.Meta.AppliedIndex++
	secondID := [16]byte{0x52}
	secondPath, err := repo.StateCandidatePath(secondID)
	if err != nil {
		t.Fatal(err)
	}
	sfSetMeta(t, &rows)
	secondState, err := WriteStateSnapshotFile(context.Background(), secondPath, f.s.identity, rows, DefaultStateSnapshotFileLimits())
	if err != nil {
		t.Fatal(err)
	}
	second := manifest
	second.Generation = secondID
	second.Index = rows.Info.Meta.AppliedIndex
	second.State = SnapshotFile{Name: SnapshotStateName(secondID), Size: secondState.Size, Checksum: secondState.Checksum}
	published, err = repo.Publish(context.Background(), second, secondPath, f.body.dir)
	if err != nil || !reflect.DeepEqual(published, second) {
		t.Fatalf("第二代正文去重发布失败: %+v %v", published, err)
	}
	bodyInfoAfter, err := os.Stat(bodyPath)
	if err != nil || bodyInfoAfter == nil || !os.SameFile(bodyInfo, bodyInfoAfter) {
		t.Fatalf("相同SID正文未复用原canonical文件: %v", err)
	}
	bodyBytesAfter, err := os.ReadFile(bodyPath)
	if err != nil || !reflect.DeepEqual(bodyBytesAfter, bodyBytes) {
		t.Fatalf("正文去重改变了已有内容: %v", err)
	}
	if got, err := repo.Lookup(context.Background(), manifest.Index, manifest.Term, manifest.ConfState); err != nil || got == nil || got.Generation != manifest.Generation {
		t.Fatalf("同key查询发生错误: %+v %v", got, err)
	}
	conflict := manifest
	conflict.Generation = [16]byte{0x53}
	conflict.State.Name = SnapshotStateName(conflict.Generation)
	conflictPath, err := repo.StateCandidatePath(conflict.Generation)
	if err != nil {
		t.Fatal(err)
	}
	canonicalState, err := os.ReadFile(repo.StatePath(manifest.Generation))
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(conflictPath, canonicalState, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.Publish(context.Background(), conflict, conflictPath, f.body.dir); !errors.Is(err, ErrSnapshotRepositoryConflict) {
		t.Fatalf("同lookup key冲突未拒绝: %v", err)
	}
}

func TestSnapshotRepositoryCandidatesRejectUnknownAndCorruptLatest(t *testing.T) {
	_, repo := snapshotRepositoryOpenTest(t, "C:")
	f, _, manifest, candidate := snapshotRepositoryCandidateTest(t, repo)
	defer func() { _ = f.s.Close(); _ = f.body.Close() }()
	if _, err := repo.Publish(context.Background(), manifest, candidate, f.body.dir); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{".tmp-incomplete", "0123456789abcdef0123456789abcdef.manifest.retired"} {
		if err := os.WriteFile(filepath.Join(repo.manifests, name), []byte("incomplete or retired"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	candidates, err := repo.Candidates(context.Background())
	if err != nil || len(candidates) != 1 {
		t.Fatalf("临时或退休名称进入规范候选集合: %+v %v", candidates, err)
	}
	unknown := filepath.Join(repo.manifests, "operator-note.txt")
	if err := os.WriteFile(unknown, []byte("do not ignore"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.Candidates(context.Background()); !errors.Is(err, ErrSnapshotRepositoryFormat) {
		t.Fatalf("未知清单文件未拒绝: %v", err)
	}
	if err := os.Remove(unknown); err != nil {
		t.Fatal(err)
	}
	manifestPath := filepath.Join(repo.manifests, mustSnapshotLookupKey(t, manifest)+".manifest")
	if err := os.WriteFile(manifestPath, []byte("corrupt latest"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.Candidates(context.Background()); !errors.Is(err, ErrSnapshotRepositoryFormat) {
		t.Fatalf("最新损坏清单未报损坏: %v", err)
	}
}

func mustSnapshotLookupKey(t *testing.T, manifest SnapshotManifest) string {
	t.Helper()
	key, err := SnapshotLookupKey(manifest.Scope, manifest.Index, manifest.Term, manifest.ConfState)
	if err != nil {
		t.Fatal(err)
	}
	return key
}

func TestSnapshotRepositoryPublishCancellationAndExistingFiles(t *testing.T) {
	_, repo := snapshotRepositoryOpenTest(t, "D:")
	f, _, manifest, candidate := snapshotRepositoryCandidateTest(t, repo)
	defer func() { _ = f.s.Close(); _ = f.body.Close() }()
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := repo.Publish(cancelled, manifest, candidate, f.body.dir); !errors.Is(err, context.Canceled) {
		t.Fatalf("取消发布未保留context cause: %v", err)
	}
	if err := os.WriteFile(repo.StatePath(manifest.Generation), []byte("preserve existing canonical"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.Publish(context.Background(), manifest, candidate, f.body.dir); !errors.Is(err, ErrSnapshotRepositoryConflict) {
		t.Fatalf("已有canonical state被覆盖/接受: %v", err)
	}
	data, err := os.ReadFile(repo.StatePath(manifest.Generation))
	if err != nil || string(data) != "preserve existing canonical" {
		t.Fatalf("已有state文件未保留: %q %v", data, err)
	}
}

func TestSnapshotRepositoryPublishRespectsAggregateBodyBudget(t *testing.T) {
	dir, _ := snapshotRepositoryOpenTest(t, "D:")
	limits := DefaultSnapshotRepositoryLimits()
	limits.MaxBodyBytes = snapshotRepositoryMinBodyBytes
	limited, err := OpenSnapshotRepository(dir, limits)
	if err != nil {
		t.Fatal(err)
	}
	f, _, manifest, candidate := snapshotRepositoryCandidateTest(t, limited)
	defer func() { _ = f.s.Close(); _ = f.body.Close() }()
	if _, err := limited.Publish(context.Background(), manifest, candidate, f.body.dir); !errors.Is(err, ErrSnapshotRepositoryLimit) {
		t.Fatalf("总正文超过预算仍发布: %v", err)
	}
	if _, err := os.Lstat(limited.StatePath(manifest.Generation)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("预算拒绝后canonical state已创建: %v", err)
	}
}

func TestSnapshotRepositoryReceiveCopiesOriginalStateAndVerifiesBodies(t *testing.T) {
	_, source := snapshotRepositoryOpenTest(t, "C:")
	_, target := snapshotRepositoryOpenTest(t, "D:")
	f, _, manifest, candidate := snapshotRepositoryCandidateTest(t, source)
	defer func() { _ = f.s.Close(); _ = f.body.Close() }()
	if _, err := source.Publish(context.Background(), manifest, candidate, f.body.dir); err != nil {
		t.Fatal(err)
	}
	stateBytes, err := os.ReadFile(source.StatePath(manifest.Generation))
	if err != nil {
		t.Fatal(err)
	}
	progressed := false
	ctx := WithSnapshotProgress(context.Background(), func(string) error { progressed = true; return nil })
	got, err := target.Receive(ctx, source, manifest)
	if err != nil || !reflect.DeepEqual(got, manifest) {
		t.Fatalf("完整generation transfer失败: %+v %v", got, err)
	}
	if !progressed {
		t.Fatal("transfer复制真实数据时未发进度通知")
	}
	received, err := os.ReadFile(target.StatePath(manifest.Generation))
	if err != nil || !reflect.DeepEqual(received, stateBytes) {
		t.Fatalf("transfer未保留原state物理字节: %v", err)
	}
	if _, err := target.ReadGeneration(context.Background(), manifest); err != nil {
		t.Fatalf("接收端generation未完整复验: %v", err)
	}
}

func TestSnapshotRepositoryManifestCloseFailurePoisonsDirectoryAndKeepsCause(t *testing.T) {
	root := snapshotRepositoryTestRoot(t, "C:")
	dir, err := OpenDirectory(root, validIdentity())
	if err != nil {
		t.Fatal(err)
	}
	repo, err := OpenSnapshotRepository(dir, DefaultSnapshotRepositoryLimits())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := dir.Close(); err != nil {
			dir.mu.Lock()
			lock := dir.lock
			dir.lock = nil
			dir.mu.Unlock()
			if lock != nil {
				if closeErr := lock.Close(); closeErr != nil {
					t.Error(closeErr)
				}
			}
		}
	})
	cause := errors.New("repository manifest directory close failed")
	repo.closeFile = func(f *os.File) error { return errors.Join(f.Close(), cause) }
	got, err := repo.Candidates(context.Background())
	if got != nil || !errors.Is(err, cause) || !errors.Is(err, ErrSnapshotRepositoryUnknown) {
		t.Fatalf("close cause/unknown结果丢失: candidates=%v err=%v", got, err)
	}
	if _, err = dir.AcquireOperation(); !errors.Is(err, cause) {
		t.Fatalf("close不明未冻结目录guard: %v", err)
	}
}

func TestSnapshotRepositoryInventoryBodiesVerifiesCanonicalSegments(t *testing.T) {
	_, repo := snapshotRepositoryOpenTest(t, "D:")
	f, _, manifest, candidate := snapshotRepositoryCandidateTest(t, repo)
	defer func() { _ = f.s.Close(); _ = f.body.Close() }()
	if _, err := repo.Publish(context.Background(), manifest, candidate, f.body.dir); err != nil {
		t.Fatal(err)
	}
	bodies, err := repo.InventoryBodies(context.Background())
	if err != nil || !reflect.DeepEqual(bodies, manifest.Bodies) {
		t.Fatalf("canonical正文库存未逐段校验: got=%+v want=%+v err=%v", bodies, manifest.Bodies, err)
	}
}

func TestSnapshotRepositoryProgressPreservesBothPeers(t *testing.T) {
	var sourceCalls, targetCalls int
	sourceErr, targetErr := errors.New("来源进度拒绝"), errors.New("目标进度拒绝")
	ctx := WithSnapshotProgress(context.Background(), func(string) error { targetCalls++; return targetErr })
	ctx = WithSnapshotProgress(ctx, func(string) error { sourceCalls++; return sourceErr })
	err := snapshotRepositoryProgress(ctx, "body-copy")
	if sourceCalls != 1 || targetCalls != 1 || !errors.Is(err, sourceErr) || !errors.Is(err, targetErr) {
		t.Fatalf("嵌套来源/目标实际进度覆盖或吞cause: source=%d target=%d err=%v", sourceCalls, targetCalls, err)
	}
}

func TestSnapshotRepositoryGenerationBudgetRejectsBeforeCanonicalWrites(t *testing.T) {
	dir, _ := snapshotRepositoryOpenTest(t, "D:")
	limits := DefaultSnapshotRepositoryLimits()
	limits.MaxGenerations = 1
	repo, err := OpenSnapshotRepository(dir, limits)
	if err != nil {
		t.Fatal(err)
	}
	f, _, manifest, candidate := snapshotRepositoryCandidateTest(t, repo)
	defer func() {
		if e := f.s.Close(); e != nil {
			t.Error(e)
		}
		if e := f.body.Close(); e != nil {
			t.Error(e)
		}
	}()
	if _, err = repo.Publish(context.Background(), manifest, candidate, f.body.dir); err != nil {
		t.Fatal(err)
	}
	other, err := OpenSnapshotRepository(dir, limits)
	if err != nil {
		t.Fatal(err)
	}
	f.index++
	if err = f.s.ApplyNoop(raftpb.Entry{Index: f.index, Term: 1}); err != nil {
		t.Fatal(err)
	}
	rows := sfRows(t, f.s)
	next := manifest
	next.Generation = [16]byte{0x73}
	next.Index = rows.Info.Meta.AppliedIndex
	next.Term = rows.Info.Meta.AppliedTerm
	path, err := other.StateCandidatePath(next.Generation)
	if err != nil {
		t.Fatal(err)
	}
	check, err := WriteStateSnapshotFile(context.Background(), path, dir.Identity(), rows, limits.State)
	if err != nil {
		t.Fatal(err)
	}
	next.State = SnapshotFile{Name: SnapshotStateName(next.Generation), Size: check.Size, Checksum: check.Checksum}
	if _, err = other.Publish(context.Background(), next, path, f.body.dir); !errors.Is(err, ErrSnapshotRepositoryLimit) {
		t.Fatalf("第二实例越过generation预算: %v", err)
	}
	if _, err = os.Lstat(other.StatePath(next.Generation)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("容量拒绝之前已经创建规范state: %v", err)
	}
	if got, err := repo.Candidates(context.Background()); err != nil || len(got) != 1 {
		t.Fatalf("容量拒绝破坏原仓库资格: %v %v", got, err)
	}
}
