//go:build (windows || linux) && amd64

package storage

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func TestSnapshotRestoreImportsFullRowsBodiesAndLiveRoots(t *testing.T) {
	dir, repo := snapshotRepositoryOpenTest(t, "D:")
	f, wantRows, manifest, candidate := snapshotRepositoryCandidateTest(t, repo)
	defer func() { _ = f.s.Close(); _ = f.body.Close() }()
	if _, err := repo.Publish(context.Background(), manifest, candidate, f.body.dir); err != nil {
		t.Fatal(err)
	}
	originalState, err := os.ReadFile(repo.StatePath(manifest.Generation))
	if err != nil {
		t.Fatal(err)
	}
	originalBody, err := os.ReadFile(repo.BodyPath(manifest.Bodies[0].SegmentID))
	if err != nil {
		t.Fatal(err)
	}
	restoreState := filepath.Join(dir.RunDir(), "restored.state.db")
	restoreBodies := filepath.Join(dir.RunDir(), "restored-bodies")
	stores, err := repo.Restore(context.Background(), restoreState, restoreBodies, manifest, nil)
	if err != nil {
		liveStoresCleanup(t, stores)
		t.Fatal(err)
	}
	defer liveStoresCleanup(t, stores)
	if stores.State == nil || stores.Body == nil || stores.Catalog == nil || stores.State.liveRoots == nil || stores.Body.liveRoots != stores.State.liveRoots {
		t.Fatalf("恢复后stores/roots未完整绑定: %+v", stores)
	}
	if !stores.Catalog.Stats().Rebuilding {
		t.Fatal("单代Restore未提前声明全量generation roots已重建")
	}
	if got := sfRows(t, stores.State); !reflect.DeepEqual(got, wantRows) {
		t.Fatal("恢复后的state rows与已验证generation不一致")
	}
	roots := stores.State.liveRoots
	roots.mu.Lock()
	counts := make(map[[16]byte]uint64, len(roots.counts))
	for id, count := range roots.counts {
		counts[id] = count
	}
	writer, active := roots.writer, roots.active
	roots.mu.Unlock()
	if len(counts) != len(manifest.Bodies) || writer.sequence == 0 || active.sequence == 0 {
		t.Fatalf("恢复引用根没有安装: counts=%v writer=%+v active=%+v", counts, writer, active)
	}
	for _, body := range manifest.Bodies {
		wantCount := uint64(0)
		for _, ref := range wantRows.BodyRefs {
			if ref.SegmentID == body.SegmentID {
				wantCount++
			}
		}
		view, err := stores.Catalog.View(body.SegmentID)
		// Catalog.References计数的是保护边，activeRoot对每个SID只保一条；
		// 行引用的出现次数由liveBodyRoots.counts单独记录。
		if err != nil || !view.Sealed || view.References != 1 || counts[body.SegmentID] != wantCount {
			t.Fatalf("恢复的封存段/引用计数错误: body=%+v view=%+v count=%d err=%v", body, view, counts[body.SegmentID], err)
		}
	}
	if got, err := os.ReadFile(repo.StatePath(manifest.Generation)); err != nil || !reflect.DeepEqual(got, originalState) {
		t.Fatalf("恢复改写了仓库state: %v", err)
	}
	if got, err := os.ReadFile(repo.BodyPath(manifest.Bodies[0].SegmentID)); err != nil || !reflect.DeepEqual(got, originalBody) {
		t.Fatalf("恢复改写了仓库正文: %v", err)
	}
	if err := stores.State.Close(); err != nil {
		t.Fatal(err)
	}
	if err := snapshotProbeOpen(restoreState); err != nil {
		t.Fatalf("恢复返回时state仍被占用: %v", err)
	}
}

func TestSnapshotRestoreValidatesAgainAndPreservesExistingTargets(t *testing.T) {
	dir, repo := snapshotRepositoryOpenTest(t, "C:")
	f, _, manifest, candidate := snapshotRepositoryCandidateTest(t, repo)
	defer func() { _ = f.s.Close(); _ = f.body.Close() }()
	if _, err := repo.Publish(context.Background(), manifest, candidate, f.body.dir); err != nil {
		t.Fatal(err)
	}
	statePath := filepath.Join(dir.RunDir(), "occupied.state.db")
	bodyDir := filepath.Join(dir.RunDir(), "occupied-bodies")
	original := []byte("pre-existing state must survive")
	if err := os.WriteFile(statePath, original, 0600); err != nil {
		t.Fatal(err)
	}
	stores, err := repo.Restore(context.Background(), statePath, bodyDir, manifest, nil)
	if err == nil {
		liveStoresCleanup(t, stores)
		t.Fatal("恢复覆盖了已有state")
	}
	if !reflect.DeepEqual(stores, CatalogStores{}) {
		liveStoresCleanup(t, stores)
		t.Fatal("已有state拒绝后仍返回了部分资源")
	}
	got, readErr := os.ReadFile(statePath)
	if readErr != nil || !reflect.DeepEqual(got, original) {
		t.Fatalf("已有state内容被覆盖: %q %v", got, readErr)
	}
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	newState := filepath.Join(dir.RunDir(), "cancelled.state.db")
	newBodies := filepath.Join(dir.RunDir(), "cancelled-bodies")
	partial, cancelErr := repo.Restore(cancelled, newState, newBodies, manifest, nil)
	if !errors.Is(cancelErr, context.Canceled) || partial != (CatalogStores{}) {
		liveStoresCleanup(t, partial)
		t.Fatalf("预取消恢复错误: %+v %v", partial, cancelErr)
	}
	if _, err := os.Lstat(newState); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("取消恢复提前创建state: %v", err)
	}
}

func TestSnapshotRestoreRejectsCorruptGenerationWithoutCreatingRunFiles(t *testing.T) {
	dir, repo := snapshotRepositoryOpenTest(t, "D:")
	f, _, manifest, candidate := snapshotRepositoryCandidateTest(t, repo)
	defer func() { _ = f.s.Close(); _ = f.body.Close() }()
	if _, err := repo.Publish(context.Background(), manifest, candidate, f.body.dir); err != nil {
		t.Fatal(err)
	}
	path := repo.StatePath(manifest.Generation)
	file, err := os.OpenFile(path, os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = file.WriteAt([]byte("broken"), 0); err != nil {
		_ = file.Close()
		t.Fatal(err)
	}
	if err = file.Close(); err != nil {
		t.Fatal(err)
	}
	statePath := filepath.Join(dir.RunDir(), "must-not-exist.state.db")
	bodyDir := filepath.Join(dir.RunDir(), "must-not-exist-bodies")
	stores, err := repo.Restore(context.Background(), statePath, bodyDir, manifest, nil)
	if err == nil {
		liveStoresCleanup(t, stores)
		t.Fatal("损坏generation仍被恢复")
	}
	liveStoresCleanup(t, stores)
	if _, err := os.Lstat(statePath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("损坏数据导致新state残留: %v", err)
	}
	if entries, err := os.ReadDir(bodyDir); err == nil && len(entries) != 0 {
		t.Fatalf("损坏数据导致正文段导入: %v", entries)
	}
}

func TestSnapshotRestoreRejectsForgedOrUnstoredManifestBeforeRunWrites(t *testing.T) {
	dir, repo := snapshotRepositoryOpenTest(t, "C:")
	f, _, manifest, candidate := snapshotRepositoryCandidateTest(t, repo)
	defer func() { _ = f.s.Close(); _ = f.body.Close() }()
	if _, err := repo.Publish(context.Background(), manifest, candidate, f.body.dir); err != nil {
		t.Fatal(err)
	}
	for name, forged := range map[string]SnapshotManifest{
		"generation": func() SnapshotManifest {
			x := manifest
			x.Generation = [16]byte{0x77}
			x.State.Name = SnapshotStateName(x.Generation)
			return x
		}(),
		"state-name": func() SnapshotManifest { x := manifest; x.State.Name = "..\\escape.state"; return x }(),
	} {
		t.Run(name, func(t *testing.T) {
			state := filepath.Join(dir.RunDir(), name+".db")
			body := filepath.Join(dir.RunDir(), name+"-body")
			got, err := repo.Restore(context.Background(), state, body, forged, nil)
			if err == nil || got != (CatalogStores{}) {
				liveStoresCleanup(t, got)
				t.Fatalf("伪造manifest被接受: %+v %v", got, err)
			}
			if _, e := os.Lstat(state); !errors.Is(e, os.ErrNotExist) {
				t.Fatalf("验证前创建state: %v", e)
			}
			if _, e := os.Lstat(body); !errors.Is(e, os.ErrNotExist) {
				t.Fatalf("验证前创建body目录: %v", e)
			}
		})
	}
}
