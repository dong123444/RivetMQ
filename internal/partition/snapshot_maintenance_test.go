package partition

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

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
