package storage

import (
	"bytes"
	"context"
	"errors"
	"os"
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
	before := make(map[string][]byte)
	for _, dir := range []string{r.states, r.manifests, r.bodies} {
		entries, err := os.ReadDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		for _, entry := range entries {
			path := filepath.Join(dir, entry.Name())
			before[path] = bodyGCFileBytes(t, path)
		}
	}
	if err := c.CheckGenerationRetirement(root); err != nil {
		t.Fatal(err)
	}
	if err := r.RetireGeneration(context.Background(), published, snapshotMarker(current)); !errors.Is(err, ErrSnapshotRetirementUnsupported) {
		t.Fatal("缺耐久移除证据仍成功退休", err)
	}
	if _, err := c.Members(root); err != nil {
		t.Fatal("退休拒绝释放generation root", err)
	}
	for path, data := range before {
		if !bytes.Equal(data, bodyGCFileBytes(t, path)) {
			t.Fatal("退休拒绝改变文件", path)
		}
	}
	// 当前代的权威正文坏时，必须拒绝校验，而不是以Unsupported掩盖坏锚点。
	path := r.BodyPath(current.Bodies[0].SegmentID)
	data := bodyGCFileBytes(t, path)
	data[len(data)-1] ^= 1
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	if err := r.RetireGeneration(context.Background(), published, snapshotMarker(current)); err == nil || errors.Is(err, ErrSnapshotRetirementUnsupported) {
		t.Fatal("坏完整链未先校验拒绝", err)
	}
	if !bytes.Equal(data, bodyGCFileBytes(t, path)) {
		t.Fatal("坏恢复链证据改变")
	}
}
