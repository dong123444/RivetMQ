package storage

import (
	"errors"
	"math"
	"reflect"
	"testing"

	"github.com/dong123444/RivetMQ/internal/logcodec"
)

func catalogFixture(t *testing.T, limits BodyCatalogLimits) *BodyCatalog {
	t.Helper()
	c, err := NewBodyCatalog(logcodec.Scope{ClusterUID: "c", QueueUID: "q", OwnerGroupUID: "o", PartitionUID: "p"}, limits)
	if err != nil {
		t.Fatal(err)
	}
	return c
}
func catalogBody(n byte) SnapshotBody {
	return SnapshotBody{SegmentID: [16]byte{n}, Size: 92, Checksum: [32]byte{n}}
}
func catalogRegister(t *testing.T, c *BodyCatalog, n byte) [16]byte {
	t.Helper()
	body := catalogBody(n)
	if err := c.RegisterSealed(body); err != nil {
		t.Fatal(err)
	}
	return body.SegmentID
}
func catalogProtect(t *testing.T, c *BodyCatalog, kind BodyProtectionKind, ids ...[16]byte) BodyProtection {
	t.Helper()
	h, err := c.Protect(kind, ids)
	if err != nil {
		t.Fatal(err)
	}
	return h
}
func catalogRefs(t *testing.T, c *BodyCatalog, id [16]byte) uint64 {
	t.Helper()
	view, err := c.View(id)
	if err != nil {
		t.Fatal(err)
	}
	return view.References
}

func TestBodyCatalogSharedOwners(t *testing.T) {
	c := catalogFixture(t, DefaultBodyCatalogLimits())
	x := catalogRegister(t, c, 1)
	kinds := []BodyProtectionKind{BodyRootActiveState, BodyRootActiveState, BodyRootGeneration, BodyRootGeneration, BodyPinBuild, BodyPinReader, BodyPinTransfer, BodyPinCompaction, BodyPinClose}
	handles := make([]BodyProtection, len(kinds))
	for i, kind := range kinds {
		handles[i] = catalogProtect(t, c, kind, x)
	}
	if got := catalogRefs(t, c, x); got != uint64(len(kinds)) {
		t.Fatal(got)
	}
	if err := c.Release(handles[0]); err != nil {
		t.Fatal(err)
	}
	if got := catalogRefs(t, c, x); got != 8 {
		t.Fatalf("删除一个owner影响了其他owner: %d", got)
	}
	for _, i := range []int{2, 3, 8} {
		if err := c.Release(handles[i]); !errors.Is(err, ErrBodyCatalogHeld) {
			t.Fatalf("耐久根被普通释放: %v", err)
		}
	}
	if got := catalogRefs(t, c, x); got != 8 {
		t.Fatal(got)
	}
}

func TestBodyCatalogSetsAndOwnership(t *testing.T) {
	c := catalogFixture(t, DefaultBodyCatalogLimits())
	x := catalogRegister(t, c, 1)
	y := catalogRegister(t, c, 2)
	input := [][16]byte{y, x, x}
	before := append([][16]byte(nil), input...)
	h := catalogProtect(t, c, BodyPinReader, input...)
	if !reflect.DeepEqual(input, before) {
		t.Fatal("修改输入")
	}
	ids, err := c.Members(h)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(ids, [][16]byte{x, y}) || catalogRefs(t, c, x) != 1 || c.Stats().ReferenceEdges != 2 {
		t.Fatal("去重/计数错误")
	}
	ids[0] = [16]byte{99}
	input[0] = [16]byte{98}
	again, err := c.Members(h)
	if err != nil || !reflect.DeepEqual(again, [][16]byte{x, y}) {
		t.Fatalf("别名污染: %v", err)
	}
	if err := c.Release(h); err != nil {
		t.Fatal(err)
	}
	if err := c.Release(h); !errors.Is(err, ErrBodyCatalogHandle) {
		t.Fatalf("重复释放: %v", err)
	}
	other := catalogFixture(t, DefaultBodyCatalogLimits())
	live := catalogProtect(t, c, BodyPinReader, x)
	if err := other.Release(live); !errors.Is(err, ErrBodyCatalogHandle) {
		t.Fatal(err)
	}
	if err := c.Release(BodyProtection{}); !errors.Is(err, ErrBodyCatalogHandle) {
		t.Fatal(err)
	}
}

func TestBodyCatalogAtomicHandoff(t *testing.T) {
	limits := DefaultBodyCatalogLimits()
	limits.Protections = 1
	limits.ReferenceEdges = 2
	c := catalogFixture(t, limits)
	x := catalogRegister(t, c, 1)
	y := catalogRegister(t, c, 2)
	active := catalogProtect(t, c, BodyRootActiveState, x)
	if err := c.ReplaceActive(active, [][16]byte{y, [16]byte{99}}); !errors.Is(err, ErrBodyCatalogUnavailable) {
		t.Fatal(err)
	}
	if catalogRefs(t, c, x) != 1 || catalogRefs(t, c, y) != 0 {
		t.Fatal("失败部分撤销/添加")
	}
	if err := c.ReplaceActive(active, [][16]byte{x, y}); err != nil {
		t.Fatal(err)
	}
	if err := c.Release(active); err != nil {
		t.Fatal(err)
	}
	build, err := c.PinAllBuild()
	if err != nil {
		t.Fatal(err)
	}
	z := catalogRegister(t, c, 3)
	if _, err := c.HandoffBuild(build, [][16]byte{{99}}); !errors.Is(err, ErrBodyCatalogUnavailable) {
		t.Fatal(err)
	}
	if _, err := c.HandoffBuild(build, [][16]byte{z}); !errors.Is(err, ErrBodyCatalogUnavailable) {
		t.Fatal("未受build保护的晚到段进入generation", err)
	}
	if catalogRefs(t, c, x) != 1 || catalogRefs(t, c, y) != 1 {
		t.Fatal("失败丢build保护")
	}
	generation, err := c.HandoffBuild(build, [][16]byte{x})
	if err != nil {
		t.Fatal(err)
	}
	if catalogRefs(t, c, x) != 1 || catalogRefs(t, c, y) != 0 || c.Stats().Protections != 1 || c.Stats().ReferenceEdges != 1 {
		t.Fatal("交接计数错误")
	}
	if err := c.Release(build); !errors.Is(err, ErrBodyCatalogHandle) {
		t.Fatal(err)
	}
	if err := c.Release(generation); !errors.Is(err, ErrBodyCatalogHeld) {
		t.Fatal(err)
	}
	if err := c.ReplaceActive(generation, nil); !errors.Is(err, ErrBodyCatalogHeld) {
		t.Fatal(err)
	}
	t.Run("替换超出最终边预算保留旧保护", func(t *testing.T) {
		limited := catalogFixture(t, BodyCatalogLimits{4, 2, 2, 2})
		x := catalogRegister(t, limited, 1)
		y := catalogRegister(t, limited, 2)
		z := catalogRegister(t, limited, 3)
		active := catalogProtect(t, limited, BodyRootActiveState, x)
		catalogProtect(t, limited, BodyPinReader, z)
		before := limited.Stats()
		if err := limited.ReplaceActive(active, [][16]byte{x, y}); !errors.Is(err, ErrBodyCatalogLimit) {
			t.Fatal(err)
		}
		members, err := limited.Members(active)
		if err != nil || !reflect.DeepEqual(members, [][16]byte{x}) || limited.Stats() != before || catalogRefs(t, limited, x) != 1 || catalogRefs(t, limited, y) != 0 || catalogRefs(t, limited, z) != 1 {
			t.Fatal("替换超量改变旧保护或其他owner", members, err)
		}
	})
	t.Run("mutable拒绝交接而封段后可交接", func(t *testing.T) {
		c := catalogFixture(t, DefaultBodyCatalogLimits())
		body := catalogBody(1)
		if err := c.RegisterActive(body.SegmentID); err != nil {
			t.Fatal(err)
		}
		build, err := c.PinAllBuild()
		if err != nil {
			t.Fatal(err)
		}
		before := c.Stats()
		if _, err := c.HandoffBuild(build, [][16]byte{body.SegmentID}); !errors.Is(err, ErrBodyCatalogUnavailable) {
			t.Fatal(err)
		}
		members, err := c.Members(build)
		if err != nil || !reflect.DeepEqual(members, [][16]byte{body.SegmentID}) || c.Stats() != before || catalogRefs(t, c, body.SegmentID) != 1 {
			t.Fatal("mutable交接失败丢失build保护", members, err)
		}
		if err := c.Seal(body); err != nil {
			t.Fatal(err)
		}
		if _, err := c.HandoffBuild(build, [][16]byte{body.SegmentID}); err != nil {
			t.Fatal(err)
		}
		if catalogRefs(t, c, body.SegmentID) != 1 || c.Stats().Protections != 1 || c.Stats().ReferenceEdges != 1 {
			t.Fatal("封段后交接引用错误")
		}
	})
	t.Run("交接序号耗尽保留build", func(t *testing.T) {
		c := catalogFixture(t, DefaultBodyCatalogLimits())
		x := catalogRegister(t, c, 1)
		build := catalogProtect(t, c, BodyPinBuild, x)
		c.next = math.MaxUint64
		before := c.Stats()
		generation, err := c.HandoffBuild(build, [][16]byte{x})
		if !errors.Is(err, ErrBodyCatalogLimit) || generation != (BodyProtection{}) {
			t.Fatal(generation, err)
		}
		members, err := c.Members(build)
		if err != nil || !reflect.DeepEqual(members, [][16]byte{x}) || c.Stats() != before || catalogRefs(t, c, x) != 1 {
			t.Fatal("耗尽后旧build失效或根改变", members, err)
		}
	})
}

func TestBodyCatalogRegistrationAndFreeze(t *testing.T) {
	c := catalogFixture(t, DefaultBodyCatalogLimits())
	body := catalogBody(1)
	if err := c.RegisterActive(body.SegmentID); err != nil {
		t.Fatal(err)
	}
	view, err := c.View(body.SegmentID)
	if err != nil || !view.Active || view.Sealed {
		t.Fatal(view, err)
	}
	if _, err := c.Protect(BodyRootGeneration, [][16]byte{body.SegmentID}); !errors.Is(err, ErrBodyCatalogUnavailable) {
		t.Fatal(err)
	}
	if err := c.Seal(body); err != nil {
		t.Fatal(err)
	}
	if err := c.Seal(body); err != nil {
		t.Fatal(err)
	}
	if err := c.RegisterSealed(body); err != nil {
		t.Fatal(err)
	}
	conflict := body
	conflict.Checksum[0]++
	if err := c.RegisterSealed(conflict); !errors.Is(err, ErrBodyCatalogConflict) {
		t.Fatal(err)
	}
	if err := c.RegisterActive(body.SegmentID); !errors.Is(err, ErrBodyCatalogConflict) {
		t.Fatal(err)
	}
	build, err := c.PinAllBuild()
	if err != nil {
		t.Fatal(err)
	}
	activeRoot := catalogProtect(t, c, BodyRootActiveState, body.SegmentID)
	if err := c.Freeze(activeRoot); err != nil {
		t.Fatal(err)
	}
	if err := c.ReplaceActive(activeRoot, nil); !errors.Is(err, ErrBodyCatalogHeld) {
		t.Fatalf("冻结的active根被替换: %v", err)
	}
	if ids, err := c.Members(activeRoot); err != nil || !reflect.DeepEqual(ids, [][16]byte{body.SegmentID}) {
		t.Fatalf("冻结后成员改变: %v %v", ids, err)
	}
	if err := c.Freeze(build); err != nil {
		t.Fatal(err)
	}
	if err := c.Release(build); !errors.Is(err, ErrBodyCatalogHeld) {
		t.Fatal(err)
	}
	if _, err := c.HandoffBuild(build, nil); !errors.Is(err, ErrBodyCatalogHeld) {
		t.Fatal(err)
	}
	if !c.Stats().Blocked || catalogRefs(t, c, body.SegmentID) != 2 {
		t.Fatal("不明结果未保持保护/阻止GC")
	}
}

func TestBodyCatalogLimitsAndBatchFailure(t *testing.T) {
	limits := BodyCatalogLimits{SegmentRecords: 2, Protections: 2, MembersPerProtection: 2, ReferenceEdges: 2}
	c := catalogFixture(t, limits)
	x := catalogRegister(t, c, 1)
	y := catalogRegister(t, c, 2)
	if err := c.RegisterSealed(catalogBody(3)); !errors.Is(err, ErrBodyCatalogLimit) {
		t.Fatal(err)
	}
	h := catalogProtect(t, c, BodyPinReader, x)
	before := c.Stats()
	if _, err := c.Protect(BodyPinReader, [][16]byte{x, y}); !errors.Is(err, ErrBodyCatalogLimit) {
		t.Fatal(err)
	}
	if c.Stats() != before || catalogRefs(t, c, y) != 0 {
		t.Fatal("边预算失败部分安装")
	}
	empty := catalogProtect(t, c, BodyPinReader)
	if _, err := c.Protect(BodyPinReader, nil); !errors.Is(err, ErrBodyCatalogLimit) {
		t.Fatal("owner预算未限制", err)
	}
	if err := c.Release(empty); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Protect(BodyPinReader, [][16]byte{x, x, x}); !errors.Is(err, ErrBodyCatalogLimit) {
		t.Fatal(err)
	}
	if _, err := c.Protect(BodyPinReader, [][16]byte{{}}); !errors.Is(err, ErrBodyCatalogArgument) {
		t.Fatal(err)
	}
	if _, err := c.Protect(BodyProtectionKind(99), nil); !errors.Is(err, ErrBodyCatalogArgument) {
		t.Fatal(err)
	}
	if err := c.ReplaceActive(h, nil); !errors.Is(err, ErrBodyCatalogHeld) {
		t.Fatal(err)
	}
	c.next = math.MaxUint64
	if _, err := c.Protect(BodyPinReader, nil); !errors.Is(err, ErrBodyCatalogLimit) {
		t.Fatal(err)
	}
	if catalogRefs(t, c, x) != 1 {
		t.Fatal("序号耗尽改变根")
	}
	scope := logcodec.Scope{ClusterUID: "c", QueueUID: "q", OwnerGroupUID: "o", PartitionUID: "p"}
	if _, err := NewBodyCatalog(logcodec.Scope{}, DefaultBodyCatalogLimits()); !errors.Is(err, ErrBodyCatalogArgument) {
		t.Fatalf("接受非法Scope: %v", err)
	}
	for _, bad := range []BodyCatalogLimits{{}, {1, 1, 1, 1048577}, {65537, 1, 1, 1}} {
		if _, err := NewBodyCatalog(scope, bad); !errors.Is(err, ErrBodyCatalogArgument) {
			t.Fatal(err)
		}
	}
	for _, body := range []SnapshotBody{{}, {SegmentID: [16]byte{4}, Size: 91}, {SegmentID: [16]byte{4}, Size: uint64(math.MaxInt64) + 1}} {
		if err := c.RegisterSealed(body); !errors.Is(err, ErrBodyCatalogArgument) {
			t.Fatal(err)
		}
	}
	wider := catalogFixture(t, BodyCatalogLimits{3, 1, 2, 2})
	for n := byte(1); n <= 3; n++ {
		catalogRegister(t, wider, n)
	}
	if _, err := wider.PinAllBuild(); !errors.Is(err, ErrBodyCatalogLimit) {
		t.Fatal("整库pin超量未拒绝", err)
	}
	if wider.Stats().Protections != 0 || wider.Stats().ReferenceEdges != 0 {
		t.Fatal("失败整库pin部分安装")
	}
}

func TestBodyCatalogZeroValue(t *testing.T) {
	var c BodyCatalog
	if err := c.RegisterActive([16]byte{1}); !errors.Is(err, ErrBodyCatalogArgument) {
		t.Fatal(err)
	}
	if _, err := c.Protect(BodyPinReader, nil); !errors.Is(err, ErrBodyCatalogArgument) {
		t.Fatal(err)
	}
	if _, err := c.PinAllBuild(); !errors.Is(err, ErrBodyCatalogArgument) {
		t.Fatal(err)
	}
	if !c.Stats().Blocked || !c.Stats().Rebuilding {
		t.Fatal("未构造对象虚报回收资格")
	}
}
