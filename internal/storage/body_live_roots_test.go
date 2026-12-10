package storage

import (
	"bytes"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/queue"
	"go.etcd.io/bbolt"
	"go.etcd.io/raft/v3/raftpb"
)

func liveStoresCleanup(t *testing.T, stores CatalogStores) {
	t.Helper()
	t.Cleanup(func() {
		if stores.State != nil {
			if err := stores.State.Close(); err != nil {
				t.Error("关闭状态", err)
			}
		}
		if stores.Body != nil {
			if err := stores.Body.Close(); err != nil {
				t.Error("关闭正文", err)
			}
		}
	})
}
func liveStoresFixture(t *testing.T, limits BodyCatalogLimits) CatalogStores {
	t.Helper()
	root := t.TempDir()
	stores, err := OpenFreshCatalogStores(filepath.Join(root, "state.db"), filepath.Join(root, "body"), validIdentity(), limits, nil)
	liveStoresCleanup(t, stores)
	if err != nil {
		t.Fatal(err)
	}
	if err := stores.State.ApplyGenesis(raftpb.Entry{Index: 1, Term: 1}, logcodec.Genesis{Scope: validIdentity().Scope, InitialPeers: validIdentity().InitialPeers}); err != nil {
		t.Fatal(err)
	}
	return stores
}
func liveTaskRefs(t *testing.T, s *StateStore) []BodyRef {
	t.Helper()
	var refs []BodyRef
	if err := s.VisitTasks(func(_ queue.TaskRecord, ref BodyRef) error { refs = append(refs, ref); return nil }); err != nil {
		t.Fatal(err)
	}
	return refs
}
func liveRootCount(t *testing.T, roots *liveBodyRoots, id [16]byte) uint64 {
	t.Helper()
	roots.mu.Lock()
	defer roots.mu.Unlock()
	return roots.counts[id]
}
func liveRefs(t *testing.T, c *BodyCatalog, id [16]byte) uint64 {
	t.Helper()
	view, err := c.View(id)
	if err != nil {
		t.Fatal("真实段未登记", err)
	}
	return view.References
}
func liveClaimACK(t *testing.T, stores CatalogStores, index uint64, id queue.EntryID) uint64 {
	t.Helper()
	command := queue.Command{Kind: queue.CmdClaim, QueueUID: validIdentity().Scope.QueueUID, PartitionUID: id.PartitionUID, EntryID: id,
		Claim: &queue.ClaimInput{ExpectedReadySequence: id.Position, TokenHash: queue.TokenHash{1}, LeaseDuration: statePublish().Publish.Policy.LeaseDuration}}
	if result := stateApply(t, stores.State, stores.Body, index, command); result.Code != queue.CodeApplied {
		t.Fatal(result)
	}
	command.Kind, command.Claim, command.ACK = queue.CmdACK, nil, &queue.ACKInput{TokenHash: queue.TokenHash{1}}
	if result := stateApply(t, stores.State, stores.Body, index+1, command); result.Code != queue.CodeApplied {
		t.Fatal(result)
	}
	return index + 2
}
func livePrune(t *testing.T, stores CatalogStores, index, through uint64) {
	t.Helper()
	command := queue.Command{Kind: queue.CmdPruneTerminalReceipts, QueueUID: validIdentity().Scope.QueueUID, PartitionUID: validIdentity().Scope.PartitionUID,
		Prune: &queue.PruneInput{ExpectedWatermark: queue.RetentionSequence(through - 1), Through: queue.RetentionSequence(through)}}
	if result := stateApply(t, stores.State, stores.Body, index, command); result.Code != queue.CodeApplied {
		t.Fatal(result)
	}
}

func TestLiveBodyRootsBeforeVisible(t *testing.T) {
	stores := liveStoresFixture(t, DefaultBodyCatalogLimits())
	var before, after bool
	stores.State.hook = func(point Point) error {
		if point != BeforeDBCommit && point != AfterDBCommit {
			return nil
		}
		members, err := stores.Catalog.Members(stores.State.liveRoots.active)
		if err != nil || len(members) != 1 || liveRefs(t, stores.Catalog, members[0]) != 2 {
			return errors.New("提交前缺 writer/state 两根")
		}
		var visible int
		if err := stores.State.VisitTasks(func(_ queue.TaskRecord, _ BodyRef) error { visible++; return nil }); err != nil {
			return err
		}
		if point == BeforeDBCommit {
			before = true
			if visible != 0 {
				return errors.New("提交前任务已可见")
			}
		} else {
			after = true
			if visible != 1 {
				return errors.New("提交后任务未可见")
			}
		}
		return nil
	}
	result := stateApply(t, stores.State, stores.Body, 2, statePublish())
	if result.Code != queue.CodeApplied || !before || !after {
		t.Fatal(result, before, after)
	}
	refs := liveTaskRefs(t, stores.State)
	if len(refs) != 1 || liveRootCount(t, stores.State.liveRoots, refs[0].SegmentID) != 1 {
		t.Fatal("成功计数未收敛", refs)
	}
	if stats := stores.Catalog.Stats(); !stats.Rebuilding || stats.Blocked || stats.SegmentRecords != 1 || stats.Protections != 2 {
		t.Fatal(stats)
	}
}

func TestLiveBodyRootsSharedSegmentPrune(t *testing.T) {
	stores := liveStoresFixture(t, DefaultBodyCatalogLimits())
	first := stateApply(t, stores.State, stores.Body, 2, statePublish())
	second := stateApply(t, stores.State, stores.Body, 3, statePublish())
	refs := liveTaskRefs(t, stores.State)
	if len(refs) != 2 || refs[0].SegmentID != refs[1].SegmentID {
		t.Fatal("夹具没有同段两任务", refs)
	}
	segment := refs[0].SegmentID
	if liveRootCount(t, stores.State.liveRoots, segment) != 2 {
		t.Fatal("初始计数错误")
	}
	cut, err := stores.Body.CutForSnapshot()
	if err != nil || cut != segment {
		t.Fatal(cut, err)
	}
	orphan, err := stores.Body.Append(queue.EntryID{PartitionUID: validIdentity().Scope.PartitionUID, Position: queue.Position{Index: 100}}, []byte("有意保留的孤儿"))
	if err != nil || orphan.SegmentID == segment {
		t.Fatal(orphan, err)
	}
	index := liveClaimACK(t, stores, 4, first.EntryID)
	if liveRootCount(t, stores.State.liveRoots, segment) != 2 {
		t.Fatal("ACK提前撤根")
	}
	livePrune(t, stores, index, 1)
	if liveRootCount(t, stores.State.liveRoots, segment) != 1 || liveRefs(t, stores.Catalog, segment) != 1 {
		t.Fatal("第一项prune撤掉共享根")
	}
	index = liveClaimACK(t, stores, index+1, second.EntryID)
	livePrune(t, stores, index, 2)
	if liveRootCount(t, stores.State.liveRoots, segment) != 0 || liveRefs(t, stores.Catalog, segment) != 0 || len(liveTaskRefs(t, stores.State)) != 0 {
		t.Fatal("最后一项prune未收敛")
	}
	if liveRefs(t, stores.Catalog, orphan.SegmentID) != 1 {
		t.Fatal("错误撤掉独立writer根")
	}
	stores.State.liveRoots.mu.Lock()
	countEntries := len(stores.State.liveRoots.counts)
	stores.State.liveRoots.mu.Unlock()
	if countEntries != 0 {
		t.Fatal("零计数历史项未移除", countEntries)
	}
}

func TestLiveBodyRootsFaults(t *testing.T) {
	for _, point := range []Point{BeforeDBCommit, AfterDBCommit} {
		t.Run(string(point), func(t *testing.T) {
			stores := liveStoresFixture(t, DefaultBodyCatalogLimits())
			cause := errors.New("根提交测试错误")
			stores.State.hook = func(p Point) error {
				if p == point {
					return cause
				}
				return nil
			}
			_, err := applyKernelCommand(stores.State, raftpb.Entry{Index: 2, Term: 1}, statePublish(), stores.Body)
			if !errors.Is(err, cause) || !stores.Catalog.Stats().Blocked {
				t.Fatal("故障未冻结或cause丢失", err)
			}
			meta, err := stores.State.Meta()
			if err != nil {
				t.Fatal(err)
			}
			committed := point == AfterDBCommit
			if (meta.AppliedIndex == 2) != committed || (len(liveTaskRefs(t, stores.State)) == 1) != committed {
				t.Fatal("真实提交事实错误", meta)
			}
			active, err := stores.Catalog.Members(stores.State.liveRoots.active)
			if err != nil || len(active) != 1 || liveRefs(t, stores.Catalog, active[0]) != 2 {
				t.Fatal("失败撤了候选根", active, err)
			}
			if _, err := stores.Body.Append(queue.EntryID{PartitionUID: validIdentity().Scope.PartitionUID, Position: queue.Position{Index: 99}}, []byte("不应追加")); !errors.Is(err, ErrLiveBodyRootsState) {
				t.Fatal("冻结后仍追加", err)
			}
			for _, apply := range []func() error{
				func() error { return stores.State.ApplyNoop(raftpb.Entry{Index: meta.AppliedIndex + 1, Term: 1}) },
				func() error {
					return stores.State.ApplyConfState(raftpb.Entry{Index: meta.AppliedIndex + 1, Term: 1, Type: raftpb.EntryConfChange}, raftpb.ConfState{Voters: []uint64{1}})
				},
				func() error {
					return stores.State.ApplyGenesis(raftpb.Entry{Index: meta.AppliedIndex + 1, Term: 1}, logcodec.Genesis{Scope: validIdentity().Scope, InitialPeers: validIdentity().InitialPeers})
				},
			} {
				if err := apply(); !errors.Is(err, ErrLiveBodyRootsState) {
					t.Fatal("冻结后继续应用", err)
				}
			}
		})
	}
	t.Run("追加前故障也停用", func(t *testing.T) {
		stores := liveStoresFixture(t, DefaultBodyCatalogLimits())
		cause := errors.New("追加前测试错误")
		stores.Body.hook = func(point Point) error {
			if point == BeforeBodyAppend {
				return cause
			}
			return nil
		}
		if _, err := applyKernelCommand(stores.State, raftpb.Entry{Index: 2, Term: 1}, statePublish(), stores.Body); !errors.Is(err, cause) {
			t.Fatal(err)
		}
		if stats := stores.Catalog.Stats(); !stats.Blocked || stats.SegmentRecords != 0 {
			t.Fatal(stats)
		}
		if err := stores.State.ApplyNoop(raftpb.Entry{Index: 2, Term: 1}); !errors.Is(err, ErrLiveBodyRootsState) {
			t.Fatal("冻结后继续应用", err)
		}
	})
	t.Run("提交后收敛失败保留覆盖", func(t *testing.T) {
		stores := liveStoresFixture(t, DefaultBodyCatalogLimits())
		stores.State.hook = func(point Point) error {
			if point == AfterDBCommit {
				return stores.Catalog.Freeze(stores.State.liveRoots.active)
			}
			return nil
		}
		_, err := applyKernelCommand(stores.State, raftpb.Entry{Index: 2, Term: 1}, statePublish(), stores.Body)
		refs := liveTaskRefs(t, stores.State)
		if !errors.Is(err, ErrBodyCatalogHeld) || len(refs) != 1 || liveRefs(t, stores.Catalog, refs[0].SegmentID) != 2 || !stores.Catalog.Stats().Blocked {
			t.Fatal("成功提交后丢保护", err, refs)
		}
	})
	t.Run("真实Update后模拟不明", func(t *testing.T) {
		stores := liveStoresFixture(t, DefaultBodyCatalogLimits())
		cause := errors.New("实际commit之后人为不明")
		stores.State.liveRoots.update = func(db *bbolt.DB, fn func(*bbolt.Tx) error) error {
			if err := db.Update(fn); err != nil {
				return err
			}
			return cause
		}
		if _, err := applyKernelCommand(stores.State, raftpb.Entry{Index: 2, Term: 1}, statePublish(), stores.Body); !errors.Is(err, cause) {
			t.Fatal(err)
		}
		refs := liveTaskRefs(t, stores.State)
		if len(refs) != 1 || liveRefs(t, stores.Catalog, refs[0].SegmentID) != 2 || !stores.Catalog.Stats().Blocked {
			t.Fatal("不明结果未保根", refs)
		}
	})
}

func TestLiveBodyRootsInventoryAndLimits(t *testing.T) {
	t.Run("实际自然轮转与Cut", func(t *testing.T) {
		stores := liveStoresFixture(t, DefaultBodyCatalogLimits())
		body := bytes.Repeat([]byte("b"), maxBodyBytes/2)
		ids := make(map[[16]byte]bool)
		for index := uint64(2); index <= 17; index++ {
			command := statePublish()
			command.Publish.Envelope.Body = body
			if result := stateApply(t, stores.State, stores.Body, index, command); result.Code != queue.CodeApplied {
				t.Fatal(result)
			}
		}
		for _, ref := range liveTaskRefs(t, stores.State) {
			ids[ref.SegmentID] = true
			if liveRefs(t, stores.Catalog, ref.SegmentID) == 0 {
				t.Fatal("轮转漏登记")
			}
		}
		if len(ids) != 2 || stores.Catalog.Stats().SegmentRecords != 2 {
			t.Fatal("没有发生真实轮转", len(ids), stores.Catalog.Stats())
		}
		cut, err := stores.Body.CutForSnapshot()
		if err != nil || !ids[cut] {
			t.Fatal(cut, err)
		}
		ref, err := stores.Body.Append(queue.EntryID{PartitionUID: validIdentity().Scope.PartitionUID, Position: queue.Position{Index: 100}}, []byte("下一新段"))
		if err != nil || ids[ref.SegmentID] || stores.Catalog.Stats().SegmentRecords != 3 || liveRefs(t, stores.Catalog, ref.SegmentID) != 1 {
			t.Fatal(ref, err)
		}
	})
	t.Run("引用边不足不能变CORRUPT", func(t *testing.T) {
		limits := DefaultBodyCatalogLimits()
		limits.ReferenceEdges = 1
		stores := liveStoresFixture(t, limits)
		_, err := applyKernelCommand(stores.State, raftpb.Entry{Index: 2, Term: 1}, statePublish(), stores.Body)
		var fault *Fault
		if !errors.Is(err, ErrBodyCatalogLimit) || !errors.As(err, &fault) || fault.Code == FaultCorrupt || len(liveTaskRefs(t, stores.State)) != 0 || !stores.Catalog.Stats().Blocked {
			t.Fatal(err)
		}
	})
	t.Run("state成员不足仍保旧新两边", func(t *testing.T) {
		limits := DefaultBodyCatalogLimits()
		limits.MembersPerProtection = 1
		stores := liveStoresFixture(t, limits)
		stateApply(t, stores.State, stores.Body, 2, statePublish())
		old := liveTaskRefs(t, stores.State)[0]
		if _, err := stores.Body.CutForSnapshot(); err != nil {
			t.Fatal(err)
		}
		_, err := applyKernelCommand(stores.State, raftpb.Entry{Index: 3, Term: 1}, statePublish(), stores.Body)
		if !errors.Is(err, ErrBodyCatalogLimit) || liveRefs(t, stores.Catalog, old.SegmentID) != 1 || !stores.Catalog.Stats().Blocked || len(liveTaskRefs(t, stores.State)) != 1 {
			t.Fatal(err)
		}
		writer, err := stores.Catalog.Members(stores.State.liveRoots.writer)
		if err != nil || len(writer) != 1 || writer[0] == old.SegmentID || liveRefs(t, stores.Catalog, writer[0]) != 1 {
			t.Fatal("新孤儿没有writer保护", writer, err)
		}
	})
	t.Run("段记录不足保留旧段与新文件", func(t *testing.T) {
		limits := DefaultBodyCatalogLimits()
		limits.SegmentRecords = 1
		stores := liveStoresFixture(t, limits)
		stateApply(t, stores.State, stores.Body, 2, statePublish())
		old := liveTaskRefs(t, stores.State)[0]
		if _, err := stores.Body.CutForSnapshot(); err != nil {
			t.Fatal(err)
		}
		_, err := applyKernelCommand(stores.State, raftpb.Entry{Index: 3, Term: 1}, statePublish(), stores.Body)
		if !errors.Is(err, ErrBodyCatalogLimit) || liveRefs(t, stores.Catalog, old.SegmentID) != 2 || !stores.Catalog.Stats().Blocked {
			t.Fatal(err)
		}
		files, err := os.ReadDir(stores.Body.dir)
		if err != nil || len(files) != 2 || len(liveTaskRefs(t, stores.State)) != 1 {
			t.Fatal("失败创建证据未保留", files, err)
		}
	})
}

func TestLiveBodyRootsPairAndPartial(t *testing.T) {
	first := liveStoresFixture(t, DefaultBodyCatalogLimits())
	second := liveStoresFixture(t, DefaultBodyCatalogLimits())
	standaloneState, standaloneBody := stateFixture(t)
	otherRoot := t.TempDir()
	otherID := validIdentity()
	otherID.Scope.ClusterUID, otherID.Scope.QueueUID, otherID.Scope.OwnerGroupUID = "其他cluster", "其他queue", "其他owner"
	other, err := OpenFreshCatalogStores(filepath.Join(otherRoot, "state.db"), filepath.Join(otherRoot, "body"), otherID, DefaultBodyCatalogLimits(), nil)
	liveStoresCleanup(t, other)
	if err != nil {
		t.Fatal(err)
	}
	for _, pair := range []struct {
		state *StateStore
		body  *BodyStore
	}{
		{first.State, second.Body}, {first.State, other.Body}, {first.State, standaloneBody}, {standaloneState, first.Body},
	} {
		if _, err := applyKernelCommand(pair.state, raftpb.Entry{Index: 2, Term: 1}, statePublish(), pair.body); !errors.Is(err, ErrLiveBodyRootsArgument) {
			t.Fatal("混配没有拒绝", err)
		}
	}
	if stats := first.Catalog.Stats(); stats.SegmentRecords != 0 || stats.Blocked {
		t.Fatal("错配有副作用", stats)
	}
	if result := stateApply(t, first.State, first.Body, 2, statePublish()); result.Code != queue.CodeApplied {
		t.Fatal(result)
	}
	t.Run("部分构造资源仍可关闭", func(t *testing.T) {
		root := t.TempDir()
		limits := DefaultBodyCatalogLimits()
		limits.Protections = 1
		stores, err := OpenFreshCatalogStores(filepath.Join(root, "state.db"), filepath.Join(root, "body"), validIdentity(), limits, nil)
		liveStoresCleanup(t, stores)
		if !errors.Is(err, ErrBodyCatalogLimit) || stores.Body == nil || stores.State == nil || stores.Catalog == nil || !stores.Catalog.Stats().Blocked {
			t.Fatal(stores, err)
		}
	})
	t.Run("非空正文不覆盖", func(t *testing.T) {
		before, err := os.ReadDir(first.Body.dir)
		if err != nil || len(before) != 1 {
			t.Fatal(before, err)
		}
		path := filepath.Join(first.Body.dir, before[0].Name())
		bytesBefore, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		stores, err := OpenFreshCatalogStores(filepath.Join(t.TempDir(), "state.db"), first.Body.dir, validIdentity(), DefaultBodyCatalogLimits(), nil)
		liveStoresCleanup(t, stores)
		if !errors.Is(err, ErrLiveBodyRootsArgument) {
			t.Fatal(err)
		}
		bytesAfter, err := os.ReadFile(path)
		if err != nil || !bytes.Equal(bytesBefore, bytesAfter) {
			t.Fatal("既有段被改变", err)
		}
	})
	t.Run("既有DB不覆盖且返回部分body", func(t *testing.T) {
		root := t.TempDir()
		path := filepath.Join(root, "state.db")
		original := []byte("有意保留的既有DB证据")
		if err := os.WriteFile(path, original, 0600); err != nil {
			t.Fatal(err)
		}
		stores, err := OpenFreshCatalogStores(path, filepath.Join(root, "body"), validIdentity(), DefaultBodyCatalogLimits(), nil)
		liveStoresCleanup(t, stores)
		if !errors.Is(err, os.ErrExist) || stores.Body == nil || stores.State != nil {
			t.Fatal(stores, err)
		}
		after, err := os.ReadFile(path)
		if err != nil || !bytes.Equal(original, after) {
			t.Fatal("既有DB被覆盖", err)
		}
	})
	t.Run("DB不得落在正文目录内", func(t *testing.T) {
		bodyDir := filepath.Join(t.TempDir(), "body")
		stores, err := OpenFreshCatalogStores(filepath.Join(bodyDir, "state.db"), bodyDir, validIdentity(), DefaultBodyCatalogLimits(), nil)
		liveStoresCleanup(t, stores)
		if !errors.Is(err, ErrLiveBodyRootsArgument) {
			t.Fatal(err)
		}
		if _, err := os.Stat(bodyDir); !errors.Is(err, os.ErrNotExist) {
			t.Fatal("拒绝前已经创建", err)
		}
	})
}

func TestLiveBodyRootsCreationCloseCauses(t *testing.T) {
	root := t.TempDir()
	stores, err := OpenFreshCatalogStores(filepath.Join(root, "state.db"), filepath.Join(root, "body"), validIdentity(), DefaultBodyCatalogLimits(), nil)
	if err != nil {
		liveStoresCleanup(t, stores)
		t.Fatal(err)
	}
	headerCause, closeCause := errors.New("部分header测试错误"), errors.New("真实Close后测试错误")
	stores.Body.liveRoots.writeHeader = func(file *os.File, data []byte) error {
		_, err := file.Write(data[:1])
		return errors.Join(err, headerCause)
	}
	stores.Body.sealOps.closeCurrent = func(file *os.File) error { return errors.Join(file.Close(), closeCause) }
	_, err = stores.Body.Append(queue.EntryID{PartitionUID: validIdentity().Scope.PartitionUID, Position: queue.Position{Index: 2}}, []byte("不可见正文"))
	if !errors.Is(err, headerCause) || !errors.Is(err, closeCause) || !stores.Catalog.Stats().Blocked || stores.Body.current == nil {
		t.Error("创建或Close错误被吞没", err)
	}
	files, readErr := os.ReadDir(stores.Body.dir)
	if readErr != nil || len(files) != 1 {
		t.Error(files, readErr)
	}
	closeErr := stores.Body.Close()
	if !errors.Is(closeErr, closeCause) || stores.Body.Close() != closeErr {
		t.Error("Close丢失未确认错误", closeErr)
	}
	if err := stores.State.Close(); err != nil {
		t.Error(err)
	}
	// 包装器确实执行了真实Close；不据模拟错误授予生产删除资格。
	if files != nil && len(files) == 1 {
		data, err := os.ReadFile(filepath.Join(stores.Body.dir, files[0].Name()))
		if err != nil || len(data) != 1 {
			t.Error(data, err)
		}
	}
}

// 同一段的最后一个prune遇到不明结果，保留旧根并阻止后续应用。
func TestLiveBodyRootsPruneUnknownKeepsOldRoot(t *testing.T) {
	stores := liveStoresFixture(t, DefaultBodyCatalogLimits())
	published := stateApply(t, stores.State, stores.Body, 2, statePublish())
	segment := liveTaskRefs(t, stores.State)[0].SegmentID
	if _, err := stores.Body.CutForSnapshot(); err != nil {
		t.Fatal(err)
	}
	if _, err := stores.Body.Append(queue.EntryID{PartitionUID: validIdentity().Scope.PartitionUID, Position: queue.Position{Index: 100}}, []byte("独立writer")); err != nil {
		t.Fatal(err)
	}
	index := liveClaimACK(t, stores, 3, published.EntryID)
	cause := io.ErrUnexpectedEOF
	stores.State.hook = func(point Point) error {
		if point == AfterDBCommit {
			return cause
		}
		return nil
	}
	command := queue.Command{Kind: queue.CmdPruneTerminalReceipts, QueueUID: validIdentity().Scope.QueueUID, PartitionUID: validIdentity().Scope.PartitionUID,
		Prune: &queue.PruneInput{Through: 1}}
	_, err := applyKernelCommand(stores.State, raftpb.Entry{Index: index, Term: 1}, command, stores.Body)
	if !errors.Is(err, cause) || len(liveTaskRefs(t, stores.State)) != 0 || liveRefs(t, stores.Catalog, segment) != 1 || !stores.Catalog.Stats().Blocked {
		t.Fatal("不明prune未保旧根", err)
	}
}

// 正文根覆盖全部状态，重试/死信/重投/丢弃不能把仍在DB的引用撤掉。
func TestLiveBodyRootsRetainAcrossRetryDLQDiscard(t *testing.T) {
	stores := liveStoresFixture(t, DefaultBodyCatalogLimits())
	published := stateApply(t, stores.State, stores.Body, 2, statePublish())
	ref := liveTaskRefs(t, stores.State)[0]
	check := func(expected queue.TaskState) {
		t.Helper()
		if err := stores.State.Read(func(v queue.ReadView) error {
			task, ok := v.Task(published.EntryID)
			if !ok || task.State != expected {
				return errors.New("状态转换夹具不匹配")
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		refs := liveTaskRefs(t, stores.State)
		if len(refs) != 1 || refs[0] != ref || liveRootCount(t, stores.State.liveRoots, ref.SegmentID) != 1 || liveRefs(t, stores.Catalog, ref.SegmentID) != 2 {
			t.Fatal("状态转换提前撤根或改变正文", expected, refs)
		}
		data, err := stores.Body.Read(ref)
		if err != nil || !bytes.Equal(data, statePublish().Publish.Envelope.Body) {
			t.Fatal(data, err)
		}
	}
	apply := func(index uint64, command queue.Command) {
		t.Helper()
		if result := stateApply(t, stores.State, stores.Body, index, command); result.Code != queue.CodeApplied {
			t.Fatal(result)
		}
	}
	base := queue.Command{QueueUID: validIdentity().Scope.QueueUID, PartitionUID: validIdentity().Scope.PartitionUID, EntryID: published.EntryID}
	check(queue.StateAvailable)
	claim := base
	claim.Kind = queue.CmdClaim
	claim.Claim = &queue.ClaimInput{ExpectedReadySequence: published.EntryID.Position, TokenHash: queue.TokenHash{3}, LeaseDuration: statePublish().Publish.Policy.LeaseDuration}
	apply(3, claim)
	check(queue.StateLeased)
	nack := base
	nack.Kind = queue.CmdRetryableNACK
	nack.NACK = &queue.NACKInput{TokenHash: queue.TokenHash{3}, ExpectedRevision: 1, RetryDelay: time.Second, NextRetryGeneration: 1}
	apply(4, nack)
	check(queue.StateRetryPending)
	ready := base
	ready.Kind, ready.RetryReady = queue.CmdRetryReady, &queue.RetryReadyInput{ExpectedRetryGeneration: 1}
	apply(5, ready)
	check(queue.StateAvailable)
	claim.Claim.ExpectedReadySequence = queue.Position{Index: 5}
	claim.Claim.TokenHash = queue.TokenHash{4}
	apply(6, claim)
	nack.Kind, nack.NACK = queue.CmdPermanentNACK, &queue.NACKInput{TokenHash: queue.TokenHash{4}, ExpectedRevision: 1}
	apply(7, nack)
	check(queue.StateDLQ)
	admin := func(kind queue.CommandKind, action queue.ActionID, generation uint64) queue.Command {
		command := base
		command.Kind, command.Generation = kind, generation
		command.Admin = &queue.AdminInput{ExpectedState: queue.StateDLQ}
		if kind != queue.CmdDiscard {
			command.Admin.NewPolicy = queue.DefaultTaskPolicy(2)
		}
		command.Admin.Audit = queue.AuditContext{OwnerGroupUID: validIdentity().Scope.OwnerGroupUID, ActionID: action, Principal: "根维护测试主体", Operation: kind, Reason: "验证状态保根", Policy: queue.DefaultAuditPolicy(1), Target: queue.AdminTarget{QueueUID: command.QueueUID, PartitionUID: command.PartitionUID, EntryID: published.EntryID, Generation: generation, ExpectedState: queue.StateDLQ}}
		return command
	}
	apply(8, admin(queue.CmdForceRedrive, "根维护重投", 0))
	check(queue.StateAvailable)
	claim.Generation, claim.Claim.ExpectedReadySequence = 1, queue.Position{Index: 8}
	claim.Claim.TokenHash = queue.TokenHash{5}
	apply(9, claim)
	nack.Generation = 1
	nack.NACK.TokenHash = queue.TokenHash{5}
	apply(10, nack)
	check(queue.StateDLQ)
	apply(11, admin(queue.CmdDiscard, "根维护丢弃", 1))
	check(queue.StateDiscarded)
}

// 原DB已经提交但根尚未收敛时，下一受管Apply必须等待，而短根锁保持可用。
func TestLiveBodyRootsApplySerialUntilSettled(t *testing.T) {
	stores := liveStoresFixture(t, DefaultBodyCatalogLimits())
	entered, release := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	defer unblock()
	var completions atomic.Int32
	stores.State.hook = func(point Point) error {
		if point == AfterDBCommit && completions.Add(1) == 1 {
			close(entered)
			<-release
		}
		return nil
	}
	first := make(chan error, 1)
	go func() {
		_, err := applyKernelCommand(stores.State, raftpb.Entry{Index: 2, Term: 1}, statePublish(), stores.Body)
		first <- err
	}()
	stateSnapshotRecv(t, entered)
	meta, err := stores.State.Meta()
	if err != nil || meta.AppliedIndex != 2 {
		t.Fatal("尚未真实提交", meta, err)
	}
	shortLock := make(chan int, 1)
	go func() {
		stores.State.liveRoots.mu.Lock()
		count := len(stores.State.liveRoots.counts)
		stores.State.liveRoots.mu.Unlock()
		_ = stores.Catalog.Stats()
		shortLock <- count
	}()
	if stateSnapshotRecv(t, shortLock) != 0 {
		t.Fatal("Hook返回前已经提交计数")
	}
	second, started := make(chan error, 1), make(chan struct{})
	go func() {
		close(started)
		_, err := applyKernelCommand(stores.State, raftpb.Entry{Index: 3, Term: 1}, statePublish(), stores.Body)
		second <- err
	}()
	stateSnapshotRecv(t, started)
	stateSnapshotNotReady(t, second)
	unblock()
	if err := stateSnapshotRecv(t, first); err != nil {
		t.Fatal(err)
	}
	if err := stateSnapshotRecv(t, second); err != nil {
		t.Fatal(err)
	}
	refs := liveTaskRefs(t, stores.State)
	if len(refs) != 2 || refs[0].SegmentID != refs[1].SegmentID || liveRootCount(t, stores.State.liveRoots, refs[0].SegmentID) != 2 {
		t.Fatal("并发后根计数遗漏", refs)
	}
}
