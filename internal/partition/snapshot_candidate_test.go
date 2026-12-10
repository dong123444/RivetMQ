package partition

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/storage"
	"go.etcd.io/raft/v3/raftpb"
)

type snapshotCandidateAnswer struct {
	check SnapshotCandidateCheck
	err   error
}

type snapshotCandidateGate struct {
	entered     chan struct{}
	release     chan struct{}
	one         sync.Once
	releaseOnce sync.Once
}

func newSnapshotCandidateGate() *snapshotCandidateGate {
	return &snapshotCandidateGate{entered: make(chan struct{}), release: make(chan struct{})}
}
func (g *snapshotCandidateGate) wait() {
	g.one.Do(func() { close(g.entered) })
	<-g.release
}
func (g *snapshotCandidateGate) open() {
	g.releaseOnce.Do(func() {
		close(g.release)
	})
}

func snapshotCandidateBodyFormatRunner(t *testing.T, ops snapshotBarrierOps) (*Runner, context.Context, *atomic.Bool, *atomic.Bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	r, err := openAuthorizedOwnerFixture(t, Options{DataDir: t.TempDir(), Identity: runnerIdentity([]uint64{1}, 1), ManualTicks: true, Clock: &testMonoClock{}})
	if err != nil {
		t.Fatal(err)
	}
	sourceFaultObserved, guardReleased := new(atomic.Bool), new(atomic.Bool)
	t.Cleanup(func() {
		closeCtx, closeCancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer closeCancel()
		runnerErr := r.Close(closeCtx)
		select {
		case <-r.done:
		default:
			t.Error("Runner真实关闭尚未完成，保留自有Directory guard", runnerErr)
			return
		}
		if sourceFaultObserved.Load() {
			if !errors.Is(runnerErr, storage.ErrBodyCatalogHeld) || !errors.Is(runnerErr, storage.ErrBodyVerifyFormat) || !snapshotCandidateLeavesOnly(runnerErr, storage.ErrBodyCatalogHeld, storage.ErrBodyVerifyFormat) {
				t.Error("Runner.Close未保留已观察到的Format/Held cause", runnerErr)
				return
			}
			if !guardReleased.Load() {
				// 此夹具仅真实格式故障；已确认全部调用退出且关闭树没有IO或未知cause。
				// defer确保guard检查即使Fatal也执行自有目录清理，不改变生产冻结策略。
				defer func() {
					if err := r.directory.Close(); err != nil {
						t.Error("自有fixture Directory guard清理失败", err)
					}
					guardReleased.Store(true)
				}()
				snapshotGuardHeld(t, r)
			}
		} else if runnerErr != nil {
			t.Error("未观察到正文Format时Runner.Close不应报错", runnerErr)
		}
	})
	if err := r.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	snapshotPublish(t, r, ctx, runnerPublish())
	if err := r.Read(ctx, func(queue.ReadView) error { r.snapshotOps = ops; return nil }); err != nil {
		t.Fatal(err)
	}
	return r, ctx, sourceFaultObserved, guardReleased
}

func snapshotCandidateFixture(t *testing.T, ops snapshotBarrierOps, groups []int, orphan bool) (*Runner, *SnapshotBuild, storage.CatalogStores, []storage.BodyRef, string, [16]byte, func()) {
	t.Helper()
	id := runnerIdentity([]uint64{1, 2, 3}, 1)
	root := t.TempDir()
	stores, err := storage.OpenFreshCatalogStores(filepath.Join(root, "state.db"), filepath.Join(root, "body"), id, storage.DefaultBodyCatalogLimits(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if err = stores.State.ApplyGenesis(raftpb.Entry{Index: 1, Term: 1}, logcodec.Genesis{Scope: id.Scope, InitialPeers: id.InitialPeers}); err != nil {
		t.Fatal(err)
	}
	conf := raftpb.ConfState{Voters: []uint64{1, 2, 4}, VotersOutgoing: []uint64{1, 2, 3}, Learners: []uint64{5}, LearnersNext: []uint64{3}}
	if err = stores.State.ApplyConfState(raftpb.Entry{Index: 2, Term: 1, Type: raftpb.EntryConfChangeV2}, conf); err != nil {
		t.Fatal(err)
	}
	source := installPartitionTestCapability(t, stores.State, id, 3)
	index := uint64(4)
	for _, count := range groups {
		for n := 0; n < count; n++ {
			cmd := runnerPublish()
			cmd.Publish.Envelope.Metadata.MessageID = fmt.Sprintf("candidate-%d", index)
			cmd.Publish.Envelope.Body = []byte(fmt.Sprintf("body-%d", index))
			applied, applyErr := stores.State.ApplyCommand(raftpb.Entry{Index: index, Term: 1}, cmd, stores.Body, source)
			if applyErr != nil || applied.Result.Code != queue.CodeApplied {
				t.Fatalf("Apply %d: %+v %v", index, applied, applyErr)
			}
			index++
		}
		if count > 0 {
			if _, err = stores.Body.CutForSnapshot(); err != nil {
				t.Fatal(err)
			}
		}
	}
	var orphanRef storage.BodyRef
	if orphan {
		orphanRef, err = stores.Body.Append(queue.EntryID{PartitionUID: id.Scope.PartitionUID, Position: queue.Position{Index: index}}, []byte("unreferenced"))
		if err != nil {
			t.Fatal(err)
		}
		if _, err = stores.Body.CutForSnapshot(); err != nil {
			t.Fatal(err)
		}
	}
	read, err := stores.State.BeginSnapshotRead(storage.DefaultStateSnapshotReadLimits())
	if err != nil {
		t.Fatal(err)
	}
	refs, err := read.BodyRefs()
	if err != nil {
		_ = read.Close()
		t.Fatal(err)
	}
	pin, err := stores.Catalog.PinAllBuild()
	if err != nil {
		_ = read.Close()
		t.Fatal(err)
	}
	r := &Runner{identity: id, state: stores.State, body: stores.Body, catalog: stores.Catalog, runtime: newRuntimeGuard(&testMonoClock{}, time.Second), snapshots: newSnapshotRegistry(), snapshotOps: ops}
	ctx, cancel := context.WithCancel(context.Background())
	b, err := r.reserveSnapshot(&snapshotAttempt{ctx: ctx, cancel: cancel, limits: storage.DefaultStateSnapshotReadLimits()}, r.runtime.epoch())
	if err != nil {
		cancel()
		_ = read.Close()
		_ = stores.Catalog.Release(pin)
		t.Fatal(err)
	}
	info, err := read.Info()
	if err != nil {
		t.Fatal(err)
	}
	b.mu.Lock()
	b.view, b.pin, b.pinned, b.info, b.ready = read, pin, true, SnapshotBuildInfo{RunID: [16]byte{1}, Epoch: b.epoch, State: info}, true
	b.mu.Unlock()
	var allowBuildCloseHeld atomic.Bool
	t.Cleanup(func() {
		cancel()
		if err := b.Close(); err != nil {
			if !allowBuildCloseHeld.Load() || !snapshotCandidateLeavesOnly(err, storage.ErrBodyCatalogHeld) {
				t.Error("build Close含非预期cause", err)
			}
		}
		if err := stores.State.Close(); err != nil {
			t.Error("fixture State.Close", err)
		}
		if err := stores.Body.Close(); err != nil {
			t.Error("fixture Body.Close", err)
		}
		r.snapshots.watchers.Wait()
	})
	return r, b, stores, refs, filepath.Join(root, "body"), orphanRef.SegmentID, func() { allowBuildCloseHeld.Store(true) }
}

func snapshotCandidateLimits(b *SnapshotBuild) SnapshotCandidateLimits {
	l := DefaultSnapshotCandidateLimits()
	l.State.Read = b.readLimits
	return l
}
func snapshotCandidatePath(t *testing.T) string {
	t.Helper()
	return filepath.Join(t.TempDir(), "candidate.state")
}
func snapshotCandidateSegmentPath(t *testing.T, dir string, id [16]byte) string {
	t.Helper()
	path := filepath.Join(dir, fmt.Sprintf("%x.seg", id[:]))
	if _, err := os.Stat(path); err != nil {
		t.Fatal(err)
	}
	return path
}
func snapshotCandidateVerifyDisk(t *testing.T, dir string, scope storage.StateSnapshotInfo, refs []storage.BodyRef, checks []storage.BodySegmentCheck, wantBytes uint64) {
	t.Helper()
	if len(checks) == 0 {
		if wantBytes != 0 {
			t.Fatal("空Bodies字节数非零")
		}
		return
	}
	groups, err := snapshotCandidateGroups(refs, scope, 1<<20)
	if err != nil || len(groups) != len(checks) {
		t.Fatalf("groups %d checks %d: %v", len(groups), len(checks), err)
	}
	var total uint64
	for i, group := range groups {
		check := checks[i]
		if check.Descriptor.SegmentID != group.id || (i > 0 && bytes.Compare(checks[i-1].Descriptor.SegmentID[:], check.Descriptor.SegmentID[:]) >= 0) {
			t.Fatal("BodyCheck顺序或身份错误")
		}
		path := snapshotCandidateSegmentPath(t, dir, group.id)
		data, err := os.ReadFile(path)
		if err != nil || uint64(len(data)) != check.Descriptor.Size || sha256.Sum256(data) != check.Descriptor.Checksum {
			t.Fatalf("实际Body文件Size/SHA不符: %v", err)
		}
		file, err := os.Open(path)
		if err != nil {
			t.Fatal(err)
		}
		verified, verifyErr := storage.VerifyBodySegment(storage.BodySegmentSource{Reader: file, Scope: scope.Scope, Size: check.Descriptor.Size}, scope.Scope, check.Descriptor, group.refs, storage.DefaultBodyVerifyLimits())
		closeErr := file.Close()
		if verifyErr != nil || closeErr != nil || !reflect.DeepEqual(verified, check) {
			t.Fatalf("独立Verify不符: %+v %v %v", verified, verifyErr, closeErr)
		}
		total += check.Descriptor.Size
	}
	if total != wantBytes {
		t.Fatalf("实际整段总Size=%d want=%d", total, wantBytes)
	}
}

func TestSnapshotCandidateRF1(t *testing.T) {
	r, ctx := snapshotRunner(t, snapshotBarrierOps{})
	snapshotReservePages(t, r, ctx)
	if err := r.Read(ctx, func(queue.ReadView) error {
		return r.runtime.run(r.runtime.epoch(), func() error {
			return r.node.ProposeConfChange(raftpb.ConfChangeV2{Changes: []raftpb.ConfChangeSingle{{Type: raftpb.ConfChangeAddLearnerNode, NodeID: 2}}})
		})
	}); err != nil {
		t.Fatal(err)
	}
	b, err := r.BeginSnapshotBuild(ctx, storage.DefaultStateSnapshotReadLimits())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := b.Close(); err != nil {
			t.Error(err)
		}
	})
	info, err := b.Info()
	if err != nil {
		t.Fatal(err)
	}
	later := snapshotPublish(t, r, ctx, runnerPublish())
	if later.Code != queue.CodeApplied {
		t.Fatal("后续真实Apply未提交", later)
	}
	if r.Status().Applied <= info.State.Meta.AppliedIndex {
		t.Fatal("后续真实Apply未前进")
	}
	statePath := snapshotCandidatePath(t)
	got, err := b.WriteCandidate(statePath, snapshotCandidateLimits(b))
	if err != nil {
		t.Fatal("RF1候选失败", err)
	}
	if got.State.Build.State.Meta.AppliedIndex != info.State.Meta.AppliedIndex || len(got.State.Build.State.Meta.ConfState.Learners) != 1 || len(got.Bodies) != 1 {
		t.Fatal("候选未绑定固定S/learner/正文")
	}
	if got.State.Build.State.Meta.ConfState.Learners[0] != 2 {
		t.Fatalf("候选learner=%v，want node 2", got.State.Build.State.Meta.ConfState.Learners)
	}
	term, termErr := r.memory.Term(info.State.Meta.AppliedIndex)
	if termErr != nil || term != info.State.Meta.AppliedTerm {
		t.Fatalf("固定S的真实raft term不一致: got=%d want=%d err=%v", term, info.State.Meta.AppliedTerm, termErr)
	}
	rows, err := b.Rows(storage.DefaultStateSnapshotRowsLimits())
	if err != nil {
		t.Fatal(err)
	}
	snapshotCandidateVerifyDisk(t, filepath.Join(r.directory.RunDir(), "body"), rows.Info, rows.BodyRefs, got.Bodies, got.BodyBytes)
	buildStateFileDisk(t, statePath, rows, got.State.File)
	var referencedBytes uint64
	for _, ref := range rows.BodyRefs {
		referencedBytes += snapshotCandidateBodyRecordOverhead + ref.Length
	}
	if len(got.Bodies) != 0 && got.BodyBytes <= snapshotCandidateBodyHeaderBytes+referencedBytes {
		t.Fatal("完整段Size未计入未引用旧记录")
	}
}

func TestSnapshotCandidateRF3(t *testing.T) {
	h := newAuthorizedHarness(t, []uint64{1, 2, 3}, nil)
	t.Cleanup(func() { h.close(t) })
	p, err := proposeFixtureCommand(h.leader(t), h.ctx, runnerPublish())
	if err != nil {
		t.Fatal(err)
	}
	h.pump(t)
	out := snapshotRecv(t, p.Done)
	if out.Err != nil {
		t.Fatal(out.Err)
	}
	ids := map[[16]byte]bool{}
	var logicalState *storage.StateSnapshotInfo
	for _, r := range h.nodes {
		b, err := r.BeginSnapshotBuild(h.ctx, storage.DefaultStateSnapshotReadLimits())
		if err != nil {
			t.Fatal(err)
		}
		statePath := snapshotCandidatePath(t)
		got, err := b.WriteCandidate(statePath, snapshotCandidateLimits(b))
		if err != nil {
			t.Fatal(err)
		}
		rows, err := b.Rows(storage.DefaultStateSnapshotRowsLimits())
		if err != nil {
			t.Fatal(err)
		}
		if len(got.Bodies) != 1 || len(got.State.File.BodyRefs) != 1 || !reflect.DeepEqual(got.State.File.BodyRefs, rows.BodyRefs) {
			t.Fatal("RF3本地ref不一致")
		}
		buildStateFileDisk(t, statePath, rows, got.State.File)
		state := got.State.Build.State
		if logicalState == nil {
			copy := state
			logicalState = &copy
		} else if !reflect.DeepEqual(*logicalState, state) {
			t.Fatal("RF3节点逻辑State不一致")
		}
		ids[got.Bodies[0].Descriptor.SegmentID] = true
		snapshotCandidateVerifyDisk(t, filepath.Join(r.directory.RunDir(), "body"), rows.Info, rows.BodyRefs, got.Bodies, got.BodyBytes)
		if err := b.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if len(ids) != 3 {
		t.Fatalf("RF3本地正文段数=%d", len(ids))
	}
}

func TestSnapshotCandidateMultiSegmentAndOrphan(t *testing.T) {
	r, b, stores, refs, bodyDir, orphanID, _ := snapshotCandidateFixture(t, snapshotBarrierOps{}, []int{2, 1}, true)
	got, err := b.WriteCandidate(snapshotCandidatePath(t), snapshotCandidateLimits(b))
	if err != nil {
		t.Fatal(err)
	}
	rows, err := b.Rows(storage.DefaultStateSnapshotRowsLimits())
	if err != nil {
		t.Fatal(err)
	}
	wantCounts := make(map[[16]byte]int)
	for _, ref := range refs {
		wantCounts[ref.SegmentID]++
	}
	if len(refs) != 3 || len(got.Bodies) != 2 || len(wantCounts) != len(got.Bodies) {
		t.Fatalf("分组/多ref不符: %+v", got.Bodies)
	}
	for _, check := range got.Bodies {
		// 此夹具refs无重复；直接从固定源计数，不用被测分组函数计算期望值。
		want := wantCounts[check.Descriptor.SegmentID]
		if want == 0 || check.References != want {
			t.Fatalf("按固定源独立计refs数量不符: got=%+v want=%d", check, want)
		}
	}
	snapshotCandidateVerifyDisk(t, bodyDir, rows.Info, refs, got.Bodies, got.BodyBytes)
	view, err := stores.Catalog.View(orphanID)
	if err != nil || view.Sealed {
		t.Fatal("未引用完整段被封存", view, err)
	}
	if !r.runtime.enabled.Load() || stores.Catalog.Stats().Blocked {
		t.Fatal("健康候选改变源状态")
	}
}

func TestSnapshotCandidateNoBodyReferences(t *testing.T) {
	var seals, writes atomic.Int32
	ops := snapshotBarrierOps{sealBody: func(s *storage.BodyStore, scope logcodec.Scope, id [16]byte, refs []storage.BodyRef, limits storage.BodyVerifyLimits) (storage.BodySegmentCheck, error) {
		seals.Add(1)
		return s.SealSegment(scope, id, refs, limits)
	}, writeStateFile: func(ctx context.Context, path string, id storage.Identity, rows storage.StateSnapshotRows, limits storage.StateSnapshotFileLimits) (storage.StateSnapshotFileCheck, error) {
		writes.Add(1)
		return storage.WriteStateSnapshotFile(ctx, path, id, rows, limits)
	}}
	r, b, _, refs, _, _, _ := snapshotCandidateFixture(t, ops, []int{}, false)
	got, err := b.WriteCandidate(snapshotCandidatePath(t), snapshotCandidateLimits(b))
	if err != nil || len(refs) != 0 || got.Bodies != nil || got.BodyBytes != 0 || seals.Load() != 0 || writes.Load() != 1 {
		t.Fatalf("空正文候选错误: %+v %v", got, err)
	}
	if !r.runtime.enabled.Load() {
		t.Fatal("空正文停用运行")
	}
}

func TestSnapshotCandidateArgumentsBeforeIO(t *testing.T) {
	var rows, seals, writes atomic.Int32
	ops := snapshotBarrierOps{rows: func(v *storage.StateSnapshotRead, ctx context.Context, l storage.StateSnapshotRowsLimits) (storage.StateSnapshotRows, error) {
		rows.Add(1)
		return v.Rows(ctx, l)
	}, sealBody: func(s *storage.BodyStore, scope logcodec.Scope, id [16]byte, refs []storage.BodyRef, l storage.BodyVerifyLimits) (storage.BodySegmentCheck, error) {
		seals.Add(1)
		return s.SealSegment(scope, id, refs, l)
	}, writeStateFile: func(ctx context.Context, p string, id storage.Identity, r storage.StateSnapshotRows, l storage.StateSnapshotFileLimits) (storage.StateSnapshotFileCheck, error) {
		writes.Add(1)
		return storage.WriteStateSnapshotFile(ctx, p, id, r, l)
	}}
	_, b, _, _, _, _, _ := snapshotCandidateFixture(t, ops, []int{1}, false)
	base := snapshotCandidateLimits(b)
	bad := []SnapshotCandidateLimits{base, base, base, base, base, base, base, base, base, base}
	bad[0].State.Read.MaxReferences++
	bad[1].State.Read.MaxRowBytes++
	bad[2].State.Read.MaxScanBytes++
	bad[3].Body.MaxSegmentBytes = 91
	bad[4].Body.MaxRecords = 0
	bad[5].Body.MaxReferences = 0
	bad[6].MaxBodySegments = 0
	bad[7].MaxBodySegments = 16385
	bad[8].MaxBodyBytes = 91
	bad[9].State.MaxFileBytes = 0
	for _, l := range bad {
		if got, err := b.WriteCandidate(snapshotCandidatePath(t), l); !errors.Is(err, ErrSnapshotCandidateArgument) || !reflect.DeepEqual(got, SnapshotCandidateCheck{}) {
			t.Fatalf("非法限额未拒绝: %+v %v", got, err)
		}
	}
	if got, err := b.WriteCandidate("relative.state", base); !errors.Is(err, ErrSnapshotCandidateArgument) || !reflect.DeepEqual(got, SnapshotCandidateCheck{}) {
		t.Fatal("相对路径未拒绝", err)
	}
	if rows.Load() != 0 || seals.Load() != 0 || writes.Load() != 0 {
		t.Fatal("参数预检已触碰源/目标")
	}
}

func TestSnapshotCandidateReferenceAndSegmentBudgets(t *testing.T) {
	r, b, stores, refs, _, _, _ := snapshotCandidateFixture(t, snapshotBarrierOps{}, []int{2, 1}, false)
	l := snapshotCandidateLimits(b)
	l.Body.MaxReferences = 1
	if got, err := b.WriteCandidate(snapshotCandidatePath(t), l); !errors.Is(err, storage.ErrBodyVerifyLimit) || !reflect.DeepEqual(got, SnapshotCandidateCheck{}) {
		t.Fatal("单段引用预算未在Seal前拒绝", err)
	}
	if stores.Catalog.Stats().Sealed != 0 {
		t.Fatal("引用预算预检已封存前缀")
	}
	l = snapshotCandidateLimits(b)
	l.MaxBodySegments = 1
	if got, err := b.WriteCandidate(snapshotCandidatePath(t), l); !errors.Is(err, ErrSnapshotCandidateLimit) || !reflect.DeepEqual(got, SnapshotCandidateCheck{}) {
		t.Fatal("段数预算未预检", err)
	}
	if stores.Catalog.Stats().Sealed != 0 || !r.runtime.enabled.Load() || stores.Catalog.Stats().Blocked {
		t.Fatal("预算拒绝改变健康/封存")
	}
	l.MaxBodySegments = 2
	if got, err := b.WriteCandidate(snapshotCandidatePath(t), l); err != nil || len(got.Bodies) != 2 || len(refs) != 3 {
		t.Fatal("健康预算重试失败", err)
	}
}

func TestSnapshotCandidateBytePrefixRetry(t *testing.T) {
	_, b, stores, refs, _, _, _ := snapshotCandidateFixture(t, snapshotBarrierOps{}, []int{1, 1}, false)
	rows, err := b.Rows(storage.DefaultStateSnapshotRowsLimits())
	if err != nil {
		t.Fatal(err)
	}
	groups, err := snapshotCandidateGroups(refs, rows.Info, 1<<20)
	if err != nil || len(groups) != 2 || len(groups[0].refs) != 1 {
		t.Fatalf("字节预算fixture分组错误: %d %v", len(groups), err)
	}
	l := snapshotCandidateLimits(b)
	firstBytes := snapshotCandidateBodyHeaderBytes + snapshotCandidateBodyRecordOverhead + groups[0].refs[0].Length
	l.MaxBodyBytes = firstBytes
	got, err := b.WriteCandidate(snapshotCandidatePath(t), l)
	if !errors.Is(err, storage.ErrBodyVerifyLimit) || !reflect.DeepEqual(got, SnapshotCandidateCheck{}) {
		t.Fatal("总字节超限未拒绝", err)
	}
	if stores.Catalog.Stats().Sealed != 1 {
		t.Fatalf("prefix未保留: %+v", stores.Catalog.Stats())
	}
	l.MaxBodyBytes = 1 << 20
	got, err = b.WriteCandidate(snapshotCandidatePath(t), l)
	if err != nil || len(got.Bodies) != 2 || got.BodyBytes <= firstBytes {
		t.Fatal("提高预算后全组重新验证失败", err)
	}
	if stores.Catalog.Stats().Sealed != 2 {
		t.Fatal("prefix retry未幂等完成")
	}
}

func TestSnapshotCandidateRecordBudgetRetry(t *testing.T) {
	_, b, stores, refs, _, _, _ := snapshotCandidateFixture(t, snapshotBarrierOps{}, []int{1, 2}, false)
	rows, err := b.Rows(storage.DefaultStateSnapshotRowsLimits())
	if err != nil {
		t.Fatal(err)
	}
	groups, err := snapshotCandidateGroups(refs, rows.Info, 1<<20)
	if err != nil || len(groups) != 2 {
		t.Fatalf("预算fixture分组不符: %d %v", len(groups), err)
	}
	wantPrefix := 0
	for _, group := range groups {
		if len(group.refs) > 1 {
			break
		}
		wantPrefix++
	}
	l := snapshotCandidateLimits(b)
	l.Body.MaxRecords = 1
	got, err := b.WriteCandidate(snapshotCandidatePath(t), l)
	if !errors.Is(err, storage.ErrBodyVerifyLimit) || !reflect.DeepEqual(got, SnapshotCandidateCheck{}) {
		t.Fatal("records预算未拒绝", err)
	}
	if stores.Catalog.Stats().Sealed != wantPrefix {
		t.Fatalf("随机SID排序下已成功Seal的前缀未保留: got=%d want=%d", stores.Catalog.Stats().Sealed, wantPrefix)
	}
	l.Body.MaxRecords = 3
	got, err = b.WriteCandidate(snapshotCandidatePath(t), l)
	if err != nil || len(got.Bodies) != 2 {
		t.Fatal("提高records预算重试失败", err)
	}
}

func TestSnapshotCandidateTargetFailureKeepsSealedFacts(t *testing.T) {
	causeA, causeB := errors.New("writer故障A"), errors.New("writer故障B")
	injected := errors.Join(storage.ErrBodyVerifyFormat, storage.ErrStateSnapshotIO, causeA, causeB)
	var calls atomic.Int32
	ops := snapshotBarrierOps{writeStateFile: func(ctx context.Context, p string, id storage.Identity, rows storage.StateSnapshotRows, l storage.StateSnapshotFileLimits) (storage.StateSnapshotFileCheck, error) {
		if calls.Add(1) == 1 {
			return storage.StateSnapshotFileCheck{}, injected
		}
		return storage.WriteStateSnapshotFile(ctx, p, id, rows, l)
	}}
	r, b, stores, refs, _, _, _ := snapshotCandidateFixture(t, ops, []int{1}, false)
	path := snapshotCandidatePath(t)
	got, err := b.WriteCandidate(path, snapshotCandidateLimits(b))
	if err != injected || !errors.Is(err, causeA) || !errors.Is(err, causeB) || !reflect.DeepEqual(got, SnapshotCandidateCheck{}) {
		t.Fatal("目标错误未原样返回", err)
	}
	if _, statErr := os.Stat(path); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatal("注入的目标错误不应创建state目标", statErr)
	}
	if !r.runtime.enabled.Load() || stores.Catalog.Stats().Blocked || stores.Catalog.Stats().Sealed != 1 {
		t.Fatal("目标错误错误污染源/丢失body事实")
	}
	path = snapshotCandidatePath(t)
	got, err = b.WriteCandidate(path, snapshotCandidateLimits(b))
	if err != nil || len(got.Bodies) != 1 || len(refs) != 1 {
		t.Fatal("换路径重试失败", err)
	}
}

func TestSnapshotCandidateExistingTarget(t *testing.T) {
	_, b, stores, _, _, _, _ := snapshotCandidateFixture(t, snapshotBarrierOps{}, []int{1}, false)
	path := snapshotCandidatePath(t)
	before := []byte("保留既有state目标")
	if err := os.WriteFile(path, before, 0o600); err != nil {
		t.Fatal(err)
	}
	got, err := b.WriteCandidate(path, snapshotCandidateLimits(b))
	if err == nil || !errors.Is(err, os.ErrExist) || !reflect.DeepEqual(got, SnapshotCandidateCheck{}) {
		t.Fatal("已有目标未保留cause", err)
	}
	after, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(before, after) {
		t.Fatal("writer覆盖已有state目标", err)
	}
	if stores.Catalog.Stats().Sealed != 1 {
		t.Fatal("既有目标错误撤回正文Seal")
	}
}

func TestSnapshotCandidateSourceRowsFaults(t *testing.T) {
	for _, tc := range []struct {
		name   string
		source error
		code   storage.FaultCode
	}{{"format", storage.ErrStateSnapshotFormat, storage.FaultCorrupt}, {"io", storage.ErrStateSnapshotIO, storage.FaultIO}} {
		t.Run(tc.name, func(t *testing.T) {
			ops := snapshotBarrierOps{rows: func(*storage.StateSnapshotRead, context.Context, storage.StateSnapshotRowsLimits) (storage.StateSnapshotRows, error) {
				return storage.StateSnapshotRows{}, tc.source
			}}
			r, b, stores, _, _, _, _ := snapshotCandidateFixture(t, ops, []int{1}, false)
			got, err := b.WriteCandidate(snapshotCandidatePath(t), snapshotCandidateLimits(b))
			if !errors.Is(err, tc.source) || !reflect.DeepEqual(got, SnapshotCandidateCheck{}) || r.runtime.code() != tc.code || !stores.Catalog.Stats().Blocked {
				t.Fatalf("source rows策略错误: %v %v", err, r.runtime.code())
			}
		})
	}
}

func TestSnapshotCandidateRowsMismatchAndMalformedRefs(t *testing.T) {
	for _, mode := range []string{"info", "ref", "offset", "future"} {
		t.Run(mode, func(t *testing.T) {
			var seals atomic.Int32
			ops := snapshotBarrierOps{
				rows: func(v *storage.StateSnapshotRead, ctx context.Context, l storage.StateSnapshotRowsLimits) (storage.StateSnapshotRows, error) {
					rows, err := v.Rows(ctx, l)
					if err == nil && mode == "info" {
						rows.Info.Meta.AppliedIndex++
					}
					if err == nil && mode == "ref" {
						rows.BodyRefs[0].Length = 1 << 40
					}
					if err == nil && mode == "offset" {
						rows.BodyRefs[0].Offset = 1 << 63
					}
					if err == nil && mode == "future" {
						rows.BodyRefs[0].EntryID.Position.Index = rows.Info.Meta.AppliedIndex + 1
					}
					return rows, err
				},
				sealBody: func(*storage.BodyStore, logcodec.Scope, [16]byte, []storage.BodyRef, storage.BodyVerifyLimits) (storage.BodySegmentCheck, error) {
					seals.Add(1)
					return storage.BodySegmentCheck{}, errors.New("不得进入Seal")
				},
			}
			r, b, stores, _, _, _, _ := snapshotCandidateFixture(t, ops, []int{1}, false)
			got, err := b.WriteCandidate(snapshotCandidatePath(t), snapshotCandidateLimits(b))
			if !errors.Is(err, storage.ErrStateSnapshotFormat) || !reflect.DeepEqual(got, SnapshotCandidateCheck{}) || r.runtime.code() != storage.FaultCorrupt || !stores.Catalog.Stats().Blocked || seals.Load() != 0 {
				t.Fatalf("Rows不一致未走源Format路径: %v", err)
			}
		})
	}
	var rowsCalls, seals, writers atomic.Int32
	ops := snapshotBarrierOps{
		rows: func(v *storage.StateSnapshotRead, ctx context.Context, l storage.StateSnapshotRowsLimits) (storage.StateSnapshotRows, error) {
			rowsCalls.Add(1)
			return v.Rows(ctx, l)
		},
		sealBody: func(*storage.BodyStore, logcodec.Scope, [16]byte, []storage.BodyRef, storage.BodyVerifyLimits) (storage.BodySegmentCheck, error) {
			seals.Add(1)
			return storage.BodySegmentCheck{}, errors.New("Rows引用预算拒绝后不得Seal")
		},
		writeStateFile: func(context.Context, string, storage.Identity, storage.StateSnapshotRows, storage.StateSnapshotFileLimits) (storage.StateSnapshotFileCheck, error) {
			writers.Add(1)
			return storage.StateSnapshotFileCheck{}, errors.New("Rows引用预算拒绝后不得写目标")
		},
	}
	_, b, stores, _, _, _, _ := snapshotCandidateFixture(t, ops, []int{2}, false)
	b.mu.Lock()
	b.readLimits.MaxReferences = 1 // 模拟违反固定读取预算的Rows接缝；真实Rows实现会在内部先拒绝。
	b.mu.Unlock()
	got, err := b.WriteCandidate(snapshotCandidatePath(t), snapshotCandidateLimits(b))
	if !errors.Is(err, storage.ErrStateSnapshotLimit) || !reflect.DeepEqual(got, SnapshotCandidateCheck{}) || rowsCalls.Load() != 1 || seals.Load() != 0 || writers.Load() != 0 || !b.runner.runtime.enabled.Load() || stores.Catalog.Stats().Blocked || stores.Catalog.Stats().Sealed != 0 {
		t.Fatalf("超固定引用预算应健康拒绝且不触碰后续阶段: %v", err)
	}
}

func TestSnapshotCandidatePinMembershipBeforeSeal(t *testing.T) {
	var seals, writers atomic.Int32
	ops := snapshotBarrierOps{
		rows: func(v *storage.StateSnapshotRead, ctx context.Context, l storage.StateSnapshotRowsLimits) (storage.StateSnapshotRows, error) {
			rows, err := v.Rows(ctx, l)
			if err == nil {
				rows.BodyRefs[0].SegmentID = [16]byte{0xff}
			}
			return rows, err
		},
		sealBody: func(*storage.BodyStore, logcodec.Scope, [16]byte, []storage.BodyRef, storage.BodyVerifyLimits) (storage.BodySegmentCheck, error) {
			seals.Add(1)
			return storage.BodySegmentCheck{}, errors.New("pin外SID不得进入Seal")
		},
		writeStateFile: func(context.Context, string, storage.Identity, storage.StateSnapshotRows, storage.StateSnapshotFileLimits) (storage.StateSnapshotFileCheck, error) {
			writers.Add(1)
			return storage.StateSnapshotFileCheck{}, errors.New("pin外SID不得进入writer")
		},
	}
	r, b, stores, _, _, _, allowCloseError := snapshotCandidateFixture(t, ops, []int{1}, false)
	got, err := b.WriteCandidate(snapshotCandidatePath(t), snapshotCandidateLimits(b))
	if !errors.Is(err, ErrSnapshotCandidateConflict) || !reflect.DeepEqual(got, SnapshotCandidateCheck{}) || seals.Load() != 0 || writers.Load() != 0 || r.runtime.code() != storage.FaultApply || !stores.Catalog.Stats().Blocked {
		t.Fatalf("pin外正文未在Seal前冻结拒绝: %v", err)
	}
	if closeErr := b.Close(); !errors.Is(closeErr, storage.ErrBodyCatalogHeld) {
		t.Fatalf("pin验证失败后Close未Held: %v", closeErr)
	}
	allowCloseError()
}

func TestSnapshotCandidateErrorTreeRecovery(t *testing.T) {
	if !snapshotCandidateRecoverable(errors.Join(storage.ErrBodyVerifyLimit, context.Canceled)) {
		t.Fatal("全为已知健康叶子的Join应可恢复")
	}
	if snapshotCandidateRecoverable(errors.Join(storage.ErrBodyVerifyLimit, errors.New("未知source cause"))) {
		t.Fatal("Limit+未知cause被误判健康")
	}
	if snapshotCandidateRecoverable(errors.Join(storage.ErrBodyVerifyLimit, storage.ErrBodyVerifyIO)) {
		t.Fatal("Limit+IO被误判健康")
	}
	if snapshotCandidateRecoverable(errors.Join(storage.ErrBodyVerifyLimit, &storage.Fault{Code: storage.FaultCorrupt, Cause: errors.New("typed fault")})) {
		t.Fatal("Fault+Limit被误判健康")
	}
}

func TestSnapshotCandidateGroupReferenceCanonicalization(t *testing.T) {
	_, b, _, refs, _, _, _ := snapshotCandidateFixture(t, snapshotBarrierOps{}, []int{1}, false)
	rows, err := b.Rows(storage.DefaultStateSnapshotRowsLimits())
	if err != nil || len(refs) != 1 {
		t.Fatal("fixture缺少唯一引用", err)
	}
	duplicate := append(slices.Clone(refs), refs[0])
	if _, err := snapshotCandidateGroups(duplicate, rows.Info, 1); !errors.Is(err, storage.ErrBodyVerifyLimit) {
		t.Fatalf("原始输入数量未先计预算: %v", err)
	}
	groups, err := snapshotCandidateGroups(duplicate, rows.Info, 2)
	if err != nil || len(groups) != 1 || len(groups[0].refs) != 1 || groups[0].refs[0] != refs[0] {
		t.Fatalf("完全相同的引用未规范化为唯一ref: %+v %v", groups, err)
	}
	conflict := refs[0]
	conflict.Checksum[0]++
	if _, err := snapshotCandidateGroups([]storage.BodyRef{refs[0], conflict}, rows.Info, 2); !errors.Is(err, storage.ErrStateSnapshotFormat) {
		t.Fatalf("同位置不同字段未按Format拒绝: %v", err)
	}
	future := refs[0]
	future.EntryID.Position.Index = rows.Info.Meta.AppliedIndex + 1
	if _, err := snapshotCandidateGroups([]storage.BodyRef{future}, rows.Info, 2); !errors.Is(err, storage.ErrStateSnapshotFormat) {
		t.Fatalf("未来Position未走Format路径: %v", err)
	}
	differentOffset := refs[0]
	differentOffset.Offset += snapshotCandidateBodyRecordOverhead + differentOffset.Length
	groups, err = snapshotCandidateGroups([]storage.BodyRef{refs[0], differentOffset}, rows.Info, 2)
	if err != nil || len(groups) != 1 || len(groups[0].refs) != 2 {
		t.Fatalf("相同EntryID的不同物理offset被错误拒绝: %+v %v", groups, err)
	}
}

func TestSnapshotCandidateBodySizeAndRowsBudgets(t *testing.T) {
	_, b, stores, _, _, _, _ := snapshotCandidateFixture(t, snapshotBarrierOps{}, []int{1}, false)
	l := snapshotCandidateLimits(b)
	l.Body.MaxSegmentBytes = 92
	got, err := b.WriteCandidate(snapshotCandidatePath(t), l)
	if !errors.Is(err, storage.ErrBodyVerifyLimit) || !reflect.DeepEqual(got, SnapshotCandidateCheck{}) || stores.Catalog.Stats().Sealed != 0 {
		t.Fatal("native Lstat前尺寸预算拒绝不符", err)
	}
	if !b.runner.runtime.enabled.Load() || stores.Catalog.Stats().Blocked {
		t.Fatal("纯正文Limit冻结来源")
	}

	l = snapshotCandidateLimits(b)
	l.State.Rows.MaxRows = 1
	got, err = b.WriteCandidate(snapshotCandidatePath(t), l)
	if !errors.Is(err, storage.ErrStateSnapshotLimit) || !reflect.DeepEqual(got, SnapshotCandidateCheck{}) {
		t.Fatal("State Rows预算未原样拒绝", err)
	}
	if !b.runner.runtime.enabled.Load() || stores.Catalog.Stats().Blocked || stores.Catalog.Stats().Sealed != 0 {
		t.Fatal("纯Rows Limit冻结来源或封存正文")
	}
}

func TestSnapshotCandidateBodyFormatFreezeAndCloseHeld(t *testing.T) {
	r, ctx, sourceFaultObserved, guardReleased := snapshotCandidateBodyFormatRunner(t, snapshotBarrierOps{})
	snapshotReservePages(t, r, ctx)
	b, err := r.BeginSnapshotBuild(ctx, storage.DefaultStateSnapshotReadLimits())
	if err != nil {
		t.Fatal(err)
	}
	rows, err := b.Rows(storage.DefaultStateSnapshotRowsLimits())
	if err != nil || len(rows.BodyRefs) == 0 {
		t.Fatal("缺少真实BodyRef", err)
	}
	bodyDir := filepath.Join(r.directory.RunDir(), "body")
	path := snapshotCandidateSegmentPath(t, bodyDir, rows.BodyRefs[0].SegmentID)
	file, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = file.WriteAt([]byte{0}, 0); err != nil {
		t.Fatal(err)
	}
	if err = file.Close(); err != nil {
		t.Fatal(err)
	}
	got, err := b.WriteCandidate(snapshotCandidatePath(t), snapshotCandidateLimits(b))
	sourceFaultObserved.Store(errors.Is(err, storage.ErrBodyVerifyFormat))
	if !errors.Is(err, storage.ErrBodyVerifyFormat) || !reflect.DeepEqual(got, SnapshotCandidateCheck{}) || r.runtime.code() != storage.FaultCorrupt || !r.catalog.Stats().Blocked {
		t.Fatalf("坏正文未freeze/corrupt: %v", err)
	}
	view, err := r.catalog.View(rows.BodyRefs[0].SegmentID)
	if err != nil || view.References < 2 {
		t.Fatalf("frozen build pin丢失: %+v %v", view, err)
	}
	closeErr := b.Close()
	if !errors.Is(closeErr, storage.ErrBodyCatalogHeld) {
		t.Fatalf("Close未报告Held: %v", closeErr)
	}
	if snapshotRegistered(r) != 0 {
		t.Fatal("Close未注销槽")
	}
	closeCtx, closeCancel := context.WithTimeout(context.Background(), 15*time.Second)
	runErr := r.Close(closeCtx)
	closeCancel()
	if !errors.Is(runErr, storage.ErrBodyCatalogHeld) || !errors.Is(runErr, storage.ErrBodyVerifyFormat) || !snapshotCandidateLeavesOnly(runErr, storage.ErrBodyCatalogHeld, storage.ErrBodyVerifyFormat) {
		t.Fatalf("Runner.Close未保留Held/native cause: %v", runErr)
	}
	select {
	case <-r.done:
	default:
		t.Fatal("Runner.Close返回前未完成全部真实资源关闭")
	}
	snapshotGuardHeld(t, r)
	if err := r.directory.Close(); err != nil {
		t.Fatal("仅释放自有fixture Directory guard", err)
	}
	guardReleased.Store(true)
}

func TestSnapshotCandidateSealUnknownAndCheckConflict(t *testing.T) {
	unknown := errors.New("未知native seal cause")
	ops := snapshotBarrierOps{sealBody: func(*storage.BodyStore, logcodec.Scope, [16]byte, []storage.BodyRef, storage.BodyVerifyLimits) (storage.BodySegmentCheck, error) {
		return storage.BodySegmentCheck{}, errors.Join(storage.ErrBodyVerifyLimit, unknown)
	}}
	r, b, stores, _, _, _, allowCloseErr := snapshotCandidateFixture(t, ops, []int{1}, false)
	got, err := b.WriteCandidate(snapshotCandidatePath(t), snapshotCandidateLimits(b))
	if !errors.Is(err, unknown) || !reflect.DeepEqual(got, SnapshotCandidateCheck{}) || r.runtime.code() != storage.FaultIO || !stores.Catalog.Stats().Blocked {
		t.Fatalf("混合Limit+unknown错误误作健康: %v", err)
	}
	if closeErr := b.Close(); !errors.Is(closeErr, storage.ErrBodyCatalogHeld) {
		t.Fatal("Freeze后Close未Held", closeErr)
	}
	allowCloseErr()
	ops = snapshotBarrierOps{sealBody: func(s *storage.BodyStore, scope logcodec.Scope, id [16]byte, refs []storage.BodyRef, l storage.BodyVerifyLimits) (storage.BodySegmentCheck, error) {
		check, err := s.SealSegment(scope, id, refs, l)
		if err == nil {
			check.References++
		}
		return check, err
	}}
	r, b, stores, _, _, _, allowCloseErr = snapshotCandidateFixture(t, ops, []int{1}, false)
	got, err = b.WriteCandidate(snapshotCandidatePath(t), snapshotCandidateLimits(b))
	if !errors.Is(err, ErrSnapshotCandidateConflict) || !reflect.DeepEqual(got, SnapshotCandidateCheck{}) || r.runtime.code() != storage.FaultApply || !stores.Catalog.Stats().Blocked {
		t.Fatalf("坏Check未freeze/apply: %v", err)
	}
	if closeErr := b.Close(); !errors.Is(closeErr, storage.ErrBodyCatalogHeld) {
		t.Fatal("坏Check Freeze后Close未Held", closeErr)
	}
	allowCloseErr()
}

func TestSnapshotCandidateCatalogConflictFaultApply(t *testing.T) {
	ops := snapshotBarrierOps{catalogSeal: func(*storage.BodyCatalog, storage.SnapshotBody) error { return storage.ErrBodyCatalogConflict }}
	r, b, stores, _, _, _, allowCloseErr := snapshotCandidateFixture(t, ops, []int{1}, false)
	got, err := b.WriteCandidate(snapshotCandidatePath(t), snapshotCandidateLimits(b))
	if !errors.Is(err, storage.ErrBodyCatalogConflict) || !reflect.DeepEqual(got, SnapshotCandidateCheck{}) || r.runtime.code() != storage.FaultApply || !stores.Catalog.Stats().Blocked {
		t.Fatalf("Catalog冲突分类错误: %v", err)
	}
	if closeErr := b.Close(); !errors.Is(closeErr, storage.ErrBodyCatalogHeld) {
		t.Fatal("Catalog Freeze后Close未Held", closeErr)
	}
	allowCloseErr()
}

func TestSnapshotCandidateCatalogLimitHealthyRetry(t *testing.T) {
	var calls atomic.Int32
	ops := snapshotBarrierOps{catalogSeal: func(c *storage.BodyCatalog, body storage.SnapshotBody) error {
		if calls.Add(1) == 1 {
			return storage.ErrBodyCatalogLimit
		}
		return c.Seal(body)
	}}
	r, b, stores, _, _, _, _ := snapshotCandidateFixture(t, ops, []int{1}, false)
	got, err := b.WriteCandidate(snapshotCandidatePath(t), snapshotCandidateLimits(b))
	if !errors.Is(err, storage.ErrBodyCatalogLimit) || !reflect.DeepEqual(got, SnapshotCandidateCheck{}) || !r.runtime.enabled.Load() || stores.Catalog.Stats().Blocked {
		t.Fatalf("纯Catalog容量拒绝改变健康: %v", err)
	}
	got, err = b.WriteCandidate(snapshotCandidatePath(t), snapshotCandidateLimits(b))
	if err != nil || len(got.Bodies) != 1 || calls.Load() != 2 {
		t.Fatalf("Catalog预算拒绝后重试失败: %v", err)
	}
}

func TestSnapshotCandidateSealFaultClassification(t *testing.T) {
	cause := errors.New("native wrapper cause")
	for _, tc := range []struct {
		name    string
		failure error
		code    storage.FaultCode
	}{
		{"io", errors.Join(storage.ErrBodyVerifyIO, cause), storage.FaultIO},
		{"format_io_limit", errors.Join(storage.ErrBodyVerifyFormat, storage.ErrBodyVerifyIO, storage.ErrBodyVerifyLimit, cause), storage.FaultCorrupt},
		{"typed_fault_io_with_format", errors.Join(&storage.Fault{Code: storage.FaultIO, Cause: cause}, storage.ErrBodyVerifyFormat, storage.ErrBodyVerifyLimit), storage.FaultCorrupt},
		{"typed_fault_corrupt", errors.Join(&storage.Fault{Code: storage.FaultCorrupt, Cause: cause}, storage.ErrBodyVerifyIO, storage.ErrBodyVerifyLimit), storage.FaultCorrupt},
		{"typed_fault_io", errors.Join(&storage.Fault{Code: storage.FaultIO, Cause: cause}, storage.ErrBodyVerifyLimit), storage.FaultIO},
		{"seal_state", errors.Join(storage.ErrBodySealState, cause), storage.FaultApply},
		{"unknown", cause, storage.FaultIO},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ops := snapshotBarrierOps{sealBody: func(s *storage.BodyStore, scope logcodec.Scope, id [16]byte, refs []storage.BodyRef, l storage.BodyVerifyLimits) (storage.BodySegmentCheck, error) {
				check, err := s.SealSegment(scope, id, refs, l)
				if err != nil {
					return check, err
				}
				return check, tc.failure
			}}
			r, b, stores, _, _, _, allowCloseError := snapshotCandidateFixture(t, ops, []int{1}, false)
			got, err := b.WriteCandidate(snapshotCandidatePath(t), snapshotCandidateLimits(b))
			if !errors.Is(err, cause) || !reflect.DeepEqual(got, SnapshotCandidateCheck{}) || r.runtime.code() != tc.code || !stores.Catalog.Stats().Blocked {
				t.Fatalf("Seal错误分类不符: %v code=%s", err, r.runtime.code())
			}
			if closeErr := b.Close(); !errors.Is(closeErr, storage.ErrBodyCatalogHeld) {
				t.Fatalf("不可恢复错误未冻结build pin: %v", closeErr)
			}
			allowCloseError()
		})
	}
}

func TestSnapshotCandidateSealReturnsAfterNativeClose(t *testing.T) {
	cause := errors.New("wrapper observed uncertain close")
	var nativeReturned atomic.Bool
	ops := snapshotBarrierOps{sealBody: func(s *storage.BodyStore, scope logcodec.Scope, id [16]byte, refs []storage.BodyRef, l storage.BodyVerifyLimits) (storage.BodySegmentCheck, error) {
		check, err := s.SealSegment(scope, id, refs, l)
		if err == nil {
			nativeReturned.Store(true)
			return check, errors.Join(storage.ErrBodyVerifyIO, cause)
		}
		return check, err
	}}
	r, b, stores, _, _, _, allowCloseError := snapshotCandidateFixture(t, ops, []int{1}, false)
	got, err := b.WriteCandidate(snapshotCandidatePath(t), snapshotCandidateLimits(b))
	if !nativeReturned.Load() || !errors.Is(err, cause) || !errors.Is(err, storage.ErrBodyVerifyIO) || !reflect.DeepEqual(got, SnapshotCandidateCheck{}) || r.runtime.code() != storage.FaultIO || !stores.Catalog.Stats().Blocked {
		t.Fatalf("真实Seal完成后的wrapper错误未保守Freeze: %v", err)
	}
	if closeErr := b.Close(); !errors.Is(closeErr, storage.ErrBodyCatalogHeld) {
		t.Fatalf("frozen pin未Held: %v", closeErr)
	}
	allowCloseError()
}

func TestSnapshotCandidateCloseInFlightAndApplyProgress(t *testing.T) {
	gate := newSnapshotCandidateGate()
	ops := snapshotBarrierOps{sealBody: func(s *storage.BodyStore, scope logcodec.Scope, id [16]byte, refs []storage.BodyRef, l storage.BodyVerifyLimits) (storage.BodySegmentCheck, error) {
		check, err := s.SealSegment(scope, id, refs, l)
		if err == nil {
			gate.wait()
		}
		return check, err
	}}
	r, ctx := snapshotRunner(t, ops)
	t.Cleanup(gate.open)
	snapshotReservePages(t, r, ctx)
	_ = snapshotPublish(t, r, ctx, runnerPublish())
	b, err := r.BeginSnapshotBuild(ctx, storage.DefaultStateSnapshotReadLimits())
	if err != nil {
		t.Fatal(err)
	}
	rows, err := b.Rows(storage.DefaultStateSnapshotRowsLimits())
	if err != nil || len(rows.BodyRefs) == 0 {
		t.Fatal("缺少固定refs", err)
	}
	segment, err := r.catalog.View(rows.BodyRefs[0].SegmentID)
	if err != nil || segment.References < 2 {
		t.Fatal("build pin未保留", segment, err)
	}
	path := snapshotCandidatePath(t)
	done := make(chan snapshotCandidateAnswer, 1)
	go func() {
		c, e := b.WriteCandidate(path, snapshotCandidateLimits(b))
		done <- snapshotCandidateAnswer{c, e}
	}()
	select {
	case <-done:
		t.Fatal("Seal包装在真实native返回前立即完成")
	case <-gate.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("没有进入真实native Seal")
	}
	closeDone := make(chan error, 1)
	go func() { closeDone <- b.Close() }()
	select {
	case <-b.ctx.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("Close未及时取消build context")
	}
	select {
	case err := <-closeDone:
		t.Fatalf("真实Seal退出前Close返回: %v", err)
	case <-time.After(30 * time.Millisecond):
	}
	if out := snapshotPublish(t, r, ctx, runnerPublish()); out.Code != queue.CodeApplied {
		t.Fatalf("Seal等待阻塞owner Apply: %+v", out)
	}
	gate.open()
	out := snapshotRecv(t, done)
	if !errors.Is(out.err, context.Canceled) || !reflect.DeepEqual(out.check, SnapshotCandidateCheck{}) {
		t.Fatalf("迟到Candidate交付: %+v %v", out.check, out.err)
	}
	if err := snapshotRecv(t, closeDone); err != nil {
		t.Fatal(err)
	}
}

func TestSnapshotCandidateCancelStopBeforeWriter(t *testing.T) {
	for _, mode := range []string{"cancel", "stop"} {
		t.Run(mode, func(t *testing.T) {
			gate := newSnapshotCandidateGate()
			var writers atomic.Int32
			ops := snapshotBarrierOps{
				sealBody: func(s *storage.BodyStore, scope logcodec.Scope, id [16]byte, refs []storage.BodyRef, l storage.BodyVerifyLimits) (storage.BodySegmentCheck, error) {
					c, e := s.SealSegment(scope, id, refs, l)
					if e == nil {
						gate.wait()
					}
					return c, e
				},
				writeStateFile: func(ctx context.Context, p string, id storage.Identity, rows storage.StateSnapshotRows, l storage.StateSnapshotFileLimits) (storage.StateSnapshotFileCheck, error) {
					writers.Add(1)
					return storage.WriteStateSnapshotFile(ctx, p, id, rows, l)
				},
			}
			r, b, stores, _, _, _, _ := snapshotCandidateFixture(t, ops, []int{1}, false)
			t.Cleanup(gate.open)
			path := snapshotCandidatePath(t)
			done := make(chan snapshotCandidateAnswer, 1)
			go func() {
				c, e := b.WriteCandidate(path, snapshotCandidateLimits(b))
				done <- snapshotCandidateAnswer{c, e}
			}()
			select {
			case <-done:
				t.Fatal("native Seal前提前返回")
			case <-gate.entered:
			case <-time.After(5 * time.Second):
				t.Fatal("未进入Seal")
			}
			if mode == "cancel" {
				b.cancel()
			} else {
				r.runtime.disable(storage.FaultStopped)
			}
			gate.open()
			out := snapshotRecv(t, done)
			if mode == "cancel" && !errors.Is(out.err, context.Canceled) {
				t.Fatal(out.err)
			}
			if mode == "stop" && !errors.Is(out.err, ErrStopped) && !errors.Is(out.err, context.Canceled) {
				t.Fatal(out.err)
			}
			if !reflect.DeepEqual(out.check, SnapshotCandidateCheck{}) || writers.Load() != 0 {
				t.Fatal("失去资格后仍写state候选")
			}
			if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
				t.Fatal("body失败前已创建state目标", err)
			}
			if stores.Catalog.Stats().Blocked {
				t.Fatal("取消或停止错误冻结了仍健康的Body")
			}
			if mode == "cancel" && !r.runtime.enabled.Load() {
				t.Fatal("正常取消改变Runner健康状态")
			}
		})
	}
}

func TestSnapshotCandidateFinalGateAfterWriter(t *testing.T) {
	for _, mode := range []string{"cancel", "stop"} {
		t.Run(mode, func(t *testing.T) {
			var cancelBuild func()
			var stopRuntime func()
			var writes atomic.Int32
			ops := snapshotBarrierOps{writeStateFile: func(ctx context.Context, p string, id storage.Identity, rows storage.StateSnapshotRows, l storage.StateSnapshotFileLimits) (storage.StateSnapshotFileCheck, error) {
				check, err := storage.WriteStateSnapshotFile(ctx, p, id, rows, l)
				if err == nil {
					writes.Add(1)
					if mode == "cancel" {
						cancelBuild()
					} else {
						stopRuntime()
					}
				}
				return check, err
			}}
			r, b, stores, _, _, _, _ := snapshotCandidateFixture(t, ops, []int{1}, false)
			cancelBuild = b.cancel
			// disable会触发已有watcher取消buildCtx；保持默认预算与超时，覆盖真实ErrStopped/context.Canceled竞争。
			stopRuntime = func() { r.runtime.disable(storage.FaultStopped) }
			path := snapshotCandidatePath(t)
			got, err := b.WriteCandidate(path, snapshotCandidateLimits(b))
			if !reflect.DeepEqual(got, SnapshotCandidateCheck{}) || writes.Load() != 1 {
				t.Fatalf("最终gate未拒绝已写候选: %+v %v", got, err)
			}
			if mode == "cancel" && (!errors.Is(err, context.Canceled) || !r.runtime.enabled.Load()) {
				t.Fatalf("正常取消被误分类: %v", err)
			}
			if mode == "stop" && !errors.Is(err, ErrStopped) && !errors.Is(err, context.Canceled) {
				t.Fatalf("stop被误分类: %v", err)
			}
			if _, statErr := os.Stat(path); statErr != nil {
				t.Fatalf("writer已成功，物理候选应留给调用者管理: %v", statErr)
			}
			if stores.Catalog.Stats().Blocked {
				t.Fatal("最终gate拒绝冻结已完成Body")
			}
		})
	}
}

func TestSnapshotCandidateFourSlotsIncludeClosingBuild(t *testing.T) {
	gate := newSnapshotCandidateGate()
	ops := snapshotBarrierOps{sealBody: func(s *storage.BodyStore, scope logcodec.Scope, id [16]byte, refs []storage.BodyRef, l storage.BodyVerifyLimits) (storage.BodySegmentCheck, error) {
		check, err := s.SealSegment(scope, id, refs, l)
		if err == nil {
			gate.wait()
		}
		return check, err
	}}
	r, ctx := snapshotRunner(t, ops)
	t.Cleanup(gate.open)
	snapshotReservePages(t, r, ctx)
	_ = snapshotPublish(t, r, ctx, runnerPublish())
	b, err := r.BeginSnapshotBuild(ctx, storage.DefaultStateSnapshotReadLimits())
	if err != nil {
		t.Fatal(err)
	}
	rows, err := b.Rows(storage.DefaultStateSnapshotRowsLimits())
	if err != nil || len(rows.BodyRefs) == 0 {
		t.Fatal("缺少固定refs", err)
	}
	path := snapshotCandidatePath(t)
	done := make(chan snapshotCandidateAnswer, 1)
	go func() {
		c, e := b.WriteCandidate(path, snapshotCandidateLimits(b))
		done <- snapshotCandidateAnswer{c, e}
	}()
	select {
	case <-done:
		t.Fatal("真实Seal未开始即返回")
	case <-gate.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("未进入真实Seal")
	}
	type reserved struct {
		build  *SnapshotBuild
		cancel context.CancelFunc
	}
	var held []reserved
	reserve := func() error {
		child, cancel := context.WithCancel(ctx)
		x, reserveErr := r.reserveSnapshot(&snapshotAttempt{ctx: child, cancel: cancel, limits: storage.DefaultStateSnapshotReadLimits()}, r.runtime.epoch())
		if reserveErr != nil {
			cancel()
			return reserveErr
		}
		held = append(held, reserved{x, cancel})
		return nil
	}
	for i := 0; i < 3; i++ {
		if err := reserve(); err != nil {
			t.Fatal(err)
		}
	}
	if err := reserve(); !errors.Is(err, ErrSnapshotBuildLimit) {
		t.Fatalf("第五槽未拒绝: %v", err)
	}
	closeDone := make(chan error, 1)
	go func() { closeDone <- b.Close() }()
	select {
	case <-b.ctx.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("Close未及时取消build context")
	}
	select {
	case err := <-closeDone:
		t.Fatalf("closing候选提前释放槽: %v", err)
	case <-time.After(30 * time.Millisecond):
	}
	if err := reserve(); !errors.Is(err, ErrSnapshotBuildLimit) {
		t.Fatalf("closing build未占槽: %v", err)
	}
	gate.open()
	out := snapshotRecv(t, done)
	if !errors.Is(out.err, context.Canceled) || !reflect.DeepEqual(out.check, SnapshotCandidateCheck{}) {
		t.Fatalf("closing结果未拒绝: %+v %v", out.check, out.err)
	}
	if err := snapshotRecv(t, closeDone); err != nil {
		t.Fatal(err)
	}
	if err := reserve(); err != nil {
		t.Fatalf("真实Close退出后槽仍未释放: %v", err)
	}
	for _, x := range held {
		x.cancel()
		if err := x.build.Close(); err != nil {
			t.Fatal(err)
		}
	}
	snapshotWaitEmpty(t, r)
}

func TestSnapshotCandidateOutputClones(t *testing.T) {
	var saved []storage.BodySegmentCheck
	ops := snapshotBarrierOps{sealBody: func(s *storage.BodyStore, scope logcodec.Scope, id [16]byte, refs []storage.BodyRef, l storage.BodyVerifyLimits) (storage.BodySegmentCheck, error) {
		c, e := s.SealSegment(scope, id, refs, l)
		if e == nil {
			saved = append(saved, c)
		}
		return c, e
	}}
	_, b, _, refs, _, _, _ := snapshotCandidateFixture(t, ops, []int{2, 1}, false)
	firstPath := snapshotCandidatePath(t)
	secondPath := snapshotCandidatePath(t)
	first, err := b.WriteCandidate(firstPath, snapshotCandidateLimits(b))
	if err != nil {
		t.Fatal(err)
	}
	second, err := b.WriteCandidate(secondPath, snapshotCandidateLimits(b))
	if err != nil {
		t.Fatal(err)
	}
	rows, err := b.Rows(storage.DefaultStateSnapshotRowsLimits())
	if err != nil {
		t.Fatal(err)
	}
	buildStateFileDisk(t, firstPath, rows, first.State.File)
	buildStateFileDisk(t, secondPath, rows, second.State.File)
	// 两次逻辑候选应一致；独立 bbolt 文件的物理页分配与 SHA 不要求跨数据库相等。
	if !reflect.DeepEqual(first.State.Build, second.State.Build) ||
		!reflect.DeepEqual(first.State.File.Info, second.State.File.Info) ||
		!slices.Equal(first.State.File.BodyRefs, second.State.File.BodyRefs) ||
		first.State.File.LogicalBytes != second.State.File.LogicalBytes ||
		first.State.File.RowCount != second.State.File.RowCount ||
		!reflect.DeepEqual(first.Bodies, second.Bodies) || first.BodyBytes != second.BodyBytes ||
		len(first.Bodies) != 2 || len(saved) != 4 {
		t.Fatalf("候选复验逻辑结果不一致: first=%+v second=%+v saved=%d", first, second, len(saved))
	}
	originalBuild := cloneSnapshotBuildInfo(second.State.Build)
	originalFileInfo := cloneSnapshotBuildInfo(SnapshotBuildInfo{State: second.State.File.Info}).State
	originalRefs := slices.Clone(second.State.File.BodyRefs)
	originalBodies := slices.Clone(second.Bodies)
	for _, ids := range [][]uint64{first.State.Build.State.Meta.ConfState.Voters, first.State.Build.State.Meta.ConfState.Learners, first.State.Build.State.Meta.ConfState.VotersOutgoing, first.State.Build.State.Meta.ConfState.LearnersNext} {
		if len(ids) == 0 {
			t.Fatal("ConfState fixture缺项")
		}
		ids[0]++
	}
	for _, ids := range [][]uint64{first.State.File.Info.Meta.ConfState.Voters, first.State.File.Info.Meta.ConfState.Learners, first.State.File.Info.Meta.ConfState.VotersOutgoing, first.State.File.Info.Meta.ConfState.LearnersNext} {
		if len(ids) == 0 {
			t.Fatal("File.Info ConfState fixture缺项")
		}
		ids[0]++
	}
	first.State.File.BodyRefs[0].Length++
	first.Bodies[0].Descriptor.Size++
	if !reflect.DeepEqual(second.State.Build, originalBuild) || !reflect.DeepEqual(second.State.File.Info, originalFileInfo) || !slices.Equal(second.State.File.BodyRefs, originalRefs) || !reflect.DeepEqual(second.Bodies, originalBodies) || !reflect.DeepEqual(saved[0], saved[2]) || second.State.File.BodyRefs[0] != refs[0] {
		t.Fatal("两次Build/refs/Bodies与接缝保存值存在别名")
	}
	rows, err = b.Rows(storage.DefaultStateSnapshotRowsLimits())
	if err != nil || !reflect.DeepEqual(rows.BodyRefs, refs) {
		t.Fatal("输出突变影响固定事务", err)
	}
}
