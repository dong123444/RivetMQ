package storage

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"go.etcd.io/etcd/server/v3/storage/wal"
	"go.etcd.io/etcd/server/v3/storage/wal/walpb"
	"go.etcd.io/raft/v3/raftpb"
)

type snapshotWALSpy struct {
	walWriterSpy
	markerErr, releaseErr error
}

func TestWALSnapshotPendingCannotReleaseBeyondEligibleAnchor(t *testing.T) {
	w := &snapshotWALSpy{}
	s := &logStore{writer: w, snapshotHigh: snapshotWALMarker(120), snapshotAnchor: 50, lastHardState: raftpb.HardState{Term: 1, Commit: 90}}
	if err := s.ReleaseLockTo(80); !errors.Is(err, ErrSnapshotConflict) || len(w.calls) != 0 || s.failed {
		t.Fatalf("pending marker授权了旧恢复链之外的锁释放: %v %v", err, w.calls)
	}
}

func snapshotWALNative(t *testing.T, rotate bool) (*Directory, *logStore) {
	t.Helper()
	if rotate {
		old := wal.SegmentSizeBytes
		wal.SegmentSizeBytes = 512
		t.Cleanup(func() { wal.SegmentSizeBytes = old })
	}
	d, err := OpenDirectory(t.TempDir(), validIdentity())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := d.Close(); err != nil {
			t.Error(err)
		}
	})
	store, _, err := OpenWAL(d, nil)
	if err != nil {
		t.Fatal(err)
	}
	s := store.(*logStore)
	t.Cleanup(func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	})
	return d, s
}

func snapshotWALAppend(t *testing.T, s *logStore, begin, end uint64) {
	t.Helper()
	entries := make([]raftpb.Entry, 0, end-begin+1)
	for i := begin; i <= end; i++ {
		entries = append(entries, raftpb.Entry{Index: i, Term: 1})
	}
	if err := s.Persist(raftpb.HardState{Term: 1, Vote: 1, Commit: end}, entries); err != nil {
		t.Fatal(err)
	}
}

func TestWALSnapshotScannerEligibleAndPendingMarkers(t *testing.T) {
	d, s := snapshotWALNative(t, false)
	snapshotWALAppend(t, s, 1, 10)
	if err := s.SaveSnapshot(snapshotWALMarker(5)); err != nil {
		t.Fatal(err)
	}
	if err := s.SaveSnapshot(snapshotWALMarker(15)); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	recovered, err := scanSnapshotWAL(d.WALDir(), d.Identity())
	if err != nil || recovered.Anchor.Index != 5 || len(recovered.Markers) != 2 || recovered.Markers[1].Index != 15 || len(recovered.Entries) != 5 || recovered.Entries[0].Index != 6 {
		t.Fatalf("eligible/pending事实选择错误: %+v %v", recovered, err)
	}
	before := walFilesDigest(t, d.WALDir())
	opened, _, err := OpenWAL(d, nil)
	if err == nil {
		_ = opened.Close()
		t.Fatal("缺失最新generation却进入写模式")
	}
	var fault *Fault
	if !errors.As(err, &fault) || fault.Code != FaultCorrupt || !errors.Is(err, ErrSnapshotMissing) || !reflect.DeepEqual(before, walFilesDigest(t, d.WALDir())) {
		t.Fatalf("缺generation拒绝未保字节: %v", err)
	}
}

func TestWALSnapshotOpenVerifiedGenerationAndPendingHighWater(t *testing.T) {
	d, repo := snapshotRepositoryOpenTest(t, "D:")
	f, rows, m, candidate := snapshotRepositoryCandidateTest(t, repo)
	defer func() {
		if e := f.s.Close(); e != nil {
			t.Error(e)
		}
		if e := f.body.Close(); e != nil {
			t.Error(e)
		}
	}()
	if _, err := repo.Publish(context.Background(), m, candidate, f.body.dir); err != nil {
		t.Fatal(err)
	}
	store, _, err := OpenWAL(d, nil)
	if err != nil {
		t.Fatal(err)
	}
	s := store.(*logStore)
	defer func() {
		if e := s.Close(); e != nil {
			t.Error(e)
		}
	}()
	snapshotWALAppend(t, s, 1, m.Index)
	marker := walpb.Snapshot{Index: m.Index, Term: m.Term, ConfState: &m.ConfState}
	if err = s.SaveSnapshot(marker); err != nil {
		t.Fatal(err)
	}
	snapshotWALAppend(t, s, m.Index+1, m.Index+2)
	pending := marker
	pending.Index += 10
	if err = s.SaveSnapshot(pending); err != nil {
		t.Fatal(err)
	}
	if err = s.Close(); err != nil {
		t.Fatal(err)
	}
	store, recovered, err := OpenWAL(d, nil)
	if err != nil {
		t.Fatal(err)
	}
	s = store.(*logStore)
	if recovered.Anchor.Index != rows.Info.Meta.AppliedIndex || len(recovered.Entries) != 2 || recovered.Entries[0].Index != m.Index+1 || s.snapshotHigh.Index != pending.Index || s.snapshotAnchor != m.Index {
		t.Fatalf("官方Open(anchor)/ReadAll事实不一致: %+v high=%d eligible=%d", recovered, s.snapshotHigh.Index, s.snapshotAnchor)
	}
	lower := marker
	lower.Index += 5
	if err = s.SaveSnapshot(lower); !errors.Is(err, ErrSnapshotConflict) || s.failed {
		t.Fatalf("重开丢失pending高水位: %v", err)
	}
}

func TestWALSnapshotOpenVerifiedGenerationFromNonzeroSequence(t *testing.T) {
	oldSize := wal.SegmentSizeBytes
	wal.SegmentSizeBytes = 256
	defer func() { wal.SegmentSizeBytes = oldSize }()
	d, repo := snapshotRepositoryOpenTest(t, "D:")
	f, _, m, _ := snapshotRepositoryCandidateTest(t, repo)
	defer func() {
		if e := f.s.Close(); e != nil {
			t.Error(e)
		}
		if e := f.body.Close(); e != nil {
			t.Error(e)
		}
	}()
	for f.index < 100 {
		f.index++
		if err := f.s.ApplyNoop(raftpb.Entry{Index: f.index, Term: 1}); err != nil {
			t.Fatal(err)
		}
	}
	rows := sfRows(t, f.s)
	m.Generation = [16]byte{0x52}
	m.Index = 100
	m.Term = 1
	m.ConfState = rows.Info.Meta.ConfState
	candidate, err := repo.StateCandidatePath(m.Generation)
	if err != nil {
		t.Fatal(err)
	}
	check, err := WriteStateSnapshotFile(context.Background(), candidate, f.s.identity, rows, DefaultStateSnapshotFileLimits())
	if err != nil {
		t.Fatal(err)
	}
	m.State = SnapshotFile{Name: SnapshotStateName(m.Generation), Size: check.Size, Checksum: check.Checksum}
	if _, err = repo.Publish(context.Background(), m, candidate, f.body.dir); err != nil {
		t.Fatal(err)
	}
	store, _, err := OpenWAL(d, nil)
	if err != nil {
		t.Fatal(err)
	}
	s := store.(*logStore)
	defer func() {
		if e := s.Close(); e != nil {
			t.Error(e)
		}
	}()
	for i := uint64(0); i < 8; i++ {
		snapshotWALAppend(t, s, i*15+1, (i+1)*15)
	}
	marker := walpb.Snapshot{Index: 100, Term: 1, ConfState: &m.ConfState}
	if err = s.SaveSnapshot(marker); err != nil {
		t.Fatal(err)
	}
	if err = s.Close(); err != nil {
		t.Fatal(err)
	}
	names, err := walNames(d.WALDir())
	if err != nil {
		t.Fatal(err)
	}
	start := snapshotWALStart(names, 100)
	if start < 1 {
		t.Fatal("没有实际轮转前缀")
	}
	// 真实冷开完整验证锚点。模拟只移除第一段即中断，保留的后缀必须独立可恢复。
	store, _, err = OpenWAL(d, nil)
	if err != nil {
		t.Fatal(err)
	}
	s = store.(*logStore)
	prefix := ReleasedWALPrefix(s)
	if start < 2 || prefix.directory == nil {
		t.Fatalf("未形成可回收前缀: %v start=%d", names, start)
	}
	bad := prefix
	bad.anchor.Index--
	if err = bad.Reclaim(context.Background(), repo); !errors.Is(err, ErrSnapshotMissing) {
		t.Fatalf("无匹配清单仍可裁剪: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err = prefix.Reclaim(ctx, repo); !errors.Is(err, context.Canceled) {
		t.Fatalf("取消时不应开始删除: %v", err)
	}
	if now, e := walNames(d.WALDir()); e != nil || !reflect.DeepEqual(names, now) {
		t.Fatalf("校验不通过误删日志: %v %v", now, e)
	}
	interrupted := errors.New("第一段已移除后中断")
	err = prefix.reclaim(context.Background(), repo, func(path string) error {
		if e := durableRemoveFile(path); e != nil {
			return e
		}
		return interrupted
	})
	if !errors.Is(err, interrupted) || !errors.Is(err, ErrWALSnapshotUnknown) {
		t.Fatalf("未保留回收中断原因: %v", err)
	}
	if err = s.Close(); err != nil {
		t.Fatal(err)
	}
	if rest, e := walNames(d.WALDir()); e != nil || !reflect.DeepEqual(rest, names[1:]) {
		t.Fatalf("回收未严格限制在连续前缀: %v %v", rest, e)
	}
	store, recovered, err := OpenWAL(d, nil)
	if err != nil {
		t.Fatal(err)
	}
	s = store.(*logStore)
	if recovered.Anchor.Index != 100 || len(recovered.Entries) != 20 || recovered.Entries[0].Index != 101 || s.heldSequence == 0 {
		t.Fatalf("实际官方Open非零首段失败: %+v held=%d", recovered, s.heldSequence)
	}
	if err = s.ReleaseLockTo(100); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		if err = ReleasedWALPrefix(s).Reclaim(context.Background(), repo); err != nil {
			t.Fatal(err)
		}
	}
	if err = s.Close(); err != nil {
		t.Fatal(err)
	}
	if rest, e := walNames(d.WALDir()); e != nil || !reflect.DeepEqual(rest, names[start-1:]) {
		t.Fatalf("未保留起始段及前一段: %v %v", rest, e)
	}
	store, reopened, err := OpenWAL(d, nil)
	if err != nil {
		t.Fatal(err)
	}
	s = store.(*logStore)
	if !reflect.DeepEqual(recovered, reopened) {
		t.Fatal("续办回收后提交位置、快照或后缀变化")
	}
}

func TestWALSnapshotNativeMissingFileIsIO(t *testing.T) {
	p := filepath.Join(t.TempDir(), "missing.wal")
	_, err := walkSnapshotWALSegment(p, 0, true, nil, func(*walpb.Record) error { return nil })
	var fault *Fault
	if !errors.As(err, &fault) || fault.Code != FaultIO || !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("原生缺失丢IO/cause分类: %v", err)
	}
}

func TestWALSnapshotUnknownKeepsDirectoryGuardAfterNativeClose(t *testing.T) {
	d, err := OpenDirectory(t.TempDir(), validIdentity())
	if err != nil {
		t.Fatal(err)
	}
	// 本测试自有目录：断言不明结果仍保guard后，直接关闭测试锁以清理夹具。
	t.Cleanup(func() {
		if closeErr := d.lock.Close(); closeErr != nil {
			t.Error(closeErr)
		}
	})
	store, _, err := OpenWAL(d, nil)
	if err != nil {
		t.Fatal(err)
	}
	s := store.(*logStore)
	t.Cleanup(func() {
		if closeErr := s.Close(); closeErr != nil {
			t.Error(closeErr)
		}
	})
	snapshotWALAppend(t, s, 1, 10)
	cause := errors.New("marker原生保存后注入结果不明")
	s.hook = func(p Point) error {
		if p == AfterWALSave {
			return cause
		}
		return nil
	}
	if err = s.SaveSnapshot(snapshotWALMarker(10)); !errors.Is(err, cause) || !errors.Is(err, ErrWALSnapshotUnknown) {
		t.Fatal(err)
	}
	if err = s.Close(); err != nil {
		t.Fatal(err)
	}
	if err = d.Close(); !errors.Is(err, cause) || !errors.Is(err, ErrWALSnapshotUnknown) {
		t.Fatalf("native关闭后丢失marker不明门禁: %v", err)
	}
	if reopened, openErr := OpenDirectory(d.root, d.Identity()); openErr == nil {
		_ = reopened.Close()
		t.Fatal("marker不明后释放了同目录独占guard")
	}
}

func TestWALSnapshotScannerEmptySuffixAndCommitGap(t *testing.T) {
	for _, commit := range []uint64{10, 11} {
		t.Run(string(rune('a'+commit)), func(t *testing.T) {
			d, s := snapshotWALNative(t, false)
			snapshotWALAppend(t, s, 1, 10)
			if err := s.SaveSnapshot(snapshotWALMarker(10)); err != nil {
				t.Fatal(err)
			}
			if commit > 10 {
				if err := s.Persist(raftpb.HardState{Term: 1, Vote: 1, Commit: commit}, nil); err != nil {
					t.Fatal(err)
				}
			}
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			r, err := scanSnapshotWAL(d.WALDir(), d.Identity())
			if commit == 10 && (err != nil || len(r.Entries) != 0 || r.Anchor.Index != 10) {
				t.Fatalf("空后缀拒绝: %+v %v", r, err)
			}
			if commit == 11 && err == nil {
				t.Fatal("锚点后缺commit条目仍被接受")
			}
		})
	}
}

func TestWALSnapshotScannerCommittedOverwriteRejected(t *testing.T) {
	d, s := snapshotWALNative(t, false)
	snapshotWALAppend(t, s, 1, 3)
	if err := s.Persist(raftpb.HardState{Term: 2, Vote: 1, Commit: 3}, []raftpb.Entry{{Index: 3, Term: 2}}); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := scanSnapshotWAL(d.WALDir(), d.Identity()); err == nil {
		t.Fatal("已提交覆盖没有拒绝")
	}
}

func TestWALSnapshotReleaseAndNonzeroRetainedSequence(t *testing.T) {
	d, s := snapshotWALNative(t, true)
	for i := uint64(0); i < 4; i++ {
		snapshotWALAppend(t, s, i*30+1, (i+1)*30)
	}
	if err := s.SaveSnapshot(snapshotWALMarker(100)); err != nil {
		t.Fatal(err)
	}
	names, err := walNames(d.WALDir())
	if err != nil || len(names) < 3 {
		t.Fatalf("未发生真实轮转: %v %v", names, err)
	}
	// Windows的WAL字节区间锁禁止活跃句柄之外的读取；关闭后取摘要，再真实重开验证锁释放。
	if err = s.Close(); err != nil {
		t.Fatal(err)
	}
	before := snapshotWALRetainedDigest(t, d.WALDir())
	if err = d.acquireWAL(); err != nil {
		t.Fatal(err)
	}
	writer, _, recovered, err := guardedWALOpen(d.WALDir())
	if err != nil {
		d.poisonWAL(err)
		t.Fatal(err)
	}
	s = &logStore{writer: writer, directory: d, snapshotHigh: snapshotWALMarker(100), snapshotAnchor: 100, lastHardState: recovered.HardState}
	t.Cleanup(func() {
		if closeErr := s.Close(); closeErr != nil {
			t.Error(closeErr)
		}
	})
	if err = s.ReleaseLockTo(100); err != nil {
		t.Fatal(err)
	}
	if err = s.ReleaseLockTo(100); err != nil {
		t.Fatal(err)
	}
	if err = verifyWALFileReleased(filepath.Join(d.WALDir(), names[0])); err != nil {
		t.Fatalf("最旧锁未真实关闭: %v", err)
	}
	if err = s.Close(); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(before, snapshotWALRetainedDigest(t, d.WALDir())) {
		t.Fatal("释放锁修改/删除WAL")
	}
	start := snapshotWALStart(names, 100)
	if start < 1 {
		t.Fatal("夹具没有可裁去的前缀")
	}
	// 只裁掉此测试自行创建的临时WAL，验证恢复从非零seq开始的真实路径。
	for _, name := range names[:start] {
		if err = os.Remove(filepath.Join(d.WALDir(), name)); err != nil {
			t.Fatal(err)
		}
	}
	r, err := scanSnapshotWAL(d.WALDir(), d.Identity())
	if err != nil || r.Anchor.Index != 100 || len(r.Entries) != 20 || r.Entries[0].Index != 101 {
		t.Fatalf("非零首段恢复错误: %+v %v", r, err)
	}
}

// 关闭原生WAL后核对所有规范段的实际字节，排除pipeline私有临时文件。
func snapshotWALRetainedDigest(t *testing.T, path string) map[string][32]byte {
	t.Helper()
	names, err := walNamesMode(path, true)
	if err != nil {
		t.Fatal(err)
	}
	result := make(map[string][32]byte, len(names))
	for _, name := range names {
		data, err := os.ReadFile(filepath.Join(path, name))
		if err != nil {
			t.Fatal(err)
		}
		result[name] = sha256.Sum256(data)
	}
	return result
}

func TestWALSnapshotReleaseCannotHideStillOpenHandle(t *testing.T) {
	oldSize := wal.SegmentSizeBytes
	wal.SegmentSizeBytes = 512
	defer func() { wal.SegmentSizeBytes = oldSize }()
	d, err := OpenDirectory(t.TempDir(), validIdentity())
	if err != nil {
		t.Fatal(err)
	}
	store, _, err := OpenWAL(d, nil)
	if err != nil {
		t.Fatal(err)
	}
	s := store.(*logStore)
	native := s.writer
	// 只有本测试替换成spy制造关闭不明；保存真实writer并在退出时确认其全部关闭。
	defer func() {
		s.writer = native
		if e := s.Close(); e != nil {
			t.Error(e)
		}
		if e := d.lock.Close(); e != nil {
			t.Error(e)
		}
	}()
	for i := uint64(0); i < 3; i++ {
		snapshotWALAppend(t, s, i*30+1, (i+1)*30)
	}
	if err := s.SaveSnapshot(snapshotWALMarker(80)); err != nil {
		t.Fatal(err)
	}
	w := &snapshotWALSpy{}
	s.writer = w
	err = s.ReleaseLockTo(80)
	if !errors.Is(err, ErrWALSnapshotUnknown) || !s.failed || d.poisonErr == nil {
		t.Fatalf("上游Close未执行却报告成功: %v", err)
	}
}

func TestWALSnapshotScannerFirstCRCAndCrossSegmentSeed(t *testing.T) {
	for _, mode := range []string{"first_type", "next_seed"} {
		t.Run(mode, func(t *testing.T) {
			d, s := snapshotWALNative(t, true)
			snapshotWALAppend(t, s, 1, 30)
			snapshotWALAppend(t, s, 31, 60)
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			names, err := walNames(d.WALDir())
			if err != nil || len(names) < 2 {
				t.Fatalf("缺真实轮转: %v", err)
			}
			which := 0
			if mode == "next_seed" {
				which = 1
			}
			p := filepath.Join(d.WALDir(), names[which])
			f, err := os.Open(p)
			if err != nil {
				t.Fatal(err)
			}
			var h [8]byte
			if _, err = f.ReadAt(h[:], 0); err != nil {
				t.Fatal(err)
			}
			dc := wal.NewDecoder(fileReader{f})
			var rec walpb.Record
			if err = dc.Decode(&rec); err != nil {
				t.Fatal(err)
			}
			if err = f.Close(); err != nil {
				t.Fatal(err)
			}
			if mode == "first_type" {
				rec.Type = wal.MetadataType
			} else {
				rec.Crc ^= 1
			}
			data, err := rec.Marshal()
			if err != nil {
				t.Fatal(err)
			}
			length := binary.LittleEndian.Uint64(h[:]) & ((1 << 56) - 1)
			if uint64(len(data)) != length {
				t.Fatal("CRC改动影响帧大小，夹具需重新编码")
			}
			f, err = os.OpenFile(p, os.O_WRONLY, 0)
			if err != nil {
				t.Fatal(err)
			}
			_, err = f.WriteAt(data, 8)
			closeErr := f.Close()
			if err != nil || closeErr != nil {
				t.Fatal(errors.Join(err, closeErr))
			}
			before := walFilesDigest(t, d.WALDir())
			if _, err = scanSnapshotWAL(d.WALDir(), d.Identity()); err == nil {
				t.Fatal("损坏首CRC被接受")
			}
			if !reflect.DeepEqual(before, walFilesDigest(t, d.WALDir())) {
				t.Fatal("只读预检修改了损坏段")
			}
		})
	}
}

func (s *snapshotWALSpy) SaveSnapshot(walpb.Snapshot) error {
	s.calls = append(s.calls, "snapshot")
	return s.markerErr
}
func (s *snapshotWALSpy) ReleaseLockTo(uint64) error {
	s.calls = append(s.calls, "release")
	return s.releaseErr
}
func snapshotWALMarker(index uint64) walpb.Snapshot {
	return walpb.Snapshot{Index: index, Term: 1, ConfState: &raftpb.ConfState{Voters: []uint64{1}}}
}

func TestWALSnapshotRequiresExplicitSync(t *testing.T) {
	w := &snapshotWALSpy{}
	s := &logStore{writer: w}
	if err := s.SaveSnapshot(snapshotWALMarker(10)); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(w.calls, []string{"snapshot", "sync"}) {
		t.Fatalf("没有独立同步: %v", w.calls)
	}
	if s.snapshotHigh.Index != 10 {
		t.Fatal("未保存已写marker高水位")
	}
}
func TestWALSnapshotNativeFailureStopsAndPreservesCause(t *testing.T) {
	for _, point := range []string{"snapshot", "sync"} {
		t.Run(point, func(t *testing.T) {
			cause := errors.New("真实marker调用不明")
			w := &snapshotWALSpy{}
			if point == "snapshot" {
				w.markerErr = cause
			} else {
				w.syncErr = cause
			}
			s := &logStore{writer: w}
			err := s.SaveSnapshot(snapshotWALMarker(10))
			if !errors.Is(err, cause) || !errors.Is(err, ErrWALSnapshotUnknown) || !s.failed {
				t.Fatalf("丢失不明语义: %v", err)
			}
			before := len(w.calls)
			if err = s.Persist(raftpb.HardState{Term: 1, Commit: 10}, nil); err == nil || len(w.calls) != before {
				t.Fatal("不明后继续写入")
			}
		})
	}
}
func TestWALSnapshotPendingHighWaterKeepsBusinessHealthy(t *testing.T) {
	w := &snapshotWALSpy{}
	s := &logStore{writer: w, snapshotHigh: snapshotWALMarker(120), lastHardState: raftpb.HardState{Term: 1, Commit: 80}}
	if err := s.SaveSnapshot(snapshotWALMarker(100)); !errors.Is(err, ErrSnapshotConflict) {
		t.Fatalf("pending高水位回退: %v", err)
	}
	if s.failed || len(w.calls) != 0 {
		t.Fatal("已知维护冲突停业务或进入native")
	}
	if err := s.Persist(raftpb.HardState{Term: 1, Commit: 100}, nil); err != nil {
		t.Fatal(err)
	}
	if err := s.SaveSnapshot(snapshotWALMarker(120)); err != nil {
		t.Fatal(err)
	}
	conflict := snapshotWALMarker(120)
	conflict.ConfState = &raftpb.ConfState{Voters: []uint64{2}}
	before := len(w.calls)
	if err := s.SaveSnapshot(conflict); !errors.Is(err, ErrSnapshotConflict) || len(w.calls) != before {
		t.Fatalf("同位置改配置: %v", err)
	}
}
func TestWALSnapshotUnsupportedWriterAndInvalidMarkerDoNotWrite(t *testing.T) {
	w := &walWriterSpy{}
	s := &logStore{writer: w}
	for _, m := range []walpb.Snapshot{{}, {Index: 2}, {Index: 2, Term: 1}} {
		if err := s.SaveSnapshot(m); err == nil || len(w.calls) != 0 || s.failed {
			t.Fatalf("坏marker产生副作用: %+v %v", m, err)
		}
	}
	var fault *Fault
	if err := s.SaveSnapshot(snapshotWALMarker(1)); !errors.As(err, &fault) || fault.Code != FaultUnsupported {
		t.Fatalf("缺后端未拒绝: %v", err)
	}
}
