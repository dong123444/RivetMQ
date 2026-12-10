package storage

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

func bodyGCTestFixture(t *testing.T, rebuild bool) (*BodyStore, *BodyCatalog, BodyRef, string) {
	t.Helper()
	s, dir := openBodyTestStore(t, nil)
	ref, err := s.Append(bodyEntry(7, 0), []byte("受保护正文"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.CutForSnapshot(); err != nil {
		t.Fatal(err)
	}
	check, err := s.SealSegment(testScope(), ref.SegmentID, []BodyRef{ref}, DefaultBodyVerifyLimits())
	if err != nil {
		t.Fatal(err)
	}
	c, err := NewBodyCatalog(testScope(), DefaultBodyCatalogLimits())
	if err != nil {
		t.Fatal(err)
	}
	if err := c.RegisterSealed(check.Descriptor); err != nil {
		t.Fatal(err)
	}
	s.liveRoots = &liveBodyRoots{catalog: c, body: s}
	if rebuild {
		if err := c.CompleteRebuild(); err != nil {
			t.Fatal(err)
		}
	}
	return s, c, ref, dir
}

func bodyGCFileBytes(t *testing.T, path string) []byte {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestBodyGCReaderPinUntilRealClose(t *testing.T) {
	s, c, ref, _ := bodyGCTestFixture(t, true)
	var observed bool
	s.readOps.close = func(f *os.File) error {
		v, err := c.View(ref.SegmentID)
		if err != nil || v.References != 1 {
			t.Errorf("真实Close前缺reader pin: %+v %v", v, err)
		}
		if _, err := c.BeginDelete(ref.SegmentID); !errors.Is(err, ErrBodyCatalogUnavailable) {
			t.Errorf("关闭前允许删除: %v", err)
		}
		observed = true
		return f.Close()
	}
	data, err := s.Read(ref)
	if err != nil || !bytes.Equal(data, []byte("受保护正文")) || !observed {
		t.Fatalf("读取/真实关闭失配: %q %v close=%v", data, err, observed)
	}
	v, _ := c.View(ref.SegmentID)
	if v.References != 0 || c.Stats().Blocked {
		t.Fatalf("成功关闭后保护未撤销: %+v %+v", v, c.Stats())
	}
}

func TestBodyGCReaderCloseCauseHeld(t *testing.T) {
	s, c, ref, dir := bodyGCTestFixture(t, true)
	cause := errors.New("读取句柄Close回报不明")
	var closed bool
	s.readOps.close = func(f *os.File) error { closed = true; return errors.Join(f.Close(), cause) }
	data, err := s.Read(ref)
	if data != nil || !errors.Is(err, cause) || !errors.Is(err, ErrBodyGCUnknown) || !closed {
		t.Fatalf("关闭错误被吞没或交付正文: %q %v closed=%v", data, err, closed)
	}
	v, _ := c.View(ref.SegmentID)
	if v.References != 1 || !c.Stats().Blocked {
		t.Fatalf("关闭不明没有冻结reader pin: %+v %+v", v, c.Stats())
	}
	if err := s.CollectBody(context.Background(), ref.SegmentID); !errors.Is(err, ErrBodyCatalogGCBlocked) {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(dir, segmentFilename(ref.SegmentID))); err != nil {
		t.Fatal("关闭不明删除了正文", err)
	}
	if err := s.Close(); !errors.Is(err, cause) {
		t.Fatal("BodyStore.Close未保留reader的关闭cause和guard资格", err)
	}
}

func TestBodyGCReaderBlockedClosePreventsCollection(t *testing.T) {
	s, c, ref, _ := bodyGCTestFixture(t, true)
	entered, release := make(chan struct{}), make(chan struct{})
	s.readOps.close = func(f *os.File) error { close(entered); <-release; return f.Close() }
	done := make(chan error, 1)
	go func() { _, err := s.Read(ref); done <- err }()
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		close(release)
		t.Fatal("读取未进入真实Close接缝")
	}
	shortLock := make(chan struct{})
	go func() { s.mu.Lock(); s.mu.Unlock(); close(shortLock) }()
	select {
	case <-shortLock:
	case <-time.After(3 * time.Second):
		close(release)
		t.Fatal("原生Close阻塞期间仍持BodyStore锁")
	}
	err := s.CollectBody(context.Background(), ref.SegmentID)
	if !errors.Is(err, ErrBodyCatalogUnavailable) {
		t.Errorf("真实Close阻塞时回收未被reader pin拒绝: %v", err)
	}
	v, _ := c.View(ref.SegmentID)
	if v.References != 1 || v.Deleting {
		t.Errorf("关闭阻塞期间根状态错误: %+v", v)
	}
	close(release)
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("关闭解除后读取未退出")
	}
}

func TestBodyGCReaderPartialOpenCloseAndOriginalCause(t *testing.T) {
	s, c, ref, dir := bodyGCTestFixture(t, true)
	openCause, closeCause := errors.New("open返回部分句柄"), errors.New("部分句柄关闭不明")
	var closed bool
	s.readOps.open = func(path string) (*os.File, error) { f, err := os.Open(path); return f, errors.Join(err, openCause) }
	s.readOps.close = func(f *os.File) error { closed = true; return errors.Join(f.Close(), closeCause) }
	data, err := s.Read(ref)
	if data != nil || !closed || !errors.Is(err, openCause) || !errors.Is(err, closeCause) || !errors.Is(err, ErrBodyGCUnknown) {
		t.Fatalf("部分句柄或错误丢失: %q %v closed=%v", data, err, closed)
	}
	if !c.Stats().Blocked || liveRefs(t, c, ref.SegmentID) != 1 {
		t.Fatal("部分句柄关闭不明未保留pin")
	}
	if _, err := os.Stat(filepath.Join(dir, segmentFilename(ref.SegmentID))); err != nil {
		t.Fatal(err)
	}
}

// 合法追加只增长可变段尾部，不能误报已可见旧正文的文件身份变化。
func TestBodyGCReaderMutableAppendBetweenStatAndOpen(t *testing.T) {
	s, _ := openBodyTestStore(t, nil)
	ref, err := s.Append(bodyEntry(1, 0), []byte("旧正文"))
	if err != nil {
		t.Fatal(err)
	}
	c, err := NewBodyCatalog(testScope(), DefaultBodyCatalogLimits())
	if err != nil {
		t.Fatal(err)
	}
	if err := c.RegisterActive(ref.SegmentID); err != nil {
		t.Fatal(err)
	}
	s.liveRoots = &liveBodyRoots{catalog: c, body: s}
	var observed bool
	s.readOps.open = func(path string) (*os.File, error) {
		v, err := c.View(ref.SegmentID)
		if err != nil || v.References != 1 || !v.Active {
			t.Errorf("可变读取未取得pin: %+v %v", v, err)
		}
		// 使用同一真实写句柄模拟Append的合法尾部增长，避免测试根计数夹具替代生产apply。
		if _, err := s.current.Write([]byte("只增长未引用尾部")); err != nil {
			return nil, err
		}
		observed = true
		return os.Open(path)
	}
	data, err := s.Read(ref)
	if err != nil || !observed || !bytes.Equal(data, []byte("旧正文")) {
		t.Fatalf("合法可变段增长导致误拒绝: %q %v", data, err)
	}
	if liveRefs(t, c, ref.SegmentID) != 0 || c.Stats().Blocked {
		t.Fatal("可变段读取未正常撤pin")
	}
}

func TestBodyGCRebuildAndRootKindsReject(t *testing.T) {
	t.Run("rebuild", func(t *testing.T) {
		s, c, ref, dir := bodyGCTestFixture(t, false)
		before := bodyGCFileBytes(t, filepath.Join(dir, segmentFilename(ref.SegmentID)))
		if err := s.CollectBody(context.Background(), ref.SegmentID); !errors.Is(err, ErrBodyCatalogGCBlocked) {
			t.Fatal(err)
		}
		if !c.Stats().Rebuilding || !bytes.Equal(before, bodyGCFileBytes(t, filepath.Join(dir, segmentFilename(ref.SegmentID)))) {
			t.Fatal("重建门禁绕过或改变文件")
		}
	})
	for _, kind := range []BodyProtectionKind{BodyRootActiveState, BodyRootGeneration, BodyPinBuild, BodyPinReader, BodyPinTransfer, BodyPinCompaction, BodyPinClose} {
		t.Run(string(rune('a'+kind)), func(t *testing.T) {
			s, c, ref, dir := bodyGCTestFixture(t, true)
			if _, err := c.Protect(kind, [][16]byte{ref.SegmentID}); err != nil {
				t.Fatal(err)
			}
			if err := s.CollectBody(context.Background(), ref.SegmentID); !errors.Is(err, ErrBodyCatalogUnavailable) {
				t.Fatal(err)
			}
			if _, err := os.Stat(filepath.Join(dir, segmentFilename(ref.SegmentID))); err != nil {
				t.Fatal(err)
			}
		})
	}
	t.Run("active", func(t *testing.T) {
		s, c, _, _ := bodyGCTestFixture(t, true)
		id := [16]byte{0xfa}
		if err := c.RegisterActive(id); err != nil {
			t.Fatal(err)
		}
		if err := s.CollectBody(context.Background(), id); !errors.Is(err, ErrBodyCatalogUnavailable) {
			t.Fatal(err)
		}
	})
}

func TestBodyGCExactSIDSuccessAndDeletingGate(t *testing.T) {
	s, c, ref, dir := bodyGCTestFixture(t, true)
	path := filepath.Join(dir, segmentFilename(ref.SegmentID))
	other := filepath.Join(dir, "用户保留证据")
	if err := os.WriteFile(other, []byte("保留"), 0600); err != nil {
		t.Fatal(err)
	}
	history := filepath.Join(t.TempDir(), segmentFilename(ref.SegmentID))
	if err := os.WriteFile(history, bodyGCFileBytes(t, path), 0600); err != nil {
		t.Fatal(err)
	}
	var removed string
	s.gcOps.remove = func(p string) error {
		removed = p
		v, _ := c.View(ref.SegmentID)
		if !v.Deleting || v.References != 0 {
			t.Errorf("unlink前未锁内预约: %+v", v)
		}
		if _, err := c.Protect(BodyPinReader, [][16]byte{ref.SegmentID}); !errors.Is(err, ErrBodyCatalogUnavailable) {
			t.Errorf("deleting允许新引用: %v", err)
		}
		if data, err := s.Read(ref); data != nil || !errors.Is(err, ErrBodyCatalogUnavailable) {
			t.Errorf("deleting允许读取: %q %v", data, err)
		}
		return os.Remove(p)
	}
	if err := s.CollectBody(context.Background(), ref.SegmentID); err != nil {
		t.Fatal(err)
	}
	v, _ := c.View(ref.SegmentID)
	if removed != path || !v.Deleted || v.Deleting || v.DeleteOutcome != BodyDeleteSucceeded {
		t.Fatalf("回收精确范围/结果错误: %q %+v", removed, v)
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("精确段未删除", err)
	}
	if !bytes.Equal(bodyGCFileBytes(t, other), []byte("保留")) || len(bodyGCFileBytes(t, history)) == 0 {
		t.Fatal("扫描或删除了其他文件/历史Run")
	}
	if err := c.RegisterActive(ref.SegmentID); !errors.Is(err, ErrBodyCatalogConflict) {
		t.Fatal("删除后复用SID", err)
	}
}

func TestBodyGCFailedAndUnknownActualOutcomes(t *testing.T) {
	for _, mode := range []string{"failed", "removed_then_error", "close_unknown", "post_stat_unknown"} {
		t.Run(mode, func(t *testing.T) {
			s, c, ref, dir := bodyGCTestFixture(t, true)
			path := filepath.Join(dir, segmentFilename(ref.SegmentID))
			before := bodyGCFileBytes(t, path)
			cause := errors.New("精确文件原生错误")
			var removals atomic.Int32
			s.gcOps.remove = func(p string) error {
				removals.Add(1)
				if mode == "failed" {
					return cause
				}
				err := os.Remove(p)
				if mode == "removed_then_error" {
					return errors.Join(err, cause)
				}
				return err
			}
			if mode == "close_unknown" {
				s.gcOps.close = func(f *os.File) error { return errors.Join(f.Close(), cause) }
			}
			if mode == "post_stat_unknown" {
				s.gcOps.lstat = func(p string) (os.FileInfo, error) {
					if removals.Load() != 0 {
						return nil, cause
					}
					return os.Lstat(p)
				}
			}
			err := s.CollectBody(context.Background(), ref.SegmentID)
			if !errors.Is(err, cause) {
				t.Fatalf("丢失原cause: %v", err)
			}
			v, _ := c.View(ref.SegmentID)
			want := BodyDeleteUnknown
			if mode == "failed" {
				want = BodyDeleteFailed
			}
			if !v.Deleting || v.Deleted || v.DeleteOutcome != want || !c.Stats().Blocked {
				t.Fatalf("虚报回收成功: %+v %+v", v, c.Stats())
			}
			if mode != "failed" && !errors.Is(err, ErrBodyGCUnknown) {
				t.Fatal("不明结果缺类型", err)
			}
			if mode == "failed" || mode == "close_unknown" {
				if !bytes.Equal(before, bodyGCFileBytes(t, path)) {
					t.Fatal("失败改变文件")
				}
			}
			if mode == "close_unknown" && removals.Load() != 0 {
				t.Fatal("关闭不明仍unlink")
			}
		})
	}
}

func TestBodyGCValidatesSealedBytesBeforeUnlink(t *testing.T) {
	s, c, ref, dir := bodyGCTestFixture(t, true)
	path := filepath.Join(dir, segmentFilename(ref.SegmentID))
	data := bodyGCFileBytes(t, path)
	data[len(data)-1] ^= 1
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	var removed bool
	s.gcOps.remove = func(string) error { removed = true; return nil }
	err := s.CollectBody(context.Background(), ref.SegmentID)
	if !errors.Is(err, ErrBodyGCFormat) || removed {
		t.Fatalf("未经校验删除sealed段: %v removed=%v", err, removed)
	}
	v, _ := c.View(ref.SegmentID)
	if v.DeleteOutcome != BodyDeleteFailed || !v.Deleting || !c.Stats().Blocked || !bytes.Equal(data, bodyGCFileBytes(t, path)) {
		t.Fatalf("损坏证据或状态未保留: %+v", v)
	}
}

func TestBodyGCArgumentsCancelAndUnmanaged(t *testing.T) {
	s, c, ref, dir := bodyGCTestFixture(t, true)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := s.CollectBody(ctx, ref.SegmentID); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if err := s.CollectBody(nil, ref.SegmentID); !errors.Is(err, ErrBodyGCArgument) {
		t.Fatal(err)
	}
	if err := s.CollectBody(context.Background(), [16]byte{}); !errors.Is(err, ErrBodyGCArgument) {
		t.Fatal(err)
	}
	var zero *BodyStore
	if err := zero.CollectBody(context.Background(), ref.SegmentID); !errors.Is(err, ErrBodyGCArgument) {
		t.Fatal(err)
	}
	unmanaged, _ := openBodyTestStore(t, nil)
	if err := unmanaged.CollectBody(context.Background(), ref.SegmentID); !errors.Is(err, ErrBodyGCArgument) {
		t.Fatal(err)
	}
	v, _ := c.View(ref.SegmentID)
	if v.Deleting || v.Deleted || c.Stats().Blocked {
		t.Fatalf("取消/参数拒绝改变目录: %+v", v)
	}
	if _, err := os.Stat(filepath.Join(dir, segmentFilename(ref.SegmentID))); err != nil {
		t.Fatal(err)
	}
}

func TestBodyGCNativeDeleteOutsideLocksAndCloseWaits(t *testing.T) {
	s, c, ref, _ := bodyGCTestFixture(t, true)
	entered, release := make(chan struct{}), make(chan struct{})
	s.gcOps.remove = func(path string) error { close(entered); <-release; return os.Remove(path) }
	collected := make(chan error, 1)
	go func() { collected <- s.CollectBody(context.Background(), ref.SegmentID) }()
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		close(release)
		t.Fatal("GC未进入真实unlink")
	}
	shortLocks := make(chan struct{})
	go func() { s.mu.Lock(); s.mu.Unlock(); _ = c.Stats(); close(shortLocks) }()
	select {
	case <-shortLocks:
	case <-time.After(3 * time.Second):
		close(release)
		t.Fatal("GC原生等待仍持短锁")
	}
	closed := make(chan error, 1)
	go func() { closed <- s.Close() }()
	select {
	case err := <-closed:
		close(release)
		t.Fatalf("GC worker退出前Close已返回: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	close(release)
	select {
	case err := <-collected:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("GC未退出")
	}
	select {
	case err := <-closed:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Close未等待GC真实退出")
	}
}

func TestBodyGCOversizedDescriptorBudgetBeforeReservation(t *testing.T) {
	s, c, ref, dir := bodyGCTestFixture(t, true)
	path := filepath.Join(dir, segmentFilename(ref.SegmentID))
	before := bodyGCFileBytes(t, path)
	// 登记器的描述符属于可信调用者输入；回收仍须独立限制摘要扫描量。
	c.mu.Lock()
	c.segments[ref.SegmentID].body.Size = bodyGCMaxSegmentBytes + 1
	c.mu.Unlock()
	var native bool
	s.gcOps.open = func(string) (*os.File, error) { native = true; return nil, errors.New("不得打开超预算段") }
	if err := s.CollectBody(context.Background(), ref.SegmentID); !errors.Is(err, ErrBodyGCLimit) {
		t.Fatal(err)
	}
	v, _ := c.View(ref.SegmentID)
	if native || v.Deleting || v.Deleted || c.Stats().Blocked || !bytes.Equal(before, bodyGCFileBytes(t, path)) {
		t.Fatalf("纯预算拒绝仍预约/改变文件/阻GC: %+v native=%v", v, native)
	}
}
