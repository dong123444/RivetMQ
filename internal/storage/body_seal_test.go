package storage

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/logcodec"
)

func bodySealScope() logcodec.Scope {
	return logcodec.Scope{ClusterUID: "c", QueueUID: "q", OwnerGroupUID: "o", PartitionUID: "partition"}
}

// 直接调用现有轮转方法，生成小型、真正关闭但未Sync的历史段，避免测试写入64MiB。
func bodySealOldSegment(t *testing.T, payloads ...[]byte) (*BodyStore, string, []BodyRef) {
	t.Helper()
	store, dir := openBodyTestStore(t, nil)
	var refs []BodyRef
	for i, payload := range payloads {
		ref, err := store.Append(bodyEntry(uint64(i+1), 0), payload)
		if err != nil {
			t.Fatal(err)
		}
		refs = append(refs, ref)
	}
	store.mu.Lock()
	err := store.rotate()
	store.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	return store, dir, refs
}

type bodySealTestFile struct {
	*os.File
	syncErr, readErr, statErr, closeErr error
	onSync                              func()
	onClose                             func()
	closeCalls                          *atomic.Int32
	maxRead                             *int
}

func (f *bodySealTestFile) Sync() error {
	if f.onSync != nil {
		f.onSync()
	}
	if f.syncErr != nil {
		return f.syncErr
	}
	return f.File.Sync()
}
func (f *bodySealTestFile) ReadAt(p []byte, offset int64) (int, error) {
	if f.maxRead != nil && len(p) > *f.maxRead {
		*f.maxRead = len(p)
	}
	if f.readErr != nil {
		return 0, f.readErr
	}
	return f.File.ReadAt(p, offset)
}
func (f *bodySealTestFile) Stat() (os.FileInfo, error) {
	if f.statErr != nil {
		return nil, f.statErr
	}
	return f.File.Stat()
}
func (f *bodySealTestFile) Close() error {
	if f.onClose != nil {
		f.onClose()
	}
	if f.closeCalls != nil {
		f.closeCalls.Add(1)
	}
	return errors.Join(f.File.Close(), f.closeErr)
}

func TestBodyCutEmptyCurrentAndNewSegment(t *testing.T) {
	store, dir := openBodyTestStore(t, nil)
	id, err := store.CutForSnapshot()
	if err != nil || id != ([16]byte{}) {
		t.Fatal(id, err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != 0 {
		t.Fatal(entries, err)
	}
	first, err := store.Append(bodyEntry(1, 0), []byte("first"))
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, segmentFilename(first.SegmentID))
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	id, err = store.CutForSnapshot()
	if err != nil || id != first.SegmentID || store.current != nil {
		t.Fatal(id, err)
	}
	if got, err := store.Read(first); err != nil || string(got) != "first" {
		t.Fatal(got, err)
	}
	second, err := store.Append(bodyEntry(2, 0), []byte("second"))
	if err != nil || second.SegmentID == first.SegmentID {
		t.Fatal(second, err)
	}
	after, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(before, after) {
		t.Fatal("旧段被修改", err)
	}
}

func TestBodyCutFailures(t *testing.T) {
	for _, mode := range []string{"sync", "close", "both"} {
		t.Run(mode, func(t *testing.T) {
			store, dir := openBodyTestStore(t, nil)
			ref, err := store.Append(bodyEntry(1, 0), []byte("body"))
			if err != nil {
				t.Fatal(err)
			}
			syncFault, closeFault := errors.New("sync故障"), errors.New("close故障")
			var order []string
			store.sealOps.syncCurrent = func(file *os.File) error {
				order = append(order, "sync")
				if mode != "close" {
					return syncFault
				}
				return file.Sync()
			}
			store.sealOps.closeCurrent = func(file *os.File) error {
				order = append(order, "close")
				err := file.Close()
				if mode != "sync" {
					return errors.Join(err, closeFault)
				}
				return err
			}
			id, err := store.CutForSnapshot()
			if id != ([16]byte{}) || !errors.Is(err, ErrBodyVerifyIO) ||
				!reflect.DeepEqual(order, []string{"sync", "close"}) {
				t.Fatal(id, err, order)
			}
			if mode != "close" && !errors.Is(err, syncFault) {
				t.Fatal("Sync cause丢失", err)
			}
			if mode != "sync" && !errors.Is(err, closeFault) {
				t.Fatal("Close cause丢失", err)
			}
			if _, err := store.Append(bodyEntry(2, 0), nil); err == nil {
				t.Fatal("封存失败后仍追加")
			}
			if _, err := store.CutForSnapshot(); !errors.Is(err, ErrBodySealState) {
				t.Fatal(err)
			}
			firstClose := store.Close()
			if !errors.Is(firstClose, ErrBodyVerifyIO) || store.Close() != firstClose {
				t.Fatal("最终Close未稳定保留故障", firstClose)
			}
			if _, err := os.Stat(filepath.Join(dir, segmentFilename(ref.SegmentID))); err != nil {
				t.Fatal("失败删除了段", err)
			}
		})
	}
}

func TestBodySealCurrentAndOldSegments(t *testing.T) {
	store, _, refs := bodySealOldSegment(t, []byte("old"))
	current, err := store.Append(bodyEntry(2, 0), []byte("current"))
	if err != nil {
		t.Fatal(err)
	}
	check, err := store.SealSegment(bodySealScope(), current.SegmentID, []BodyRef{current}, DefaultBodyVerifyLimits())
	if !errors.Is(err, ErrBodySealState) || check != (BodySegmentCheck{}) {
		t.Fatal("不能封存仍在写的段", check, err)
	}
	check, err = store.SealSegment(bodySealScope(), refs[0].SegmentID, refs, DefaultBodyVerifyLimits())
	if err != nil || check.Records != 1 || check.References != 1 ||
		check.Descriptor.SegmentID != refs[0].SegmentID {
		t.Fatal("旧轮转段漏封存", check, err)
	}
	id, err := store.CutForSnapshot()
	if err != nil || id != current.SegmentID {
		t.Fatal(id, err)
	}
	check, err = store.SealSegment(bodySealScope(), id, []BodyRef{current}, DefaultBodyVerifyLimits())
	if err != nil || check.Records != 1 || check.References != 1 {
		t.Fatal(check, err)
	}
}

func TestBodySealExistingAndCorruptSegment(t *testing.T) {
	for _, corrupt := range []bool{false, true} {
		t.Run(map[bool]string{false: "valid", true: "corrupt"}[corrupt], func(t *testing.T) {
			store, dir := openBodyTestStore(t, nil)
			ref, err := store.Append(bodyEntry(1, 0), []byte("existing"))
			if err != nil {
				t.Fatal(err)
			}
			if err := store.Close(); err != nil {
				t.Fatal(err)
			}
			path := filepath.Join(dir, segmentFilename(ref.SegmentID))
			if corrupt {
				file, err := os.OpenFile(path, os.O_RDWR, 0)
				if err != nil {
					t.Fatal(err)
				}
				_, writeErr := file.WriteAt([]byte{0xff}, int64(ref.Offset+52))
				if err := errors.Join(writeErr, file.Close()); err != nil {
					t.Fatal(err)
				}
			}
			reopened, err := OpenBody(dir, "partition", nil)
			if err != nil {
				t.Fatal("段头合法的已有文件应可打开", err)
			}
			t.Cleanup(func() { _ = reopened.Close() })
			check, err := reopened.SealSegment(bodySealScope(), ref.SegmentID, []BodyRef{ref}, DefaultBodyVerifyLimits())
			if corrupt {
				if !errors.Is(err, ErrBodyVerifyFormat) || check != (BodySegmentCheck{}) {
					t.Fatal(check, err)
				}
				if _, err := reopened.Append(bodyEntry(2, 0), nil); err == nil {
					t.Fatal("真实内容错误后仍追加")
				}
			} else if err != nil || check.Records != 1 || check.References != 1 {
				t.Fatal(check, err)
			}
			if _, err := os.Stat(path); err != nil {
				t.Fatal("原文件未保留", err)
			}
		})
	}
}

func TestBodySealIOAndCloseCauses(t *testing.T) {
	for _, mode := range []string{"open", "stat", "sync", "read", "close", "readclose", "openclose", "nil", "limitclose"} {
		t.Run(mode, func(t *testing.T) {
			payloads := [][]byte{[]byte("old")}
			limits := DefaultBodyVerifyLimits()
			if mode == "limitclose" {
				payloads = append(payloads, []byte("second"))
				limits.MaxRecords = 1
			}
			store, _, refs := bodySealOldSegment(t, payloads...)
			fault, closeFault := errors.New("封存故障"), errors.New("封存关闭故障")
			var closeCalls atomic.Int32
			store.sealOps.open = func(path string) (bodySealFile, error) {
				if mode == "open" {
					return nil, fault
				}
				if mode == "nil" {
					var file *bodySealTestFile
					return file, nil
				}
				file, err := os.OpenFile(path, os.O_RDWR, 0)
				if err != nil {
					return nil, err
				}
				wrapped := &bodySealTestFile{File: file, closeCalls: &closeCalls}
				switch mode {
				case "stat":
					wrapped.statErr = fault
				case "sync":
					wrapped.syncErr = fault
				case "read", "readclose":
					wrapped.readErr = fault
				}
				if mode == "close" || mode == "readclose" || mode == "openclose" || mode == "limitclose" {
					wrapped.closeErr = closeFault
				}
				if mode == "openclose" {
					return wrapped, fault
				}
				return wrapped, nil
			}
			check, err := store.SealSegment(bodySealScope(), refs[0].SegmentID, refs, limits)
			if !errors.Is(err, ErrBodyVerifyIO) || check != (BodySegmentCheck{}) {
				t.Fatal(check, err)
			}
			if mode != "close" && mode != "nil" && mode != "limitclose" && !errors.Is(err, fault) {
				t.Fatal("原cause丢失", err)
			}
			if (mode == "close" || mode == "readclose" || mode == "openclose" || mode == "limitclose") && !errors.Is(err, closeFault) {
				t.Fatal("关闭cause丢失", err)
			}
			if mode == "limitclose" && !errors.Is(err, ErrBodyVerifyLimit) {
				t.Fatal("关闭故障掩盖了扫描预算错误", err)
			}
			wantCloses := int32(1)
			if mode == "open" || mode == "nil" {
				wantCloses = 0
			}
			if closeCalls.Load() != wantCloses {
				t.Fatal("自有句柄关闭次数", closeCalls.Load())
			}
			if _, err := store.Append(bodyEntry(2, 0), nil); err == nil {
				t.Fatal("I/O失败后仍追加")
			}
			firstClose := store.Close()
			if !errors.Is(firstClose, ErrBodyVerifyIO) || store.Close() != firstClose {
				t.Fatal("关闭返回未保留封存失败", firstClose)
			}
			if mode == "limitclose" && (!errors.Is(firstClose, ErrBodyVerifyLimit) || !errors.Is(firstClose, closeFault)) {
				t.Fatal("最终关闭丢失了扫描预算或关闭cause", firstClose)
			}
		})
	}
}

func TestBodySealBudgetAndRefs(t *testing.T) {
	store, _, refs := bodySealOldSegment(t, []byte("a"), []byte("b"))
	var opens atomic.Int32
	store.sealOps.open = func(path string) (bodySealFile, error) {
		opens.Add(1)
		return os.OpenFile(path, os.O_RDWR, 0)
	}
	id := refs[0].SegmentID
	input := []BodyRef{refs[1], refs[0], refs[0]}
	before := append([]BodyRef(nil), input...)
	for _, limits := range []BodyVerifyLimits{{92, 10, 10}, {bodySegmentTarget, 10, 2}} {
		check, err := store.SealSegment(bodySealScope(), id, input, limits)
		if !errors.Is(err, ErrBodyVerifyLimit) || check != (BodySegmentCheck{}) || opens.Load() != 0 {
			t.Fatal(check, err, opens.Load())
		}
	}
	for _, invalid := range []struct {
		id     [16]byte
		scope  logcodec.Scope
		limits BodyVerifyLimits
	}{
		{[16]byte{}, bodySealScope(), DefaultBodyVerifyLimits()},
		{id, logcodec.Scope{}, DefaultBodyVerifyLimits()},
		{id, bodySealScope(), BodyVerifyLimits{}},
	} {
		check, err := store.SealSegment(invalid.scope, invalid.id, nil, invalid.limits)
		if !errors.Is(err, ErrBodyVerifyArgument) || check != (BodySegmentCheck{}) || opens.Load() != 0 {
			t.Fatal(check, err)
		}
	}
	wrongScope := bodySealScope()
	wrongScope.PartitionUID = "other"
	check, err := store.SealSegment(wrongScope, id, nil, DefaultBodyVerifyLimits())
	if !errors.Is(err, ErrBodyVerifyFormat) || check != (BodySegmentCheck{}) || opens.Load() != 0 {
		t.Fatal(check, err)
	}
	limits := DefaultBodyVerifyLimits()
	limits.MaxRecords = 1
	check, err = store.SealSegment(bodySealScope(), id, nil, limits)
	if !errors.Is(err, ErrBodyVerifyLimit) || check != (BodySegmentCheck{}) {
		t.Fatal(check, err)
	}
	// 扫描Limit可能已经Sync/Close旧段，但不把合法超容量当作内容损坏。
	if _, err := store.Append(bodyEntry(3, 0), []byte("still available")); err != nil {
		t.Fatal("Limit错误停用了追加", err)
	}
	check, err = store.SealSegment(bodySealScope(), id, input, DefaultBodyVerifyLimits())
	if err != nil || check.Records != 2 || check.References != 2 || !reflect.DeepEqual(input, before) {
		t.Fatal(check, err)
	}
}

func TestBodySealAppendAndCloseWhileIOBlocked(t *testing.T) {
	for _, tc := range []struct {
		name                               string
		blockClose, readerFail, writerFail bool
	}{
		{name: "sync_success"},
		{name: "reader_close_success", blockClose: true},
		{name: "reader_close_error", blockClose: true, readerFail: true},
		{name: "reader_and_writer_close_error", blockClose: true, readerFail: true, writerFail: true},
		{name: "writer_close_error", blockClose: true, writerFail: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, _, refs := bodySealOldSegment(t, []byte("old"))
			entered, release := make(chan struct{}), make(chan struct{})
			var releaseOnce sync.Once
			unblock := func() { releaseOnce.Do(func() { close(release) }) }
			defer unblock()
			readerFault, writerFault := errors.New("封存读取句柄关闭故障"), errors.New("当前写入句柄关闭故障")
			var closeCalls atomic.Int32
			store.sealOps.open = func(path string) (bodySealFile, error) {
				file, err := os.OpenFile(path, os.O_RDWR, 0)
				if err != nil {
					return nil, err
				}
				wrapped := &bodySealTestFile{File: file, closeCalls: &closeCalls}
				block := func() { close(entered); <-release }
				if tc.blockClose {
					// 直接阻塞自有读取句柄的关闭，覆盖完成登记之前到达的迟到错误。
					wrapped.onClose = block
				} else {
					wrapped.onSync = block
				}
				if tc.readerFail {
					wrapped.closeErr = readerFault
				}
				return wrapped, nil
			}
			writerClosed := make(chan struct{})
			store.sealOps.closeCurrent = func(file *os.File) error {
				err := file.Close()
				close(writerClosed)
				if tc.writerFail {
					return errors.Join(err, writerFault)
				}
				return err
			}
			type sealResult struct {
				check BodySegmentCheck
				err   error
			}
			sealReply := make(chan sealResult, 1)
			go func() {
				check, err := store.SealSegment(bodySealScope(), refs[0].SegmentID, refs, DefaultBodyVerifyLimits())
				sealReply <- sealResult{check, err}
			}()
			select {
			case <-entered:
			case <-time.After(2 * time.Second):
				t.Fatal("封存未进入阻塞的I/O")
			}
			appendReply := make(chan error, 1)
			go func() {
				_, err := store.Append(bodyEntry(2, 0), []byte("new"))
				appendReply <- err
			}()
			select {
			case err := <-appendReply:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("封存I/O占住BodyStore锁")
			}
			closeReplies := []chan error{make(chan error, 1), make(chan error, 1)}
			for _, reply := range closeReplies {
				go func(reply chan error) { reply <- store.Close() }(reply)
			}
			select {
			case <-writerClosed:
			case <-time.After(2 * time.Second):
				t.Fatal("Close未关闭当前写入句柄")
			}
			for _, reply := range closeReplies {
				select {
				case err := <-reply:
					t.Fatal("Close在封存句柄退出前返回", err)
				case <-time.After(30 * time.Millisecond):
				}
			}
			if closeCalls.Load() != 0 {
				t.Fatal("封存读取句柄在释放前已关闭", closeCalls.Load())
			}
			unblock()
			select {
			case result := <-sealReply:
				if tc.readerFail {
					if result.check != (BodySegmentCheck{}) || !errors.Is(result.err, ErrBodyVerifyIO) || !errors.Is(result.err, readerFault) {
						t.Fatal("读取句柄关闭失败未撤回Check或丢失cause", result)
					}
				} else if result.err != nil || result.check.Records != 1 || result.check.References != 1 || result.check.Descriptor.SegmentID != refs[0].SegmentID {
					t.Fatal("旧段内容核验失败", result)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("释放后封存未退出")
			}
			var firstClose error
			for i, reply := range closeReplies {
				select {
				case err := <-reply:
					if tc.readerFail && (!errors.Is(err, ErrBodyVerifyIO) || !errors.Is(err, readerFault)) {
						t.Fatal("最终Close丢失读取句柄的迟到cause", err)
					}
					if tc.writerFail && !errors.Is(err, writerFault) {
						t.Fatal("最终Close丢失当前写入句柄cause", err)
					}
					if !tc.readerFail && !tc.writerFail && err != nil {
						t.Fatal(err)
					}
					if i == 0 {
						firstClose = err
					} else if err != firstClose {
						t.Fatal("并发Close结果不稳定", firstClose, err)
					}
				case <-time.After(2 * time.Second):
					t.Fatal("释放后Close未退出")
				}
			}
			if store.Close() != firstClose || closeCalls.Load() != 1 {
				t.Fatal("重复Close结果不稳定或读取句柄未恰好关闭一次", firstClose, closeCalls.Load())
			}
			check, err := store.SealSegment(bodySealScope(), refs[0].SegmentID, refs, DefaultBodyVerifyLimits())
			if !errors.Is(err, ErrBodySealState) || check != (BodySegmentCheck{}) {
				t.Fatal("关闭后仍接纳新封存", check, err)
			}
		})
	}
}

func TestBodySealConcurrentBudget(t *testing.T) {
	store, _, refs := bodySealOldSegment(t, []byte("old"))
	entered := make(chan struct{}, bodySealMaxInFlight)
	release := make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	defer unblock()
	var opens atomic.Int32
	store.sealOps.open = func(path string) (bodySealFile, error) {
		opens.Add(1)
		file, err := os.OpenFile(path, os.O_RDWR, 0)
		if err != nil {
			return nil, err
		}
		return &bodySealTestFile{File: file, onSync: func() { entered <- struct{}{}; <-release }}, nil
	}
	replies := make(chan error, bodySealMaxInFlight)
	for i := 0; i < bodySealMaxInFlight; i++ {
		go func() {
			_, err := store.SealSegment(bodySealScope(), refs[0].SegmentID, refs, DefaultBodyVerifyLimits())
			replies <- err
		}()
	}
	for i := 0; i < bodySealMaxInFlight; i++ {
		select {
		case <-entered:
		case <-time.After(2 * time.Second):
			t.Fatal("封存未进入Sync")
		}
	}
	check, err := store.SealSegment(bodySealScope(), refs[0].SegmentID, refs, DefaultBodyVerifyLimits())
	if !errors.Is(err, ErrBodyVerifyLimit) || check != (BodySegmentCheck{}) || opens.Load() != bodySealMaxInFlight {
		t.Fatal(check, err, opens.Load())
	}
	unblock()
	for i := 0; i < bodySealMaxInFlight; i++ {
		if err := <-replies; err != nil {
			t.Fatal(err)
		}
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestBodySealStreamingBound(t *testing.T) {
	store, dir := openBodyTestStore(t, nil)
	ref, err := store.Append(bodyEntry(1, 0), bytes.Repeat([]byte{7}, maxBodyBytes))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.CutForSnapshot(); err != nil {
		t.Fatal(err)
	}
	maxRead := 0
	store.sealOps.open = func(path string) (bodySealFile, error) {
		file, err := os.OpenFile(path, os.O_RDWR, 0)
		if err != nil {
			return nil, err
		}
		return &bodySealTestFile{File: file, maxRead: &maxRead}, nil
	}
	check, err := store.SealSegment(bodySealScope(), ref.SegmentID, []BodyRef{ref}, DefaultBodyVerifyLimits())
	if err != nil || check.Records != 1 || check.References != 1 || maxRead > 64*1024 {
		t.Fatal(check, err, maxRead)
	}
	data, err := os.ReadFile(filepath.Join(dir, segmentFilename(ref.SegmentID)))
	if err != nil || check.Descriptor.Size != uint64(len(data)) || check.Descriptor.Checksum != sha256.Sum256(data) {
		t.Fatal(check, err)
	}
}

var _ io.ReaderAt = (*bodySealTestFile)(nil)
