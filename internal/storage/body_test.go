package storage

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/dong123444/RivetMQ/internal/queue"
)

func headerSegmentID(header []byte) [16]byte {
	var id [16]byte
	copy(id[:], header[44:60])
	return id
}

func openBodyTestStore(t *testing.T, hook Hook) (*BodyStore, string) {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "body")
	store, err := OpenBody(dir, queue.PartitionUID("partition"), hook)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store, dir
}

func bodyEntry(index uint64, ordinal uint32) queue.EntryID {
	return queue.EntryID{PartitionUID: "partition", Position: queue.Position{Index: index, Ordinal: ordinal}}
}

func TestBodyAppendReadEmptyAndVerifyHeader(t *testing.T) {
	store, dir := openBodyTestStore(t, nil)
	ref, err := store.Append(bodyEntry(7, 2), []byte{})
	if err != nil {
		t.Fatal(err)
	}
	if ref.Offset != 92 || ref.Length != 0 || ref.Checksum != sha256.Sum256(nil) {
		t.Fatalf("空正文 BodyRef 错误: %+v", ref)
	}
	if got, err := store.Read(ref); err != nil || len(got) != 0 {
		t.Fatalf("读取空正文失败: got=%v err=%v", got, err)
	}
	segment := filepath.Join(dir, segmentFilename(ref.SegmentID))
	file, err := os.Open(segment)
	if err != nil {
		t.Fatal(err)
	}
	header := make([]byte, 92)
	_, readErr := file.Read(header)
	closeErr := file.Close()
	if readErr != nil || closeErr != nil {
		t.Fatalf("读取 segment header 失败: read=%v close=%v", readErr, closeErr)
	}
	if string(header[:8]) != "RVMQBDY1" || headerSegmentID(header) != ref.SegmentID {
		t.Fatalf("segment header magic 或 ID 错误: %x", header)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(segment); err != nil {
		t.Fatalf("关闭时删除了已有正文段: %v", err)
	}
	reopened, err := OpenBody(dir, "partition", nil)
	if err != nil {
		t.Fatalf("含已有 segment 的目录无法重开: %v", err)
	}
	defer reopened.Close()
	if _, err := reopened.Read(ref); err != nil {
		t.Fatalf("重开后无法读取既有正文: %v", err)
	}
	second, err := reopened.Append(bodyEntry(8, 0), []byte("second"))
	if err != nil {
		t.Fatal(err)
	}
	if second.SegmentID == ref.SegmentID {
		t.Fatal("重开后复用了旧 SegmentID")
	}
}

func TestBodyAppendReadPayloadAndHooks(t *testing.T) {
	var points []Point
	store, _ := openBodyTestStore(t, func(point Point) error {
		points = append(points, point)
		return nil
	})
	body := []byte("durable body")
	ref, err := store.Append(bodyEntry(1, 0), body)
	if err != nil {
		t.Fatal(err)
	}
	body[0] = 'X'
	got, err := store.Read(ref)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, []byte("durable body")) {
		t.Fatalf("Append 未复制输入正文: %q", got)
	}
	if len(points) != 2 || points[0] != BeforeBodyAppend || points[1] != AfterBodyAppend {
		t.Fatalf("Hook 顺序错误: %v", points)
	}
}

func TestBodyRejectsInvalidIdentityAndOversize(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "body")
	if _, err := OpenBody("relative-body", "partition", nil); err == nil {
		t.Fatal("相对正文目录被接受")
	}
	if _, err := OpenBody(dir, "", nil); err == nil {
		t.Fatal("空 PartitionUID 被接受")
	}
	if _, err := OpenBody(dir, queue.PartitionUID(string(bytes.Repeat([]byte{'x'}, 129))), nil); err == nil {
		t.Fatal("超过128字节的 PartitionUID 被接受")
	}
	store, err := OpenBody(dir, "partition", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	tooLarge := make([]byte, maxBodyBytes+1)
	if _, err := store.Append(bodyEntry(1, 0), tooLarge); err == nil {
		t.Fatal("超出8MiB正文上限的记录被接受")
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("非法正文创建了 segment: %v", entries)
	}
}

func TestBodyRejectsUnknownExistingEntryWithoutDeletingIt(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "body")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	marker := filepath.Join(dir, "preserve.me")
	if err := os.WriteFile(marker, []byte("keep"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenBody(dir, "partition", nil); err == nil {
		t.Fatal("正文目录中的未知文件被接受")
	}
	if data, err := os.ReadFile(marker); err != nil || string(data) != "keep" {
		t.Fatalf("未知文件被更改或删除: data=%q err=%v", data, err)
	}
}

func TestBodyReadRejectsPositionChecksumAndCRCChanges(t *testing.T) {
	store, _ := openBodyTestStore(t, nil)
	body := []byte("payload")
	ref, err := store.Append(bodyEntry(3, 1), body)
	if err != nil {
		t.Fatal(err)
	}
	wrongPosition := ref
	wrongPosition.EntryID.Position.Ordinal++
	if _, err := store.Read(wrongPosition); err == nil {
		t.Fatal("位置不匹配的 BodyRef 被接受")
	}
	wrongChecksum := ref
	wrongChecksum.Checksum[0] ^= 0xff
	if _, err := store.Read(wrongChecksum); err == nil {
		t.Fatal("校验和不匹配的 BodyRef 被接受")
	}
	crcOffset := int64(ref.Offset + 8 + 12 + 32 + uint64(len(body)))
	if _, err := store.current.WriteAt([]byte{0xff}, crcOffset); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Read(ref); err == nil {
		t.Fatal("CRC 损坏的正文被接受")
	}
}

func TestBodyReadRejectsTruncationAndInvalidReferences(t *testing.T) {
	store, _ := openBodyTestStore(t, nil)
	ref, err := store.Append(bodyEntry(4, 0), []byte("truncated"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Read(BodyRef{}); err == nil {
		t.Fatal("零值 BodyRef 被接受")
	}
	if _, err := store.Read(BodyRef{SegmentID: ref.SegmentID, Offset: ^uint64(0), Length: ^uint64(0), EntryID: ref.EntryID}); err == nil {
		t.Fatal("溢出的 BodyRef 被接受")
	}
	fileSize, err := store.current.Stat()
	if err != nil {
		t.Fatal(err)
	}
	if err := store.current.Truncate(fileSize.Size() - 1); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Read(ref); err == nil {
		t.Fatal("被截断的记录被接受")
	}
}

func TestBodyShortWriteReturnsNoReferenceAndPoisonsAppender(t *testing.T) {
	store, _ := openBodyTestStore(t, nil)
	store.writeFn = func(file *os.File, data []byte) (int, error) {
		return len(data) - 1, nil
	}
	ref, err := store.Append(bodyEntry(5, 0), []byte("short write"))
	if err == nil || ref != (BodyRef{}) {
		t.Fatalf("短写未失败或返回了 BodyRef: ref=%+v err=%v", ref, err)
	}
	if _, err := store.Append(bodyEntry(6, 0), []byte("retry")); err == nil {
		t.Fatal("短写后仍继续追加损坏的 segment")
	}
}

func TestBodyHookErrorsDoNotReturnReference(t *testing.T) {
	failed := errors.New("hook failed")
	store, _ := openBodyTestStore(t, func(point Point) error {
		if point == BeforeBodyAppend {
			return failed
		}
		return nil
	})
	ref, err := store.Append(bodyEntry(8, 0), []byte("body"))
	if !errors.Is(err, failed) || ref != (BodyRef{}) {
		t.Fatalf("Append hook 错误未被保留: ref=%+v err=%v", ref, err)
	}
}

func TestBodyAfterHookFailureLeavesOrphanAndStopsAppending(t *testing.T) {
	failed := errors.New("after append hook failed")
	store, dir := openBodyTestStore(t, func(point Point) error {
		if point == AfterBodyAppend {
			return failed
		}
		return nil
	})
	ref, err := store.Append(bodyEntry(9, 0), []byte("orphan"))
	if !errors.Is(err, failed) || ref != (BodyRef{}) {
		t.Fatalf("After hook 错误未被保留: ref=%+v err=%v", ref, err)
	}
	if _, err := store.Append(bodyEntry(10, 0), []byte("later")); err == nil {
		t.Fatal("After hook 失败后仍继续追加")
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 {
		t.Fatalf("孤儿正文未保留或额外创建段: %v", entries)
	}
}

func TestBodyConcurrentReadersAndClose(t *testing.T) {
	store, _ := openBodyTestStore(t, nil)
	ref, err := store.Append(bodyEntry(11, 0), []byte("concurrent body"))
	if err != nil {
		t.Fatal(err)
	}
	var readers sync.WaitGroup
	for i := 0; i < 8; i++ {
		readers.Add(1)
		go func() {
			defer readers.Done()
			for {
				body, err := store.Read(ref)
				if err != nil {
					return
				}
				if !bytes.Equal(body, []byte("concurrent body")) {
					t.Errorf("并发读取正文不一致: %q", body)
					return
				}
			}
		}()
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	readers.Wait()
	if _, err := store.Read(ref); err == nil {
		t.Fatal("关闭后仍允许读取正文")
	}
}

func TestBodyRotatesAt64MiBWithoutReusingSegments(t *testing.T) {
	store, dir := openBodyTestStore(t, nil)
	body := make([]byte, maxBodyBytes)
	var first, last BodyRef
	for i := 0; i < 8; i++ {
		ref, err := store.Append(bodyEntry(uint64(i+1), 0), body)
		if err != nil {
			t.Fatalf("第%d次追加失败: %v", i, err)
		}
		if i == 0 {
			first = ref
		}
		last = ref
	}
	if first.SegmentID == last.SegmentID {
		t.Fatal("累计超过64MiB后仍写入同一segment")
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 2 {
		t.Fatalf("轮转后期望保留两个segment，得到%d项", len(entries))
	}
	for _, ref := range []BodyRef{first, last} {
		if _, err := store.Read(ref); err != nil {
			t.Fatalf("轮转前后正文读取失败: %v", err)
		}
	}
}
