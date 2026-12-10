package storage

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"unicode/utf8"

	"github.com/dong123444/RivetMQ/internal/queue"
)

const (
	maxBodyBytes       = 8 * 1024 * 1024
	bodyHeaderSize     = 92
	bodyRecordOverhead = 8 + 12 + 32 + 4
	bodySegmentTarget  = 64 * 1024 * 1024
)

var bodyCRCTable = crc32.MakeTable(crc32.Castagnoli)

// ErrBodyMissing标识已登记引用指向的正文段文件不存在。
var (
	ErrBodyMissing = errors.New("正文段缺失")
	ErrBodyWrite   = errors.New("正文追加失败")
)

var bodyMagic = [8]byte{'R', 'V', 'M', 'Q', 'B', 'D', 'Y', '1'}

// BodyRef 指向正文段中的一条完整记录。
type BodyRef struct {
	SegmentID [16]byte
	Offset    uint64
	Length    uint64
	Checksum  [32]byte
	EntryID   queue.EntryID
}

// BodyStore 追加并校验本次运行的不可变正文段。
// 构造后只能通过原指针使用，不能复制其中的锁、WaitGroup及关闭通道。
type BodyStore struct {
	dir       string
	partition queue.PartitionUID
	hook      Hook
	current   *os.File
	segmentID [16]byte
	offset    uint64
	closed    bool

	mu        sync.RWMutex
	closeErr  error
	writeFn   func(*os.File, []byte) (int, error)
	appendErr error
	liveRoots *liveBodyRoots
	// 读取和回收接缝在并发开始前设置，默认使用真实文件操作。
	readOps      bodyReadOps
	gcOps        bodyGCOperations
	readInFlight int
	gcInFlight   int

	// 封存读取与Close在同一锁内登记；I/O和等待均在锁外执行。
	sealOps      bodySealOps
	sealReaders  sync.WaitGroup
	sealInFlight int
	sealErr      error
	closeDone    chan struct{}
}

// OpenBody 打开一个绝对且安全的正文目录，不覆盖或删除已有 segment。
func OpenBody(dir string, partition queue.PartitionUID, hook Hook) (*BodyStore, error) {
	if !filepath.IsAbs(dir) {
		return nil, errors.New("正文目录必须是绝对路径")
	}
	if err := validateBodyPartition(partition); err != nil {
		return nil, err
	}
	dir = filepath.Clean(dir)
	if err := rejectReparsePath(dir); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("创建正文目录失败: %w", err)
	}
	info, err := os.Lstat(dir)
	if err != nil || !info.IsDir() || isReparse(info) {
		return nil, errors.New("正文目录不是安全目录")
	}
	if err := rejectReparsePath(dir); err != nil {
		return nil, err
	}
	if err := validateBodySegments(dir, partition); err != nil {
		return nil, err
	}
	return &BodyStore{
		dir:       dir,
		partition: partition,
		hook:      hook,
		writeFn: func(file *os.File, data []byte) (int, error) {
			return file.Write(data)
		},
	}, nil
}

// Append 完整追加一条正文记录；只有完整写入后才返回可用引用。
func (s *BodyStore) Append(id queue.EntryID, body []byte) (BodyRef, error) {
	if s == nil {
		return BodyRef{}, errors.New("正文存储未初始化")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return BodyRef{}, errors.New("正文存储已关闭")
	}
	if s.appendErr != nil {
		return BodyRef{}, fmt.Errorf("正文存储已停用: %w", s.appendErr)
	}
	if s.liveRoots != nil {
		if err := s.liveRoots.check(); err != nil {
			return BodyRef{}, err
		}
	}
	if err := id.Validate(); err != nil {
		return BodyRef{}, err
	}
	if id.PartitionUID != s.partition {
		return BodyRef{}, errors.New("正文 EntryID 分区与存储分区不匹配")
	}
	if len(body) > maxBodyBytes {
		return BodyRef{}, fmt.Errorf("正文超过 %d 字节上限", maxBodyBytes)
	}
	body = append([]byte(nil), body...)
	if s.hook != nil {
		if err := s.hook(BeforeBodyAppend); err != nil {
			if s.liveRoots != nil {
				return BodyRef{}, s.failAppend(err)
			}
			return BodyRef{}, err
		}
	}
	recordSize := uint64(bodyRecordOverhead) + uint64(len(body))
	if s.current != nil && (s.offset > bodySegmentTarget || recordSize > bodySegmentTarget-s.offset) {
		if err := s.rotate(); err != nil {
			return BodyRef{}, s.failAppend(err)
		}
	}
	if s.current == nil {
		if err := s.createSegment(); err != nil {
			return BodyRef{}, s.failAppend(err)
		}
	}
	record := make([]byte, int(recordSize))
	binary.BigEndian.PutUint64(record[:8], uint64(len(body)))
	binary.BigEndian.PutUint64(record[8:16], id.Position.Index)
	binary.BigEndian.PutUint32(record[16:20], id.Position.Ordinal)
	checksum := sha256.Sum256(body)
	copy(record[20:52], checksum[:])
	copy(record[52:52+len(body)], body)
	binary.BigEndian.PutUint32(record[len(record)-4:], crc32.Checksum(record[:len(record)-4], bodyCRCTable))
	start := s.offset
	n, err := s.writeFn(s.current, record)
	if err == nil && n != len(record) {
		err = io.ErrShortWrite
	}
	if err != nil {
		return BodyRef{}, s.failAppend(fmt.Errorf("写入正文记录失败: %w", err))
	}
	s.offset += recordSize
	ref := BodyRef{SegmentID: s.segmentID, Offset: start, Length: uint64(len(body)), Checksum: checksum, EntryID: id}
	if s.hook != nil {
		if err := s.hook(AfterBodyAppend); err != nil {
			return BodyRef{}, s.failAppend(err)
		}
	}
	return ref, nil
}

// Directory返回实例构造时固定的正文目录，用于安装后快照来源的精确定位。
func (s *BodyStore) Directory() string {
	if s == nil {
		return ""
	}
	return s.dir
}

// Read 验证引用、segment header、记录位置、长度、SHA-256 与 CRC32C 后返回正文副本。
func (s *BodyStore) Read(ref BodyRef) (out []byte, retErr error) {
	if s == nil {
		return nil, errors.New("正文存储未初始化")
	}
	if err := ref.EntryID.Validate(); err != nil {
		return nil, err
	}
	if ref.EntryID.PartitionUID != s.partition {
		return nil, errors.New("BodyRef 分区与存储分区不匹配")
	}
	if ref.Length > maxBodyBytes {
		return nil, errors.New("BodyRef 长度超过正文上限")
	}
	if ref.Offset < bodyHeaderSize || ref.Offset > math.MaxUint64-uint64(bodyRecordOverhead)-ref.Length {
		return nil, errors.New("BodyRef offset 或长度越界")
	}
	catalog, pin, ops, mutable, err := s.beginBodyRead(ref.SegmentID)
	if err != nil {
		return nil, err
	}
	var file *os.File
	defer func() {
		var closeErr error
		if file != nil {
			closeErr = ops.close(file)
		}
		if closeErr != nil {
			retErr = errors.Join(retErr, ErrBodyGCIO, ErrBodyGCUnknown, closeErr)
			if catalog != nil {
				retErr = errors.Join(retErr, catalog.Freeze(pin), catalog.BlockGC())
			}
		} else if catalog != nil {
			if err := catalog.Release(pin); err != nil {
				retErr = errors.Join(retErr, ErrBodyGCUnknown, err, catalog.Freeze(pin), catalog.BlockGC())
			}
		}
		if retErr != nil {
			out = nil
		}
		s.finishBodyOperation(false, retErr)
	}()
	path := filepath.Join(s.dir, segmentFilename(ref.SegmentID))
	info, err := os.Lstat(path)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil, fmt.Errorf("检查正文段失败: %w: %w", ErrBodyMissing, err)
		}
		return nil, fmt.Errorf("检查正文段失败: %w", err)
	}
	if !info.Mode().IsRegular() || isReparse(info) {
		return nil, errors.New("正文段不是安全普通文件")
	}
	file, err = ops.open(path)
	if err != nil {
		return nil, fmt.Errorf("打开正文段失败: %w", err)
	}
	if file == nil {
		return nil, errors.Join(ErrBodyGCIO, errors.New("正文打开返回空句柄"))
	}
	opened, err := file.Stat()
	if err != nil {
		return nil, errors.Join(ErrBodyGCIO, err)
	}
	if !os.SameFile(info, opened) || opened.Size() < info.Size() || (!mutable && opened.Size() != info.Size()) || !opened.Mode().IsRegular() {
		return nil, errors.Join(ErrBodyGCFormat, ErrBodyVerifyFormat)
	}
	if err := verifyBodyHeader(file, s.partition, ref.SegmentID, opened.Size()); err != nil {
		return nil, err
	}
	recordSize := uint64(bodyRecordOverhead) + ref.Length
	end := ref.Offset + recordSize
	if end < ref.Offset || end > uint64(opened.Size()) {
		return nil, fmt.Errorf("BodyRef 指向被截断或越界的记录: %w", ErrBodyVerifyFormat)
	}
	if recordSize > uint64(maxBodyBytes+bodyRecordOverhead) {
		return nil, errors.New("正文记录长度超出平台上限")
	}
	record := make([]byte, int(recordSize))
	if err := readFullAt(file, record, int64(ref.Offset)); err != nil {
		if errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, io.EOF) {
			return nil, fmt.Errorf("读取正文记录失败: %w: %w", ErrBodyVerifyFormat, err)
		}
		return nil, fmt.Errorf("读取正文记录失败: %w", err)
	}
	storedLength := binary.BigEndian.Uint64(record[:8])
	if storedLength != ref.Length {
		return nil, fmt.Errorf("正文记录长度与 BodyRef 不匹配: %w", ErrBodyVerifyFormat)
	}
	position := queue.Position{Index: binary.BigEndian.Uint64(record[8:16]), Ordinal: binary.BigEndian.Uint32(record[16:20])}
	if position != ref.EntryID.Position {
		return nil, fmt.Errorf("正文记录位置与 BodyRef 不匹配: %w", ErrBodyVerifyFormat)
	}
	var storedChecksum [32]byte
	copy(storedChecksum[:], record[20:52])
	if storedChecksum != ref.Checksum {
		return nil, fmt.Errorf("正文记录校验和与 BodyRef 不匹配: %w", ErrBodyVerifyFormat)
	}
	bodyEnd := 52 + int(ref.Length)
	body := append([]byte(nil), record[52:bodyEnd]...)
	actualChecksum := sha256.Sum256(body)
	if actualChecksum != storedChecksum {
		return nil, fmt.Errorf("正文 SHA-256 校验失败: %w", ErrBodyVerifyFormat)
	}
	actualCRC := crc32.Checksum(record[:len(record)-4], bodyCRCTable)
	if storedCRC := binary.BigEndian.Uint32(record[len(record)-4:]); storedCRC != actualCRC {
		return nil, fmt.Errorf("正文记录 CRC32C 校验失败: %w", ErrBodyVerifyFormat)
	}
	return body, nil
}

// Close关闭当前写句柄并等待已经登记的封存调用及其句柄退出。
// 等待时不持BodyStore锁；并发/重复调用都返回同一最终关闭结果。
func (s *BodyStore) Close() error {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	if s.closed {
		done := s.closeDone
		s.mu.Unlock()
		if done != nil {
			<-done
		}
		s.mu.RLock()
		err := s.closeErr
		s.mu.RUnlock()
		return err
	}
	s.closed = true
	s.closeDone = make(chan struct{})
	done := s.closeDone
	if s.current != nil {
		ops := s.bodySealOperations()
		s.closeErr = errors.Join(s.closeErr, ops.closeCurrent(s.current))
		s.current = nil
	}
	s.mu.Unlock()
	s.sealReaders.Wait()
	s.mu.Lock()
	s.closeErr = errors.Join(s.closeErr, s.sealErr)
	err := s.closeErr
	close(done)
	s.mu.Unlock()
	return err
}

func (s *BodyStore) createSegment() error {
	for attempts := 0; attempts < 16; attempts++ {
		var id [16]byte
		if _, err := rand.Read(id[:]); err != nil {
			return fmt.Errorf("生成 segment ID 失败: %w", err)
		}
		path := filepath.Join(s.dir, segmentFilename(id))
		file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o600)
		if errors.Is(err, fs.ErrExist) {
			continue
		}
		if err != nil {
			return fmt.Errorf("创建正文段失败: %w", err)
		}
		header := makeBodyHeader(s.partition, id)
		if err := s.writeSegmentHeader(file, header); err != nil {
			return s.closeFailedSegment(file, id, fmt.Errorf("写入正文段 header 失败: %w", err))
		}
		if s.liveRoots != nil {
			if err := s.liveRoots.newWriter(id); err != nil {
				return s.closeFailedSegment(file, id, err)
			}
		}
		s.current = file
		s.segmentID = id
		s.offset = bodyHeaderSize
		return nil
	}
	return errors.New("无法取得唯一 segment ID")
}

func (s *BodyStore) rotate() error {
	if s.current != nil {
		if err := s.current.Close(); err != nil {
			s.current = nil
			return fmt.Errorf("关闭轮转正文段失败: %w", err)
		}
		s.current = nil
	}
	return s.createSegment()
}

func (s *BodyStore) failAppend(err error) error {
	err = errors.Join(ErrBodyWrite, err)
	if s.liveRoots != nil {
		err = s.liveRoots.freeze(err)
	}
	if s.appendErr == nil {
		s.appendErr = err
	}
	return err
}

func validateBodyPartition(partition queue.PartitionUID) error {
	value := string(partition)
	if len(value) == 0 || len(value) > 128 || !utf8.ValidString(value) {
		return errors.New("PartitionUID 必须是1到128字节的有效 UTF-8")
	}
	return nil
}

func validateBodySegments(dir string, partition queue.PartitionUID) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return fmt.Errorf("读取正文目录失败: %w", err)
	}
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasSuffix(name, ".seg") || len(name) != 36 {
			return fmt.Errorf("正文目录存在未知项目 %q", name)
		}
		idBytes, err := hex.DecodeString(strings.TrimSuffix(name, ".seg"))
		if err != nil || len(idBytes) != 16 || strings.TrimSuffix(name, ".seg") != strings.ToLower(strings.TrimSuffix(name, ".seg")) {
			return fmt.Errorf("正文段名称无效 %q", name)
		}
		var id [16]byte
		copy(id[:], idBytes)
		path := filepath.Join(dir, name)
		info, err := os.Lstat(path)
		if err != nil || !info.Mode().IsRegular() || isReparse(info) {
			return fmt.Errorf("正文段 %q 不是安全普通文件", name)
		}
		file, err := os.Open(path)
		if err != nil {
			return fmt.Errorf("打开已有正文段失败: %w", err)
		}
		verifyErr := verifyBodyHeader(file, partition, id, info.Size())
		closeErr := file.Close()
		if verifyErr != nil {
			return verifyErr
		}
		if closeErr != nil {
			return fmt.Errorf("关闭已有正文段失败: %w", closeErr)
		}
	}
	return nil
}

func makeBodyHeader(partition queue.PartitionUID, id [16]byte) []byte {
	header := make([]byte, bodyHeaderSize)
	copy(header[:8], bodyMagic[:])
	binary.BigEndian.PutUint32(header[8:12], 1)
	partitionHash := sha256.Sum256([]byte(partition))
	copy(header[12:44], partitionHash[:])
	copy(header[44:60], id[:])
	headerHash := sha256.Sum256(header[:60])
	copy(header[60:92], headerHash[:])
	return header
}

func verifyBodyHeader(file *os.File, partition queue.PartitionUID, id [16]byte, fileSize int64) error {
	if fileSize < bodyHeaderSize {
		return fmt.Errorf("正文段 header 被截断: %w", ErrBodyVerifyFormat)
	}
	header := make([]byte, bodyHeaderSize)
	if err := readFullAt(file, header, 0); err != nil {
		if errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, io.EOF) {
			return fmt.Errorf("读取正文段 header 失败: %w: %w", ErrBodyVerifyFormat, err)
		}
		return fmt.Errorf("读取正文段 header 失败: %w", err)
	}
	if !bytes.Equal(header[:8], bodyMagic[:]) || binary.BigEndian.Uint32(header[8:12]) != 1 {
		return fmt.Errorf("正文段 magic 或版本错误: %w", ErrBodyVerifyFormat)
	}
	partitionHash := sha256.Sum256([]byte(partition))
	if !bytes.Equal(header[12:44], partitionHash[:]) {
		return fmt.Errorf("正文段 PartitionUID 不匹配: %w", ErrBodyVerifyFormat)
	}
	if !bytes.Equal(header[44:60], id[:]) {
		return fmt.Errorf("正文段 ID 与文件名不匹配: %w", ErrBodyVerifyFormat)
	}
	headerHash := sha256.Sum256(header[:60])
	if !bytes.Equal(header[60:92], headerHash[:]) {
		return fmt.Errorf("正文段 header 校验失败: %w", ErrBodyVerifyFormat)
	}
	return nil
}

func readFullAt(file *os.File, data []byte, offset int64) error {
	n, err := file.ReadAt(data, offset)
	if err != nil && !(err == io.EOF && n == len(data)) {
		return err
	}
	if n != len(data) {
		return io.ErrUnexpectedEOF
	}
	return nil
}

func writeAll(file *os.File, data []byte) error {
	n, err := file.Write(data)
	if err != nil {
		return err
	}
	if n != len(data) {
		return io.ErrShortWrite
	}
	return nil
}

func segmentFilename(id [16]byte) string {
	return hex.EncodeToString(id[:]) + ".seg"
}
