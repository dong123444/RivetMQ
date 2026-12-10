package storage

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/dong123444/RivetMQ/internal/logcodec"
)

var ErrBodySealState = errors.New("正文封存状态不允许")

const bodySealMaxInFlight = 4

// bodySealFile由本次封存调用独占持有，关闭结果必须可观测。
type bodySealFile interface {
	io.ReaderAt
	Stat() (os.FileInfo, error)
	Sync() error
	Close() error
}

type bodySealOps struct {
	syncCurrent  func(*os.File) error
	closeCurrent func(*os.File) error
	open         func(string) (bodySealFile, error)
}

// 调用方在BodyStore锁内读取操作接缝，测试只在启动并发前设置它们。
func (s *BodyStore) bodySealOperations() bodySealOps {
	ops := s.sealOps
	if ops.syncCurrent == nil {
		ops.syncCurrent = func(file *os.File) error { return file.Sync() }
	}
	if ops.closeCurrent == nil {
		ops.closeCurrent = func(file *os.File) error { return file.Close() }
	}
	if ops.open == nil {
		ops.open = func(path string) (bodySealFile, error) {
			return os.OpenFile(path, os.O_RDWR, 0)
		}
	}
	return ops
}

func bodySealIO(operation string, err error) error {
	return fmt.Errorf("%w: %s: %w", ErrBodyVerifyIO, operation, err)
}

func bodySealStateError(cause error) error {
	if cause == nil {
		return ErrBodySealState
	}
	return fmt.Errorf("%w: %w", ErrBodySealState, cause)
}

// bodySealRememberLocked只在已持有BodyStore锁时调用。
func (s *BodyStore) bodySealRememberLocked(err error) {
	if err == nil {
		return
	}
	s.sealErr = errors.Join(s.sealErr, err)
	if s.appendErr == nil {
		s.appendErr = err
	}
}

// CutForSnapshot只同步并关闭当前写段，不扫描库存或创建下一段。
// 零ID/nil表示没有当前写段；非零ID并不等于完整内容已经校验。
// 调用者在自己的apply屏障内调用，保持可信Directory所有权。
func (s *BodyStore) CutForSnapshot() ([16]byte, error) {
	var zero [16]byte
	if s == nil {
		return zero, ErrBodyVerifyArgument
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if !filepath.IsAbs(s.dir) || validateBodyPartition(s.partition) != nil {
		return zero, ErrBodyVerifyArgument
	}
	if s.closed || s.appendErr != nil {
		return zero, bodySealStateError(errors.Join(s.appendErr, s.sealErr, s.closeErr))
	}
	if s.current == nil {
		return zero, nil
	}
	ops := s.bodySealOperations()
	file, id := s.current, s.segmentID
	syncErr := ops.syncCurrent(file)
	// Sync失败也关闭本方法负责的写句柄，保留两个错误；失败后禁止继续追加。
	closeErr := ops.closeCurrent(file)
	s.current = nil
	s.segmentID = zero
	s.offset = 0
	var err error
	if syncErr != nil {
		err = bodySealIO("同步当前正文段", syncErr)
	}
	if closeErr != nil {
		err = errors.Join(err, bodySealIO("关闭当前正文段", closeErr))
	}
	if err != nil {
		s.bodySealRememberLocked(err)
		return zero, err
	}
	return id, nil
}

func bodySealDigest(reader io.ReaderAt, size uint64) ([32]byte, error) {
	var result [32]byte
	hash := sha256.New()
	buffer := make([]byte, 64*1024)
	for offset := uint64(0); offset < size; {
		chunk := uint64(len(buffer))
		if size-offset < chunk {
			chunk = size - offset
		}
		data := buffer[:int(chunk)]
		if err := bodyVerifyRead(reader, data, offset); err != nil {
			return result, err
		}
		_, _ = hash.Write(data)
		offset += chunk
	}
	copy(result[:], hash.Sum(result[:0]))
	return result, nil
}

// SealSegment校验一个已经离开当前写入边界的段，覆盖旧轮转段和重开已有段。
// Scope来自调用者已验证的目录身份，参数本身和v1头不认证完整目录身份。
// 调用者必须持有覆盖此段的保护，保证无外部修改、替换或删除，直到调用完成。
// 在同一个稳定句柄上Sync、取得摘要、完整验证并关闭；任一步失败返回零Check。
// 本方法不持BodyStore/Catalog锁执行文件I/O；Close等待所有已登记调用退出。
// 成功只证明这个段和传入refs，全部状态引用覆盖、耐久命名与恢复资格由上层证明。
func (s *BodyStore) SealSegment(scope logcodec.Scope, id [16]byte, input []BodyRef, limits BodyVerifyLimits) (check BodySegmentCheck, err error) {
	if s == nil || id == ([16]byte{}) || validateSnapshotScope(scope) != nil ||
		!validateBodyVerifyLimits(limits) {
		return check, ErrBodyVerifyArgument
	}
	if len(input) > limits.MaxReferences {
		return check, ErrBodyVerifyLimit
	}
	s.mu.Lock()
	if !filepath.IsAbs(s.dir) || validateBodyPartition(s.partition) != nil {
		s.mu.Unlock()
		return check, ErrBodyVerifyArgument
	}
	if scope.PartitionUID != s.partition {
		s.mu.Unlock()
		return check, fmt.Errorf("%w: Scope的PartitionUID不匹配", ErrBodyVerifyFormat)
	}
	if s.closed || s.appendErr != nil {
		stateErr := errors.Join(s.appendErr, s.sealErr, s.closeErr)
		s.mu.Unlock()
		return check, bodySealStateError(stateErr)
	}
	if s.current != nil && s.segmentID == id {
		s.mu.Unlock()
		return check, fmt.Errorf("%w: 段仍是当前写段", ErrBodySealState)
	}
	if s.sealInFlight >= bodySealMaxInFlight {
		s.mu.Unlock()
		return check, ErrBodyVerifyLimit
	}
	path := filepath.Join(s.dir, segmentFilename(id))
	ops := s.bodySealOperations()
	s.sealInFlight++
	s.sealReaders.Add(1)
	s.mu.Unlock()

	// 完成状态先写入实例，再释放WaitGroup；Close据此取得稳定最终结果。
	defer func() {
		s.mu.Lock()
		if err != nil {
			check = BodySegmentCheck{}
			if errors.Is(err, ErrBodyVerifyIO) || errors.Is(err, ErrBodyVerifyFormat) {
				s.bodySealRememberLocked(err)
			}
		}
		s.sealInFlight--
		s.mu.Unlock()
		s.sealReaders.Done()
	}()

	info, statErr := os.Lstat(path)
	if statErr != nil {
		return check, bodySealIO("检查正文段", statErr)
	}
	if !info.Mode().IsRegular() || isReparse(info) || info.Size() < bodyHeaderSize {
		return check, fmt.Errorf("%w: 正文段类型或大小", ErrBodyVerifyFormat)
	}
	if uint64(info.Size()) > limits.MaxSegmentBytes {
		return check, ErrBodyVerifyLimit
	}
	file, openErr := ops.open(path)
	if !bodyVerifyNilReader(file) {
		defer func() {
			if closeErr := file.Close(); closeErr != nil {
				err = errors.Join(err, bodySealIO("关闭封存读取句柄", closeErr))
				check = BodySegmentCheck{}
			}
		}()
	}
	if openErr != nil {
		return check, bodySealIO("打开正文段", openErr)
	}
	if bodyVerifyNilReader(file) {
		return check, bodySealIO("打开正文段", errors.New("返回空句柄"))
	}
	opened, statErr := file.Stat()
	if statErr != nil {
		return check, bodySealIO("读取句柄信息", statErr)
	}
	if opened == nil || !opened.Mode().IsRegular() || !os.SameFile(info, opened) ||
		opened.Size() != info.Size() {
		return check, fmt.Errorf("%w: 正文句柄身份或大小改变", ErrBodyVerifyFormat)
	}
	if syncErr := file.Sync(); syncErr != nil {
		return check, bodySealIO("同步封存段", syncErr)
	}
	size := uint64(opened.Size())
	sum, hashErr := bodySealDigest(file, size)
	if hashErr != nil {
		return check, hashErr
	}
	expected := SnapshotBody{SegmentID: id, Size: size, Checksum: sum}
	check, err = VerifyBodySegment(BodySegmentSource{Reader: file, Scope: scope, Size: size},
		scope, expected, input, limits)
	return check, err
}
