package storage

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
)

var (
	ErrBodyGCArgument    = errors.New("正文回收参数无效")
	ErrBodyGCLimit       = errors.New("正文回收超过单段扫描预算")
	ErrBodyGCFormat      = errors.New("正文回收文件身份或内容无效")
	ErrBodyGCIO          = errors.New("正文回收或读取 I/O 失败")
	ErrBodyGCUnknown     = errors.New("正文回收或读取关闭结果不明")
	ErrBodyGCUnsupported = errors.New("正文回收尚未实现")
)

const bodyGCMaxSegmentBytes uint64 = 1 << 30

type bodyReadOps struct {
	open  func(string) (*os.File, error)
	close func(*os.File) error
}

type bodyGCOperations struct {
	open   func(string) (*os.File, error)
	close  func(*os.File) error
	remove func(string) error
	lstat  func(string) (os.FileInfo, error)
}

type bodyGCReaderAt struct {
	ctx  context.Context
	file *os.File
}

func (r bodyGCReaderAt) ReadAt(p []byte, offset int64) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.file.ReadAt(p, offset)
}

func (s *BodyStore) beginBodyRead(id [16]byte) (*BodyCatalog, BodyProtection, bodyReadOps, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || errors.Is(s.sealErr, ErrBodyGCUnknown) {
		return nil, BodyProtection{}, bodyReadOps{}, false, errors.Join(ErrLiveBodyRootsState, s.sealErr)
	}
	if s.readInFlight >= 64 {
		return nil, BodyProtection{}, bodyReadOps{}, false, ErrBodyCatalogLimit
	}
	ops := s.readOps
	if ops.open == nil {
		ops.open = os.Open
	}
	if ops.close == nil {
		ops.close = func(f *os.File) error { return f.Close() }
	}
	var catalog *BodyCatalog
	var pin BodyProtection
	if s.liveRoots != nil {
		catalog = s.liveRoots.catalog
		if catalog == nil {
			return nil, pin, ops, false, ErrLiveBodyRootsArgument
		}
		var err error
		pin, err = catalog.Protect(BodyPinReader, [][16]byte{id})
		if err != nil {
			return nil, pin, ops, false, err
		}
	}
	s.readInFlight++
	s.sealReaders.Add(1)
	return catalog, pin, ops, s.current != nil && s.segmentID == id, nil
}

// 先保存不明关闭cause，再发出真实退出；Close等待组之后读取稳定错误。
func (s *BodyStore) finishBodyOperation(gc bool, err error) {
	s.mu.Lock()
	if errors.Is(err, ErrBodyGCUnknown) {
		s.sealErr = errors.Join(s.sealErr, err)
	}
	if gc {
		s.gcInFlight--
	} else {
		s.readInFlight--
	}
	s.mu.Unlock()
	s.sealReaders.Done()
}

func (s *BodyStore) beginBodyGC() (*BodyCatalog, bodyGCOperations, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.liveRoots == nil || s.liveRoots.catalog == nil || !filepath.IsAbs(s.dir) {
		return nil, bodyGCOperations{}, ErrBodyGCArgument
	}
	if s.closed {
		return nil, bodyGCOperations{}, ErrLiveBodyRootsState
	}
	if s.gcInFlight >= 4 {
		return nil, bodyGCOperations{}, ErrBodyCatalogLimit
	}
	ops := s.gcOps
	if ops.open == nil {
		ops.open = os.Open
	}
	if ops.close == nil {
		ops.close = func(f *os.File) error { return f.Close() }
	}
	if ops.remove == nil {
		ops.remove = os.Remove
	}
	if ops.lstat == nil {
		ops.lstat = os.Lstat
	}
	s.gcInFlight++
	s.sealReaders.Add(1)
	return s.liveRoots.catalog, ops, nil
}

// CollectBody只回收当前实例的精确段；历史Run和其他目录不属于本接口范围。
func (s *BodyStore) CollectBody(ctx context.Context, id [16]byte) (retErr error) {
	if s == nil || ctx == nil || id == ([16]byte{}) {
		return ErrBodyGCArgument
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	catalog, ops, err := s.beginBodyGC()
	if err != nil {
		return err
	}
	defer func() { s.finishBodyOperation(true, retErr) }()
	view, err := catalog.View(id)
	if err != nil {
		return err
	}
	// 容量拒绝在删除预约前完成；不将纯预算不足变成GC故障。
	if view.Descriptor.Size > bodyGCMaxSegmentBytes {
		return ErrBodyGCLimit
	}
	ticket, err := catalog.BeginDelete(id)
	if err != nil {
		return err
	}
	outcome := BodyDeleteFailed
	var file *os.File
	defer func() {
		if file != nil {
			if err := ops.close(file); err != nil {
				retErr = errors.Join(retErr, ErrBodyGCIO, ErrBodyGCUnknown, err)
				outcome = BodyDeleteUnknown
			}
		}
		retErr = errors.Join(retErr, catalog.FinishDelete(ticket, outcome))
	}()
	path := filepath.Join(s.dir, segmentFilename(id))
	if err := rejectReparsePath(path); err != nil {
		return errors.Join(ErrBodyGCFormat, err)
	}
	info, err := ops.lstat(path)
	if err != nil {
		return errors.Join(ErrBodyGCIO, err)
	}
	if info == nil || !info.Mode().IsRegular() || isReparse(info) {
		return ErrBodyGCFormat
	}
	if info.Size() < bodyHeaderSize || uint64(info.Size()) != view.Descriptor.Size {
		return ErrBodyGCFormat
	}
	file, err = ops.open(path)
	if err != nil {
		return errors.Join(ErrBodyGCIO, err)
	}
	if file == nil {
		return errors.Join(ErrBodyGCIO, errors.New("正文回收打开返回空句柄"))
	}
	opened, err := file.Stat()
	if err != nil {
		return errors.Join(ErrBodyGCIO, err)
	}
	if !os.SameFile(info, opened) || opened.Size() != info.Size() {
		return ErrBodyGCFormat
	}
	if err := verifyBodyHeader(file, s.partition, id, info.Size()); err != nil {
		return errors.Join(ErrBodyGCFormat, err)
	}
	sum, err := bodySealDigest(bodyGCReaderAt{ctx: ctx, file: file}, view.Descriptor.Size)
	if err != nil {
		return errors.Join(ErrBodyGCIO, err)
	}
	if sum != view.Descriptor.Checksum {
		return ErrBodyGCFormat
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// 读取句柄真实关闭后才unlink；close不明不继续物理操作。
	owned := file
	file = nil
	if err := ops.close(owned); err != nil {
		outcome = BodyDeleteUnknown
		return errors.Join(ErrBodyGCIO, ErrBodyGCUnknown, err)
	}
	before, err := ops.lstat(path)
	if err != nil {
		return errors.Join(ErrBodyGCIO, err)
	}
	if before == nil || !before.Mode().IsRegular() || isReparse(before) || !os.SameFile(info, before) || before.Size() != info.Size() {
		return ErrBodyGCFormat
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	removeErr := ops.remove(path)
	after, statErr := ops.lstat(path)
	if removeErr != nil {
		if statErr == nil && after != nil && os.SameFile(info, after) {
			return errors.Join(ErrBodyGCIO, removeErr)
		}
		outcome = BodyDeleteUnknown
		return errors.Join(ErrBodyGCIO, ErrBodyGCUnknown, removeErr, statErr)
	}
	if !errors.Is(statErr, fs.ErrNotExist) {
		outcome = BodyDeleteUnknown
		return errors.Join(ErrBodyGCUnknown, statErr, fmt.Errorf("正文unlink后精确命名仍存在或无法确认: %s", path))
	}
	outcome = BodyDeleteSucceeded
	// 此处仅确认当前命名空间缺失，不声称Windows掉电删除耐久。
	return ctx.Err()
}
