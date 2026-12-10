package storage

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"unicode/utf16"
	"unicode/utf8"
)

var (
	ErrDurableFileArgument    = errors.New("耐久文件参数无效")
	ErrDurableFileLimit       = errors.New("耐久文件超过预算")
	ErrDurableFileConflict    = errors.New("耐久文件路径或身份冲突")
	ErrDurableFileFormat      = errors.New("耐久文件内容不匹配")
	ErrDurableFileIO          = errors.New("耐久文件 I/O 失败")
	ErrDurableFileUnsupported = errors.New("当前平台不支持耐久文件发布")
	ErrDurableFileUnknown     = errors.New("耐久文件发布结果不明")
)

const (
	durableFileDefaultMax = uint64(128 << 20)
	durableFileHardMax    = uint64(1 << 30)
	durableFileHashBuffer = 64 << 10
)

type DurableFileLimits struct{ MaxFileBytes uint64 }
type DurableFileReport struct {
	File            SnapshotFile
	RenameAttempted bool
	CloseUncertain  bool
	LastCompleted   string
}
type durableFile interface {
	Read([]byte) (int, error)
	Stat() (os.FileInfo, error)
	Sync() error
	Close() error
}
type durableDirectory interface {
	Stat() (os.FileInfo, error)
	Sync() error
	Close() error
}
type durableVolume struct {
	Root, FileSystem string
	DriveType        uint32
}
type durableFileOps struct {
	lstat      func(string) (os.FileInfo, error)
	sameFile   func(os.FileInfo, os.FileInfo) bool
	volume     func(string) (durableVolume, error)
	openDir    func(string) (durableDirectory, error)
	openSource func(string) (durableFile, error)
	move       func(string, string) error
	openTarget func(string) (durableFile, error)
	stage      func(string) error
}

func DefaultDurableFileLimits() DurableFileLimits {
	return DurableFileLimits{MaxFileBytes: durableFileDefaultMax}
}
func nilDurable(v any) bool {
	if v == nil {
		return true
	}
	r := reflect.ValueOf(v)
	switch r.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return r.IsNil()
	}
	return false
}
func durableDeviceComponent(s string) bool {
	b := strings.ToUpper(strings.SplitN(s, ".", 2)[0])
	switch b {
	case "CON", "PRN", "AUX", "NUL", "COM1", "COM2", "COM3", "COM4", "COM5", "COM6", "COM7", "COM8", "COM9", "LPT1", "LPT2", "LPT3", "LPT4", "LPT5", "LPT6", "LPT7", "LPT8", "LPT9", "COM¹", "COM²", "COM³", "LPT¹", "LPT²", "LPT³":
		return true
	}
	return false
}
func durableComponentOK(s string, base bool) bool {
	if !utf8.ValidString(s) || s == "" || s == "." || s == ".." || strings.ContainsAny(s, "\"/\\:<>|?*") || strings.HasSuffix(s, ".") || strings.HasSuffix(s, " ") || durableDeviceComponent(s) {
		return false
	}
	for _, r := range s {
		if r < 32 || r == 127 {
			return false
		}
	}
	if base {
		if len(s) > 128 {
			return false
		}
		for _, r := range s {
			if !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || strings.ContainsRune("._-", r)) {
				return false
			}
		}
	}
	return true
}

func durablePathEqual(a, b string) bool {
	if runtime.GOOS == "windows" {
		return strings.EqualFold(a, b)
	}
	return a == b
}

func validateDurablePaths(src, dst string, e SnapshotFile, l DurableFileLimits) error {
	if l.MaxFileBytes < 1 || l.MaxFileBytes > durableFileHardMax {
		return ErrDurableFileLimit
	}
	for _, p := range []string{src, dst} {
		if !utf8.ValidString(p) {
			return ErrDurableFileArgument
		}
		volume := filepath.VolumeName(p)
		driveLetter := len(volume) == 2 && volume[1] == ':' && (volume[0] >= 'A' && volume[0] <= 'Z' || volume[0] >= 'a' && volume[0] <= 'z')
		if !filepath.IsAbs(p) || strings.HasPrefix(p, "\\\\") || strings.HasPrefix(p, "\\\\?\\") || strings.HasPrefix(p, "\\\\.\\") || runtime.GOOS == "windows" && !driveLetter {
			return ErrDurableFileArgument
		}
		for _, raw := range strings.Split(filepath.ToSlash(p), "/") {
			if raw == ".." || raw == "." {
				return ErrDurableFileArgument
			}
		}
		p = filepath.Clean(p)
		if runtime.GOOS == "windows" && len(utf16.Encode([]rune(p))) >= 260 {
			return ErrDurableFileArgument
		}
		if runtime.GOOS == "linux" && len(p) >= 4096 {
			return ErrDurableFileArgument
		}
		parts := strings.Split(filepath.ToSlash(p), "/")
		for i, v := range parts {
			if runtime.GOOS != "windows" && i == 0 && v == "" {
				continue
			}
			if i == 0 && strings.HasSuffix(v, ":") {
				continue
			}
			if runtime.GOOS == "linux" && i != len(parts)-1 {
				if len(v) > 255 || strings.IndexByte(v, 0) >= 0 {
					return ErrDurableFileArgument
				}
				continue
			}
			if !durableComponentOK(v, i == len(parts)-1) {
				return ErrDurableFileArgument
			}
		}
	}
	src, dst = filepath.Clean(src), filepath.Clean(dst)
	if !durablePathEqual(filepath.Dir(src), filepath.Dir(dst)) || durablePathEqual(filepath.Base(src), filepath.Base(dst)) {
		return ErrDurableFileArgument
	}
	if !durableComponentOK(filepath.Base(src), true) || !durableComponentOK(filepath.Base(dst), true) || e.Name != filepath.Base(dst) || !durableComponentOK(e.Name, true) {
		return ErrDurableFileArgument
	}
	if e.Size == 0 {
		return ErrDurableFileArgument
	}
	if e.Size > l.MaxFileBytes {
		return ErrDurableFileLimit
	}
	return nil
}
func durableMissing(err error) bool {
	if err == nil {
		return false
	}
	if many, ok := err.(interface{ Unwrap() []error }); ok {
		children := many.Unwrap()
		if len(children) == 0 {
			return false
		}
		for _, child := range children {
			if !durableMissing(child) {
				return false
			}
		}
		return true
	}
	if one, ok := err.(interface{ Unwrap() error }); ok {
		if child := one.Unwrap(); child != nil {
			return durableMissing(child)
		}
	}
	return errors.Is(err, os.ErrNotExist)
}
func durableError(class error, op string, cause error) error {
	if cause == nil {
		return class
	}
	return errors.Join(class, fmt.Errorf("%s: %w", op, cause))
}
func durableUnknownClass(class error, op string, cause error) error {
	if cause == nil {
		return errors.Join(ErrDurableFileUnknown, class)
	}
	return errors.Join(ErrDurableFileUnknown, class, fmt.Errorf("%s: %w", op, cause))
}
func durableUnknown(op string, cause error) error {
	return durableUnknownClass(ErrDurableFileIO, op, cause)
}
func durableStage(ops durableFileOps, r *DurableFileReport, name string) error {
	r.LastCompleted = name
	if ops.stage != nil {
		return ops.stage(name)
	}
	return nil
}
func hashDurable(ctx context.Context, f durableFile, size uint64) ([32]byte, error) {
	var zero [32]byte
	h := sha256.New()
	buf := make([]byte, durableFileHashBuffer)
	var offset uint64
	for offset < size {
		if err := ctx.Err(); err != nil {
			return zero, err
		}
		want := uint64(len(buf))
		if size-offset < want {
			want = size - offset
		}
		n, err := f.Read(buf[:int(want)])
		if n < 0 || n > int(want) {
			return zero, errors.Join(io.ErrNoProgress, err)
		}
		if n > 0 {
			_, _ = h.Write(buf[:n])
			offset += uint64(n)
		}
		if err != nil {
			if err == io.EOF {
				if offset == size {
					break
				}
				return zero, errors.Join(ErrDurableFileFormat, err)
			}
			return zero, err
		}
		if n == 0 {
			return zero, io.ErrNoProgress
		}
	}
	var extra [1]byte
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	n, err := f.Read(extra[:])
	if n < 0 || n > len(extra) {
		return zero, errors.Join(io.ErrNoProgress, err)
	}
	if n != 0 {
		return zero, errors.Join(ErrDurableFileFormat, err)
	}
	if err != nil && err != io.EOF {
		return zero, err
	}
	if n == 0 && err == nil {
		return zero, io.ErrNoProgress
	}
	var sum [32]byte
	copy(sum[:], h.Sum(nil))
	return sum, nil
}
func PublishDurableFile(ctx context.Context, src, dst string, e SnapshotFile, l DurableFileLimits) (DurableFileReport, error) {
	if ctx == nil {
		return DurableFileReport{}, ErrDurableFileArgument
	}
	if err := validateDurablePaths(src, dst, e, l); err != nil {
		return DurableFileReport{}, err
	}
	if err := ctx.Err(); err != nil {
		return DurableFileReport{}, err
	}
	ops, findErr := nativeDurableFileOps()
	if err := ctx.Err(); err != nil {
		if findErr != nil {
			return DurableFileReport{}, errors.Join(ErrDurableFileUnsupported, findErr, err)
		}
		return DurableFileReport{}, err
	}
	if findErr != nil {
		return DurableFileReport{}, errors.Join(ErrDurableFileUnsupported, findErr)
	}
	return publishDurableFile(ctx, src, dst, e, l, ops)
}
func publishDurableFile(ctx context.Context, src, dst string, e SnapshotFile, l DurableFileLimits, ops durableFileOps) (report DurableFileReport, retErr error) {
	if ctx == nil {
		return report, ErrDurableFileArgument
	}
	if err := validateDurablePaths(src, dst, e, l); err != nil {
		return report, err
	}
	if ops.lstat == nil || ops.sameFile == nil || ops.volume == nil || ops.openDir == nil || ops.openSource == nil || ops.move == nil || ops.openTarget == nil {
		return report, ErrDurableFileArgument
	}
	defer func() {
		if err := ctx.Err(); err != nil {
			retErr = errors.Join(retErr, err)
			if report.RenameAttempted || report.CloseUncertain {
				retErr = errors.Join(retErr, ErrDurableFileUnknown)
			}
		}
		if retErr != nil && (report.RenameAttempted || report.CloseUncertain) {
			retErr = errors.Join(retErr, ErrDurableFileUnknown)
		}
		if retErr != nil {
			report.File = SnapshotFile{}
		}
	}()
	src, dst = filepath.Clean(src), filepath.Clean(dst)
	parent := filepath.Dir(src)
	if !durablePathEqual(parent, filepath.Dir(dst)) {
		return report, ErrDurableFileArgument
	}
	if err := ctx.Err(); err != nil {
		return report, err
	}
	parentInfo, err := ops.lstat(parent)
	if err != nil {
		return report, durableError(ErrDurableFileIO, "读取父目录", err)
	}
	if parentInfo == nil || !parentInfo.IsDir() || isReparse(parentInfo) {
		return report, durableError(ErrDurableFileConflict, "父目录不是普通目录", err)
	}
	targetParentInfo, err := ops.lstat(filepath.Dir(dst))
	if err != nil {
		return report, durableError(ErrDurableFileIO, "读取目标父目录", err)
	}
	if targetParentInfo == nil || !targetParentInfo.IsDir() || isReparse(targetParentInfo) || !ops.sameFile(parentInfo, targetParentInfo) {
		return report, durableError(ErrDurableFileConflict, "源/目标父目录身份不同", err)
	}
	vol, err := ops.volume(parent)
	if err != nil {
		return report, durableError(ErrDurableFileUnsupported, "探测文件系统", err)
	}
	if !durableVolumeSupported(parent, vol) {
		return report, ErrDurableFileUnsupported
	}
	if err = ctx.Err(); err != nil {
		return report, err
	}
	dir, dirErr := ops.openDir(parent)
	dirOwned := !nilDurable(dir)
	defer func() {
		if dirOwned {
			ce := dir.Close()
			if ce != nil {
				report.CloseUncertain = true
				retErr = errors.Join(retErr, durableUnknown("关闭目录handle", ce))
			}
		}
		if retErr != nil {
			report.File = SnapshotFile{}
		}
	}()
	if dirErr != nil || !dirOwned {
		class := ErrDurableFileIO
		if errors.Is(dirErr, ErrDurableFileUnsupported) {
			class = ErrDurableFileUnsupported
		}
		return report, durableError(class, "打开目录handle", dirErr)
	}
	dirInfo, err := dir.Stat()
	if err != nil {
		return report, durableError(ErrDurableFileIO, "读取目录句柄", err)
	}
	if dirInfo == nil || !dirInfo.IsDir() || !ops.sameFile(parentInfo, dirInfo) || !ops.sameFile(targetParentInfo, dirInfo) {
		return report, durableError(ErrDurableFileConflict, "目录身份改变", err)
	}
	if _, err = ops.lstat(dst); err == nil {
		return report, durableError(ErrDurableFileConflict, "目标已存在", os.ErrExist)
	} else if !durableMissing(err) {
		return report, durableError(ErrDurableFileIO, "检查目标", err)
	}
	sourceInfo, err := ops.lstat(src)
	if err != nil {
		return report, durableError(ErrDurableFileIO, "检查源", err)
	}
	if sourceInfo == nil || !sourceInfo.Mode().IsRegular() || isReparse(sourceInfo) || sourceInfo.Size() < 0 || uint64(sourceInfo.Size()) != e.Size {
		return report, ErrDurableFileFormat
	}
	// Windows 路径 Stat 的 FileID 可能延迟读取，先固定该身份再打开源。
	if !ops.sameFile(sourceInfo, sourceInfo) {
		return report, ErrDurableFileConflict
	}
	source, openErr := ops.openSource(src)
	sourceOwned := !nilDurable(source)
	defer func() {
		if sourceOwned {
			ce := source.Close()
			if ce != nil {
				report.CloseUncertain = true
				retErr = errors.Join(retErr, durableUnknown("关闭源handle", ce))
			}
		}
	}()
	if openErr != nil || !sourceOwned {
		return report, durableError(ErrDurableFileIO, "打开源", openErr)
	}
	before, err := source.Stat()
	if err != nil {
		return report, durableError(ErrDurableFileIO, "读取源句柄", err)
	}
	if before == nil || before.Size() < 0 || !before.Mode().IsRegular() || isReparse(before) || !ops.sameFile(sourceInfo, before) {
		return report, durableError(ErrDurableFileConflict, "源路径与句柄不一致", err)
	}
	sourceIdentity := before
	if uint64(before.Size()) != e.Size {
		return report, ErrDurableFileFormat
	}
	if err = durableStage(ops, &report, "source-opened"); err != nil {
		return report, durableError(ErrDurableFileIO, "source-opened", err)
	}
	if err = ctx.Err(); err != nil {
		return report, err
	}
	sum, err := hashDurable(ctx, source, e.Size)
	if err != nil {
		if errors.Is(err, ErrDurableFileFormat) {
			return report, durableError(ErrDurableFileFormat, "源长度增长", err)
		}
		return report, durableError(ErrDurableFileIO, "读取源", err)
	}
	after, err := source.Stat()
	if err != nil {
		return report, durableError(ErrDurableFileIO, "复核源handle", err)
	}
	pathAfter, pathErr := ops.lstat(src)
	if pathErr != nil {
		if durableMissing(pathErr) {
			return report, durableError(ErrDurableFileConflict, "源路径消失", pathErr)
		}
		return report, durableError(ErrDurableFileIO, "复核源路径", pathErr)
	}
	if after == nil || pathAfter == nil || !ops.sameFile(before, after) || !ops.sameFile(sourceInfo, pathAfter) || isReparse(pathAfter) || !pathAfter.Mode().IsRegular() {
		return report, durableError(ErrDurableFileConflict, "源在读取时身份改变", nil)
	}
	if after.Size() < 0 || pathAfter.Size() < 0 || uint64(after.Size()) != e.Size || uint64(pathAfter.Size()) != e.Size || after.Size() != pathAfter.Size() {
		return report, durableError(ErrDurableFileFormat, "源在读取时长度改变", nil)
	}
	if sum != e.Checksum {
		return report, ErrDurableFileFormat
	}
	if err = durableStage(ops, &report, "source-verified"); err != nil {
		return report, durableError(ErrDurableFileIO, "source-verified", err)
	}
	if err = ctx.Err(); err != nil {
		return report, err
	}
	if err = source.Sync(); err != nil {
		return report, durableError(ErrDurableFileIO, "同步源", err)
	}
	if err = durableStage(ops, &report, "source-synced"); err != nil {
		return report, durableError(ErrDurableFileIO, "source-synced", err)
	}
	if err = ctx.Err(); err != nil {
		return report, err
	}
	sourceOwned = false
	if err = source.Close(); err != nil {
		report.CloseUncertain = true
		return report, durableUnknown("关闭源", err)
	}
	if err = durableStage(ops, &report, "source-closed"); err != nil {
		return report, durableError(ErrDurableFileIO, "source-closed", err)
	}
	if err = ctx.Err(); err != nil {
		return report, err
	}
	report.RenameAttempted = true
	if err = ops.move(src, dst); err != nil {
		return report, durableUnknown("原子发布文件", err)
	}
	if err = durableStage(ops, &report, "renamed"); err != nil {
		return report, durableUnknown("renamed", err)
	}
	if err = ctx.Err(); err != nil {
		return report, durableUnknown("renamed阶段取消", err)
	}
	if err = dir.Sync(); err != nil {
		return report, durableUnknown("同步父目录", err)
	}
	if err = durableStage(ops, &report, "directory-synced"); err != nil {
		return report, durableUnknown("directory-synced", err)
	}
	if err = ctx.Err(); err != nil {
		return report, durableUnknown("directory-synced取消", err)
	}
	target, targetErr := ops.openTarget(dst)
	targetOwned := !nilDurable(target)
	defer func() {
		if targetOwned {
			ce := target.Close()
			if ce != nil {
				report.CloseUncertain = true
				retErr = errors.Join(retErr, durableUnknown("关闭目标handle", ce))
			}
		}
	}()
	if targetErr != nil || !targetOwned {
		return report, durableUnknown("重开目标", targetErr)
	}
	tbefore, err := target.Stat()
	if err != nil {
		return report, durableUnknown("目标handle Stat", err)
	}
	tpath, pathErr := ops.lstat(dst)
	if pathErr != nil {
		if durableMissing(pathErr) {
			return report, durableUnknownClass(ErrDurableFileConflict, "目标路径消失", pathErr)
		}
		return report, durableUnknown("目标路径复核", pathErr)
	}
	if tbefore == nil || tpath == nil || !tbefore.Mode().IsRegular() || isReparse(tbefore) || !ops.sameFile(sourceIdentity, tbefore) || !ops.sameFile(tbefore, tpath) || isReparse(tpath) || !tpath.Mode().IsRegular() {
		return report, durableUnknownClass(ErrDurableFileConflict, "目标身份", nil)
	}
	if tbefore.Size() < 0 || tpath.Size() < 0 || uint64(tbefore.Size()) != e.Size || uint64(tpath.Size()) != e.Size {
		return report, durableUnknownClass(ErrDurableFileFormat, "目标长度", nil)
	}
	actual, err := hashDurable(ctx, target, e.Size)
	if err != nil {
		if errors.Is(err, ErrDurableFileFormat) {
			return report, durableUnknownClass(ErrDurableFileFormat, "目标长度增长", err)
		}
		return report, durableUnknown("目标完整SHA读取", err)
	}
	if actual != e.Checksum {
		return report, durableUnknownClass(ErrDurableFileFormat, "目标SHA不匹配", ErrDurableFileFormat)
	}
	tafter, err := target.Stat()
	if err != nil {
		return report, durableUnknown("最终目标handle Stat", err)
	}
	tpathAfter, pathErr := ops.lstat(dst)
	if pathErr != nil {
		if durableMissing(pathErr) {
			return report, durableUnknownClass(ErrDurableFileConflict, "最终目标路径消失", pathErr)
		}
		return report, durableUnknown("最终目标路径复核", pathErr)
	}
	_, srcErr := ops.lstat(src)
	if !durableMissing(srcErr) {
		if srcErr == nil {
			return report, durableUnknownClass(ErrDurableFileConflict, "源名未消失", os.ErrExist)
		}
		return report, durableUnknown("最终源路径复核", srcErr)
	}
	if tafter == nil || tpathAfter == nil || !ops.sameFile(tbefore, tafter) || !ops.sameFile(tafter, tpathAfter) || isReparse(tpathAfter) || !tpathAfter.Mode().IsRegular() {
		return report, durableUnknownClass(ErrDurableFileConflict, "最终目标身份", nil)
	}
	if tafter.Size() < 0 || tpathAfter.Size() < 0 || uint64(tafter.Size()) != e.Size || uint64(tpathAfter.Size()) != e.Size {
		return report, durableUnknownClass(ErrDurableFileFormat, "最终目标长度", nil)
	}
	if err = durableStage(ops, &report, "target-verified"); err != nil {
		return report, durableUnknown("target-verified", err)
	}
	if err = ctx.Err(); err != nil {
		return report, durableUnknown("target-verified取消", err)
	}
	targetOwned = false
	if err = target.Close(); err != nil {
		report.CloseUncertain = true
		return report, durableUnknown("关闭目标", err)
	}
	finalTarget, err := ops.lstat(dst)
	_, srcErr = ops.lstat(src)
	finalDir, dirErr := ops.lstat(parent)
	targetParentFinal, targetParentErr := ops.lstat(filepath.Dir(dst))
	heldDir, statErr := dir.Stat()
	finalIO := errors.Join(err, dirErr, targetParentErr, statErr)
	if srcErr != nil && !durableMissing(srcErr) {
		finalIO = errors.Join(finalIO, srcErr)
	}
	if finalIO != nil {
		return report, durableUnknown("最终路径及句柄读取", finalIO)
	}
	if srcErr == nil || finalTarget == nil || !finalTarget.Mode().IsRegular() || isReparse(finalTarget) || !ops.sameFile(tpathAfter, finalTarget) || finalDir == nil || !finalDir.IsDir() || isReparse(finalDir) || !ops.sameFile(dirInfo, finalDir) || targetParentFinal == nil || !targetParentFinal.IsDir() || isReparse(targetParentFinal) || !ops.sameFile(dirInfo, targetParentFinal) || heldDir == nil || !heldDir.IsDir() || !ops.sameFile(dirInfo, heldDir) {
		return report, durableUnknownClass(ErrDurableFileConflict, "最终身份复核", nil)
	}
	if finalTarget.Size() < 0 || uint64(finalTarget.Size()) != e.Size {
		return report, durableUnknownClass(ErrDurableFileFormat, "关闭后目标尺寸改变", nil)
	}
	dirOwned = false
	if err = dir.Close(); err != nil {
		report.CloseUncertain = true
		return report, durableUnknown("关闭目录", err)
	}
	if err = ctx.Err(); err != nil {
		return report, durableUnknown("最终取消", err)
	}
	report.File = e
	report.LastCompleted = "complete"
	return report, nil
}
