//go:build linux

package metastore

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"syscall"

	"go.etcd.io/etcd/client/pkg/v3/fileutil"
	"golang.org/x/sys/unix"
)

// 0xEF53是ext2/3/4共享的文件系统标识；首个支持基线为本地ext4。
const linuxExtFilesystemMagic = 0xEF53

// validateNativeRoot 校验Linux Meta根目录位于本地ext文件系统且路径组件安全。
func validateNativeRoot(root string) error {
	return rejectNativePath(root)
}

// rejectNativePath 拒绝相对路径、符号链接组件及不支持的文件系统。
func rejectNativePath(root string) error {
	if !filepath.IsAbs(root) {
		return errors.New("MetaRaft根目录必须是绝对路径")
	}
	clean := filepath.Clean(root)
	parent, err := checkLinuxPathComponents(clean)
	if err != nil {
		return err
	}
	var statfs syscall.Statfs_t
	if err := syscall.Statfs(parent, &statfs); err != nil {
		return &Fault{Code: FaultIO, Cause: err}
	}
	if uint64(statfs.Type) != linuxExtFilesystemMagic {
		return &Fault{Code: FaultUnsupported, Cause: fmt.Errorf("MetaRaft仅支持ext文件系统，实际类型为0x%x", statfs.Type)}
	}
	return nil
}

// checkLinuxPathComponents返回最后一个已存在的非符号链接路径。
func checkLinuxPathComponents(path string) (string, error) {
	current := string(filepath.Separator)
	rest := strings.TrimPrefix(path, current)
	if rest == "" {
		return current, nil
	}
	for _, part := range strings.Split(rest, string(filepath.Separator)) {
		if part == "" || part == "." {
			continue
		}
		current = filepath.Join(current, part)
		info, err := os.Lstat(current)
		if errors.Is(err, fs.ErrNotExist) {
			return filepath.Dir(current), nil
		}
		if err != nil {
			return "", &Fault{Code: FaultIO, Cause: err}
		}
		if isReparsePoint(info) {
			return "", errors.New("MetaRaft路径组件包含符号链接")
		}
	}
	return current, nil
}

// verifyNativeClosed验证受守卫的文件锁已释放；未加锁的普通fd不在此函数的证明范围内。
func verifyNativeClosed(path string) error {
	if err := rejectNativePath(path); err != nil {
		return err
	}
	info, err := os.Lstat(path)
	if err != nil {
		return errors.Join(err, errors.New("MetaRaft关闭验证路径无效"))
	}
	if isReparsePoint(info) {
		return errors.New("MetaRaft关闭验证路径包含符号链接")
	}
	if info.IsDir() {
		directory, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
		if err != nil {
			return fmt.Errorf("打开MetaRaft目录关闭验证句柄失败: %w", err)
		}
		openedInfo, statErr := directory.Stat()
		if statErr != nil || !os.SameFile(info, openedInfo) || !openedInfo.IsDir() {
			_ = directory.Close()
			return errors.Join(statErr, errors.New("MetaRaft目录关闭验证对象在打开期间发生替换"))
		}
		if err := directory.Close(); err != nil {
			return fmt.Errorf("关闭MetaRaft目录验证句柄失败: %w", err)
		}
		return nil
	}
	if !info.Mode().IsRegular() {
		return errors.New("MetaRaft关闭验证对象必须是普通文件或目录")
	}
	locked, err := os.OpenFile(path, os.O_RDWR|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0o600)
	if err != nil {
		return err
	}
	openedInfo, statErr := locked.Stat()
	if statErr != nil || !os.SameFile(info, openedInfo) || !openedInfo.Mode().IsRegular() {
		_ = locked.Close()
		return errors.Join(statErr, errors.New("MetaRaft文件关闭验证对象在打开期间发生替换"))
	}
	if err := lockNativeFile(locked); err != nil {
		_ = locked.Close()
		return err
	}
	if err := locked.Close(); err != nil {
		return fmt.Errorf("关闭MetaRaft文件验证句柄失败: %w", err)
	}
	return nil
}

// lockNativeFile独立申请OFD和flock两类锁，覆盖etcd与bbolt的锁域。
func lockNativeFile(file *os.File) error {
	flock := unix.Flock_t{Type: unix.F_WRLCK, Whence: int16(io.SeekStart), Len: 0}
	if err := unix.FcntlFlock(file.Fd(), unix.F_OFD_GETLK, &flock); err != nil {
		return fmt.Errorf("MetaRaft OFD锁能力探测失败: %w", err)
	}
	if flock.Type != unix.F_UNLCK {
		return fileutil.ErrLocked
	}
	flock = unix.Flock_t{Type: unix.F_WRLCK, Whence: int16(io.SeekStart), Len: 0}
	if err := unix.FcntlFlock(file.Fd(), unix.F_OFD_SETLK, &flock); err != nil {
		if errors.Is(err, unix.EACCES) || errors.Is(err, unix.EAGAIN) || errors.Is(err, unix.EWOULDBLOCK) {
			return fileutil.ErrLocked
		}
		return fmt.Errorf("MetaRaft OFD锁申请失败: %w", err)
	}
	// bbolt使用flock，与OFD属于不同锁域，必须单独申请一次。
	if err := unix.Flock(int(file.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		if errors.Is(err, unix.EACCES) || errors.Is(err, unix.EAGAIN) || errors.Is(err, unix.EWOULDBLOCK) {
			return fileutil.ErrLocked
		}
		return fmt.Errorf("MetaRaft flock申请失败: %w", err)
	}
	return nil
}

func isReparsePoint(info os.FileInfo) bool {
	return info == nil || info.Mode()&os.ModeSymlink != 0
}
