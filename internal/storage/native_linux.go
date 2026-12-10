//go:build linux

package storage

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"golang.org/x/sys/unix"
)

// ErrNativeHandleUnsupported 表示当前内核或平台缺少验证 WAL 释放所需的能力。
var ErrNativeHandleUnsupported = errors.New("当前平台不支持原生句柄验证")

var errLinuxWALLockHeld = errors.New("WAL文件仍被锁定")

// isReparsePlatform 在Linux上没有Windows重解析点属性，符号链接由公共检查覆盖。
func isReparsePlatform(os.FileInfo) bool { return false }

// verifyWALClosed 检查WAL目录及其直接子项的路径安全性和etcd文件锁状态。
func verifyWALClosed(path string) error {
	if err := rejectReparsePath(path); err != nil {
		return err
	}
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if !info.IsDir() || isReparse(info) {
		return errors.New("WAL目录不是安全目录")
	}
	if err := verifyLinuxWALObject(path, info, true); err != nil {
		return err
	}
	entries, err := os.ReadDir(path)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		candidate := filepath.Join(path, entry.Name())
		info, err := os.Lstat(candidate)
		if err != nil {
			return err
		}
		if err := verifyLinuxWALObject(candidate, info, false); err != nil {
			return err
		}
	}
	return nil
}

// verifyWALFileReleased 只确认指定WAL段不再持有etcd风格的独占锁。
func verifyWALFileReleased(path string) error {
	if err := rejectReparsePath(path); err != nil {
		return err
	}
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	return verifyLinuxWALObject(path, info, false)
}

func verifyLinuxWALObject(path string, info os.FileInfo, allowDirectory bool) (err error) {
	if isReparse(info) {
		return fmt.Errorf("WAL路径包含符号链接: %s", path)
	}
	isDirectory := info.IsDir()
	if isDirectory && !allowDirectory {
		return fmt.Errorf("WAL目录包含嵌套目录: %s", path)
	}
	if !isDirectory && !info.Mode().IsRegular() {
		return fmt.Errorf("WAL路径包含不安全对象: %s", path)
	}
	file, err := openLinuxWALPath(path, isDirectory)
	if err != nil {
		return err
	}
	defer func() {
		err = errors.Join(err, closeLinuxWALPath(file, path))
	}()
	if err := checkLinuxWALIdentity(file, info, path); err != nil {
		return err
	}
	if isDirectory {
		return nil
	}
	return probeLinuxWALLocks(file, path)
}

func openLinuxWALPath(path string, directory bool) (*os.File, error) {
	flags := unix.O_CLOEXEC | unix.O_NOFOLLOW | unix.O_NONBLOCK
	if directory {
		flags |= unix.O_RDONLY | unix.O_DIRECTORY
	} else {
		// OFD 写锁需要可写的文件描述符。
		flags |= unix.O_RDWR
	}
	fd, err := unix.Open(path, flags, 0)
	if err != nil {
		return nil, fmt.Errorf("打开WAL确认路径失败 %s: %w", path, err)
	}
	return os.NewFile(uintptr(fd), path), nil
}

func checkLinuxWALIdentity(file *os.File, before os.FileInfo, path string) error {
	after, err := file.Stat()
	if err != nil {
		return fmt.Errorf("检查WAL确认句柄失败 %s: %w", path, err)
	}
	if !os.SameFile(before, after) {
		return fmt.Errorf("WAL确认路径在打开期间发生替换: %s", path)
	}
	return nil
}

func closeLinuxWALPath(file *os.File, path string) error {
	if err := file.Close(); err != nil {
		return fmt.Errorf("关闭WAL确认句柄失败 %s: %w", path, err)
	}
	return nil
}

func probeLinuxWALLocks(file *os.File, path string) error {
	// 两种锁属于不同的锁域。探针独立取得两种锁，直到描述符关闭才释放。
	lock := unix.Flock_t{Type: unix.F_WRLCK, Whence: 0, Start: 0, Len: 0}
	if err := unix.FcntlFlock(file.Fd(), unix.F_OFD_SETLK, &lock); err != nil {
		return linuxWALLockError(err, path, "OFD")
	}
	if err := unix.Flock(int(file.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		return linuxWALLockError(err, path, "flock")
	}
	return nil
}

func linuxWALLockError(err error, path, kind string) error {
	if errors.Is(err, unix.EAGAIN) || errors.Is(err, unix.EACCES) {
		return fmt.Errorf("%w: %s (%s)", errLinuxWALLockHeld, path, kind)
	}
	if errors.Is(err, unix.EINVAL) || errors.Is(err, unix.ENOSYS) || errors.Is(err, unix.EOPNOTSUPP) {
		err = errors.Join(ErrNativeHandleUnsupported, err)
	}
	return fmt.Errorf("探测 WAL %s 锁失败 %s: %w", kind, path, err)
}
