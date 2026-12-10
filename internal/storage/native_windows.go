//go:build windows

package storage

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
)

// isReparsePlatform 检查 Windows 重解析点属性（junction 等）；符号链接由公共 isReparse 覆盖。
func isReparsePlatform(info os.FileInfo) bool {
	if data, ok := info.Sys().(*syscall.Win32FileAttributeData); ok {
		return data.FileAttributes&0x400 != 0
	}
	return false
}

// verifyWALClosed 确认可寻址文件无读写句柄；后台临时文件对象的退出由上游Close等待保证。
func verifyWALClosed(path string) error {
	entries, err := os.ReadDir(path)
	if err != nil {
		return err
	}
	paths := []string{path}
	for _, entry := range entries {
		paths = append(paths, filepath.Join(path, entry.Name()))
	}
	for _, candidate := range paths {
		info, err := os.Lstat(candidate)
		if err != nil || isReparse(info) {
			return errors.Join(err, errors.New("关闭确认路径不安全"))
		}
		name, err := syscall.UTF16PtrFromString(candidate)
		if err != nil {
			return err
		}
		flags := uint32(syscall.FILE_ATTRIBUTE_NORMAL)
		if info.IsDir() {
			flags = syscall.FILE_FLAG_BACKUP_SEMANTICS
		}
		h, err := syscall.CreateFile(name, syscall.GENERIC_READ, 0, nil, syscall.OPEN_EXISTING, flags, 0)
		if err != nil {
			return fmt.Errorf("WAL句柄尚未确认关闭 %s: %w", candidate, err)
		}
		if err = syscall.CloseHandle(h); err != nil {
			return fmt.Errorf("关闭确认句柄失败: %w", err)
		}
	}
	return nil
}

// verifyWALFileReleased 确认已释放的 WAL 段文件不再被独占持有。
func verifyWALFileReleased(path string) error {
	info, err := os.Lstat(path)
	if err != nil || !info.Mode().IsRegular() || isReparse(info) {
		return errors.Join(err, errors.New("释放验证路径无效"))
	}
	name, err := syscall.UTF16PtrFromString(path)
	if err != nil {
		return err
	}
	h, err := syscall.CreateFile(name, syscall.GENERIC_READ, 0, nil, syscall.OPEN_EXISTING, syscall.FILE_ATTRIBUTE_NORMAL, 0)
	if err != nil {
		return err
	}
	return syscall.CloseHandle(h)
}