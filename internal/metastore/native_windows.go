//go:build windows

package metastore

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"unicode/utf16"
)

// validateNativeRoot 限定首版使用普通Windows盘符绝对路径。
func validateNativeRoot(root string) error {
	return rejectNativePath(root)
}

// rejectNativePath 拒绝UNC、设备路径、过长路径和路径组件reparse point。
func rejectNativePath(path string) error {
	if !filepath.IsAbs(path) {
		return errors.New("MetaRaft根目录必须是绝对路径")
	}
	clean := filepath.Clean(path)
	volume := filepath.VolumeName(clean)
	if len(volume) != 2 || volume[1] != ':' || strings.HasPrefix(clean, `\\`) || strings.HasPrefix(clean, `\??\`) || strings.HasPrefix(clean, `\.\`) {
		return &Fault{Code: FaultUnsupported, Cause: errors.New("MetaRaft仅支持普通Windows盘符路径")}
	}
	if len(utf16.Encode([]rune(clean))) >= 260 {
		return &Fault{Code: FaultResource, Cause: errors.New("MetaRaft最终路径达到Windows路径长度上限")}
	}
	current := volume + string(filepath.Separator)
	rest := strings.TrimLeft(strings.TrimPrefix(clean, volume), `\/`)
	for _, part := range strings.FieldsFunc(rest, func(r rune) bool { return r == '/' || r == '\\' }) {
		current = filepath.Join(current, part)
		info, err := os.Lstat(current)
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return &Fault{Code: FaultIO, Cause: err}
		}
		if isReparsePoint(info) {
			return errors.New("MetaRaft路径组件包含reparse point")
		}
	}
	return nil
}

// verifyNativeClosed 以禁止共享的句柄验证文件或目录没有残留打开句柄。
func verifyNativeClosed(path string) error {
	info, err := os.Lstat(path)
	if err != nil || isReparsePoint(info) {
		return errors.Join(err, errors.New("MetaRaft关闭验证路径无效"))
	}
	name, err := syscall.UTF16PtrFromString(path)
	if err != nil {
		return err
	}
	flags := uint32(syscall.FILE_ATTRIBUTE_NORMAL)
	if info.IsDir() {
		flags = syscall.FILE_FLAG_BACKUP_SEMANTICS
	}
	handle, err := syscall.CreateFile(name, syscall.GENERIC_READ, 0, nil, syscall.OPEN_EXISTING, flags, 0)
	if err != nil {
		return fmt.Errorf("MetaRaft本机句柄尚未确认关闭: %w", err)
	}
	if err := syscall.CloseHandle(handle); err != nil {
		return fmt.Errorf("关闭MetaRaft验证句柄失败: %w", err)
	}
	return nil
}

func isReparsePoint(info os.FileInfo) bool {
	if info == nil || info.Mode()&os.ModeSymlink != 0 {
		return true
	}
	if data, ok := info.Sys().(*syscall.Win32FileAttributeData); ok {
		return data.FileAttributes&0x400 != 0
	}
	return false
}
