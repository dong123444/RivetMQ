//go:build !windows && !linux

package metastore

import (
	"errors"
	"os"
)

// validateNativeRoot 在首版未支持的平台拒绝打开Meta目录。
func validateNativeRoot(root string) error {
	return &Fault{Code: FaultUnsupported, Cause: errors.New("当前平台不支持MetaRaft原生目录锁")}
}

// rejectNativePath 在当前平台拒绝MetaRaft文件系统路径操作。
func rejectNativePath(root string) error {
	return validateNativeRoot(root)
}

// verifyNativeClosed 在当前平台拒绝未经支持的原生句柄验证。
func verifyNativeClosed(path string) error {
	return validateNativeRoot(path)
}

func isReparsePoint(info os.FileInfo) bool {
	return info == nil || info.Mode()&os.ModeSymlink != 0
}
