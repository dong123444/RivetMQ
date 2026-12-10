//go:build !windows && !linux

package storage

import (
	"errors"
	"os"
)

// ErrNativeHandleUnsupported 表示当前平台缺少经证明的原生句柄验证机制。
var ErrNativeHandleUnsupported = errors.New("当前平台不支持原生句柄验证")

// isReparsePlatform 非 Windows 平台无重解析点属性；符号链接由公共 isReparse 覆盖。
func isReparsePlatform(info os.FileInfo) bool { return false }

// verifyWALClosed 在未经支持的平台显式拒绝，不用弱探针放行。
func verifyWALClosed(path string) error { return ErrNativeHandleUnsupported }

// verifyWALFileReleased 在未经支持的平台显式拒绝，不用弱探针放行。
func verifyWALFileReleased(path string) error { return ErrNativeHandleUnsupported }
