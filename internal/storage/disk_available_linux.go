//go:build linux

package storage

import (
	"errors"
	"fmt"
	"math"
	"path/filepath"

	"golang.org/x/sys/unix"
)

var errDiskAvailableUnsupported = errors.New("Linux磁盘可用空间采集失败")

// ValidateDataFilesystem 校验目标或其最近的现有祖先所在的本地文件系统。
func ValidateDataFilesystem(path string) error {
	if !filepath.IsAbs(path) {
		return errors.New("数据目录必须为绝对路径")
	}
	for {
		var stat unix.Statfs_t
		err := unix.Statfs(path, &stat)
		if err == nil {
			// ext 家族共用此 magic。节点数据目录要求使用 ext4。
			if stat.Type != unix.EXT4_SUPER_MAGIC {
				return fmt.Errorf("Linux 数据目录需要本地 ext 文件系统，实际类型为 0x%x", stat.Type)
			}
			return nil
		}
		parent := filepath.Dir(path)
		if !errors.Is(err, unix.ENOENT) || parent == path {
			return fmt.Errorf("检查 Linux 数据目录文件系统: %w", err)
		}
		path = parent
	}
}

func diskAvailable(path string) (uint64, error) {
	if path == "" {
		return 0, errDiskAvailableUnsupported
	}
	var stat unix.Statfs_t
	if err := unix.Statfs(path, &stat); err != nil || stat.Bsize <= 0 {
		return 0, errDiskAvailableUnsupported
	}
	blockSize := uint64(stat.Bsize)
	if stat.Bavail != 0 && blockSize > math.MaxUint64/stat.Bavail {
		return 0, errDiskAvailableUnsupported
	}
	return stat.Bavail * blockSize, nil
}
