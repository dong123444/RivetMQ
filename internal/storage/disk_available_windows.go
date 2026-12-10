//go:build windows

package storage

import (
	"errors"

	"golang.org/x/sys/windows"
)

var errDiskAvailableUnsupported = errors.New("Windows磁盘可用空间采集失败")

// ValidateDataFilesystem 保留 Windows 各原生存储入口的现有卷校验。
func ValidateDataFilesystem(string) error { return nil }

func diskAvailable(path string) (uint64, error) {
	if path == "" {
		return 0, errDiskAvailableUnsupported
	}
	name, err := windows.UTF16PtrFromString(path)
	if err != nil {
		return 0, errDiskAvailableUnsupported
	}
	var availableToCaller uint64
	if err = windows.GetDiskFreeSpaceEx(name, &availableToCaller, nil, nil); err != nil {
		return 0, errDiskAvailableUnsupported
	}
	return availableToCaller, nil
}
