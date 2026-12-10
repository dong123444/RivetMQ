//go:build !windows && !linux

package storage

import "errors"

var errDiskAvailableUnsupported = errors.New("当前平台不支持磁盘可用空间采集")

// ValidateDataFilesystem 保留此平台各原生存储入口的资格判定。
func ValidateDataFilesystem(string) error { return nil }

func diskAvailable(path string) (uint64, error) { return 0, errDiskAvailableUnsupported }
