package storage

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// ObserveDiskAvailable采集给定数据目录所在卷的调用者可用字节，不保留本机路径。
func ObserveDiskAvailable(ctx context.Context, path string, timeout time.Duration) (UsageValue, error) {
	if ctx == nil || path == "" || !filepath.IsAbs(path) || filepath.Clean(path) != path {
		return UsageValue{}, ErrPhysicalUsageArgument
	}
	if timeout <= 0 || timeout > physicalUsageMaxTimeout || len(path) > physicalUsageMaxPathBytes {
		return UsageValue{}, ErrPhysicalUsageLimit
	}
	if err := ctx.Err(); err != nil {
		return UsageValue{}, err
	}
	bounded, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	deadline, _ := bounded.Deadline()
	if err := checkDiskPathNoReparse(bounded, deadline, path); err != nil {
		return UsageValue{}, err
	}
	info, err := os.Lstat(path)
	if err != nil || !info.IsDir() || isReparse(info) {
		return UsageValue{}, ErrPhysicalUsageUnsafe
	}
	if bounded.Err() != nil || time.Now().After(deadline) {
		if err := bounded.Err(); err != nil {
			return UsageValue{}, err
		}
		return UsageValue{}, context.DeadlineExceeded
	}
	bytes, err := diskAvailable(path)
	if err != nil {
		return UsageValue{}, errDiskAvailableUnsupported
	}
	if bounded.Err() != nil || time.Now().After(deadline) {
		if err := bounded.Err(); err != nil {
			return UsageValue{}, err
		}
		return UsageValue{}, context.DeadlineExceeded
	}
	return UsageValue{Bytes: bytes, Known: true}, nil
}

func checkDiskPathNoReparse(ctx context.Context, deadline time.Time, path string) error {
	volume := filepath.VolumeName(path)
	current := volume + string(filepath.Separator)
	rest := filepath.ToSlash(strings.TrimPrefix(path, volume))
	for _, part := range strings.Split(rest, "/") {
		if err := checkDiskDeadline(ctx, deadline); err != nil {
			return err
		}
		if part == "" {
			continue
		}
		current = filepath.Join(current, part)
		if len(current) > physicalUsageMaxPathBytes {
			return ErrPhysicalUsageLimit
		}
		info, err := os.Lstat(current)
		if err == nil && isReparse(info) {
			return ErrPhysicalUsageUnsafe
		}
		if err != nil && !os.IsNotExist(err) {
			return ErrPhysicalUsageUnsafe
		}
		if err := checkDiskDeadline(ctx, deadline); err != nil {
			return err
		}
	}
	return nil
}

func checkDiskDeadline(ctx context.Context, deadline time.Time) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if time.Now().After(deadline) {
		return context.DeadlineExceeded
	}
	return nil
}
