//go:build linux && amd64

package storage

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"golang.org/x/sys/unix"
)

const (
	durableLinuxFixedDrive = 3
	durableLinuxExtMagic   = 0xEF53 // ext2/3/4家族共享magic；不据此声称具体版本。
)

type durableLinuxOpsState struct {
	dir *os.File
}

func durableSafeLstat(path string) (os.FileInfo, error) {
	clean := filepath.Clean(path)
	if !filepath.IsAbs(clean) {
		return os.Lstat(path)
	}
	rest := strings.TrimPrefix(clean, string(filepath.Separator))
	current := string(filepath.Separator)
	for _, part := range strings.Split(rest, string(filepath.Separator)) {
		if part == "" || part == "." {
			continue
		}
		current = filepath.Join(current, part)
		info, err := os.Lstat(current)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return os.Lstat(path)
			}
			return nil, err
		}
		if isReparse(info) {
			return nil, errors.New("耐久文件路径组件包含符号链接")
		}
	}
	return os.Lstat(path)
}

func durableVolumeFor(path string) (durableVolume, error) {
	var stat unix.Statfs_t
	if err := unix.Statfs(path, &stat); err != nil {
		return durableVolume{}, err
	}
	if uint64(stat.Type) != durableLinuxExtMagic {
		return durableVolume{}, fmt.Errorf("耐久文件仅支持ext4文件系统，实际类型为0x%x", uint64(stat.Type))
	}
	return durableVolume{Root: string(filepath.Separator), FileSystem: "ext-family", DriveType: durableLinuxFixedDrive}, nil
}

func durableVolumeSupported(_ string, vol durableVolume) bool {
	return vol.DriveType == durableLinuxFixedDrive && vol.Root != "" && vol.FileSystem == "ext-family"
}

func nativeDurableFileOps() (durableFileOps, error) {
	state := &durableLinuxOpsState{}
	return durableFileOps{
		lstat:    durableSafeLstat,
		sameFile: os.SameFile,
		volume:   durableVolumeFor,
		openDir: func(path string) (durableDirectory, error) {
			file, err := os.OpenFile(path, os.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0)
			if err == nil {
				var stat unix.Statfs_t
				if err = unix.Fstatfs(int(file.Fd()), &stat); err == nil && uint64(stat.Type) != durableLinuxExtMagic {
					err = errors.Join(ErrDurableFileUnsupported, fmt.Errorf("父目录文件系统在打开后改变为0x%x", uint64(stat.Type)))
				}
				if err != nil {
					_ = file.Close()
					return nil, err
				}
				state.dir = file
			}
			return file, err
		},
		openSource: func(path string) (durableFile, error) {
			return os.OpenFile(path, os.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0)
		},
		move: func(source, target string) error {
			if state.dir == nil {
				return errors.New("耐久文件父目录handle未打开")
			}
			return unix.Renameat2(int(state.dir.Fd()), filepath.Base(source), int(state.dir.Fd()), filepath.Base(target), unix.RENAME_NOREPLACE)
		},
		openTarget: func(path string) (durableFile, error) {
			return os.OpenFile(path, os.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0)
		},
	}, nil
}
