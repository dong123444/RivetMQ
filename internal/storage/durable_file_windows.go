//go:build windows && amd64

package storage

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"unsafe"
)

const (
	durableShareRead        = 1
	durableShareWrite       = 2
	durableGenericRead      = 0x80000000
	durableGenericWrite     = 0x40000000
	durableOpenExisting     = 3
	durableBackupSemantics  = 0x02000000
	durableOpenReparsePoint = 0x00200000
	durableMoveWriteThrough = 0x00000008
	durableDriveFixed       = 3
)

var durableKernel = syscall.NewLazyDLL("kernel32.dll")
var durableCreateFile = durableKernel.NewProc("CreateFileW")
var durableMoveFile = durableKernel.NewProc("MoveFileExW")
var durableVolumePath = durableKernel.NewProc("GetVolumePathNameW")
var durableDriveType = durableKernel.NewProc("GetDriveTypeW")
var durableVolumeInfo = durableKernel.NewProc("GetVolumeInformationW")

func durableSafeLstat(path string) (os.FileInfo, error) {
	if e := rejectReparsePath(path); e != nil {
		return nil, e
	}
	return os.Lstat(path)
}
func durableWinResult(ok uintptr, e error) error {
	if ok != 0 {
		return nil
	}
	if e == nil || e == syscall.Errno(0) {
		return syscall.EINVAL
	}
	return e
}
func durableCreate(path string, access, flags uint32) (*os.File, error) {
	p, e := syscall.UTF16PtrFromString(path)
	if e != nil {
		return nil, e
	}
	h, _, callErr := durableCreateFile.Call(uintptr(unsafe.Pointer(p)), uintptr(access),
		uintptr(durableShareRead|durableShareWrite), 0, uintptr(durableOpenExisting),
		uintptr(flags|durableOpenReparsePoint), 0)
	runtime.KeepAlive(p)
	if h == uintptr(syscall.InvalidHandle) {
		return nil, durableWinResult(0, callErr)
	}
	f := os.NewFile(h, path)
	if f == nil {
		return nil, errors.Join(syscall.EINVAL, syscall.CloseHandle(syscall.Handle(h)))
	}
	return f, nil
}
func durableVolumeFor(path string) (durableVolume, error) {
	p, e := syscall.UTF16PtrFromString(path)
	if e != nil {
		return durableVolume{}, e
	}
	root := make([]uint16, 32768)
	ok, _, callErr := durableVolumePath.Call(uintptr(unsafe.Pointer(p)), uintptr(unsafe.Pointer(&root[0])), uintptr(len(root)))
	runtime.KeepAlive(p)
	runtime.KeepAlive(root)
	if e = durableWinResult(ok, callErr); e != nil {
		return durableVolume{}, e
	}
	rootName := syscall.UTF16ToString(root)
	rp, e := syscall.UTF16PtrFromString(rootName)
	if e != nil {
		return durableVolume{}, e
	}
	drive, _, _ := durableDriveType.Call(uintptr(unsafe.Pointer(rp)))
	fs := make([]uint16, 261)
	var serial, component, flags uint32
	ok, _, callErr = durableVolumeInfo.Call(uintptr(unsafe.Pointer(rp)), 0, 0, uintptr(unsafe.Pointer(&serial)),
		uintptr(unsafe.Pointer(&component)), uintptr(unsafe.Pointer(&flags)), uintptr(unsafe.Pointer(&fs[0])), uintptr(len(fs)))
	runtime.KeepAlive(rp)
	runtime.KeepAlive(fs)
	runtime.KeepAlive(&serial)
	runtime.KeepAlive(&component)
	runtime.KeepAlive(&flags)
	if e = durableWinResult(ok, callErr); e != nil {
		return durableVolume{}, e
	}
	return durableVolume{Root: rootName, FileSystem: syscall.UTF16ToString(fs), DriveType: uint32(drive)}, nil
}
func durableMove(source, target string) error {
	s, e := syscall.UTF16PtrFromString(source)
	if e != nil {
		return e
	}
	d, e := syscall.UTF16PtrFromString(target)
	if e != nil {
		return e
	}
	ok, _, callErr := durableMoveFile.Call(uintptr(unsafe.Pointer(s)), uintptr(unsafe.Pointer(d)), durableMoveWriteThrough)
	runtime.KeepAlive(s)
	runtime.KeepAlive(d)
	return durableWinResult(ok, callErr)
}
func durableFindProcs(find func(*syscall.LazyProc) error, procs ...*syscall.LazyProc) error {
	for _, proc := range procs {
		if err := find(proc); err != nil {
			return err
		}
	}
	return nil
}
func nativeDurableFileOps() (durableFileOps, error) {
	return nativeDurableFileOpsWithFind((*syscall.LazyProc).Find)
}
func nativeDurableFileOpsWithFind(find func(*syscall.LazyProc) error) (durableFileOps, error) {
	if err := durableFindProcs(find, durableCreateFile, durableMoveFile, durableVolumePath, durableDriveType, durableVolumeInfo); err != nil {
		return durableFileOps{}, errors.Join(ErrDurableFileUnsupported, err)
	}
	return durableFileOps{
		lstat: durableSafeLstat, sameFile: os.SameFile, volume: durableVolumeFor,
		openDir: func(path string) (durableDirectory, error) {
			return durableCreate(path, durableGenericRead|durableGenericWrite, durableBackupSemantics)
		},
		openSource: func(path string) (durableFile, error) {
			return durableCreate(path, durableGenericRead|durableGenericWrite, 0)
		},
		move:       durableMove,
		openTarget: func(path string) (durableFile, error) { return durableCreate(path, durableGenericRead, 0) },
	}, nil
}

func durableVolumeSupported(parent string, vol durableVolume) bool {
	return vol.DriveType == durableDriveFixed && strings.EqualFold(vol.FileSystem, "NTFS") && vol.Root != "" && strings.EqualFold(filepath.VolumeName(vol.Root), filepath.VolumeName(parent))
}
