//go:build windows

package storage

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"syscall"
	"unsafe"
)

type publishProbeStage string

const (
	probeCreated    publishProbeStage = "created"
	probeWritten    publishProbeStage = "written"
	probeFileSynced publishProbeStage = "file-synced"
	probeClosed     publishProbeStage = "closed"
	probeRenamed    publishProbeStage = "renamed"
	probeDirSynced  publishProbeStage = "directory-synced"
	probeVerified   publishProbeStage = "verified"
	probeSource                       = "probe-source.tmp"
	probeTarget                       = "probe-final.bin"
)

var publishProbePayload = bytes.Repeat([]byte("RivetMQ publication probe\n"), 1311)[:32768]
var publishProbeChecksum = sha256.Sum256(publishProbePayload)

type publishProbeFile interface {
	Write([]byte) (int, error)
	Sync() error
	Close() error
}
type publishProbeOps struct {
	create  func(string) (publishProbeFile, error)
	move    func(string, string) error
	syncDir func(string) error
	verify  func(string, int64, [32]byte) error
}
type publishProbeReport struct {
	LastCompleted   publishProbeStage `json:"last_completed"`
	RenameAttempted bool              `json:"rename_attempted"`
	WriterClosed    bool              `json:"writer_closed"`
	TargetVerified  bool              `json:"target_verified"`
}

// runPublishProbe 只观察测试文件发布，不提供回收资格。
func runPublishProbe(dir string, ops publishProbeOps, hook func(publishProbeStage) error) (report publishProbeReport, err error) {
	if !filepath.IsAbs(dir) {
		return report, errors.New("探针目录必须是绝对路径")
	}
	if err = rejectReparsePath(dir); err != nil {
		return report, err
	}
	info, statErr := os.Stat(dir)
	if statErr != nil {
		return report, statErr
	}
	if !info.IsDir() {
		return report, errors.New("探针路径不是目录")
	}
	if ops.create == nil || ops.move == nil || ops.syncDir == nil || ops.verify == nil {
		return report, errors.New("探针操作不完整")
	}
	source, target := filepath.Join(dir, probeSource), filepath.Join(dir, probeTarget)
	writer, createErr := ops.create(source)
	if createErr != nil {
		return report, createErr
	}
	if writer == nil {
		return report, errors.New("探针创建返回空句柄")
	}
	closeAttempted := false
	defer func() {
		if !closeAttempted {
			closeAttempted = true
			closeErr := writer.Close()
			report.WriterClosed = closeErr == nil
			err = errors.Join(err, closeErr)
		}
	}()
	completed := func(stage publishProbeStage) error {
		report.LastCompleted = stage
		if hook != nil {
			return hook(stage)
		}
		return nil
	}
	if err = completed(probeCreated); err != nil {
		return report, err
	}
	n, writeErr := writer.Write(publishProbePayload)
	if writeErr != nil {
		return report, writeErr
	}
	if n != len(publishProbePayload) {
		return report, io.ErrShortWrite
	}
	if err = completed(probeWritten); err != nil {
		return report, err
	}
	if err = writer.Sync(); err != nil {
		return report, err
	}
	if err = completed(probeFileSynced); err != nil {
		return report, err
	}
	closeAttempted = true
	if err = writer.Close(); err != nil {
		return report, err
	}
	report.WriterClosed = true
	if err = completed(probeClosed); err != nil {
		return report, err
	}
	report.RenameAttempted = true
	if err = ops.move(source, target); err != nil {
		return report, err
	}
	if err = completed(probeRenamed); err != nil {
		return report, err
	}
	if err = ops.syncDir(dir); err != nil {
		return report, err
	}
	if err = completed(probeDirSynced); err != nil {
		return report, err
	}
	if err = ops.verify(target, int64(len(publishProbePayload)), publishProbeChecksum); err != nil {
		return report, err
	}
	report.TargetVerified = true
	if err = completed(probeVerified); err != nil {
		return report, err
	}
	return report, nil
}

// verifyPublishProbeFile 限制读入量，且保留读取与关闭错误。
func verifyPublishProbeFile(path string, size int64, checksum [32]byte) (err error) {
	if size < 0 || size > 1024*1024 {
		return errors.New("探针校验大小越界")
	}
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, file.Close()) }()
	hash := sha256.New()
	n, err := io.Copy(hash, io.LimitReader(file, size+1))
	if err != nil {
		return err
	}
	if n != size || !bytes.Equal(hash.Sum(nil), checksum[:]) {
		return fmt.Errorf("探针文件大小或校验和不匹配：size=%d", n)
	}
	return nil
}

type publishProbeEnvironment struct {
	GoVersion    string `json:"go_version"`
	GOOS         string `json:"goos"`
	GOARCH       string `json:"goarch"`
	VolumeRoot   string `json:"volume_root"`
	FileSystem   string `json:"file_system"`
	VolumeSerial uint32 `json:"volume_serial"`
}

var publishProbeKernel = syscall.NewLazyDLL("kernel32.dll")
var publishProbeMove = publishProbeKernel.NewProc("MoveFileExW")
var publishProbeVolumePath = publishProbeKernel.NewProc("GetVolumePathNameW")
var publishProbeVolumeInfo = publishProbeKernel.NewProc("GetVolumeInformationW")

func publishProbeBoolError(result uintptr, callErr error) error {
	if result != 0 {
		return nil
	}
	if callErr == nil || errors.Is(callErr, syscall.Errno(0)) {
		return syscall.EINVAL
	}
	return callErr
}

func nativePublishProbeOps() publishProbeOps {
	return publishProbeOps{
		create: func(path string) (publishProbeFile, error) {
			return os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
		},
		move: func(from, to string) error {
			if err := publishProbeMove.Find(); err != nil {
				return err
			}
			source, err := syscall.UTF16PtrFromString(from)
			if err != nil {
				return err
			}
			target, err := syscall.UTF16PtrFromString(to)
			if err != nil {
				return err
			}
			result, _, callErr := publishProbeMove.Call(uintptr(unsafe.Pointer(source)), uintptr(unsafe.Pointer(target)), uintptr(0x8))
			runtime.KeepAlive(source)
			runtime.KeepAlive(target)
			return publishProbeBoolError(result, callErr)
		},
		syncDir: func(path string) error {
			name, err := syscall.UTF16PtrFromString(path)
			if err != nil {
				return err
			}
			handle, err := syscall.CreateFile(name, syscall.GENERIC_READ|syscall.GENERIC_WRITE,
				syscall.FILE_SHARE_READ|syscall.FILE_SHARE_WRITE|syscall.FILE_SHARE_DELETE,
				nil, syscall.OPEN_EXISTING, syscall.FILE_FLAG_BACKUP_SEMANTICS, 0)
			if err != nil {
				return err
			}
			syncErr := syscall.FlushFileBuffers(handle)
			return errors.Join(syncErr, syscall.CloseHandle(handle))
		},
		verify: verifyPublishProbeFile,
	}
}

func exclusivePublishProbeOpen(path string) error {
	name, err := syscall.UTF16PtrFromString(path)
	if err != nil {
		return err
	}
	handle, err := syscall.CreateFile(name, syscall.GENERIC_READ|syscall.GENERIC_WRITE, 0,
		nil, syscall.OPEN_EXISTING, 0, 0)
	if err != nil {
		return err
	}
	return syscall.CloseHandle(handle)
}

func nativePublishProbeEnvironment(dir string) (publishProbeEnvironment, error) {
	environment := publishProbeEnvironment{GoVersion: runtime.Version(), GOOS: runtime.GOOS, GOARCH: runtime.GOARCH}
	name, err := syscall.UTF16PtrFromString(dir)
	if err != nil {
		return environment, err
	}
	if err = publishProbeVolumePath.Find(); err != nil {
		return environment, err
	}
	root := make([]uint16, 32768)
	result, _, callErr := publishProbeVolumePath.Call(uintptr(unsafe.Pointer(name)), uintptr(unsafe.Pointer(&root[0])), uintptr(len(root)))
	runtime.KeepAlive(name)
	runtime.KeepAlive(root)
	if err = publishProbeBoolError(result, callErr); err != nil {
		return environment, err
	}
	environment.VolumeRoot = syscall.UTF16ToString(root)
	if err = publishProbeVolumeInfo.Find(); err != nil {
		return environment, err
	}
	fileSystem := make([]uint16, 261)
	var serial, componentLength, flags uint32
	result, _, callErr = publishProbeVolumeInfo.Call(uintptr(unsafe.Pointer(&root[0])), 0, 0,
		uintptr(unsafe.Pointer(&serial)), uintptr(unsafe.Pointer(&componentLength)), uintptr(unsafe.Pointer(&flags)),
		uintptr(unsafe.Pointer(&fileSystem[0])), uintptr(len(fileSystem)))
	runtime.KeepAlive(root)
	runtime.KeepAlive(fileSystem)
	runtime.KeepAlive(&serial)
	runtime.KeepAlive(&componentLength)
	runtime.KeepAlive(&flags)
	if err = publishProbeBoolError(result, callErr); err != nil {
		return environment, err
	}
	environment.FileSystem = syscall.UTF16ToString(fileSystem)
	environment.VolumeSerial = serial
	return environment, nil
}
