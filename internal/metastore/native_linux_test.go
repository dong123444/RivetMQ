//go:build linux

package metastore

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"

	bolt "go.etcd.io/bbolt"
	"go.etcd.io/etcd/client/pkg/v3/fileutil"
	"golang.org/x/sys/unix"
)

func TestLinuxNativeRootAcceptsLocalExt4(t *testing.T) {
	root := t.TempDir()
	if err := validateNativeRoot(root); err != nil {
		t.Fatalf("本地Linux临时目录应可作为Meta根目录: %v", err)
	}
}

func TestLinuxNativeRootRejectsSymlinkComponents(t *testing.T) {
	parent := t.TempDir()
	target := filepath.Join(parent, "target")
	if err := os.Mkdir(target, 0o700); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(parent, "link")
	if err := os.Symlink(target, link); err != nil {
		t.Fatal(err)
	}

	if err := validateNativeRoot(filepath.Join(link, "meta")); err == nil {
		t.Fatal("包含符号链接组件的Meta根目录未被拒绝")
	}
}

func TestLinuxNativeRootRejectsUnsupportedFilesystem(t *testing.T) {
	for _, root := range []string{"/proc", "/sys"} {
		if _, err := os.Stat(root); err != nil {
			t.Skipf("测试环境没有%s: %v", root, err)
		}
		if err := validateNativeRoot(root); err == nil {
			t.Fatalf("不受支持的文件系统路径%s未被拒绝", root)
		}
	}
}

func TestLinuxVerifyNativeClosedAllowsClosedFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "closed")
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	if err := verifyNativeClosed(path); err != nil {
		t.Fatalf("已明确关闭的文件不应被判定为仍持有: %v", err)
	}
}

func TestLinuxVerifyNativeClosedDetectsBboltFlock(t *testing.T) {
	path := filepath.Join(t.TempDir(), "bbolt-lock.db")
	db, err := bolt.Open(path, 0o600, &bolt.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	if err := verifyNativeClosed(path); err == nil {
		t.Fatal("bbolt仍持有flock时，独立验证fd未检测到锁")
	} else if !errors.Is(err, fileutil.ErrLocked) {
		t.Fatalf("bbolt持有时应返回锁冲突，而非其他错误: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if err := verifyNativeClosed(path); err != nil {
		t.Fatalf("bbolt关闭后文件仍被误判为持有: %v", err)
	}
}

func TestLinuxVerifyNativeClosedDetectsEtcdFileutilLock(t *testing.T) {
	path := filepath.Join(t.TempDir(), "etcd-lock.db")
	locked, err := fileutil.TryLockFile(path, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if err := verifyNativeClosed(path); err == nil {
		t.Fatal("etcd fileutil仍持有OFD/flock时，独立验证fd未检测到锁")
	} else if !errors.Is(err, fileutil.ErrLocked) {
		t.Fatalf("etcd fileutil持有时应返回锁冲突，而非其他错误: %v", err)
	}
	if err := locked.Close(); err != nil {
		t.Fatal(err)
	}
	if err := verifyNativeClosed(path); err != nil {
		t.Fatalf("etcd fileutil关闭后文件仍被误判为持有: %v", err)
	}
}

func TestLinuxVerifyNativeClosedDetectsManualOFDLock(t *testing.T) {
	path := filepath.Join(t.TempDir(), "manual-ofd-lock.db")
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	lock := unix.Flock_t{Type: unix.F_WRLCK, Whence: int16(io.SeekStart), Len: 0}
	if err := unix.FcntlFlock(file.Fd(), unix.F_OFD_SETLK, &lock); err != nil {
		_ = file.Close()
		t.Fatalf("目标Linux内核不支持OFD锁: %v", err)
	}
	if err := verifyNativeClosed(path); !errors.Is(err, fileutil.ErrLocked) {
		_ = file.Close()
		t.Fatalf("手工OFD锁持有时应返回锁冲突: %v", err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	if err := verifyNativeClosed(path); err != nil {
		t.Fatalf("手工OFD锁释放后文件仍被误判为持有: %v", err)
	}
}

func TestLinuxVerifyNativeClosedDoesNotTreatUnmanagedFDAsProof(t *testing.T) {
	path := filepath.Join(t.TempDir(), "unmanaged.db")
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()

	// advisory lock只能证明受守卫资源是否仍持有约定锁，不能证明任意未加锁fd已经关闭。
	if err := verifyNativeClosed(path); err != nil {
		t.Fatalf("未加锁fd不应被advisory lock验证误判为仍持有: %v", err)
	}
}
