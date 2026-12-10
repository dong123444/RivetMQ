//go:build linux

package storage

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"go.etcd.io/etcd/server/v3/storage/wal"
	"go.etcd.io/raft/v3/raftpb"
	"golang.org/x/sys/unix"
)

func TestLinuxWALClosedProbeRejectsHeldEtcdLockAndAcceptsAfterClose(t *testing.T) {
	directory, err := OpenDirectory(t.TempDir(), validIdentity())
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := directory.Close(); err != nil {
			t.Error(err)
		}
	}()

	store, _, err := OpenWAL(directory, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := store.Close(); err != nil {
			t.Error(err)
		}
	}()
	if err := verifyWALClosed(directory.WALDir()); err == nil || errors.Is(err, ErrNativeHandleUnsupported) {
		t.Fatalf("活跃etcd WAL锁未被Linux探测拒绝: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	if err := verifyWALClosed(directory.WALDir()); err != nil {
		t.Fatalf("etcd WAL真实关闭后仍无法确认: %v", err)
	}
}

func TestLinuxWALClosedProbeRejectsUnsafeDirectoryObject(t *testing.T) {
	walDir := filepath.Join(t.TempDir(), "wal")
	if err := os.Mkdir(walDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("missing-target", filepath.Join(walDir, "unsafe")); err != nil {
		t.Fatal(err)
	}

	err := verifyWALClosed(walDir)
	if err == nil || errors.Is(err, ErrNativeHandleUnsupported) {
		t.Fatalf("Linux关闭探测未拒绝不安全目录对象: %v", err)
	}
}

func TestLinuxWALClosedProbeRejectsFlockHeldFile(t *testing.T) {
	walDir := filepath.Join(t.TempDir(), "wal")
	if err := os.Mkdir(walDir, 0o700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(walDir, "0000000000000000-0000000000000000.wal")
	held, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if err := unix.Flock(int(held.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		_ = held.Close()
		t.Fatal(err)
	}
	defer func() {
		_ = unix.Flock(int(held.Fd()), unix.LOCK_UN)
		_ = held.Close()
	}()

	if err := verifyWALClosed(walDir); err == nil || errors.Is(err, ErrNativeHandleUnsupported) {
		t.Fatalf("flock持有的WAL文件未被Linux探测拒绝: %v", err)
	}
}

func TestLinuxWALFileReleasedTracksEtcdReleaseLockTo(t *testing.T) {
	oldSegmentSize := wal.SegmentSizeBytes
	wal.SegmentSizeBytes = 64 * 1024
	t.Cleanup(func() { wal.SegmentSizeBytes = oldSegmentSize })

	directory, err := OpenDirectory(t.TempDir(), validIdentity())
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := directory.Close(); err != nil {
			t.Error(err)
		}
	}()
	store, _, err := OpenWAL(directory, nil)
	if err != nil {
		t.Fatal(err)
	}
	log := store.(*logStore)
	defer func() {
		if err := log.Close(); err != nil {
			t.Error(err)
		}
	}()

	for index := uint64(1); index <= 8; index++ {
		entry := raftpb.Entry{Index: index, Term: 1, Data: bytes.Repeat([]byte("linux wal rotation "), 2048)}
		if err := log.Persist(raftpb.HardState{Term: 1, Vote: 1, Commit: index}, []raftpb.Entry{entry}); err != nil {
			t.Fatal(err)
		}
	}
	names, err := walNames(directory.WALDir())
	if err != nil {
		t.Fatal(err)
	}
	if len(names) < 2 {
		t.Fatalf("测试未产生可释放的WAL旧段: %v", names)
	}
	oldSegment := filepath.Join(directory.WALDir(), names[0])
	if err := verifyWALFileReleased(oldSegment); err == nil || errors.Is(err, ErrNativeHandleUnsupported) {
		t.Fatalf("etcd仍持有旧段锁时未被Linux探测拒绝: %v", err)
	}

	writer, ok := log.writer.(*wal.WAL)
	if !ok {
		t.Fatalf("WAL writer类型异常: %T", log.writer)
	}
	if err := writer.ReleaseLockTo(^uint64(0)); err != nil {
		t.Fatal(err)
	}
	if err := verifyWALFileReleased(oldSegment); err != nil {
		t.Fatalf("ReleaseLockTo后旧段锁仍未确认释放: %v", err)
	}
}
