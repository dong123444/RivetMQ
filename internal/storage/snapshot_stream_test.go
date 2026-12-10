package storage

import (
	"bytes"
	"context"
	"errors"
	"os"
	"reflect"
	"sync/atomic"
	"testing"
	"time"
)

func TestSnapshotStreamRepositoryExposesBoundedExportContract(t *testing.T) {
	if _, ok := reflect.TypeOf((*SnapshotRepository)(nil)).MethodByName("OpenExport"); !ok {
		t.Fatal("SnapshotRepository缺少OpenExport，无法按manifest文件ID读取真实generation")
	}
}

func TestSnapshotExportReadsVerifiedManifestFilesByID(t *testing.T) {
	_, repo := snapshotRepositoryOpenTest(t, "C:")
	f, _, manifest, candidate := snapshotRepositoryCandidateTest(t, repo)
	defer func() { _ = f.s.Close(); _ = f.body.Close() }()
	if _, err := repo.Publish(context.Background(), manifest, candidate, f.body.dir); err != nil {
		t.Fatal(err)
	}
	export, err := repo.OpenExport(context.Background(), manifest)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := export.Close(context.Background()); err != nil {
			t.Error(err)
		}
	}()
	stateID := SnapshotFileID{Kind: SnapshotFileState, ID: manifest.Generation}
	got := make([]byte, manifest.State.Size)
	if n, err := export.ReadAt(context.Background(), stateID, got, 0); err != nil || uint64(n) != manifest.State.Size {
		t.Fatalf("state流读取失败: n=%d err=%v", n, err)
	}
	want, err := os.ReadFile(repo.StatePath(manifest.Generation))
	if err != nil || !bytes.Equal(got, want) {
		t.Fatalf("export内容与已发布state不同: %v", err)
	}
	if _, err = export.ReadAt(context.Background(), SnapshotFileID{Kind: SnapshotFileBody}, make([]byte, 1), 0); err == nil {
		t.Fatal("不属于manifest的文件ID被读取")
	}
	if _, err = export.ReadAt(context.Background(), stateID, make([]byte, (1<<20)+1), 0); err == nil {
		t.Fatal("超过1MiB的caller buffer被读取")
	}
}

func TestSnapshotExportReadAndCloseAreSerialized(t *testing.T) {
	_, repo := snapshotRepositoryOpenTest(t, "C:")
	f, _, manifest, candidate := snapshotRepositoryCandidateTest(t, repo)
	defer func() { _ = f.s.Close(); _ = f.body.Close() }()
	if _, err := repo.Publish(context.Background(), manifest, candidate, f.body.dir); err != nil {
		t.Fatal(err)
	}
	export, err := repo.OpenExport(context.Background(), manifest)
	if err != nil {
		t.Fatal(err)
	}
	if err := export.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := export.ReadAt(context.Background(), SnapshotFileID{Kind: SnapshotFileState, ID: manifest.Generation}, make([]byte, 1), 0); err == nil {
		t.Fatal("Close之后仍接受了文件读取")
	}
}

func TestSnapshotExportCloseTimeoutRetainsLeaseUntilRealReadExit(t *testing.T) {
	_, repo := snapshotRepositoryOpenTest(t, "C:")
	f, _, manifest, candidate := snapshotRepositoryCandidateTest(t, repo)
	defer func() { _ = f.s.Close(); _ = f.body.Close() }()
	if _, err := repo.Publish(context.Background(), manifest, candidate, f.body.dir); err != nil {
		t.Fatal(err)
	}
	export, err := repo.OpenExport(context.Background(), manifest)
	if err != nil {
		t.Fatal(err)
	}
	entered, unblock := make(chan struct{}), make(chan struct{})
	repo.closeFile = func(file *os.File) error { close(entered); <-unblock; return file.Close() }
	readDone := make(chan error, 1)
	go func() {
		_, readErr := export.ReadAt(context.Background(), SnapshotFileID{Kind: SnapshotFileState, ID: manifest.Generation}, make([]byte, 1), 0)
		readDone <- readErr
	}()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("真实文件Close未进入阻塞接缝")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	if err := export.Close(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Close未及时返回deadline: %v", err)
	}
	repo.directory.mu.Lock()
	active := repo.directory.operations
	repo.directory.mu.Unlock()
	if active == 0 {
		t.Fatal("实际Read/Close未退出前提前释放DirectoryOperation")
	}
	close(unblock)
	if err := <-readDone; err != nil {
		t.Fatal(err)
	}
	if err := export.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	repo.directory.mu.Lock()
	active = repo.directory.operations
	repo.directory.mu.Unlock()
	if active != 0 {
		t.Fatalf("真实Close结束后仍遗留目录操作: %d", active)
	}
}

func TestSnapshotExportAllowsOnlyOneRealFileHandleAtATime(t *testing.T) {
	_, repo := snapshotRepositoryOpenTest(t, "C:")
	f, _, manifest, candidate := snapshotRepositoryCandidateTest(t, repo)
	defer func() { _ = f.s.Close(); _ = f.body.Close() }()
	if _, err := repo.Publish(context.Background(), manifest, candidate, f.body.dir); err != nil {
		t.Fatal(err)
	}
	export, err := repo.OpenExport(context.Background(), manifest)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := export.Close(context.Background()); err != nil {
			t.Error(err)
		}
	}()
	entered, unblock := make(chan struct{}, 2), make(chan struct{})
	var opens atomic.Int32
	repo.closeFile = func(file *os.File) error { opens.Add(1); entered <- struct{}{}; <-unblock; return file.Close() }
	id := SnapshotFileID{Kind: SnapshotFileState, ID: manifest.Generation}
	read := func() { _, _ = export.ReadAt(context.Background(), id, make([]byte, 1), 0) }
	go read()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("第一条真实读取未进入文件句柄")
	}
	secondDone := make(chan struct{})
	go func() { read(); close(secondDone) }()
	time.Sleep(20 * time.Millisecond)
	if opens.Load() != 1 {
		t.Fatalf("出现并行的第二个真实文件句柄: %d", opens.Load())
	}
	close(unblock)
	select {
	case <-secondDone:
	case <-time.After(2 * time.Second):
		t.Fatal("第二次串行读取未完成")
	}
	if got := opens.Load(); got != 2 {
		t.Fatalf("两条串行读取都应完成，hook调用=%d", got)
	}
}

func TestSnapshotExportUnknownCloseRemainsUnknownAndFrozen(t *testing.T) {
	_, repo := snapshotRepositoryOpenTest(t, "C:")
	// Freeze语义刻意禁止正式Close；测试清理只负责释放Windows锁句柄。
	t.Cleanup(func() {
		repo.directory.mu.Lock()
		if repo.directory.lock != nil {
			_ = repo.directory.lock.Close()
		}
		repo.directory.operations, repo.directory.poisonErr, repo.directory.closed = 0, nil, true
		repo.directory.mu.Unlock()
	})
	f, _, manifest, candidate := snapshotRepositoryCandidateTest(t, repo)
	defer func() { _ = f.s.Close(); _ = f.body.Close() }()
	if _, err := repo.Publish(context.Background(), manifest, candidate, f.body.dir); err != nil {
		t.Fatal(err)
	}
	export, err := repo.OpenExport(context.Background(), manifest)
	if err != nil {
		t.Fatal(err)
	}
	closeCause := errors.New("native close state unknown")
	repo.closeFile = func(file *os.File) error { return errors.Join(closeCause, file.Close()) }
	_, readErr := export.ReadAt(context.Background(), SnapshotFileID{Kind: SnapshotFileState, ID: manifest.Generation}, make([]byte, 1), 0)
	if !errors.Is(readErr, ErrSnapshotRepositoryUnknown) {
		t.Fatalf("close未知未冻结export: %v", readErr)
	}
	if closeErr := export.Close(context.Background()); !errors.Is(closeErr, ErrSnapshotRepositoryUnknown) {
		t.Fatalf("首次Close丢失UNKNOWN: %v", closeErr)
	}
	if closeErr := export.Close(context.Background()); !errors.Is(closeErr, ErrSnapshotRepositoryUnknown) {
		t.Fatalf("重复Close丢失UNKNOWN: %v", closeErr)
	}
	if _, err := repo.directory.AcquireOperation(); !errors.Is(err, ErrDurableFileUnknown) {
		t.Fatalf("未知Close没有冻结目录操作: %v", err)
	}
}
