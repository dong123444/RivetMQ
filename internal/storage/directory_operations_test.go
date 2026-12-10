package storage

import (
	"errors"
	"sync"
	"testing"
)

func TestDirectoryOperationRetainsGuardUntilClose(t *testing.T) {
	d, err := OpenDirectory(t.TempDir(), validIdentity())
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	o, err := d.AcquireOperation()
	if err != nil {
		t.Fatal(err)
	}
	defer o.Close()
	if err = d.Close(); err == nil {
		t.Fatal("未退出操作仍能释放guard")
	}
	if err = o.Close(); err != nil {
		t.Fatal(err)
	}
	if err = o.Close(); err != nil {
		t.Fatal(err)
	}
	if err = d.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err = d.AcquireOperation(); err == nil {
		t.Fatal("已关闭目录取得操作")
	}
}

func TestDirectoryOperationFrozenCauseAndCopy(t *testing.T) {
	d, err := OpenDirectory(t.TempDir(), validIdentity())
	if err != nil {
		t.Fatal(err)
	}
	// 故障夹具没有实际未退出native句柄；仅关闭自己的测试DB，生产不强解锁。
	defer d.lock.Close()
	// 模拟复制后的owner身份与共享guard，不复制sync.Mutex本身。
	copyDir := Directory{self: d, root: d.root, identity: d.identity, lock: d.lock, runID: d.runID}
	if _, err = copyDir.AcquireOperation(); err == nil {
		t.Fatal("复制目录取得资源")
	}
	o, err := d.AcquireOperation()
	if err != nil {
		t.Fatal(err)
	}
	cause := errors.New("测试Close结果不明")
	if err = o.Freeze(cause); !errors.Is(err, cause) {
		t.Fatalf("丢失cause: %v", err)
	}
	if err = o.Close(); !errors.Is(err, cause) {
		t.Fatalf("冻结操作报告正常: %v", err)
	}
	if err = d.Close(); err == nil {
		t.Fatal("冻结guard被释放")
	}
	if _, err = d.AcquireOperation(); !errors.Is(err, cause) {
		t.Fatalf("poison丢失cause: %v", err)
	}
}

func TestDirectoryOperationConcurrentLeases(t *testing.T) {
	d, err := OpenDirectory(t.TempDir(), validIdentity())
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	guard, err := d.AcquireOperation()
	if err != nil {
		t.Fatal(err)
	}
	defer guard.Close()
	var wg sync.WaitGroup
	results := make(chan error, 32)
	for range 32 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			o, e := d.AcquireOperation()
			if e == nil {
				e = o.Close()
			}
			results <- e
		}()
	}
	wg.Wait()
	close(results)
	for e := range results {
		if e != nil {
			t.Fatal(e)
		}
	}
	if err = d.Close(); err == nil {
		t.Fatal("并发退出误撤主保护")
	}
	if err = guard.Close(); err != nil {
		t.Fatal(err)
	}
	if err = d.Close(); err != nil {
		t.Fatal(err)
	}
}
