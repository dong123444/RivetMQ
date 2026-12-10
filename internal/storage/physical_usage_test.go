package storage

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

func physicalUsageTestLimits() PhysicalUsageLimits {
	return PhysicalUsageLimits{MaxEntries: 65536, MaxDepth: 3, MaxPathBytes: 4096, Timeout: 250 * time.Millisecond}
}

func ensurePhysicalUsageWALDir(t *testing.T, d *Directory) {
	t.Helper()
	if err := os.MkdirAll(d.WALDir(), 0700); err != nil {
		t.Fatal(err)
	}
}

func TestPhysicalUsageReportsActualFileSizes(t *testing.T) {
	d, err := OpenDirectory(t.TempDir(), validIdentity())
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	activeDir := filepath.Join(d.RunDir(), "install-00000000000000000000000000000001")
	statePath := filepath.Join(activeDir, "state.db")
	bodyDir := filepath.Join(activeDir, "body")
	if err := os.MkdirAll(bodyDir, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(statePath, []byte("state-bytes"), 0600); err != nil {
		t.Fatal(err)
	}
	bodyID := [16]byte{1}
	if err := os.WriteFile(filepath.Join(bodyDir, segmentFilename(bodyID)), []byte("active-body"), 0600); err != nil {
		t.Fatal(err)
	}
	ensurePhysicalUsageWALDir(t, d)
	walName := fmt.Sprintf("%016x-%016x.wal", 1, 1)
	if err := os.WriteFile(filepath.Join(d.WALDir(), walName), []byte("wal-bytes"), 0600); err != nil {
		t.Fatal(err)
	}
	for _, dir := range []string{"states", "manifests", "bodies", "staging"} {
		if err := os.MkdirAll(filepath.Join(d.SnapshotDir(), dir), 0700); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(d.SnapshotDir(), "states", "g-00000000000000000000000000000001.state"), []byte("retained-state"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(d.SnapshotDir(), "manifests", "0000000000000000000000000000000000000000000000000000000000000001.manifest"), []byte("manifest"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(d.SnapshotDir(), "bodies", "00000000000000000000000000000001.seg"), []byte("snapshot-body"), 0600); err != nil {
		t.Fatal(err)
	}
	usage, err := d.ObservePhysicalUsage(context.Background(), ActiveUsagePaths{StatePath: statePath, BodyDir: bodyDir}, physicalUsageTestLimits())
	if err != nil {
		t.Fatalf("物理量采集报错: %v", err)
	}
	if !usage.WAL.Known || usage.WAL.Bytes != uint64(len("wal-bytes")) {
		t.Errorf("WAL物理字节不匹配: %+v", usage.WAL)
	}
	if !usage.ActiveState.Known || usage.ActiveState.Bytes != uint64(len("state-bytes")) {
		t.Errorf("active state应来自传入的当前路径: %+v", usage.ActiveState)
	}
	if !usage.LiveBody.Known || usage.LiveBody.Bytes != uint64(len("active-body")) {
		t.Errorf("活动正文应按真实文件大小统计: %+v", usage.LiveBody)
	}
	if !usage.RetainedSnapshot.Known || usage.RetainedSnapshot.Bytes != uint64(len("retained-state")+len("manifest")+len("snapshot-body")) {
		t.Errorf("保留快照物理字节不匹配: %+v", usage.RetainedSnapshot)
	}
	if usage.ReferencedBody.Known || usage.ReclaimableBody.Known {
		t.Errorf("未证明的引用/可回收字节不得报告Known: %+v", usage)
	}
}

func TestPhysicalUsageEntryLimitMakesWholeCategoryUnknown(t *testing.T) {
	d, err := OpenDirectory(t.TempDir(), validIdentity())
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	ensurePhysicalUsageWALDir(t, d)
	for sequence := uint64(1); sequence <= 2; sequence++ {
		name := fmt.Sprintf("%016x-%016x.wal", sequence, sequence)
		if err := os.WriteFile(filepath.Join(d.WALDir(), name), []byte("x"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	active := ActiveUsagePaths{StatePath: filepath.Join(d.RunDir(), "state.db"), BodyDir: filepath.Join(d.RunDir(), "body")}
	limits := physicalUsageTestLimits()
	limits.MaxEntries = 1
	usage, err := d.ObservePhysicalUsage(context.Background(), active, limits)
	if err != nil {
		t.Fatal(err)
	}
	if usage.WAL.Known || usage.WAL.Bytes != 0 {
		t.Fatalf("超出预算后不能返回部分WAL总量: %+v", usage.WAL)
	}
}

func TestPhysicalUsageMaxDepthKeepsCategoryBoundaries(t *testing.T) {
	d, err := OpenDirectory(t.TempDir(), validIdentity())
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()

	activeDir := filepath.Join(d.RunDir(), "install-00000000000000000000000000000001")
	bodyDir := filepath.Join(activeDir, "body")
	if err := os.MkdirAll(bodyDir, 0700); err != nil {
		t.Fatal(err)
	}
	stateData := []byte("active-state")
	statePath := filepath.Join(activeDir, "state.db")
	if err := os.WriteFile(statePath, stateData, 0600); err != nil {
		t.Fatal(err)
	}
	bodyData := []byte("active-body-segment")
	if err := os.WriteFile(filepath.Join(bodyDir, fmt.Sprintf("%032x.seg", uint64(1))), bodyData, 0600); err != nil {
		t.Fatal(err)
	}

	ensurePhysicalUsageWALDir(t, d)
	walData := []byte("wal")
	walName := fmt.Sprintf("%016x-%016x.wal", uint64(1), uint64(1))
	if err := os.WriteFile(filepath.Join(d.WALDir(), walName), walData, 0600); err != nil {
		t.Fatal(err)
	}

	snapshotDirs := []string{"states", "manifests", "bodies", "staging"}
	for _, name := range snapshotDirs {
		if err := os.MkdirAll(filepath.Join(d.SnapshotDir(), name), 0700); err != nil {
			t.Fatal(err)
		}
	}
	snapshotData := []byte("retained-state")
	snapshotState := filepath.Join(d.SnapshotDir(), "states", fmt.Sprintf("g-%032x.state", uint64(1)))
	if err := os.WriteFile(snapshotState, snapshotData, 0600); err != nil {
		t.Fatal(err)
	}

	for _, test := range []struct {
		depth         int
		stateKnown    bool
		bodyKnown     bool
		snapshotKnown bool
	}{
		{depth: 1, stateKnown: false, bodyKnown: false, snapshotKnown: false},
		{depth: 2, stateKnown: true, bodyKnown: false, snapshotKnown: true},
		{depth: 3, stateKnown: true, bodyKnown: true, snapshotKnown: true},
	} {
		t.Run(fmt.Sprintf("depth-%d", test.depth), func(t *testing.T) {
			limits := physicalUsageTestLimits()
			limits.MaxDepth = test.depth
			usage, err := d.ObservePhysicalUsage(context.Background(), ActiveUsagePaths{StatePath: statePath, BodyDir: bodyDir}, limits)
			if err != nil {
				t.Fatalf("物理量扫描不应因深度预算本身返回全局错误: %v", err)
			}
			if !usage.WAL.Known || usage.WAL.Bytes != uint64(len(walData)) {
				t.Errorf("WAL文件深度1应在所有测试预算下已知: %+v", usage.WAL)
			}
			if usage.ActiveState.Known != test.stateKnown || (test.stateKnown && usage.ActiveState.Bytes != uint64(len(stateData))) || (!test.stateKnown && usage.ActiveState.Bytes != 0) {
				t.Errorf("active state深度2边界错误: %+v", usage.ActiveState)
			}
			if usage.LiveBody.Known != test.bodyKnown || (test.bodyKnown && usage.LiveBody.Bytes != uint64(len(bodyData))) || (!test.bodyKnown && usage.LiveBody.Bytes != 0) {
				t.Errorf("活动正文段深度3边界错误: %+v", usage.LiveBody)
			}
			if usage.RetainedSnapshot.Known != test.snapshotKnown || (test.snapshotKnown && usage.RetainedSnapshot.Bytes != uint64(len(snapshotData))) || (!test.snapshotKnown && usage.RetainedSnapshot.Bytes != 0) {
				t.Errorf("snapshot状态文件深度2边界错误: %+v", usage.RetainedSnapshot)
			}
		})
	}
}

func TestPhysicalUsageDiskAvailableMatchesPlatformSupport(t *testing.T) {
	d, err := OpenDirectory(t.TempDir(), validIdentity())
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	ensurePhysicalUsageWALDir(t, d)
	activeDir := filepath.Join(d.RunDir(), "install-00000000000000000000000000000002")
	if err := os.MkdirAll(filepath.Join(activeDir, "body"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(activeDir, "state.db"), []byte("state"), 0600); err != nil {
		t.Fatal(err)
	}
	usage, err := d.ObservePhysicalUsage(context.Background(), ActiveUsagePaths{
		StatePath: filepath.Join(activeDir, "state.db"), BodyDir: filepath.Join(activeDir, "body"),
	}, physicalUsageTestLimits())
	if err != nil {
		t.Fatal(err)
	}
	switch runtime.GOOS {
	case "windows", "linux":
		if !usage.DiskAvailable.Known || usage.DiskAvailable.Bytes == 0 {
			t.Fatalf("支持平台必须采集所在卷的非零可用空间: %+v", usage.DiskAvailable)
		}
	default:
		if usage.DiskAvailable.Known || usage.DiskAvailable.Bytes != 0 {
			t.Fatalf("不支持平台必须显式Unknown: %+v", usage.DiskAvailable)
		}
	}
}

func TestPhysicalUsageKeepsIndependentWALWhenActiveCategoryFails(t *testing.T) {
	d, err := OpenDirectory(t.TempDir(), validIdentity())
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	ensurePhysicalUsageWALDir(t, d)
	wal := []byte("known-wal")
	if err := os.WriteFile(filepath.Join(d.WALDir(), "0000000000000001-0000000000000001.wal"), wal, 0600); err != nil {
		t.Fatal(err)
	}
	activeDir := filepath.Join(d.RunDir(), "install-00000000000000000000000000000003")
	if err := os.MkdirAll(filepath.Join(activeDir, "body"), 0700); err != nil {
		t.Fatal(err)
	}
	usage, err := d.ObservePhysicalUsage(context.Background(), ActiveUsagePaths{
		StatePath: filepath.Join(activeDir, "missing-state.db"), BodyDir: filepath.Join(activeDir, "body"),
	}, physicalUsageTestLimits())
	if err != nil {
		t.Fatal(err)
	}
	if !usage.WAL.Known || usage.WAL.Bytes != uint64(len(wal)) {
		t.Fatalf("active state不存在不应抹掉独立WAL分类: %+v", usage.WAL)
	}
	if usage.ActiveState.Known || usage.ActiveState.Bytes != 0 {
		t.Fatalf("缺失active state必须整类Unknown: %+v", usage.ActiveState)
	}
}

func TestPhysicalUsageRejectsOutsideAndOverlongActivePaths(t *testing.T) {
	d, err := OpenDirectory(t.TempDir(), validIdentity())
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	ensurePhysicalUsageWALDir(t, d)
	wal := []byte("known-wal")
	if err := os.WriteFile(filepath.Join(d.WALDir(), "0000000000000001-0000000000000001.wal"), wal, 0600); err != nil {
		t.Fatal(err)
	}
	external := t.TempDir()
	statePath, bodyDir := filepath.Join(external, "state.db"), filepath.Join(external, "body")
	if err := os.MkdirAll(bodyDir, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(statePath, []byte("outside-state"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(bodyDir, "outside.seg"), []byte("outside-body"), 0600); err != nil {
		t.Fatal(err)
	}
	outsideUsage, err := d.ObservePhysicalUsage(context.Background(), ActiveUsagePaths{StatePath: statePath, BodyDir: bodyDir}, physicalUsageTestLimits())
	if err != nil {
		t.Fatal(err)
	}
	if !outsideUsage.WAL.Known || outsideUsage.WAL.Bytes != uint64(len(wal)) {
		t.Fatalf("外部active路径不应影响独立WAL: %+v", outsideUsage.WAL)
	}
	if outsideUsage.ActiveState.Known || outsideUsage.LiveBody.Known || outsideUsage.ActiveState.Bytes != 0 || outsideUsage.LiveBody.Bytes != 0 {
		t.Fatalf("越出RunDir的active路径必须拒绝/Unknown: state=%+v body=%+v", outsideUsage.ActiveState, outsideUsage.LiveBody)
	}
	if got, readErr := os.ReadFile(statePath); readErr != nil || string(got) != "outside-state" {
		t.Fatalf("越界拒绝不应修改外部state文件: err=%v", readErr)
	}

	validDir := filepath.Join(d.RunDir(), "install-00000000000000000000000000000004")
	if err := os.MkdirAll(filepath.Join(validDir, "body"), 0700); err != nil {
		t.Fatal(err)
	}
	longPath := filepath.Join(validDir, strings.Repeat("x", 4097))
	longUsage, err := d.ObservePhysicalUsage(context.Background(), ActiveUsagePaths{StatePath: longPath, BodyDir: filepath.Join(validDir, "body")}, physicalUsageTestLimits())
	if err != nil {
		t.Fatal(err)
	}
	if !longUsage.WAL.Known || longUsage.WAL.Bytes != uint64(len(wal)) {
		t.Fatalf("超长路径不应影响独立WAL: %+v", longUsage.WAL)
	}
	if longUsage.ActiveState.Known || longUsage.ActiveState.Bytes != 0 {
		t.Fatalf("超过路径长度上限必须整类Unknown: %+v", longUsage.ActiveState)
	}

	otherRun := filepath.Join(filepath.Dir(d.RunDir()), strings.Repeat("a", 32))
	otherBody := filepath.Join(otherRun, "body")
	if err := os.MkdirAll(otherBody, 0700); err != nil {
		t.Fatal(err)
	}
	otherState := filepath.Join(otherRun, "state.db")
	if err := os.WriteFile(otherState, []byte("other-run"), 0600); err != nil {
		t.Fatal(err)
	}
	otherUsage, err := d.ObservePhysicalUsage(context.Background(), ActiveUsagePaths{StatePath: otherState, BodyDir: otherBody}, physicalUsageTestLimits())
	if err != nil {
		t.Fatal(err)
	}
	if !otherUsage.WAL.Known || otherUsage.WAL.Bytes != uint64(len(wal)) || otherUsage.ActiveState.Known || otherUsage.LiveBody.Known {
		t.Fatalf("同一data root内的旧derived路径不能冒充当前RunDir活动存储: %+v", otherUsage)
	}

	nestedBody := filepath.Join(validDir, "body")
	if err := os.Mkdir(filepath.Join(nestedBody, "nested"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(nestedBody, "nested", "00000000000000000000000000000001.seg"), []byte("nested"), 0600); err != nil {
		t.Fatal(err)
	}
	nestedUsage, err := d.ObservePhysicalUsage(context.Background(), ActiveUsagePaths{StatePath: filepath.Join(validDir, "state.db"), BodyDir: nestedBody}, physicalUsageTestLimits())
	if err != nil {
		t.Fatal(err)
	}
	if nestedUsage.LiveBody.Known || nestedUsage.LiveBody.Bytes != 0 {
		t.Fatalf("活动正文目录出现未知子目录时必须整类Unknown: %+v", nestedUsage.LiveBody)
	}

	emptyUsage, err := d.ObservePhysicalUsage(context.Background(), ActiveUsagePaths{}, physicalUsageTestLimits())
	if err != nil {
		t.Fatalf("空active路径只应使活动分类Unknown: %v", err)
	}
	if !emptyUsage.WAL.Known || emptyUsage.ActiveState.Known || emptyUsage.LiveBody.Known {
		t.Fatalf("active分类缺失不应阻断独立分类采样: %+v", emptyUsage)
	}
}

func TestPhysicalUsageCancellationKeepsDirectoryLeaseUntilWorkerReturns(t *testing.T) {
	d, err := OpenDirectory(t.TempDir(), validIdentity())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	entered, release, done := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	var releaseOnce sync.Once
	finishWorker := func() { releaseOnce.Do(func() { close(release) }) }
	workerDone := false
	defer func() {
		cancel()
		finishWorker()
		if !workerDone {
			select {
			case <-done:
			case <-time.After(time.Second):
				t.Error("采样worker未在释放屏障后退出")
			}
		}
		if closeErr := d.Close(); closeErr != nil {
			t.Errorf("测试收尾未能关闭Directory: %v", closeErr)
		}
	}()
	ctx = WithPhysicalUsageProgress(ctx, func(stage string) error {
		if stage != "scan-started" {
			return fmt.Errorf("未知测试阶段")
		}
		close(entered)
		<-release
		return nil
	})
	go func() {
		_, callErr := d.ObservePhysicalUsage(ctx, ActiveUsagePaths{StatePath: filepath.Join(d.RunDir(), "state.db"), BodyDir: filepath.Join(d.RunDir(), "body")}, physicalUsageTestLimits())
		done <- callErr
	}()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("采样worker未到达受控阶段")
	}
	cancel()
	if err := d.Close(); err == nil {
		t.Fatal("worker仍未退出时Directory.Close释放了操作租约")
	}
	finishWorker()
	select {
	case err := <-done:
		workerDone = true
		if err != nil {
			t.Fatalf("采样收尾失败: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("释放屏障后采样worker没有退出")
	}
}

func TestPhysicalUsageProgressFailureLeavesSamplesUnknown(t *testing.T) {
	d, err := OpenDirectory(t.TempDir(), validIdentity())
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	ctx := WithPhysicalUsageProgress(context.Background(), func(string) error {
		return errors.New("test progress failure")
	})
	usage, err := d.ObservePhysicalUsage(ctx, ActiveUsagePaths{}, physicalUsageTestLimits())
	if err != nil {
		t.Fatalf("progress callback失败不应变成采样整体错误: %v", err)
	}
	if usage.StartedAt.IsZero() || usage.FinishedAt.IsZero() || usage.WAL.Known || usage.ActiveState.Known || usage.LiveBody.Known || usage.RetainedSnapshot.Known || usage.DiskAvailable.Known {
		t.Fatalf("progress失败应留下有时间界但全部未知的样本: %+v", usage)
	}
}
