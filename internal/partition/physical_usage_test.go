package partition

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/storage"
)

func physicalUsageRunnerFixture(t *testing.T) (*Runner, storage.CatalogStores, storage.CatalogStores) {
	t.Helper()
	identity := runnerIdentity([]uint64{1}, 1)
	directory, err := storage.OpenDirectory(t.TempDir(), identity)
	if err != nil {
		t.Fatal(err)
	}
	openStores := func(name string) storage.CatalogStores {
		stores, openErr := storage.OpenFreshCatalogStores(
			filepath.Join(directory.RunDir(), name, "state.db"),
			filepath.Join(directory.RunDir(), name, "body"),
			identity, storage.DefaultBodyCatalogLimits(), nil,
		)
		if openErr != nil {
			t.Fatal(openErr)
		}
		return stores
	}
	first := openStores("active")
	second := openStores("install-test")
	runner := &Runner{directory: directory, state: first.State, body: first.Body, catalog: first.Catalog}
	t.Cleanup(func() {
		_ = first.Body.Close()
		_ = first.State.Close()
		_ = second.Body.Close()
		_ = second.State.Close()
		_ = directory.Close()
	})
	return runner, first, second
}

func TestRunnerPhysicalUsageSourceChangeDoesNotBlockStoreSwap(t *testing.T) {
	runner, first, second := physicalUsageRunnerFixture(t)
	if err := os.MkdirAll(runner.directory.WALDir(), 0700); err != nil {
		t.Fatal(err)
	}
	walPath := filepath.Join(runner.directory.WALDir(), fmt.Sprintf("%016x-%016x.wal", 1, 1))
	if err := os.WriteFile(walPath, []byte("independent-wal"), 0600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	entered, release, result := make(chan struct{}), make(chan struct{}), make(chan storage.PhysicalUsage, 1)
	var releaseOnce sync.Once
	finishWorker := func() { releaseOnce.Do(func() { close(release) }) }
	workerDone := false
	defer func() {
		cancel()
		finishWorker()
		if !workerDone {
			select {
			case <-result:
			case <-time.After(time.Second):
				t.Error("采样worker未在释放屏障后退出")
			}
		}
	}()
	ctx = storage.WithPhysicalUsageProgress(ctx, func(stage string) error {
		if stage == "scan-started" {
			close(entered)
			<-release
		}
		return nil
	})
	go func() {
		usage, err := runner.ObservePhysicalUsage(ctx, physicalUsageRunnerLimits())
		if err != nil {
			result <- storage.PhysicalUsage{StartedAt: time.Time{}}
			return
		}
		result <- usage
	}()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("采样worker未到达受控阶段")
	}
	installed := make(chan struct{})
	go func() {
		runner.bodyStoreMu.Lock()
		runner.state, runner.body, runner.catalog = second.State, second.Body, second.Catalog
		runner.bodyStoreMu.Unlock()
		close(installed)
	}()
	select {
	case <-installed:
	case <-time.After(time.Second):
		t.Fatal("活动store采样持锁阻塞了快照安装替换")
	}
	finishWorker()
	var usage storage.PhysicalUsage
	select {
	case usage = <-result:
		workerDone = true
	case <-time.After(time.Second):
		t.Fatal("释放屏障后采样worker没有返回")
	}
	if usage.StartedAt.IsZero() {
		t.Fatal("采样worker失败")
	}
	if usage.ActiveState.Known || usage.LiveBody.Known || usage.ActiveState.Bytes != 0 || usage.LiveBody.Bytes != 0 {
		t.Fatalf("source代际变化后活动分类未丢弃: %+v", usage)
	}
	if !usage.WAL.Known || usage.WAL.Bytes != uint64(len("independent-wal")) {
		t.Fatalf("source代际变化不应抹掉独立WAL样本: %+v", usage.WAL)
	}
	if first.State.PhysicalPath() == second.State.PhysicalPath() || first.Body.Directory() == second.Body.Directory() {
		t.Fatal("测试没有切换到不同活动路径")
	}
}

func TestRunnerPhysicalUsageTracksReplacedStorePaths(t *testing.T) {
	runner, _, installed := physicalUsageRunnerFixture(t)
	runner.bodyStoreMu.Lock()
	runner.state, runner.body, runner.catalog = installed.State, installed.Body, installed.Catalog
	runner.bodyStoreMu.Unlock()
	usage, err := runner.ObservePhysicalUsage(context.Background(), physicalUsageRunnerLimits())
	if err != nil {
		t.Fatal(err)
	}
	if !usage.ActiveState.Known || usage.ActiveState.Bytes == 0 {
		t.Fatalf("活动StateStore路径未采集: %+v", usage.ActiveState)
	}
	if !usage.LiveBody.Known {
		t.Fatalf("活动BodyStore目录未采集: %+v", usage.LiveBody)
	}
}

func physicalUsageRunnerLimits() storage.PhysicalUsageLimits {
	return storage.PhysicalUsageLimits{MaxEntries: 65536, MaxDepth: 3, MaxPathBytes: 4096, Timeout: 250 * time.Millisecond}
}
