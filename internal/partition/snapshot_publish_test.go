package partition

import (
	"bytes"
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/storage"
)

func snapshotSingleNode(t *testing.T, hook storage.Hook) (*Runner, string, storage.Identity, context.Context, context.CancelFunc) {
	t.Helper()
	root := t.TempDir()
	id := runnerIdentity([]uint64{1}, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	r, err := openAuthorizedOwnerFixture(t, Options{DataDir: root, Identity: id, ManualTicks: true, Hook: hook})
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	if err = r.Campaign(ctx); err != nil {
		_ = r.Close(ctx)
		cancel()
		t.Fatal(err)
	}
	return r, root, id, ctx, cancel
}

func snapshotCommit(t *testing.T, r *Runner, ctx context.Context, command queue.Command) queue.Result {
	t.Helper()
	proposal, err := proposeFixtureCommand(r, ctx, command)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case outcome := <-proposal.Done:
		if outcome.Err != nil || outcome.Result.Code != "APPLIED" {
			t.Fatalf("命令未真实应用: %+v", outcome)
		}
		return outcome.Result
	case <-ctx.Done():
		t.Fatal("单副本提交超时")
		return queue.Result{}
	}
}

// 此集成合同覆盖真实RF1 generation marker、同S复用、S后日志恢复及正文可读。
func TestSnapshotPublishReusesGenerationAndRecoversSuffix(t *testing.T) {
	r, root, id, ctx, cancel := snapshotSingleNode(t, nil)
	limits := DefaultSnapshotCandidateLimits()
	first := snapshotCommit(t, r, ctx, runnerPublish())
	manifest, err := r.CreateSnapshot(ctx, limits)
	if err != nil {
		t.Fatalf("发布真实快照: %v", err)
	}
	if manifest.Index != first.EntryID.Position.Index || manifest.Term == 0 {
		t.Fatalf("generation位置与状态机不匹配: %+v / %+v", manifest, first)
	}
	reused, err := r.CreateSnapshot(ctx, limits)
	if err != nil || reused.Generation != manifest.Generation || reused.Index != manifest.Index {
		t.Fatalf("同S未复用原generation: first=%+v reused=%+v err=%v", manifest, reused, err)
	}
	second := snapshotCommit(t, r, ctx, runnerPublish())
	if err = r.Close(ctx); err != nil {
		cancel()
		t.Fatal(err)
	}
	reopened, err := openAuthorizedOwnerFixture(t, Options{DataDir: root, Identity: id, ManualTicks: true})
	if err != nil {
		cancel()
		t.Fatalf("从snapshot及连续suffix恢复: %v", err)
	}
	body, readErr := reopened.ReadBody(ctx, second.EntryID)
	closeErr := reopened.Close(ctx)
	cancel()
	if readErr != nil || closeErr != nil || string(body) != "abc" {
		t.Fatalf("S后提交的正文未真实恢复: body=%q read=%v close=%v", body, readErr, closeErr)
	}
}

func TestSnapshotPublishReleasesReadBeforeWaitingForOwner(t *testing.T) {
	r, _, _, ctx, cancel := snapshotSingleNode(t, nil)
	defer cancel()
	t.Cleanup(func() {
		closeCtx, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		if err := r.Close(closeCtx); err != nil {
			t.Errorf("关闭快照副本: %v", err)
		}
	})
	first := snapshotCommit(t, r, ctx, runnerPublish())
	readReleased := make(chan struct{})
	if err := r.Read(ctx, func(queue.ReadView) error {
		r.snapshotOps.closeRead = func(view *storage.StateSnapshotRead) error {
			err := view.Close()
			close(readReleased)
			return err
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	limits := DefaultSnapshotCandidateLimits()
	build, err := r.BeginSnapshotBuild(ctx, limits.State.Read)
	if err != nil {
		t.Fatal(err)
	}
	defer build.Close()
	type publishedSnapshot struct {
		manifest storage.SnapshotManifest
		err      error
	}
	done := make(chan publishedSnapshot, 1)
	r.snapshotPublishMu.Lock()
	locked := true
	defer func() {
		if locked {
			r.snapshotPublishMu.Unlock()
		}
	}()
	go func() {
		manifest, err := build.Publish(ctx, limits)
		done <- publishedSnapshot{manifest: manifest, err: err}
	}()
	select {
	case <-readReleased:
	case <-time.After(3 * time.Second):
		t.Fatal("等待发布串行锁期间仍占用 bbolt 读事务，可能阻止 owner 扩大 mmap")
	}
	if members, err := r.catalog.Members(build.pin); err != nil || len(members) == 0 {
		t.Fatal("放开读事务时丢失正文保护", members, err)
	}
	if _, err := build.BodyRefs(); !errors.Is(err, ErrSnapshotBuildState) {
		t.Fatal("发布接管后仍可通过句柄读取已释放事务", err)
	}
	suffix := snapshotCommit(t, r, ctx, runnerPublish())
	r.snapshotPublishMu.Unlock()
	locked = false
	select {
	case result := <-done:
		if result.err != nil || result.manifest.Index != first.EntryID.Position.Index || suffix.EntryID.Position.Index <= result.manifest.Index {
			t.Fatal("发布期间的正常提交改变了原快照位置", result, suffix)
		}
	case <-ctx.Done():
		t.Fatal("允许 owner 提交后快照仍无法完成", ctx.Err())
	}
}

func TestSnapshotRecoveryLatestGenerationCorruptionDoesNotFallback(t *testing.T) {
	r, root, id, ctx, cancel := snapshotSingleNode(t, nil)
	if _, err := r.CreateSnapshot(ctx, DefaultSnapshotCandidateLimits()); err != nil {
		t.Fatalf("建立锚点: %v", err)
	}
	manifest, err := r.CreateSnapshot(ctx, DefaultSnapshotCandidateLimits())
	if err != nil {
		t.Fatal(err)
	}
	repo, err := storage.OpenSnapshotRepository(r.directory, storage.DefaultSnapshotRepositoryLimits())
	if err != nil {
		t.Fatal(err)
	}
	statePath := repo.StatePath(manifest.Generation)
	if err = r.Close(ctx); err != nil {
		cancel()
		t.Fatal(err)
	}
	if err = os.Remove(statePath); err != nil {
		cancel()
		t.Fatal(err)
	}
	broken, openErr := openAuthorizedOwnerFixture(t, Options{DataDir: root, Identity: id, ManualTicks: true})
	if openErr == nil {
		_ = broken.Close(ctx)
		cancel()
		t.Fatal("最新合法marker所指state缺失时不应回退旧锚点")
	}
	var fault *storage.Fault
	if !errors.As(openErr, &fault) || fault.Code != storage.FaultCorrupt {
		cancel()
		t.Fatalf("最新锚点损坏须隔离为CORRUPT: %v", openErr)
	}
	cancel()
}

func TestSnapshotRecoveryMissingRetiredHistoryDoesNotBlockLatest(t *testing.T) {
	r, root, id, ctx, cancel := snapshotSingleNode(t, nil)
	first, err := r.CreateSnapshot(ctx, DefaultSnapshotCandidateLimits())
	if err != nil {
		t.Fatalf("首代发布: %v", err)
	}
	snapshotCommit(t, r, ctx, runnerPublish())
	latest, err := r.CreateSnapshot(ctx, DefaultSnapshotCandidateLimits())
	if err != nil {
		t.Fatalf("新锚点发布: %v", err)
	}
	repo, err := storage.OpenSnapshotRepository(r.directory, storage.DefaultSnapshotRepositoryLimits())
	if err != nil {
		t.Fatal(err)
	}
	oldState := repo.StatePath(first.Generation)
	if err = r.Close(ctx); err != nil {
		cancel()
		t.Fatal(err)
	}
	if err = os.Remove(oldState); err != nil {
		cancel()
		t.Fatal(err)
	}
	if latest.Index <= first.Index {
		cancel()
		t.Fatalf("测试未产生更高锚点: old=%d latest=%d", first.Index, latest.Index)
	}
	reopened, err := openAuthorizedOwnerFixture(t, Options{DataDir: root, Identity: id, ManualTicks: true})
	if err != nil {
		cancel()
		t.Fatalf("已合法替代的历史文件缺失不应损坏最新恢复链: %v", err)
	}
	if closeErr := reopened.Close(ctx); closeErr != nil {
		t.Error(closeErr)
	}
	cancel()
}

func TestSnapshotPublishCancellationAfterMarkerSyncStillCompacts(t *testing.T) {
	var armed atomic.Bool
	buildCtx, stop := context.WithCancel(context.Background())
	defer stop()
	r, _, _, ctx, cancel := snapshotSingleNode(t, func(point storage.Point) error {
		if point == storage.AfterWALSync && armed.CompareAndSwap(true, false) {
			stop()
		}
		return nil
	})
	defer cancel()
	defer func() {
		if err := r.Close(ctx); err != nil {
			t.Error(err)
		}
	}()
	first := snapshotCommit(t, r, ctx, runnerPublish())
	armed.Store(true)
	m, err := r.CreateSnapshot(buildCtx, DefaultSnapshotCandidateLimits())
	if err != nil || buildCtx.Err() == nil || m.Index != first.EntryID.Position.Index {
		t.Fatalf("锚点同步后取消仍应返回已发布结果：index=%d cancel=%v err=%v", m.Index, buildCtx.Err(), err)
	}
	start, err := r.memory.FirstIndex()
	if err != nil || start != m.Index+1 || !r.Status().Enabled || r.catalog.Stats().Blocked {
		t.Fatalf("锚点提交后未完成压缩或误停用副本：first=%d status=%+v err=%v", start, r.Status(), err)
	}
	snapshotCommit(t, r, ctx, runnerPublish())
}

func TestSnapshotPublishWALMarkerUnknownKeepsProtectionAndStopsGC(t *testing.T) {
	if root := os.Getenv("RIVETMQ_UNKNOWN_MARKER_CHILD"); root != "" {
		markerErr := errors.New("注入marker同步结果不明")
		var armed atomic.Bool
		id := runnerIdentity([]uint64{1}, 1)
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		r, err := openAuthorizedOwnerFixture(t, Options{DataDir: root, Identity: id, ManualTicks: true, Hook: func(point storage.Point) error {
			if armed.Load() && point == storage.AfterWALSync {
				return markerErr
			}
			return nil
		}})
		if err != nil {
			t.Fatal(err)
		}
		if err = r.Campaign(ctx); err != nil {
			t.Fatal(err)
		}
		snapshotCommit(t, r, ctx, runnerPublish())
		armed.Store(true)
		if _, err = r.CreateSnapshot(ctx, DefaultSnapshotCandidateLimits()); !errors.Is(err, markerErr) {
			t.Fatalf("marker同步结果不明未返回原始故障: %v", err)
		}
		if !r.catalog.Stats().Blocked || r.Status().Enabled {
			t.Fatal("marker结果不明时必须保留保护、阻止GC并停用副本")
		}
		if err = r.Close(ctx); err == nil {
			t.Fatal("WAL marker状态不明时Close不得声称完全释放资源")
		}
		if err = os.WriteFile(filepath.Join(root, "child-ready"), []byte("ready"), 0600); err != nil {
			t.Fatal(err)
		}
		select {}
	}
	root, err := os.MkdirTemp(os.TempDir(), "rmq-unknown-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(root)
	cmd := exec.Command(os.Args[0], "-test.run=^TestSnapshotPublishWALMarkerUnknownKeepsProtectionAndStopsGC$")
	cmd.Env = append(os.Environ(), "RIVETMQ_UNKNOWN_MARKER_CHILD="+root)
	var output bytes.Buffer
	cmd.Stdout, cmd.Stderr = &output, &output
	if err = cmd.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if _, statErr := os.Stat(filepath.Join(root, "child-ready")); statErr == nil {
			break
		}
		select {
		case waitErr := <-done:
			t.Fatalf("marker worker提前退出: %v: %s", waitErr, output.String())
		case <-time.After(10 * time.Millisecond):
		}
	}
	if _, err = os.Stat(filepath.Join(root, "child-ready")); err != nil {
		_ = cmd.Process.Kill()
		<-done
		t.Fatalf("marker worker未进入保留guard状态: %v", err)
	}
	if err = cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	<-done
}
