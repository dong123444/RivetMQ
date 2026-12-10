package partition

import (
	"context"
	"crypto/sha256"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/storage"
	"go.etcd.io/etcd/server/v3/storage/wal/walpb"
	"go.etcd.io/raft/v3/raftpb"
)

// 未标记的仓库generation需要根保护，但不能授权截断仍依赖完整WAL的内存日志。
func TestSnapshotMaintenanceUnmarkedGenerationCannotCompact(t *testing.T) {
	root, id, res, repo := snapshotRecoveryFixture(t)
	manifest := snapshotRecoveryPublish(t, res, repo, 0x71, false)
	if err := closeRecoveryResources(res); err != nil {
		t.Fatal(err)
	}
	r, err := openAuthorizedOwnerFixture(t, Options{DataDir: root, Identity: id, ManualTicks: true})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	defer func() {
		if e := r.Close(ctx); e != nil {
			t.Error(e)
		}
	}()
	first, err := r.memory.FirstIndex()
	if err != nil {
		t.Fatal(err)
	}
	if err = r.Compact(ctx, manifest.Index); err == nil {
		t.Fatal("未同步marker的generation授权了compact")
	}
	after, readErr := r.memory.FirstIndex()
	if readErr != nil || after != first || !r.Status().Enabled || r.Status().Fault != "" {
		t.Fatalf("纯资格拒绝破坏了内存恢复链或停用了副本: before=%d after=%d status=%+v err=%v", first, after, r.Status(), readErr)
	}
	if _, exists := r.snapshotRoots[manifest.Generation]; !exists {
		t.Fatal("未标记generation丢失根保护")
	}
}

func snapshotLifecycleFileDigest(t *testing.T, root string) map[string][32]byte {
	t.Helper()
	files := make(map[string][32]byte)
	if err := filepath.WalkDir(root, func(path string, entry os.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		data, e := os.ReadFile(path)
		if e != nil {
			return e
		}
		files[path] = sha256.Sum256(data)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return files
}

func TestSnapshotMaintenanceCurrentGenerationRetainsAllFiles(t *testing.T) {
	r, _, _, ctx, cancel := snapshotSingleNode(t, nil)
	defer cancel()
	defer func() {
		if err := r.Close(ctx); err != nil {
			t.Error(err)
		}
	}()
	snapshotCommit(t, r, ctx, runnerPublish())
	manifest, err := r.CreateSnapshot(ctx, DefaultSnapshotCandidateLimits())
	if err != nil {
		t.Fatal(err)
	}
	before := snapshotLifecycleFileDigest(t, r.directory.SnapshotDir())
	if err = r.RetireSnapshotGeneration(ctx, manifest.Generation); !errors.Is(err, storage.ErrSnapshotRetirementCurrent) {
		t.Fatalf("当前恢复锚点未明确拒绝退休: %v", err)
	}
	if !reflect.DeepEqual(before, snapshotLifecycleFileDigest(t, r.directory.SnapshotDir())) {
		t.Fatal("当前generation拒绝退休后仓库字节变化")
	}
	if !r.Status().Enabled || r.catalog.Stats().Blocked {
		t.Fatalf("当前generation的资格拒绝影响副本健康: %+v %+v", r.Status(), r.catalog.Stats())
	}
}

// 真实RF3产生outgoing MsgSnap时，缺少大文件传输能力只能让该次发送失败。
func TestSnapshotTransferOutgoingWithoutTransportKeepsLeader(t *testing.T) {
	h := newShortSnapshotHarness(t, []uint64{1, 2, 3})
	defer h.close(t)
	leader := h.leader(t)
	lagging := uint64(3)
	if leader.identity.ReplicaID == lagging {
		lagging = 2
	}
	h.setLink(leader.identity.ReplicaID, lagging, false)
	h.setLink(lagging, leader.identity.ReplicaID, false)
	commit := func() queue.Result {
		t.Helper()
		p, err := proposeFixtureCommand(leader, h.ctx, runnerPublish())
		if err != nil {
			t.Fatal(err)
		}
		h.pump(t)
		select {
		case out := <-p.Done:
			if out.Err != nil || out.Result.Code != queue.CodeApplied {
				t.Fatal(out)
			}
			return out.Result
		case <-h.ctx.Done():
			t.Fatal(h.ctx.Err())
			return queue.Result{}
		}
	}
	for i := 0; i < 3; i++ {
		commit()
	}
	manifest, err := leader.CreateSnapshot(h.ctx, DefaultSnapshotCandidateLimits())
	if err != nil {
		t.Fatal(err)
	}
	h.setLink(leader.identity.ReplicaID, lagging, true)
	h.setLink(lagging, leader.identity.ReplicaID, true)
	commit()
	commit()
	if status := leader.Status(); !status.Enabled || !status.Leader || status.Fault != "" {
		t.Fatalf("缺少snapshot传输停止了真实leader: %+v", status)
	}
	if h.nodes[lagging].Status().Applied >= manifest.Index {
		t.Fatal("夹具未真实触发压缩日志之外的落后副本")
	}
}

type snapshotKnownRejectLog struct{ storage.SnapshotLogStore }

type snapshotBlockingTransport struct{ entered, leave chan struct{} }

func (s *snapshotBlockingTransport) TransferSnapshot(context.Context, storage.Identity, [16]byte, uint64, raftpb.Message, storage.SnapshotManifest, SnapshotSource) error {
	close(s.entered)
	<-s.leave
	return nil
}

func TestSnapshotTransferWorkerRetainsEmptyGenerationPin(t *testing.T) {
	transport := &snapshotBlockingTransport{entered: make(chan struct{}), leave: make(chan struct{})}
	h := openHarness(t, []uint64{1, 2, 3}, nil, func(t *testing.T, options Options) (*Runner, error) {
		options.SnapshotTransport = transport
		return openAuthorizedOwnerFixture(t, options)
	})
	defer h.close(t)
	r := h.leader(t)
	manifest, err := r.CreateSnapshot(h.ctx, DefaultSnapshotCandidateLimits())
	if err != nil || len(manifest.Bodies) != 0 {
		t.Fatalf("夹具必须是无正文完整generation: %+v %v", manifest, err)
	}
	key, err := storage.SnapshotLookupKey(manifest.Scope, manifest.Index, manifest.Term, manifest.ConfState)
	if err != nil {
		t.Fatal(err)
	}
	r.pinSnapshotGeneration(manifest.Generation)
	defer r.unpinSnapshotGeneration(manifest.Generation)
	defer func() { close(transport.leave); r.snapshotWorkers.Wait() }()
	peer := uint64(1)
	if r.identity.ReplicaID == peer {
		peer = 2
	}
	message := raftpb.Message{Type: raftpb.MsgSnap, From: r.identity.ReplicaID, To: peer,
		Snapshot: &raftpb.Snapshot{Data: []byte(key), Metadata: raftpb.SnapshotMetadata{Index: manifest.Index, Term: manifest.Term, ConfState: manifest.ConfState}}}
	// 正常启动不操作RawNode；owner当前空闲，worker完成报告仍交owner。
	r.startSnapshotTransfer(r.runtime.epoch(), message)
	select {
	case <-transport.entered:
	case <-h.ctx.Done():
		t.Fatal(h.ctx.Err())
	}
	r.snapshotRootsMu.Lock()
	pins := r.snapshotGenerationPins[manifest.Generation]
	r.snapshotRootsMu.Unlock()
	if pins != 2 {
		t.Fatalf("真实worker传输时必须保自己和既有reader两份代级pin，实际%d", pins)
	}
}

func (snapshotKnownRejectLog) SaveSnapshot(walpb.Snapshot) error { return storage.ErrSnapshotConflict }

func TestSnapshotMaintenanceKnownMarkerRejectionRetainsGenerationRoot(t *testing.T) {
	r, _, _, ctx, cancel := snapshotSingleNode(t, nil)
	defer cancel()
	defer func() {
		if err := r.Close(ctx); err != nil {
			t.Error(err)
		}
	}()
	snapshotCommit(t, r, ctx, runnerPublish())
	// owner当前等待请求；后续owner请求建立该fixture替换到真实WAL之间的顺序。
	r.log = snapshotKnownRejectLog{r.log.(storage.SnapshotLogStore)}
	if _, err := r.CreateSnapshot(ctx, DefaultSnapshotCandidateLimits()); !errors.Is(err, storage.ErrSnapshotConflict) {
		t.Fatalf("marker已知拒绝未保留原原因: %v", err)
	}
	repo, err := storage.OpenSnapshotRepository(r.directory, storage.DefaultSnapshotRepositoryLimits())
	if err != nil {
		t.Fatal(err)
	}
	candidates, err := repo.Candidates(ctx)
	if err != nil || len(candidates) != 1 {
		t.Fatalf("已完成manifest应继续保留: %d %v", len(candidates), err)
	}
	manifest, err := storage.DecodeSnapshotManifest(candidates[0].Manifest)
	if err != nil {
		t.Fatal(err)
	}
	r.snapshotRootsMu.Lock()
	_, protected := r.snapshotRoots[manifest.Generation]
	anchor := r.snapshotAnchor
	r.snapshotRootsMu.Unlock()
	if !protected || anchor.Index != 0 || !r.Status().Enabled || r.catalog.Stats().Blocked {
		t.Fatalf("已知marker拒绝丢generation根或错误授锚点/停用: protected=%v anchor=%+v status=%+v catalog=%+v", protected, anchor, r.Status(), r.catalog.Stats())
	}
}

type snapshotBlockingSource struct {
	manifest               storage.SnapshotManifest
	entered, leave, exited chan struct{}
}

func (s *snapshotBlockingSource) SnapshotManifest(context.Context, uint64) (storage.SnapshotManifest, error) {
	return s.manifest, nil
}

func (s *snapshotBlockingSource) CopyTo(ctx context.Context, _ storage.SnapshotManifest, _ *storage.SnapshotRepository) error {
	close(s.entered)
	// 模拟已经进入不可取消的来源调用；取消不能替代来源实际返回。
	<-s.leave
	close(s.exited)
	return ctx.Err()
}

func TestSnapshotTransferCloseWaitsForActualSourceExit(t *testing.T) {
	source, _, _, sourceCtx, sourceCancel := snapshotSingleNode(t, nil)
	defer sourceCancel()
	defer func() {
		if err := source.Close(sourceCtx); err != nil {
			t.Error(err)
		}
	}()
	snapshotCommit(t, source, sourceCtx, runnerPublish())
	manifest, err := source.CreateSnapshot(sourceCtx, DefaultSnapshotCandidateLimits())
	if err != nil {
		t.Fatal(err)
	}
	h := newShortSnapshotHarness(t, []uint64{1})
	defer h.close(t)
	target := h.nodes[1]
	blocked := &snapshotBlockingSource{manifest: manifest, entered: make(chan struct{}), leave: make(chan struct{}), exited: make(chan struct{})}
	var release sync.Once
	defer release.Do(func() { close(blocked.leave) })
	key, err := storage.SnapshotLookupKey(manifest.Scope, manifest.Index, manifest.Term, manifest.ConfState)
	if err != nil {
		t.Fatal(err)
	}
	message := raftpb.Message{Type: raftpb.MsgSnap, From: source.identity.ReplicaID, To: target.identity.ReplicaID,
		Snapshot: &raftpb.Snapshot{Data: []byte(key), Metadata: raftpb.SnapshotMetadata{Index: manifest.Index, Term: manifest.Term, ConfState: manifest.ConfState}}}
	answer := make(chan error, 1)
	go func() { answer <- target.ReceiveSnapshot(h.ctx, blocked, message) }()
	select {
	case <-blocked.entered:
	case <-h.ctx.Done():
		t.Fatal(h.ctx.Err())
	}
	closeCtx, closeCancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	closeErr := target.Close(closeCtx)
	closeCancel()
	if !errors.Is(closeErr, context.DeadlineExceeded) {
		t.Fatalf("来源未退出时Close未等待: %v", closeErr)
	}
	select {
	case <-answer:
		t.Fatal("真实来源仍未返回，ReceiveSnapshot提前退出")
	default:
	}
	if reopened, openErr := storage.OpenDirectory(target.options.DataDir, target.identity); openErr == nil {
		_ = reopened.Close()
		t.Fatal("来源未退出时目录guard已经释放")
	}
	release.Do(func() { close(blocked.leave) })
	select {
	case err = <-answer:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-h.ctx.Done():
		t.Fatal(h.ctx.Err())
	}
	select {
	case <-blocked.exited:
	default:
		t.Fatal("接收返回时来源仍未退出")
	}
	if err = target.Close(h.ctx); err != nil {
		t.Fatal(err)
	}
}
