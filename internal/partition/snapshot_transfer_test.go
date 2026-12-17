package partition

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/storage"
	"go.etcd.io/raft/v3/raftpb"
)

type inProcessSnapshotTransport struct {
	h    *harness
	done chan error
}

func (s *inProcessSnapshotTransport) TransferSnapshot(ctx context.Context, _ storage.Identity, _ [16]byte, _ uint64, message raftpb.Message, _ storage.SnapshotManifest, source SnapshotSource) error {
	target := s.h.nodes[message.To]
	if target == nil {
		return storage.ErrSnapshotMissing
	}
	err := target.ReceiveSnapshot(ctx, source, message)
	select {
	case s.done <- err:
	default:
	}
	return err
}

func newShortSnapshotHarness(t *testing.T, ids []uint64) *harness {
	t.Helper()
	base, err := os.MkdirTemp(os.TempDir(), "rmq-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(base) })
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	transport := &harnessTransport{links: make(map[[2]uint64]bool)}
	h := &harness{nodes: make(map[uint64]*Runner), transport: transport, ctx: ctx, cancel: cancel}
	for _, id := range ids {
		r, openErr := openAuthorizedOwnerFixture(t, Options{DataDir: filepath.Join(base, fmt.Sprint(id)), Identity: runnerIdentity(ids, id), ManualTicks: true, Transport: transport})
		if openErr != nil {
			h.close(t)
			t.Fatal(openErr)
		}
		h.nodes[id] = r
	}
	return h
}

func TestSnapshotTransferMissingTransportDoesNotDisableLeader(t *testing.T) {
	h := newAuthorizedHarness(t, []uint64{1, 2, 3}, nil)
	defer h.close(t)
	leader := h.leader(t)
	if leader.options.SnapshotTransport != nil {
		t.Fatal("测试夹具要求缺少SnapshotTransport")
	}
	err := leader.Step(h.ctx, raftpb.Message{Type: raftpb.MsgSnap, From: 2, To: leader.identity.ReplicaID,
		Snapshot: &raftpb.Snapshot{Metadata: raftpb.SnapshotMetadata{Index: 10, Term: 1}}})
	if !errors.Is(err, ErrSnapshotTransferUnsupported) {
		t.Fatalf("未配置snapshot transport应明确拒绝该次安装: %v", err)
	}
	if status := leader.Status(); !status.Enabled || status.Fault != "" {
		t.Fatalf("无传输能力不能停用健康副本: %+v", status)
	}
	if _, err = proposeFixtureCommand(leader, h.ctx, runnerPublish()); err != nil {
		t.Fatalf("缺少snapshot transport仍应接纳正常提案: %v", err)
	}
	if status := leader.Status(); !status.Enabled {
		t.Fatalf("缺少snapshot transport后Leader失活: %+v", status)
	}
}

type delayedSnapshotSource struct {
	source   *Runner
	manifest storage.SnapshotManifest
	entered  chan struct{}
	leave    chan struct{}
	closed   chan struct{}
}

func (s *delayedSnapshotSource) SnapshotManifest(_ context.Context, index uint64) (storage.SnapshotManifest, error) {
	if s.manifest.Index != index {
		return storage.SnapshotManifest{}, storage.ErrSnapshotMissing
	}
	return s.manifest, nil
}
func (s *delayedSnapshotSource) CopyTo(ctx context.Context, manifest storage.SnapshotManifest, target *storage.SnapshotRepository) error {
	close(s.entered)
	select {
	case <-s.leave:
		close(s.closed)
		return s.source.CopyTo(ctx, manifest, target)
	case <-ctx.Done():
		close(s.closed)
		return ctx.Err()
	}
}

func TestSnapshotTransferCanceledAndLateCompletionAreFenced(t *testing.T) {
	sourceRunner, _, _, ctx, cancel := snapshotSingleNode(t, nil)
	snapshotCommit(t, sourceRunner, ctx, runnerPublish())
	manifest, err := sourceRunner.CreateSnapshot(ctx, DefaultSnapshotCandidateLimits())
	if err != nil {
		t.Fatal(err)
	}
	r, _, _, targetCtx, targetCancel := snapshotSingleNode(t, nil)
	defer func() {
		_ = r.Close(targetCtx)
		_ = sourceRunner.Close(ctx)
		targetCancel()
		cancel()
	}()
	source := &delayedSnapshotSource{source: sourceRunner, manifest: manifest, entered: make(chan struct{}), leave: make(chan struct{}), closed: make(chan struct{})}
	callCtx, callCancel := context.WithCancel(ctx)
	answer := make(chan error, 1)
	key, err := storage.SnapshotLookupKey(manifest.Scope, manifest.Index, manifest.Term, manifest.ConfState)
	if err != nil {
		t.Fatal(err)
	}
	message := raftpb.Message{Type: raftpb.MsgSnap, From: sourceRunner.identity.ReplicaID, To: r.identity.ReplicaID, Snapshot: &raftpb.Snapshot{Data: []byte(key), Metadata: raftpb.SnapshotMetadata{Index: manifest.Index, Term: manifest.Term, ConfState: manifest.ConfState}}}
	go func() { answer <- r.ReceiveSnapshot(callCtx, source, message) }()
	select {
	case <-source.entered:
	case <-time.After(time.Second):
		callCancel()
		t.Fatal("incoming worker未接管source")
	}
	callCancel()
	close(source.leave)
	select {
	case err := <-answer:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("取消应等真实source退出后返回: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("取消后的transfer调用未结束")
	}
	select {
	case <-source.closed:
	default:
		t.Fatal("调用返回时source仍可能持有native/文件资源")
	}
}

func TestSnapshotTransferSpanEndsAfterInstallCompletes(t *testing.T) {
	sourceRunner, _, _, ctx, cancel := snapshotSingleNode(t, nil)
	snapshotCommit(t, sourceRunner, ctx, runnerPublish())
	manifest, err := sourceRunner.CreateSnapshot(ctx, DefaultSnapshotCandidateLimits())
	if err != nil {
		t.Fatal(err)
	}
	targetCtx, targetCancel := context.WithTimeout(context.Background(), 20*time.Second)
	limits := PublicAdmissionLimits()
	snapshotBudget := NewSnapshotBudget()
	workerReleasedAtEnd := make(chan bool, 1)
	observer := &recordingOperationObserver{starts: make(chan operationStart, 4), ends: make(chan operationEnd, 4)}
	target, err := openAuthorizedOwnerFixture(t, Options{
		DataDir: t.TempDir(), Identity: runnerIdentity([]uint64{1}, 1), ManualTicks: true,
		AdmissionLimits: &limits, SnapshotBudget: snapshotBudget, OperationObserver: observer,
	})
	if err != nil {
		targetCancel()
		t.Fatal(err)
	}
	if err := target.Campaign(targetCtx); err != nil {
		_ = target.Close(targetCtx)
		targetCancel()
		t.Fatal(err)
	}
	defer func() {
		_ = target.Close(targetCtx)
		_ = sourceRunner.Close(ctx)
		targetCancel()
		cancel()
	}()
	observer.onSnapshotEnd = func(phase SnapshotObservationPhase) {
		if phase == SnapshotPhaseTransfer {
			target.snapshotWorkerMu.Lock()
			workers := target.snapshotWorkerCount
			target.snapshotWorkerMu.Unlock()
			workerReleasedAtEnd <- workers == 0 && snapshotBudget.InFlight() == 0
		}
	}
	source := &delayedSnapshotSource{source: sourceRunner, manifest: manifest, entered: make(chan struct{}), leave: make(chan struct{}), closed: make(chan struct{})}
	var leaveOnce sync.Once
	releaseSource := func() { leaveOnce.Do(func() { close(source.leave) }) }
	defer releaseSource()
	key, err := storage.SnapshotLookupKey(manifest.Scope, manifest.Index, manifest.Term, manifest.ConfState)
	if err != nil {
		t.Fatal(err)
	}
	message := raftpb.Message{Type: raftpb.MsgSnap, From: sourceRunner.identity.ReplicaID, To: target.identity.ReplicaID,
		Snapshot: &raftpb.Snapshot{Data: []byte(key), Metadata: raftpb.SnapshotMetadata{Index: manifest.Index, Term: manifest.Term, ConfState: manifest.ConfState}}}
	answer := make(chan error, 1)
	go func() { answer <- target.ReceiveSnapshot(targetCtx, source, message) }()
	select {
	case <-source.entered:
	case <-time.After(time.Second):
		t.Fatal("真实snapshot transfer未进入受控source.CopyTo")
	}
	select {
	case start := <-observer.starts:
		if start.operation != ObserveSnapshot || start.scope != target.identity.Scope || start.phase != SnapshotPhaseTransfer {
			t.Fatalf("真实transfer/install的snapshot span元数据错误：%+v", start)
		}
	case <-time.After(time.Second):
		t.Fatal("ReceiveSnapshot实际generation复制没有snapshot span")
	}
	select {
	case ended := <-observer.ends:
		t.Fatalf("native source仍阻塞时snapshot span提前结束：%+v", ended)
	case <-time.After(20 * time.Millisecond):
	}
	releaseSource()
	select {
	case err := <-answer:
		if err != nil {
			t.Fatalf("真实snapshot安装失败：%v", err)
		}
	case <-targetCtx.Done():
		t.Fatalf("真实snapshot安装超时：%v", targetCtx.Err())
	}
	select {
	case <-source.closed:
	default:
		t.Fatal("ReceiveSnapshot返回时source仍持有copy资源")
	}
	deadline := time.NewTimer(time.Second)
	defer deadline.Stop()
	for {
		select {
		case ended := <-observer.ends:
			if ended.phase != SnapshotPhaseTransfer {
				continue
			}
			if ended.result != ObserveApplied {
				t.Fatalf("成功安装后transfer span应以固定applied结果结束：%+v", ended)
			}
			select {
			case released := <-workerReleasedAtEnd:
				if !released {
					t.Fatal("ReceiveSnapshot span结束时仍占用snapshot worker预算")
				}
			default:
				t.Fatal("snapshot End回调未检查worker预算状态")
			}
			return
		case <-targetCtx.Done():
			t.Fatal("generation安装完成后snapshot span没有结束")
		case <-deadline.C:
			t.Fatal("ReceiveSnapshot transfer span没有结束")
		}
	}
}

func TestSnapshotTransferCatchesUpLaggingRF3ReplicaWithReadableBodies(t *testing.T) {
	h := newShortSnapshotHarness(t, []uint64{1, 2, 3})
	defer h.close(t)
	leader := h.leader(t)
	var transferDone = make(chan error, 4)
	for _, runner := range h.nodes {
		runner.options.SnapshotTransport = &inProcessSnapshotTransport{h: h, done: transferDone}
	}
	lagging := uint64(3)
	if leader.identity.ReplicaID == lagging {
		lagging = 2
	}
	h.setLink(leader.identity.ReplicaID, lagging, false)
	h.setLink(lagging, leader.identity.ReplicaID, false)
	commit := func(command queue.Command) queue.Result {
		t.Helper()
		proposal, err := proposeFixtureCommand(leader, h.ctx, command)
		if err != nil {
			t.Fatal(err)
		}
		h.pump(t)
		select {
		case out := <-proposal.Done:
			if out.Err != nil || out.Result.Code != "APPLIED" {
				t.Fatalf("RF3提交失败: %+v", out)
			}
			return out.Result
		case <-h.ctx.Done():
			t.Fatal("RF3提交超时")
			return queue.Result{}
		}
	}
	var stale queue.Result
	for i := 0; i < 3; i++ {
		stale = commit(runnerPublish())
	}
	manifest, err := leader.CreateSnapshot(h.ctx, DefaultSnapshotCandidateLimits())
	if err != nil {
		t.Fatalf("leader发布快照: %v", err)
	}
	if manifest.Index < stale.EntryID.Position.Index {
		t.Fatalf("快照未覆盖最后命令: %+v %+v", manifest, stale)
	}
	if err = leader.Compact(h.ctx, manifest.Index); err != nil {
		t.Fatalf("leader压缩到快照: %v", err)
	}
	oldRunner := h.nodes[lagging]
	oldRunner.bodyStoreMu.RLock()
	oldStatePath, oldBodyDir := oldRunner.state.PhysicalPath(), oldRunner.body.Directory()
	oldRunner.bodyStoreMu.RUnlock()
	oldBuild, err := oldRunner.BeginSnapshotBuild(h.ctx, storage.DefaultStateSnapshotReadLimits())
	if err != nil {
		t.Fatalf("捕获安装前旧epoch固定事务: %v", err)
	}
	defer func() {
		if err := oldBuild.Close(); err != nil {
			t.Error(err)
		}
	}()
	h.setLink(leader.identity.ReplicaID, lagging, true)
	h.setLink(lagging, leader.identity.ReplicaID, true)
	post := commit(runnerPublish())
	// 在途的正文读取会使副本拒绝 MsgSnap，等传输成功且快照后的日志已应用再读正文。
	target := post.EntryID.Position.Index
	deadline := time.Now().Add(5 * time.Second)
	transferred := false
	for {
		h.pump(t)
		select {
		case transferErr := <-transferDone:
			if transferErr != nil {
				t.Fatalf("落后副本接收快照失败: %v", transferErr)
			}
			transferred = true
		default:
		}
		applied := oldRunner.Status().Applied
		if transferred && applied >= target {
			break
		}
		if !time.Now().Before(deadline) {
			t.Fatalf("落后副本追赶超时: transferred=%v applied=%d target=%d", transferred, applied, target)
		}
		time.Sleep(5 * time.Millisecond)
	}
	select {
	case <-oldBuild.done:
	default:
		t.Fatal("安装没有真正关闭旧epoch固定读事务")
	}
	if body, readErr := h.nodes[lagging].ReadBody(h.ctx, stale.EntryID); readErr != nil || string(body) != "abc" {
		t.Fatalf("落后副本安装快照后旧正文不可读: %q %v", body, readErr)
	}
	for _, result := range []queue.Result{post} {
		body, readErr := h.nodes[lagging].ReadBody(h.ctx, result.EntryID)
		if readErr != nil || string(body) != "abc" {
			t.Fatalf("快照后新commit未在落后副本应用: %q %v", body, readErr)
		}
	}
	installed := h.nodes[lagging]
	installed.bodyStoreMu.RLock()
	newStatePath, newBodyDir := installed.state.PhysicalPath(), installed.body.Directory()
	installed.bodyStoreMu.RUnlock()
	installDir := filepath.Dir(newStatePath)
	if newStatePath == oldStatePath || newBodyDir == oldBodyDir || filepath.Dir(newBodyDir) != installDir || !strings.HasPrefix(filepath.Base(installDir), "install-") {
		t.Fatalf("真实快照安装未切换到独立active路径: oldState=%q newState=%q oldBody=%q newBody=%q", oldStatePath, newStatePath, oldBodyDir, newBodyDir)
	}
	physical, physicalErr := installed.ObservePhysicalUsage(h.ctx, storage.PhysicalUsageLimits{MaxEntries: 65536, MaxDepth: 3, MaxPathBytes: 4096, Timeout: 250 * time.Millisecond})
	if physicalErr != nil {
		t.Fatalf("真实安装后的物理采样失败: %v", physicalErr)
	}
	if !physical.ActiveState.Known || physical.ActiveState.Bytes == 0 || !physical.LiveBody.Known || physical.LiveBody.Bytes == 0 {
		t.Fatalf("真实安装路径未报告活动state/body物理尺寸: state=%+v body=%+v", physical.ActiveState, physical.LiveBody)
	}
	localManifest, err := installed.CreateSnapshot(h.ctx, DefaultSnapshotCandidateLimits())
	if err != nil || localManifest.Index < post.EntryID.Position.Index {
		t.Fatalf("安装后的副本无法从其真实Body目录再次发布快照: %+v %v", localManifest, err)
	}
	if err = installed.Close(h.ctx); err != nil {
		t.Fatalf("关闭已安装副本以验证重开: %v", err)
	}
	reopened, err := openAuthorizedOwnerFixture(t, Options{DataDir: installed.options.DataDir, Identity: installed.identity, ManualTicks: true, Transport: h.transport})
	if err != nil {
		t.Fatalf("安装后的副本重开失败: %v", err)
	}
	h.nodes[lagging] = reopened
	if body, readErr := reopened.ReadBody(h.ctx, post.EntryID); readErr != nil || string(body) != "abc" {
		t.Fatalf("发布并重开后快照后正文不可读: %q %v", body, readErr)
	}
}
