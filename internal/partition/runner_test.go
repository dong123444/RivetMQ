package partition

import (
	"context"
	"errors"
	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/storage"
	"go.etcd.io/raft/v3/raftpb"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func runnerIdentity(ids []uint64, rid uint64) storage.Identity {
	return storage.Identity{FormatVersion: 1, Scope: logcodec.Scope{ClusterUID: "c", QueueUID: "q", OwnerGroupUID: "g", PartitionUID: "p"}, ReplicaID: rid, InitialPeers: ids, DevelopmentSingleNode: len(ids) == 1}
}

func TestAbandonPendingCannotBypassDisabledEpochGate(t *testing.T) {
	g := newRuntimeGuard(&testMonoClock{}, time.Second)
	done := make(chan Outcome, 1)
	origin := logcodec.Origin{ReplicaID: 1, RunID: [16]byte{1}, Sequence: 1}
	r := &Runner{runtime: g, pending: map[logcodec.Origin]pendingProposal{origin: {done: done}}, timerPending: make(map[string]logcodec.Origin)}
	g.gate.Lock()
	returned := make(chan struct{})
	go func() { r.abandonPending(); close(returned) }()
	select {
	case <-done:
		g.gate.Unlock()
		t.Fatal("未获得epoch门禁就发布结果")
	case <-time.After(20 * time.Millisecond):
	}
	// 在短gate内模拟watchdog已经完成停用，释放后迟到调用不得输出。
	g.enabled.Store(false)
	g.version.Add(1)
	g.gate.Unlock()
	select {
	case <-returned:
	case <-time.After(time.Second):
		t.Fatal("停用后调用未退出")
	}
	select {
	case <-done:
		t.Fatal("停用后仍发布结果")
	default:
	}
}

func TestCommittedViewPublishAndRefreshNeverReadNative(t *testing.T) {
	id := runnerIdentity([]uint64{1}, 1)
	root := t.TempDir()
	writeCapabilityWAL(t, root, id, true, false, false)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var armed atomic.Bool
	var native atomic.Int32
	r, err := openAuthorizedOwnerFixture(t, Options{DataDir: root, Identity: id, ManualTicks: true, Hook: func(point storage.Point) error {
		if armed.Load() && (point == "before_state_meta_read" || point == "before_state_task_visit") {
			native.Add(1)
			return &storage.Fault{Code: storage.FaultIO, Cause: errors.New("owner状态原生读取")}
		}
		return nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close(ctx)
	if err := r.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	armed.Store(true)
	if err := r.Read(ctx, func(queue.ReadView) error {
		if err := r.refreshLeader(); err != nil {
			return err
		}
		r.publish()
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := r.Read(ctx, func(queue.ReadView) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if native.Load() != 0 || !r.Status().Enabled || r.Status().Available != 1 {
		t.Fatal("publish/refresh回退到原生读取", native.Load(), r.Status().Fault)
	}
}

func TestRetentionIdleTickReusesWindows(t *testing.T) {
	id := runnerIdentity([]uint64{1}, 1)
	root := t.TempDir()
	writeCapabilityWAL(t, root, id, true, false, false)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var reads atomic.Int32
	r, err := openAuthorizedOwnerFixture(t, Options{DataDir: root, Identity: id, ManualTicks: true, Hook: func(point storage.Point) error {
		if point == "before_state_read" {
			reads.Add(1)
		}
		return nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close(ctx)
	if err := r.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	if err := r.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	warm := reads.Load()
	index := r.Status().Applied
	for i := 0; i < 3; i++ {
		if err := r.Tick(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if r.Status().Applied != index || reads.Load() != warm {
		t.Fatal("同水位保留期重复原生读取", warm, reads.Load())
	}
	if err := r.Read(ctx, func(queue.ReadView) error { return r.node.Propose(nil) }); err != nil {
		t.Fatal(err)
	}
	before := reads.Load()
	if err := r.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	if reads.Load() != before+4 {
		t.Fatal("提交后未刷新三流和元数据", before, reads.Load())
	}
}

func TestCooldownOwnerSkipsEmptyWindowAfterCommit(t *testing.T) {
	id := runnerIdentity([]uint64{1}, 1)
	root := t.TempDir()
	writeCapabilityWAL(t, root, id, true, false, false)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var scans atomic.Int32
	r, err := openAuthorizedOwnerFixture(t, Options{DataDir: root, Identity: id, ManualTicks: true, Hook: func(point storage.Point) error {
		if point == "before_state_task_visit" {
			scans.Add(1)
		}
		return nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close(ctx)
	if err := r.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	if err := r.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	warm := scans.Load()
	if warm != 0 {
		t.Fatal("空死信窗口不应扫描任务表", warm)
	}
	applied := r.Status().Applied
	for i := 0; i < 3; i++ {
		if err := r.Tick(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if r.Status().Applied != applied || scans.Load() != warm {
		t.Fatal("同水位Tick重复全表扫描", warm, scans.Load(), applied, r.Status().Applied)
	}
	// 真实提交推进水位，但已提交计数仍证明没有冷却候选。
	if err := r.Read(ctx, func(queue.ReadView) error { return r.node.Propose(nil) }); err != nil {
		t.Fatal(err)
	}
	if err := r.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	if r.Status().Applied <= applied || scans.Load() != warm {
		t.Fatal("提交后空死信窗口错误地扫描了任务表", scans.Load(), warm, applied, r.Status().Applied)
	}
}

func TestCommittedViewOwnerReadyAfterCommitFailure(t *testing.T) {
	for _, point := range []storage.Point{storage.BeforeDBCommit, storage.AfterDBCommit} {
		t.Run(string(point), func(t *testing.T) {
			id := runnerIdentity([]uint64{1}, 1)
			target := capabilityWALInput(id).Target
			gate, session := partitionGateFixture(t, target, meta.AuthorityData)
			var armed atomic.Bool
			cause := errors.New("受控提交窗口故障")
			ctx, r := openPartitionServiceRunner(t, id, target, gate, nil, nil, func(p storage.Point) error {
				if p == point && armed.Swap(false) {
					return cause
				}
				return nil
			})
			before := r.Status()
			armed.Store(true)
			_, err := r.ProposeAuthorized(ctx, session, queue.Command{Kind: queue.CmdPublish, QueueUID: "q", PartitionUID: "p", Publish: &queue.PublishInput{Envelope: queue.MessageEnvelope{Metadata: queue.EnvelopeMetadata{MessageID: "failed-window"}, Body: []byte("second")}}})
			if !errors.Is(err, ErrUnknown) {
				t.Fatal("已接纳故障未返回未知", err)
			}
			durable, e := r.state.Meta()
			if e != nil {
				t.Fatal(e)
			}
			m, c, e := r.state.CommittedView()
			if e != nil || m.AppliedIndex != durable.AppliedIndex {
				t.Fatal("故障后事实不匹配真实DB", e)
			}
			wantIndex, wantAvailable := before.Applied, uint64(1)
			if point == storage.AfterDBCommit {
				wantIndex++
				wantAvailable = 2
			}
			status := r.Status()
			if m.AppliedIndex != wantIndex || c.Available != wantAvailable || status.Applied != wantIndex || status.Available != wantAvailable || status.Ready || status.Enabled {
				t.Fatal("故障窗口事实或Ready不符", m.AppliedIndex, c.Available, status.Applied, status.Ready, status.Enabled)
			}
		})
	}
}

func TestAdmittedIOFailureReturnsUnknownAndRecoveryKeepsCommit(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	root := t.TempDir()
	id := runnerIdentity([]uint64{1}, 1)
	armed := false
	failure := errors.New("提交之后的测试故障")
	r, err := openAuthorizedOwnerFixture(t, Options{DataDir: root, Identity: id, ManualTicks: true, Hook: func(p storage.Point) error {
		if armed && p == storage.AfterDBCommit {
			return failure
		}
		return nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	if err = r.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	entryID := queue.EntryID{PartitionUID: id.Scope.PartitionUID, Position: queue.Position{Index: r.Status().Applied + 1}}
	armed = true
	p, err := proposeFixtureCommand(r, ctx, runnerPublish())
	if p.Origin.Sequence == 0 || !errors.Is(err, ErrUnknown) || !errors.Is(err, failure) {
		t.Errorf("已接纳且提交之后未报告结果未知: %+v %v", p, err)
	}
	if err = r.Close(ctx); err != nil {
		t.Fatal(err)
	}
	reopened, err := openAuthorizedOwnerFixture(t, Options{DataDir: root, Identity: id, ManualTicks: true})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close(ctx)
	if body, err := reopened.ReadBody(ctx, entryID); err != nil || string(body) != "abc" {
		t.Fatalf("结果未知的实际提交未恢复: %q %v", body, err)
	}
}

type blockedLog struct {
	underlying       storage.RaftLogStore
	entered, release chan struct{}
	once             sync.Once
}

func (s *blockedLog) Persist(hs raftpb.HardState, entries []raftpb.Entry) error {
	if err := s.underlying.Persist(hs, entries); err != nil {
		return err
	}
	s.once.Do(func() { close(s.entered); <-s.release })
	return nil
}
func (s *blockedLog) Close() error { return s.underlying.Close() }
func TestReadyPersistenceConfirmationPrecedesSendApplyCompletion(t *testing.T) {
	h := newAuthorizedHarness(t, []uint64{1, 2, 3}, nil)
	defer h.close(t)
	r := h.leader(t)
	before := r.Status()
	log := &blockedLog{underlying: r.log, entered: make(chan struct{}), release: make(chan struct{})}
	r.log = log
	type answer struct {
		p   Proposal
		err error
	}
	returned := make(chan answer, 1)
	go func() { p, err := proposeFixtureCommand(r, h.ctx, runnerPublish()); returned <- answer{p, err} }()
	select {
	case <-log.entered:
	case <-h.ctx.Done():
		t.Fatal("未到持久化确认边界")
	}
	h.transport.mu.Lock()
	queued := len(h.transport.messages)
	h.transport.mu.Unlock()
	if queued != 0 {
		t.Fatal("持久化尚未确认就发送消息")
	}
	if r.Status().Applied != before.Applied {
		t.Fatal("尚未确认就应用")
	}
	select {
	case reply := <-returned:
		t.Fatalf("尚未确认就返回提交路径: %+v", reply)
	default:
	}
	close(log.release)
	var reply answer
	select {
	case reply = <-returned:
	case <-h.ctx.Done():
		t.Fatal("持久化释放未返回")
	}
	if reply.err != nil {
		t.Fatal(reply.err)
	}
	h.pump(t)
	select {
	case out := <-reply.p.Done:
		if out.Err != nil {
			t.Fatal(out.Err)
		}
	default:
		t.Fatal("quorum后仍未完成")
	}
}

func TestCompletionCancellationDoesNotUndoCommittedCommand(t *testing.T) {
	h := newAuthorizedHarness(t, []uint64{1, 2, 3}, nil)
	defer h.close(t)
	r := h.leader(t)
	ctx, cancel := context.WithCancel(h.ctx)
	p, err := proposeFixtureCommand(r, ctx, runnerPublish())
	if err != nil {
		t.Fatal(err)
	}
	cancel()
	h.pump(t)
	select {
	case out := <-p.Done:
		if !errors.Is(out.Err, ErrUnknown) {
			t.Fatalf("取消未标Unknown: %+v", out)
		}
	default:
		t.Fatal("取消使completion丢失")
	}
	id := queue.EntryID{PartitionUID: "p", Position: queue.Position{Index: r.Status().Applied}}
	if body, err := r.ReadBody(h.ctx, id); err != nil || string(body) != "abc" {
		t.Fatalf("取消撤销提交: %q %v", body, err)
	}
}

func TestAdmissionRejectsFollowerForwardingAndStoppedEpoch(t *testing.T) {
	h := newAuthorizedHarness(t, []uint64{1, 2, 3}, nil)
	defer h.close(t)
	leader := h.leader(t)
	command := queue.Command{Kind: queue.CmdACK, QueueUID: "q", PartitionUID: "p", EntryID: queue.EntryID{PartitionUID: "p", Position: queue.Position{Index: 5}}, ACK: &queue.ACKInput{}}
	for _, r := range h.nodes {
		if r != leader {
			if _, err := proposeFixtureCommand(r, h.ctx, command); !errors.Is(err, ErrNotLeader) {
				t.Fatalf("follower接纳: %v", err)
			}
		}
	}
	if err := leader.Step(h.ctx, raftpb.Message{Type: raftpb.MsgProp, From: 2, To: leader.identity.ReplicaID}); !errors.Is(err, ErrNotAdmitted) {
		t.Fatal("转发未拒绝", err)
	}
	leader.runtime.disable(storage.FaultStopped)
	if _, err := proposeFixtureCommand(leader, h.ctx, command); !errors.Is(err, ErrStopped) {
		t.Fatal("停用仍接纳", err)
	}
}

func TestRF1ZeroTokenClaimACKAndUnreadCompletion(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	r, err := openAuthorizedOwnerFixture(t, Options{DataDir: t.TempDir(), Identity: runnerIdentity([]uint64{1}, 1), ManualTicks: true})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close(ctx)
	if err = r.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		if err = r.Tick(ctx); err != nil {
			t.Fatal(err)
		}
		if err = r.Read(ctx, func(queue.ReadView) error { return nil }); err != nil {
			t.Fatal(err)
		}
		if status := r.Status(); status.Available != 0 || status.Leased != 0 || status.RetryPending != 0 || status.DLQ != 0 || status.Completed != 0 || status.Discarded != 0 || status.Terminal != 0 {
			t.Fatalf("空闲Tick/Read改变任务计数: %+v", status)
		}
	}
	p, err := proposeFixtureCommand(r, ctx, runnerPublish())
	if err != nil {
		t.Fatal(err)
	}
	out := <-p.Done
	id := out.Result.EntryID
	if status := r.Status(); status.Available != 1 || status.Leased != 0 || status.Completed != 0 || status.Terminal != 0 {
		t.Fatalf("真实Publish后计数未更新: %+v", status)
	}
	cmd := queue.Command{Kind: queue.CmdClaim, QueueUID: "q", PartitionUID: "p", EntryID: id, Claim: &queue.ClaimInput{ExpectedReadySequence: id.Position, LeaseDuration: queue.DefaultTaskPolicy(1).LeaseDuration}}
	p, err = proposeFixtureCommand(r, ctx, cmd)
	if err != nil {
		t.Fatal(err)
	}
	if out = <-p.Done; out.Err != nil || out.Result.Code != queue.CodeApplied || r.Status().ActiveTimers != 1 || r.Status().Available != 0 || r.Status().Leased != 1 {
		t.Fatalf("零token Claim失败: %+v status%+v", out, r.Status())
	}
	cmd.Kind = queue.CmdACK
	cmd.Claim = nil
	cmd.ACK = &queue.ACKInput{}
	if _, err = proposeFixtureCommand(r, ctx, cmd); err != nil {
		t.Fatal(err)
	}
	if _, err = proposeFixtureCommand(r, ctx, runnerPublish()); err != nil {
		t.Fatal(err)
	}
	if r.Status().ActiveTimers != 0 || r.Status().Terminal != 1 || r.Status().Completed != 1 || r.Status().Discarded != 0 {
		t.Fatalf("ACK未取消timer: %+v", r.Status())
	}
	statusCopy := r.Status()
	statusCopy.Available, statusCopy.Leased, statusCopy.Completed, statusCopy.Terminal = 99, 99, 99, 99
	if err = r.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	if err = r.Read(ctx, func(queue.ReadView) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if status := r.Status(); status.Available != 1 || status.Leased != 0 || status.Completed != 1 || status.Terminal != 1 {
		t.Fatalf("修改返回的Status副本污染了后续任务计数: %+v", status)
	}
}

func TestRF1RealTimerCommitsExpiryAndFinalDLQ(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	clock := &testMonoClock{}
	r, err := openAuthorizedOwnerFixture(t, Options{DataDir: t.TempDir(), Identity: runnerIdentity([]uint64{1}, 1), ManualTicks: true, Clock: clock})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close(ctx)
	if err = r.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	pub := runnerPublish()
	pub.Publish.Policy.MaxDeliveryAttempts = 1
	pub.Publish.Policy.LeaseDuration = 5 * time.Second
	p, err := proposeFixtureCommand(r, ctx, pub)
	if err != nil {
		t.Fatal(err)
	}
	id := (<-p.Done).Result.EntryID
	claim := queue.Command{Kind: queue.CmdClaim, QueueUID: "q", PartitionUID: "p", EntryID: id, Claim: &queue.ClaimInput{ExpectedReadySequence: id.Position, TokenHash: queue.TokenHash{4}, LeaseDuration: 5 * time.Second}}
	if _, err = proposeFixtureCommand(r, ctx, claim); err != nil {
		t.Fatal(err)
	}
	clock.tick.Store(int64(4999 * time.Millisecond))
	if err = r.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	if r.Status().Leased != 1 {
		t.Fatal("冻结周期未满已到期")
	}
	clock.tick.Store(int64(5 * time.Second))
	if err = r.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	if r.Status().DLQ != 1 || r.Status().ActiveTimers != 0 {
		t.Fatalf("到期没有提交DLQ: %+v", r.Status())
	}
}

type blockedSink struct {
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (s *blockedSink) Emit(Event) { s.once.Do(func() { close(s.entered) }); <-s.release }
func TestTelemetryBlockedSinkDoesNotBlockCommitAndCloseWaits(t *testing.T) {
	sink := &blockedSink{entered: make(chan struct{}), release: make(chan struct{})}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	r, err := openAuthorizedOwnerFixture(t, Options{DataDir: t.TempDir(), Identity: runnerIdentity([]uint64{1}, 1), ManualTicks: true, EventSink: sink})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close(ctx)
	if err = r.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case <-sink.entered:
	case <-ctx.Done():
		t.Fatal("sink未阻塞")
	}
	for count := 0; count < 520; count++ {
		enqueueEvent(r.events, Event{Kind: "测试填满"})
	}
	p, err := proposeFixtureCommand(r, ctx, runnerPublish())
	if err != nil {
		t.Fatal(err)
	}
	select {
	case outcome := <-p.Done:
		if outcome.Err != nil {
			t.Fatal(outcome.Err)
		}
	case <-ctx.Done():
		t.Fatal("遥测阻塞拖住提交")
	}
	if r.Status().DroppedEvents == 0 || r.Status().LastBodyAppend <= 0 {
		t.Fatalf("观测字段缺失: %+v", r.Status())
	}
	short, stop := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer stop()
	if err = r.Close(short); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("阻塞worker被假关闭: %v", err)
	}
	if d, err := storage.OpenDirectory(r.options.DataDir, r.identity); err == nil {
		_ = d.Close()
		t.Fatal("worker未退出即释放目录锁")
	}
	close(sink.release)
	if err = r.Close(ctx); err != nil {
		t.Fatal(err)
	}
}
func TestWatchdogLateDBCommitCannotCompleteOrReleaseGuard(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	clock := &testMonoClock{}
	entered := make(chan struct{})
	release := make(chan struct{})
	var armed atomic.Bool
	var once sync.Once
	hook := func(point storage.Point) error {
		if armed.Load() && point == storage.AfterDBCommit {
			once.Do(func() { close(entered) })
			<-release
		}
		return nil
	}
	r, err := openAuthorizedOwnerFixture(t, Options{DataDir: t.TempDir(), Identity: runnerIdentity([]uint64{1}, 1), ManualTicks: true, Clock: clock, Hook: hook})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close(ctx)
	if err = r.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	entryID := queue.EntryID{PartitionUID: r.identity.Scope.PartitionUID, Position: queue.Position{Index: r.Status().Applied + 1}}
	armed.Store(true)
	type answer struct {
		p   Proposal
		err error
	}
	done := make(chan answer, 1)
	go func() { p, err := proposeFixtureCommand(r, ctx, runnerPublish()); done <- answer{p, err} }()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("未到DB提交后窗口")
	}
	old := r.Status().Epoch
	clock.tick.Store(int64(4 * time.Second))
	r.runtime.check()
	if r.Status().Enabled || r.Status().Epoch == old || r.Status().Fault != storage.FaultApply {
		t.Fatalf("watchdog被IO挡住: %+v", r.Status())
	}
	short, stop := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer stop()
	if err = r.Close(short); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("IO未退出却关闭成功: %v", err)
	}
	if d, err := storage.OpenDirectory(r.options.DataDir, r.identity); err == nil {
		_ = d.Close()
		t.Fatal("IO未退出即释放guard")
	}
	close(release)
	var result answer
	select {
	case result = <-done:
	case <-ctx.Done():
		t.Fatal("迟到IO未退出")
	}
	if result.p.Done != nil {
		select {
		case out := <-result.p.Done:
			t.Fatalf("迟到提交发布completion: %+v", out)
		default:
		}
	}
	if err = r.Close(ctx); err != nil {
		t.Fatal(err)
	}
	reopened, err := openAuthorizedOwnerFixture(t, Options{DataDir: r.options.DataDir, Identity: r.identity, ManualTicks: true})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close(ctx)
	if err = reopened.Read(ctx, func(v queue.ReadView) error {
		_, ok := v.Task(entryID)
		if !ok {
			return errors.New("真实提交事实假回滚")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
func runnerPublish() queue.Command {
	return queue.Command{Kind: queue.CmdPublish, QueueUID: "q", PartitionUID: "p", Publish: &queue.PublishInput{Envelope: queue.MessageEnvelope{Metadata: queue.EnvelopeMetadata{MessageID: "m"}, Body: []byte("abc")}, Policy: queue.DefaultTaskPolicy(1)}}
}
func TestRF1CommitApplyAndReopen(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	root := t.TempDir()
	opts := Options{DataDir: root, Identity: runnerIdentity([]uint64{1}, 1), ManualTicks: true}
	r, err := openAuthorizedOwnerFixture(t, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close(ctx)
	if err = r.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	if !r.Status().Ready {
		t.Fatalf("Leader未准备: %+v", r.Status())
	}
	p, err := proposeFixtureCommand(r, ctx, runnerPublish())
	if err != nil {
		t.Fatal(err)
	}
	var got Outcome
	select {
	case got = <-p.Done:
	case <-ctx.Done():
		t.Fatal("提交未完成")
	}
	if got.Err != nil || got.Result.Code != queue.CodeApplied {
		t.Fatalf("错误完成: %+v", got)
	}
	if data, err := r.ReadBody(ctx, got.Result.EntryID); err != nil || string(data) != "abc" {
		t.Fatalf("正文缺失: %q %v", data, err)
	}
	if err = r.Close(ctx); err != nil {
		t.Fatal(err)
	}
	r, err = openAuthorizedOwnerFixture(t, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close(ctx)
	if data, err := r.ReadBody(ctx, got.Result.EntryID); err != nil || string(data) != "abc" {
		t.Fatalf("重开正文缺失: %q %v", data, err)
	}
}
