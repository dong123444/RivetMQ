package partition

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/storage"
)

func TestBatchPublishOneIndexOrdinals(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	r, err := openAuthorizedOwnerFixture(t, Options{
		DataDir:     t.TempDir(),
		Identity:    runnerIdentity([]uint64{1}, 1),
		ManualTicks: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		closeCtx, closeCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer closeCancel()
		if err := r.Close(closeCtx); err != nil {
			t.Errorf("关闭 RF1 runner 失败：%v", err)
		}
	}()
	if err := r.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	if !r.Status().Ready {
		t.Fatalf("RF1 Leader 尚未 Ready：%+v", r.Status())
	}

	command := queue.BatchCommand{
		Kind:         queue.CmdPublishBatch,
		QueueUID:     "q",
		PartitionUID: "p",
		Publish: &queue.PublishBatchInput{
			Policy: queue.DefaultTaskPolicy(1),
			Envelopes: []queue.MessageEnvelope{
				{Metadata: queue.EnvelopeMetadata{MessageID: "batch-a"}, Body: []byte("a")},
				{Metadata: queue.EnvelopeMetadata{MessageID: "batch-b"}, Body: []byte("b")},
			},
		},
	}
	proposal, err := proposeFixtureBatch(r, ctx, command)
	if err != nil {
		t.Fatalf("Ready 后合法双 Publish 批次应被接纳：%v", err)
	}
	if proposal.Origin.Sequence == 0 || proposal.Done == nil {
		t.Fatalf("批次提议缺少 origin 或 completion：%+v", proposal)
	}

	var outcome BatchOutcome
	select {
	case outcome = <-proposal.Done:
	case <-ctx.Done():
		t.Fatal("批次没有完成")
	}
	if outcome.Err != nil {
		t.Fatal(outcome.Err)
	}
	if len(outcome.Result.Items) != 2 {
		t.Fatalf("应返回两项结果，实际为 %d", len(outcome.Result.Items))
	}
	index := outcome.Result.Items[0].EntryID.Position.Index
	if index == 0 {
		t.Fatal("批次结果缺少 Raft index")
	}
	for i, result := range outcome.Result.Items {
		want := queue.Position{Index: index, Ordinal: uint32(i)}
		if result.Code != queue.CodeApplied || result.EntryID.Position != want || result.AppliedPosition != want {
			t.Fatalf("第 %d 项位置或结果错误：%+v，期望位置 %+v", i, result, want)
		}
	}
}

func testBatchPublish(ids ...string) queue.BatchCommand {
	envelopes := make([]queue.MessageEnvelope, 0, len(ids))
	for _, id := range ids {
		envelopes = append(envelopes, queue.MessageEnvelope{Metadata: queue.EnvelopeMetadata{MessageID: id}, Body: []byte(id)})
	}
	return queue.BatchCommand{Kind: queue.CmdPublishBatch, QueueUID: "q", PartitionUID: "p", Publish: &queue.PublishBatchInput{Policy: queue.DefaultTaskPolicy(1), Envelopes: envelopes}}
}

func waitBatchPendingCount(t *testing.T, runner *Runner, want uint64) Status {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		status := runner.Status()
		if status.PendingProposals == want {
			return status
		}
		time.Sleep(time.Millisecond)
	}
	status := runner.Status()
	t.Fatalf("owner状态未收敛到pending=%d：%+v", want, status)
	return Status{}
}

func TestBatchPublish32ItemsShareIndexAndRetainEveryBody(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	r, err := openAuthorizedOwnerFixture(t, Options{DataDir: t.TempDir(), Identity: runnerIdentity([]uint64{1}, 1), ManualTicks: true})
	if err != nil {
		t.Fatal(err)
	}
	defer closeBatchTestRunner(t, r)
	if err := r.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	ids := make([]string, 32)
	wantBodies := make(map[string]bool, len(ids))
	for i := range ids {
		ids[i] = fmt.Sprintf("rf1-item-%02d", i)
		wantBodies[ids[i]] = true
	}
	proposal, err := proposeFixtureBatch(r, ctx, testBatchPublish(ids...))
	if err != nil {
		t.Fatal(err)
	}
	var outcome BatchOutcome
	select {
	case outcome = <-proposal.Done:
	case <-ctx.Done():
		t.Fatal("32项批次未完成")
	}
	if outcome.Err != nil || len(outcome.Result.Items) != 32 {
		t.Fatalf("32项批次结果不完整：items=%d err=%v", len(outcome.Result.Items), outcome.Err)
	}
	index := outcome.Result.Items[0].EntryID.Position.Index
	for i, result := range outcome.Result.Items {
		want := queue.Position{Index: index, Ordinal: uint32(i)}
		if result.Code != queue.CodeApplied || result.EntryID.Position != want || result.AppliedPosition != want {
			t.Fatalf("第%d项位置或结果错误：got=%+v want=%+v", i, result, want)
		}
		body, readErr := r.ReadBody(ctx, result.EntryID)
		if readErr != nil || string(body) != ids[i] {
			t.Fatalf("ordinal %d正文/BodyRef错误：body=%q err=%v want=%q", i, body, readErr, ids[i])
		}
		delete(wantBodies, string(body))
	}
	if len(wantBodies) != 0 {
		t.Fatalf("以下批次正文缺失：%v", wantBodies)
	}
}

func TestBatchRuntimeEpochChangeCompletesPendingAsUnknown(t *testing.T) {
	h := newAuthorizedHarness(t, []uint64{1, 2, 3}, nil)
	defer func() {
		if h.cancel != nil {
			h.close(t)
		}
	}()
	leader := h.leader(t)
	for id := range h.nodes {
		if id != leader.identity.ReplicaID {
			h.setLink(leader.identity.ReplicaID, id, false)
			h.setLink(id, leader.identity.ReplicaID, false)
		}
	}
	proposal, err := proposeFixtureBatch(leader, h.ctx, testBatchPublish("epoch-pending"))
	if err != nil {
		t.Fatal(err)
	}
	if leader.batchPendingBytes == 0 {
		t.Fatal("epoch变化前缺少已接纳批次预算")
	}
	advanced := make(chan error, 1)
	readResult := make(chan error, 1)
	go func() {
		readResult <- leader.Read(h.ctx, func(queue.ReadView) error {
			_, advanceErr := leader.advanceSnapshotEpoch(leader.runtime.epoch())
			advanced <- advanceErr
			return advanceErr
		})
	}()
	select {
	case err := <-advanced:
		if err != nil {
			t.Fatal(err)
		}
	case <-h.ctx.Done():
		t.Fatal("owner安全点没有推进runtime epoch")
	}
	select {
	case <-readResult:
	case <-h.ctx.Done():
		t.Fatal("epoch内存门禁调用未结束")
	}
	select {
	case outcome := <-proposal.Done:
		if !errors.Is(outcome.Err, ErrUnknown) {
			t.Fatalf("runtime epoch变化应对旧代pending返回UNKNOWN：%+v", outcome)
		}
	case <-h.ctx.Done():
		t.Fatal("runtime epoch变化未收敛pending批次")
	}
	status := waitBatchPendingCount(t, leader, 0)
	if leader.batchPendingBytes != 0 {
		t.Fatalf("runtime epoch变化后未释放批次预算：bytes=%d status=%+v", leader.batchPendingBytes, status)
	}
}

func TestBatchWatchdogDisablesAfterCommitButWaitsForNativeIO(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	clock := &testMonoClock{}
	entered, release := make(chan struct{}), make(chan struct{})
	var armed atomic.Bool
	var releaseOnce sync.Once
	unlock := func() { releaseOnce.Do(func() { close(release) }) }
	var enteredOnce sync.Once
	r, err := openAuthorizedOwnerFixture(t, Options{DataDir: t.TempDir(), Identity: runnerIdentity([]uint64{1}, 1), ManualTicks: true, Clock: clock, Hook: func(point storage.Point) error {
		if armed.Load() && point == storage.AfterDBCommit {
			enteredOnce.Do(func() { close(entered) })
			<-release
		}
		return nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	closed := false
	defer func() {
		unlock()
		if !closed {
			closeCtx, stop := context.WithTimeout(context.Background(), 10*time.Second)
			defer stop()
			if err := r.Close(closeCtx); err != nil {
				t.Errorf("关闭watchdog批次runner：%v", err)
			}
		}
	}()
	if err := r.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	armed.Store(true)
	type answer struct {
		proposal BatchProposal
		err      error
	}
	result := make(chan answer, 1)
	go func() {
		proposal, proposeErr := proposeFixtureBatch(r, ctx, testBatchPublish("watchdog-native-io"))
		result <- answer{proposal: proposal, err: proposeErr}
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("批次未进入DB提交后的native IO边界")
	}
	oldEpoch := r.Status().Epoch
	clock.tick.Store(int64(4 * time.Second))
	deadline := time.Now().Add(2 * time.Second)
	for r.runtime.enabled.Load() && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if status := r.Status(); status.Enabled || status.Epoch == oldEpoch || status.Fault != storage.FaultApply {
		t.Fatalf("watchdog未在native IO期间停用epoch：%+v", status)
	}
	short, stop := context.WithTimeout(context.Background(), 20*time.Millisecond)
	if err := r.Close(short); !errors.Is(err, context.DeadlineExceeded) {
		stop()
		t.Fatalf("native IO尚未结束时Close未超时：%v", err)
	}
	stop()
	select {
	case got := <-result:
		t.Fatalf("watchdog停用时native IO仍阻塞，ProposeBatch提前返回：%+v", got)
	default:
	}
	if d, err := storage.OpenDirectory(r.options.DataDir, r.identity); err == nil {
		_ = d.Close()
		t.Fatal("watchdog停用但native IO未结束时提前释放目录guard")
	}
	unlock()
	var got answer
	select {
	case got = <-result:
	case <-ctx.Done():
		t.Fatal("native IO结束后batch请求未收敛")
	}
	if got.proposal.Done == nil || !errors.Is(got.err, ErrUnknown) {
		t.Fatalf("watchdog停用后应将已接纳批次返回UNKNOWN：proposal=%+v err=%v", got.proposal, got.err)
	}
	select {
	case outcome := <-got.proposal.Done:
		if !errors.Is(outcome.Err, ErrUnknown) {
			t.Fatalf("watchdog停用后批次完成不是UNKNOWN：%+v", outcome)
		}
	case <-ctx.Done():
		t.Fatal("watchdog停用后typed completion未完成")
	}
	status := waitBatchPendingCount(t, r, 0)
	if r.batchPendingBytes != 0 {
		t.Fatalf("watchdog停用后未释放pending帧预算：bytes=%d status=%+v", r.batchPendingBytes, status)
	}
	if err := r.Close(ctx); err != nil {
		t.Fatal(err)
	}
	closed = true
}

func TestBatchRF3ReplicatesAndSurvivesLeaderCutoverAndReopen(t *testing.T) {
	h := newAuthorizedHarness(t, []uint64{1, 2, 3}, nil)
	defer func() {
		if h.cancel != nil {
			h.close(t)
		}
	}()
	leader := h.leader(t)
	proposal, err := proposeFixtureBatch(leader, h.ctx, testBatchPublish("rf3-a", "rf3-b"))
	if err != nil {
		t.Fatal(err)
	}
	h.pump(t)
	var outcome BatchOutcome
	select {
	case outcome = <-proposal.Done:
	case <-h.ctx.Done():
		t.Fatal("RF3 批次未完成")
	}
	if outcome.Err != nil || len(outcome.Result.Items) != 2 {
		t.Fatalf("RF3 批次结果不完整：%+v", outcome)
	}
	for i, result := range outcome.Result.Items {
		want := queue.Position{Index: outcome.Result.Items[0].EntryID.Position.Index, Ordinal: uint32(i)}
		if result.EntryID.Position != want || result.AppliedPosition != want {
			t.Fatalf("RF3 第 %d 项位置错误：%+v，期望 %+v", i, result, want)
		}
		wantBody := "rf3-a"
		if i == 1 {
			wantBody = "rf3-b"
		}
		for id, replica := range h.nodes {
			body, readErr := replica.ReadBody(h.ctx, result.EntryID)
			if readErr != nil || string(body) != wantBody {
				t.Fatalf("副本%d第%d项正文错误：%q %v", id, i, body, readErr)
			}
		}
	}

	oldLeader := leader.identity.ReplicaID
	for id := range h.nodes {
		if id != oldLeader {
			h.setLink(oldLeader, id, false)
			h.setLink(id, oldLeader, false)
		}
	}
	oldCtx, cancelOld := context.WithCancel(h.ctx)
	oldProposal, err := proposeFixtureBatch(leader, oldCtx, testBatchPublish("old-leader-unconfirmed"))
	if err != nil {
		cancelOld()
		t.Fatalf("隔离中的旧leader应可接纳本地但未确认批次：%v", err)
	}
	var next *Runner
	for i := 0; i < 100 && next == nil; i++ {
		for id, replica := range h.nodes {
			if id != oldLeader {
				if err := replica.Tick(h.ctx); err != nil {
					t.Fatal(err)
				}
			}
		}
		h.pump(t)
		for id, replica := range h.nodes {
			if id != oldLeader && replica.Status().Ready {
				next = replica
			}
		}
	}
	if next == nil {
		t.Fatal("RF3 多数派未切主")
	}
	for id := range h.nodes {
		h.setLink(oldLeader, id, true)
		h.setLink(id, oldLeader, true)
	}
	for i := 0; i < 3; i++ {
		if err := next.Tick(h.ctx); err != nil {
			t.Fatal(err)
		}
		h.pump(t)
		if err := leader.Tick(h.ctx); err != nil {
			t.Fatal(err)
		}
		h.pump(t)
	}
	cancelOld()
	select {
	case oldOutcome := <-oldProposal.Done:
		if !errors.Is(oldOutcome.Err, ErrUnknown) {
			t.Fatalf("切主后旧leader未确认批次应返回UNKNOWN：%+v", oldOutcome)
		}
	case <-h.ctx.Done():
		t.Fatal("旧leader未确认批次没有在取消后收敛")
	}
	if _, err := proposeFixtureBatch(leader, h.ctx, testBatchPublish("old-leader")); !errors.Is(err, ErrNotLeader) && !errors.Is(err, ErrMetadataUnavailable) {
		t.Fatalf("旧 leader 未拒绝批次：%v", err)
	}

	roots := make(map[uint64]string, len(h.nodes))
	for id, replica := range h.nodes {
		roots[id] = replica.options.DataDir
	}
	h.close(t)
	h.cancel = nil
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	for _, id := range []uint64{1, 2, 3} {
		reopened, openErr := openAuthorizedOwnerFixture(t, Options{DataDir: roots[id], Identity: runnerIdentity([]uint64{1, 2, 3}, id), ManualTicks: true})
		if openErr != nil {
			t.Fatalf("副本%d重开失败：%v", id, openErr)
		}
		for _, result := range outcome.Result.Items {
			body, readErr := reopened.ReadBody(ctx, result.EntryID)
			wantBody := "rf3-a"
			if result.EntryID.Position.Ordinal == 1 {
				wantBody = "rf3-b"
			}
			if readErr != nil || string(body) != wantBody {
				t.Errorf("副本%d重开后正文错误：%q %v", id, body, readErr)
			}
		}
		if closeErr := reopened.Close(ctx); closeErr != nil {
			t.Errorf("关闭重开副本%d失败：%v", id, closeErr)
		}
	}
}

func TestBatchNoQuorumCancellationWakesManualOwnerAndReleasesReservation(t *testing.T) {
	h := newAuthorizedHarness(t, []uint64{1, 2, 3}, nil)
	defer func() {
		if h.cancel != nil {
			h.close(t)
		}
	}()
	leader := h.leader(t)
	for id := range h.nodes {
		if id != leader.identity.ReplicaID {
			h.setLink(leader.identity.ReplicaID, id, false)
			h.setLink(id, leader.identity.ReplicaID, false)
		}
	}
	ctx, cancel := context.WithCancel(h.ctx)
	proposal, err := proposeFixtureBatch(leader, ctx, testBatchPublish("cancel-no-quorum"))
	if err != nil {
		cancel()
		t.Fatalf("隔离 leader 的批次应先进入本地 Raft：%v", err)
	}
	if leader.batchPendingBytes == 0 || leader.Status().PendingProposals != 1 {
		cancel()
		t.Fatalf("接纳后缺 pending 预算：bytes=%d status=%+v", leader.batchPendingBytes, leader.Status())
	}
	cancel()
	select {
	case outcome := <-proposal.Done:
		if !errors.Is(outcome.Err, ErrUnknown) {
			t.Fatalf("已接纳且无 quorum 的取消应返回 UNKNOWN：%+v", outcome)
		}
	case <-h.ctx.Done():
		t.Fatal("ManualTicks owner 未因取消唤醒")
	}
	status := waitBatchPendingCount(t, leader, 0)
	if leader.batchPendingBytes != 0 {
		t.Fatalf("取消后批次预算未恰好释放：bytes=%d status=%+v", leader.batchPendingBytes, status)
	}
}

func TestBatchCanceledUnknownKeepsAcceptedReservationUntilOwnerRelease(t *testing.T) {
	limits := PublicAdmissionLimits()
	h := newAdmissionHarness(t, []uint64{1, 2, 3}, &limits)
	defer func() {
		if h.cancel != nil {
			h.close(t)
		}
	}()
	leader := h.leader(t)
	for id := range h.nodes {
		if id != leader.identity.ReplicaID {
			h.setLink(leader.identity.ReplicaID, id, false)
			h.setLink(id, leader.identity.ReplicaID, false)
		}
	}
	ctx, cancel := context.WithCancel(h.ctx)
	proposal, err := proposeFixtureBatch(leader, ctx, testBatchPublish("cancel-retain-reservation"))
	if err != nil {
		cancel()
		t.Fatalf("隔离 leader 的批次应先进入本地 Raft：%v", err)
	}
	beforeCancel, err := readAdmissionOwnerUsage(h.ctx, leader)
	if err != nil {
		cancel()
		t.Fatalf("读取接纳前的 owner 资源失败：%v", err)
	}
	acceptedBytes := beforeCancel.bytes
	if acceptedBytes == 0 || beforeCancel.pending != 1 {
		cancel()
		t.Fatalf("接纳后缺 owner 预算：bytes=%d pending=%d", acceptedBytes, beforeCancel.pending)
	}
	cancel()
	select {
	case outcome := <-proposal.Done:
		if !errors.Is(outcome.Err, ErrUnknown) {
			t.Fatalf("已接纳且无 quorum 的取消应返回 UNKNOWN：%+v", outcome)
		}
	case <-h.ctx.Done():
		t.Fatal("ManualTicks owner 未因取消唤醒")
	}
	afterCancel, err := readAdmissionOwnerUsage(h.ctx, leader)
	if err != nil {
		t.Fatalf("读取取消后的 owner 资源失败：%v", err)
	}
	if afterCancel.pending != 1 || afterCancel.bytes != acceptedBytes {
		t.Fatalf("调用方收到UNKNOWN后，未应用提议的预算必须保留：pending=%d bytes=%d wantBytes=%d", afterCancel.pending, afterCancel.bytes, acceptedBytes)
	}
}

func TestPublicAdmissionDefaultAllows1024AcceptedProposals(t *testing.T) {
	ids := []uint64{1, 2, 3}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	h := &harness{nodes: make(map[uint64]*Runner), transport: &harnessTransport{links: make(map[[2]uint64]bool)}, ctx: ctx, cancel: cancel}
	limits := PublicAdmissionLimits()
	for _, id := range ids {
		runner, err := openAuthorizedOwnerFixture(t, Options{DataDir: t.TempDir(), Identity: runnerIdentity(ids, id), ManualTicks: true, Transport: h.transport, AdmissionLimits: &limits})
		if err != nil {
			h.close(t)
			t.Fatal(err)
		}
		h.nodes[id] = runner
	}
	defer func() {
		if h.cancel != nil {
			h.close(t)
		}
	}()
	leader := h.leader(t)
	for id := range h.nodes {
		if id != leader.identity.ReplicaID {
			h.setLink(leader.identity.ReplicaID, id, false)
			h.setLink(id, leader.identity.ReplicaID, false)
		}
	}
	proposals := make([]BatchProposal, 0, 1024)
	for i := 0; i < 819; i++ {
		proposal, err := proposeFixtureBatch(leader, h.ctx, testBatchPublish("public-default-cap"))
		if err != nil {
			t.Fatalf("公共模式应在 P1 预留之外接纳第%d个真实 P2 编码批次，已接纳%d个：%v", i+1, len(proposals), err)
		}
		proposals = append(proposals, proposal)
	}
	if _, err := proposeFixtureBatch(leader, h.ctx, testBatchPublish("public-default-cap-p2-overflow")); !errors.Is(err, ErrNotAdmitted) {
		t.Fatalf("第820个 P2 必须为 P1 预留空间而提前拒绝：%v", err)
	}
	if _, err := proposeFixtureCommand(leader, h.ctx, runnerPublish()); !errors.Is(err, ErrNotAdmitted) {
		t.Fatalf("P2 entry reserve 用尽后，single Publish 也必须被同一额度拒绝：%v", err)
	}
	if _, err := proposeFixtureCommand(leader, h.ctx, queue.Command{Kind: queue.CmdQueueFence, QueueUID: "q", PartitionUID: "p", Fence: &queue.QueueFenceInput{Epoch: 2, Mode: queue.ModePausedAll}}); err != nil {
		t.Fatalf("P2 entry reserve 用尽后，P1 single QueueFence 仍应接纳：%v", err)
	}
	for i := 0; i < 204; i++ {
		proposal, err := proposeFixtureBatch(leader, h.ctx, testBatchACK("public-default-cap-p1"))
		if err != nil {
			t.Fatalf("公共模式应接纳保留额度内第%d个真实 P1 ACK 批次：%v", i+1, err)
		}
		proposals = append(proposals, proposal)
	}
	if usage, err := readAdmissionOwnerUsage(h.ctx, leader); err != nil || usage.pending != 1024 {
		t.Fatalf("owner实际pending未到默认1024：usage=%+v err=%v", usage, err)
	}
	if _, err := proposeFixtureBatch(leader, h.ctx, testBatchACK("public-default-cap-p1-overflow")); !errors.Is(err, ErrNotAdmitted) {
		t.Fatalf("第1025个 P1 pending 应被拒绝：%v", err)
	}
}

func TestPublicP1ByteReserveSurvivesRealP2Frames(t *testing.T) {
	limits := PublicAdmissionLimits()
	limits.PendingBytes = 2 << 20
	limits.P1ReserveBytes = 512 << 10
	h := newAdmissionHarness(t, []uint64{1, 2, 3}, &limits)
	defer func() {
		if h.cancel != nil {
			h.close(t)
		}
	}()
	leader := h.leader(t)
	for id := range h.nodes {
		if id != leader.identity.ReplicaID {
			h.setLink(leader.identity.ReplicaID, id, false)
			h.setLink(id, leader.identity.ReplicaID, false)
		}
	}
	if _, err := proposeFixtureBatch(leader, h.ctx, claimBudgetBatch("large-p2-a", 700<<10)); err != nil {
		t.Fatalf("首个700KiB正文的真实P2帧应进入pending：%v", err)
	}
	if _, err := proposeFixtureBatch(leader, h.ctx, claimBudgetBatch("large-p2-b", 700<<10)); !errors.Is(err, ErrNotAdmitted) {
		t.Fatalf("第二个P2帧不能侵占512KiB P1字节reserve：%v", err)
	}
	if _, err := proposeFixtureBatch(leader, h.ctx, testBatchACK("p1-byte-reserve")); err != nil {
		t.Fatalf("P2占用后仍须可接纳P1 ACK帧：%v", err)
	}
}

func TestPublicAdmissionLagThresholdsOnOwnerProposalPath(t *testing.T) {
	limits := PublicAdmissionLimits()
	limits.SoftLagEntries, limits.SoftLagBytes = 2, 2
	limits.HardLagEntries, limits.HardLagBytes = 4, 4
	h := newAdmissionHarness(t, []uint64{1, 2, 3}, &limits)
	defer func() {
		if h.cancel != nil {
			h.close(t)
		}
	}()
	leader := h.leader(t)
	for id := range h.nodes {
		if id != leader.identity.ReplicaID {
			h.setLink(leader.identity.ReplicaID, id, false)
			h.setLink(id, leader.identity.ReplicaID, false)
		}
	}
	setAdmissionLag(t, h.ctx, leader, 2, 2)
	if _, err := proposeFixtureBatch(leader, h.ctx, testBatchPublish("soft-lag-p2")); !errors.Is(err, ErrNotAdmitted) {
		t.Fatalf("soft lag已达阈值时owner必须拒绝P2：%v", err)
	}
	if _, err := proposeFixtureBatch(leader, h.ctx, testBatchACK("soft-lag-p1")); err != nil {
		t.Fatalf("soft lag只拒绝P2，仍须允许P1控制操作：%v", err)
	}
	setAdmissionLag(t, h.ctx, leader, 4, 4)
	if _, err := proposeFixtureCommand(leader, h.ctx, queue.Command{Kind: queue.CmdQueueFence, QueueUID: "q", PartitionUID: "p", Fence: &queue.QueueFenceInput{Epoch: 2, Mode: queue.ModePausedAll}}); !errors.Is(err, ErrNotAdmitted) {
		t.Fatalf("hard lag已达阈值时owner必须拒绝外部P1 single：%v", err)
	}
}

func setAdmissionLag(t *testing.T, ctx context.Context, runner *Runner, entries, bytes uint64) {
	t.Helper()
	if err := runner.Read(ctx, func(queue.ReadView) error {
		runner.applyLagEntries = entries
		runner.applyLagBytes = bytes
		return nil
	}); err != nil {
		t.Fatalf("owner同步设置lag夹具失败：%v", err)
	}
}

func newAdmissionHarness(t *testing.T, ids []uint64, limits *AdmissionLimits, publishBudgets ...*PublishBudget) *harness {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	h := &harness{nodes: make(map[uint64]*Runner), transport: &harnessTransport{links: make(map[[2]uint64]bool)}, ctx: ctx, cancel: cancel}
	var publishBudget *PublishBudget
	if len(publishBudgets) != 0 {
		publishBudget = publishBudgets[0]
	}
	for _, id := range ids {
		runner, err := openAuthorizedOwnerFixture(t, Options{DataDir: t.TempDir(), Identity: runnerIdentity(ids, id), ManualTicks: true, Transport: h.transport, AdmissionLimits: limits, PublishBudget: publishBudget})
		if err != nil {
			h.close(t)
			t.Fatal(err)
		}
		h.nodes[id] = runner
	}
	return h
}

type admissionOwnerUsage struct {
	pending int
	bytes   uint64
}

func readAdmissionOwnerUsage(ctx context.Context, runner *Runner) (admissionOwnerUsage, error) {
	var usage admissionOwnerUsage
	err := runner.Read(ctx, func(queue.ReadView) error {
		usage.pending = len(runner.pending)
		usage.bytes = runner.batchPendingBytes
		return nil
	})
	return usage, err
}

func testBatchACK(messageID string) queue.BatchCommand {
	return queue.BatchCommand{Kind: queue.CmdACKBatch, QueueUID: "q", PartitionUID: "p", ACK: &queue.ACKBatchInput{Items: []queue.ACKBatchItem{{EntryID: queue.EntryID{PartitionUID: "p", Position: queue.Position{Index: 1}}}}}}
}

func TestBatchPendingCountLimitIsSharedAndReleasedOnce(t *testing.T) {
	h := newAuthorizedHarness(t, []uint64{1, 2, 3}, nil)
	defer func() {
		if h.cancel != nil {
			h.close(t)
		}
	}()
	leader := h.leader(t)
	for id := range h.nodes {
		if id != leader.identity.ReplicaID {
			h.setLink(leader.identity.ReplicaID, id, false)
			h.setLink(id, leader.identity.ReplicaID, false)
		}
	}
	type pending struct {
		proposal BatchProposal
		cancel   context.CancelFunc
	}
	proposals := make([]pending, 0, 256)
	for i := 0; i < 256; i++ {
		ctx, cancel := context.WithCancel(h.ctx)
		proposal, err := proposeFixtureBatch(leader, ctx, testBatchPublish("count-limit"))
		if err != nil {
			cancel()
			t.Fatalf("第%d个合法 pending 批次未接纳：%v", i, err)
		}
		proposals = append(proposals, pending{proposal: proposal, cancel: cancel})
	}
	if leader.Status().PendingProposals != 256 {
		t.Fatalf("单条/批量共享 pending 上限未达到256：%+v", leader.Status())
	}
	if _, err := proposeFixtureBatch(leader, h.ctx, testBatchPublish("over-limit")); !errors.Is(err, ErrNotAdmitted) {
		t.Fatalf("第257个 pending 未被拒绝：%v", err)
	}
	if _, err := proposeFixtureCommand(leader, h.ctx, runnerPublish()); !errors.Is(err, ErrNotAdmitted) {
		t.Fatalf("256个批次pending占满共享额度时旧single入口未拒绝：%v", err)
	}
	for _, item := range proposals {
		item.cancel()
	}
	for _, item := range proposals {
		select {
		case result := <-item.proposal.Done:
			if !errors.Is(result.Err, ErrUnknown) {
				t.Fatalf("取消 pending 未返回 UNKNOWN：%+v", result)
			}
		case <-h.ctx.Done():
			t.Fatal("pending 批次未退出")
		}
	}
	status := waitBatchPendingCount(t, leader, 0)
	if leader.batchPendingBytes != 0 {
		t.Fatalf("批量 pending 释放不完整：bytes=%d status=%+v", leader.batchPendingBytes, status)
	}
}

func TestBatchPendingFrameByteLimitUsesActualEncodedFrames(t *testing.T) {
	h := newAuthorizedHarness(t, []uint64{1, 2, 3}, nil)
	defer func() {
		if h.cancel != nil {
			h.close(t)
		}
	}()
	leader := h.leader(t)
	source, err := ownerFixtureSource(leader)
	if err != nil {
		t.Fatal(err)
	}
	for id := range h.nodes {
		if id != leader.identity.ReplicaID {
			h.setLink(leader.identity.ReplicaID, id, false)
			h.setLink(id, leader.identity.ReplicaID, false)
		}
	}
	type pending struct {
		proposal BatchProposal
		cancel   context.CancelFunc
	}
	proposals := make([]pending, 0, 24)
	var expectedPendingBytes uint64
	var rejected bool
	for i := 0; i < 64; i++ {
		policy := queue.DefaultTaskPolicy(1)
		policy.MaxMessageBytes = 1 << 20
		command := queue.BatchCommand{
			Kind: queue.CmdPublishBatch, QueueUID: "q", PartitionUID: "p",
			Publish: &queue.PublishBatchInput{Policy: policy, Envelopes: []queue.MessageEnvelope{{
				Metadata: queue.EnvelopeMetadata{MessageID: "byte-budget" + string(rune('a'+i))},
				Body:     make([]byte, 700_000),
			}}},
		}
		ctx, cancel := context.WithCancel(h.ctx)
		proposal, err := proposeFixtureBatch(leader, ctx, command)
		if err != nil {
			cancel()
			if !errors.Is(err, ErrNotAdmitted) {
				t.Fatalf("16MiB pending额度溢出时错误分类不正确：%v", err)
			}
			origin := logcodec.Origin{ReplicaID: leader.identity.ReplicaID, RunID: leader.directory.RunID(), Sequence: leader.sequence.Load()}
			frame, encodeErr := logcodec.Encode(logcodec.Frame{Kind: logcodec.KindBatch, Scope: leader.identity.Scope, Origin: origin, Batch: &command, ExecutionSource: source})
			if encodeErr != nil {
				t.Fatalf("独立计算拒绝批次帧长失败：%v", encodeErr)
			}
			if leader.batchPendingBytes+uint64(len(frame)) <= maxPendingBatchFrameBytes {
				t.Fatalf("拒绝时累计额度加完整下一帧仍未超过上限：current=%d next=%d limit=%d", leader.batchPendingBytes, len(frame), maxPendingBatchFrameBytes)
			}
			rejected = true
			break
		}
		proposals = append(proposals, pending{proposal: proposal, cancel: cancel})
		owned := command.Clone()
		frame, encodeErr := logcodec.Encode(logcodec.Frame{Kind: logcodec.KindBatch, Scope: leader.identity.Scope, Origin: proposal.Origin, Batch: &owned, ExecutionSource: source})
		if encodeErr != nil {
			t.Fatalf("独立计算已接纳批次帧长失败：%v", encodeErr)
		}
		expectedPendingBytes += uint64(len(frame))
		if uint64(len(frame)) == 0 || leader.batchPendingBytes != expectedPendingBytes || expectedPendingBytes > maxPendingBatchFrameBytes {
			t.Fatalf("owner pending字节与独立帧长累计不一致：owner=%d expected=%d limit=%d", leader.batchPendingBytes, expectedPendingBytes, maxPendingBatchFrameBytes)
		}
	}
	if !rejected || len(proposals) < 2 || leader.batchPendingBytes < maxPendingBatchFrameBytes-2*1024*1024 {
		t.Fatalf("测试未触达实际帧字节上限：rejected=%v count=%d bytes=%d", rejected, len(proposals), leader.batchPendingBytes)
	}
	for _, item := range proposals {
		item.cancel()
	}
	for _, item := range proposals {
		select {
		case outcome := <-item.proposal.Done:
			if !errors.Is(outcome.Err, ErrUnknown) {
				t.Fatalf("字节预算 pending 取消未返回UNKNOWN：%+v", outcome)
			}
		case <-h.ctx.Done():
			t.Fatal("字节预算 pending 未退出")
		}
	}
	status := waitBatchPendingCount(t, leader, 0)
	if leader.batchPendingBytes != 0 {
		t.Fatalf("批次帧字节额度未完全释放：%d status=%+v", leader.batchPendingBytes, status)
	}
}
