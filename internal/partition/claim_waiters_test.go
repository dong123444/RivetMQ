package partition

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"github.com/dong123444/RivetMQ/internal/apicontract"
	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/storage"
)

func TestClaimWaitZeroReturnsEmptyAndContextCancellationWakesWaiter(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	budget := NewClaimBudget()
	r, err := openAuthorizedOwnerFixture(t, Options{DataDir: t.TempDir(), Identity: runnerIdentity([]uint64{1}, 1), ManualTicks: true, ClaimBudget: budget})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close(ctx)
	if err := r.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	makeRequest := func(wait time.Duration) apicontract.ClaimRequest {
		request, requestErr := apicontract.NormalizeClaim(&apiv1.ClaimRequest{Target: &apiv1.QueueTarget{ClusterUid: "c", QueueUid: "q", PartitionUid: "p", PlacementEpoch: 1}, MaxMessages: 1, WaitTimeoutMs: uint32(wait / time.Millisecond), MaxResponseBytes: 4 << 20})
		if requestErr != nil {
			t.Fatal(requestErr)
		}
		return request
	}
	empty, err := claimFixture(r, ctx, makeRequest(0))
	if err != nil || !empty.Empty {
		t.Fatalf("wait=0 无候选应返回 EMPTY：outcome=%+v err=%v", empty, err)
	}
	waitCtx, stop := context.WithCancel(ctx)
	answer := make(chan error, 1)
	go func() {
		_, claimErr := claimFixture(r, waitCtx, makeRequest(5*time.Second))
		answer <- claimErr
	}()
	deadline := time.Now().Add(time.Second)
	for {
		budget.mu.Lock()
		waiters := budget.waiters
		budget.mu.Unlock()
		if waiters != 0 || !time.Now().Before(deadline) {
			break
		}
		time.Sleep(time.Millisecond)
	}
	budget.mu.Lock()
	waiters := budget.waiters
	budget.mu.Unlock()
	if waiters == 0 {
		stop()
		t.Fatal("长轮询没有进入 owner FIFO")
	}
	stop()
	select {
	case err := <-answer:
		if err == nil {
			t.Fatal("取消的等待请求返回成功")
		}
	case <-ctx.Done():
		t.Fatal("取消没有唤醒 Claim 等待者")
	}
}

func TestClaimWaitersRemainFIFOAndEmptyWaitUsesNoActiveBytes(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	budget := NewClaimBudget()
	r, err := openAuthorizedOwnerFixture(t, Options{DataDir: t.TempDir(), Identity: runnerIdentity([]uint64{1}, 1), ManualTicks: true, ClaimBudget: budget})
	if err != nil {
		t.Fatal(err)
	}
	defer closeBatchTestRunner(t, r)
	if err := r.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	makeRequest := func() apicontract.ClaimRequest {
		request, requestErr := apicontract.NormalizeClaim(&apiv1.ClaimRequest{Target: &apiv1.QueueTarget{ClusterUid: "c", QueueUid: "q", PartitionUid: "p", PlacementEpoch: 1}, MaxMessages: 1, WaitTimeoutMs: 10000, MaxResponseBytes: 4 << 20})
		if requestErr != nil {
			t.Fatal(requestErr)
		}
		return request
	}
	type answer struct {
		outcome apicontract.ClaimOutcome
		err     error
	}
	answers := make([]chan answer, 3)
	cancels := make([]context.CancelFunc, 3)
	waitForBudget := func(want uint64) {
		t.Helper()
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			budget.mu.Lock()
			got := budget.waiters
			budget.mu.Unlock()
			if got == want {
				return
			}
			time.Sleep(time.Millisecond)
		}
		budget.mu.Lock()
		got := budget.waiters
		budget.mu.Unlock()
		t.Fatalf("Claim waiter 数未到%d：%d", want, got)
	}
	for i := range answers {
		waitCtx, stop := context.WithCancel(ctx)
		cancels[i] = stop
		answers[i] = make(chan answer, 1)
		go func(ch chan answer, request apicontract.ClaimRequest, callCtx context.Context) {
			outcome, callErr := claimFixture(r, callCtx, request)
			ch <- answer{outcome: outcome, err: callErr}
		}(answers[i], makeRequest(), waitCtx)
		waitForBudget(uint64(i + 1))
	}
	defer func() {
		for _, stop := range cancels {
			stop()
		}
	}()
	before := r.Status()
	time.Sleep(25 * time.Millisecond)
	if after := r.Status(); after.Commit != before.Commit || after.Applied != before.Applied {
		t.Fatalf("无候选长轮询不能写Raft：before=%+v after=%+v", before, after)
	}
	budget.mu.Lock()
	activeBeforePublish := budget.activeBytes
	budget.mu.Unlock()
	if activeBeforePublish != 0 {
		t.Fatalf("空候选等待不应持有活动字节预算：%d", activeBeforePublish)
	}
	publish, err := proposeFixtureBatch(r, ctx, testBatchPublish("fifo-first-only"))
	if err != nil {
		t.Fatal(err)
	}
	select {
	case outcome := <-publish.Done:
		if outcome.Err != nil || len(outcome.Result.Items) != 1 {
			t.Fatalf("单项Publish失败：%+v", outcome)
		}
	case <-ctx.Done():
		t.Fatal("FIFO准备Publish超时")
	}
	var first answer
	select {
	case first = <-answers[0]:
	case <-ctx.Done():
		t.Fatal("FIFO首个waiter没有取得唯一任务")
	}
	if first.err != nil || first.outcome.Empty || len(first.outcome.Deliveries) != 1 {
		t.Fatalf("FIFO首个waiter结果错误：outcome=%+v err=%v", first.outcome, first.err)
	}
	for i := 1; i < len(answers); i++ {
		select {
		case got := <-answers[i]:
			t.Fatalf("只有一个候选时后续FIFO waiter 不应完成：index=%d outcome=%+v err=%v", i, got.outcome, got.err)
		case <-time.After(30 * time.Millisecond):
		}
	}
	waitForBudget(2)
	status := r.Status()
	if status.PendingProposals != 0 || status.Commit != before.Commit+2 || status.Applied != status.Commit {
		t.Fatalf("空尾部waiter不应增加日志：before=%+v after=%+v", before, status)
	}
	budget.mu.Lock()
	activeAfterClaim := budget.activeBytes
	budget.mu.Unlock()
	if activeAfterClaim != 0 {
		t.Fatalf("空尾部waiter不应持有活动字节预算：%d", activeAfterClaim)
	}
	for i := 1; i < len(cancels); i++ {
		cancels[i]()
	}
	for i := 1; i < len(answers); i++ {
		select {
		case got := <-answers[i]:
			if got.err == nil {
				t.Fatalf("取消后的第%d个空 waiter 不应成功：%+v", i, got.outcome)
			}
		case <-ctx.Done():
			t.Fatalf("取消第%d个 waiter 未收敛", i)
		}
	}
	waitForBudget(0)
}

func TestClaimWaiterCannotRebindLifecycleEpochDuringCandidateRead(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	budget := NewClaimBudget()
	entered, release := make(chan struct{}), make(chan struct{})
	var armed atomic.Bool
	r, err := openAuthorizedOwnerFixture(t, Options{DataDir: t.TempDir(), Identity: runnerIdentity([]uint64{1}, 1), ManualTicks: true, ClaimBudget: budget, Hook: func(point storage.Point) error {
		if armed.Load() && point == claimBeforeCandidatesPoint {
			select {
			case entered <- struct{}{}:
			default:
			}
			<-release
		}
		return nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
		closeBatchTestRunner(t, r)
	}()
	if err := r.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	// 放入现有任务，使候选读取可被阻塞并与生命周期切换交错。
	initial, err := proposeFixtureBatch(r, ctx, testBatchPublish("before-lifecycle-change"))
	if err != nil {
		t.Fatal(err)
	}
	select {
	case outcome := <-initial.Done:
		if outcome.Err != nil || len(outcome.Result.Items) != 1 || outcome.Result.Items[0].Code != queue.CodeApplied {
			t.Fatalf("epoch变化前准备任务失败：%+v", outcome)
		}
	case <-ctx.Done():
		t.Fatal("epoch变化前发布超时")
	}
	request, err := apicontract.NormalizeClaim(&apiv1.ClaimRequest{Target: &apiv1.QueueTarget{ClusterUid: "c", QueueUid: "q", PartitionUid: "p", PlacementEpoch: 1}, MaxMessages: 1, WaitTimeoutMs: 5000, MaxResponseBytes: 4 << 20})
	if err != nil {
		t.Fatal(err)
	}
	armed.Store(true)
	claimCtx, stopClaim := context.WithCancel(ctx)
	defer stopClaim()
	type answer struct {
		outcome apicontract.ClaimOutcome
		err     error
	}
	answerCh := make(chan answer, 1)
	go func() {
		outcome, claimErr := claimFixture(r, claimCtx, request)
		answerCh <- answer{outcome: outcome, err: claimErr}
	}()
	select {
	case <-entered:
	case got := <-answerCh:
		t.Fatalf("Claim在固定旧生命周期并阻塞候选读取前已返回：outcome=%+v err=%v", got.outcome, got.err)
	case <-ctx.Done():
		t.Fatal("Claim没有到达固定旧生命周期后的候选读取点")
	}
	fence := queue.Command{Kind: queue.CmdQueueFence, QueueUID: "q", PartitionUID: "p", Fence: &queue.QueueFenceInput{Epoch: 2, Mode: queue.ModeActive}}
	if result := snapshotCommit(t, r, ctx, fence); result.Code != queue.CodeApplied {
		t.Fatalf("真实QueueFence没有推进生命周期：%+v", result)
	}
	assertLifecycleDenied := func(got answer) {
		t.Helper()
		if !errors.Is(got.err, ErrNotReady) || got.outcome.Empty || len(got.outcome.Deliveries) != 0 || got.outcome.Result.Code == queue.CodeApplied {
			t.Fatalf("生命周期在候选读取中改变时旧观察必须作废且不能返回任务：outcome=%+v err=%T %v", got.outcome, got.err, got.err)
		}
	}
	// Fence在候选读取进行中提交会改变serviceReadFenceVersion；旧读取必须作废，
	// 并以ErrNotReady拒绝，不能用旧waiter领取任务。
	close(release)
	select {
	case got := <-answerCh:
		assertLifecycleDenied(got)
	case <-ctx.Done():
		t.Fatal("候选读取未因旧生命周期固定而拒绝")
	}
	if err := refreshFixtureLifecycle(ctx, r, 2, queue.ModeActive); err != nil {
		t.Fatal(err)
	}
	publish, err := proposeFixtureBatch(r, ctx, testBatchPublish("after-lifecycle-change"))
	if err != nil {
		t.Fatal(err)
	}
	var published queue.BatchResult
	select {
	case outcome := <-publish.Done:
		if outcome.Err != nil || len(outcome.Result.Items) != 1 {
			t.Fatalf("epoch变化后准备任务失败：%+v", outcome)
		}
		published = outcome.Result
	case <-ctx.Done():
		t.Fatal("epoch变化后发布超时")
	}
	var task queue.TaskRecord
	found := false
	if err := r.Read(ctx, func(view queue.ReadView) error {
		task, found = view.Task(published.Items[0].EntryID)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if !found || task.State != queue.StateAvailable || task.HasActiveToken {
		t.Fatalf("epoch=2任务不能被旧waiter领取：found=%v task=%+v", found, task)
	}
	claimed, claimErr := claimFixture(r, ctx, request)
	if claimErr != nil || len(claimed.Deliveries) != 1 || claimed.Deliveries[0].Result().Code != queue.CodeApplied {
		t.Fatalf("epoch=2 fresh waiter应能领取新候选：outcome=%+v err=%v", claimed, claimErr)
	}
}

func TestClaimAllowsPausedPublishAndRejectsPausedClaim(t *testing.T) {
	run := func(t *testing.T, mode queue.QueueMode, wantCode queue.ResultCode, wantErr error) {
		t.Helper()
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
		publish, err := proposeFixtureBatch(r, ctx, testBatchPublish("mode-"+string(mode)))
		if err != nil {
			t.Fatal(err)
		}
		var published BatchOutcome
		select {
		case published = <-publish.Done:
		case <-ctx.Done():
			t.Fatal("模式测试Publish超时")
		}
		if published.Err != nil || len(published.Result.Items) != 1 {
			t.Fatalf("模式测试Publish失败：%+v", published)
		}
		fence := queue.Command{Kind: queue.CmdQueueFence, QueueUID: "q", PartitionUID: "p", Fence: &queue.QueueFenceInput{Epoch: 2, Mode: mode}}
		if result := snapshotCommit(t, r, ctx, fence); result.Code != queue.CodeApplied {
			t.Fatalf("QueueFence失败：%+v", result)
		}
		if err := refreshFixtureLifecycle(ctx, r, 2, mode); err != nil {
			t.Fatal(err)
		}
		request, err := apicontract.NormalizeClaim(&apiv1.ClaimRequest{Target: &apiv1.QueueTarget{ClusterUid: "c", QueueUid: "q", PartitionUid: "p", PlacementEpoch: 1}, MaxMessages: 1, MaxResponseBytes: 4 << 20})
		if err != nil {
			t.Fatal(err)
		}
		outcome, claimErr := claimFixture(r, ctx, request)
		if wantErr != nil {
			if !errors.Is(claimErr, wantErr) || len(outcome.Deliveries) != 0 || outcome.Result.Code == queue.CodeApplied {
				t.Fatalf("模式%s应本地拒绝：outcome=%+v err=%v", mode, outcome, claimErr)
			}
			return
		}
		if claimErr != nil || len(outcome.Deliveries) != 1 || outcome.Deliveries[0].Result().Code != wantCode {
			t.Fatalf("模式%s应允许领取：outcome=%+v err=%v", mode, outcome, claimErr)
		}
	}
	t.Run("PausedPublish允许领取", func(t *testing.T) { run(t, queue.ModePausedPublish, queue.CodeApplied, nil) })
	t.Run("PausedClaim拒绝领取", func(t *testing.T) { run(t, queue.ModePausedClaim, "", auth.ErrPermissionDenied) })
}

func TestClaimWaiterPartitionCapRejectsThe1025thAndDrains(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	budget := NewClaimBudget()
	r, err := openAuthorizedOwnerFixture(t, Options{DataDir: t.TempDir(), Identity: runnerIdentity([]uint64{1}, 1), ManualTicks: true, ClaimBudget: budget})
	if err != nil {
		t.Fatal(err)
	}
	defer closeBatchTestRunner(t, r)
	if err := r.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	request, err := apicontract.NormalizeClaim(&apiv1.ClaimRequest{Target: &apiv1.QueueTarget{ClusterUid: "c", QueueUid: "q", PartitionUid: "p", PlacementEpoch: 1}, MaxMessages: 1, WaitTimeoutMs: 30000, MaxResponseBytes: 4 << 20})
	if err != nil {
		t.Fatal(err)
	}
	type answer struct{ err error }
	cancels := make([]context.CancelFunc, 0, maxPartitionClaimWaiters)
	answers := make([]chan answer, 0, maxPartitionClaimWaiters)
	defer func() {
		for _, stop := range cancels {
			stop()
		}
	}()
	waitForCount := func(want uint64) {
		t.Helper()
		deadline := time.Now().Add(10 * time.Second)
		for time.Now().Before(deadline) {
			budget.mu.Lock()
			got := budget.waiters
			budget.mu.Unlock()
			if got == want {
				return
			}
			time.Sleep(time.Millisecond)
		}
		budget.mu.Lock()
		got := budget.waiters
		budget.mu.Unlock()
		t.Fatalf("分区Claim waiter 数未到%d：%d", want, got)
	}
	for batchStart := 0; batchStart < maxPartitionClaimWaiters; batchStart += 32 {
		batchEnd := min(batchStart+32, maxPartitionClaimWaiters)
		for i := batchStart; i < batchEnd; i++ {
			waitCtx, stop := context.WithCancel(ctx)
			cancels = append(cancels, stop)
			ch := make(chan answer, 1)
			answers = append(answers, ch)
			go func(reply chan answer, callCtx context.Context) {
				_, callErr := claimFixture(r, callCtx, request)
				reply <- answer{err: callErr}
			}(ch, waitCtx)
		}
		waitForCount(uint64(batchEnd))
	}
	if budgetCount := func() uint64 { budget.mu.Lock(); defer budget.mu.Unlock(); return budget.waiters }(); budgetCount != maxPartitionClaimWaiters {
		t.Fatalf("分区等待预算应正好为1024，实际=%d", budgetCount)
	}
	if _, err := claimFixture(r, ctx, request); !errors.Is(err, ErrTooManyClaimWaiters) {
		t.Fatalf("第1025个分区Claim waiter必须返回明确容量错误：%v", err)
	}
	for _, stop := range cancels {
		stop()
	}
	for i, ch := range answers {
		select {
		case got := <-ch:
			if got.err == nil {
				t.Fatalf("取消后的waiter %d未返回错误", i)
			}
		case <-ctx.Done():
			t.Fatalf("取消后的waiter %d未收敛", i)
		}
	}
	waitForCount(0)
}
