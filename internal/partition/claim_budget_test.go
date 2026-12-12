package partition

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"github.com/dong123444/RivetMQ/internal/apicontract"
	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/storage"
	"go.etcd.io/raft/v3/raftpb"
)

// TestClaimBytesRejectCarriesOccupancyForObservation 固化节点层依赖的契约：
// 包装错误保持哨兵 errors.Is 语义，且 errors.As 可取出拒绝时刻占用。
func TestClaimBytesRejectCarriesOccupancyForObservation(t *testing.T) {
	budget := NewClaimBudget()
	if ok, active := budget.acquireBytesInfo(maxActiveClaimBytes); !ok || active != 0 {
		t.Fatalf("首次全额预留应成功：ok=%v active=%d", ok, active)
	}
	ok, active := budget.acquireBytesInfo(1)
	if ok || active != maxActiveClaimBytes {
		t.Fatalf("预算耗尽时应返回占用 %d，实得 ok=%v active=%d", maxActiveClaimBytes, ok, active)
	}
	reject := &ClaimBytesReject{err: ErrClaimCandidateBytes, ActiveBytes: active, RequestBytes: 1}
	if !errors.Is(reject, ErrClaimCandidateBytes) || !errors.Is(reject, ErrClaimOverloaded) {
		t.Fatal("包装错误丢失了哨兵层级")
	}
	var got *ClaimBytesReject
	if !errors.As(reject, &got) || got.ActiveBytes != maxActiveClaimBytes {
		t.Fatalf("errors.As 未取回占用：got=%+v", got)
	}
}

func TestClaimBudgetEnforcesNodeWaiterAndActiveMemoryCaps(t *testing.T) {
	budget := NewClaimBudget()
	if waiters, activeBytes := budget.Snapshot(); waiters != 0 || activeBytes != 0 {
		t.Fatalf("新预算快照应为空：waiters=%d bytes=%d", waiters, activeBytes)
	}
	for i := uint64(0); i < maxNodeClaimWaiters; i++ {
		if !budget.acquireWaiter() {
			t.Fatalf("第 %d 个节点 waiter 未获预算", i+1)
		}
	}
	if budget.acquireWaiter() {
		t.Fatal("超过节点 waiter 上限仍成功")
	}
	budget.releaseWaiter()
	if !budget.acquireWaiter() {
		t.Fatal("释放 waiter 后仍无法重新接纳")
	}
	if !budget.acquireBytes(maxActiveClaimBytes) || budget.acquireBytes(1) {
		t.Fatal("活动 Claim 字节预算未严格限制 64MiB")
	}
	budget.releaseBytes(maxActiveClaimBytes)
	if !budget.acquireBytes(1) {
		t.Fatal("释放活动字节后无法重新接纳")
	}
	if waiters, activeBytes := budget.Snapshot(); waiters != maxNodeClaimWaiters || activeBytes != 1 {
		t.Fatalf("领取资源快照与真实预算不符：waiters=%d bytes=%d", waiters, activeBytes)
	}
	budget.releaseBytes(1)
}

func TestPublicClaimIsRejectedBySharedP2AdmissionBudget(t *testing.T) {
	limits := PublicAdmissionLimits()
	h := newAdmissionHarness(t, []uint64{1, 2, 3}, &limits)
	defer func() {
		if h.cancel != nil {
			h.close(t)
		}
	}()
	leader := h.leader(t)
	publish, err := proposeFixtureBatch(leader, h.ctx, testBatchPublish("claim-budget-seed"))
	if err != nil {
		t.Fatalf("seed publish failed: %v", err)
	}
	h.pump(t)
	select {
	case result := <-publish.Done:
		if result.Err != nil {
			t.Fatalf("seed publish outcome: %v", result.Err)
		}
	case <-h.ctx.Done():
		t.Fatal("seed publish did not complete")
	}
	for id := range h.nodes {
		if id != leader.identity.ReplicaID {
			h.setLink(leader.identity.ReplicaID, id, false)
			h.setLink(id, leader.identity.ReplicaID, false)
		}
	}
	for i := 0; i < 819; i++ {
		if _, err := proposeFixtureBatch(leader, h.ctx, testBatchPublish("claim-budget-p2")); err != nil {
			t.Fatalf("P2 saturation setup stopped at %d: %v", i, err)
		}
	}
	outcome, err := claimFixture(leader, h.ctx, claimBudgetRequest(t, 1, 0))
	if !errors.Is(err, ErrClaimOverloaded) || outcome.Empty {
		t.Fatalf("Claim must report explicit admission overload under P2 saturation: outcome=%+v err=%v", outcome, err)
	}
}

func TestPublishOnlyBudgetDoesNotRejectClaimOrSettlement(t *testing.T) {
	limits := PublicAdmissionLimits()
	publishBudget := NewPublishBudget()
	h := newAdmissionHarness(t, []uint64{1, 2, 3}, &limits, publishBudget)
	defer func() {
		if h.cancel != nil {
			h.close(t)
		}
	}()
	leader := h.leader(t)
	seed, err := proposeFixtureBatch(leader, h.ctx, testBatchPublish("publish-budget-claim-seed"))
	if err != nil {
		t.Fatalf("seed publish failed: %v", err)
	}
	h.pump(t)
	select {
	case outcome := <-seed.Done:
		if outcome.Err != nil || len(outcome.Result.Items) != 1 {
			t.Fatalf("seed publish outcome: %+v", outcome)
		}
	case <-h.ctx.Done():
		t.Fatal("seed publish did not complete")
	}
	for id := range h.nodes {
		if id != leader.identity.ReplicaID {
			h.setLink(leader.identity.ReplicaID, id, false)
			h.setLink(id, leader.identity.ReplicaID, false)
		}
	}
	if !publishBudget.TryAcquire(maxNodePublishBytes) {
		t.Fatal("failed to occupy the dedicated publish byte budget")
	}
	defer publishBudget.Release(maxNodePublishBytes)

	if _, err := proposeFixtureCommand(leader, h.ctx, runnerPublish()); !errors.Is(err, ErrNotAdmitted) {
		t.Fatalf("single Publish must be rejected while the shared publish budget is full: %v", err)
	}
	var rejectReason AdmissionRejectReason
	if err := leader.Read(h.ctx, func(queue.ReadView) error { rejectReason = leader.admissionRejectReason; return nil }); err != nil {
		t.Fatal(err)
	}
	if rejectReason != AdmissionRejectNodePublishBytes {
		t.Fatalf("full publish budget should report its fixed rejection reason, got=%v", rejectReason)
	}

	claimCtx, cancelClaim := context.WithCancel(h.ctx)
	defer cancelClaim()
	type claimAnswer struct {
		outcome apicontract.ClaimOutcome
		err     error
	}
	request := claimBudgetRequest(t, 1, 0)
	claimDone := make(chan claimAnswer, 1)
	go func() {
		outcome, claimErr := claimFixture(leader, claimCtx, request)
		claimDone <- claimAnswer{outcome: outcome, err: claimErr}
	}()
	deadline := time.NewTimer(3 * time.Second)
	ticker := time.NewTicker(time.Millisecond)
	defer deadline.Stop()
	defer ticker.Stop()
	accepted := false
	for !accepted {
		select {
		case answer := <-claimDone:
			t.Fatalf("Claim must not be charged to PublishBudget: outcome=%+v err=%v", answer.outcome, answer.err)
		case <-deadline.C:
			t.Fatal("Claim did not enter the owner proposal path")
		case <-ticker.C:
			usage, readErr := readAdmissionOwnerUsage(h.ctx, leader)
			if readErr != nil {
				t.Fatal(readErr)
			}
			accepted = usage.pending == 1
		}
	}

	if got := publishBudget.InFlightBytes(); got != maxNodePublishBytes {
		t.Fatalf("Claim changed dedicated PublishBudget bytes: got=%d", got)
	}
	if _, err := proposeFixtureBatch(leader, h.ctx, testBatchACK("publish-budget-p1-ack")); err != nil {
		t.Fatalf("P1 ACK must remain admissible when only the PublishBudget is full: %v", err)
	}
	cancelClaim()
	select {
	case answer := <-claimDone:
		if !errors.Is(answer.err, ErrUnknown) {
			t.Fatalf("accepted isolated Claim cancellation should resolve conservatively as UNKNOWN: %+v", answer)
		}
	case <-h.ctx.Done():
		t.Fatal("Claim cancellation did not wake the owner")
	}
}

func TestClaimBudgetSaturationIsNotReportedAsEmpty(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	budget := NewClaimBudget()
	if !budget.acquireBytes(maxActiveClaimBytes) {
		t.Fatal("测试未能占满活动字节预算")
	}
	r, err := openAuthorizedOwnerFixture(t, Options{DataDir: t.TempDir(), Identity: runnerIdentity([]uint64{1}, 1), ManualTicks: true, ClaimBudget: budget})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close(ctx)
	if err := r.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	request, err := apicontract.NormalizeClaim(&apiv1.ClaimRequest{Target: &apiv1.QueueTarget{ClusterUid: "c", QueueUid: "q", PartitionUid: "p", PlacementEpoch: 1}, MaxMessages: 1, MaxResponseBytes: 4 << 20})
	if err != nil {
		t.Fatal(err)
	}
	outcome, err := claimFixture(r, ctx, request)
	if !errors.Is(err, ErrClaimOverloaded) {
		t.Fatalf("预算饱和必须返回明确过载，不能伪装 EMPTY：outcome=%+v err=%v", outcome, err)
	}
	if outcome.Empty {
		t.Fatal("预算饱和返回了 EMPTY")
	}
	if !errors.Is(err, ErrClaimAuthorityBytes) {
		t.Fatalf("授权读取预算拒绝应保留具体来源: %v", err)
	}
	budget.releaseBytes(maxActiveClaimBytes)
	if _, active := budget.Snapshot(); active != 0 || budget.PeakBytes() != maxActiveClaimBytes {
		t.Fatalf("释放后应保留历史峰值: active=%d peak=%d", active, budget.PeakBytes())
	}
}

func TestClaimSkipsEmptyCandidateScanAndWakesOnPublish(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var scans atomic.Int32
	firstAuthority := make(chan struct{})
	var authorities atomic.Int32
	hook := func(point storage.Point) error {
		if point == claimBeforeAuthorityViewPoint && authorities.Add(1) == 1 {
			close(firstAuthority)
		}
		if point == "after_claim_candidates" {
			scans.Add(1)
		}
		return nil
	}
	r, err := openAuthorizedOwnerFixture(t, Options{DataDir: t.TempDir(), Identity: runnerIdentity([]uint64{1}, 1), ManualTicks: true, Hook: hook})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close(ctx)
	if err := r.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	type answer struct {
		outcome apicontract.ClaimOutcome
		err     error
	}
	claim := func(wait time.Duration) <-chan answer {
		request := claimBudgetRequest(t, 1, wait)
		result := make(chan answer, 1)
		go func() {
			outcome, err := claimFixture(r, ctx, request)
			result <- answer{outcome, err}
		}()
		return result
	}
	first := claim(600 * time.Millisecond)
	select {
	case <-firstAuthority:
	case <-ctx.Done():
		t.Fatal("未观察到首轮空队列查询")
	}
	for range 15 {
		if err := r.Read(ctx, func(queue.ReadView) error { return nil }); err != nil {
			t.Fatal(err)
		}
		time.Sleep(5 * time.Millisecond)
	}
	if result := <-first; result.err != nil || !result.outcome.Empty {
		t.Fatalf("空队列长轮询结果不正确: %+v", result)
	}
	if count := scans.Load(); count != 0 {
		t.Fatalf("已提交计数为空时仍扫描了领取候选: scans=%d", count)
	}
	const wait = 2 * time.Second
	second := claim(wait)
	proposal, err := proposeFixtureBatch(r, ctx, testBatchPublish("wake-empty-claim"))
	if err != nil {
		t.Fatal(err)
	}
	select {
	case result := <-proposal.Done:
		if result.Err != nil || len(result.Result.Items) != 1 || result.Result.Items[0].Code != queue.CodeApplied {
			t.Fatalf("发布未应用: %+v", result)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if result := <-second; result.err != nil || len(result.outcome.Deliveries) != 1 {
		t.Fatalf("提交新消息后应该唤醒领取: %+v", result)
	}
}

func TestClaimCandidateReadUsesOnlyMetadataBudgetUntilBodyRead(t *testing.T) {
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
	const otherReads = maxActiveClaimBytes - serviceQueryReadBytes
	if !budget.acquireBytes(otherReads) {
		t.Fatal("未能建立仅剩元数据预算的场景")
	}
	request := claimBudgetRequest(t, 1, 0)
	if outcome, err := claimFixture(r, ctx, request); err != nil || !outcome.Empty {
		t.Fatalf("空候选查询应只使用元数据预算: empty=%v err=%v", outcome.Empty, err)
	}
	proposal, err := proposeFixtureBatch(r, ctx, testBatchPublish("claim-budget-body"))
	if err != nil {
		t.Fatal(err)
	}
	select {
	case result := <-proposal.Done:
		if result.Err != nil || len(result.Result.Items) != 1 || result.Result.Items[0].Code != queue.CodeApplied {
			t.Fatalf("准备真实任务失败: %+v", result)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if outcome, err := claimFixture(r, ctx, request); !errors.Is(err, ErrClaimBodyBytes) || !errors.Is(err, ErrClaimOverloaded) || len(outcome.Deliveries) != 0 {
		t.Fatalf("正文预算不足必须拒绝实际投递: deliveries=%d err=%v", len(outcome.Deliveries), err)
	}
	if _, active := budget.Snapshot(); active != otherReads {
		t.Fatalf("领取返回后仍持有预算: active=%d want=%d", active, otherReads)
	}
	const smallBodyRoom = 8 << 10
	budget.releaseBytes(smallBodyRoom)
	if outcome, err := claimFixture(r, ctx, request); err != nil || len(outcome.Deliveries) != 1 {
		t.Fatalf("小消息应在仅补足实际正文空间后完成领取: deliveries=%d err=%v", len(outcome.Deliveries), err)
	}
	if err := r.Read(ctx, func(queue.ReadView) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if _, active := budget.Snapshot(); active != otherReads-smallBodyRoom {
		t.Fatalf("小消息领取后未归还元数据和正文预算: active=%d want=%d", active, otherReads-smallBodyRoom)
	}
	budget.releaseBytes(otherReads - smallBodyRoom)
}

func TestRetryBacklogAllowsClaimAndShortRetry(t *testing.T) {
	root, identity := claimAndRetryWALFixture(t, maxTimerEntries, maxTimerEntries)
	clock := &testMonoClock{}
	r, err := openAuthorizedOwnerFixture(t, Options{DataDir: root, Identity: identity, Clock: clock, ManualTicks: true})
	if err != nil {
		t.Fatal(err)
	}
	defer closeBatchTestRunner(t, r)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if err := r.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	if s := r.Status(); !s.Ready || s.RetryPending != maxTimerEntries || s.Leased != 0 {
		t.Fatalf("重试积压恢复失败: %+v", s)
	}
	p, err := proposeFixtureCommand(r, ctx, runnerPublish())
	if err != nil {
		t.Fatal(err)
	}
	published := <-p.Done
	if published.Err != nil || published.Result.Code != queue.CodeApplied {
		t.Fatalf("发布失败: %+v", published)
	}
	claimed, err := claimFixture(r, ctx, claimBudgetRequest(t, 1, 0))
	if err != nil || len(claimed.Deliveries) != 1 || claimed.Deliveries[0].Result().EntryID != published.Result.EntryID {
		t.Fatalf("4096 条重试阻塞新租约: count=%d err=%v", len(claimed.Deliveries), err)
	}
	if s := r.Status(); !s.Ready || s.Leased != 1 || s.ActiveTimers != maxTimerEntries+1 {
		t.Fatalf("租约与重试未独立计数: %+v", s)
	}
	delivery := claimed.Deliveries[0]
	result := delivery.Result()
	settlement := nackAdmissionSettlement(t, result.EntryID.Position.Index, result.Generation, delivery.RawToken(), apiv1.Disposition_DISPOSITION_RETRYABLE, result.LeaseRevision)
	session, err := ownerFixtureSession(r)
	if err != nil {
		t.Fatal(err)
	}
	proposal, err := r.ProposeNACKBatchAuthorized(ctx, session, []apicontract.Settlement{settlement})
	if err != nil {
		t.Fatal(err)
	}
	out := finishNACKAdmissionBatch(t, ctx, proposal)
	if out.Err != nil || len(out.Result.Items) != 1 || out.Result.Items[0].Code != queue.CodeApplied {
		t.Fatalf("短重试写入失败: %+v", out)
	}
	if s := r.Status(); !s.Ready || s.RetryPending != maxTimerEntries+1 || s.ActiveTimers != maxTimerEntries || s.Leased != 0 {
		t.Fatalf("超窗重试应保留在任务表: %+v", s)
	}
	delay := out.Result.Items[0].RetryDelay
	if delay <= 0 || delay >= queue.DefaultTaskPolicy(1).RetryMaxDelay {
		t.Fatalf("短重试退避异常: %s", delay)
	}
	// 对同一已提交状态连续重建两次，超窗不会阻塞换主，也不能继承旧任期时间。
	takeoverClock := &testMonoClock{}
	takeover := newTimerEngine(takeoverClock, identity.Scope)
	for term := uint64(2); term <= 3; term++ {
		if err := takeover.rebuild(term, term, r.state); err != nil || takeover.count() != maxTimerEntries {
			t.Fatal("超窗重试重建失败", err, takeover.count())
		}
		takeoverClock.tick.Add(int64(delay - 1))
		if due, err := takeover.due(term, term); err != nil || len(due) != 0 {
			t.Fatal("换主后提前重试", err, len(due))
		}
	}
	takeoverClock.tick.Add(1)
	if due, err := takeover.due(3, 3); err != nil || len(due) != 1 || due[0].EntryID != result.EntryID {
		t.Fatal("换主后短重试丢失", err, len(due))
	}
	clock.tick.Store(int64(delay - 1))
	if err := r.Tick(ctx); err != nil || r.Status().Available != 0 {
		t.Fatal("短重试提前到期", err)
	}
	clock.tick.Store(int64(delay))
	if err := r.Tick(ctx); err != nil || r.Status().Available != 1 {
		t.Fatal("短重试未在长重试之前到期", err, r.Status())
	}
	if err := r.Tick(ctx); err != nil || r.Status().ActiveTimers != maxTimerEntries {
		t.Fatal("短重试释放后未从索引补回长重试", err, r.Status())
	}
}

func TestClaimLeaseCapacityUsesAll4096RealTimers(t *testing.T) {
	const seededLeases = 4096 - 32
	root, identity := claimCapacityWALFixture(t, seededLeases)
	// Open 同步重放真实持久 WAL；操作预算从恢复完成后开始计算。
	r, err := openAuthorizedOwnerFixture(t, Options{DataDir: root, Identity: identity, ManualTicks: true})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		closeCtx, closeCancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer closeCancel()
		if err := r.Close(closeCtx); err != nil {
			t.Errorf("容量测试 runner 未完成关闭: %v", err)
		}
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	if err := r.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	status := r.Status()
	if !status.Ready || status.Leased != seededLeases || status.ActiveTimers != seededLeases {
		t.Fatalf("真实 WAL 重放未建立%d个 lease/timer: %+v", seededLeases, status)
	}
	ids := make([]string, 32)
	for i := range ids {
		ids[i] = fmt.Sprintf("claim-capacity-new-%02d", i)
	}
	publish, err := proposeFixtureBatch(r, ctx, testBatchPublish(ids...))
	if err != nil {
		t.Fatalf("真实 PublishBatch32 未接纳: %v", err)
	}
	var published BatchOutcome
	select {
	case published = <-publish.Done:
		if published.Err != nil || len(published.Result.Items) != len(ids) {
			t.Fatalf("真实 PublishBatch32 未完整应用: %+v", published)
		}
	case <-ctx.Done():
		t.Fatalf("真实 PublishBatch32 超时: %v", ctx.Err())
	}
	for i, item := range published.Result.Items {
		want := queue.Position{Index: published.Result.Items[0].EntryID.Position.Index, Ordinal: uint32(i)}
		if item.Code != queue.CodeApplied || item.AppliedPosition != want || item.EntryID.Position != want {
			t.Fatalf("PublishBatch32 第%d项不是同 index 真实应用: got=%+v want=%+v", i, item, want)
		}
	}
	claim, err := claimFixture(r, ctx, claimBudgetRequest(t, 32, 0))
	if err != nil || claim.Empty || len(claim.Deliveries) != 32 {
		t.Fatalf("真实 Claim32 未接纳完整: count=%d empty=%t err=%v", len(claim.Deliveries), claim.Empty, err)
	}
	claimIndex := claim.Deliveries[0].Result().AppliedPosition.Index
	if claimIndex == 0 || len(claim.Deliveries) != len(published.Result.Items) {
		t.Fatalf("Claim32 缺少单一实际应用索引或结果数不符: index=%d count=%d", claimIndex, len(claim.Deliveries))
	}
	for i, delivery := range claim.Deliveries {
		result := delivery.Result()
		wantPosition := queue.Position{Index: claimIndex, Ordinal: uint32(i)}
		if result.Code != queue.CodeApplied || result.EntryID != published.Result.Items[i].EntryID || result.AppliedPosition != wantPosition {
			t.Fatalf("Claim32 第%d项结果错误: got=%+v published=%+v wantPosition=%+v", i, result, published.Result.Items[i], wantPosition)
		}
	}
	tasks := make(map[queue.EntryID]queue.TaskRecord, 4097)
	if err := r.state.VisitTasks(func(task queue.TaskRecord, _ storage.BodyRef) error {
		tasks[task.ID] = task
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	leasedCount := 0
	for i := 0; i < seededLeases; i++ {
		id := queue.EntryID{PartitionUID: identity.Scope.PartitionUID, Position: queue.Position{Index: uint64(i + 4)}}
		task, ok := tasks[id]
		if !ok || task.State != queue.StateLeased || !task.HasActiveToken {
			t.Fatalf("真实 WAL 重放的第%d个旧任务不是 lease: found=%v task=%+v", i, ok, task)
		}
		leasedCount++
	}
	for i, delivery := range claim.Deliveries {
		id := delivery.Result().EntryID
		task, ok := tasks[id]
		wantHash := queue.TokenHash(sha256.Sum256(delivery.RawToken()))
		if !ok || task.State != queue.StateLeased || !task.HasActiveToken || task.ActiveTokenHash != wantHash {
			t.Fatalf("Claim32 第%d项没有对应真实 lease/token hash: found=%v task=%+v", i, ok, task)
		}
		leasedCount++
	}
	claimFacts, err := readClaimCapacityFacts(ctx, r)
	if err != nil {
		t.Fatalf("读取4096个 lease/timer 的 owner 事实失败: %v", err)
	}
	if len(tasks) != 4096 || leasedCount != 4096 || claimFacts.timers != 4096 {
		t.Fatalf("真实 lease/timer 边界不等于4096: tasks=%d leased=%d timers=%d", len(tasks), leasedCount, claimFacts.timers)
	}
	proposal, err := proposeFixtureBatch(r, ctx, testBatchPublish("claim-capacity-4097"))
	if err != nil {
		t.Fatalf("准备第4097个可领取任务失败: %v", err)
	}
	select {
	case result := <-proposal.Done:
		if result.Err != nil || len(result.Result.Items) != 1 || result.Result.Items[0].Code != queue.CodeApplied {
			t.Fatalf("第4097个任务未真实写入ready队列: %+v", result)
		}
	case <-ctx.Done():
		t.Fatal("第4097个任务 Publish 超时")
	}
	// Read 在 owner 内统一取内部可变状态，并在返回前发布该时点的 Status。
	beforeFacts, err := readClaimCapacityFacts(ctx, r)
	if err != nil {
		t.Fatalf("读取第4097个 Publish 后的 owner 容量事实失败: %v", err)
	}
	beforeRejectedClaim := r.Status()
	if beforeRejectedClaim.Leased != 4096 || beforeRejectedClaim.ActiveTimers != 4096 || beforeRejectedClaim.Available != 1 || beforeFacts.timers != 4096 || beforeRejectedClaim.Commit != beforeFacts.commit || beforeRejectedClaim.Applied != beforeFacts.applied {
		t.Fatalf("第4097项写入后边界事实或发布状态未收敛: status=%+v facts=%+v", beforeRejectedClaim, beforeFacts)
	}
	request := claimBudgetRequest(t, 1, 0)
	outcome, err := claimFixture(r, ctx, request)
	if !errors.Is(err, ErrClaimOverloaded) || outcome.Empty || len(outcome.Deliveries) != 0 {
		t.Fatalf("4096个lease占满后必须显式过载而非EMPTY: outcome=%+v err=%v", outcome, err)
	}
	afterFacts, err := readClaimCapacityFacts(ctx, r)
	if err != nil {
		t.Fatalf("读取过载 Claim 后的 owner 容量事实失败: %v", err)
	}
	status = r.Status()
	if status.Leased != 4096 || status.ActiveTimers != 4096 || status.Available != 1 || afterFacts.timers != 4096 || status.Commit != afterFacts.commit || status.Applied != afterFacts.applied {
		t.Fatalf("容量拒绝仍改变租约事实或发布状态未收敛: status=%+v facts=%+v", status, afterFacts)
	}
	if afterFacts.commit != beforeFacts.commit || afterFacts.last != beforeFacts.last || afterFacts.applied != beforeFacts.applied {
		t.Fatalf("容量拒绝改变了 Raft/applied 日志事实: commit=%d->%d last=%d->%d applied=%d->%d", beforeFacts.commit, afterFacts.commit, beforeFacts.last, afterFacts.last, beforeFacts.applied, afterFacts.applied)
	}
}

type claimCapacityFacts struct {
	commit  uint64
	last    uint64
	applied uint64
	timers  uint64
}

func readClaimCapacityFacts(ctx context.Context, runner *Runner) (claimCapacityFacts, error) {
	var facts claimCapacityFacts
	err := runner.Read(ctx, func(queue.ReadView) error {
		facts.commit = runner.node.Status().Commit
		var err error
		facts.last, err = runner.memory.LastIndex()
		if err != nil {
			return err
		}
		meta, err := runner.state.Meta()
		if err != nil {
			return err
		}
		facts.applied = meta.AppliedIndex
		facts.timers = runner.timers.count()
		return nil
	})
	return facts, err
}

// claimCapacityWALFixture 用一次同步 WAL 写入构造可重放的真实旧 run：每项任务都经 v1 Publish 和 Claim 命令提交。
// 这是正常持久化后关闭再重开的恢复夹具，不模拟断电；实际 lease/timer 仍由 Open/Campaign 重建。
func claimCapacityWALFixture(t *testing.T, count int) (string, storage.Identity) {
	return claimAndRetryWALFixture(t, count, 0)
}

func claimAndRetryWALFixture(t *testing.T, count, retries int) (string, storage.Identity) {
	t.Helper()
	identity := runnerIdentity([]uint64{1}, 1)
	scope := identity.Scope
	entries := make([]raftpb.Entry, 0, 3+count*2)
	conf, err := (&raftpb.ConfChange{Type: raftpb.ConfChangeAddNode, NodeID: 1}).Marshal()
	if err != nil {
		t.Fatal(err)
	}
	entries = append(entries, raftpb.Entry{Type: raftpb.EntryConfChange, Index: 1, Term: 1, Data: conf})
	genesis, err := logcodec.Encode(logcodec.Frame{Kind: logcodec.KindGenesis, Scope: scope, Genesis: &logcodec.Genesis{Scope: scope, InitialPeers: []uint64{1}}})
	if err != nil {
		t.Fatal(err)
	}
	entries = append(entries, raftpb.Entry{Index: 2, Term: 1, Data: genesis})
	input := capabilityWALInput(identity)
	capability, err := logcodec.Encode(logcodec.Frame{Kind: logcodec.KindServiceCapability, Scope: scope, Origin: logcodec.Origin{ReplicaID: 1, RunID: [16]byte{1}, Sequence: 3}, ServiceCapability: &input})
	if err != nil {
		t.Fatal(err)
	}
	entries = append(entries, raftpb.Entry{Index: 3, Term: 1, Data: capability})
	source := capabilityWALSource(input)
	appendCommand := func(command queue.Command) {
		index := uint64(len(entries) + 1)
		frame, encodeErr := logcodec.Encode(logcodec.Frame{Kind: logcodec.KindCommand, Scope: scope, Origin: logcodec.Origin{ReplicaID: 1, RunID: [16]byte{1}, Sequence: index}, Command: &command, ExecutionSource: source})
		if encodeErr != nil {
			t.Fatal(encodeErr)
		}
		entries = append(entries, raftpb.Entry{Type: raftpb.EntryNormal, Index: index, Term: 1, Data: frame})
	}
	policy := queue.DefaultTaskPolicy(1)
	firstTask := uint64(len(entries) + 1)
	for i := 0; i < count; i++ {
		command := queue.Command{Kind: queue.CmdPublish, QueueUID: scope.QueueUID, PartitionUID: scope.PartitionUID, Publish: &queue.PublishInput{Envelope: queue.MessageEnvelope{Metadata: queue.EnvelopeMetadata{MessageID: fmt.Sprintf("claim-capacity-seed-%04d", i)}, Body: []byte("seed-body")}, Policy: policy}}
		appendCommand(command)
	}
	for i := 0; i < count; i++ {
		id := queue.EntryID{PartitionUID: scope.PartitionUID, Position: queue.Position{Index: firstTask + uint64(i)}}
		var hash queue.TokenHash
		hash[0] = byte(i%255 + 1)
		command := queue.Command{Kind: queue.CmdClaim, QueueUID: scope.QueueUID, PartitionUID: scope.PartitionUID, EntryID: id, Generation: 0, Claim: &queue.ClaimInput{ExpectedReadySequence: id.Position, TokenHash: hash, LeaseDuration: policy.LeaseDuration}}
		appendCommand(command)
	}
	for i := 0; i < retries; i++ {
		id := queue.EntryID{PartitionUID: scope.PartitionUID, Position: queue.Position{Index: firstTask + uint64(i)}}
		nack := &queue.NACKInput{TokenHash: queue.TokenHash{byte(i%255 + 1)}, ExpectedRevision: 1, RetryDelay: policy.RetryMaxDelay, NextRetryGeneration: 1}
		appendCommand(queue.Command{Kind: queue.CmdRetryableNACK, QueueUID: scope.QueueUID, PartitionUID: scope.PartitionUID, EntryID: id, NACK: nack})
	}
	root := t.TempDir()
	directory, err := storage.OpenDirectory(root, identity)
	if err != nil {
		t.Fatal(err)
	}
	log, _, err := storage.OpenWAL(directory, nil)
	if err != nil {
		_ = directory.Close()
		t.Fatal(err)
	}
	if err := log.Persist(raftpb.HardState{Term: 1, Vote: 1, Commit: uint64(len(entries))}, entries); err != nil {
		_ = log.Close()
		_ = directory.Close()
		t.Fatal(err)
	}
	if err := log.Close(); err != nil {
		_ = directory.Close()
		t.Fatal(err)
	}
	if err := directory.Close(); err != nil {
		t.Fatal(err)
	}
	return root, identity
}

func TestClaimPendingCapacityShares256ProposalLimit(t *testing.T) {
	budget := NewClaimBudget()
	h := newClaimBudgetHarness(t, []uint64{1, 2, 3}, budget)
	defer func() {
		if h.cancel != nil {
			h.close(t)
		}
	}()
	leader := h.leader(t)
	seed, err := proposeFixtureBatch(leader, h.ctx, testBatchPublish("pending-claim-first", "pending-claim-second"))
	if err != nil {
		t.Fatal(err)
	}
	h.pump(t)
	select {
	case outcome := <-seed.Done:
		if outcome.Err != nil || len(outcome.Result.Items) != 2 {
			t.Fatalf("准备两个真实候选失败: %+v", outcome)
		}
	case <-h.ctx.Done():
		t.Fatal("准备Claim候选超时")
	}
	oldLeader := leader.identity.ReplicaID
	for id := range h.nodes {
		if id != oldLeader {
			h.setLink(oldLeader, id, false)
			h.setLink(id, oldLeader, false)
		}
	}
	for i := 0; i < 255; i++ {
		command := runnerPublish()
		command.Publish.Envelope.Metadata.MessageID = fmt.Sprintf("pending-old-%03d", i)
		if _, err := proposeFixtureCommand(leader, h.ctx, command); err != nil {
			t.Fatalf("第%d个真实旧单条提议未进入pending: %v", i+1, err)
		}
	}
	usage, err := readClaimOwnerUsage(h.ctx, leader)
	if err != nil || usage.pending != 255 {
		t.Fatalf("真实旧提议未占满前255个pending: usage=%+v err=%v", usage, err)
	}
	request := claimBudgetRequest(t, 1, 0)
	claimCtx, cancelClaim := context.WithCancel(h.ctx)
	claimAnswer := make(chan struct {
		outcome apicontract.ClaimOutcome
		err     error
	}, 1)
	go func() {
		outcome, claimErr := claimFixture(leader, claimCtx, request)
		claimAnswer <- struct {
			outcome apicontract.ClaimOutcome
			err     error
		}{outcome: outcome, err: claimErr}
	}()
	if status := waitClaimPendingCount(t, leader, 256); status.PendingProposals != 256 {
		cancelClaim()
		t.Fatalf("Claim 未与旧提议共享256 pending 上限: %+v", status)
	}
	cancelClaim()
	select {
	case answer := <-claimAnswer:
		if !errors.Is(answer.err, ErrUnknown) || answer.outcome.Empty {
			t.Fatalf("已接纳 Claim 取消必须返回 UNKNOWN: outcome=%+v err=%v", answer.outcome, answer.err)
		}
	case <-h.ctx.Done():
		t.Fatal("取消后的Claim没有返回UNKNOWN")
	}
	budget.mu.Lock()
	activeAfterCancel := budget.activeBytes
	budget.mu.Unlock()
	if activeAfterCancel == 0 {
		t.Fatal("caller取消提前释放了已接纳Claim的真实活动字节预算")
	}
	outcome, err := claimFixture(leader, h.ctx, request)
	if !errors.Is(err, ErrClaimOverloaded) || outcome.Empty || len(outcome.Deliveries) != 0 {
		t.Fatalf("256个真实pending占满后必须过载而非EMPTY: outcome=%+v err=%v", outcome, err)
	}
	if status := leader.Status(); status.PendingProposals != 256 {
		t.Fatalf("过载请求提前释放了已接纳pending: %+v", status)
	}
	for i := 0; i < 100 && leader.Status().Leader; i++ {
		for id, node := range h.nodes {
			if id != oldLeader {
				if err := node.Tick(h.ctx); err != nil {
					t.Fatal(err)
				}
			}
		}
		h.pump(t)
		if err := leader.Tick(h.ctx); err != nil {
			t.Fatal(err)
		}
		h.pump(t)
	}
	if leader.Status().Leader {
		t.Fatal("多数派重新选举后旧leader仍未退出")
	}
	if status := waitClaimPendingCount(t, leader, 0); status.PendingProposals != 0 {
		t.Fatalf("真实角色重置后pending未收敛: %+v", status)
	}
	usage, err = readClaimOwnerUsage(h.ctx, leader)
	if err != nil || usage.pending != 0 || usage.reserved != 0 {
		t.Fatalf("真实角色重置后owner资源未清零: usage=%+v err=%v", usage, err)
	}
	budget.mu.Lock()
	activeAfterReset, waitersAfterReset := budget.activeBytes, budget.waiters
	budget.mu.Unlock()
	if activeAfterReset != 0 || waitersAfterReset != 0 {
		t.Fatalf("真实角色重置后Claim共享预算未归零: active=%d waiters=%d", activeAfterReset, waitersAfterReset)
	}
}

func TestClaimFrameBudgetSharesActualBatchFrameBytes(t *testing.T) {
	budget := NewClaimBudget()
	h := newClaimBudgetHarness(t, []uint64{1, 2, 3}, budget)
	var pending []struct {
		proposal BatchProposal
		cancel   context.CancelFunc
	}
	defer func() {
		for _, item := range pending {
			item.cancel()
		}
		if h.cancel != nil {
			h.close(t)
		}
	}()
	leader := h.leader(t)
	seed, err := proposeFixtureBatch(leader, h.ctx, testBatchPublish("claim-frame-candidate"))
	if err != nil {
		t.Fatal(err)
	}
	h.pump(t)
	select {
	case outcome := <-seed.Done:
		if outcome.Err != nil || len(outcome.Result.Items) != 1 {
			t.Fatalf("准备Claim候选失败: %+v", outcome)
		}
	case <-h.ctx.Done():
		t.Fatal("准备Claim候选超时")
	}
	oldLeader := leader.identity.ReplicaID
	for id := range h.nodes {
		if id != oldLeader {
			h.setLink(oldLeader, id, false)
			h.setLink(id, oldLeader, false)
		}
	}
	var expectedBytes uint64
	for i := 0; i < 64; i++ {
		usage, err := readClaimOwnerUsage(h.ctx, leader)
		if err != nil {
			t.Fatal(err)
		}
		if maxPendingBatchFrameBytes-usage.frameBytes < 1<<20 {
			break
		}
		command := claimBudgetBatch(fmt.Sprintf("claim-frame-700k-%02d", i), 700_000)
		proposal, cancel := proposeClaimBudgetBatch(t, h.ctx, leader, command)
		pending = append(pending, struct {
			proposal BatchProposal
			cancel   context.CancelFunc
		}{proposal: proposal, cancel: cancel})
		frame, err := claimBudgetEncodedBatch(leader, command, proposal.Origin.Sequence)
		if err != nil {
			t.Fatalf("计算已接纳700KB BATCH真实帧长度失败: %v", err)
		}
		expectedBytes += uint64(len(frame))
	}
	usage, err := readClaimOwnerUsage(h.ctx, leader)
	if err != nil {
		t.Fatal(err)
	}
	if usage.frameBytes != expectedBytes || maxPendingBatchFrameBytes-usage.frameBytes >= 1<<20 {
		t.Fatalf("700KB真实BATCH未把共享额度填至剩余不足1MiB: usage=%+v expected=%d", usage, expectedBytes)
	}
	remaining := maxPendingBatchFrameBytes - usage.frameBytes
	sequence := leader.sequence.Load() + 1
	low, high, bestSize, bestFrameBytes := 0, 700_000, -1, 0
	for low <= high {
		middle := low + (high-low)/2
		command := claimBudgetBatch("claim-frame-fill", middle)
		frame, err := claimBudgetEncodedBatch(leader, command, sequence)
		if err != nil {
			t.Fatalf("计算binary search BATCH真实帧长度失败: %v", err)
		}
		if uint64(len(frame)) <= remaining {
			bestSize, bestFrameBytes = middle, len(frame)
			low = middle + 1
		} else {
			high = middle - 1
		}
	}
	if bestSize < 0 || remaining-uint64(bestFrameBytes) > 20 {
		t.Fatalf("无法以实际编码帧填至额度余量20字节内: remaining=%d best=%d", remaining, bestFrameBytes)
	}
	fill := claimBudgetBatch("claim-frame-fill", bestSize)
	proposal, cancelFill := proposeClaimBudgetBatch(t, h.ctx, leader, fill)
	pending = append(pending, struct {
		proposal BatchProposal
		cancel   context.CancelFunc
	}{proposal: proposal, cancel: cancelFill})
	if proposal.Origin.Sequence != sequence {
		t.Fatalf("预估 BATCH origin 与真实分配不符: got=%d want=%d", proposal.Origin.Sequence, sequence)
	}
	actualFill, err := claimBudgetEncodedBatch(leader, fill, proposal.Origin.Sequence)
	if err != nil || len(actualFill) != bestFrameBytes {
		t.Fatalf("binary search预估帧长不等于真实 BATCH: got=%d want=%d err=%v", len(actualFill), bestFrameBytes, err)
	}
	usage, err = readClaimOwnerUsage(h.ctx, leader)
	if err != nil {
		t.Fatal(err)
	}
	if usage.frameBytes != expectedBytes+uint64(len(actualFill)) || maxPendingBatchFrameBytes-usage.frameBytes > 20 {
		t.Fatalf("BATCH共享帧额度未填到余量20字节内: usage=%+v expected=%d actual=%d", usage, expectedBytes, len(actualFill))
	}
	request := claimBudgetRequest(t, 1, 0)
	before := leader.Status()
	outcome, err := claimFixture(leader, h.ctx, request)
	if !errors.Is(err, ErrClaimOverloaded) || outcome.Empty || len(outcome.Deliveries) != 0 {
		t.Fatalf("Claim必须共享真实BATCH帧额度并过载，不能EMPTY或独立再占16MiB: outcome=%+v err=%v", outcome, err)
	}
	after := leader.Status()
	if after.PendingProposals != before.PendingProposals || after.Leased != before.Leased {
		t.Fatalf("帧预算拒绝仍追加提议或创建lease: before=%+v after=%+v", before, after)
	}
	usageAfter, err := readClaimOwnerUsage(h.ctx, leader)
	if err != nil || usageAfter.frameBytes != usage.frameBytes {
		t.Fatalf("拒绝Claim改变了实际BATCH帧累计额度: before=%+v after=%+v err=%v", usage, usageAfter, err)
	}
}

type claimOwnerUsage struct {
	pending    int
	reserved   uint64
	frameBytes uint64
}

func readClaimOwnerUsage(ctx context.Context, runner *Runner) (claimOwnerUsage, error) {
	var usage claimOwnerUsage
	err := runner.Read(ctx, func(queue.ReadView) error {
		usage.pending = len(runner.pending)
		usage.reserved = runner.reserved
		usage.frameBytes = runner.batchPendingBytes
		return nil
	})
	return usage, err
}

func claimBudgetRequest(t *testing.T, maxMessages uint32, wait time.Duration) apicontract.ClaimRequest {
	t.Helper()
	request, err := apicontract.NormalizeClaim(&apiv1.ClaimRequest{Target: &apiv1.QueueTarget{ClusterUid: "c", QueueUid: "q", PartitionUid: "p", PlacementEpoch: 1}, MaxMessages: maxMessages, WaitTimeoutMs: uint32(wait / time.Millisecond), MaxResponseBytes: 4 << 20})
	if err != nil {
		t.Fatal(err)
	}
	return request
}

func waitClaimPendingCount(t *testing.T, runner *Runner, want uint64) Status {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		status := runner.Status()
		if status.PendingProposals == want {
			return status
		}
		time.Sleep(time.Millisecond)
	}
	status := runner.Status()
	t.Fatalf("Claim pending 数未收敛到%d: %+v", want, status)
	return Status{}
}

func newClaimBudgetHarness(t *testing.T, ids []uint64, budget *ClaimBudget) *harness {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	h := &harness{nodes: make(map[uint64]*Runner), transport: &harnessTransport{links: make(map[[2]uint64]bool)}, ctx: ctx, cancel: cancel}
	for _, id := range ids {
		runner, err := openAuthorizedOwnerFixture(t, Options{DataDir: t.TempDir(), Identity: runnerIdentity(ids, id), ManualTicks: true, Transport: h.transport, ClaimBudget: budget})
		if err != nil {
			h.close(t)
			t.Fatal(err)
		}
		h.nodes[id] = runner
	}
	return h
}

func claimBudgetBatch(messageID string, bodyBytes int) queue.BatchCommand {
	policy := queue.DefaultTaskPolicy(1)
	policy.MaxMessageBytes = 1 << 20
	return queue.BatchCommand{Kind: queue.CmdPublishBatch, QueueUID: "q", PartitionUID: "p", Publish: &queue.PublishBatchInput{Policy: policy, Envelopes: []queue.MessageEnvelope{{Metadata: queue.EnvelopeMetadata{MessageID: messageID}, Body: make([]byte, bodyBytes)}}}}
}

func claimBudgetEncodedBatch(runner *Runner, command queue.BatchCommand, sequence uint64) ([]byte, error) {
	owned := command.Clone()
	source, err := ownerFixtureSource(runner)
	if err != nil {
		return nil, err
	}
	return logcodec.Encode(logcodec.Frame{Kind: logcodec.KindBatch, Scope: runner.identity.Scope, Origin: logcodec.Origin{ReplicaID: runner.identity.ReplicaID, RunID: runner.directory.RunID(), Sequence: sequence}, Batch: &owned, ExecutionSource: source})
}

func proposeClaimBudgetBatch(t *testing.T, ctx context.Context, runner *Runner, command queue.BatchCommand) (BatchProposal, context.CancelFunc) {
	t.Helper()
	proposalCtx, cancel := context.WithCancel(ctx)
	proposal, err := proposeFixtureBatch(runner, proposalCtx, command)
	if err != nil {
		cancel()
		t.Fatalf("提交 pending BATCH 失败: %v", err)
	}
	return proposal, cancel
}
