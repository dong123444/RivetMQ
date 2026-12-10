package partition

import (
	"context"
	"crypto/sha256"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"github.com/dong123444/RivetMQ/internal/apicontract"
	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/storage"
)

type observationContextKey struct{}

type operationStart struct {
	operation ObservationOperation
	scope     logcodec.Scope
	phase     SnapshotObservationPhase
	value     string
	span      *recordedOperationSpan
}

func (o *recordingOperationObserver) StartSnapshot(ctx context.Context, scope logcodec.Scope, phase SnapshotObservationPhase) OperationSpan {
	span := &recordedOperationSpan{ends: o.ends, phase: phase, onEnd: func() {
		if o.onSnapshotEnd != nil {
			o.onSnapshotEnd(phase)
		}
	}}
	o.starts <- operationStart{operation: ObserveSnapshot, scope: scope, phase: phase, span: span}
	return span
}

type operationEnd struct {
	result   ObservationResult
	position queue.Position
	term     uint64
	phase    SnapshotObservationPhase
}

type recordingOperationObserver struct {
	starts        chan operationStart
	ends          chan operationEnd
	onSnapshotEnd func(SnapshotObservationPhase)
}

func (o *recordingOperationObserver) StartOperation(ctx context.Context, operation ObservationOperation, scope logcodec.Scope) (context.Context, OperationSpan) {
	span := &recordedOperationSpan{ends: o.ends}
	value, _ := ctx.Value(observationContextKey{}).(string)
	o.starts <- operationStart{operation: operation, scope: scope, value: value, span: span}
	return ctx, span
}

type recordedOperationSpan struct {
	ends  chan<- operationEnd
	onEnd func()
	phase SnapshotObservationPhase
}

func (s *recordedOperationSpan) End(result ObservationResult, position queue.Position, term uint64) {
	if s.onEnd != nil {
		s.onEnd()
	}
	s.ends <- operationEnd{result: result, position: position, term: term, phase: s.phase}
}

func TestProposalObservationEndsOnlyAfterActualApply(t *testing.T) {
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
	observer := &recordingOperationObserver{starts: make(chan operationStart, 2), ends: make(chan operationEnd, 2)}
	if err := leader.Read(h.ctx, func(queue.ReadView) error {
		leader.options.OperationObserver = observer
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	callerCtx, cancel := context.WithCancel(context.WithValue(h.ctx, observationContextKey{}, "trace-parent-sentinel"))
	proposal, err := proposeFixtureCommand(leader, callerCtx, runnerPublish())
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	var started operationStart
	select {
	case started = <-observer.starts:
	case <-time.After(time.Second):
		cancel()
		t.Fatal("已接受的single proposal没有启动受限operation span")
	}
	if started.operation != ObservePublish || started.scope != leader.identity.Scope || started.value != "trace-parent-sentinel" {
		cancel()
		t.Fatalf("operation span丢失固定操作、scope或上游trace context：%+v", started)
	}
	cancel()
	select {
	case outcome := <-proposal.Done:
		if outcome.Err == nil {
			t.Fatalf("隔离无quorum的调用方取消不应产生确定结果：%+v", outcome)
		}
	case <-time.After(time.Second):
		t.Fatal("调用方取消没有收到UNKNOWN完成通知")
	}
	select {
	case ended := <-observer.ends:
		t.Fatalf("UNKNOWN通知不能在proposal实际apply前结束span：%+v", ended)
	case <-time.After(20 * time.Millisecond):
	}

	for id := range h.nodes {
		if id != leader.identity.ReplicaID {
			h.setLink(leader.identity.ReplicaID, id, true)
			h.setLink(id, leader.identity.ReplicaID, true)
		}
	}
	if err := leader.Tick(h.ctx); err != nil {
		t.Fatal(err)
	}
	h.pump(t)
	select {
	case ended := <-observer.ends:
		if ended.result != ObserveApplied || ended.position.Index == 0 || ended.term == 0 {
			t.Fatalf("span应在权威apply后以真实位置和固定APPLIED结果结束：%+v", ended)
		}
	case <-h.ctx.Done():
		t.Fatal("proposal实际提交后observer span没有结束")
	}
}

func TestOperationObserverHelpersRejectArbitraryNamesAndRecoverPanic(t *testing.T) {
	ctx := context.Background()
	if validObservationOperation(ObservationOperation("publish body=secret")) || validObservationResult(ObservationResult("error: secret")) {
		t.Fatal("观测API只允许固定operation/result枚举")
	}
	panicking := operationObserverFunc(func(context.Context, ObservationOperation, logcodec.Scope) (context.Context, OperationSpan) {
		panic("must never escape")
	})
	child, span := startOperationObserver(panicking, ctx, ObservePublish, logcodec.Scope{QueueUID: "q", PartitionUID: "p"})
	if child != ctx || span != nil {
		t.Fatalf("observer panic应被隔离并退化为原context：child=%v span=%v", child, span)
	}
}

func TestSnapshotObservationEndsAfterReadViewActuallyCloses(t *testing.T) {
	r, _, _, ctx, cancel := snapshotSingleNode(t, nil)
	defer cancel()
	defer func() {
		if err := r.Close(ctx); err != nil {
			t.Error(err)
		}
	}()
	snapshotCommit(t, r, ctx, runnerPublish())
	observer := &recordingOperationObserver{starts: make(chan operationStart, 1), ends: make(chan operationEnd, 1)}
	entered, release := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	defer releaseOnce.Do(func() { close(release) })
	if err := r.Read(ctx, func(queue.ReadView) error {
		r.options.OperationObserver = observer
		r.snapshotOps.closeRead = func(view *storage.StateSnapshotRead) error {
			close(entered)
			<-release
			return view.Close()
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	build, err := r.BeginSnapshotBuild(ctx, storage.DefaultStateSnapshotReadLimits())
	if err != nil {
		t.Fatal(err)
	}
	select {
	case start := <-observer.starts:
		if start.operation != ObserveSnapshot || start.scope != r.identity.Scope {
			t.Fatalf("snapshot span元数据错误：%+v", start)
		}
	case <-time.After(time.Second):
		t.Fatal("真实StateSnapshotRead没有启动snapshot span")
	}
	closeDone := make(chan error, 1)
	go func() { closeDone <- build.Close() }()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("SnapshotBuild.Close没有进入真实read view关闭")
	}
	select {
	case ended := <-observer.ends:
		t.Fatalf("read view仍在native close中，span不能提前结束：%+v", ended)
	case <-time.After(20 * time.Millisecond):
	}
	releaseOnce.Do(func() { close(release) })
	select {
	case err := <-closeDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	select {
	case ended := <-observer.ends:
		if ended.result != ObserveUnknown {
			t.Fatalf("未发布build关闭应以固定unknown结果结束：%+v", ended)
		}
	case <-ctx.Done():
		t.Fatal("read view退出后snapshot span仍未结束")
	}
}

type operationObserverFunc func(context.Context, ObservationOperation, logcodec.Scope) (context.Context, OperationSpan)

func (f operationObserverFunc) StartOperation(ctx context.Context, operation ObservationOperation, scope logcodec.Scope) (context.Context, OperationSpan) {
	return f(ctx, operation, scope)
}

type observationEventSink struct{ events chan Event }

func (s *observationEventSink) Emit(event Event) {
	select {
	case s.events <- event:
	default:
	}
}

func openObservationEventRunner(t *testing.T, sink EventSink, hook storage.Hook) (*Runner, context.Context, context.CancelFunc) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	r, err := openAuthorizedOwnerFixture(t, Options{DataDir: t.TempDir(), Identity: runnerIdentity([]uint64{1}, 1), ManualTicks: true, EventSink: sink, Hook: hook})
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	if err := r.Campaign(ctx); err != nil {
		_ = r.Close(ctx)
		cancel()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := r.Close(ctx); err != nil {
			t.Errorf("关闭观测测试Runner: %v", err)
		}
		cancel()
	})
	return r, ctx, cancel
}

func waitObservationEvent(t *testing.T, sink *observationEventSink, match func(Event) bool) Event {
	t.Helper()
	deadline := time.NewTimer(time.Second)
	defer deadline.Stop()
	for {
		select {
		case event := <-sink.events:
			if match(event) {
				return event
			}
		case <-deadline.C:
			t.Fatal("真实owner观测事件未在期限内到达")
			return Event{}
		}
	}
}

func TestOwnerClaimExpireAndLateACKEventsCarryReducerFacts(t *testing.T) {
	sink := &observationEventSink{events: make(chan Event, 64)}
	r, ctx, _ := openObservationEventRunner(t, sink, nil)
	publish := snapshotCommit(t, r, ctx, runnerPublish())
	publishEvent := waitObservationEvent(t, sink, func(event Event) bool {
		return event.Kind == "APPLY" && event.Position.Index == publish.AppliedPosition.Index
	})
	if publishEvent.Result != ObserveApplied {
		t.Fatalf("真实Publish apply事件结果错误: %+v", publishEvent)
	}
	request, err := apicontract.NormalizeClaim(&apiv1.ClaimRequest{
		Target:      &apiv1.QueueTarget{ClusterUid: "c", QueueUid: "q", PartitionUid: "p", PlacementEpoch: 1},
		MaxMessages: 1, WaitTimeoutMs: 0, MaxResponseBytes: 4 << 20,
	})
	if err != nil {
		t.Fatal(err)
	}
	claimed, err := claimFixture(r, ctx, request)
	if err != nil || len(claimed.Deliveries) != 1 {
		t.Fatalf("真实Claim失败: deliveries=%d err=%v", len(claimed.Deliveries), err)
	}
	delivery := claimed.Deliveries[0]
	claimResult := delivery.Result()
	claimEvent := waitObservationEvent(t, sink, func(event Event) bool {
		return event.Kind == "CLAIM" && event.Position.Index == claimResult.AppliedPosition.Index
	})
	if claimEvent.DeliveryCount != 1 || claimEvent.Kind != "CLAIM" {
		t.Fatalf("Claim事件必须携带真实DeliveryCount：%+v", claimEvent)
	}

	rawToken := delivery.RawToken()
	tokenHash := queue.TokenHash(sha256.Sum256(rawToken))
	for i := range rawToken {
		rawToken[i] = 0
	}
	expire := queue.Command{Kind: queue.CmdExpire, QueueUID: "q", PartitionUID: "p", EntryID: claimResult.EntryID, Generation: claimResult.Generation,
		Expire: &queue.ExpireInput{TokenHash: tokenHash, ExpectedRevision: claimResult.LeaseRevision, RetryDelay: time.Second, NextRetryGeneration: 1}}
	expireResult := snapshotCommit(t, r, ctx, expire)
	expireEvent := waitObservationEvent(t, sink, func(event Event) bool {
		return event.Kind == "EXPIRE" && event.Position.Index == expireResult.AppliedPosition.Index
	})
	if expireEvent.DeliveryCount != 1 {
		t.Fatalf("Expire事件必须携带真实DeliveryCount：%+v", expireEvent)
	}

	lateACK := queue.Command{Kind: queue.CmdACK, QueueUID: "q", PartitionUID: "p", EntryID: claimResult.EntryID, Generation: claimResult.Generation, ACK: &queue.ACKInput{TokenHash: tokenHash}}
	staleLateACK := lateACK
	staleLateACK.Generation++
	staleProposal, err := proposeFixtureCommand(r, ctx, staleLateACK)
	if err != nil {
		t.Fatal(err)
	}
	var staleOutcome Outcome
	select {
	case staleOutcome = <-staleProposal.Done:
	case <-ctx.Done():
		t.Fatal("匹配旧late token的stale generation ACK未完成")
	}
	if staleOutcome.Err != nil || staleOutcome.Result.Code != queue.CodeStaleFence {
		t.Fatalf("generation不匹配的late token应由状态机明确拒绝：%+v", staleOutcome)
	}
	staleEvent := waitObservationEvent(t, sink, func(event Event) bool {
		return event.Kind == "ACK" && event.LateACK == LateACKRejected && event.Code == string(queue.CodeStaleFence) && event.Position.Index > expireResult.AppliedPosition.Index
	})
	if staleEvent.LateACK != LateACKRejected || staleEvent.Result != ObserveRejected {
		t.Fatalf("只有前态旧token匹配且状态机给出fence拒绝时才标记LateACKRejected：%+v", staleEvent)
	}

	lateResult := snapshotCommit(t, r, ctx, lateACK)
	lateEvent := waitObservationEvent(t, sink, func(event Event) bool {
		return event.Kind == "ACK" && event.Position.Index == lateResult.AppliedPosition.Index
	})
	if lateEvent.LateACK != LateACKAccepted || lateEvent.Result != ObserveApplied {
		t.Fatalf("LateACK仅能由旧token匹配且状态机接受后标记：%+v", lateEvent)
	}
	if lateResult.Code != queue.CodeApplied {
		t.Fatalf("状态机实际接受的late ACK结果错误: %+v", lateResult)
	}

	// 不匹配令牌只证明普通ACK拒绝，不足以证明这是旧Delivery的late ACK。
	wrongACK := queue.Command{Kind: queue.CmdACK, QueueUID: "q", PartitionUID: "p", EntryID: claimResult.EntryID, Generation: claimResult.Generation, ACK: &queue.ACKInput{TokenHash: queue.TokenHash{9}}}
	wrongProposal, err := proposeFixtureCommand(r, ctx, wrongACK)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case outcome := <-wrongProposal.Done:
		if outcome.Err != nil || outcome.Result.Code != queue.CodeConflict && outcome.Result.Code != queue.CodeStaleFence {
			t.Fatalf("不匹配ACK未得到真实状态机拒绝: %+v", outcome)
		}
	case <-ctx.Done():
		t.Fatal("不匹配ACK未完成")
	}
	wrongEvent := waitObservationEvent(t, sink, func(event Event) bool {
		return event.Kind == "ACK" && event.Position.Index > lateResult.AppliedPosition.Index && (event.Code == string(queue.CodeConflict) || event.Code == string(queue.CodeStaleFence))
	})
	if wrongEvent.LateACK != "" {
		t.Fatalf("普通ACK不匹配不能伪称late ACK：%+v", wrongEvent)
	}
}

func TestOwnerACKBatchLateTokenFactsRemainPerItem(t *testing.T) {
	sink := &observationEventSink{events: make(chan Event, 64)}
	r, ctx, _ := openObservationEventRunner(t, sink, nil)
	publish := snapshotCommit(t, r, ctx, runnerPublish())
	if publish.Code != queue.CodeApplied {
		t.Fatalf("Publish失败: %+v", publish)
	}
	request, err := apicontract.NormalizeClaim(&apiv1.ClaimRequest{
		Target:      &apiv1.QueueTarget{ClusterUid: "c", QueueUid: "q", PartitionUid: "p", PlacementEpoch: 1},
		MaxMessages: 1, WaitTimeoutMs: 0, MaxResponseBytes: 4 << 20,
	})
	if err != nil {
		t.Fatal(err)
	}
	claimed, err := claimFixture(r, ctx, request)
	if err != nil || len(claimed.Deliveries) != 1 {
		t.Fatalf("真实Claim失败: deliveries=%d err=%v", len(claimed.Deliveries), err)
	}
	delivery := claimed.Deliveries[0]
	claim := delivery.Result()
	rawToken := delivery.RawToken()
	tokenHash := queue.TokenHash(sha256.Sum256(rawToken))
	for i := range rawToken {
		rawToken[i] = 0
	}
	expire := queue.Command{Kind: queue.CmdExpire, QueueUID: "q", PartitionUID: "p", EntryID: claim.EntryID, Generation: claim.Generation,
		Expire: &queue.ExpireInput{TokenHash: tokenHash, ExpectedRevision: claim.LeaseRevision, RetryDelay: time.Second, NextRetryGeneration: 1}}
	if result := snapshotCommit(t, r, ctx, expire); result.Code != queue.CodeApplied {
		t.Fatalf("Expire失败: %+v", result)
	}
	proposeACKBatch := func(item queue.ACKBatchItem) queue.ResultCode {
		t.Helper()
		proposal, proposeErr := proposeFixtureBatch(r, ctx, queue.BatchCommand{Kind: queue.CmdACKBatch, QueueUID: "q", PartitionUID: "p", ACK: &queue.ACKBatchInput{Items: []queue.ACKBatchItem{item}}})
		if proposeErr != nil {
			t.Fatal(proposeErr)
		}
		select {
		case outcome := <-proposal.Done:
			if outcome.Err != nil || len(outcome.Result.Items) != 1 {
				t.Fatalf("ACKBatch未返回单项权威结果: %+v", outcome)
			}
			return outcome.Result.Items[0].Code
		case <-ctx.Done():
			t.Fatal("ACKBatch未完成")
			return ""
		}
	}
	valid := queue.ACKBatchItem{EntryID: claim.EntryID, Generation: claim.Generation, TokenHash: tokenHash}
	stale := valid
	stale.Generation++
	if code := proposeACKBatch(stale); code != queue.CodeStaleFence {
		t.Fatalf("批量旧token的generation fence应实际拒绝，得到%s", code)
	}
	rejected := waitObservationEvent(t, sink, func(event Event) bool { return event.Kind == "ACK" && event.LateACK == LateACKRejected })
	if rejected.Result != ObserveRejected {
		t.Fatalf("批量LateACK拒绝未保留固定结果：%+v", rejected)
	}
	wrong := valid
	wrong.TokenHash[0] ^= 0xff
	if code := proposeACKBatch(wrong); code != queue.CodeStaleFence {
		t.Fatalf("不匹配hash的批量ACK应由状态机拒绝，得到%s", code)
	}
	select {
	case event := <-sink.events:
		if event.Kind == "ACK" && event.LateACK == LateACKRejected {
			t.Fatalf("不匹配hash不能产生LateACK拒绝事件：%+v", event)
		}
	case <-time.After(20 * time.Millisecond):
	}
	if code := proposeACKBatch(valid); code != queue.CodeApplied {
		t.Fatalf("有效旧token批量ACK应被接受，得到%s", code)
	}
	accepted := waitObservationEvent(t, sink, func(event Event) bool { return event.Kind == "ACK" && event.LateACK == LateACKAccepted })
	if accepted.Result != ObserveApplied {
		t.Fatalf("批量LateACK接受未保留固定结果：%+v", accepted)
	}
}

func TestOwnerStorageFailureSignalUsesActualFaultSource(t *testing.T) {
	for _, test := range []struct {
		name    string
		point   storage.Point
		want    StorageFailure
		forbid  StorageFailure
		isCause error
	}{
		{name: "before-database-commit", point: storage.BeforeDBCommit, want: FailureDBTransaction, forbid: FailureBodyWrite, isCause: storage.ErrDBTransaction},
		{name: "after-body-append", point: storage.AfterBodyAppend, want: FailureBodyWrite, forbid: FailureDBTransaction, isCause: storage.ErrBodyWrite},
	} {
		t.Run(test.name, func(t *testing.T) {
			var armed atomic.Bool
			hook := func(point storage.Point) error {
				if armed.Load() && point == test.point {
					return errors.New("injected storage failure")
				}
				return nil
			}
			sink := &observationEventSink{events: make(chan Event, 64)}
			r, ctx, _ := openObservationEventRunner(t, sink, hook)
			armed.Store(true)
			proposal, err := proposeFixtureCommand(r, ctx, runnerPublish())
			if proposal.Origin.Sequence == 0 || err == nil || !errors.Is(err, ErrUnknown) || !errors.Is(err, test.isCause) {
				t.Fatalf("真实同步owner故障必须保留已提议的origin、Unknown及storage来源: proposal=%+v err=%v", proposal, err)
			}
			event := waitObservationEvent(t, sink, func(event Event) bool { return event.Kind == "STORAGE_FAILURE" })
			if event.Failure != test.want {
				t.Fatalf("故障事件应由明确底层来源决定：got=%s want=%s", event.Failure, test.want)
			}
			select {
			case event := <-sink.events:
				if event.Kind == "STORAGE_FAILURE" && event.Failure == test.forbid {
					t.Fatalf("不能把一个IO_FAULT同时伪标为不同故障来源：%+v", event)
				}
			case <-time.After(20 * time.Millisecond):
			}
			closeCtx, closeCancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer closeCancel()
			if closeErr := r.Close(closeCtx); closeErr != nil {
				t.Fatalf("真实storage故障后的owner未能独立收尾: %v", closeErr)
			}
		})
	}
}

func TestOwnerBodyValidationFaultEmitsFixedFailureEvent(t *testing.T) {
	sink := &observationEventSink{events: make(chan Event, 64)}
	r, ctx, _ := openObservationEventRunner(t, sink, nil)
	published := snapshotCommit(t, r, ctx, runnerPublish())
	waitObservationEvent(t, sink, func(event Event) bool {
		return event.Kind == "APPLY" && event.Position.Index == published.AppliedPosition.Index
	})
	entries, err := os.ReadDir(r.body.Directory())
	if err != nil || len(entries) == 0 {
		t.Fatalf("无法定位真实正文段: entries=%d err=%v", len(entries), err)
	}
	if _, err := r.body.CutForSnapshot(); err != nil {
		t.Fatalf("关闭当前正文段写句柄失败: %v", err)
	}
	bodyPath := filepath.Join(r.body.Directory(), entries[0].Name())
	if err := os.Truncate(bodyPath, 0); err != nil {
		t.Fatalf("无法破坏测试正文段: %v", err)
	}
	request, err := apicontract.NormalizeClaim(&apiv1.ClaimRequest{
		Target:      &apiv1.QueueTarget{ClusterUid: "c", QueueUid: "q", PartitionUid: "p", PlacementEpoch: 1},
		MaxMessages: 1, WaitTimeoutMs: 0, MaxResponseBytes: 4 << 20,
	})
	if err != nil {
		t.Fatal(err)
	}
	_, err = claimFixture(r, ctx, request)
	var fault *storage.Fault
	var faultCode storage.FaultCode
	if errors.As(err, &fault) {
		faultCode = fault.Code
	}
	if fault == nil || fault.Code != storage.FaultIO {
		t.Fatalf("正文段读取失败应返回实际FaultIO分类，得到 %s", faultCode)
	}
	if r.Status().Enabled {
		t.Fatal("真实正文读取故障应按owner合同停用该Runner")
	}
	event := waitObservationEvent(t, sink, func(event Event) bool { return event.Kind == "STORAGE_FAILURE" })
	if event.Failure != FailureBodyCorrupt {
		t.Fatalf("截断段必须按实际格式校验来源归为body_corrupt：%+v", event)
	}
	if strings.Contains(event.Code, "sentinel") || strings.Contains(event.Code, "token") || strings.Contains(event.Code, "body") {
		t.Fatal("存储故障事件的固定code字段泄漏了原始原因或敏感内容")
	}
}

func TestOwnerMissingBodyHasSeparateFixedFailureCategory(t *testing.T) {
	sink := &observationEventSink{events: make(chan Event, 64)}
	r, ctx, _ := openObservationEventRunner(t, sink, nil)
	published := snapshotCommit(t, r, ctx, runnerPublish())
	waitObservationEvent(t, sink, func(event Event) bool {
		return event.Kind == "APPLY" && event.Position.Index == published.AppliedPosition.Index
	})
	entries, err := os.ReadDir(r.body.Directory())
	if err != nil || len(entries) == 0 {
		t.Fatalf("无法定位真实正文段: entries=%d err=%v", len(entries), err)
	}
	if _, err := r.body.CutForSnapshot(); err != nil {
		t.Fatalf("关闭当前正文段写句柄失败: %v", err)
	}
	if err := os.Remove(filepath.Join(r.body.Directory(), entries[0].Name())); err != nil {
		t.Fatalf("无法移除测试正文段: %v", err)
	}
	request, err := apicontract.NormalizeClaim(&apiv1.ClaimRequest{
		Target:      &apiv1.QueueTarget{ClusterUid: "c", QueueUid: "q", PartitionUid: "p", PlacementEpoch: 1},
		MaxMessages: 1, WaitTimeoutMs: 0, MaxResponseBytes: 4 << 20,
	})
	if err != nil {
		t.Fatal(err)
	}
	_, err = claimFixture(r, ctx, request)
	var fault *storage.Fault
	if !errors.As(err, &fault) || fault.Code != storage.FaultIO || r.Status().Enabled {
		t.Fatalf("缺少正文段应保持真实FaultIO与owner停用语义: err=%v status=%+v", err, r.Status())
	}
	event := waitObservationEvent(t, sink, func(event Event) bool { return event.Kind == "STORAGE_FAILURE" })
	if event.Failure != FailureBodyMissing {
		t.Fatalf("只有os.IsNotExist边界可归类body_missing：%+v", event)
	}
}

func TestOwnerPublishEmitsSeparateWALBodyAndApplyDurations(t *testing.T) {
	sink := &observationEventSink{events: make(chan Event, 64)}
	r, ctx, _ := openObservationEventRunner(t, sink, nil)
	syncSource, ok := r.log.(interface {
		LastSyncSequence() uint64
		LastSyncDuration() time.Duration
	})
	if !ok {
		t.Fatal("真实Raft日志必须公开底层Sync序号与耗时")
	}
	sequenceBefore := syncSource.LastSyncSequence()
	result := snapshotCommit(t, r, ctx, runnerPublish())
	if sequenceAfter := syncSource.LastSyncSequence(); sequenceAfter <= sequenceBefore {
		t.Fatalf("真实Publish必须执行至少一次底层WAL Sync：before=%d after=%d", sequenceBefore, sequenceAfter)
	}
	for _, stage := range []StorageStage{StageWALSync, StageBodyAppend, StageDBTransaction} {
		event := waitObservationEvent(t, sink, func(event Event) bool {
			return event.Kind == "STORAGE_STAGE" && event.Stage == stage && event.Position.Index == result.AppliedPosition.Index
		})
		if stage == StageWALSync {
			if event.Duration < 0 || event.Duration != syncSource.LastSyncDuration() {
				t.Errorf("WAL事件必须匹配实际Writer.Sync耗时且允许原生0ns：event=%s actual=%s", event.Duration, syncSource.LastSyncDuration())
			}
		} else if event.Duration <= 0 {
			t.Errorf("%s事件必须报告真实独立阶段耗时：%+v", stage, event)
		}
	}
}

func TestOwnerNoSyncReadyDoesNotRepeatPreviousWALDuration(t *testing.T) {
	sink := &observationEventSink{events: make(chan Event, 64)}
	r, ctx, _ := openObservationEventRunner(t, sink, nil)
	result := snapshotCommit(t, r, ctx, runnerPublish())
	waitObservationEvent(t, sink, func(event Event) bool {
		return event.Kind == "APPLY" && event.Position.Index == result.AppliedPosition.Index
	})
	syncSource, ok := r.log.(interface{ LastSyncSequence() uint64 })
	if !ok {
		t.Fatal("真实Raft日志必须公开本次运行内的Sync序号")
	}
	before := syncSource.LastSyncSequence()
	if err := r.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	if err := r.Read(ctx, func(queue.ReadView) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if after := syncSource.LastSyncSequence(); after != before {
		t.Fatalf("无持久化状态变化的Ready不应调用Writer.Sync：before=%d after=%d", before, after)
	}
	deadline := time.NewTimer(20 * time.Millisecond)
	defer deadline.Stop()
	for {
		select {
		case event := <-sink.events:
			if event.Kind == "STORAGE_STAGE" && event.Stage == StageWALSync {
				t.Fatalf("无Sync调用不得复用旧耗时重复计数：%+v", event)
			}
		case <-deadline.C:
			return
		}
	}
}

func TestOwnerPublishBatchReportsTotalBodyAppendTime(t *testing.T) {
	sink := &observationEventSink{events: make(chan Event, 64)}
	hook := func(point storage.Point) error {
		if point == storage.BeforeBodyAppend {
			time.Sleep(5 * time.Millisecond)
		}
		return nil
	}
	r, ctx, _ := openObservationEventRunner(t, sink, hook)
	proposal, err := proposeFixtureBatch(r, ctx, testBatchPublish("metric-body-a", "metric-body-b", "metric-body-c"))
	if err != nil {
		t.Fatal(err)
	}
	var outcome BatchOutcome
	select {
	case outcome = <-proposal.Done:
	case <-ctx.Done():
		t.Fatalf("三项PublishBatch未完成: %v", ctx.Err())
	}
	if outcome.Err != nil || len(outcome.Result.Items) != 3 || outcome.Result.Items[0].AppliedPosition.Index == 0 {
		t.Fatalf("三项PublishBatch结果无效: %+v", outcome)
	}
	index := outcome.Result.Items[0].AppliedPosition.Index
	event := waitObservationEvent(t, sink, func(event Event) bool {
		return event.Kind == "STORAGE_STAGE" && event.Stage == StageBodyAppend && event.Position.Index == index
	})
	if event.Duration < 12*time.Millisecond {
		t.Fatalf("PublishBatch正文阶段应累计三次真实Append耗时，不可只报告末项：%v", event.Duration)
	}
	select {
	case duplicate := <-sink.events:
		if duplicate.Kind == "STORAGE_STAGE" && duplicate.Stage == StageBodyAppend && duplicate.Position.Index == index {
			t.Fatalf("同一批次应导出聚合后的单个正文阶段事件：%+v", duplicate)
		}
	case <-time.After(20 * time.Millisecond):
	}
}
