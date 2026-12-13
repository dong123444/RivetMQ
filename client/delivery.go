package client

import (
	"context"
	"encoding/json"
	"errors"
	"math/rand"
	"sync"
	"time"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"github.com/dong123444/RivetMQ/internal/apicontract"
)

// Delivery 持有一次 Claim 的敏感 token。所有公共读取返回值副本。
type Delivery struct {
	client             *Client
	consumer           *Consumer
	stateMu            sync.RWMutex
	target             QueueTarget
	entry              EntryID
	generation         uint64
	deliveryCount      uint32
	revision           uint64
	leaseDuration      time.Duration
	leaseDeadline      time.Time
	message            Message
	token              []byte
	handlerCancel      context.CancelFunc
	gate               *leaseGate
	ackMu              sync.Mutex
	renewResolveInitMu sync.Mutex
	renewResolveToken  chan struct{}
}

func (d *Delivery) Message() Message      { return d.message.clone() }
func (d *Delivery) EntryID() EntryID      { return d.entry }
func (d *Delivery) Generation() uint64    { return d.generation }
func (d *Delivery) DeliveryCount() uint32 { return d.deliveryCount }
func (d *Delivery) LeaseRevision() uint64 {
	d.stateMu.RLock()
	defer d.stateMu.RUnlock()
	return d.revision
}
func (d *Delivery) Ack(ctx context.Context) (Result, error) {
	if d == nil || d.client == nil || d.gate == nil || ctx == nil {
		return Result{Outcome: OutcomeNotSent}, ErrInvalidArgument
	}
	d.ackMu.Lock()
	defer d.ackMu.Unlock()
	request := &apiv1.ACKRequest{Target: targetProto(d.target), EntryId: entryProto(d.entry), Generation: d.generation, RawToken: append([]byte(nil), d.token...)}
	start := time.Now()
	budget := d.resolutionBudget()
	deadline := start.Add(budget)
	backoff := 25 * time.Millisecond
	dispatched := false
	unknownDispatched := false
	var safeNotLeader *Result
	var notSentErr error
	for {
		if !time.Now().Before(deadline) {
			break
		}
		opCtx, cancel := context.WithDeadline(ctx, deadline)
		response, started, err := d.client.callACK(opCtx, d.routeEndpoint(), request)
		cancel()
		dispatched = dispatched || started
		if !started && err != nil {
			notSentErr = err
			if ctx.Err() != nil || errors.Is(err, ErrClientClosed) {
				if !dispatched {
					return Result{Outcome: OutcomeNotSent, Target: d.target}, err
				}
				return d.finishUnknownSettlement()
			}
		}
		if started && err == nil && response != nil {
			result := d.deliveryResult(response.GetResult())
			if result.Code == apiv1.ResultCode_RESULT_CODE_NOT_LEADER && result.Outcome == OutcomeKnownRejected {
				safeNotLeader = &result
			} else if result.Outcome != OutcomeUnknown {
				if unknownDispatched && result.Outcome == OutcomeKnownRejected {
					return d.finishUnknownSettlement()
				}
				if result.Outcome == OutcomeKnownApplied {
					d.gate.markSettled()
					d.cancelHandler()
				}
				return result, resultError(result)
			} else {
				unknownDispatched = true
			}
		} else if started {
			unknownDispatched = true
		}
		if !time.Now().Before(deadline) || ctx.Err() != nil {
			break
		}
		// ACK 是幂等的固定 fence 操作。未知结果后先刷新只读路由，仍以
		// 原请求和原消解期限在当前有效 leader 上解析。空路由表示暂不可发送，
		// 继续在期限内做有界只读刷新，不把它误判成最终 NotSent。
		ready, waited := d.refreshRouteAndWait(ctx, deadline, backoff)
		if !waited {
			break
		}
		backoff = nextSettlementBackoff(backoff)
		if ready {
			continue
		}
	}
	if !dispatched {
		if notSentErr == nil {
			notSentErr = &OutcomeError{Outcome: OutcomeNotSent}
		}
		return Result{Outcome: OutcomeNotSent, Target: d.target}, notSentErr
	}
	if !unknownDispatched && safeNotLeader != nil {
		return *safeNotLeader, resultError(*safeNotLeader)
	}
	return d.finishUnknownSettlement()
}

func (d *Delivery) Nack(ctx context.Context, disposition Disposition, reason string) (Result, error) {
	if d == nil || d.client == nil || d.gate == nil || ctx == nil {
		return Result{Outcome: OutcomeNotSent}, ErrInvalidArgument
	}
	if len(reason) > 1024 {
		return Result{Outcome: OutcomeNotSent}, ErrInvalidArgument
	}
	nack, begun := d.gate.beginNackRequest(disposition, reason, d.resolutionBudget())
	if !begun {
		return Result{Outcome: OutcomeKnownRejected, Target: d.target}, errLeaseGateConflict
	}
	if renew, ok := d.gate.retryRenew(); ok {
		if !d.resolveRenew(ctx, renew) {
			d.gate.markOutcomeUnknown()
			d.cancelHandler()
			return Result{Outcome: OutcomeUnknown, Target: d.target}, &OutcomeError{Outcome: OutcomeUnknown}
		}
	}
	nack, ok := d.gate.nackRequestReady(d.resolutionBudget())
	if !ok {
		return Result{Outcome: OutcomeUnknown, Target: d.target}, &OutcomeError{Outcome: OutcomeUnknown}
	}
	request := &apiv1.NACKRequest{Target: targetProto(d.target), EntryId: entryProto(d.entry), Generation: d.generation, RawToken: append([]byte(nil), d.token...), ExpectedRevision: nack.revision, Disposition: apiv1.Disposition(nack.disposition), Reason: nack.reason}
	deadline := d.gate.resolutionDeadline()
	if deadline.IsZero() {
		deadline = nack.sentAt.Add(d.resolutionBudget())
	}
	backoff := 25 * time.Millisecond
	dispatched := false
	unknownDispatched := false
	var safeNotLeader *Result
	var notSentErr error
	for {
		if !time.Now().Before(deadline) {
			break
		}
		opCtx, cancel := context.WithDeadline(ctx, deadline)
		response, started, err := d.client.callNACK(opCtx, d.routeEndpoint(), request)
		cancel()
		dispatched = dispatched || started
		if !started && err != nil {
			notSentErr = err
			if ctx.Err() != nil || errors.Is(err, ErrClientClosed) {
				if !dispatched {
					return Result{Outcome: OutcomeNotSent, Target: d.target}, err
				}
				return d.finishUnknownSettlement()
			}
		}
		if started && err == nil && response != nil {
			result := d.deliveryResult(response.GetResult())
			if result.Code == apiv1.ResultCode_RESULT_CODE_NOT_LEADER && result.Outcome == OutcomeKnownRejected {
				safeNotLeader = &result
			} else if result.Outcome != OutcomeUnknown {
				if unknownDispatched && result.Outcome == OutcomeKnownRejected {
					return d.finishUnknownSettlement()
				}
				if result.Outcome == OutcomeKnownApplied {
					d.gate.markSettled()
					d.cancelHandler()
				}
				return result, resultError(result)
			} else {
				unknownDispatched = true
			}
		} else if started {
			unknownDispatched = true
		}
		if !time.Now().Before(deadline) || ctx.Err() != nil {
			break
		}
		// NACK 同样只重试冻结的 disposition/reason/fence。
		ready, waited := d.refreshRouteAndWait(ctx, deadline, backoff)
		if !waited {
			break
		}
		backoff = nextSettlementBackoff(backoff)
		if ready {
			continue
		}
	}
	if !dispatched {
		if notSentErr == nil {
			notSentErr = &OutcomeError{Outcome: OutcomeNotSent}
		}
		return Result{Outcome: OutcomeNotSent, Target: d.target}, notSentErr
	}
	if !unknownDispatched && safeNotLeader != nil {
		return *safeNotLeader, resultError(*safeNotLeader)
	}
	return d.finishUnknownSettlement()
}

func (d *Delivery) refreshRouteAndWait(ctx context.Context, deadline time.Time, backoff time.Duration) (bool, bool) {
	if ctx == nil || ctx.Err() != nil || !time.Now().Before(deadline) {
		return false, false
	}
	ready := d.refreshRoute(ctx, deadline)
	if ctx.Err() != nil || !time.Now().Before(deadline) {
		return ready, false
	}
	remaining := time.Until(deadline)
	if remaining <= 0 {
		return ready, false
	}
	if backoff > remaining {
		backoff = remaining
	}
	return ready, sleepContext(ctx, backoff)
}

func nextSettlementBackoff(backoff time.Duration) time.Duration {
	if backoff < 250*time.Millisecond {
		backoff *= 2
		if backoff > 250*time.Millisecond {
			backoff = 250 * time.Millisecond
		}
	}
	return backoff
}

func (d *Delivery) finishUnknownSettlement() (Result, error) {
	d.gate.markOutcomeUnknown()
	d.cancelHandler()
	return Result{Outcome: OutcomeUnknown, Target: d.target}, &OutcomeError{Outcome: OutcomeUnknown}
}

func (d *Delivery) cancelHandler() {
	if d.handlerCancel != nil {
		d.handlerCancel()
	}
}
func (d *Delivery) String() string   { return "client.Delivery{<redacted>}" }
func (d *Delivery) GoString() string { return d.String() }
func (d *Delivery) MarshalJSON() ([]byte, error) {
	revision := d.LeaseRevision()
	return json.Marshal(struct {
		Entry      EntryID `json:"entry"`
		Generation uint64  `json:"generation"`
		Revision   uint64  `json:"revision"`
		MessageID  string  `json:"message_id"`
	}{d.entry, d.generation, revision, d.message.ID})
}

func (d *Delivery) canStartHandler(now time.Time, renewFirstSuccess bool, renewedDeadline time.Time) bool {
	if renewFirstSuccess {
		return now.Before(renewedDeadline)
	}
	return now.Before(d.leaseDeadline)
}

func (d *Delivery) renewLateClaim(ctx context.Context) (bool, time.Time) {
	sentAt := time.Now()
	request := &apiv1.RenewRequest{Target: targetProto(d.target), EntryId: entryProto(d.entry), Generation: d.generation, RawToken: append([]byte(nil), d.token...), ExpectedRevision: d.revision}
	deadline := sentAt.Add(d.resolutionBudget())
	backoff := 25 * time.Millisecond
	for time.Now().Before(deadline) && ctx.Err() == nil {
		opCtx, cancel := context.WithDeadline(ctx, deadline)
		response, started, err := d.client.callRenew(opCtx, d.routeEndpoint(), request)
		cancel()
		if started && err == nil && response != nil {
			result := d.deliveryResult(response.GetResult())
			if result.Outcome == OutcomeKnownApplied && result.Code == apiv1.ResultCode_RESULT_CODE_APPLIED && result.LeaseRevision > d.revision && response.GetResult().GetLeaseDurationNanos() > 0 {
				d.stateMu.Lock()
				d.revision = result.LeaseRevision
				duration := time.Duration(response.GetResult().GetLeaseDurationNanos())
				renewedDeadline := sentAt.Add(duration)
				d.leaseDuration = duration
				d.leaseDeadline = renewedDeadline
				d.stateMu.Unlock()
				d.gate = newLeaseGate(result.LeaseRevision, renewedDeadline)
				return true, renewedDeadline
			}
			if result.Outcome == OutcomeKnownRejected && result.Code != apiv1.ResultCode_RESULT_CODE_NOT_LEADER {
				return false, time.Time{}
			}
		}
		_ = d.refreshRoute(ctx, deadline)
		if !sleepContext(ctx, backoff) {
			return false, time.Time{}
		}
		if backoff < 250*time.Millisecond {
			backoff *= 2
		}
	}
	return false, time.Time{}
}

func (d *Delivery) renewLoop(ctx context.Context) {
	rng := rand.New(rand.NewSource(time.Now().UnixNano()))
	for ctx.Err() == nil {
		_, deadline, phase := d.gate.current()
		if phase != leaseActive {
			return
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			d.gate.markOutcomeUnknown()
			d.cancelHandler()
			return
		}
		d.stateMu.RLock()
		leaseDuration := d.leaseDuration
		d.stateMu.RUnlock()
		third := leaseDuration / 3
		if third <= 0 {
			return
		}
		jitter := time.Duration(rng.Int63n(int64(maxDuration(third/2, time.Millisecond)))) - third/4
		wait := renewalDelay(remaining, leaseDuration, jitter)
		if !sleepContext(ctx, wait) {
			return
		}
		d.stateMu.RLock()
		leaseDuration = d.leaseDuration
		d.stateMu.RUnlock()
		request, ok := d.gate.beginRenew(leaseDuration, minDuration(leaseDuration, d.client.config.ResolveTimeout), time.Now())
		if !ok {
			return
		}
		if !d.resolveRenew(ctx, request) {
			_, _, phase := d.gate.current()
			if phase == leaseSettled {
				return
			}
			d.gate.markOutcomeUnknown()
			d.cancelHandler()
			return
		}
	}
}

// renewalDelay 接受显式 jitter，使续租调度可按固定时刻确定性验证。
func renewalDelay(remaining, leaseDuration, jitter time.Duration) time.Duration {
	wait := remaining - 2*(leaseDuration/3) + jitter
	if wait < 0 {
		wait = 0
	}
	if wait > remaining {
		wait = remaining
	}
	return wait
}

func (d *Delivery) resolveRenew(ctx context.Context, request frozenRenew) bool {
	// 一个fence只能由一个真实RPC解析worker推进。NACK等待已有worker结束后再
	// 检查同一fence结果，避免对仍在执行的Renew并发发出第二次请求。
	release, ok := d.acquireRenewResolver(ctx, request)
	if !ok {
		return false
	}
	defer release()
	if d.gate.renewConfirmed(request) {
		return true
	}
	if ctx == nil || ctx.Err() != nil {
		return false
	}
	wire := &apiv1.RenewRequest{Target: targetProto(d.target), EntryId: entryProto(d.entry), Generation: d.generation, RawToken: append([]byte(nil), d.token...), ExpectedRevision: request.revision}
	d.stateMu.RLock()
	leaseDuration := d.leaseDuration
	d.stateMu.RUnlock()
	deadline := request.sentAt.Add(minDuration(leaseDuration, d.client.config.ResolveTimeout))
	backoff := 25 * time.Millisecond
	for {
		if d.gate.renewConfirmed(request) {
			return true
		}
		if !time.Now().Before(deadline) {
			return false
		}
		opCtx, cancel := context.WithDeadline(ctx, deadline)
		response, started, err := d.client.callRenew(opCtx, d.routeEndpoint(), wire)
		cancel()
		if !started && err != nil {
			if ctx.Err() != nil || errors.Is(err, ErrClientClosed) {
				return false
			}
		}
		if started && err == nil && response != nil {
			result := d.deliveryResult(response.GetResult())
			if result.Outcome == OutcomeKnownApplied && (result.Code == apiv1.ResultCode_RESULT_CODE_APPLIED || result.Code == apiv1.ResultCode_RESULT_CODE_ALREADY_APPLIED) {
				duration := time.Duration(response.GetResult().GetLeaseDurationNanos())
				if duration <= 0 || result.LeaseRevision != request.revision+1 {
					return false
				}
				if !d.gate.completeRenew(request, uint32(result.Code), result.LeaseRevision, duration) {
					return false
				}
				d.stateMu.Lock()
				d.revision = result.LeaseRevision
				d.leaseDuration = duration
				_, d.leaseDeadline, _ = d.gate.current()
				d.stateMu.Unlock()
				return true
			}
			if result.Outcome == OutcomeKnownRejected && result.Code != apiv1.ResultCode_RESULT_CODE_NOT_LEADER {
				d.gate.completeRenew(request, uint32(result.Code), result.LeaseRevision, 0)
				return false
			}
		}
		// transport UNKNOWN、协议化 NOT_LEADER 和暂时没有 Ready endpoint 都只解析
		// 同一个 frozenRenew；路由刷新不改变 expected revision、token 或 sentAt。
		d.gate.markRenewUnknown()
		if !time.Now().Before(deadline) || ctx.Err() != nil {
			return false
		}
		ready, waited := d.refreshRouteAndWait(ctx, deadline, backoff)
		if !waited {
			return false
		}
		backoff = nextSettlementBackoff(backoff)
		if ready {
			continue
		}
		frozen, ok := d.gate.retryRenew()
		if !ok {
			return d.gate.renewConfirmed(request)
		}
		if frozen != request {
			return false
		}
	}
}

func (d *Delivery) acquireRenewResolver(ctx context.Context, request frozenRenew) (func(), bool) {
	d.renewResolveInitMu.Lock()
	if d.renewResolveToken == nil {
		d.renewResolveToken = make(chan struct{}, 1)
		d.renewResolveToken <- struct{}{}
	}
	token := d.renewResolveToken
	d.renewResolveInitMu.Unlock()
	if ctx == nil {
		ctx = context.Background()
	}
	deadline := d.gate.resolutionDeadline()
	if deadline.IsZero() {
		d.stateMu.RLock()
		leaseDuration := d.leaseDuration
		d.stateMu.RUnlock()
		deadline = request.sentAt.Add(minDuration(leaseDuration, d.client.config.ResolveTimeout))
	}
	waitCtx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	select {
	case <-waitCtx.Done():
		// 等待者取消或预算耗尽时不拿走 token，也不改变原 owner 的 gate/RPC 状态。
		return nil, false
	case <-token:
		return func() { token <- struct{}{} }, true
	}
}

func (d *Delivery) deliveryResult(result *apiv1.OperationResult) Result {
	out := resultFromOperation(d.target, result)
	if out.Outcome == OutcomeUnknown {
		return out
	}
	if out.Outcome == OutcomeKnownApplied {
		if out.Entry != d.entry || out.Generation != d.generation {
			return Result{Outcome: OutcomeUnknown, Target: d.target}
		}
		return out
	}
	// 拒绝结果可能是在准入前产生（没有 Entry），也可能报告了不同 generation 的 STALE_FENCE。
	// 若服务端提供了 Entry，仍要求它与本次投递身份一致。
	if result.GetEntryId() != nil && entryFromProto(result.GetEntryId()) != d.entry {
		return Result{Outcome: OutcomeUnknown, Target: d.target}
	}
	return out
}

func (d *Delivery) routeEndpoint() string {
	cache, err := d.client.queueCache(d.target.QueueUID)
	if err != nil {
		return ""
	}
	q, ok := cache.Load()
	if !ok {
		return ""
	}
	for _, route := range q.Partitions {
		if route.PartitionUID == d.target.PartitionUID && route.PlacementEpoch == d.target.PlacementEpoch {
			if route.Ready && route.LeaderEndpoint != "" {
				return route.LeaderEndpoint
			}
			return ""
		}
	}
	return ""
}

// refreshRoute 在原消解期限内刷新路由；只接受同一队列和 partition placement。
// 调用者必须重用已冻结的 settlement 请求，不能据此重新 Claim。
func (d *Delivery) refreshRoute(ctx context.Context, deadline time.Time) bool {
	if d == nil || d.client == nil || ctx == nil || !time.Now().Before(deadline) {
		return false
	}
	refreshCtx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	queue, err := d.client.refreshQueue(refreshCtx, QueueRef{UID: d.target.QueueUID})
	if err != nil || queue.ClusterUID != d.target.ClusterUID || queue.QueueUID != d.target.QueueUID {
		return false
	}
	for _, route := range queue.Partitions {
		if route.PartitionUID == d.target.PartitionUID && route.PlacementEpoch == d.target.PlacementEpoch {
			return route.Ready && route.LeaderEndpoint != ""
		}
	}
	return false
}

func (d *Delivery) resolutionBudget() time.Duration {
	if d.client == nil {
		return time.Second
	}
	d.stateMu.RLock()
	leaseDuration := d.leaseDuration
	d.stateMu.RUnlock()
	return minDuration(leaseDuration, d.client.config.ResolveTimeout)
}

func resultError(result Result) error {
	if result.Outcome == OutcomeKnownRejected {
		return &OutcomeError{Outcome: OutcomeKnownRejected}
	}
	if result.Outcome == OutcomeUnknown {
		return &OutcomeError{Outcome: OutcomeUnknown}
	}
	return nil
}

func entryProto(entry EntryID) *apiv1.EntryID {
	return &apiv1.EntryID{PartitionUid: entry.PartitionUID, Position: &apiv1.Position{Index: entry.Position.Index, Ordinal: entry.Position.Ordinal}}
}

func entryFromProto(entry *apiv1.EntryID) EntryID {
	if entry == nil || entry.GetPosition() == nil {
		return EntryID{}
	}
	return EntryID{PartitionUID: entry.GetPartitionUid(), Position: Position{Index: entry.GetPosition().GetIndex(), Ordinal: entry.GetPosition().GetOrdinal()}}
}

func messageFromProto(envelope *apiv1.MessageEnvelope) (Message, error) {
	if envelope == nil {
		return Message{}, ErrInvalidArgument
	}
	normalized, err := apicontract.NormalizeEnvelope(envelope, 256<<10)
	if err != nil {
		return Message{}, ErrInvalidArgument
	}
	value := normalized.Envelope()
	metadata := value.Metadata
	message := Message{ID: metadata.MessageID, RoutingKey: metadata.RoutingKey, ContentType: metadata.ContentType, CorrelationID: metadata.CorrelationID, BusinessVersion: metadata.BusinessVersion, Body: append([]byte(nil), value.Body...), ProducedAt: metadata.ProducedAt, TraceParent: metadata.TraceParent, TraceState: metadata.TraceState, Headers: make([]Header, len(metadata.Headers))}
	for i, h := range metadata.Headers {
		message.Headers[i] = Header{Key: h.Key, Value: h.Value}
	}
	return message, nil
}

func minDuration(a, b time.Duration) time.Duration {
	if a <= 0 {
		return b
	}
	if b <= 0 || a < b {
		return a
	}
	return b
}
func maxDuration(a, b time.Duration) time.Duration {
	if a > b {
		return a
	}
	return b
}
