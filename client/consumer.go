package client

import (
	"context"
	"errors"
	"math/rand"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

// Handler 处理一条 Delivery；返回 nil 表示 ACK，错误默认表示可重试 NACK。
type Handler func(context.Context, *Delivery) error

type Consumer struct {
	client     *Client
	mu         sync.Mutex
	closed     bool
	running    bool
	runCancel  context.CancelFunc
	done       chan struct{}
	changed    chan struct{}
	executions int
	active     map[*Delivery]struct{}
	handlerWG  sync.WaitGroup
}

func (c *Consumer) Run(ctx context.Context, queue QueueRef, handler Handler) error {
	if ctx == nil || handler == nil || c == nil || c.client == nil {
		return ErrInvalidArgument
	}
	c.mu.Lock()
	if c.closed || c.running {
		c.mu.Unlock()
		return ErrClientClosed
	}
	c.running = true
	c.done = make(chan struct{})
	runCtx, cancel := context.WithCancel(ctx)
	c.runCancel = cancel
	c.mu.Unlock()
	queueDescription, err := c.client.queueDescription(runCtx, queue)
	if err != nil {
		cancel()
		c.mu.Lock()
		c.running = false
		c.closed = true
		close(c.done)
		c.mu.Unlock()
		return err
	}
	var workers sync.WaitGroup
	for i := 0; i < c.client.config.ClaimSlots; i++ {
		if !c.client.acquireClaimSlot(runCtx) {
			break
		}
		workers.Add(1)
		go func(worker int) {
			defer workers.Done()
			defer c.client.releaseClaimSlot()
			c.claimWorker(runCtx, queue, worker, handler)
		}(i)
	}
	go func() {
		workers.Wait()
		c.mu.Lock()
		deliveries := make([]*Delivery, 0, len(c.active))
		for d := range c.active {
			deliveries = append(deliveries, d)
		}
		c.mu.Unlock()
		for _, d := range deliveries {
			d.cancelHandler()
		}
		c.handlerWG.Wait()
		c.mu.Lock()
		c.running = false
		c.closed = true
		close(c.done)
		c.mu.Unlock()
	}()
	_ = queueDescription
	<-c.done
	if err := ctx.Err(); err != nil {
		return err
	}
	return nil
}

func (c *Consumer) claimWorker(ctx context.Context, ref QueueRef, worker int, handler Handler) {
	rng := rand.New(rand.NewSource(time.Now().UnixNano() + int64(worker+1)))
	for ctx.Err() == nil {
		if !c.acquireExecutionContext(ctx) {
			return
		}
		q, err := c.client.queueDescription(ctx, ref)
		if err != nil {
			c.releaseExecution()
			if !sleepContext(ctx, 100*time.Millisecond) {
				return
			}
			continue
		}
		ready := make([]PartitionRoute, 0, len(q.Partitions))
		for _, p := range q.Partitions {
			if p.Ready {
				ready = append(ready, p)
			}
		}
		if len(ready) == 0 {
			c.releaseExecution()
			_, _ = c.client.refreshQueue(ctx, ref)
			if !sleepContext(ctx, 250*time.Millisecond) {
				return
			}
			continue
		}
		start := rng.Intn(len(ready))
		handedOff := false
		refreshForNextClaim := false
		for offset := 0; offset < len(ready) && ctx.Err() == nil; offset++ {
			route := ready[(start+offset)%len(ready)]
			delivery, empty, err := c.claimOne(ctx, q, route)
			if err != nil {
				if errors.Is(err, ErrNotLeader) || isClaimOutcomeUnknown(err) {
					refreshForNextClaim = true
					break
				}
				continue
			}
			if empty {
				continue
			}
			if !delivery.canStartHandler(time.Now(), false, time.Time{}) {
				confirmed, deadline := delivery.renewLateClaim(ctx)
				if !confirmed || !delivery.canStartHandler(time.Now(), true, deadline) {
					break
				}
			}
			c.startHandler(ctx, delivery, handler)
			handedOff = true
			break
		}
		if refreshForNextClaim {
			c.releaseExecution()
			// 这里只更新下一次独立 Claim 的路由；本次 UNKNOWN Claim 不重放，
			// 其可能留下的 lease 由 Broker 按原期限到期处理。
			_, _ = c.client.refreshQueue(ctx, ref)
			if !sleepContext(ctx, 50*time.Millisecond) {
				return
			}
			continue
		}
		if !handedOff {
			c.releaseExecution()
			_ = sleepContext(ctx, 50*time.Millisecond)
		}
	}
}

func isClaimOutcomeUnknown(err error) bool {
	var outcomeErr *OutcomeError
	return errors.As(err, &outcomeErr) && outcomeErr.Outcome == OutcomeUnknown
}

func (c *Consumer) claimOne(ctx context.Context, q QueueDescription, route PartitionRoute) (*Delivery, bool, error) {
	target := QueueTarget{ClusterUID: q.ClusterUID, QueueUID: q.QueueUID, PartitionUID: route.PartitionUID, PlacementEpoch: route.PlacementEpoch}
	wait := c.client.config.RPCTimeout / 2
	if wait > 30*time.Second {
		wait = 30 * time.Second
	}
	waitMs := uint32(wait / time.Millisecond)
	if waitMs > 30000 {
		waitMs = 30000
	}
	request := &apiv1.ClaimRequest{Target: targetProto(target), MaxMessages: 1, WaitTimeoutMs: waitMs, MaxResponseBytes: 4 << 20}
	sentAt := time.Now()
	response, started, err := c.client.callClaim(ctx, route.LeaderEndpoint, request)
	if err != nil || !started || response == nil {
		if !started {
			return nil, false, &OutcomeError{Outcome: OutcomeNotSent}
		}
		return nil, false, &OutcomeError{Outcome: OutcomeUnknown}
	}
	if response.GetResult() == nil || !sameTarget(targetFromProto(response.GetResult().GetTarget()), target) {
		return nil, false, &OutcomeError{Outcome: OutcomeUnknown}
	}
	if response.GetResult().GetCode() == apiv1.ResultCode_RESULT_CODE_NOT_LEADER {
		return nil, false, ErrNotLeader
	}
	if response.GetResult().GetCode() == apiv1.ResultCode_RESULT_CODE_OUTCOME_UNKNOWN || response.GetResult().GetCode() == apiv1.ResultCode_RESULT_CODE_UNSPECIFIED {
		return nil, false, &OutcomeError{Outcome: OutcomeUnknown}
	}
	if response.GetResult().GetCode() == apiv1.ResultCode_RESULT_CODE_EMPTY && len(response.GetDeliveries()) == 0 {
		return nil, true, nil
	}
	if len(response.GetDeliveries()) == 0 {
		return nil, false, &OutcomeError{Outcome: OutcomeUnknown}
	}
	if len(response.GetDeliveries()) != 1 {
		return nil, false, &OutcomeError{Outcome: OutcomeUnknown}
	}
	wire := response.GetDeliveries()[0]
	if wire == nil || len(wire.GetRawToken()) != 32 || wire.GetLeaseRevision() == 0 || wire.GetLeaseDurationNanos() == 0 || wire.GetEntryId() == nil || wire.GetEntryId().GetPosition() == nil || wire.GetEntryId().GetPartitionUid() != route.PartitionUID {
		return nil, false, &OutcomeError{Outcome: OutcomeUnknown}
	}
	message, err := messageFromProto(wire.GetEnvelope())
	if err != nil {
		return nil, false, &OutcomeError{Outcome: OutcomeUnknown}
	}
	leaseDuration := time.Duration(wire.GetLeaseDurationNanos())
	deadline := sentAt.Add(leaseDuration)
	d := &Delivery{client: c.client, consumer: c, target: target, entry: entryFromProto(wire.GetEntryId()), generation: wire.GetGeneration(), deliveryCount: wire.GetDeliveryCount(), revision: wire.GetLeaseRevision(), leaseDuration: leaseDuration, leaseDeadline: deadline, message: message, token: append([]byte(nil), wire.GetRawToken()...), gate: newLeaseGate(wire.GetLeaseRevision(), deadline)}
	return d, false, nil
}

func (c *Consumer) startHandler(parent context.Context, d *Delivery, handler Handler) {
	ctx, cancel := context.WithCancel(parent)
	d.handlerCancel = cancel
	c.mu.Lock()
	c.active[d] = struct{}{}
	c.mu.Unlock()
	c.handlerWG.Add(1)
	go func() {
		defer c.handlerWG.Done()
		defer cancel()
		defer c.releaseDelivery(d)
		c.processDelivery(ctx, d, handler)
	}()
}

func (c *Consumer) processDelivery(ctx context.Context, d *Delivery, handler Handler) {
	links := []trace.Link{}
	if d.message.TraceParent != "" {
		carrier := propagation.MapCarrier{"traceparent": d.message.TraceParent}
		if d.message.TraceState != "" {
			carrier.Set("tracestate", d.message.TraceState)
		}
		remoteCtx := propagation.TraceContext{}.Extract(context.Background(), carrier)
		if sc := trace.SpanContextFromContext(remoteCtx); sc.IsValid() {
			links = append(links, trace.Link{SpanContext: sc})
		}
	}
	spanCtx, span := c.client.config.Tracer.Start(ctx, "claim/process", trace.WithLinks(links...))
	defer span.End()
	renewCtx, renewCancel := context.WithCancel(ctx)
	renewDone := make(chan struct{})
	go func() { defer close(renewDone); d.renewLoop(renewCtx) }()
	err := handler(spanCtx, d)
	if ctx.Err() != nil {
		d.gate.markOutcomeUnknown()
		renewCancel()
		<-renewDone
		return
	}
	if !d.gate.handlerSettlementAllowed() {
		renewCancel()
		<-renewDone
		return
	}
	if err == nil {
		_, _ = d.Ack(context.Background())
	} else {
		disposition := DispositionRetryable
		var permanent *PermanentError
		if errors.As(err, &permanent) {
			disposition = DispositionPermanent
		}
		reason := truncateUTF8(err.Error(), 1024)
		_, _ = d.Nack(context.Background(), disposition, reason)
	}
	renewCancel()
	<-renewDone
}

// PermanentError 将 Handler 结论标记为永久失败。
type PermanentError struct{ Cause error }

func (e *PermanentError) Error() string {
	if e == nil || e.Cause == nil {
		return "permanent handler failure"
	}
	return e.Cause.Error()
}
func Permanent(err error) error {
	if err == nil {
		return nil
	}
	return &PermanentError{Cause: err}
}

func (c *Consumer) releaseDelivery(d *Delivery) {
	c.mu.Lock()
	delete(c.active, d)
	c.mu.Unlock()
	c.releaseExecution()
}

func (c *Consumer) Close(ctx context.Context) error {
	if ctx == nil {
		return ErrInvalidArgument
	}
	c.stop()
	for {
		c.mu.Lock()
		idle := c.executions == 0
		changed := c.changed
		done := c.done
		running := c.running
		c.mu.Unlock()
		if idle && !running {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return nil
		}
		if done != nil && running {
			select {
			case <-done:
				continue
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		if changed == nil {
			changed = make(chan struct{})
			c.mu.Lock()
			if c.changed == nil {
				c.changed = changed
			} else {
				changed = c.changed
			}
			c.mu.Unlock()
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (c *Consumer) stop() {
	c.mu.Lock()
	c.closed = true
	if c.runCancel != nil {
		c.runCancel()
	}
	for d := range c.active {
		d.cancelHandler()
	}
	c.mu.Unlock()
}

func (c *Consumer) acquireExecution() bool {
	if c.client.executionSlots != nil {
		select {
		case c.client.executionSlots <- struct{}{}:
		default:
			return false
		}
	}
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		if c.client.executionSlots != nil {
			<-c.client.executionSlots
		}
		return false
	}
	if c.executions >= c.client.config.ExecutionSlots {
		c.mu.Unlock()
		if c.client.executionSlots != nil {
			<-c.client.executionSlots
		}
		return false
	}
	c.executions++
	c.signalChangedLocked()
	c.mu.Unlock()
	return true
}

func (c *Consumer) releaseExecution() {
	c.mu.Lock()
	released := c.executions > 0
	if released {
		c.executions--
	}
	c.signalChangedLocked()
	c.mu.Unlock()
	if released && c.client.executionSlots != nil {
		<-c.client.executionSlots
	}
}

func (c *Consumer) acquireExecutionContext(ctx context.Context) bool {
	for {
		if c.acquireExecution() {
			return true
		}
		timer := time.NewTimer(time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return false
		case <-timer.C:
		}
	}
}

func (c *Consumer) signalChangedLocked() {
	if c.changed != nil {
		close(c.changed)
	}
	c.changed = make(chan struct{})
}

func sleepContext(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func truncateUTF8(value string, limit int) string {
	if !utf8.ValidString(value) {
		value = strings.ToValidUTF8(value, "�")
	}
	if len(value) <= limit {
		return value
	}
	value = value[:limit]
	for !utf8.ValidString(value) {
		value = value[:len(value)-1]
	}
	return value
}
