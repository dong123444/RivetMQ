package client

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"google.golang.org/protobuf/proto"
)

func TestCanceledHandlerKeepsExecutionSlotUntilActualExit(t *testing.T) {
	c := &Consumer{client: &Client{config: testConfig()}, active: map[*Delivery]struct{}{}}
	if !c.acquireExecution() {
		t.Fatal("expected initial execution slot")
	}
	ctx, cancel := context.WithCancel(context.Background())
	d := &Delivery{handlerCancel: cancel}
	c.active[d] = struct{}{}
	_ = ctx
	d.cancelHandler()
	if c.executions != 1 {
		t.Fatalf("handler cancellation released execution slot before actual return: %d", c.executions)
	}
	c.releaseExecution()
	if c.executions != 0 {
		t.Fatal("slot did not release after handler exit")
	}
}

func TestConsumerCloseDeadlineRetainsLiveHandlerPermit(t *testing.T) {
	c := &Consumer{client: &Client{config: testConfig()}, active: map[*Delivery]struct{}{}}
	c.acquireExecution()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := c.Close(ctx); err == nil {
		t.Fatal("Close must surface deadline while handler remains active")
	}
	if c.executions != 1 {
		t.Fatal("Close released permit while handler is still running")
	}
}

func TestConsumerCloseReleasesClientHandle(t *testing.T) {
	c, err := New(testConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close(context.Background())
	for i := 1; i <= maxConsumerHandles+1; i++ {
		consumer := c.Consumer()
		if consumer.closed {
			t.Fatalf("第%d个consumer被错误限流", i)
		}
		if err := consumer.Close(context.Background()); err != nil {
			t.Fatalf("第%d次Close失败: %v", i, err)
		}
	}
	if err := c.Consumer().Run(context.Background(), QueueRef{}, func(context.Context, *Delivery) error { return nil }); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("队列发现应因缺少标识失败，实际为 %v", err)
	}
	if len(c.consumers) != 0 {
		t.Fatalf("关闭或发现失败后仍保留消费者句柄 %d 个", len(c.consumers))
	}
}

func TestConsumerCloseWaitsForLiveHandlerUntilDeadline(t *testing.T) {
	c := &Consumer{client: &Client{config: testConfig()}, active: map[*Delivery]struct{}{}}
	c.acquireExecution()
	ctx, cancel := context.WithTimeout(context.Background(), time.Millisecond)
	defer cancel()
	if err := c.Close(ctx); err == nil {
		t.Fatal("Close returned before the active handler exited or deadline expired")
	}
	if c.executions != 1 {
		t.Fatal("timed out Close must retain live handler permit")
	}
}

// 该测试穿过 Run、真实 Delivery 租约协调器和 RPC seam，验证未知 Renew 的原 fence 被重试，
// 并且 NACK 等待其确认后才使用新 revision。
func TestConsumerRunUnknownRenewDrainsBeforeNack(t *testing.T) {
	cfg := testConfig()
	cfg.ClaimSlots = 1
	cfg.ExecutionSlots = 1
	cfg.RPCTimeout = 500 * time.Millisecond
	cfg.ResolveTimeout = 400 * time.Millisecond
	c := &Client{config: cfg, cache: NewRouteCache(), routes: make(map[string]*RouteCache), inflight: make(chan struct{}, cfg.MaxInflight), claimSlots: make(chan struct{}, cfg.ClaimSlots), executionSlots: make(chan struct{}, cfg.ExecutionSlots), consumers: make(map[*Consumer]struct{}), activeDone: make(chan struct{})}
	q := QueueDescription{ClusterUID: "cluster-a", QueueUID: "queue-a", Name: "q", DefinitionRevision: 1, Partitions: []PartitionRoute{{Index: 0, PartitionUID: "partition-a", OwnerGroupUID: "group-a", PlacementEpoch: 1, Ready: true, LeaderEndpoint: "127.0.0.1:2", LeaderNodeUID: "node-a", LeaderTerm: 1}}}
	if _, err := c.cache.StoreIfNewer(q); err != nil {
		t.Fatal(err)
	}
	rpc := &runtimeRPC{target: QueueTarget{ClusterUID: q.ClusterUID, QueueUID: q.QueueUID, PartitionUID: q.Partitions[0].PartitionUID, PlacementEpoch: q.Partitions[0].PlacementEpoch}, releaseFirstRenew: make(chan struct{}), renewStarted: make(chan struct{}), nackSeen: make(chan *apiv1.NACKRequest, 1)}
	c.rpc = rpc
	consumer := c.Consumer()
	runCtx, cancelRun := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() {
		runDone <- consumer.Run(runCtx, QueueRef{UID: q.QueueUID}, func(ctx context.Context, d *Delivery) error {
			select {
			case <-rpc.renewStarted:
			case <-ctx.Done():
				return ctx.Err()
			}
			// 让第一次Renew先以UNKNOWN结束；NACK随后等待同fence的串行消解。
			rpc.releaseFirstRenewNow()
			result, err := d.Nack(ctx, DispositionRetryable, "retry after uncertain renew")
			if err != nil || result.Outcome != OutcomeKnownApplied {
				return errors.New("nack did not resolve")
			}
			return nil
		})
	}()
	var nack *apiv1.NACKRequest
	select {
	case nack = <-rpc.nackSeen:
	case <-time.After(4 * time.Second):
		t.Fatal("consumer did not reach NACK after resolving Renew")
	}
	cancelRun()
	select {
	case err := <-runDone:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Run should report caller cancellation, got: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not close after cancellation")
	}
	rpc.mu.Lock()
	defer rpc.mu.Unlock()
	if len(rpc.renewRequests) < 2 {
		t.Fatalf("want original and same-fence Renew retry, got %d", len(rpc.renewRequests))
	}
	first, retry := rpc.renewRequests[0], rpc.renewRequests[1]
	if first.ExpectedRevision != retry.ExpectedRevision || first.Generation != retry.Generation || string(first.RawToken) != string(retry.RawToken) {
		t.Fatalf("Renew retry changed fence: first=%+v retry=%+v", first, retry)
	}
	if nack.ExpectedRevision != first.ExpectedRevision+1 || nack.Generation != first.Generation || string(nack.RawToken) != string(first.RawToken) || nack.Disposition != apiv1.Disposition_DISPOSITION_RETRYABLE || nack.Reason != "retry after uncertain renew" {
		t.Fatalf("NACK did not use drained Renew fence and handler reason: %+v", nack)
	}
}

func TestNackWaitContextCancellationDoesNotReleaseInflightRenew(t *testing.T) {
	cfg := testConfig()
	cfg.ResolveTimeout = 400 * time.Millisecond
	c := &Client{config: cfg, cache: NewRouteCache(), routes: make(map[string]*RouteCache), inflight: make(chan struct{}, cfg.MaxInflight), claimSlots: make(chan struct{}, cfg.ClaimSlots), executionSlots: make(chan struct{}, cfg.ExecutionSlots), consumers: make(map[*Consumer]struct{}), activeDone: make(chan struct{})}
	q := QueueDescription{ClusterUID: "cluster-a", QueueUID: "queue-a", Name: "q", DefinitionRevision: 1, Partitions: []PartitionRoute{{Index: 0, PartitionUID: "partition-a", OwnerGroupUID: "group-a", PlacementEpoch: 1, Ready: true, LeaderEndpoint: "127.0.0.1:2", LeaderNodeUID: "node-a", LeaderTerm: 1}}}
	if _, err := c.cache.StoreIfNewer(q); err != nil {
		t.Fatal(err)
	}
	rpc := &runtimeRPC{target: QueueTarget{ClusterUID: q.ClusterUID, QueueUID: q.QueueUID, PartitionUID: q.Partitions[0].PartitionUID, PlacementEpoch: q.Partitions[0].PlacementEpoch}, releaseFirstRenew: make(chan struct{}), renewStarted: make(chan struct{}), nackSeen: make(chan *apiv1.NACKRequest, 1)}
	c.rpc = rpc
	delivery := &Delivery{client: c, target: rpc.target, entry: EntryID{PartitionUID: rpc.target.PartitionUID, Position: Position{Index: 7, Ordinal: 1}}, generation: 3, revision: 1, leaseDuration: time.Second, leaseDeadline: time.Now().Add(time.Second), token: []byte("0123456789abcdef0123456789abcdef"), gate: newLeaseGate(1, time.Now().Add(time.Second))}
	frozen, ok := delivery.gate.beginRenew(time.Second, cfg.ResolveTimeout, time.Now())
	if !ok {
		t.Fatal("首个Renew未进入gate")
	}
	renewCtx, cancelRenew := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancelRenew()
	renewDone := make(chan bool, 1)
	go func() { renewDone <- delivery.resolveRenew(renewCtx, frozen) }()
	select {
	case <-rpc.renewStarted:
	case <-renewCtx.Done():
		t.Fatalf("真实Renew未进入RPC: %v", renewCtx.Err())
	}
	nackCtx, cancelNack := context.WithTimeout(context.Background(), 25*time.Millisecond)
	result, err := delivery.Nack(nackCtx, DispositionRetryable, "cancel waiting for renew")
	cancelNack()
	if err == nil || result.Outcome != OutcomeUnknown {
		t.Fatalf("取消中的NACK等待应返回UNKNOWN且保留旧Renew: result=%+v err=%v", result, err)
	}
	select {
	case <-renewDone:
		t.Fatal("NACK上下文取消提前结束了仍阻塞的真实Renew")
	case <-time.After(25 * time.Millisecond):
	}
	rpc.mu.Lock()
	requestCount := len(rpc.renewRequests)
	rpc.mu.Unlock()
	if requestCount != 1 {
		t.Fatalf("旧Renew尚未结束时不应并发发送新Renew，实际%d条", requestCount)
	}
	rpc.releaseFirstRenewNow()
	select {
	case success := <-renewDone:
		if !success {
			t.Fatal("释放旧RPC后，原resolver未在同fence消解Renew")
		}
	case <-renewCtx.Done():
		t.Fatalf("原Renew resolver未退出: %v", renewCtx.Err())
	}
}

func TestConsumerRunACKMayCompleteWhileRenewIsInFlight(t *testing.T) {
	cfg := testConfig()
	cfg.ClaimSlots = 1
	cfg.ExecutionSlots = 1
	cfg.RPCTimeout = 500 * time.Millisecond
	cfg.ResolveTimeout = 400 * time.Millisecond
	c := &Client{config: cfg, cache: NewRouteCache(), routes: make(map[string]*RouteCache), inflight: make(chan struct{}, cfg.MaxInflight), claimSlots: make(chan struct{}, cfg.ClaimSlots), executionSlots: make(chan struct{}, cfg.ExecutionSlots), consumers: make(map[*Consumer]struct{}), activeDone: make(chan struct{})}
	q := QueueDescription{ClusterUID: "cluster-a", QueueUID: "queue-a", Name: "q", DefinitionRevision: 1, Partitions: []PartitionRoute{{Index: 0, PartitionUID: "partition-a", OwnerGroupUID: "group-a", PlacementEpoch: 1, Ready: true, LeaderEndpoint: "127.0.0.1:2", LeaderNodeUID: "node-a", LeaderTerm: 1}}}
	if _, err := c.cache.StoreIfNewer(q); err != nil {
		t.Fatal(err)
	}
	rpc := &runtimeRPC{target: QueueTarget{ClusterUID: q.ClusterUID, QueueUID: q.QueueUID, PartitionUID: q.Partitions[0].PartitionUID, PlacementEpoch: q.Partitions[0].PlacementEpoch}, releaseFirstRenew: make(chan struct{}), renewStarted: make(chan struct{}), ackSeen: make(chan *apiv1.ACKRequest, 1)}
	c.rpc = rpc
	consumer := c.Consumer()
	runCtx, cancelRun := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() {
		runDone <- consumer.Run(runCtx, QueueRef{UID: q.QueueUID}, func(ctx context.Context, d *Delivery) error {
			select {
			case <-rpc.renewStarted:
			case <-ctx.Done():
				return ctx.Err()
			}
			result, err := d.Ack(ctx)
			if err != nil || result.Outcome != OutcomeKnownApplied {
				return errors.New("ACK did not apply")
			}
			return nil
		})
	}()
	var ack *apiv1.ACKRequest
	select {
	case ack = <-rpc.ackSeen:
	case <-time.After(4 * time.Second):
		t.Fatal("ACK did not proceed while Renew was unresolved")
	}
	rpc.releaseFirstRenewNow()
	cancelRun()
	select {
	case err := <-runDone:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Run should report caller cancellation, got: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not close after ACK")
	}
	rpc.mu.Lock()
	defer rpc.mu.Unlock()
	if len(rpc.renewRequests) == 0 {
		t.Fatal("expected an in-flight Renew")
	}
	renew := rpc.renewRequests[0]
	if ack.Generation != renew.Generation || string(ack.RawToken) != string(renew.RawToken) || ack.GetEntryId().GetPartitionUid() != renew.GetEntryId().GetPartitionUid() {
		t.Fatalf("ACK did not share the active lease fence: ack=%+v renew=%+v", ack, renew)
	}
}

func TestConsumerRunCloseRetainsPermitForHandlerIgnoringCancellation(t *testing.T) {
	cfg := testConfig()
	cfg.ClaimSlots = 1
	cfg.ExecutionSlots = 1
	cfg.RPCTimeout = 500 * time.Millisecond
	c := &Client{config: cfg, cache: NewRouteCache(), routes: make(map[string]*RouteCache), inflight: make(chan struct{}, cfg.MaxInflight), claimSlots: make(chan struct{}, cfg.ClaimSlots), executionSlots: make(chan struct{}, cfg.ExecutionSlots), consumers: make(map[*Consumer]struct{}), activeDone: make(chan struct{})}
	q := QueueDescription{ClusterUID: "cluster-a", QueueUID: "queue-a", Name: "q", DefinitionRevision: 1, Partitions: []PartitionRoute{{Index: 0, PartitionUID: "partition-a", OwnerGroupUID: "group-a", PlacementEpoch: 1, Ready: true, LeaderEndpoint: "127.0.0.1:2", LeaderNodeUID: "node-a", LeaderTerm: 1}}}
	if _, err := c.cache.StoreIfNewer(q); err != nil {
		t.Fatal(err)
	}
	rpc := &runtimeRPC{target: QueueTarget{ClusterUID: q.ClusterUID, QueueUID: q.QueueUID, PartitionUID: q.Partitions[0].PartitionUID, PlacementEpoch: q.Partitions[0].PlacementEpoch}, releaseFirstRenew: make(chan struct{}), renewStarted: make(chan struct{}), handlerStarted: make(chan struct{}), releaseHandler: make(chan struct{})}
	c.rpc = rpc
	consumer := c.Consumer()
	runDone := make(chan error, 1)
	go func() {
		runDone <- consumer.Run(context.Background(), QueueRef{UID: q.QueueUID}, func(context.Context, *Delivery) error { close(rpc.handlerStarted); <-rpc.releaseHandler; return nil })
	}()
	select {
	case <-rpc.handlerStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("handler did not start")
	}
	closeCtx, cancel := context.WithTimeout(context.Background(), 25*time.Millisecond)
	defer cancel()
	if err := consumer.Close(closeCtx); err == nil {
		t.Fatal("Close returned while an uncancellable handler was still running")
	}
	consumer.mu.Lock()
	executions := consumer.executions
	consumer.mu.Unlock()
	if executions != 1 {
		t.Fatalf("Close released real execution permit before handler exit: %d", executions)
	}
	c.mu.Lock()
	_, tracked := c.consumers[consumer]
	c.mu.Unlock()
	if !tracked {
		t.Error("处理函数退出前，超时的 Close 提前释放了消费者名额")
	}
	close(rpc.releaseHandler)
	select {
	case err := <-runDone:
		if err != nil {
			t.Fatalf("Run returned error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run failed to join the handler after its actual exit")
	}
	finalCtx, finalCancel := context.WithTimeout(context.Background(), time.Second)
	defer finalCancel()
	if err := consumer.Close(finalCtx); err != nil {
		t.Fatalf("Close did not finish after handler exit: %v", err)
	}
}

type runtimeRPC struct {
	mu                sync.Mutex
	releaseFirstOnce  sync.Once
	target            QueueTarget
	claimed           bool
	renewRequests     []*apiv1.RenewRequest
	releaseFirstRenew chan struct{}
	renewStarted      chan struct{}
	nackSeen          chan *apiv1.NACKRequest
	ackSeen           chan *apiv1.ACKRequest
	handlerStarted    chan struct{}
	releaseHandler    chan struct{}
}

func (r *runtimeRPC) releaseFirstRenewNow() {
	r.releaseFirstOnce.Do(func() { close(r.releaseFirstRenew) })
}

func (r *runtimeRPC) DescribeCluster(context.Context, *apiv1.DescribeClusterRequest) (*apiv1.DescribeClusterResponse, error) {
	return nil, errors.New("unused")
}
func (r *runtimeRPC) DescribeQueue(context.Context, *apiv1.DescribeQueueRequest) (*apiv1.DescribeQueueResponse, error) {
	return nil, errors.New("unexpected discovery")
}
func (r *runtimeRPC) PublishBatch(context.Context, *apiv1.PublishBatchRequest) (*apiv1.PublishBatchResponse, error) {
	return nil, errors.New("unused")
}
func (r *runtimeRPC) Claim(_ context.Context, request *apiv1.ClaimRequest) (*apiv1.ClaimResponse, error) {
	r.mu.Lock()
	if r.claimed {
		r.mu.Unlock()
		return &apiv1.ClaimResponse{Result: runtimeOperation(r.target, apiv1.ResultCode_RESULT_CODE_EMPTY, nil, 0, 0, 0)}, nil
	}
	r.claimed = true
	r.mu.Unlock()
	entry := &apiv1.EntryID{PartitionUid: r.target.PartitionUID, Position: &apiv1.Position{Index: 7, Ordinal: 1}}
	delivery := &apiv1.Delivery{EntryId: entry, Envelope: &apiv1.MessageEnvelope{MessageId: "message-a", Body: []byte("payload")}, Generation: 3, DeliveryCount: 1, RawToken: []byte("0123456789abcdef0123456789abcdef"), LeaseRevision: 1, LeaseDurationNanos: uint64(3 * time.Second)}
	return &apiv1.ClaimResponse{Result: runtimeOperation(r.target, apiv1.ResultCode_RESULT_CODE_APPLIED, entry, 3, 1, uint64(3*time.Second)), Deliveries: []*apiv1.Delivery{delivery}}, nil
}
func (r *runtimeRPC) Renew(_ context.Context, request *apiv1.RenewRequest) (*apiv1.RenewResponse, error) {
	r.mu.Lock()
	r.renewRequests = append(r.renewRequests, protoCloneRenew(request))
	attempt := len(r.renewRequests)
	r.mu.Unlock()
	if attempt == 1 {
		close(r.renewStarted)
		<-r.releaseFirstRenew
		return nil, errors.New("transport response lost")
	}
	entry := &apiv1.EntryID{PartitionUid: r.target.PartitionUID, Position: &apiv1.Position{Index: 7, Ordinal: 1}}
	return &apiv1.RenewResponse{Result: runtimeOperation(r.target, apiv1.ResultCode_RESULT_CODE_ALREADY_APPLIED, entry, 3, 2, uint64(3*time.Second))}, nil
}
func (r *runtimeRPC) ACK(_ context.Context, request *apiv1.ACKRequest) (*apiv1.ACKResponse, error) {
	if r.ackSeen == nil {
		return nil, errors.New("unexpected ACK")
	}
	r.ackSeen <- proto.Clone(request).(*apiv1.ACKRequest)
	entry := request.GetEntryId()
	return &apiv1.ACKResponse{Result: runtimeOperation(r.target, apiv1.ResultCode_RESULT_CODE_APPLIED, entry, request.GetGeneration(), 1, 0)}, nil
}
func (r *runtimeRPC) NACK(_ context.Context, request *apiv1.NACKRequest) (*apiv1.NACKResponse, error) {
	r.nackSeen <- proto.Clone(request).(*apiv1.NACKRequest)
	entry := request.GetEntryId()
	return &apiv1.NACKResponse{Result: runtimeOperation(r.target, apiv1.ResultCode_RESULT_CODE_APPLIED, entry, request.GetGeneration(), request.GetExpectedRevision(), 0)}, nil
}
func (r *runtimeRPC) GetDeliveryStatus(context.Context, *apiv1.GetDeliveryStatusRequest) (*apiv1.GetDeliveryStatusResponse, error) {
	return nil, errors.New("unused")
}

func runtimeOperation(target QueueTarget, code apiv1.ResultCode, entry *apiv1.EntryID, generation, revision, duration uint64) *apiv1.OperationResult {
	var position *apiv1.Position
	if entry != nil && entry.GetPosition() != nil {
		position = proto.Clone(entry.GetPosition()).(*apiv1.Position)
	}
	var copiedEntry *apiv1.EntryID
	if entry != nil {
		copiedEntry = proto.Clone(entry).(*apiv1.EntryID)
	}
	return &apiv1.OperationResult{Code: code, Target: targetProto(target), EntryId: copiedEntry, Generation: generation, LeaseRevision: revision, LeaseDurationNanos: duration, AppliedPosition: position}
}

func protoCloneRenew(request *apiv1.RenewRequest) *apiv1.RenewRequest {
	if request == nil {
		return nil
	}
	return proto.Clone(request).(*apiv1.RenewRequest)
}
