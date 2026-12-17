package client

import (
	"context"
	"slices"
	"testing"
	"time"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"github.com/dong123444/RivetMQ/internal/apicontract"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// 新定义的未就绪事实不能被较旧 Leader hint 的就绪状态覆盖。
func TestReviewNewDefinitionKeepsNotReadyWhenOlderLeaderHintIsRetained(t *testing.T) {
	cache := NewRouteCache()
	old := QueueDescription{ClusterUID: "c", QueueUID: "q", DefinitionRevision: 7, Partitions: []PartitionRoute{{
		Index: 0, PartitionUID: "p", OwnerGroupUID: "o", PlacementEpoch: 1,
		Ready: true, LeaderEndpoint: "https://127.0.0.1:9001", LeaderNodeUID: "n1", LeaderTerm: 10,
	}}}
	if _, err := cache.StoreIfNewer(old); err != nil {
		t.Fatal(err)
	}
	next := cloneQueueDescription(old)
	next.DefinitionRevision++
	next.Partitions[0].Ready = false
	next.Partitions[0].LeaderTerm = 9
	if _, err := cache.StoreIfNewer(next); err != nil {
		t.Fatal(err)
	}
	got, _ := cache.Load()
	if got.DefinitionRevision != 8 || got.Partitions[0].Ready {
		t.Fatalf("新定义的未就绪状态被旧hint覆盖：revision=%d ready=%v", got.DefinitionRevision, got.Partitions[0].Ready)
	}
	if got.Partitions[0].LeaderTerm != 10 {
		t.Fatalf("保留较新Leader候选的term失败：%d", got.Partitions[0].LeaderTerm)
	}
}

type reviewZeroGenerationRPC struct{ recordingRPC }

func (*reviewZeroGenerationRPC) Claim(_ context.Context, request *apiv1.ClaimRequest) (*apiv1.ClaimResponse, error) {
	entry := &apiv1.EntryID{PartitionUid: "p", Position: &apiv1.Position{Index: 3}}
	return &apiv1.ClaimResponse{Result: &apiv1.OperationResult{Code: apiv1.ResultCode_RESULT_CODE_APPLIED, Target: request.GetTarget(), AppliedPosition: &apiv1.Position{Index: 4}}, Deliveries: []*apiv1.Delivery{{EntryId: entry, Envelope: &apiv1.MessageEnvelope{MessageId: "initial-generation"}, Generation: 0, DeliveryCount: 1, RawToken: make([]byte, 32), LeaseRevision: 1, LeaseDurationNanos: uint64(time.Second)}}}, nil
}

func TestReviewClaimAcceptsInitialGenerationZero(t *testing.T) {
	cfg := testConfig()
	cfg.ClusterUID = "c"
	c, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close(context.Background())
	c.rpc = &reviewZeroGenerationRPC{}
	q := routeSnapshot(1, 1)
	if _, err := c.cache.StoreIfNewer(q); err != nil {
		t.Fatal(err)
	}
	delivery, empty, err := c.Consumer().claimOne(context.Background(), q, q.Partitions[0], 1)
	if err != nil || empty || delivery == nil || delivery.Generation() != 0 {
		t.Fatalf("真实消息初始generation=0应可领取：delivery=%v empty=%v err=%v", delivery, empty, err)
	}
}

func TestReviewClaimRejectsContradictoryAppliedAndEmptyResponses(t *testing.T) {
	target := QueueTarget{ClusterUID: "c", QueueUID: "q", PartitionUID: "p", PlacementEpoch: 1}
	entry := &apiv1.EntryID{PartitionUid: "p", Position: &apiv1.Position{Index: 3}}
	delivery := &apiv1.Delivery{EntryId: entry, Envelope: &apiv1.MessageEnvelope{MessageId: "x"}, Generation: 0, DeliveryCount: 1, RawToken: make([]byte, 32), LeaseRevision: 1, LeaseDurationNanos: uint64(5 * time.Second)}
	for _, tc := range []struct {
		name       string
		code       apiv1.ResultCode
		applied    *apiv1.Position
		deliveries []*apiv1.Delivery
	}{
		{"empty with message", apiv1.ResultCode_RESULT_CODE_EMPTY, nil, []*apiv1.Delivery{delivery}},
		{"non-applied with message", apiv1.ResultCode_RESULT_CODE_PERMISSION_DENIED, nil, []*apiv1.Delivery{delivery}},
		{"applied missing position", apiv1.ResultCode_RESULT_CODE_APPLIED, nil, []*apiv1.Delivery{delivery}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, err := New(testConfig())
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close(context.Background())
			q := routeSnapshot(1, 1)
			c.rpc = &reviewClaimResponseRPC{response: &apiv1.ClaimResponse{Result: &apiv1.OperationResult{Code: tc.code, Target: targetProto(target), AppliedPosition: tc.applied}, Deliveries: tc.deliveries}}
			got, empty, err := c.Consumer().claimOne(context.Background(), q, q.Partitions[0], 1)
			if err == nil || !isClaimOutcomeUnknown(err) || got != nil || empty {
				t.Fatalf("矛盾响应必须 UNKNOWN: delivery=%v empty=%v err=%v", got, empty, err)
			}
		})
	}
}

type reviewClaimResponseRPC struct {
	recordingRPC
	response *apiv1.ClaimResponse
}

func (r *reviewClaimResponseRPC) Claim(context.Context, *apiv1.ClaimRequest) (*apiv1.ClaimResponse, error) {
	return r.response, nil
}

type partialRouteRPC struct {
	recordingRPC
	ready              *apiv1.DescribeQueueResponse
	cancel             context.CancelFunc
	discoveries, calls int
	recovered          bool
}

func (r *partialRouteRPC) DescribeQueue(_ context.Context, req *apiv1.DescribeQueueRequest) (*apiv1.DescribeQueueResponse, error) {
	r.discoveries++
	if req.QueueUid != r.ready.QueueUid {
		return nil, ErrInvalidArgument
	}
	return r.ready, nil
}

func (r *partialRouteRPC) Claim(_ context.Context, req *apiv1.ClaimRequest) (*apiv1.ClaimResponse, error) {
	r.calls++
	r.recovered = req.Target.PartitionUid == "partition-1"
	if r.recovered || r.calls >= 4 {
		r.cancel()
	}
	return &apiv1.ClaimResponse{Result: &apiv1.OperationResult{Code: apiv1.ResultCode_RESULT_CODE_EMPTY, Target: req.Target}}, nil
}

func TestConsumerRediscoversOneUnavailablePartition(t *testing.T) {
	cfg := testConfig()
	cfg.ClusterUID = "discovery-cluster"
	cfg.ClaimSlots = 1
	c, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close(context.Background())
	node := queueDiscoveryNode{nodeUID: "a", admin: cfg.Seeds[0].Admin, client: cfg.Seeds[0].Client}
	nodes := []queueDiscoveryNode{node}
	q, err := queueDescriptionFromProto(queueDiscoveryResponse(node, nodes, map[uint32]queueDiscoveryNode{0: node}, 2))
	if err != nil {
		t.Fatal(err)
	}
	cache, err := c.queueCache(q.QueueUID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cache.StoreIfNewer(q); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	rpc := &partialRouteRPC{cancel: cancel, ready: queueDiscoveryResponse(node, nodes, map[uint32]queueDiscoveryNode{0: node, 1: node}, 2)}
	c.rpc = rpc
	if err := c.Consumer().Run(ctx, QueueRef{Name: q.Name}, func(context.Context, *Delivery) error { return nil }); err != context.Canceled {
		t.Fatal(err)
	}
	if !rpc.recovered || rpc.discoveries != 1 {
		t.Fatalf("应按队列 UID 刷新一次并轮询恢复的分区，发现 %d 次，恢复 %v", rpc.discoveries, rpc.recovered)
	}
	if len(c.consumers) != 0 {
		t.Fatal("Run 返回后仍占用消费者名额")
	}
}

type reviewClaimWaitRPC struct {
	recordingRPC
	partitions []string
	waits      map[string]uint32
	count      int
	cancel     context.CancelFunc
}

func (r *reviewClaimWaitRPC) Claim(_ context.Context, request *apiv1.ClaimRequest) (*apiv1.ClaimResponse, error) {
	partition := request.GetTarget().GetPartitionUid()
	r.partitions = append(r.partitions, partition)
	r.waits[partition] = request.GetWaitTimeoutMs()
	if len(r.partitions) == r.count {
		r.cancel()
	}
	return &apiv1.ClaimResponse{Result: &apiv1.OperationResult{Code: apiv1.ResultCode_RESULT_CODE_EMPTY, Target: request.GetTarget()}}, nil
}

func TestReviewClaimSharesWaitAcrossReadyPartitions(t *testing.T) {
	cfg := testConfig()
	cfg.ClusterUID = "c"
	cfg.RPCTimeout = 1200 * time.Millisecond
	c, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close(context.Background())
	q := routeSnapshot(1, 1)
	for i, id := range []string{"p1", "p2", "p3"} {
		route := q.Partitions[0]
		route.Index, route.PartitionUID, route.OwnerGroupUID = uint32(i+1), id, "owner-"+id
		route.Ready = i < 2
		q.Partitions = append(q.Partitions, route)
	}
	if _, err := c.cache.StoreIfNewer(q); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	want := []string{"p", "p1", "p2", "p1", "p2", "p", "p2", "p", "p1"}
	rpc := &reviewClaimWaitRPC{waits: make(map[string]uint32), count: len(want), cancel: cancel}
	c.rpc = rpc
	c.Consumer().claimWorker(ctx, QueueRef{UID: q.QueueUID}, nil)
	if !slices.Equal(rpc.partitions, want) {
		t.Errorf("起始分区应随扫描轮次轮转: got=%v want=%v", rpc.partitions, want)
	}
	for _, id := range []string{q.Partitions[0].PartitionUID, "p1", "p2"} {
		if rpc.waits[id] != 200 {
			t.Errorf("分区 %s 的领取等待为 %d ms，期望 200 ms", id, rpc.waits[id])
		}
	}
}

type limitedClaimRPC struct {
	recordingRPC
	started   []time.Time
	describes int
	cancel    context.CancelFunc
}

func (r *limitedClaimRPC) Claim(context.Context, *apiv1.ClaimRequest) (*apiv1.ClaimResponse, error) {
	r.started = append(r.started, time.Now())
	if len(r.started) == 3 {
		r.cancel()
	}
	return nil, status.Error(codes.ResourceExhausted, "capacity")
}

func (r *limitedClaimRPC) DescribeQueue(context.Context, *apiv1.DescribeQueueRequest) (*apiv1.DescribeQueueResponse, error) {
	r.describes++
	return nil, status.Error(codes.Unavailable, "unexpected discovery")
}

func TestClaimWorkerBacksOffWithoutRefreshingRouteWhenLimited(t *testing.T) {
	cfg := testConfig()
	cfg.ClusterUID = "c"
	c, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close(context.Background())
	q := routeSnapshot(1, 1)
	if _, err := c.cache.StoreIfNewer(q); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	rpc := &limitedClaimRPC{cancel: cancel}
	c.rpc = rpc
	c.Consumer().claimWorker(ctx, QueueRef{UID: q.QueueUID}, nil)
	if len(rpc.started) != 3 || rpc.describes != 0 {
		t.Fatalf("限流应仅触发后续独立领取: claims=%d discoveries=%d", len(rpc.started), rpc.describes)
	}
	if delay := rpc.started[2].Sub(rpc.started[1]); delay < 95*time.Millisecond {
		t.Fatalf("连续限流应延长退避: delay=%s", delay)
	}
}

func TestReviewDeliveryRecognizesVerifiedRejection(t *testing.T) {
	target := QueueTarget{ClusterUID: "c", QueueUID: "q", PartitionUID: "p", PlacementEpoch: 1}
	delivery := &Delivery{target: target, entry: EntryID{PartitionUID: "p", Position: Position{Index: 3}}, generation: 0}
	for _, wire := range []*apiv1.OperationResult{
		{Code: apiv1.ResultCode_RESULT_CODE_STALE_FENCE, Target: targetProto(target), EntryId: &apiv1.EntryID{PartitionUid: "p", Position: &apiv1.Position{Index: 3}}, Generation: 1, AppliedPosition: &apiv1.Position{Index: 10}},
		{Code: apiv1.ResultCode_RESULT_CODE_PERMISSION_DENIED, Target: targetProto(target)},
	} {
		if _, err := apicontract.NormalizeOperationResult(apicontract.Target{ClusterUID: "c", QueueUID: "q", PartitionUID: "p", PlacementEpoch: 1}, wire); err != nil {
			t.Fatal(err)
		}
		if got := delivery.deliveryResult(wire); got.Outcome != OutcomeKnownRejected {
			t.Errorf("完整有效的%s拒绝不能变成UNKNOWN：%+v", wire.GetCode(), got)
		}
	}
}

func TestReviewSettlementKeepsEntryIdentitySeparateFromApplyPosition(t *testing.T) {
	target := QueueTarget{ClusterUID: "c", QueueUID: "q", PartitionUID: "p", PlacementEpoch: 1}
	wire := &apiv1.OperationResult{Code: apiv1.ResultCode_RESULT_CODE_APPLIED, Target: targetProto(target),
		EntryId:    &apiv1.EntryID{PartitionUid: "p", Position: &apiv1.Position{Index: 3, Ordinal: 1}},
		Generation: 2, LeaseRevision: 4, AppliedPosition: &apiv1.Position{Index: 10}}
	if _, err := apicontract.NormalizeOperationResult(apicontract.Target{ClusterUID: "c", QueueUID: "q", PartitionUID: "p", PlacementEpoch: 1}, wire); err != nil {
		t.Fatalf("独立协议校验器拒绝了测试结算回执：%v", err)
	}
	delivery := &Delivery{target: target, entry: EntryID{PartitionUID: "p", Position: Position{Index: 3, Ordinal: 1}}, generation: 2}
	result := delivery.deliveryResult(wire)
	if result.Outcome != OutcomeKnownApplied || result.Entry != delivery.entry || result.Position != (Position{Index: 10}) {
		t.Fatalf("合法结算的消息身份与应用位置被混淆：%+v", result)
	}
}

func TestReviewInvalidResultCannotClaimKnownOutcome(t *testing.T) {
	target := QueueTarget{ClusterUID: "c", QueueUID: "q", PartitionUID: "p", PlacementEpoch: 1}
	for _, test := range []struct {
		name string
		wire *apiv1.OperationResult
	}{
		{"unknown enum", &apiv1.OperationResult{Code: apiv1.ResultCode(9999), Target: targetProto(target)}},
		{"zero applied index", &apiv1.OperationResult{Code: apiv1.ResultCode_RESULT_CODE_APPLIED, Target: targetProto(target), EntryId: &apiv1.EntryID{PartitionUid: "p", Position: &apiv1.Position{}}, AppliedPosition: &apiv1.Position{}}},
	} {
		t.Run(test.name, func(t *testing.T) {
			if result := resultFromOperation(target, test.wire); result.Outcome != OutcomeUnknown {
				t.Fatalf("无效回执不能给出确定业务裁决：%+v", result)
			}
		})
	}
}
