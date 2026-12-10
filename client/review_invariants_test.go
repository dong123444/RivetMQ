package client

import (
	"context"
	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"github.com/dong123444/RivetMQ/internal/apicontract"
	"testing"
	"time"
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
	delivery, empty, err := c.Consumer().claimOne(context.Background(), q, q.Partitions[0])
	if err != nil || empty || delivery == nil || delivery.Generation() != 0 {
		t.Fatalf("真实消息初始generation=0应可领取：delivery=%v empty=%v err=%v", delivery, empty, err)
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
