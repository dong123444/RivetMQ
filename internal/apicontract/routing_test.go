package apicontract

import (
	"errors"
	"testing"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
)

func TestPartitionIndexRejectsZeroCount(t *testing.T) {
	if _, err := PartitionIndex("消息", "", 0); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("零分区数必须明确拒绝: %v", err)
	}
}

func TestPartitionIndexUsesStableSHA256Vector(t *testing.T) {
	got, err := PartitionIndex("消息-α", "", 17)
	if err != nil {
		t.Fatal(err)
	}
	const want uint32 = 0
	if got != want {
		t.Fatalf("分区结果=%d，期望=%d", got, want)
	}
}

func TestPartitionIndexPrefersRoutingKey(t *testing.T) {
	gotKey, err := PartitionIndex("one", "route-雪", 31)
	if err != nil {
		t.Fatal(err)
	}
	gotID, err := PartitionIndex("different", "route-雪", 31)
	if err != nil {
		t.Fatal(err)
	}
	if gotKey != 4 || gotID != gotKey {
		t.Fatalf("同 routingKey 得到不同分区：%d 与 %d", gotKey, gotID)
	}
}

func TestPartitionIndexRejectsInvalidPartitionCount(t *testing.T) {
	for _, count := range []uint32{1025} {
		if _, err := PartitionIndex("id", "", count); !errors.Is(err, ErrInvalidArgument) {
			t.Fatalf("count=%d: %v", count, err)
		}
	}
}

func TestClaimResponseBudgetCountsCompleteProto(t *testing.T) {
	response := &apiv1.ClaimResponse{Result: &apiv1.OperationResult{Code: apiv1.ResultCode_RESULT_CODE_APPLIED}, Deliveries: []*apiv1.Delivery{{RawToken: make([]byte, 32)}}}
	size, err := ClaimResponseSize(response)
	if err != nil {
		t.Fatal(err)
	}
	if size == uint64(len(response.GetDeliveries()[0].GetRawToken())) {
		t.Fatalf("只计入了 token 长度，没有计入完整响应: %d", size)
	}
}

func TestClaimResponseBudgetRejectsOversize(t *testing.T) {
	response := &apiv1.ClaimResponse{Deliveries: []*apiv1.Delivery{{Envelope: &apiv1.MessageEnvelope{Body: make([]byte, 128)}}}}
	if err := ValidateClaimResponseBudget(response, 16); !errors.Is(err, ErrBudgetExceeded) {
		t.Fatalf("完整响应超限未拒绝: %v", err)
	}
}

func TestCommandBudgetUsesCompleteBytes(t *testing.T) {
	if err := CheckCommandBudget(make([]byte, MaxInternalCommandBytes+1)); !errors.Is(err, ErrBudgetExceeded) {
		t.Fatalf("完整命令超限未拒绝: %v", err)
	}
}
