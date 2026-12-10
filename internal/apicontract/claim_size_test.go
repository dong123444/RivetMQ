package apicontract

import (
	"bytes"
	"fmt"
	"testing"
	"time"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"github.com/dong123444/RivetMQ/internal/queue"
	"google.golang.org/protobuf/proto"
)

func TestClaimSuccessSizeMatchesProtoMarshal(t *testing.T) {
	target := testContractTarget()
	index := uint64(128)
	shape := ClaimItemShape{
		EntryID: queue.EntryID{PartitionUID: target.PartitionUID, Position: queue.Position{Index: 2}},
		Metadata: queue.EnvelopeMetadata{
			MessageID: "size-message", RoutingKey: "events.東京", ContentType: "application/octet-stream",
			CorrelationID: "size-correlation", BusinessVersion: 9,
			Headers: []queue.Header{{Key: "region", Value: "東京"}}, ProducedAt: "2026-10-17T01:02:03Z",
		},
		BodyBytes: 37, Generation: 0, DeliveryCount: 1, LeaseDuration: 5 * time.Second,
	}
	want := &apiv1.ClaimResponse{
		Result: &apiv1.OperationResult{
			Code: apiv1.ResultCode_RESULT_CODE_APPLIED, Target: targetProto(target),
			AppliedPosition: &apiv1.Position{Index: index},
		},
		Deliveries: []*apiv1.Delivery{{
			EntryId: &apiv1.EntryID{PartitionUid: string(target.PartitionUID), Position: &apiv1.Position{Index: 2}},
			Envelope: &apiv1.MessageEnvelope{
				MessageId: "size-message", RoutingKey: "events.東京", ContentType: "application/octet-stream",
				CorrelationId: "size-correlation", BusinessVersion: 9,
				Headers: []*apiv1.Header{{Key: "region", Value: "東京"}}, Body: bytes.Repeat([]byte{0x42}, int(shape.BodyBytes)),
				ProducedAt: "2026-10-17T01:02:03Z",
			},
			Generation: 0, DeliveryCount: 1, RawToken: bytes.Repeat([]byte{0x19}, 32),
			LeaseRevision: 1, LeaseDurationNanos: uint64(5 * time.Second),
		}},
	}
	encoded, err := proto.Marshal(want)
	if err != nil {
		t.Fatal(err)
	}
	got, err := ClaimSuccessSize(target, index, []ClaimItemShape{shape})
	if err != nil {
		t.Fatalf("计算有效 Claim wire 长度失败：%v", err)
	}
	if got != uint32(len(encoded)) {
		t.Fatalf("精确 wire 长度不匹配：got=%d want=%d", got, len(encoded))
	}
}

func TestClaimSuccessSizeIndexAndOrdinalVarintBoundaries(t *testing.T) {
	target := testContractTarget()
	for _, index := range []uint64{127, 128, 16383, 16384} {
		items := []ClaimItemShape{
			{EntryID: queue.EntryID{PartitionUID: target.PartitionUID, Position: queue.Position{Index: 2}}, Metadata: queue.EnvelopeMetadata{MessageID: "boundary-a"}, DeliveryCount: 1, LeaseDuration: 5 * time.Second},
			{EntryID: queue.EntryID{PartitionUID: target.PartitionUID, Position: queue.Position{Index: 3, Ordinal: 1}}, Metadata: queue.EnvelopeMetadata{MessageID: "boundary-b"}, BodyBytes: 3, Generation: 2, DeliveryCount: 3, LeaseDuration: 10 * time.Second},
		}
		want := claimWireForShapes(target, index, items)
		encoded, err := proto.Marshal(want)
		if err != nil {
			t.Fatal(err)
		}
		got, err := ClaimSuccessSize(target, index, items)
		if err != nil {
			t.Fatalf("index=%d 精确大小计算失败：%v", index, err)
		}
		if got != uint32(len(encoded)) {
			t.Fatalf("index=%d wire 大小不符：got=%d want=%d", index, got, len(encoded))
		}
	}
}

func TestClaimSuccessSizeSupports32ItemsAndOverGlobalLimit(t *testing.T) {
	target := testContractTarget()
	items := make([]ClaimItemShape, MaxBatchMessages)
	for i := range items {
		items[i] = ClaimItemShape{
			EntryID:  queue.EntryID{PartitionUID: target.PartitionUID, Position: queue.Position{Index: 1, Ordinal: uint32(i)}},
			Metadata: queue.EnvelopeMetadata{MessageID: "batch-claim"}, BodyBytes: uint64(i % 2),
			Generation: uint64(i), DeliveryCount: uint32(i + 1), LeaseDuration: 5 * time.Second,
		}
	}
	index := uint64(16384)
	got, err := ClaimSuccessSize(target, index, items)
	if err != nil {
		t.Fatal(err)
	}
	wantBytes, err := proto.Marshal(claimWireForShapes(target, index, items))
	if err != nil {
		t.Fatal(err)
	}
	if got != uint32(len(wantBytes)) {
		t.Fatalf("32项大小不符：got=%d want=%d", got, len(wantBytes))
	}

	oversized := []ClaimItemShape{{
		EntryID:  queue.EntryID{PartitionUID: target.PartitionUID, Position: queue.Position{Index: 1}},
		Metadata: queue.EnvelopeMetadata{MessageID: "oversized"}, BodyBytes: MaxClaimResponseBytes + 1,
		DeliveryCount: 1, LeaseDuration: 5 * time.Second,
	}}
	got, err = ClaimSuccessSize(target, index, oversized)
	if err != nil {
		t.Fatalf("超过全局成功上限仍须计算 required_bytes：%v", err)
	}
	want := claimWireForShapes(target, index, oversized)
	want.Deliveries[0].Envelope.Body = bytes.Repeat([]byte{0x6a}, int(oversized[0].BodyBytes))
	wantBytes, err = proto.Marshal(want)
	if err != nil {
		t.Fatal(err)
	}
	if got <= MaxClaimResponseBytes || got != uint32(len(wantBytes)) {
		t.Fatalf("超限首项大小不符：got=%d want=%d", got, len(wantBytes))
	}
}

func TestClaimSuccessSizeRejectsDuplicateEntries(t *testing.T) {
	target := testContractTarget()
	shape := ClaimItemShape{
		EntryID:  queue.EntryID{PartitionUID: target.PartitionUID, Position: queue.Position{Index: 1}},
		Metadata: queue.EnvelopeMetadata{MessageID: "duplicate"}, DeliveryCount: 1, LeaseDuration: 5 * time.Second,
	}
	if _, err := ClaimSuccessSize(target, 10, []ClaimItemShape{shape, shape}); err == nil {
		t.Fatal("重复 entry id 不应进入 wire size")
	}
}

func TestClaimMapSuccessBudgetExactAndPlusOne(t *testing.T) {
	target := testContractTarget()
	for _, limit := range []uint32{MaxClaimResponseBytes, MaxClaimResponseBytes + 1} {
		bodyBytes := uint64(limit)
		for attempt := 0; attempt < 8; attempt++ {
			size, err := ClaimSuccessSize(target, 128, []ClaimItemShape{{
				EntryID:  queue.EntryID{PartitionUID: target.PartitionUID, Position: queue.Position{Index: 1}},
				Metadata: queue.EnvelopeMetadata{MessageID: "budget-edge"}, BodyBytes: bodyBytes,
				DeliveryCount: 1, LeaseDuration: 5 * time.Second,
			}})
			if err != nil {
				t.Fatal(err)
			}
			if size == limit {
				break
			}
			if size > limit {
				bodyBytes -= uint64(size - limit)
			} else {
				bodyBytes += uint64(limit - size)
			}
			if attempt == 7 {
				t.Fatalf("未能构造精确预算响应，limit=%d 最终size=%d", limit, size)
			}
		}
		result := queue.Result{Code: queue.CodeApplied, AppliedPosition: queue.Position{Index: 128}}
		itemResult := queue.Result{
			Code: queue.CodeApplied, EntryID: queue.EntryID{PartitionUID: target.PartitionUID, Position: queue.Position{Index: 1}},
			DeliveryCount: 1, LeaseRevision: 1, LeaseDuration: 5 * time.Second, AppliedPosition: queue.Position{Index: 128},
		}
		outcome := ClaimOutcome{
			Result: result,
			Deliveries: []ClaimDelivery{{
				result:   itemResult,
				envelope: queue.MessageEnvelope{Metadata: queue.EnvelopeMetadata{MessageID: "budget-edge"}, Body: bytes.Repeat([]byte{0x61}, int(bodyBytes))},
				rawToken: bytes.Repeat([]byte{0x62}, 32),
			}},
		}
		response, err := MapClaimOutcome(target, outcome)
		if limit == MaxClaimResponseBytes {
			if err != nil || uint32(proto.Size(response)) != limit {
				t.Fatalf("精确4MiB响应应映射成功：size=%d err=%v", proto.Size(response), err)
			}
		} else if !isContractKind(err, ErrorKindProtocol) {
			t.Fatalf("超过4MiB一字节应拒绝：response=%v err=%v", response, err)
		}
	}
}

func TestClaimMapSupports32Deliveries(t *testing.T) {
	target := testContractTarget()
	index := uint64(20)
	outcome := ClaimOutcome{Result: queue.Result{Code: queue.CodeApplied, AppliedPosition: queue.Position{Index: index}}}
	for i := 0; i < MaxBatchMessages; i++ {
		result := queue.Result{
			Code:       queue.CodeApplied,
			EntryID:    queue.EntryID{PartitionUID: target.PartitionUID, Position: queue.Position{Index: 1, Ordinal: uint32(i)}},
			Generation: uint64(i), DeliveryCount: uint32(i + 1), LeaseRevision: 1,
			LeaseDuration: 5 * time.Second, AppliedPosition: queue.Position{Index: index, Ordinal: uint32(i)},
		}
		delivery, err := NewClaimDelivery(result, queue.MessageEnvelope{Metadata: queue.EnvelopeMetadata{MessageID: fmt.Sprintf("claim-%02d", i)}}, bytes.Repeat([]byte{byte(i + 1)}, 32))
		if err != nil {
			t.Fatal(err)
		}
		outcome.Deliveries = append(outcome.Deliveries, delivery)
	}
	response, err := MapClaimOutcome(target, outcome)
	if err != nil || len(response.GetDeliveries()) != MaxBatchMessages {
		t.Fatalf("32项 Claim 映射失败：len=%d err=%v", len(response.GetDeliveries()), err)
	}
}

func claimWireForShapes(target Target, index uint64, items []ClaimItemShape) *apiv1.ClaimResponse {
	response := &apiv1.ClaimResponse{
		Result: &apiv1.OperationResult{
			Code: apiv1.ResultCode_RESULT_CODE_APPLIED, Target: targetProto(target),
			AppliedPosition: &apiv1.Position{Index: index},
		},
		Deliveries: make([]*apiv1.Delivery, len(items)),
	}
	for i, item := range items {
		headers := make([]*apiv1.Header, len(item.Metadata.Headers))
		for j, header := range item.Metadata.Headers {
			headers[j] = &apiv1.Header{Key: header.Key, Value: header.Value}
		}
		response.Deliveries[i] = &apiv1.Delivery{
			EntryId: &apiv1.EntryID{PartitionUid: string(item.EntryID.PartitionUID), Position: &apiv1.Position{Index: item.EntryID.Position.Index, Ordinal: item.EntryID.Position.Ordinal}},
			Envelope: &apiv1.MessageEnvelope{
				MessageId: item.Metadata.MessageID, RoutingKey: item.Metadata.RoutingKey,
				ContentType: item.Metadata.ContentType, CorrelationId: item.Metadata.CorrelationID,
				BusinessVersion: item.Metadata.BusinessVersion, Headers: headers,
				Body: bytes.Repeat([]byte{0x6a}, int(item.BodyBytes)), ProducedAt: item.Metadata.ProducedAt,
				TraceParent: item.Metadata.TraceParent, TraceState: item.Metadata.TraceState,
			},
			Generation: item.Generation, DeliveryCount: item.DeliveryCount, RawToken: bytes.Repeat([]byte{0x42}, 32),
			LeaseRevision: 1, LeaseDurationNanos: uint64(item.LeaseDuration),
		}
	}
	return response
}
