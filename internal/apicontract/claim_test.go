package apicontract

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"github.com/dong123444/RivetMQ/internal/queue"
	"google.golang.org/protobuf/proto"
)

func TestClaimMapOutcomeBuildsCompleteProto(t *testing.T) {
	target := testContractTarget()
	position := queue.Position{Index: 128}
	id := queue.EntryID{PartitionUID: target.PartitionUID, Position: queue.Position{Index: 2}}
	metadata := queue.EnvelopeMetadata{
		MessageID: "claim-message", RoutingKey: "orders.created", ContentType: "application/json",
		CorrelationID: "trace-claim", BusinessVersion: 7,
		Headers: []queue.Header{{Key: "tenant", Value: "東京"}}, ProducedAt: "2026-10-17T00:00:00Z",
	}
	envelope := queue.MessageEnvelope{Metadata: metadata, Body: []byte(`{"ok":true}`)}
	deliveryResult := queue.Result{
		Code: queue.CodeApplied, EntryID: id, Generation: 0, DeliveryCount: 1,
		LeaseRevision: 1, LeaseDuration: 5 * time.Second, AppliedPosition: position,
	}
	delivery, err := NewClaimDelivery(deliveryResult, envelope, bytes.Repeat([]byte{0xa5}, 32))
	if err != nil {
		t.Fatal(err)
	}
	outcome := ClaimOutcome{
		Result:     queue.Result{Code: queue.CodeApplied, AppliedPosition: position},
		Deliveries: []ClaimDelivery{delivery},
	}

	got, err := MapClaimOutcome(target, outcome)
	if err != nil {
		t.Fatalf("映射有效领取结果失败：%v", err)
	}
	want := &apiv1.ClaimResponse{
		Result: &apiv1.OperationResult{
			Code: apiv1.ResultCode_RESULT_CODE_APPLIED, Target: targetProto(target),
			AppliedPosition: &apiv1.Position{Index: 128},
		},
		Deliveries: []*apiv1.Delivery{{
			EntryId: &apiv1.EntryID{PartitionUid: string(target.PartitionUID), Position: &apiv1.Position{Index: 2}},
			Envelope: &apiv1.MessageEnvelope{
				MessageId: "claim-message", RoutingKey: "orders.created", ContentType: "application/json",
				CorrelationId: "trace-claim", BusinessVersion: 7,
				Headers: []*apiv1.Header{{Key: "tenant", Value: "東京"}},
				Body:    []byte(`{"ok":true}`), ProducedAt: "2026-10-17T00:00:00Z",
			},
			Generation: 0, DeliveryCount: 1, RawToken: bytes.Repeat([]byte{0xa5}, 32),
			LeaseRevision: 1, LeaseDurationNanos: uint64(5 * time.Second),
		}},
	}
	if !proto.Equal(got, want) {
		t.Fatalf("完整 ClaimResponse 不匹配\n got: %v\nwant: %v", got, want)
	}
	gotWire, err := proto.Marshal(got)
	if err != nil {
		t.Fatal(err)
	}
	wantWire, err := proto.Marshal(want)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(gotWire, wantWire) {
		t.Fatal("实际 ClaimResponse wire 与独立期望不一致")
	}
}

func TestClaimDeliveryCopiesAndRedacts(t *testing.T) {
	token := bytes.Repeat([]byte{0x7b}, 32)
	body := []byte("body-secret-claim-91")
	metadata := queue.EnvelopeMetadata{MessageID: "metadata-secret-claim-91", Headers: []queue.Header{{Key: "k", Value: "header-secret-claim-91"}}}
	input := queue.MessageEnvelope{Metadata: metadata, Body: body}
	deliveryResult := queue.Result{
		Code: queue.CodeApplied, EntryID: queue.EntryID{PartitionUID: "partition-a", Position: queue.Position{Index: 1}},
		DeliveryCount: 1, LeaseRevision: 1, LeaseDuration: 5 * time.Second, AppliedPosition: queue.Position{Index: 2},
	}
	delivery, err := NewClaimDelivery(deliveryResult, input, token)
	if err != nil {
		t.Fatal(err)
	}
	token[0] = 0
	body[0] = 'X'
	metadata.Headers[0].Value = "mutated"
	input.Body[1] = 'X'

	gotToken := delivery.RawToken()
	gotEnvelope := delivery.Envelope()
	if gotToken[0] != 0x7b || string(gotEnvelope.Body) != "body-secret-claim-91" || gotEnvelope.Metadata.Headers[0].Value != "header-secret-claim-91" {
		t.Fatal("构造器没有复制敏感输入")
	}
	gotToken[1] = 0
	gotEnvelope.Body[0] = 'X'
	gotEnvelope.Metadata.Headers[0].Value = "mutated"
	if delivery.RawToken()[1] != 0x7b || string(delivery.Envelope().Body) != "body-secret-claim-91" || delivery.Envelope().Metadata.Headers[0].Value != "header-secret-claim-91" {
		t.Fatal("访问器泄漏内部切片别名")
	}

	outcome := ClaimOutcome{Deliveries: []ClaimDelivery{delivery}}
	clone := outcome.Clone()
	clone.Deliveries[0].rawToken[0] = 0
	clone.Deliveries[0].envelope.Body[0] = 'X'
	if delivery.RawToken()[0] != 0x7b || string(delivery.Envelope().Body) != "body-secret-claim-91" {
		t.Fatal("Clone 泄漏内部切片别名")
	}

	for _, value := range []any{delivery, outcome} {
		text := fmt.Sprintf("%v %#v", value, value)
		encoded, marshalErr := json.Marshal(value)
		if marshalErr != nil {
			t.Fatal(marshalErr)
		}
		text += string(encoded)
		for _, secret := range []string{"7b7b7b", "body-secret-claim-91", "metadata-secret-claim-91", "header-secret-claim-91"} {
			if strings.Contains(text, secret) {
				t.Fatalf("默认格式暴露敏感值 %q", secret)
			}
		}
	}
}

func TestClaimItemShapeFormattingRedactsMetadata(t *testing.T) {
	shape := ClaimItemShape{Metadata: queue.EnvelopeMetadata{MessageID: "shape-secret-claim-29"}}
	text := fmt.Sprintf("%v %#v", shape, shape)
	encoded, err := json.Marshal(shape)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(text+string(encoded), "shape-secret-claim-29") {
		t.Fatal("ClaimItemShape 默认格式泄漏元数据")
	}
}

func TestClaimDeliveryRejectsInvalidTokenLength(t *testing.T) {
	_, err := NewClaimDelivery(queue.Result{}, queue.MessageEnvelope{}, []byte("short"))
	if !isContractKind(err, ErrorKindInvalidArgument) {
		t.Fatalf("错误令牌长度应拒绝且不泄漏值，得到 %v", err)
	}
}

func TestClaimDeliveryRejectsInvalidClaimFacts(t *testing.T) {
	validResult := queue.Result{
		Code: queue.CodeApplied, EntryID: queue.EntryID{PartitionUID: "partition-a", Position: queue.Position{Index: 1}},
		DeliveryCount: 1, LeaseRevision: 1, LeaseDuration: 5 * time.Second, AppliedPosition: queue.Position{Index: 2},
	}
	validEnvelope := queue.MessageEnvelope{Metadata: queue.EnvelopeMetadata{MessageID: "valid-message"}}
	token := bytes.Repeat([]byte{0x4d}, 32)
	cases := []struct {
		name   string
		result queue.Result
		modify func(*queue.MessageEnvelope)
	}{
		{name: "not-applied", result: func() queue.Result { r := validResult; r.Code = queue.CodeAlreadyApplied; return r }()},
		{name: "missing-entry-position", result: func() queue.Result { r := validResult; r.EntryID.Position = queue.Position{}; return r }()},
		{name: "entry-after-apply", result: func() queue.Result { r := validResult; r.EntryID.Position = queue.Position{Index: 3}; return r }()},
		{name: "missing-delivery-count", result: func() queue.Result { r := validResult; r.DeliveryCount = 0; return r }()},
		{name: "wrong-lease-revision", result: func() queue.Result { r := validResult; r.LeaseRevision = 2; return r }()},
		{name: "missing-lease-duration", result: func() queue.Result { r := validResult; r.LeaseDuration = 0; return r }()},
		{name: "short-lease-duration", result: func() queue.Result { r := validResult; r.LeaseDuration = time.Second; return r }()},
		{name: "retry-delay", result: func() queue.Result { r := validResult; r.RetryDelay = time.Second; return r }()},
		{name: "action-fields", result: func() queue.Result { r := validResult; r.ActionID = "action"; return r }()},
		{name: "invalid-message-id", result: validResult, modify: func(e *queue.MessageEnvelope) { e.Metadata.MessageID = "" }},
		{name: "duplicate-headers", result: validResult, modify: func(e *queue.MessageEnvelope) {
			e.Metadata.Headers = []queue.Header{{Key: "x", Value: "1"}, {Key: "x", Value: "2"}}
		}},
		{name: "invalid-trace-state", result: validResult, modify: func(e *queue.MessageEnvelope) { e.Metadata.TraceState = "invalid" }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			envelope := validEnvelope.Clone()
			if tc.modify != nil {
				tc.modify(&envelope)
			}
			_, err := NewClaimDelivery(tc.result, envelope, token)
			if err == nil {
				t.Fatal("非法 Claim 投递事实未被拒绝")
			}
			if strings.Contains(err.Error(), "4d4d") || strings.Contains(err.Error(), "valid-message") {
				t.Fatalf("错误泄漏令牌或元数据：%v", err)
			}
		})
	}
}

func TestClaimMapRejectsInvalidUnionsAndDeliveryFacts(t *testing.T) {
	base := validClaimOutcomeForTest(t)
	cases := []struct {
		name   string
		mutate func(*ClaimOutcome)
	}{
		{name: "empty-with-delivery", mutate: func(o *ClaimOutcome) { o.Empty = true }},
		{name: "empty-with-required-bytes", mutate: func(o *ClaimOutcome) {
			o.Empty = true
			o.Deliveries = nil
			o.Result = queue.Result{}
			o.RequiredBytes = 1
		}},
		{name: "required-bytes-with-delivery", mutate: func(o *ClaimOutcome) { o.RequiredBytes = 1 }},
		{name: "duplicate-entry", mutate: func(o *ClaimOutcome) {
			duplicate := o.Deliveries[0].Clone()
			duplicate.result.AppliedPosition.Ordinal = 1
			o.Deliveries = append(o.Deliveries, duplicate)
		}},
		{name: "ordinal-out-of-range", mutate: func(o *ClaimOutcome) { o.Deliveries[0].result.AppliedPosition.Ordinal = MaxBatchMessages }},
		{name: "different-item-index", mutate: func(o *ClaimOutcome) { o.Deliveries[0].result.AppliedPosition.Index++ }},
		{name: "wrong-partition", mutate: func(o *ClaimOutcome) { o.Deliveries[0].result.EntryID.PartitionUID = "other-partition" }},
		{name: "overall-entry-id", mutate: func(o *ClaimOutcome) { o.Result.EntryID = o.Deliveries[0].result.EntryID }},
		{name: "overall-non-claim-generation", mutate: func(o *ClaimOutcome) { o.Result.Generation = 1 }},
		{name: "delivery-non-claim-audit", mutate: func(o *ClaimOutcome) { o.Deliveries[0].result.ActionID = "action" }},
		{name: "invalid-code", mutate: func(o *ClaimOutcome) { o.Deliveries[0].result.Code = queue.ResultCode("UNKNOWN") }},
		{name: "short-token", mutate: func(o *ClaimOutcome) { o.Deliveries[0].rawToken = []byte{1} }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			outcome := base.Clone()
			tc.mutate(&outcome)
			if _, err := MapClaimOutcome(testContractTarget(), outcome); !isContractKind(err, ErrorKindProtocol) {
				t.Fatalf("非法 outcome 应返回 protocol error，得到 %v", err)
			}
		})
	}
}

func TestClaimMapRejectsRepeatedAndReversedOrdinals(t *testing.T) {
	base := validClaimOutcomeForTest(t)
	second := base.Deliveries[0].Clone()
	second.result.EntryID.Position.Index = 3
	second.result.AppliedPosition.Ordinal = 4
	base.Deliveries[0].result.AppliedPosition.Ordinal = 1
	base.Deliveries = append(base.Deliveries, second)
	cases := []struct {
		name   string
		second uint32
	}{
		{name: "repeated", second: 1},
		{name: "reversed", second: 0},
		{name: "ordinal32", second: MaxBatchMessages},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			outcome := base.Clone()
			outcome.Deliveries[1].result.AppliedPosition.Ordinal = tc.second
			if _, err := MapClaimOutcome(testContractTarget(), outcome); !isContractKind(err, ErrorKindProtocol) {
				t.Fatalf("重复/逆序/越界 ordinal 应拒绝，得到 %v", err)
			}
		})
	}
}

func TestClaimMapFailureAndEmptyOutcomes(t *testing.T) {
	target := testContractTarget()
	empty, err := MapClaimOutcome(target, ClaimOutcome{Empty: true})
	if err != nil || empty.GetResult().GetCode() != apiv1.ResultCode_RESULT_CODE_EMPTY || len(empty.GetDeliveries()) != 0 {
		t.Fatalf("EMPTY 映射错误：response=%v err=%v", empty, err)
	}
	tooSmall, err := MapClaimOutcome(target, ClaimOutcome{RequiredBytes: MaxClaimResponseBytes + 1})
	if err != nil || tooSmall.GetResult().GetCode() != apiv1.ResultCode_RESULT_CODE_CLAIM_BUFFER_TOO_SMALL || tooSmall.GetRequiredBytes() != MaxClaimResponseBytes+1 {
		t.Fatalf("required_bytes 错误响应不应受请求预算或成功上限影响：response=%v err=%v", tooSmall, err)
	}
	failure, err := MapClaimOutcome(target, ClaimOutcome{Result: queue.Result{Code: queue.CodeInvalidState, AppliedPosition: queue.Position{Index: 7}}})
	if err != nil || failure.GetResult().GetCode() != apiv1.ResultCode_RESULT_CODE_INVALID_STATE || failure.GetResult().GetAppliedPosition().GetIndex() != 7 || len(failure.GetDeliveries()) != 0 {
		t.Fatalf("确定性批次拒绝映射错误：response=%v err=%v", failure, err)
	}
}

func TestClaimMapRejectsSuccessAboveGlobalLimit(t *testing.T) {
	result := queue.Result{
		Code: queue.CodeApplied, EntryID: queue.EntryID{PartitionUID: testContractTarget().PartitionUID, Position: queue.Position{Index: 1}},
		DeliveryCount: 1, LeaseRevision: 1, LeaseDuration: 5 * time.Second, AppliedPosition: queue.Position{Index: 2},
	}
	envelope := queue.MessageEnvelope{Metadata: queue.EnvelopeMetadata{MessageID: "large-claim"}, Body: bytes.Repeat([]byte{'x'}, MaxClaimResponseBytes)}
	delivery := ClaimDelivery{result: result, envelope: envelope, rawToken: bytes.Repeat([]byte{0x11}, 32)}
	outcome := ClaimOutcome{Result: queue.Result{Code: queue.CodeApplied, AppliedPosition: queue.Position{Index: 2}}, Deliveries: []ClaimDelivery{delivery}}
	if _, err := MapClaimOutcome(testContractTarget(), outcome); !isContractKind(err, ErrorKindProtocol) {
		t.Fatalf("超过全局成功响应硬限应拒绝：%v", err)
	}
}

func validClaimOutcomeForTest(t *testing.T) ClaimOutcome {
	t.Helper()
	target := testContractTarget()
	position := queue.Position{Index: 128}
	result := queue.Result{
		Code: queue.CodeApplied, EntryID: queue.EntryID{PartitionUID: target.PartitionUID, Position: queue.Position{Index: 2}},
		Generation: 0, DeliveryCount: 1, LeaseRevision: 1, LeaseDuration: 5 * time.Second, AppliedPosition: position,
	}
	delivery, err := NewClaimDelivery(result, queue.MessageEnvelope{Metadata: queue.EnvelopeMetadata{MessageID: "valid-claim"}, Body: []byte("ok")}, bytes.Repeat([]byte{0x22}, 32))
	if err != nil {
		t.Fatal(err)
	}
	return ClaimOutcome{Result: queue.Result{Code: queue.CodeApplied, AppliedPosition: position}, Deliveries: []ClaimDelivery{delivery}}
}

func TestClaimMapAcceptsHistoricalRetryGenerationFromRealReducer(t *testing.T) {
	target := testContractTarget()
	state := queue.QueueState{
		QueueUID: target.QueueUID, PartitionUID: target.PartitionUID, OwnerGroupUID: "owner-claim",
		Fence: queue.QueueFence{Epoch: 1, Mode: queue.ModeActive, Position: queue.Position{Index: 1}}, OwnerState: queue.OwnerActive,
	}
	view := &deliveryStatusReadView{queueState: state}
	apply := func(command queue.Command, index uint64) (queue.Result, queue.MutationBatch) {
		t.Helper()
		ctx := queue.ApplyContext{QueueUID: target.QueueUID, PartitionUID: target.PartitionUID, Position: queue.Position{Index: index}}
		batch, result, _, err := queue.Reduce(view, command, ctx)
		if err != nil || result.Code != queue.CodeApplied || len(batch.TaskWrites) != 1 {
			t.Fatalf("真实 reducer %s 失败：result=%+v writes=%d err=%v", command.Kind, result, len(batch.TaskWrites), err)
		}
		view.task, view.hasTask = batch.TaskWrites[0].Clone(), true
		return result, batch
	}
	policy := queue.DefaultTaskPolicy(1)
	publish := queue.Command{
		Kind: queue.CmdPublish, QueueUID: target.QueueUID, PartitionUID: target.PartitionUID,
		Publish: &queue.PublishInput{Policy: policy, Envelope: queue.MessageEnvelope{Metadata: queue.EnvelopeMetadata{MessageID: "retry-history-claim"}, Body: []byte("body")}},
	}
	published, _ := apply(publish, 2)
	token1 := queue.TokenHash{1}
	claim1 := queue.Command{
		Kind: queue.CmdClaim, QueueUID: target.QueueUID, PartitionUID: target.PartitionUID, EntryID: published.EntryID, Generation: published.Generation,
		Claim: &queue.ClaimInput{ExpectedReadySequence: view.task.ReadySequence, TokenHash: token1, LeaseDuration: policy.LeaseDuration},
	}
	claimed, _ := apply(claim1, 3)
	expire := queue.Command{
		Kind: queue.CmdExpire, QueueUID: target.QueueUID, PartitionUID: target.PartitionUID, EntryID: claimed.EntryID, Generation: claimed.Generation,
		Expire: &queue.ExpireInput{TokenHash: token1, ExpectedRevision: 1, RetryDelay: time.Second, NextRetryGeneration: 1},
	}
	apply(expire, 4)
	retryReady := queue.Command{
		Kind: queue.CmdRetryReady, QueueUID: target.QueueUID, PartitionUID: target.PartitionUID, EntryID: view.task.ID, Generation: view.task.Generation,
		RetryReady: &queue.RetryReadyInput{ExpectedRetryGeneration: 1},
	}
	apply(retryReady, 5)
	token2 := queue.TokenHash{2}
	claim2 := queue.Command{
		Kind: queue.CmdClaim, QueueUID: target.QueueUID, PartitionUID: target.PartitionUID, EntryID: view.task.ID, Generation: view.task.Generation,
		Claim: &queue.ClaimInput{ExpectedReadySequence: view.task.ReadySequence, TokenHash: token2, LeaseDuration: policy.LeaseDuration},
	}
	result, _ := apply(claim2, 6)
	if result.RetryGeneration != 1 {
		t.Fatalf("真实重试后再次 Claim 应保留 retry generation=1，得到 %+v", result)
	}
	delivery, err := NewClaimDelivery(result, queue.MessageEnvelope{Metadata: view.task.Metadata, Body: []byte("body")}, bytes.Repeat([]byte{0x53}, 32))
	if err != nil {
		t.Fatalf("真实 RetryReady 后 Claim 结果应可构造：%v", err)
	}
	outcome := ClaimOutcome{Result: queue.Result{Code: queue.CodeApplied, AppliedPosition: queue.Position{Index: 6}}, Deliveries: []ClaimDelivery{delivery}}
	if _, err := MapClaimOutcome(target, outcome); err != nil {
		t.Fatalf("真实重试后 Claim 结果应可映射：%v", err)
	}
}

func TestClaimMapAcceptsRealSparseApplyOrdinal(t *testing.T) {
	target := testContractTarget()
	state := queue.QueueState{
		QueueUID: target.QueueUID, PartitionUID: target.PartitionUID, OwnerGroupUID: "owner-claim",
		Fence: queue.QueueFence{Epoch: 1, Mode: queue.ModeActive, Position: queue.Position{Index: 1}}, OwnerState: queue.OwnerActive,
	}
	view := &deliveryStatusReadView{queueState: state}
	publish := queue.Command{
		Kind: queue.CmdPublish, QueueUID: target.QueueUID, PartitionUID: target.PartitionUID,
		Publish: &queue.PublishInput{Policy: queue.DefaultTaskPolicy(1), Envelope: queue.MessageEnvelope{Metadata: queue.EnvelopeMetadata{MessageID: "sparse-claim"}}},
	}
	batch, published, _, err := queue.Reduce(view, publish, queue.ApplyContext{QueueUID: target.QueueUID, PartitionUID: target.PartitionUID, Position: queue.Position{Index: 2}})
	if err != nil || published.Code != queue.CodeApplied || len(batch.TaskWrites) != 1 {
		t.Fatalf("真实 Publish reducer 构造失败：result=%+v err=%v", published, err)
	}
	view.task, view.hasTask = batch.TaskWrites[0].Clone(), true
	token := queue.TokenHash{7}
	claim := queue.Command{
		Kind: queue.CmdClaim, QueueUID: target.QueueUID, PartitionUID: target.PartitionUID, EntryID: published.EntryID, Generation: published.Generation,
		Claim: &queue.ClaimInput{ExpectedReadySequence: view.task.ReadySequence, TokenHash: token, LeaseDuration: view.task.Policy.LeaseDuration},
	}
	claimBatch, result, _, err := queue.Reduce(view, claim, queue.ApplyContext{
		QueueUID: target.QueueUID, PartitionUID: target.PartitionUID, Position: queue.Position{Index: 6, Ordinal: 2},
	})
	if err != nil || result.Code != queue.CodeApplied || result.AppliedPosition != (queue.Position{Index: 6, Ordinal: 2}) || len(claimBatch.TaskWrites) != 1 {
		t.Fatalf("真实 sparse ordinal Claim reducer 失败：result=%+v err=%v", result, err)
	}
	delivery, err := NewClaimDelivery(result, queue.MessageEnvelope{Metadata: view.task.Metadata}, bytes.Repeat([]byte{0x73}, 32))
	if err != nil {
		t.Fatalf("真实 sparse ordinal Claim 应可构造：%v", err)
	}
	outcome := ClaimOutcome{Result: queue.Result{Code: queue.CodeApplied, AppliedPosition: queue.Position{Index: 6}}, Deliveries: []ClaimDelivery{delivery}}
	response, err := MapClaimOutcome(target, outcome)
	if err != nil {
		t.Fatalf("真实 sparse ordinal Claim 应可映射：%v", err)
	}
	if response.GetDeliveries()[0].GetEntryId().GetPosition().GetIndex() != 2 {
		t.Fatal("sparse ordinal 映射改变了被领取任务位置")
	}
}

func TestClaimEmptyResultCodeIsValidButNotLocalRejection(t *testing.T) {
	if code, ok := resultCodeValid(apiv1.ResultCode_RESULT_CODE_EMPTY); !ok || code != apiv1.ResultCode_RESULT_CODE_EMPTY {
		t.Fatalf("EMPTY 未作为合法结果码识别：%v %v", code, ok)
	}
	if _, err := LocalRejection(testContractTarget(), apiv1.ResultCode_RESULT_CODE_EMPTY); !isContractKind(err, ErrorKindInvalidArgument) {
		t.Fatalf("EMPTY 不应作为本地拒绝码，得到 %v", err)
	}
}

func isContractKind(err error, kind ErrorKind) bool {
	var contractErr *ContractError
	return errors.As(err, &contractErr) && contractErr.Kind == kind
}
