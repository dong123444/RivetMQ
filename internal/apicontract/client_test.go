package apicontract

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
)

func testTargetProto() *apiv1.QueueTarget {
	return &apiv1.QueueTarget{ClusterUid: "cluster", QueueUid: "queue", PartitionUid: "partition", PlacementEpoch: 1}
}

func TestPublishBatchRejectsWholeBatchWithoutPartialOutput(t *testing.T) {
	wire := &apiv1.PublishBatchRequest{Items: []*apiv1.PublishRequest{
		{Target: testTargetProto(), Envelope: &apiv1.MessageEnvelope{MessageId: "first"}},
		{Target: testTargetProto(), Envelope: &apiv1.MessageEnvelope{MessageId: ""}},
	}}
	got, err := NormalizePublishBatch(wire, DefaultMaxMessageBytes)
	if !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("坏批次必须拒绝: %v", err)
	}
	if got != nil {
		t.Fatalf("坏批次不得返回部分规范值: %#v", got)
	}
}

func TestSettlementRejectsTokenWithWrongLength(t *testing.T) {
	wire := &apiv1.ACKRequest{
		Target:   testTargetProto(),
		EntryId:  &apiv1.EntryID{PartitionUid: "partition", Position: &apiv1.Position{Index: 1}},
		RawToken: make([]byte, 31),
	}
	if _, err := NormalizeACK(wire); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("31 字节 token 必须拒绝: %v", err)
	}
}

func TestSettlementAllowsZeroGenerationAndClonesToken(t *testing.T) {
	token := make([]byte, 32)
	token[0] = 0xA5
	wire := &apiv1.ACKRequest{
		Target:   testTargetProto(),
		EntryId:  &apiv1.EntryID{PartitionUid: "partition", Position: &apiv1.Position{Index: 1}},
		RawToken: token,
	}
	got, err := NormalizeACK(wire)
	if err != nil {
		t.Fatalf("generation=0 是合法值: %v", err)
	}
	token[0] = 0
	if got.Token()[0] != 0xA5 {
		t.Fatal("规范值必须持有独立 token 副本")
	}
	copyOut := got.Token()
	copyOut[0] = 0
	if got.Token()[0] != 0xA5 {
		t.Fatal("Token accessor 必须返回副本")
	}
}

func TestPublishRequestSourceAndAccessorCopiesDoNotAlias(t *testing.T) {
	wire := &apiv1.PublishRequest{
		Target: testTargetProto(),
		Envelope: &apiv1.MessageEnvelope{
			MessageId: "m", Headers: []*apiv1.Header{{Key: "x", Value: "value"}}, Body: []byte("body"),
		},
	}
	got, err := NormalizePublish(wire, DefaultMaxMessageBytes)
	if err != nil {
		t.Fatalf("Publish 规范化失败: %v", err)
	}
	wire.Envelope.Headers[0].Value = "source changed"
	wire.Envelope.Body[0] = 'X'
	accessor := got.Envelope()
	internal := accessor.Envelope()
	internal.Metadata.Headers[0].Value = "accessor changed"
	internal.Body[0] = 'Y'
	protoValue := accessor.Proto()
	protoValue.Headers[0].Value = "proto changed"
	protoValue.Body[0] = 'Z'
	again := got.Envelope().Envelope()
	if again.Metadata.Headers[0].Value != "value" || string(again.Body) != "body" {
		t.Fatalf("源对象或 accessor 修改了 Publish 规范值: %#v", again)
	}
}

func TestSettlementDefaultFormattingRedactsToken(t *testing.T) {
	s := Settlement{rawToken: []byte("secret-sentinel")}
	formatted := fmt.Sprintf("%v %#v", s, s)
	encoded, err := json.Marshal(s)
	if err != nil {
		t.Fatalf("JSON 编码失败: %v", err)
	}
	if got := formatted + " " + string(encoded); strings.Contains(got, "secret-sentinel") {
		t.Fatalf("格式化泄漏 token: %s", got)
	}
}

func TestNormalizeClaimLimits(t *testing.T) {
	tests := []struct {
		name      string
		max       uint32
		wait      uint32
		response  uint32
		wantError bool
	}{
		{name: "最小有效", max: 1, wait: 0, response: 1},
		{name: "消息数上界", max: 32, wait: 0, response: 1},
		{name: "消息数零", max: 0, wait: 0, response: 1, wantError: true},
		{name: "消息数超限", max: 33, wait: 0, response: 1, wantError: true},
		{name: "等待超时上界", max: 1, wait: 30_000, response: 1},
		{name: "等待超时超限", max: 1, wait: 30_001, response: 1, wantError: true},
		{name: "响应预算上界", max: 1, wait: 0, response: MaxClaimResponseBytes},
		{name: "响应预算零", max: 1, wait: 0, response: 0, wantError: true},
		{name: "响应预算超限", max: 1, wait: 0, response: MaxClaimResponseBytes + 1, wantError: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			wire := &apiv1.ClaimRequest{
				Target: testTargetProto(), MaxMessages: test.max,
				WaitTimeoutMs: test.wait, MaxResponseBytes: test.response,
			}
			got, err := NormalizeClaim(wire)
			if test.wantError && !errors.Is(err, ErrInvalidArgument) {
				t.Fatalf("Claim 边界应以参数错误拒绝: %v", err)
			}
			if !test.wantError {
				if err != nil {
					t.Fatalf("Claim 边界应接受: %v", err)
				}
				if got.MaxMessages() != test.max || uint32(got.WaitTimeout().Milliseconds()) != test.wait || got.MaxResponseBytes() != test.response {
					t.Fatalf("Claim 规范值不匹配: %#v", got)
				}
			}
		})
	}
}

func TestValidateTargetRejectsInvalidScopeUIDs(t *testing.T) {
	mutations := []struct {
		name string
		edit func(*apiv1.QueueTarget)
	}{
		{name: "cluster空", edit: func(target *apiv1.QueueTarget) { target.ClusterUid = "" }},
		{name: "queue空", edit: func(target *apiv1.QueueTarget) { target.QueueUid = "" }},
		{name: "partition空", edit: func(target *apiv1.QueueTarget) { target.PartitionUid = "" }},
		{name: "cluster非法UTF8", edit: func(target *apiv1.QueueTarget) { target.ClusterUid = string([]byte{0xff}) }},
		{name: "queue超过128字节", edit: func(target *apiv1.QueueTarget) { target.QueueUid = strings.Repeat("q", 129) }},
		{name: "partition控制符", edit: func(target *apiv1.QueueTarget) { target.PartitionUid = "part\nition" }},
		{name: "cluster首尾空格", edit: func(target *apiv1.QueueTarget) { target.ClusterUid = " cluster " }},
	}
	for _, mutation := range mutations {
		t.Run(mutation.name, func(t *testing.T) {
			target := testTargetProto()
			mutation.edit(target)
			if _, err := validateTarget(target); !errors.Is(err, ErrInvalidArgument) {
				t.Fatalf("错误 scope UID 应拒绝: %v", err)
			}
		})
	}
	valid := testTargetProto()
	valid.ClusterUid = strings.Repeat("é", 64)
	if _, err := validateTarget(valid); err != nil {
		t.Fatalf("128字节合法 UTF-8 UID 应接受: %v", err)
	}
}

func TestSettlementOperationBoundaries(t *testing.T) {
	for _, test := range []struct {
		name string
		call func(token []byte, revision uint64, generation uint64) (Settlement, error)
	}{
		{name: "ACK", call: func(token []byte, _ uint64, generation uint64) (Settlement, error) {
			wire := testACKRequest(testTargetProto(), token)
			wire.Generation = generation
			return NormalizeACK(wire)
		}},
		{name: "Renew", call: func(token []byte, revision uint64, generation uint64) (Settlement, error) {
			wire := testRenewRequest(testTargetProto(), token)
			wire.ExpectedRevision = revision
			wire.Generation = generation
			return NormalizeRenew(wire)
		}},
		{name: "NACK", call: func(token []byte, revision uint64, generation uint64) (Settlement, error) {
			wire := testNACKRequest(testTargetProto(), token)
			wire.ExpectedRevision = revision
			wire.Generation = generation
			return NormalizeNACK(wire)
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			if _, err := test.call(make([]byte, 31), 1, 0); !errors.Is(err, ErrInvalidArgument) {
				t.Fatalf("31字节 token 应拒绝: %v", err)
			}
			if _, err := test.call(make([]byte, 33), 1, 0); !errors.Is(err, ErrInvalidArgument) {
				t.Fatalf("33字节 token 应拒绝: %v", err)
			}
			if _, err := test.call(make([]byte, 32), 0, 0); test.name != "ACK" && !errors.Is(err, ErrInvalidArgument) {
				t.Fatalf("revision=0 应拒绝: %v", err)
			}
			if _, err := test.call(make([]byte, 32), 1, 0); err != nil {
				t.Fatalf("generation=0 和有效 revision 应接受: %v", err)
			}
		})
	}
}

func TestNormalizeNACKDispositionAndReasonBoundaries(t *testing.T) {
	for _, disposition := range []struct {
		value apiv1.Disposition
		want  SettlementKind
	}{
		{value: apiv1.Disposition_DISPOSITION_RETRYABLE, want: SettlementNACKRetryable},
		{value: apiv1.Disposition_DISPOSITION_PERMANENT, want: SettlementNACKPermanent},
	} {
		wire := testNACKRequest(testTargetProto(), make([]byte, 32))
		wire.Disposition = disposition.value
		got, err := NormalizeNACK(wire)
		if err != nil || got.Kind() != disposition.want {
			t.Fatalf("合法 disposition %v 未保留语义: got=%v err=%v", disposition.value, got.Kind(), err)
		}
	}
	for _, disposition := range []apiv1.Disposition{apiv1.Disposition_DISPOSITION_UNSPECIFIED, apiv1.Disposition(99)} {
		wire := testNACKRequest(testTargetProto(), make([]byte, 32))
		wire.Disposition = disposition
		if _, err := NormalizeNACK(wire); err == nil {
			t.Fatalf("非法 disposition %v 必须拒绝", disposition)
		}
	}
	for _, reason := range []struct {
		length  int
		wantErr bool
	}{{length: 1024}, {length: 1025, wantErr: true}} {
		wire := testNACKRequest(testTargetProto(), make([]byte, 32))
		wire.Reason = strings.Repeat("r", reason.length)
		_, err := NormalizeNACK(wire)
		if reason.wantErr && !errors.Is(err, ErrInvalidArgument) {
			t.Fatalf("1025字节 reason 应拒绝: %v", err)
		}
		if !reason.wantErr && err != nil {
			t.Fatalf("1024字节 reason 应接受: %v", err)
		}
	}
}

func TestSettlementBatchesEnforceCountScopeAndAllOrNothing(t *testing.T) {
	tests := []struct {
		name string
		call func(int) ([]Settlement, error)
	}{
		{name: "ACK", call: func(count int) ([]Settlement, error) { return NormalizeACKBatch(testACKBatch(count)) }},
		{name: "Renew", call: func(count int) ([]Settlement, error) { return NormalizeRenewBatch(testRenewBatch(count)) }},
		{name: "NACK", call: func(count int) ([]Settlement, error) { return NormalizeNACKBatch(testNACKBatch(count)) }},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			for _, count := range []int{0, 1, 32, 33} {
				got, err := test.call(count)
				valid := count == 1 || count == 32
				if valid && (err != nil || len(got) != count) {
					t.Fatalf("批次大小 %d 应接受完整结果: len=%d err=%v", count, len(got), err)
				}
				if !valid && (!errors.Is(err, ErrInvalidArgument) || got != nil) {
					t.Fatalf("批次大小 %d 应整批拒绝且无输出: len=%d err=%v", count, len(got), err)
				}
			}
		})
	}

	// 三类批次都逐项检查四个 scope 字段，末项失败时必须不返回部分结果。
	scopeCalls := []struct {
		name string
		call func(func(*apiv1.QueueTarget)) ([]Settlement, error)
	}{
		{name: "ACK", call: func(edit func(*apiv1.QueueTarget)) ([]Settlement, error) {
			batch := testACKBatch(2)
			edit(batch.Items[1].Target)
			return NormalizeACKBatch(batch)
		}},
		{name: "Renew", call: func(edit func(*apiv1.QueueTarget)) ([]Settlement, error) {
			batch := testRenewBatch(2)
			edit(batch.Items[1].Target)
			return NormalizeRenewBatch(batch)
		}},
		{name: "NACK", call: func(edit func(*apiv1.QueueTarget)) ([]Settlement, error) {
			batch := testNACKBatch(2)
			edit(batch.Items[1].Target)
			return NormalizeNACKBatch(batch)
		}},
	}
	for _, change := range []struct {
		name string
		edit func(*apiv1.QueueTarget)
	}{
		{name: "cluster", edit: func(target *apiv1.QueueTarget) { target.ClusterUid = "other" }},
		{name: "queue", edit: func(target *apiv1.QueueTarget) { target.QueueUid = "other" }},
		{name: "partition", edit: func(target *apiv1.QueueTarget) { target.PartitionUid = "other" }},
		{name: "placement epoch", edit: func(target *apiv1.QueueTarget) { target.PlacementEpoch++ }},
	} {
		for _, scopeCall := range scopeCalls {
			t.Run(scopeCall.name+" scope mismatch "+change.name, func(t *testing.T) {
				got, err := scopeCall.call(change.edit)
				if !errors.Is(err, ErrInvalidArgument) || got != nil {
					t.Fatalf("不同 scope 必须整批拒绝且无部分结果: len=%d err=%v", len(got), err)
				}
			})
		}
	}
	for _, scopeCall := range []struct {
		name string
		call func() ([]Settlement, error)
	}{
		{name: "ACK", call: func() ([]Settlement, error) {
			batch := testACKBatch(2)
			batch.Items[1].RawToken = make([]byte, 31)
			return NormalizeACKBatch(batch)
		}},
		{name: "Renew", call: func() ([]Settlement, error) {
			batch := testRenewBatch(2)
			batch.Items[1].RawToken = make([]byte, 31)
			return NormalizeRenewBatch(batch)
		}},
		{name: "NACK", call: func() ([]Settlement, error) {
			batch := testNACKBatch(2)
			batch.Items[1].RawToken = make([]byte, 31)
			return NormalizeNACKBatch(batch)
		}},
	} {
		got, err := scopeCall.call()
		if !errors.Is(err, ErrInvalidArgument) || got != nil {
			t.Fatalf("%s末项无效时必须返回 nil: len=%d err=%v", scopeCall.name, len(got), err)
		}
	}
}

func testACKRequest(target *apiv1.QueueTarget, token []byte) *apiv1.ACKRequest {
	return &apiv1.ACKRequest{Target: target, EntryId: testEntryID(), RawToken: token}
}

func testRenewRequest(target *apiv1.QueueTarget, token []byte) *apiv1.RenewRequest {
	return &apiv1.RenewRequest{Target: target, EntryId: testEntryID(), RawToken: token, ExpectedRevision: 1}
}

func testNACKRequest(target *apiv1.QueueTarget, token []byte) *apiv1.NACKRequest {
	return &apiv1.NACKRequest{Target: target, EntryId: testEntryID(), RawToken: token, ExpectedRevision: 1, Disposition: apiv1.Disposition_DISPOSITION_RETRYABLE}
}

func testEntryID() *apiv1.EntryID {
	return &apiv1.EntryID{PartitionUid: "partition", Position: &apiv1.Position{Index: 1}}
}

func testACKBatch(count int) *apiv1.ACKBatchRequest {
	items := make([]*apiv1.ACKRequest, count)
	for i := range items {
		items[i] = testACKRequest(testTargetProto(), make([]byte, 32))
	}
	return &apiv1.ACKBatchRequest{Items: items}
}

func testRenewBatch(count int) *apiv1.RenewBatchRequest {
	items := make([]*apiv1.RenewRequest, count)
	for i := range items {
		items[i] = testRenewRequest(testTargetProto(), make([]byte, 32))
	}
	return &apiv1.RenewBatchRequest{Items: items}
}

func testNACKBatch(count int) *apiv1.NACKBatchRequest {
	items := make([]*apiv1.NACKRequest, count)
	for i := range items {
		items[i] = testNACKRequest(testTargetProto(), make([]byte, 32))
	}
	return &apiv1.NACKBatchRequest{Items: items}
}
