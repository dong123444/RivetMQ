package apicontract

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

func wireTestTarget() *apiv1.QueueTarget {
	return &apiv1.QueueTarget{ClusterUid: "cluster", QueueUid: "queue", PartitionUid: "partition", PlacementEpoch: 1}
}

func wireTestPublish(id string) *apiv1.PublishRequest {
	return &apiv1.PublishRequest{
		Target: wireTestTarget(),
		Envelope: &apiv1.MessageEnvelope{
			MessageId: id,
			Headers:   []*apiv1.Header{{Key: "kind", Value: "event"}},
			Body:      []byte("payload"),
		},
	}
}

func wireTestACK(index uint64) *apiv1.ACKRequest {
	return &apiv1.ACKRequest{
		Target:   wireTestTarget(),
		EntryId:  &apiv1.EntryID{PartitionUid: "partition", Position: &apiv1.Position{Index: index}},
		RawToken: bytes.Repeat([]byte{0x7A}, 32),
	}
}

func wireTestEnvelopeAtSize(t *testing.T, target int) (*apiv1.MessageEnvelope, []byte) {
	t.Helper()
	message := &apiv1.MessageEnvelope{
		MessageId: "wire-boundary",
		Headers:   []*apiv1.Header{{Key: "content", Value: "event"}},
	}
	bodyLength := target
	for attempt := 0; attempt < 8; attempt++ {
		if bodyLength < 0 {
			t.Fatalf("编码长度目标过小：%d", target)
		}
		message.Body = make([]byte, bodyLength)
		encoded, err := proto.Marshal(message)
		if err != nil {
			t.Fatalf("信封编码失败：%v", err)
		}
		delta := target - len(encoded)
		if delta == 0 {
			return message, encoded
		}
		bodyLength += delta
	}
	t.Fatalf("无法将信封 Marshal 长度调至 %d 字节", target)
	return nil, nil
}

func wireTestClaimResponseAtSize(t *testing.T, target int) (*apiv1.ClaimResponse, []byte) {
	t.Helper()
	response := &apiv1.ClaimResponse{
		Result: &apiv1.OperationResult{
			Code:            apiv1.ResultCode_RESULT_CODE_APPLIED,
			Target:          wireTestTarget(),
			AppliedPosition: &apiv1.Position{Index: 17, Ordinal: 1},
		},
		Deliveries: []*apiv1.Delivery{
			{
				EntryId:       &apiv1.EntryID{PartitionUid: "partition", Position: &apiv1.Position{Index: 17, Ordinal: 1}},
				Envelope:      &apiv1.MessageEnvelope{MessageId: "claim-1", Headers: []*apiv1.Header{{Key: "kind", Value: "invoice"}}},
				Generation:    2,
				DeliveryCount: 3,
				RawToken:      bytes.Repeat([]byte{0xA1}, 32),
				LeaseRevision: 4,
			},
			{
				EntryId:       &apiv1.EntryID{PartitionUid: "partition", Position: &apiv1.Position{Index: 18}},
				Envelope:      &apiv1.MessageEnvelope{MessageId: "claim-2", Headers: []*apiv1.Header{{Key: "tenant", Value: "warehouse"}}},
				Generation:    1,
				DeliveryCount: 1,
				RawToken:      bytes.Repeat([]byte{0xB2}, 32),
				LeaseRevision: 1,
			},
		},
	}
	bodyLength := target
	for attempt := 0; attempt < 8; attempt++ {
		if bodyLength < 0 {
			t.Fatalf("ClaimResponse 编码长度目标过小：%d", target)
		}
		response.Deliveries[0].Envelope.Body = make([]byte, bodyLength)
		encoded, err := proto.Marshal(response)
		if err != nil {
			t.Fatalf("ClaimResponse 编码失败：%v", err)
		}
		delta := target - len(encoded)
		if delta == 0 {
			return response, encoded
		}
		bodyLength += delta
	}
	t.Fatalf("无法将 ClaimResponse Marshal 长度调至 %d 字节", target)
	return nil, nil
}

func TestWireEnvelopeBudgetUsesCompleteMarshalLength(t *testing.T) {
	limit := int(DefaultMaxMessageBytes)
	for _, size := range []int{limit - 1, limit, limit + 1} {
		t.Run(fmt.Sprintf("size_%d", size), func(t *testing.T) {
			wire, encoded := wireTestEnvelopeAtSize(t, size)
			if len(encoded) != size || proto.Size(wire) != size {
				t.Fatalf("真实编码长度=%d proto.Size=%d，期望=%d", len(encoded), proto.Size(wire), size)
			}
			_, err := NormalizeEnvelope(wire, DefaultMaxMessageBytes)
			if size <= limit && err != nil {
				t.Fatalf("边界内完整信封应通过：%v", err)
			}
			if size == limit+1 && !errors.Is(err, ErrBudgetExceeded) {
				t.Fatalf("limit+1 完整信封应超预算：%v", err)
			}
		})
	}
}

func TestWireEnvelopeBudgetCountsMetadataWithoutBody(t *testing.T) {
	headers := make([]*apiv1.Header, 0, 64)
	for i := 0; i < 64; i++ {
		headers = append(headers, &apiv1.Header{Key: fmt.Sprintf("h-%02d", i), Value: strings.Repeat("v", 40)})
	}
	wire := &apiv1.MessageEnvelope{MessageId: "metadata-only", Headers: headers}
	encoded, err := proto.Marshal(wire)
	if err != nil {
		t.Fatal(err)
	}
	if len(wire.Body) != 0 || len(encoded) <= 512 {
		t.Fatalf("夹具必须只靠 metadata 超过预算：body=%d wire=%d", len(wire.Body), len(encoded))
	}
	if _, err := NormalizeEnvelope(wire, 512); !errors.Is(err, ErrBudgetExceeded) {
		t.Fatalf("metadata-only 超限必须拒绝：%v", err)
	}
}

func TestWireClaimResponseBudgetUsesCompleteMarshalLength(t *testing.T) {
	limit := MaxClaimResponseBytes
	for _, size := range []int{limit - 1, limit, limit + 1} {
		t.Run(fmt.Sprintf("size_%d", size), func(t *testing.T) {
			response, encoded := wireTestClaimResponseAtSize(t, size)
			if len(encoded) != size || proto.Size(response) != size {
				t.Fatalf("真实编码长度=%d proto.Size=%d，期望=%d", len(encoded), proto.Size(response), size)
			}
			got, err := ClaimResponseSize(response)
			if err != nil || got != uint64(len(encoded)) {
				t.Fatalf("预算大小=%d, err=%v, wire=%d", got, err, len(encoded))
			}
			// 这项预算测试只覆盖完整编码长度，不验证或创建 lease 状态。
			err = ValidateClaimResponseBudget(response, MaxClaimResponseBytes)
			if size <= limit && err != nil {
				t.Fatalf("边界内完整 ClaimResponse 应通过：%v", err)
			}
			if size == limit+1 && !errors.Is(err, ErrBudgetExceeded) {
				t.Fatalf("limit+1 完整 ClaimResponse 应超预算：%v", err)
			}
		})
	}
}

func TestPartitionIndexMatchesIndependentGoldenVectors(t *testing.T) {
	tests := []struct {
		messageID  string
		routingKey string
		count      uint32
		want       uint32
	}{
		{messageID: "m", count: 3, want: 2},
		{messageID: "消息", count: 3, want: 1},
		{messageID: "other", routingKey: "订单-42", count: 16, want: 5},
		{messageID: "a", count: 1024, want: 458},
	}
	for _, test := range tests {
		got, err := PartitionIndex(test.messageID, test.routingKey, test.count)
		if err != nil || got != test.want {
			t.Errorf("PartitionIndex(%q,%q,%d)=%d, err=%v, want=%d", test.messageID, test.routingKey, test.count, got, err, test.want)
		}
	}
}

func TestNormalizedPublishAndSettlementDoNotAliasInputOrAccessors(t *testing.T) {
	wire := wireTestPublish("alias-test")
	wire.Envelope.Body = []byte("original-body")
	wire.Envelope.Headers[0].Value = "original-header"
	got, err := NormalizePublish(wire, DefaultMaxMessageBytes)
	if err != nil {
		t.Fatal(err)
	}
	wire.Envelope.Body[0] = 'X'
	wire.Envelope.Headers[0].Value = "mutated-input"
	if body := got.Envelope().Proto().GetBody(); string(body) != "original-body" {
		t.Fatalf("Publish 输入 body 被别名修改：%q", body)
	}
	if value := got.Envelope().Proto().GetHeaders()[0].GetValue(); value != "original-header" {
		t.Fatalf("Publish 输入 header 被别名修改：%q", value)
	}
	returned := got.Envelope().Proto()
	returned.Body[0] = 'Y'
	returned.Headers[0].Value = "mutated-accessor"
	internal := got.Envelope().Envelope()
	if string(internal.Body) != "original-body" || internal.Metadata.Headers[0].Value != "original-header" {
		t.Fatalf("Publish accessor 返回别名：body=%q header=%q", internal.Body, internal.Metadata.Headers[0].Value)
	}
	internal.Body[0] = 'Z'
	internal.Metadata.Headers[0].Value = "mutated-internal-accessor"
	if again := got.Envelope().Proto(); string(again.Body) != "original-body" || again.Headers[0].Value != "original-header" {
		t.Fatal("Envelope accessor 返回了可修改的内部别名")
	}

	token := bytes.Repeat([]byte{0xD4}, 32)
	settlementWire := wireTestACK(19)
	settlementWire.RawToken = token
	settlement, err := NormalizeACK(settlementWire)
	if err != nil {
		t.Fatal(err)
	}
	token[0] = 0
	settlementWire.RawToken[1] = 0
	if gotToken := settlement.Token(); gotToken[0] != 0xD4 || gotToken[1] != 0xD4 {
		t.Fatalf("Settlement 与输入 token 发生别名：%x", gotToken[:2])
	}
	accessorToken := settlement.Token()
	accessorToken[0] = 0
	if gotToken := settlement.Token(); gotToken[0] != 0xD4 {
		t.Fatalf("Settlement.Token 返回了内部别名：%x", gotToken[:2])
	}
}

func TestPrivateFormattingAndJSONRedactBodyTokenAndReason(t *testing.T) {
	bodySentinel := "BODY_SENTINEL_wire_3db8"
	tokenSentinel := append([]byte("TOKEN_SENTINEL_"), []byte(strings.Repeat("k", 17))...)
	reasonSentinel := "REASON_SENTINEL_wire_a17c"
	if len(tokenSentinel) != 32 {
		t.Fatalf("token 脱敏哨兵长度=%d", len(tokenSentinel))
	}
	publishWire := wireTestPublish("redaction-test")
	publishWire.Envelope.Body = []byte(bodySentinel)
	publish, err := NormalizePublish(publishWire, DefaultMaxMessageBytes)
	if err != nil {
		t.Fatal(err)
	}
	nackWire := &apiv1.NACKRequest{
		Target: wireTestTarget(), EntryId: &apiv1.EntryID{PartitionUid: "partition", Position: &apiv1.Position{Index: 2}},
		Generation: 1, RawToken: tokenSentinel, ExpectedRevision: 1,
		Disposition: apiv1.Disposition_DISPOSITION_RETRYABLE, Reason: reasonSentinel,
	}
	settlement, err := NormalizeNACK(nackWire)
	if err != nil {
		t.Fatal(err)
	}
	values := []any{publish.Envelope(), publish, settlement}
	var output strings.Builder
	for _, value := range values {
		output.WriteString(fmt.Sprintf("%v|%+v|%#v|", value, value, value))
		encoded, err := json.Marshal(value)
		if err != nil {
			t.Fatalf("JSON 格式化 %T 失败：%v", value, err)
		}
		output.Write(encoded)
		output.WriteByte('|')
	}
	for _, sentinel := range []string{bodySentinel, string(tokenSentinel), reasonSentinel} {
		if strings.Contains(output.String(), sentinel) {
			t.Fatalf("私有值格式化泄漏哨兵 %q：%s", sentinel, output.String())
		}
	}
}

func TestWriteNormalizationRejectsNestedUnknownAndUnknownEnum(t *testing.T) {
	wire := wireTestPublish("nested-unknown")
	wire.Envelope.ProtoReflect().SetUnknown([]byte{0x98, 0x06, 0x01})
	if _, err := NormalizePublish(wire, DefaultMaxMessageBytes); !errors.Is(err, ErrProtocol) {
		t.Fatalf("嵌套 unknown field 必须作为协议错误拒绝：%v", err)
	}

	nack := &apiv1.NACKRequest{
		Target: wireTestTarget(), EntryId: &apiv1.EntryID{PartitionUid: "partition", Position: &apiv1.Position{Index: 3}},
		RawToken: bytes.Repeat([]byte{0xA5}, 32), ExpectedRevision: 1, Disposition: apiv1.Disposition(77),
	}
	if _, err := NormalizeNACK(nack); !errors.Is(err, ErrProtocol) {
		t.Fatalf("非零未知 enum 必须作为协议错误拒绝：%v", err)
	}
}

func TestDiscoveryDescriptorUsesFieldWhitelistWithoutGenericSecurityPayload(t *testing.T) {
	allowed := map[protoreflect.FullName]map[protoreflect.Name]bool{
		"rivetmq.api.v1.DescribeClusterRequest":   {"cluster_uid": true},
		"rivetmq.api.v1.DescribeQueueRequest":     {"cluster_uid": true, "queue_uid": true, "name": true},
		"rivetmq.api.v1.NodeEndpoint":             {"node_uid": true, "client": true, "admin": true, "raft": true, "declared_state": true, "revision": true, "attributes": true},
		"rivetmq.api.v1.NodeAttributes":           {"controller": true, "data": true, "fault_domain": true, "source": true},
		"rivetmq.api.v1.Replica":                  {"node_uid": true, "replica_id": true},
		"rivetmq.api.v1.LeaderHint":               {"node_uid": true, "client_endpoint": true, "observed_term": true},
		"rivetmq.api.v1.PartitionDescription":     {"partition_uid": true, "owner_group_uid": true, "placement_epoch": true, "desired_state": true, "desired_replicas": true, "actual_voters": true, "actual_learners": true, "actual_outgoing_voters": true, "observation": true, "leader_hint": true, "partition_index": true},
		"rivetmq.api.v1.DescribeClusterResponse":  {"cluster_uid": true, "meta_group_uid": true, "nodes": true, "observation": true, "meta_leader_node_uid": true, "meta_leader_admin_endpoint": true, "meta_leader_term": true},
		"rivetmq.api.v1.DescribeQueueResponse":    {"cluster_uid": true, "queue_uid": true, "name": true, "definition_revision": true, "lifecycle_epoch": true, "declared_mode": true, "rf": true, "partitions": true, "nodes": true, "observation": true},
		"rivetmq.api.v1.TerminalSummary":          {"owner_group_uid": true, "sequence": true, "entry_id": true, "generation": true, "state": true, "source_position": true, "first_result": true},
		"rivetmq.api.v1.AuditSummary":             {"audit_id": true, "sequence": true, "principal": true, "reason": true, "operation": true, "entry_id": true, "generation": true, "before_state": true, "after_state": true, "target_found": true, "result": true},
		"rivetmq.api.v1.AdminActionSummary":       {"owner_group_uid": true, "action_id": true, "sequence": true, "audit_id": true, "audit_sequence": true, "first_result": true},
		"rivetmq.api.v1.GetTaskRequest":           {"target": true, "consistency": true, "entry_id": true},
		"rivetmq.api.v1.GetTaskResponse":          {"target": true, "observation": true, "outcome": true, "task": true, "page": true, "required_bytes": true},
		"rivetmq.api.v1.LookupMessageIDsRequest":  {"target": true, "consistency": true, "message_id": true, "limit": true, "cursor": true},
		"rivetmq.api.v1.LookupMessageIDsResponse": {"target": true, "observation": true, "outcome": true, "items": true, "page": true, "required_bytes": true},
		"rivetmq.api.v1.ListTerminalRequest":      {"target": true, "consistency": true, "after_sequence": true, "limit": true, "cursor": true},
		"rivetmq.api.v1.ListTerminalResponse":     {"target": true, "observation": true, "outcome": true, "items": true, "page": true, "required_bytes": true},
		"rivetmq.api.v1.ListAuditRequest":         {"target": true, "consistency": true, "after_sequence": true, "limit": true, "cursor": true},
		"rivetmq.api.v1.ListAuditResponse":        {"target": true, "observation": true, "outcome": true, "items": true, "page": true, "required_bytes": true},
		"rivetmq.api.v1.GetAdminActionRequest":    {"target": true, "consistency": true, "action_id": true},
		"rivetmq.api.v1.GetAdminActionResponse":   {"target": true, "observation": true, "outcome": true, "action": true, "page": true, "required_bytes": true},
		"rivetmq.api.v1.OperationExecution":       {"revision": true, "phase": true, "completed": true},
		"rivetmq.api.v1.OperationView":            {"cluster_uid": true, "meta_group_uid": true, "operation_id": true, "kind": true, "source": true, "first_result": true, "execution_availability": true, "execution": true},
		"rivetmq.api.v1.GetOperationRequest":      {"cluster_uid": true, "operation_id": true},
		"rivetmq.api.v1.GetOperationResponse":     {"cluster_uid": true, "meta_group_uid": true, "operation_id": true, "observation": true, "outcome": true, "operation": true},
	}
	messages := apiv1.File_api_rivetmq_api_v1_admin_proto.Messages()
	if messages.Len() < len(allowed) {
		t.Fatalf("Admin descriptor 消息数=%d，已有发现 DTO 白名单数=%d", messages.Len(), len(allowed))
	}
	for i := 0; i < messages.Len(); i++ {
		message := messages.Get(i)
		fields, ok := allowed[message.FullName()]
		if !ok {
			// 新增管理和状态 DTO 由单独的 typed schema 测试锁定字段类型。
			for j := 0; j < message.Fields().Len(); j++ {
				field := message.Fields().Get(j)
				switch field.Name() {
				case "payload", "read_value", "auth_snapshot", "credential_secret_hash", "signature_material", "control_payload", "token", "secret":
					t.Errorf("新 Admin DTO 含通用或敏感字段 %s.%s", message.FullName(), field.Name())
				}
			}
			continue
		}
		for j := 0; j < message.Fields().Len(); j++ {
			field := message.Fields().Get(j)
			if !fields[field.Name()] {
				t.Errorf("%s.%s 不在发现 DTO 字段白名单中", message.FullName(), field.Name())
			}
			delete(fields, field.Name())
			switch field.Name() {
			case "payload", "read_value", "auth_snapshot", "credential_secret_hash", "signature_material", "control_payload":
				t.Errorf("发现响应含通用或敏感 payload 字段 %s.%s", message.FullName(), field.Name())
			}
		}
		for missing := range fields {
			t.Errorf("%s 缺少白名单字段 %s", message.FullName(), missing)
		}
	}
}

func TestPublishAndSettlementBatchBoundsAreAllOrNothing(t *testing.T) {
	for _, size := range []int{1, MaxBatchMessages} {
		batch := &apiv1.PublishBatchRequest{Items: make([]*apiv1.PublishRequest, size)}
		for i := range batch.Items {
			batch.Items[i] = wireTestPublish(fmt.Sprintf("batch-%d", i))
		}
		got, err := NormalizePublishBatch(batch, DefaultMaxMessageBytes)
		if err != nil || len(got) != size {
			t.Fatalf("PublishBatch size=%d: got=%d err=%v", size, len(got), err)
		}
		settlements := &apiv1.ACKBatchRequest{Items: make([]*apiv1.ACKRequest, size)}
		for i := range settlements.Items {
			settlements.Items[i] = wireTestACK(uint64(i + 1))
		}
		settled, err := NormalizeACKBatch(settlements)
		if err != nil || len(settled) != size {
			t.Fatalf("ACKBatch size=%d: got=%d err=%v", size, len(settled), err)
		}
	}

	for _, size := range []int{0, MaxBatchMessages + 1} {
		publishBatch := &apiv1.PublishBatchRequest{Items: make([]*apiv1.PublishRequest, size)}
		for i := range publishBatch.Items {
			publishBatch.Items[i] = wireTestPublish(fmt.Sprintf("bad-bound-%d", i))
		}
		if got, err := NormalizePublishBatch(publishBatch, DefaultMaxMessageBytes); !errors.Is(err, ErrInvalidArgument) || got != nil {
			t.Fatalf("PublishBatch size=%d 必须整批拒绝且无部分输出：len=%d err=%v", size, len(got), err)
		}
		ackBatch := &apiv1.ACKBatchRequest{Items: make([]*apiv1.ACKRequest, size)}
		for i := range ackBatch.Items {
			ackBatch.Items[i] = wireTestACK(uint64(i + 1))
		}
		if got, err := NormalizeACKBatch(ackBatch); !errors.Is(err, ErrInvalidArgument) || got != nil {
			t.Fatalf("ACKBatch size=%d 必须整批拒绝且无部分输出：len=%d err=%v", size, len(got), err)
		}
	}

	publishBatch := &apiv1.PublishBatchRequest{Items: make([]*apiv1.PublishRequest, MaxBatchMessages)}
	ackBatch := &apiv1.ACKBatchRequest{Items: make([]*apiv1.ACKRequest, MaxBatchMessages)}
	for i := 0; i < MaxBatchMessages; i++ {
		publishBatch.Items[i] = wireTestPublish(fmt.Sprintf("valid-%d", i))
		ackBatch.Items[i] = wireTestACK(uint64(i + 1))
	}
	publishBatch.Items[MaxBatchMessages-1].Envelope.MessageId = ""
	ackBatch.Items[MaxBatchMessages-1].RawToken = bytes.Repeat([]byte{0}, 31)
	if got, err := NormalizePublishBatch(publishBatch, DefaultMaxMessageBytes); !errors.Is(err, ErrInvalidArgument) || got != nil {
		t.Fatalf("最后一条 Publish 无效时必须 nil 输出：len=%d err=%v", len(got), err)
	}
	if got, err := NormalizeACKBatch(ackBatch); !errors.Is(err, ErrInvalidArgument) || got != nil {
		t.Fatalf("最后一条 ACK 无效时必须 nil 输出：len=%d err=%v", len(got), err)
	}
}

func TestWireRoundTripRetainsUnknownFieldThenWriteNormalizationRejects(t *testing.T) {
	wire := wireTestPublish("unknown-roundtrip")
	wire.Envelope.ProtoReflect().SetUnknown([]byte{0xA0, 0x06, 0x01}) // 字段号100，varint值1
	encoded, err := proto.Marshal(wire)
	if err != nil {
		t.Fatal(err)
	}
	var decoded apiv1.PublishRequest
	if err := proto.Unmarshal(encoded, &decoded); err != nil {
		t.Fatal(err)
	}
	if got := decoded.GetEnvelope().ProtoReflect().GetUnknown(); len(got) == 0 {
		t.Fatal("protobuf roundtrip 未保留嵌套 unknown field")
	}
	if _, err := NormalizePublish(&decoded, DefaultMaxMessageBytes); !errors.Is(err, ErrProtocol) {
		t.Fatalf("roundtrip 后的写请求必须拒绝 unknown field：%v", err)
	}
}
