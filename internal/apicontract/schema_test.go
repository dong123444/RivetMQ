package apicontract

import (
	"testing"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	raftcmdv1 "github.com/dong123444/RivetMQ/api/rivetmq/raftcmd/v1"
	"google.golang.org/protobuf/reflect/protoreflect"
)

type schemaField struct {
	name        protoreflect.Name
	number      protoreflect.FieldNumber
	kind        protoreflect.Kind
	repeated    bool
	messageType protoreflect.FullName
}

func scalar(name string, number protoreflect.FieldNumber, kind protoreflect.Kind) schemaField {
	return schemaField{name: protoreflect.Name(name), number: number, kind: kind}
}

func repeatedScalar(name string, number protoreflect.FieldNumber, kind protoreflect.Kind) schemaField {
	return schemaField{name: protoreflect.Name(name), number: number, kind: kind, repeated: true}
}

func enumField(name string, number protoreflect.FieldNumber, enumType string) schemaField {
	return schemaField{name: protoreflect.Name(name), number: number, kind: protoreflect.EnumKind, messageType: protoreflect.FullName("rivetmq.api.v1." + enumType)}
}

func messageField(name string, number protoreflect.FieldNumber, messageType string, repeated bool) schemaField {
	return schemaField{name: protoreflect.Name(name), number: number, kind: protoreflect.MessageKind, repeated: repeated, messageType: protoreflect.FullName("rivetmq.api.v1." + messageType)}
}

func messageFieldIn(packageName, name string, number protoreflect.FieldNumber, messageType string, repeated bool) schemaField {
	return schemaField{name: protoreflect.Name(name), number: number, kind: protoreflect.MessageKind, repeated: repeated, messageType: protoreflect.FullName(packageName + "." + messageType)}
}

func assertMessageSchema(t *testing.T, file protoreflect.FileDescriptor, name protoreflect.Name, expected []schemaField) {
	t.Helper()
	message := file.Messages().ByName(name)
	if message == nil {
		t.Fatalf("descriptor 缺少消息 %s.%s", file.Package(), name)
	}
	if message.Fields().Len() != len(expected) {
		t.Errorf("%s 字段数=%d，期望=%d", message.FullName(), message.Fields().Len(), len(expected))
	}
	byName := make(map[protoreflect.Name]schemaField, len(expected))
	for _, field := range expected {
		if _, duplicate := byName[field.name]; duplicate {
			t.Fatalf("测试期望表重复字段 %s.%s", message.FullName(), field.name)
		}
		byName[field.name] = field
	}
	for i := 0; i < message.Fields().Len(); i++ {
		actual := message.Fields().Get(i)
		want, ok := byName[actual.Name()]
		if !ok {
			t.Errorf("%s 出现未批准字段 %s", message.FullName(), actual.Name())
			continue
		}
		if actual.Number() != want.number {
			t.Errorf("%s.%s 编号=%d，期望=%d", message.FullName(), actual.Name(), actual.Number(), want.number)
		}
		if actual.Kind() != want.kind {
			t.Errorf("%s.%s 类型=%s，期望=%s", message.FullName(), actual.Name(), actual.Kind(), want.kind)
		}
		if actual.IsList() != want.repeated {
			t.Errorf("%s.%s repeated=%t，期望=%t", message.FullName(), actual.Name(), actual.IsList(), want.repeated)
		}
		if want.messageType != "" {
			var got protoreflect.FullName
			if want.kind == protoreflect.MessageKind {
				got = actual.Message().FullName()
			} else if want.kind == protoreflect.EnumKind {
				got = actual.Enum().FullName()
			}
			if got != want.messageType {
				t.Errorf("%s.%s 类型名=%s，期望=%s", message.FullName(), actual.Name(), got, want.messageType)
			}
		}
		delete(byName, actual.Name())
	}
	for missing := range byName {
		t.Errorf("%s 缺少字段 %s", message.FullName(), missing)
	}
}

func assertEnumSchema(t *testing.T, file protoreflect.FileDescriptor, name protoreflect.Name, expected map[protoreflect.Name]protoreflect.EnumNumber) {
	t.Helper()
	enum := file.Enums().ByName(name)
	if enum == nil {
		t.Fatalf("descriptor 缺少 enum %s.%s", file.Package(), name)
	}
	if enum.Values().Len() != len(expected) {
		t.Errorf("%s 值数=%d，期望=%d", enum.FullName(), enum.Values().Len(), len(expected))
	}
	seen := make(map[protoreflect.Name]bool, len(expected))
	for i := 0; i < enum.Values().Len(); i++ {
		value := enum.Values().Get(i)
		want, ok := expected[value.Name()]
		if !ok {
			t.Errorf("%s 出现未批准值 %s=%d", enum.FullName(), value.Name(), value.Number())
			continue
		}
		if value.Number() != want {
			t.Errorf("%s.%s=%d，期望=%d", enum.FullName(), value.Name(), value.Number(), want)
		}
		seen[value.Name()] = true
	}
	for value := range expected {
		if !seen[value] {
			t.Errorf("%s 缺少值 %s", enum.FullName(), value)
		}
	}
}

func assertServiceSchema(t *testing.T, file protoreflect.FileDescriptor, name protoreflect.Name, expected map[protoreflect.Name][2]protoreflect.FullName) {
	t.Helper()
	service := file.Services().ByName(name)
	if service == nil {
		t.Fatalf("descriptor 缺少服务 %s.%s", file.Package(), name)
	}
	if service.Methods().Len() != len(expected) {
		t.Errorf("%s 方法数=%d，期望=%d", service.FullName(), service.Methods().Len(), len(expected))
	}
	seen := make(map[protoreflect.Name]bool, len(expected))
	for i := 0; i < service.Methods().Len(); i++ {
		method := service.Methods().Get(i)
		want, ok := expected[method.Name()]
		if !ok {
			t.Errorf("%s 出现未批准方法 %s", service.FullName(), method.Name())
			continue
		}
		if method.Input().FullName() != want[0] || method.Output().FullName() != want[1] {
			t.Errorf("%s.%s 签名=%s -> %s，期望=%s -> %s", service.FullName(), method.Name(), method.Input().FullName(), method.Output().FullName(), want[0], want[1])
		}
		seen[method.Name()] = true
	}
	for method := range expected {
		if !seen[method] {
			t.Errorf("%s 缺少方法 %s", service.FullName(), method)
		}
	}
}

func TestSchemaCommonMessageFields(t *testing.T) {
	file := apiv1.File_api_rivetmq_api_v1_common_proto
	messages := []struct {
		name   protoreflect.Name
		fields []schemaField
	}{
		{"Position", []schemaField{scalar("index", 1, protoreflect.Uint64Kind), scalar("ordinal", 2, protoreflect.Uint32Kind)}},
		{"EntryID", []schemaField{scalar("partition_uid", 1, protoreflect.StringKind), messageField("position", 2, "Position", false)}},
		{"QueueTarget", []schemaField{scalar("cluster_uid", 1, protoreflect.StringKind), scalar("queue_uid", 2, protoreflect.StringKind), scalar("partition_uid", 3, protoreflect.StringKind), scalar("placement_epoch", 4, protoreflect.Uint64Kind)}},
		{"Header", []schemaField{scalar("key", 1, protoreflect.StringKind), scalar("value", 2, protoreflect.StringKind)}},
		{"AuditID", []schemaField{scalar("owner_group_uid", 1, protoreflect.StringKind), messageField("position", 2, "Position", false)}},
		{"Observation", []schemaField{scalar("owner_group_uid", 1, protoreflect.StringKind), scalar("source_node_uid", 2, protoreflect.StringKind), scalar("observed_term", 3, protoreflect.Uint64Kind), scalar("commit_index", 4, protoreflect.Uint64Kind), scalar("applied_index", 5, protoreflect.Uint64Kind), scalar("read_index", 6, protoreflect.Uint64Kind), enumField("consistency", 7, "Consistency"), scalar("meta_group_uid", 8, protoreflect.StringKind)}},
		{"OperationResult", []schemaField{enumField("code", 1, "ResultCode"), messageField("target", 2, "QueueTarget", false), messageField("entry_id", 3, "EntryID", false), scalar("generation", 4, protoreflect.Uint64Kind), scalar("delivery_count", 5, protoreflect.Uint32Kind), scalar("lease_revision", 6, protoreflect.Uint64Kind), scalar("lease_duration_nanos", 7, protoreflect.Uint64Kind), scalar("retry_generation", 8, protoreflect.Uint64Kind), scalar("retry_delay_nanos", 9, protoreflect.Uint64Kind), messageField("applied_position", 10, "Position", false), scalar("action_id", 11, protoreflect.StringKind), messageField("audit_id", 12, "AuditID", false)}},
		{"MessageEnvelope", []schemaField{scalar("message_id", 1, protoreflect.StringKind), scalar("routing_key", 2, protoreflect.StringKind), scalar("content_type", 3, protoreflect.StringKind), scalar("correlation_id", 4, protoreflect.StringKind), scalar("business_version", 5, protoreflect.Uint64Kind), messageField("headers", 6, "Header", true), scalar("body", 7, protoreflect.BytesKind), scalar("produced_at", 8, protoreflect.StringKind), scalar("trace_parent", 9, protoreflect.StringKind), scalar("trace_state", 10, protoreflect.StringKind)}},
		{"MessageMetadata", []schemaField{scalar("message_id", 1, protoreflect.StringKind), scalar("routing_key", 2, protoreflect.StringKind), scalar("content_type", 3, protoreflect.StringKind), scalar("correlation_id", 4, protoreflect.StringKind), scalar("business_version", 5, protoreflect.Uint64Kind), messageField("headers", 6, "Header", true), scalar("produced_at", 7, protoreflect.StringKind), scalar("trace_parent", 8, protoreflect.StringKind), scalar("trace_state", 9, protoreflect.StringKind)}},
		{"TaskSummary", []schemaField{messageField("entry_id", 1, "EntryID", false), messageField("metadata", 2, "MessageMetadata", false), scalar("body_size", 3, protoreflect.Uint64Kind), enumField("state", 4, "TaskState"), scalar("generation", 5, protoreflect.Uint64Kind), scalar("delivery_count", 6, protoreflect.Uint32Kind), messageField("ready_sequence", 7, "Position", false), scalar("lease_revision", 8, protoreflect.Uint64Kind), scalar("lease_duration_nanos", 9, protoreflect.Uint64Kind), scalar("retry_generation", 10, protoreflect.Uint64Kind), scalar("retry_delay_nanos", 11, protoreflect.Uint64Kind), scalar("terminal_sequence", 12, protoreflect.Uint64Kind)}},
		{"QueryPage", []schemaField{scalar("cursor", 1, protoreflect.BytesKind), scalar("last_sequence", 2, protoreflect.Uint64Kind), scalar("pruned_through", 3, protoreflect.Uint64Kind), messageField("pruned_at", 4, "Position", false), scalar("has_more", 5, protoreflect.BoolKind)}},
		{"MatchingRenewReceipt", []schemaField{scalar("from_revision", 1, protoreflect.Uint64Kind), scalar("to_revision", 2, protoreflect.Uint64Kind), scalar("duration_nanos", 3, protoreflect.Uint64Kind), messageField("first_result", 4, "OperationResult", false)}},
		{"MatchingCompletionReceipt", []schemaField{messageField("first_result", 1, "OperationResult", false)}},
		{"MatchingDispositionReceipt", []schemaField{scalar("kind", 1, protoreflect.StringKind), scalar("from_revision", 2, protoreflect.Uint64Kind), messageField("first_result", 3, "OperationResult", false)}},
		{"MatchingReceipts", []schemaField{messageField("renew", 1, "MatchingRenewReceipt", false), messageField("completion", 2, "MatchingCompletionReceipt", false), messageField("disposition", 3, "MatchingDispositionReceipt", false)}},
	}
	if file.Messages().Len() < len(messages) {
		t.Fatalf("common.proto 消息数=%d，至少需要=%d", file.Messages().Len(), len(messages))
	}
	for _, message := range messages {
		assertMessageSchema(t, file, message.name, message.fields)
	}
	assertMessageSchema(t, file, "TaskPolicy", []schemaField{
		scalar("max_delivery_attempts", 1, protoreflect.Uint32Kind), scalar("lease_duration_nanos", 2, protoreflect.Uint64Kind),
		scalar("retry_algorithm", 3, protoreflect.StringKind), scalar("retry_base_delay_nanos", 4, protoreflect.Uint64Kind),
		scalar("retry_multiplier", 5, protoreflect.Uint32Kind), scalar("retry_max_delay_nanos", 6, protoreflect.Uint64Kind),
		scalar("terminal_result_retention_nanos", 7, protoreflect.Uint64Kind), scalar("redrive_cooldown_nanos", 8, protoreflect.Uint64Kind),
		scalar("max_message_bytes", 9, protoreflect.Uint32Kind), scalar("policy_version", 10, protoreflect.Uint64Kind),
	})
	assertMessageSchema(t, file, "AdminOperationResult", []schemaField{
		enumField("code", 1, "AdminOperationCode"), scalar("action_id", 2, protoreflect.StringKind), scalar("audit_sequence", 3, protoreflect.Uint64Kind),
		messageField("applied_position", 4, "Position", false), scalar("queue_uid", 5, protoreflect.StringKind), scalar("node_uid", 6, protoreflect.StringKind), scalar("revision", 7, protoreflect.Uint64Kind),
		scalar("cluster_uid", 8, protoreflect.StringKind), scalar("owner_group_uid", 9, protoreflect.StringKind), scalar("leader_admin_endpoint", 10, protoreflect.StringKind),
		scalar("leader_node_uid", 11, protoreflect.StringKind), scalar("observed_term", 12, protoreflect.Uint64Kind),
	})
	assertMessageSchema(t, file, "AdminWorkflowStatus", []schemaField{
		scalar("action_id", 1, protoreflect.StringKind), enumField("code", 2, "AdminWorkflowCode"), scalar("revision", 3, protoreflect.Uint64Kind),
		scalar("applied_index", 4, protoreflect.Uint64Kind), scalar("completed_index", 5, protoreflect.Uint64Kind), scalar("summary", 6, protoreflect.StringKind),
	})
	assertMessageSchema(t, file, "RoleGrant", []schemaField{enumField("permission", 1, "AdminPermission"), enumField("resource_kind", 2, "AdminResourceKind"), scalar("resource_uid", 3, protoreflect.StringKind)})
}

func TestSchemaClientMessageFields(t *testing.T) {
	file := apiv1.File_api_rivetmq_api_v1_client_proto
	messages := []struct {
		name   protoreflect.Name
		fields []schemaField
	}{
		{"PublishRequest", []schemaField{messageField("target", 1, "QueueTarget", false), messageField("envelope", 2, "MessageEnvelope", false)}},
		{"PublishResponse", []schemaField{messageField("result", 1, "OperationResult", false)}},
		{"PublishBatchRequest", []schemaField{messageField("items", 1, "PublishRequest", true)}},
		{"PublishBatchResponse", []schemaField{messageField("results", 1, "OperationResult", true)}},
		{"ClaimRequest", []schemaField{messageField("target", 1, "QueueTarget", false), scalar("max_messages", 2, protoreflect.Uint32Kind), scalar("wait_timeout_ms", 3, protoreflect.Uint32Kind), scalar("max_response_bytes", 4, protoreflect.Uint32Kind)}},
		{"Delivery", []schemaField{messageField("entry_id", 1, "EntryID", false), messageField("envelope", 2, "MessageEnvelope", false), scalar("generation", 3, protoreflect.Uint64Kind), scalar("delivery_count", 4, protoreflect.Uint32Kind), scalar("raw_token", 5, protoreflect.BytesKind), scalar("lease_revision", 6, protoreflect.Uint64Kind), scalar("lease_duration_nanos", 7, protoreflect.Uint64Kind)}},
		{"ClaimResponse", []schemaField{messageField("result", 1, "OperationResult", false), messageField("deliveries", 2, "Delivery", true), scalar("required_bytes", 3, protoreflect.Uint32Kind)}},
		{"ACKRequest", []schemaField{messageField("target", 1, "QueueTarget", false), messageField("entry_id", 2, "EntryID", false), scalar("generation", 3, protoreflect.Uint64Kind), scalar("raw_token", 4, protoreflect.BytesKind)}},
		{"ACKResponse", []schemaField{messageField("result", 1, "OperationResult", false)}},
		{"RenewRequest", []schemaField{messageField("target", 1, "QueueTarget", false), messageField("entry_id", 2, "EntryID", false), scalar("generation", 3, protoreflect.Uint64Kind), scalar("raw_token", 4, protoreflect.BytesKind), scalar("expected_revision", 5, protoreflect.Uint64Kind)}},
		{"RenewResponse", []schemaField{messageField("result", 1, "OperationResult", false)}},
		{"NACKRequest", []schemaField{messageField("target", 1, "QueueTarget", false), messageField("entry_id", 2, "EntryID", false), scalar("generation", 3, protoreflect.Uint64Kind), scalar("raw_token", 4, protoreflect.BytesKind), scalar("expected_revision", 5, protoreflect.Uint64Kind), enumField("disposition", 6, "Disposition"), scalar("reason", 7, protoreflect.StringKind)}},
		{"NACKResponse", []schemaField{messageField("result", 1, "OperationResult", false)}},
		{"ACKBatchRequest", []schemaField{messageField("items", 1, "ACKRequest", true)}},
		{"ACKBatchResponse", []schemaField{messageField("results", 1, "OperationResult", true)}},
		{"RenewBatchRequest", []schemaField{messageField("items", 1, "RenewRequest", true)}},
		{"RenewBatchResponse", []schemaField{messageField("results", 1, "OperationResult", true)}},
		{"NACKBatchRequest", []schemaField{messageField("items", 1, "NACKRequest", true)}},
		{"NACKBatchResponse", []schemaField{messageField("results", 1, "OperationResult", true)}},
		{"GetDeliveryStatusRequest", []schemaField{messageField("target", 1, "QueueTarget", false), messageField("entry_id", 2, "EntryID", false), scalar("generation", 3, protoreflect.Uint64Kind), scalar("raw_token", 4, protoreflect.BytesKind)}},
		{"GetDeliveryStatusResponse", []schemaField{messageField("target", 1, "QueueTarget", false), messageField("observation", 2, "Observation", false), enumField("state", 3, "DeliveryState"), messageField("matching_receipts", 4, "MatchingReceipts", false), scalar("lease_revision", 5, protoreflect.Uint64Kind), scalar("lease_duration_nanos", 6, protoreflect.Uint64Kind), scalar("delivery_count", 7, protoreflect.Uint32Kind)}},
	}
	if file.Messages().Len() != len(messages) {
		t.Fatalf("client.proto 消息数=%d，期望=%d", file.Messages().Len(), len(messages))
	}
	for _, message := range messages {
		assertMessageSchema(t, file, message.name, message.fields)
	}
}

func TestSchemaAdminMessageFields(t *testing.T) {
	file := apiv1.File_api_rivetmq_api_v1_admin_proto
	messages := []struct {
		name   protoreflect.Name
		fields []schemaField
	}{
		{"DescribeClusterRequest", []schemaField{scalar("cluster_uid", 1, protoreflect.StringKind)}},
		{"DescribeQueueRequest", []schemaField{scalar("cluster_uid", 1, protoreflect.StringKind), scalar("queue_uid", 2, protoreflect.StringKind), scalar("name", 3, protoreflect.StringKind)}},
		{"NodeEndpoint", []schemaField{scalar("node_uid", 1, protoreflect.StringKind), scalar("client", 2, protoreflect.StringKind), scalar("admin", 3, protoreflect.StringKind), scalar("raft", 4, protoreflect.StringKind), scalar("declared_state", 5, protoreflect.StringKind), scalar("revision", 6, protoreflect.Uint64Kind), messageField("attributes", 7, "NodeAttributes", false)}},
		{"NodeAttributes", []schemaField{scalar("controller", 1, protoreflect.BoolKind), scalar("data", 2, protoreflect.BoolKind), scalar("fault_domain", 3, protoreflect.StringKind), scalar("source", 4, protoreflect.StringKind)}},
		{"EnrollDataNodeRequest", []schemaField{scalar("cluster_uid", 1, protoreflect.StringKind), scalar("action_id", 2, protoreflect.StringKind), scalar("reason", 3, protoreflect.StringKind), scalar("node_uid", 4, protoreflect.StringKind), scalar("client_endpoint", 5, protoreflect.StringKind), scalar("admin_endpoint", 6, protoreflect.StringKind), scalar("raft_endpoint", 7, protoreflect.StringKind), scalar("certificate_san", 8, protoreflect.StringKind), scalar("certificate_fingerprint", 9, protoreflect.BytesKind), scalar("fault_domain", 10, protoreflect.StringKind)}},
		{"EnrollDataNodeResponse", []schemaField{messageField("result", 1, "AdminOperationResult", false)}},
		{"Replica", []schemaField{scalar("node_uid", 1, protoreflect.StringKind), scalar("replica_id", 2, protoreflect.Uint64Kind)}},
		{"LeaderHint", []schemaField{scalar("node_uid", 1, protoreflect.StringKind), scalar("client_endpoint", 2, protoreflect.StringKind), scalar("observed_term", 3, protoreflect.Uint64Kind)}},
		{"PartitionDescription", []schemaField{scalar("partition_uid", 1, protoreflect.StringKind), scalar("owner_group_uid", 2, protoreflect.StringKind), scalar("placement_epoch", 3, protoreflect.Uint64Kind), scalar("desired_state", 4, protoreflect.StringKind), messageField("desired_replicas", 5, "Replica", true), messageField("actual_voters", 6, "Replica", true), messageField("actual_learners", 7, "Replica", true), messageField("observation", 8, "Observation", false), messageField("leader_hint", 9, "LeaderHint", false), scalar("partition_index", 10, protoreflect.Uint32Kind), messageField("actual_outgoing_voters", 11, "Replica", true)}},
		{"DescribeClusterResponse", []schemaField{scalar("cluster_uid", 1, protoreflect.StringKind), scalar("meta_group_uid", 2, protoreflect.StringKind), messageField("nodes", 3, "NodeEndpoint", true), messageField("observation", 4, "Observation", false), scalar("meta_leader_node_uid", 5, protoreflect.StringKind), scalar("meta_leader_admin_endpoint", 6, protoreflect.StringKind), scalar("meta_leader_term", 7, protoreflect.Uint64Kind)}},
		{"DescribeQueueResponse", []schemaField{scalar("cluster_uid", 1, protoreflect.StringKind), scalar("queue_uid", 2, protoreflect.StringKind), scalar("name", 3, protoreflect.StringKind), scalar("definition_revision", 4, protoreflect.Uint64Kind), scalar("lifecycle_epoch", 5, protoreflect.Uint64Kind), scalar("declared_mode", 6, protoreflect.StringKind), scalar("rf", 7, protoreflect.Uint32Kind), messageField("partitions", 8, "PartitionDescription", true), messageField("nodes", 9, "NodeEndpoint", true), messageField("observation", 10, "Observation", false)}},
		{"TerminalSummary", []schemaField{scalar("owner_group_uid", 1, protoreflect.StringKind), scalar("sequence", 2, protoreflect.Uint64Kind), messageField("entry_id", 3, "EntryID", false), scalar("generation", 4, protoreflect.Uint64Kind), enumField("state", 5, "TaskState"), messageField("source_position", 6, "Position", false), messageField("first_result", 7, "OperationResult", false)}},
		{"AuditSummary", []schemaField{messageField("audit_id", 1, "AuditID", false), scalar("sequence", 2, protoreflect.Uint64Kind), scalar("principal", 3, protoreflect.StringKind), scalar("reason", 4, protoreflect.StringKind), scalar("operation", 5, protoreflect.StringKind), messageField("entry_id", 6, "EntryID", false), scalar("generation", 7, protoreflect.Uint64Kind), enumField("before_state", 8, "TaskState"), enumField("after_state", 9, "TaskState"), scalar("target_found", 10, protoreflect.BoolKind), messageField("result", 11, "OperationResult", false)}},
		{"AdminActionSummary", []schemaField{scalar("owner_group_uid", 1, protoreflect.StringKind), scalar("action_id", 2, protoreflect.StringKind), scalar("sequence", 3, protoreflect.Uint64Kind), messageField("audit_id", 4, "AuditID", false), scalar("audit_sequence", 5, protoreflect.Uint64Kind), messageField("first_result", 6, "OperationResult", false)}},
		{"GetTaskRequest", []schemaField{messageField("target", 1, "QueueTarget", false), enumField("consistency", 2, "Consistency"), messageField("entry_id", 3, "EntryID", false)}},
		{"GetTaskResponse", []schemaField{messageField("target", 1, "QueueTarget", false), messageField("observation", 2, "Observation", false), enumField("outcome", 3, "QueryOutcome"), messageField("task", 4, "TaskSummary", false), messageField("page", 5, "QueryPage", false), scalar("required_bytes", 6, protoreflect.Uint64Kind)}},
		{"LookupMessageIDsRequest", []schemaField{messageField("target", 1, "QueueTarget", false), enumField("consistency", 2, "Consistency"), scalar("message_id", 3, protoreflect.StringKind), scalar("limit", 4, protoreflect.Uint32Kind), scalar("cursor", 5, protoreflect.BytesKind)}},
		{"LookupMessageIDsResponse", []schemaField{messageField("target", 1, "QueueTarget", false), messageField("observation", 2, "Observation", false), enumField("outcome", 3, "QueryOutcome"), messageField("items", 4, "TaskSummary", true), messageField("page", 5, "QueryPage", false), scalar("required_bytes", 6, protoreflect.Uint64Kind)}},
		{"ListTerminalRequest", []schemaField{messageField("target", 1, "QueueTarget", false), enumField("consistency", 2, "Consistency"), scalar("after_sequence", 3, protoreflect.Uint64Kind), scalar("limit", 4, protoreflect.Uint32Kind), scalar("cursor", 5, protoreflect.BytesKind)}},
		{"ListTerminalResponse", []schemaField{messageField("target", 1, "QueueTarget", false), messageField("observation", 2, "Observation", false), enumField("outcome", 3, "QueryOutcome"), messageField("items", 4, "TerminalSummary", true), messageField("page", 5, "QueryPage", false), scalar("required_bytes", 6, protoreflect.Uint64Kind)}},
		{"ListAuditRequest", []schemaField{messageField("target", 1, "QueueTarget", false), enumField("consistency", 2, "Consistency"), scalar("after_sequence", 3, protoreflect.Uint64Kind), scalar("limit", 4, protoreflect.Uint32Kind), scalar("cursor", 5, protoreflect.BytesKind)}},
		{"ListAuditResponse", []schemaField{messageField("target", 1, "QueueTarget", false), messageField("observation", 2, "Observation", false), enumField("outcome", 3, "QueryOutcome"), messageField("items", 4, "AuditSummary", true), messageField("page", 5, "QueryPage", false), scalar("required_bytes", 6, protoreflect.Uint64Kind)}},
		{"GetAdminActionRequest", []schemaField{messageField("target", 1, "QueueTarget", false), enumField("consistency", 2, "Consistency"), scalar("action_id", 3, protoreflect.StringKind)}},
		{"GetAdminActionResponse", []schemaField{messageField("target", 1, "QueueTarget", false), messageField("observation", 2, "Observation", false), enumField("outcome", 3, "QueryOutcome"), messageField("action", 4, "AdminActionSummary", false), messageField("page", 5, "QueryPage", false), scalar("required_bytes", 6, protoreflect.Uint64Kind)}},
		{"OperationExecution", []schemaField{scalar("revision", 1, protoreflect.Uint64Kind), enumField("phase", 2, "OperationPhase"), scalar("completed", 3, protoreflect.BoolKind)}},
		{"OperationView", []schemaField{scalar("cluster_uid", 1, protoreflect.StringKind), scalar("meta_group_uid", 2, protoreflect.StringKind), scalar("operation_id", 3, protoreflect.StringKind), scalar("kind", 4, protoreflect.StringKind), enumField("source", 5, "OperationSource"), messageField("first_result", 6, "AdminOperationResult", false), enumField("execution_availability", 7, "OperationExecutionAvailability"), messageField("execution", 8, "OperationExecution", false)}},
		{"GetOperationRequest", []schemaField{scalar("cluster_uid", 1, protoreflect.StringKind), scalar("operation_id", 2, protoreflect.StringKind)}},
		{"GetOperationResponse", []schemaField{scalar("cluster_uid", 1, protoreflect.StringKind), scalar("meta_group_uid", 2, protoreflect.StringKind), scalar("operation_id", 3, protoreflect.StringKind), messageField("observation", 4, "Observation", false), enumField("outcome", 5, "QueryOutcome"), messageField("operation", 6, "OperationView", false)}},
		{"MetaVoterFormatSupport", []schemaField{scalar("node_uid", 1, protoreflect.StringKind), scalar("replica_id", 2, protoreflect.Uint64Kind), enumField("state", 3, "MetaFormatProbeState"), repeatedScalar("decodable_meta_frame_versions", 4, protoreflect.Uint32Kind), enumField("reason", 5, "MetaFormatProbeReason")}},
		{"GetMetaFormatSupportRequest", []schemaField{scalar("cluster_uid", 1, protoreflect.StringKind)}},
		{"GetMetaFormatSupportResponse", []schemaField{scalar("cluster_uid", 1, protoreflect.StringKind), scalar("meta_group_uid", 2, protoreflect.StringKind), messageField("observation", 3, "Observation", false), scalar("observed_at", 4, protoreflect.StringKind), messageField("voters", 5, "MetaVoterFormatSupport", true), scalar("partial", 6, protoreflect.BoolKind)}},
	}
	if file.Messages().Len() < len(messages) {
		t.Fatalf("admin.proto 消息数=%d，至少需要=%d", file.Messages().Len(), len(messages))
	}
	for _, message := range messages {
		assertMessageSchema(t, file, message.name, message.fields)
	}
}

func TestSchemaRaftEnvelopeMessageFields(t *testing.T) {
	file := raftcmdv1.File_api_rivetmq_raftcmd_v1_envelope_proto
	messages := []struct {
		name   protoreflect.Name
		fields []schemaField
	}{
		{"Header", []schemaField{scalar("key", 1, protoreflect.StringKind), scalar("value", 2, protoreflect.StringKind)}},
		{"MessageEnvelope", []schemaField{scalar("message_id", 1, protoreflect.StringKind), scalar("routing_key", 2, protoreflect.StringKind), scalar("content_type", 3, protoreflect.StringKind), scalar("correlation_id", 4, protoreflect.StringKind), scalar("business_version", 5, protoreflect.Uint64Kind), messageFieldIn("rivetmq.raftcmd.v1", "headers", 6, "Header", true), scalar("body", 7, protoreflect.BytesKind), scalar("produced_at", 8, protoreflect.StringKind), scalar("trace_parent", 9, protoreflect.StringKind), scalar("trace_state", 10, protoreflect.StringKind)}},
	}
	if file.Messages().Len() != len(messages) {
		t.Fatalf("envelope.proto 消息数=%d，期望=%d", file.Messages().Len(), len(messages))
	}
	for _, message := range messages {
		assertMessageSchema(t, file, message.name, message.fields)
	}
}

func TestSchemaEnumNamesAndNumbers(t *testing.T) {
	resultCodes := map[protoreflect.Name]protoreflect.EnumNumber{
		"RESULT_CODE_UNSPECIFIED": 0, "RESULT_CODE_APPLIED": 1, "RESULT_CODE_ALREADY_APPLIED": 2,
		"RESULT_CODE_STALE_FENCE": 3, "RESULT_CODE_CONFLICT": 4, "RESULT_CODE_INVALID_STATE": 5,
		"RESULT_CODE_NOT_FOUND": 6, "RESULT_CODE_QUEUE_ID_MISMATCH": 7, "RESULT_CODE_QUEUE_DELETED": 8,
		"RESULT_CODE_INVALID_COMMAND": 9, "RESULT_CODE_RESULT_NOT_RETAINED": 10, "RESULT_CODE_NOT_LEADER": 11,
		"RESULT_CODE_RATE_LIMITED": 12, "RESULT_CODE_NODE_OVERLOADED": 13, "RESULT_CODE_APPLY_BACKPRESSURE": 14,
		"RESULT_CODE_TOO_MANY_WAITERS": 15, "RESULT_CODE_CLAIM_BUFFER_TOO_SMALL": 16,
		"RESULT_CODE_INSUFFICIENT_DURABLE_CAPACITY": 17, "RESULT_CODE_LOCAL_STORAGE_PRESSURE": 18,
		"RESULT_CODE_STORAGE_IO_FAULT": 19, "RESULT_CODE_METADATA_UNAVAILABLE": 20,
		"RESULT_CODE_AUTHORITY_UNAVAILABLE": 21, "RESULT_CODE_OUTCOME_UNKNOWN": 22,
		"RESULT_CODE_UNAUTHENTICATED": 23, "RESULT_CODE_PERMISSION_DENIED": 24,
		"RESULT_CODE_EMPTY": 25,
	}
	assertEnumSchema(t, apiv1.File_api_rivetmq_api_v1_common_proto, "ResultCode", resultCodes)
	assertEnumSchema(t, apiv1.File_api_rivetmq_api_v1_common_proto, "Consistency", map[protoreflect.Name]protoreflect.EnumNumber{
		"CONSISTENCY_UNSPECIFIED": 0, "CONSISTENCY_EVENTUAL": 1, "CONSISTENCY_LINEARIZABLE": 2,
	})
	assertEnumSchema(t, apiv1.File_api_rivetmq_api_v1_common_proto, "QueryOutcome", map[protoreflect.Name]protoreflect.EnumNumber{
		"QUERY_OUTCOME_UNSPECIFIED": 0, "QUERY_OUTCOME_OK": 1, "QUERY_OUTCOME_NOT_FOUND": 2,
		"QUERY_OUTCOME_RESULT_NOT_RETAINED": 3, "QUERY_OUTCOME_BUDGET_EXCEEDED": 4,
	})
	assertEnumSchema(t, apiv1.File_api_rivetmq_api_v1_common_proto, "TaskState", map[protoreflect.Name]protoreflect.EnumNumber{
		"TASK_STATE_UNSPECIFIED": 0, "TASK_STATE_AVAILABLE": 1, "TASK_STATE_LEASED": 2,
		"TASK_STATE_RETRY_PENDING": 3, "TASK_STATE_DLQ": 4, "TASK_STATE_COMPLETED": 5, "TASK_STATE_DISCARDED": 6,
	})
	assertEnumSchema(t, apiv1.File_api_rivetmq_api_v1_common_proto, "DeliveryState", map[protoreflect.Name]protoreflect.EnumNumber{
		"DELIVERY_STATE_UNSPECIFIED": 0, "DELIVERY_STATE_ACTIVE": 1, "DELIVERY_STATE_LATE_ACK_ALLOWED": 2,
		"DELIVERY_STATE_INACTIVE_OR_RESULT_NOT_RETAINED": 3,
	})
	assertEnumSchema(t, apiv1.File_api_rivetmq_api_v1_admin_proto, "OperationSource", map[protoreflect.Name]protoreflect.EnumNumber{
		"OPERATION_SOURCE_UNSPECIFIED": 0, "OPERATION_SOURCE_LEGACY_META_ACTION": 1,
		"OPERATION_SOURCE_CONTROL_OPERATION": 2,
	})
	assertEnumSchema(t, apiv1.File_api_rivetmq_api_v1_admin_proto, "OperationExecutionAvailability", map[protoreflect.Name]protoreflect.EnumNumber{
		"OPERATION_EXECUTION_AVAILABILITY_UNSPECIFIED": 0, "OPERATION_EXECUTION_AVAILABILITY_NOT_PROVIDED": 1, "OPERATION_EXECUTION_AVAILABILITY_AVAILABLE": 2,
	})
	assertEnumSchema(t, apiv1.File_api_rivetmq_api_v1_admin_proto, "OperationPhase", map[protoreflect.Name]protoreflect.EnumNumber{
		"OPERATION_PHASE_UNSPECIFIED": 0, "OPERATION_PHASE_PLANNED": 1,
		"OPERATION_PHASE_ENROLLED":  2,
		"OPERATION_PHASE_ACTIVATED": 3, "OPERATION_PHASE_MANAGEMENT_ACTIVE": 4,
		"OPERATION_PHASE_LEARNER_CAUGHT_UP": 5, "OPERATION_PHASE_JOINT_COMMITTED": 6,
		"OPERATION_PHASE_CLEANUP_PENDING": 7, "OPERATION_PHASE_COMPLETED": 8,
	})
	assertEnumSchema(t, apiv1.File_api_rivetmq_api_v1_admin_proto, "MetaFormatProbeState", map[protoreflect.Name]protoreflect.EnumNumber{
		"META_FORMAT_PROBE_STATE_UNSPECIFIED": 0, "META_FORMAT_PROBE_STATE_REPORTED": 1, "META_FORMAT_PROBE_STATE_UNKNOWN": 2,
	})
	assertEnumSchema(t, apiv1.File_api_rivetmq_api_v1_admin_proto, "MetaFormatProbeReason", map[protoreflect.Name]protoreflect.EnumNumber{
		"META_FORMAT_PROBE_REASON_NONE": 0, "META_FORMAT_PROBE_REASON_TIMEOUT": 1, "META_FORMAT_PROBE_REASON_UNREACHABLE": 2,
		"META_FORMAT_PROBE_REASON_ENDPOINT_UNAVAILABLE": 3, "META_FORMAT_PROBE_REASON_INVALID_RESPONSE": 4,
	})
	assertEnumSchema(t, apiv1.File_api_rivetmq_api_v1_common_proto, "AdminPermission", map[protoreflect.Name]protoreflect.EnumNumber{
		"ADMIN_PERMISSION_UNSPECIFIED": 0, "ADMIN_PERMISSION_QUEUE_PUBLISH": 1, "ADMIN_PERMISSION_QUEUE_CONSUME": 2,
		"ADMIN_PERMISSION_QUEUE_INSPECT": 3, "ADMIN_PERMISSION_QUEUE_REDRIVE": 4, "ADMIN_PERMISSION_QUEUE_REDRIVE_FORCE": 5,
		"ADMIN_PERMISSION_QUEUE_DISCARD": 6, "ADMIN_PERMISSION_QUEUE_CONFIGURE": 7, "ADMIN_PERMISSION_CLUSTER_INSPECT": 8,
		"ADMIN_PERMISSION_CLUSTER_CONFIGURE": 9, "ADMIN_PERMISSION_CLUSTER_REPAIR": 10, "ADMIN_PERMISSION_CLUSTER_MEMBERSHIP": 11,
		"ADMIN_PERMISSION_AUDIT_READ": 12, "ADMIN_PERMISSION_CREDENTIAL_MANAGE": 13,
	})
	assertEnumSchema(t, apiv1.File_api_rivetmq_api_v1_common_proto, "AdminResourceKind", map[protoreflect.Name]protoreflect.EnumNumber{
		"ADMIN_RESOURCE_KIND_UNSPECIFIED": 0, "ADMIN_RESOURCE_KIND_CLUSTER": 1, "ADMIN_RESOURCE_KIND_QUEUE": 2,
	})
	assertEnumSchema(t, apiv1.File_api_rivetmq_api_v1_common_proto, "AdminOperationCode", map[protoreflect.Name]protoreflect.EnumNumber{
		"ADMIN_OPERATION_CODE_UNSPECIFIED": 0, "ADMIN_OPERATION_CODE_APPLIED": 1, "ADMIN_OPERATION_CODE_ALREADY_APPLIED": 2,
		"ADMIN_OPERATION_CODE_CONFLICT": 3, "ADMIN_OPERATION_CODE_REJECTED": 4, "ADMIN_OPERATION_CODE_UNKNOWN": 5,
		"ADMIN_OPERATION_CODE_NOT_LEADER": 6, "ADMIN_OPERATION_CODE_NOT_READY": 7, "ADMIN_OPERATION_CODE_NODE_OVERLOADED": 8,
		"ADMIN_OPERATION_CODE_UNAUTHENTICATED": 9, "ADMIN_OPERATION_CODE_PERMISSION_DENIED": 10,
	})
	assertEnumSchema(t, apiv1.File_api_rivetmq_api_v1_client_proto, "Disposition", map[protoreflect.Name]protoreflect.EnumNumber{
		"DISPOSITION_UNSPECIFIED": 0, "DISPOSITION_RETRYABLE": 1, "DISPOSITION_PERMANENT": 2,
	})
}

func TestSchemaServiceMethodsAndSignatures(t *testing.T) {
	client := make(map[protoreflect.Name][2]protoreflect.FullName)
	for _, method := range []struct{ name, input, output string }{
		{"Publish", "PublishRequest", "PublishResponse"},
		{"PublishBatch", "PublishBatchRequest", "PublishBatchResponse"},
		{"Claim", "ClaimRequest", "ClaimResponse"},
		{"Renew", "RenewRequest", "RenewResponse"},
		{"ACK", "ACKRequest", "ACKResponse"},
		{"NACK", "NACKRequest", "NACKResponse"},
		{"AckBatch", "ACKBatchRequest", "ACKBatchResponse"},
		{"RenewBatch", "RenewBatchRequest", "RenewBatchResponse"},
		{"NackBatch", "NACKBatchRequest", "NACKBatchResponse"},
		{"GetDeliveryStatus", "GetDeliveryStatusRequest", "GetDeliveryStatusResponse"},
	} {
		client[protoreflect.Name(method.name)] = [2]protoreflect.FullName{"rivetmq.api.v1." + protoreflect.FullName(method.input), "rivetmq.api.v1." + protoreflect.FullName(method.output)}
	}
	assertServiceSchema(t, apiv1.File_api_rivetmq_api_v1_client_proto, "Client", client)
	admin := map[protoreflect.Name][2]protoreflect.FullName{
		"DescribeCluster":         {"rivetmq.api.v1.DescribeClusterRequest", "rivetmq.api.v1.DescribeClusterResponse"},
		"DescribeQueue":           {"rivetmq.api.v1.DescribeQueueRequest", "rivetmq.api.v1.DescribeQueueResponse"},
		"GetTask":                 {"rivetmq.api.v1.GetTaskRequest", "rivetmq.api.v1.GetTaskResponse"},
		"LookupMessageIDs":        {"rivetmq.api.v1.LookupMessageIDsRequest", "rivetmq.api.v1.LookupMessageIDsResponse"},
		"ListTerminal":            {"rivetmq.api.v1.ListTerminalRequest", "rivetmq.api.v1.ListTerminalResponse"},
		"ListAudit":               {"rivetmq.api.v1.ListAuditRequest", "rivetmq.api.v1.ListAuditResponse"},
		"GetAdminAction":          {"rivetmq.api.v1.GetAdminActionRequest", "rivetmq.api.v1.GetAdminActionResponse"},
		"CreateQueue":             {"rivetmq.api.v1.CreateQueueRequest", "rivetmq.api.v1.CreateQueueResponse"},
		"EnrollDataNode":          {"rivetmq.api.v1.EnrollDataNodeRequest", "rivetmq.api.v1.EnrollDataNodeResponse"},
		"UpdateQueuePolicy":       {"rivetmq.api.v1.UpdateQueuePolicyRequest", "rivetmq.api.v1.UpdateQueuePolicyResponse"},
		"Redrive":                 {"rivetmq.api.v1.EntryAdminRequest", "rivetmq.api.v1.EntryAdminResponse"},
		"ForceRedrive":            {"rivetmq.api.v1.EntryAdminRequest", "rivetmq.api.v1.EntryAdminResponse"},
		"Discard":                 {"rivetmq.api.v1.EntryAdminRequest", "rivetmq.api.v1.EntryAdminResponse"},
		"UpsertRole":              {"rivetmq.api.v1.UpsertRoleRequest", "rivetmq.api.v1.UpsertRoleResponse"},
		"CreateCredential":        {"rivetmq.api.v1.CreateCredentialRequest", "rivetmq.api.v1.CreateCredentialResponse"},
		"RevokeCredential":        {"rivetmq.api.v1.CredentialAdminRequest", "rivetmq.api.v1.CredentialAdminResponse"},
		"ReplaceCredentialRoles":  {"rivetmq.api.v1.ReplaceCredentialRolesRequest", "rivetmq.api.v1.ReplaceCredentialRolesResponse"},
		"GetMetaAction":           {"rivetmq.api.v1.GetMetaActionRequest", "rivetmq.api.v1.GetMetaActionResponse"},
		"GetMetaAudit":            {"rivetmq.api.v1.GetMetaAuditRequest", "rivetmq.api.v1.GetMetaAuditResponse"},
		"GetEnforcementStatus":    {"rivetmq.api.v1.GetEnforcementStatusRequest", "rivetmq.api.v1.GetEnforcementStatusResponse"},
		"GetPolicyRolloutStatus":  {"rivetmq.api.v1.GetPolicyRolloutStatusRequest", "rivetmq.api.v1.GetPolicyRolloutStatusResponse"},
		"GetPartitionStatus":      {"rivetmq.api.v1.GetPartitionStatusRequest", "rivetmq.api.v1.GetPartitionStatusResponse"},
		"GetQueueStatus":          {"rivetmq.api.v1.GetQueueStatusRequest", "rivetmq.api.v1.GetQueueStatusResponse"},
		"GetNodeStatus":           {"rivetmq.api.v1.GetNodeStatusRequest", "rivetmq.api.v1.GetNodeStatusResponse"},
		"GetOperation":            {"rivetmq.api.v1.GetOperationRequest", "rivetmq.api.v1.GetOperationResponse"},
		"BeginReplicaReplacement": {"rivetmq.api.v1.BeginReplicaReplacementRequest", "rivetmq.api.v1.BeginReplicaReplacementResponse"},
		"GetMetaFormatSupport":    {"rivetmq.api.v1.GetMetaFormatSupportRequest", "rivetmq.api.v1.GetMetaFormatSupportResponse"},
	}
	assertServiceSchema(t, apiv1.File_api_rivetmq_api_v1_admin_proto, "Admin", admin)
}

func TestSchemaAdminHasNoGenericSensitiveFields(t *testing.T) {
	file := apiv1.File_api_rivetmq_api_v1_admin_proto
	for i := 0; i < file.Messages().Len(); i++ {
		message := file.Messages().Get(i)
		for j := 0; j < message.Fields().Len(); j++ {
			name := message.Fields().Get(j).Name()
			switch name {
			case "payload", "read_value", "auth_snapshot", "credential_secret_hash", "signature_material", "control_payload", "token", "secret":
				t.Errorf("发现响应含通用或敏感字段 %s.%s", message.FullName(), name)
			}
		}
	}
}

func TestSchemaTypedManagementAndPublicStatusDTOs(t *testing.T) {
	admin := apiv1.File_api_rivetmq_api_v1_admin_proto
	assertMessageSchema(t, admin, "QueuePartitionPlan", []schemaField{
		scalar("partition_uid", 1, protoreflect.StringKind), scalar("owner_group_uid", 2, protoreflect.StringKind), messageField("replicas", 3, "Replica", true),
	})
	assertMessageSchema(t, admin, "CreateCredentialRequest", []schemaField{
		scalar("cluster_uid", 1, protoreflect.StringKind), scalar("key_id", 2, protoreflect.StringKind),
		scalar("principal", 3, protoreflect.StringKind), repeatedScalar("roles", 4, protoreflect.StringKind),
		scalar("action_id", 5, protoreflect.StringKind), scalar("reason", 6, protoreflect.StringKind),
	})
	assertMessageSchema(t, admin, "CreateCredentialResponse", []schemaField{
		messageField("result", 1, "AdminOperationResult", false), scalar("key_id", 2, protoreflect.StringKind), scalar("api_key", 3, protoreflect.StringKind),
	})
	assertMessageSchema(t, admin, "EntryAdminRequest", []schemaField{
		messageField("target", 1, "QueueTarget", false), messageField("entry_id", 2, "EntryID", false),
		scalar("expected_generation", 3, protoreflect.Uint64Kind), scalar("expected_lifecycle_epoch", 4, protoreflect.Uint64Kind),
		scalar("action_id", 5, protoreflect.StringKind), scalar("reason", 6, protoreflect.StringKind),
	})
	assertMessageSchema(t, admin, "GetQueueStatusResponse", []schemaField{
		enumField("outcome", 1, "QueryOutcome"), scalar("cluster_uid", 2, protoreflect.StringKind), scalar("queue_uid", 3, protoreflect.StringKind),
		scalar("definition_revision", 4, protoreflect.Uint64Kind), messageField("partitions", 5, "PartitionStatus", true),
		repeatedScalar("missing_partition_uids", 6, protoreflect.StringKind), scalar("partial", 7, protoreflect.BoolKind),
	})
	assertMessageSchema(t, admin, "GetNodeStatusResponse", []schemaField{
		scalar("cluster_uid", 1, protoreflect.StringKind), scalar("node_uid", 2, protoreflect.StringKind),
		messageField("observation", 3, "Observation", false), enumField("consistency", 4, "Consistency"), scalar("observed_at", 5, protoreflect.StringKind),
		scalar("process_heap_bytes", 6, protoreflect.Uint64Kind), scalar("process_heap_bytes_known", 7, protoreflect.BoolKind),
		scalar("goroutine_count", 8, protoreflect.Uint64Kind), scalar("goroutine_count_known", 9, protoreflect.BoolKind),
		scalar("disk_free_bytes", 10, protoreflect.Uint64Kind), scalar("disk_free_bytes_known", 11, protoreflect.BoolKind),
		scalar("storage_bytes", 12, protoreflect.Uint64Kind), scalar("storage_bytes_known", 13, protoreflect.BoolKind),
		scalar("service_epoch", 14, protoreflect.Uint64Kind), scalar("runtime_phase", 15, protoreflect.StringKind),
		scalar("management_installed", 16, protoreflect.BoolKind), scalar("management_ready", 17, protoreflect.BoolKind),
		scalar("data_installed", 18, protoreflect.BoolKind), scalar("data_ready", 19, protoreflect.BoolKind),
	})
	assertMessageSchema(t, admin, "GetEnforcementStatusRequest", []schemaField{
		scalar("cluster_uid", 1, protoreflect.StringKind), scalar("action_id", 2, protoreflect.StringKind), enumField("consistency", 3, "Consistency"),
		scalar("limit", 4, protoreflect.Uint32Kind), scalar("cursor", 5, protoreflect.BytesKind),
	})
	assertMessageSchema(t, admin, "GetEnforcementStatusResponse", []schemaField{
		messageField("observation", 1, "Observation", false), enumField("outcome", 2, "QueryOutcome"), messageField("status", 3, "AdminWorkflowStatus", false),
		scalar("target_count", 4, protoreflect.Uint32Kind), scalar("missing_count", 5, protoreflect.Uint32Kind), messageField("missing", 6, "MissingServiceInstance", true), messageField("page", 7, "QueryPage", false), messageField("retirements", 8, "EnforcementRetirementDetails", false),
	})
	assertMessageSchema(t, admin, "MissingServiceInstance", []schemaField{scalar("node_uid", 1, protoreflect.StringKind), scalar("boot_id", 2, protoreflect.StringKind), scalar("service_epoch", 3, protoreflect.Uint64Kind)})
	assertMessageSchema(t, admin, "MissingServiceScope", []schemaField{scalar("queue_uid", 1, protoreflect.StringKind), scalar("partition_uid", 2, protoreflect.StringKind), scalar("owner_group_uid", 3, protoreflect.StringKind), scalar("lifecycle_epoch", 4, protoreflect.Uint64Kind), scalar("placement_epoch", 5, protoreflect.Uint64Kind)})
	assertMessageSchema(t, admin, "EnforcementRetirement", []schemaField{scalar("node_uid", 1, protoreflect.StringKind), scalar("boot_id", 2, protoreflect.StringKind), scalar("service_epoch", 3, protoreflect.Uint64Kind), scalar("phase", 4, protoreflect.StringKind), messageField("completed_at", 5, "Position", false), scalar("missing_count", 6, protoreflect.Uint32Kind), messageField("missing", 7, "MissingServiceScope", true)})
	assertMessageSchema(t, admin, "EnforcementRetirementDetails", []schemaField{messageField("items", 1, "EnforcementRetirement", true), scalar("truncated", 2, protoreflect.BoolKind)})
	assertMessageSchema(t, admin, "GetPolicyRolloutStatusResponse", []schemaField{
		messageField("observation", 1, "Observation", false), enumField("outcome", 2, "QueryOutcome"), messageField("status", 3, "AdminWorkflowStatus", false),
		messageField("page", 4, "QueryPage", false), repeatedScalar("pending_partition_uids", 5, protoreflect.StringKind), scalar("target_count", 6, protoreflect.Uint32Kind),
		scalar("missing_count", 7, protoreflect.Uint32Kind), messageField("commit_position", 8, "Position", false), scalar("definition_revision", 9, protoreflect.Uint64Kind),
	})
	assertMessageSchema(t, admin, "MetaAuditSummary", []schemaField{
		scalar("audit_sequence", 1, protoreflect.Uint64Kind), scalar("action_id", 2, protoreflect.StringKind), scalar("principal", 3, protoreflect.StringKind),
		scalar("reason", 4, protoreflect.StringKind), scalar("operation", 5, protoreflect.StringKind), scalar("revision", 6, protoreflect.Uint64Kind),
		messageField("result", 7, "AdminOperationResult", false), messageField("position", 8, "Position", false), scalar("queue_uid", 9, protoreflect.StringKind),
		scalar("node_uid", 10, protoreflect.StringKind), scalar("before_revision", 11, protoreflect.Uint64Kind), scalar("after_revision", 12, protoreflect.Uint64Kind),
	})
	assertMessageSchema(t, admin, "LocalPartitionMetrics", []schemaField{
		enumField("consistency", 1, "Consistency"), scalar("observed_at", 2, protoreflect.StringKind), scalar("snapshot_index", 3, protoreflect.Uint64Kind),
		scalar("pending_count", 4, protoreflect.Uint64Kind), scalar("pending_count_known", 5, protoreflect.BoolKind), scalar("pending_bytes", 6, protoreflect.Uint64Kind),
		scalar("pending_bytes_known", 7, protoreflect.BoolKind), scalar("waiters", 8, protoreflect.Uint32Kind), scalar("waiters_known", 9, protoreflect.BoolKind),
		scalar("lag_entries", 10, protoreflect.Uint64Kind), scalar("lag_entries_known", 11, protoreflect.BoolKind),
	})
	assertMessageSchema(t, admin, "PartitionStatus", []schemaField{
		messageField("target", 1, "QueueTarget", false), messageField("observation", 2, "Observation", false), scalar("available_count", 3, protoreflect.Uint64Kind),
		scalar("available_count_known", 4, protoreflect.BoolKind), scalar("leased_count", 5, protoreflect.Uint64Kind), scalar("leased_count_known", 6, protoreflect.BoolKind),
		scalar("retry_pending_count", 7, protoreflect.Uint64Kind), scalar("retry_pending_count_known", 8, protoreflect.BoolKind), scalar("dlq_count", 9, protoreflect.Uint64Kind),
		scalar("dlq_count_known", 10, protoreflect.BoolKind), scalar("completed_count", 11, protoreflect.Uint64Kind), scalar("completed_count_known", 12, protoreflect.BoolKind),
		scalar("discarded_count", 13, protoreflect.Uint64Kind), scalar("discarded_count_known", 14, protoreflect.BoolKind), messageField("local_metrics", 15, "LocalPartitionMetrics", false),
	})

	if field := admin.Messages().ByName("PartitionDescription").Fields().ByName("partition_index"); field == nil || field.Number() != 10 || field.Kind() != protoreflect.Uint32Kind {
		t.Fatalf("PartitionDescription.partition_index 必须是 field 10 uint32，实际=%v", field)
	}
	entry := admin.Messages().ByName("EntryAdminRequest")
	for i := 0; i < entry.Fields().Len(); i++ {
		if entry.Fields().Get(i).Name() == "policy" || entry.Fields().Get(i).Name() == "task_policy" {
			t.Fatal("Redrive 请求不能接受客户端冻结/指定的任务策略")
		}
	}
	for i := 0; i < admin.Messages().Len(); i++ {
		message := admin.Messages().Get(i)
		for j := 0; j < message.Fields().Len(); j++ {
			name := message.Fields().Get(j).Name()
			switch name {
			case "payload", "read_value", "auth_snapshot", "credential_secret_hash", "signature_material", "control_payload", "token", "secret_hash":
				t.Errorf("Admin DTO 不得暴露通用命令/内部状态/凭据摘要：%s.%s", message.FullName(), name)
			}
		}
	}
}
