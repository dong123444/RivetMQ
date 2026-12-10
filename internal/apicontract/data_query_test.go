package apicontract

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"github.com/dong123444/RivetMQ/internal/dataquery"
	"github.com/dong123444/RivetMQ/internal/queue"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

func TestNormalizeDataQueryRequestValidKinds(t *testing.T) {
	target := &apiv1.QueueTarget{ClusterUid: "cluster-1", QueueUid: "queue-1", PartitionUid: "partition-1", PlacementEpoch: 1}
	entryID := &apiv1.EntryID{PartitionUid: "partition-1", Position: &apiv1.Position{Index: 7}}
	tests := []struct {
		name string
		wire proto.Message
		kind dataquery.Kind
	}{
		{"task", &apiv1.GetTaskRequest{Target: target, Consistency: apiv1.Consistency_CONSISTENCY_LINEARIZABLE, EntryId: entryID}, dataquery.KindTask},
		{"message_ids", &apiv1.LookupMessageIDsRequest{Target: target, Consistency: apiv1.Consistency_CONSISTENCY_EVENTUAL, MessageId: "message-1", Limit: 2}, dataquery.KindMessageIDs},
		{"terminal", &apiv1.ListTerminalRequest{Target: target, Consistency: apiv1.Consistency_CONSISTENCY_LINEARIZABLE, Limit: 2}, dataquery.KindTerminal},
		{"audit", &apiv1.ListAuditRequest{Target: target, Consistency: apiv1.Consistency_CONSISTENCY_EVENTUAL, Limit: 2}, dataquery.KindAudit},
		{"admin_action", &apiv1.GetAdminActionRequest{Target: target, Consistency: apiv1.Consistency_CONSISTENCY_LINEARIZABLE, ActionId: "action-1"}, dataquery.KindAdminAction},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			gotTarget, query, err := NormalizeDataQueryRequest(test.wire)
			if err != nil {
				t.Fatalf("合法 %s 请求被拒绝：%v", test.name, err)
			}
			if gotTarget.ClusterUID != "cluster-1" || gotTarget.QueueUID != "queue-1" || gotTarget.PartitionUID != "partition-1" || gotTarget.PlacementEpoch != 1 {
				t.Fatalf("目标未按白名单规范化：%+v", gotTarget)
			}
			if query.Kind != test.kind {
				t.Fatalf("查询种类=%v，期望=%v", query.Kind, test.kind)
			}
		})
	}
}

func TestNormalizeDataQueryRequestChecksEncodedSizeBeforeUnknownFields(t *testing.T) {
	request := &apiv1.GetTaskRequest{
		Target:      &apiv1.QueueTarget{ClusterUid: "cluster-1", QueueUid: "queue-1", PartitionUid: "partition-1", PlacementEpoch: 1},
		Consistency: apiv1.Consistency_CONSISTENCY_LINEARIZABLE,
		EntryId:     &apiv1.EntryID{PartitionUid: "partition-1", Position: &apiv1.Position{Index: 7}},
	}
	unknown := protowire.AppendTag(nil, 100, protowire.BytesType)
	unknown = protowire.AppendBytes(unknown, make([]byte, MaxDataQueryRequestBytes))
	request.ProtoReflect().SetUnknown(unknown)
	wireBytes, err := proto.Marshal(request)
	if err != nil {
		t.Fatal(err)
	}
	if len(wireBytes) <= MaxDataQueryRequestBytes {
		t.Fatalf("测试请求 marshal=%d 未超过上限 %d", len(wireBytes), MaxDataQueryRequestBytes)
	}
	_, _, err = NormalizeDataQueryRequest(request)
	if !errors.Is(err, ErrBudgetExceeded) {
		t.Fatalf("超 8 KiB 请求错误=%v，期望 budget exceeded", err)
	}
	var contractErr *ContractError
	if !errors.As(err, &contractErr) || contractErr.RequiredBytes != uint64(len(wireBytes)) || contractErr.LimitBytes != MaxDataQueryRequestBytes {
		t.Fatalf("预算诊断未使用真实 Proto 字节数：error=%+v actual=%d", contractErr, len(wireBytes))
	}
}

func TestMapDataQueryResponseBoundsCompleteProto(t *testing.T) {
	target := Target{ClusterUID: "cluster-1", QueueUID: "queue-1", PartitionUID: "partition-1", PlacementEpoch: 1}
	observation := QueryObservation{
		OwnerGroupUID: "owner-1", SourceNodeUID: "node-1", ObservedTerm: 1,
		CommitIndex: 64, AppliedIndex: 64, ReadIndex: 64, Consistency: dataquery.ConsistencyLinearizable,
	}
	query := dataquery.Query{Kind: dataquery.KindMessageIDs, Consistency: dataquery.ConsistencyLinearizable, MessageID: "match", Limit: 32}
	value := dataquery.Value{Outcome: dataquery.OutcomeOK, Messages: make([]dataquery.TaskSummary, 32), Page: dataquery.Page{LastSequence: 32}}
	for i := range value.Messages {
		value.Messages[i] = dataquery.TaskSummary{
			EntryID:  queue.EntryID{PartitionUID: "partition-1", Position: queue.Position{Index: uint64(i + 1)}},
			Metadata: queue.EnvelopeMetadata{MessageID: "match", Headers: []queue.Header{{Key: "large", Value: strings.Repeat("x", 40<<10)}}},
			State:    queue.StateAvailable, ReadySequence: queue.Position{Index: uint64(i + 1)},
		}
	}

	full := &apiv1.LookupMessageIDsResponse{
		Target:      targetProto(target),
		Observation: &apiv1.Observation{OwnerGroupUid: "owner-1", SourceNodeUid: "node-1", ObservedTerm: 1, CommitIndex: 64, AppliedIndex: 64, ReadIndex: 64, Consistency: apiv1.Consistency_CONSISTENCY_LINEARIZABLE},
		Outcome:     apiv1.QueryOutcome_QUERY_OUTCOME_OK,
		Items:       make([]*apiv1.TaskSummary, len(value.Messages)),
		Page:        &apiv1.QueryPage{LastSequence: 32},
	}
	for i, item := range value.Messages {
		full.Items[i] = &apiv1.TaskSummary{
			EntryId:       &apiv1.EntryID{PartitionUid: string(item.EntryID.PartitionUID), Position: &apiv1.Position{Index: item.EntryID.Position.Index}},
			Metadata:      &apiv1.MessageMetadata{MessageId: item.Metadata.MessageID, Headers: []*apiv1.Header{{Key: "large", Value: item.Metadata.Headers[0].Value}}},
			State:         apiv1.TaskState_TASK_STATE_AVAILABLE,
			ReadySequence: &apiv1.Position{Index: item.ReadySequence.Index},
		}
	}
	fullBytes, err := proto.Marshal(full)
	if err != nil {
		t.Fatal(err)
	}
	if len(fullBytes) <= MaxDataQueryResponseBytes {
		t.Fatalf("测试预期完整响应超预算，marshal=%d limit=%d", len(fullBytes), MaxDataQueryResponseBytes)
	}

	response, err := MapDataQueryResponse(target, observation, query, value)
	if err != nil {
		t.Fatalf("预算内完整前缀映射失败：%v", err)
	}
	page, ok := response.(*apiv1.LookupMessageIDsResponse)
	if !ok {
		t.Fatalf("响应类型=%T，期望 LookupMessageIDsResponse", response)
	}
	encoded, err := proto.Marshal(page)
	if err != nil {
		t.Fatal(err)
	}
	if len(encoded) > MaxDataQueryResponseBytes || len(page.Items) == 0 || len(page.Items) >= len(full.Items) {
		t.Fatalf("分页未按完整 Proto 字节截断：bytes=%d items=%d", len(encoded), len(page.Items))
	}
	if page.Page == nil || !page.Page.GetHasMore() || len(page.Page.GetCursor()) == 0 {
		t.Fatalf("截断页未携带有进展的后续游标：%+v", page.Page)
	}
	cursorQuery := query.Clone()
	cursorQuery.Cursor = append([]byte(nil), page.Page.GetCursor()...)
	position, err := dataquery.DecodeCursor(dataquery.Binding{ClusterUID: string(target.ClusterUID), QueueUID: target.QueueUID, PartitionUID: target.PartitionUID, OwnerGroupUID: observation.OwnerGroupUID}, cursorQuery)
	if err != nil || position.EntryPosition != value.Messages[len(page.Items)-1].EntryID.Position {
		t.Fatalf("截断cursor未绑定最后实际返回位置：position=%+v err=%v", position, err)
	}
	originalHeader := page.Items[0].GetMetadata().GetHeaders()[0].GetValue()
	value.Messages[0].Metadata.Headers[0].Value = "mutated-after-map"
	if page.Items[0].GetMetadata().GetHeaders()[0].GetValue() != originalHeader {
		t.Fatal("响应与调用方输入共享了可变metadata切片")
	}
}

func TestMapDataQueryResponseRejectsBadQueryBindingsAndUnions(t *testing.T) {
	target := Target{ClusterUID: "cluster-1", QueueUID: "queue-1", PartitionUID: "partition-1", PlacementEpoch: 1}
	observation := QueryObservation{OwnerGroupUID: "owner-1", SourceNodeUID: "node-1", ObservedTerm: 1, CommitIndex: 4, AppliedIndex: 4, ReadIndex: 4, Consistency: dataquery.ConsistencyLinearizable}
	validTask := dataquery.TaskSummary{
		EntryID: queue.EntryID{PartitionUID: target.PartitionUID, Position: queue.Position{Index: 2}},
		State:   queue.StateAvailable, ReadySequence: queue.Position{Index: 2},
	}
	query := dataquery.Query{Kind: dataquery.KindTask, Consistency: dataquery.ConsistencyLinearizable, EntryID: validTask.EntryID}
	tests := []struct {
		name        string
		target      Target
		observation QueryObservation
		value       dataquery.Value
	}{
		{"wrong_entry_partition", target, observation, dataquery.Value{Outcome: dataquery.OutcomeOK, Task: &dataquery.TaskSummary{EntryID: queue.EntryID{PartitionUID: "foreign", Position: validTask.EntryID.Position}, State: queue.StateAvailable}}},
		{"entry_after_applied", target, QueryObservation{OwnerGroupUID: observation.OwnerGroupUID, SourceNodeUID: observation.SourceNodeUID, ObservedTerm: 1, CommitIndex: 1, AppliedIndex: 1, ReadIndex: 1, Consistency: dataquery.ConsistencyLinearizable}, dataquery.Value{Outcome: dataquery.OutcomeOK, Task: &validTask}},
		{"mixed_union", target, observation, dataquery.Value{Outcome: dataquery.OutcomeOK, Task: &validTask, Messages: []dataquery.TaskSummary{}}},
		{"observation_read_ahead", target, QueryObservation{OwnerGroupUID: observation.OwnerGroupUID, SourceNodeUID: observation.SourceNodeUID, ObservedTerm: 1, CommitIndex: 4, AppliedIndex: 4, ReadIndex: 5, Consistency: dataquery.ConsistencyLinearizable}, dataquery.Value{Outcome: dataquery.OutcomeOK, Task: &validTask}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if _, err := MapDataQueryResponse(test.target, test.observation, query, test.value); !errors.Is(err, ErrProtocol) {
				t.Fatalf("非法绑定/联合值错误=%v，期望 protocol", err)
			}
		})
	}
	invalidEnum := &apiv1.GetTaskRequest{Target: targetProto(target), Consistency: apiv1.Consistency(99), EntryId: entryIDProto(query.EntryID)}
	if _, _, err := NormalizeDataQueryRequest(invalidEnum); !errors.Is(err, ErrProtocol) {
		t.Fatalf("未知一致性enum错误=%v，期望 protocol", err)
	}
}

func TestMapTaskResponseFirstItemBudgetBoundary(t *testing.T) {
	target := Target{ClusterUID: "cluster-1", QueueUID: "queue-1", PartitionUID: "partition-1", PlacementEpoch: 1}
	observation := QueryObservation{OwnerGroupUID: "owner-1", SourceNodeUID: "node-1", ObservedTerm: 1, CommitIndex: 2, AppliedIndex: 2, ReadIndex: 2, Consistency: dataquery.ConsistencyLinearizable}
	id := queue.EntryID{PartitionUID: target.PartitionUID, Position: queue.Position{Index: 1}}
	query := dataquery.Query{Kind: dataquery.KindTask, Consistency: dataquery.ConsistencyLinearizable, EntryID: id}
	for _, desired := range []int{MaxDataQueryResponseBytes - 1, MaxDataQueryResponseBytes + 1} {
		t.Run(fmt.Sprintf("size_%d", desired), func(t *testing.T) {
			var chosen dataquery.TaskSummary
			var oracle *apiv1.GetTaskResponse
			found := false
			for length := desired - 256; length <= desired+256; length++ {
				if length < 0 {
					continue
				}
				candidate := dataquery.TaskSummary{
					EntryID: id, Metadata: queue.EnvelopeMetadata{ContentType: strings.Repeat("x", length)},
					State: queue.StateAvailable, ReadySequence: queue.Position{Index: 1},
				}
				response := taskResponseOracle(target, observation, candidate)
				encoded, err := proto.Marshal(response)
				if err != nil {
					t.Fatal(err)
				}
				if len(encoded) == desired {
					chosen, oracle, found = candidate, response, true
					break
				}
			}
			if !found {
				t.Fatalf("无法构造真实 Proto 大小=%d 的首条响应", desired)
			}
			value := dataquery.Value{Outcome: dataquery.OutcomeOK, Task: &chosen}
			mapped, err := MapDataQueryResponse(target, observation, query, value)
			if err != nil {
				t.Fatalf("边界响应映射失败：%v", err)
			}
			actual := mapped.(*apiv1.GetTaskResponse)
			encoded, err := proto.Marshal(actual)
			if err != nil {
				t.Fatal(err)
			}
			if desired < MaxDataQueryResponseBytes {
				if len(encoded) != desired || actual.GetTask() == nil || actual.GetRequiredBytes() != 0 {
					t.Fatalf("预算内首条被错误拒绝：size=%d response=%+v", len(encoded), actual)
				}
			} else {
				wantBytes, err := proto.Marshal(oracle)
				if err != nil {
					t.Fatal(err)
				}
				if actual.GetOutcome() != apiv1.QueryOutcome_QUERY_OUTCOME_BUDGET_EXCEEDED || actual.GetTask() != nil || actual.GetRequiredBytes() != uint64(len(wantBytes)) || len(encoded) > MaxDataQueryResponseBytes {
					t.Fatalf("首条超限响应诊断不精确：size=%d required=%d response=%+v", len(encoded), actual.GetRequiredBytes(), actual)
				}
			}
		})
	}
}

func taskResponseOracle(target Target, observation QueryObservation, value dataquery.TaskSummary) *apiv1.GetTaskResponse {
	return &apiv1.GetTaskResponse{
		Target: targetProto(target), Observation: queryObservationProto(observation), Outcome: apiv1.QueryOutcome_QUERY_OUTCOME_OK,
		Task: &apiv1.TaskSummary{
			EntryId: entryIDProto(value.EntryID), Metadata: mapMetadata(value.Metadata), State: apiv1.TaskState_TASK_STATE_AVAILABLE,
			ReadySequence: positionProto(value.ReadySequence),
		},
	}
}

func TestMapDataQueryResponseAllowsAuditWithoutFoundTarget(t *testing.T) {
	target := Target{ClusterUID: "cluster-1", QueueUID: "queue-1", PartitionUID: "partition-1", PlacementEpoch: 1}
	observation := QueryObservation{OwnerGroupUID: "owner-1", SourceNodeUID: "node-1", ObservedTerm: 2, CommitIndex: 4, AppliedIndex: 4, ReadIndex: 4, Consistency: dataquery.ConsistencyLinearizable}
	query := dataquery.Query{Kind: dataquery.KindAudit, Consistency: dataquery.ConsistencyLinearizable, Limit: 1}
	entryID := queue.EntryID{PartitionUID: "partition-1", Position: queue.Position{Index: 2}}
	auditID := queue.AuditID{OwnerGroupUID: "owner-1", Position: queue.Position{Index: 3}}
	firstResult := queue.Result{
		Code: queue.CodeNotFound, EntryID: entryID, Generation: 0, AppliedPosition: auditID.Position,
		ActionID: "discard-missing", AuditID: auditID,
	}
	value := dataquery.Value{
		Outcome: dataquery.OutcomeOK,
		Audits: []dataquery.AuditSummary{{
			ID: auditID, Sequence: 3, Principal: "admin-test", Reason: "人工处理死信", Operation: queue.CmdDiscard,
			EntryID: entryID, Generation: 0, BeforeState: "", AfterState: "", TargetFound: false,
			Result: firstResult,
		}},
		Page: dataquery.Page{LastSequence: 3},
	}
	response, err := MapDataQueryResponse(target, observation, query, value)
	if err != nil {
		t.Fatalf("无目标审计中的 unspecified BeforeState 应允许映射：%v", err)
	}
	audit, ok := response.(*apiv1.ListAuditResponse)
	if !ok || len(audit.GetItems()) != 1 {
		t.Fatalf("响应类型或审计条数错误：%T", response)
	}
	if audit.GetItems()[0].GetTargetFound() || audit.GetItems()[0].GetBeforeState() != apiv1.TaskState_TASK_STATE_UNSPECIFIED {
		t.Fatalf("目标不存在审计的前置状态被改写：%+v", audit.GetItems()[0])
	}
}

func TestMapDataQueryResponseRejectsTaskQueryOutsideTargetPartition(t *testing.T) {
	target := Target{ClusterUID: "cluster-1", QueueUID: "queue-1", PartitionUID: "partition-1", PlacementEpoch: 1}
	observation := QueryObservation{OwnerGroupUID: "owner-1", SourceNodeUID: "node-1", ObservedTerm: 1, CommitIndex: 4, AppliedIndex: 4, ReadIndex: 4, Consistency: dataquery.ConsistencyLinearizable}
	entryID := queue.EntryID{PartitionUID: "partition-other", Position: queue.Position{Index: 2}}
	query := dataquery.Query{Kind: dataquery.KindTask, Consistency: dataquery.ConsistencyLinearizable, EntryID: entryID}
	value := dataquery.Value{Outcome: dataquery.OutcomeOK, Task: &dataquery.TaskSummary{EntryID: entryID, State: queue.StateAvailable, ReadySequence: queue.Position{Index: 2}}}
	if _, err := MapDataQueryResponse(target, observation, query, value); !errors.Is(err, ErrProtocol) {
		t.Fatalf("Query EntryID 与 Target 分区不同必须拒绝：%v", err)
	}
}

func TestMapAuditRedrivePreservesHistoricalAndResultGeneration(t *testing.T) {
	target := Target{ClusterUID: "cluster-1", QueueUID: "queue-1", PartitionUID: "partition-1", PlacementEpoch: 1}
	observation := QueryObservation{OwnerGroupUID: "owner-1", SourceNodeUID: "node-1", ObservedTerm: 2, CommitIndex: 8, AppliedIndex: 8, ReadIndex: 8, Consistency: dataquery.ConsistencyLinearizable}
	entryID := queue.EntryID{PartitionUID: target.PartitionUID, Position: queue.Position{Index: 2}}
	audit := testAuditRecord(entryID, queue.Position{Index: 3}, 1, queue.CmdRedrive, queue.CodeApplied, true, queue.StateDLQ, queue.StateAvailable)
	audit.Context.Target.Generation = 0
	audit.Result.Generation = 1
	if err := audit.Validate(); err != nil {
		t.Fatalf("真实 Redrive 审计夹具无效：%v", err)
	}
	projected := dataquery.ProjectAudit(audit)
	if projected.Generation != 0 || projected.Result.Generation != 1 {
		t.Fatalf("ProjectAudit 混淆操作前与结果 generation：audit=%+v", projected)
	}
	query := dataquery.Query{Kind: dataquery.KindAudit, Consistency: dataquery.ConsistencyLinearizable, Limit: 1}
	response, err := MapDataQueryResponse(target, observation, query, dataquery.Value{Outcome: dataquery.OutcomeOK, Audits: []dataquery.AuditSummary{projected}, Page: dataquery.Page{LastSequence: 1}})
	if err != nil {
		t.Fatalf("成功 Redrive 的审计 generation 应分别保留：%v", err)
	}
	item := response.(*apiv1.ListAuditResponse).GetItems()[0]
	if item.GetGeneration() != 0 || item.GetResult().GetGeneration() != 1 {
		t.Fatalf("Redrive 历史与结果 generation 未分开映射：%+v", item)
	}
}

func TestMapDataQueryStreamPreservesWatermarkAndRejectsRowsAtCursor(t *testing.T) {
	target := Target{ClusterUID: "cluster-1", QueueUID: "queue-1", PartitionUID: "partition-1", PlacementEpoch: 1}
	observation := QueryObservation{OwnerGroupUID: "owner-1", SourceNodeUID: "node-1", ObservedTerm: 2, CommitIndex: 64, AppliedIndex: 64, ReadIndex: 64, Consistency: dataquery.ConsistencyLinearizable}
	binding := queryBinding(target, observation)
	for _, kind := range []dataquery.Kind{dataquery.KindTerminal, dataquery.KindAudit} {
		t.Run(fmt.Sprintf("kind_%d", kind), func(t *testing.T) {
			query := dataquery.Query{Kind: kind, Consistency: dataquery.ConsistencyLinearizable, Limit: 2}
			value := dataquery.Value{Outcome: dataquery.OutcomeOK, Page: dataquery.Page{LastSequence: 10, HasMore: true}}
			switch kind {
			case dataquery.KindTerminal:
				for sequence := uint64(1); sequence <= 2; sequence++ {
					entryID := queue.EntryID{PartitionUID: target.PartitionUID, Position: queue.Position{Index: sequence}}
					position := entryID.Position
					receipt := queue.TerminalReceipt{OwnerGroupUID: observation.OwnerGroupUID, Sequence: queue.RetentionSequence(sequence), EntryID: entryID, State: queue.StateCompleted, SourcePosition: position, RetainFor: time.Minute, FirstResult: queue.Result{Code: queue.CodeApplied, EntryID: entryID, DeliveryCount: 1, AppliedPosition: position}}
					if err := receipt.Validate(); err != nil {
						t.Fatalf("终态回执夹具无效：%v", err)
					}
					value.Terminals = append(value.Terminals, dataquery.ProjectTerminal(receipt))
				}
			case dataquery.KindAudit:
				for sequence := uint64(1); sequence <= 2; sequence++ {
					entryID := queue.EntryID{PartitionUID: target.PartitionUID, Position: queue.Position{Index: sequence}}
					record := testAuditRecord(entryID, queue.Position{Index: sequence + 2}, sequence, queue.CmdDiscard, queue.CodeNotFound, false, "", "")
					if err := record.Validate(); err != nil {
						t.Fatalf("审计记录夹具无效：%v", err)
					}
					value.Audits = append(value.Audits, dataquery.ProjectAudit(record))
				}
			}
			response, err := MapDataQueryResponse(target, observation, query, value)
			if err != nil {
				t.Fatalf("合法流页映射失败：%v", err)
			}
			page := responsePage(response)
			if page.GetLastSequence() != 10 || !page.GetHasMore() {
				t.Fatalf("分页覆盖真实流水位：%+v", page)
			}
			cursorQuery := query.Clone()
			cursorQuery.Cursor = append([]byte(nil), page.GetCursor()...)
			position, err := dataquery.DecodeCursor(binding, cursorQuery)
			if err != nil || position.Sequence != 2 {
				t.Fatalf("后续 cursor 应位于最后返回的第2项：position=%+v err=%v", position, err)
			}
		})
	}

	query := dataquery.Query{Kind: dataquery.KindTerminal, Consistency: dataquery.ConsistencyLinearizable, Limit: 2}
	cursor, err := dataquery.EncodeCursor(binding, query, dataquery.CursorPosition{Sequence: 5})
	if err != nil {
		t.Fatal(err)
	}
	query.Cursor = cursor
	entryID := queue.EntryID{PartitionUID: target.PartitionUID, Position: queue.Position{Index: 6}}
	receipt := queue.TerminalReceipt{OwnerGroupUID: observation.OwnerGroupUID, Sequence: 5, EntryID: entryID, State: queue.StateCompleted, SourcePosition: entryID.Position, RetainFor: time.Minute, FirstResult: queue.Result{Code: queue.CodeApplied, EntryID: entryID, DeliveryCount: 1, AppliedPosition: entryID.Position}}
	if err := receipt.Validate(); err != nil {
		t.Fatalf("cursor反例终态回执夹具无效：%v", err)
	}
	value := dataquery.Value{Outcome: dataquery.OutcomeOK, Terminals: []dataquery.TerminalSummary{dataquery.ProjectTerminal(receipt)}, Page: dataquery.Page{LastSequence: 10, HasMore: true}}
	if _, err := MapDataQueryResponse(target, observation, query, value); !errors.Is(err, ErrProtocol) {
		t.Fatalf("cursor位置5之后返回sequence=5必须拒绝：%v", err)
	}
}

func TestMapAuditAllowsMissingFutureTargetPosition(t *testing.T) {
	target := Target{ClusterUID: "cluster-1", QueueUID: "queue-1", PartitionUID: "partition-1", PlacementEpoch: 1}
	observation := QueryObservation{OwnerGroupUID: "owner-1", SourceNodeUID: "node-1", ObservedTerm: 2, CommitIndex: 4, AppliedIndex: 4, ReadIndex: 4, Consistency: dataquery.ConsistencyLinearizable}
	entryID := queue.EntryID{PartitionUID: target.PartitionUID, Position: queue.Position{Index: 9}}
	record := testAuditRecord(entryID, queue.Position{Index: 3}, 1, queue.CmdDiscard, queue.CodeNotFound, false, "", "")
	if err := record.Validate(); err != nil {
		t.Fatalf("缺失未来目标的合法审计夹具无效：%v", err)
	}
	projected := dataquery.ProjectAudit(record)
	query := dataquery.Query{Kind: dataquery.KindAudit, Consistency: dataquery.ConsistencyLinearizable, Limit: 1}
	if _, err := MapDataQueryResponse(target, observation, query, dataquery.Value{Outcome: dataquery.OutcomeOK, Audits: []dataquery.AuditSummary{projected}, Page: dataquery.Page{LastSequence: 1}}); err != nil {
		t.Fatalf("目标不存在时未来 EntryID 不应使较早审计位置失效：%v", err)
	}
}

func TestMapDataQueryResponseRejectsAdminActionIDMismatch(t *testing.T) {
	target := Target{ClusterUID: "cluster-1", QueueUID: "queue-1", PartitionUID: "partition-1", PlacementEpoch: 1}
	observation := QueryObservation{OwnerGroupUID: "owner-1", SourceNodeUID: "node-1", ObservedTerm: 2, CommitIndex: 8, AppliedIndex: 8, ReadIndex: 8, Consistency: dataquery.ConsistencyLinearizable}
	auditID := queue.AuditID{OwnerGroupUID: observation.OwnerGroupUID, Position: queue.Position{Index: 3}}
	entryID := queue.EntryID{PartitionUID: target.PartitionUID, Position: queue.Position{Index: 2}}
	receipt := queue.AdminActionReceipt{
		OwnerGroupUID: observation.OwnerGroupUID, ActionID: "stored-action", Sequence: 1,
		AuditID: auditID, AuditSequence: 1, RetainFor: time.Hour,
		FirstResult: queue.Result{
			Code: queue.CodeApplied, EntryID: entryID, Generation: 1, DeliveryCount: 1,
			AppliedPosition: auditID.Position, ActionID: "stored-action", AuditID: auditID,
		},
	}
	if err := receipt.Validate(); err != nil {
		t.Fatalf("合法管理员 Action receipt 夹具无效：%v", err)
	}
	query := dataquery.Query{Kind: dataquery.KindAdminAction, Consistency: dataquery.ConsistencyLinearizable, ActionID: "requested-action"}
	action := dataquery.ProjectAction(receipt)
	value := dataquery.Value{Outcome: dataquery.OutcomeOK, Action: &action}
	if _, err := MapDataQueryResponse(target, observation, query, value); !errors.Is(err, ErrProtocol) {
		t.Fatalf("Value.ActionID 与请求 ActionID 不一致必须拒绝：%v", err)
	}
}

func TestMapDataQueryResponseRejectsStatesOnMissingAuditTarget(t *testing.T) {
	target := Target{ClusterUID: "cluster-1", QueueUID: "queue-1", PartitionUID: "partition-1", PlacementEpoch: 8}
	observation := QueryObservation{OwnerGroupUID: "owner-1", SourceNodeUID: "node-1", ObservedTerm: 2, CommitIndex: 8, AppliedIndex: 8, ReadIndex: 8, Consistency: dataquery.ConsistencyLinearizable}
	entryID := queue.EntryID{PartitionUID: target.PartitionUID, Position: queue.Position{Index: 2}}
	record := testAuditRecord(entryID, queue.Position{Index: 3}, 1, queue.CmdDiscard, queue.CodeNotFound, false, "", "")
	if err := record.Validate(); err != nil {
		t.Fatalf("未命中目标审计夹具无效：%v", err)
	}
	projected := dataquery.ProjectAudit(record)
	projected.BeforeState = queue.StateDLQ
	projected.AfterState = queue.StateAvailable
	query := dataquery.Query{Kind: dataquery.KindAudit, Consistency: dataquery.ConsistencyLinearizable, Limit: 1}
	value := dataquery.Value{Outcome: dataquery.OutcomeOK, Audits: []dataquery.AuditSummary{projected}, Page: dataquery.Page{LastSequence: 1}}
	if _, err := MapDataQueryResponse(target, observation, query, value); !errors.Is(err, ErrProtocol) {
		t.Fatalf("TargetFound=false 却携带非零 known states 必须拒绝：%v", err)
	}
}

func testAuditRecord(entryID queue.EntryID, auditPosition queue.Position, sequence uint64, operation queue.CommandKind, code queue.ResultCode, targetFound bool, before, after queue.TaskState) queue.AuditRecord {
	auditID := queue.AuditID{OwnerGroupUID: "owner-1", Position: auditPosition}
	context := queue.AuditContext{
		OwnerGroupUID: "owner-1", ActionID: queue.ActionID(fmt.Sprintf("action-%d", sequence)), Principal: "admin-test",
		Operation: operation, Target: queue.AdminTarget{QueueUID: "queue-1", PartitionUID: entryID.PartitionUID, EntryID: entryID, Generation: 0, ExpectedState: queue.StateDLQ},
		Reason: "审核通过的语义回归", Policy: queue.DefaultAuditPolicy(1),
	}
	resultGeneration := uint64(0)
	if code == queue.CodeApplied && operation != queue.CmdDiscard {
		resultGeneration = 1
	}
	return queue.AuditRecord{
		ID: auditID, Sequence: queue.RetentionSequence(sequence), Context: context,
		BeforeState: before, AfterState: after, TargetFound: targetFound,
		Result: queue.Result{Code: code, EntryID: entryID, Generation: resultGeneration, AppliedPosition: auditPosition, ActionID: context.ActionID, AuditID: auditID},
	}
}
