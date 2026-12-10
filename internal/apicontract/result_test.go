package apicontract

import (
	"errors"
	"strings"
	"testing"
	"unicode/utf8"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"github.com/dong123444/RivetMQ/internal/queue"
	"google.golang.org/protobuf/proto"
)

func TestMapQueueResultCoversEveryQueueCode(t *testing.T) {
	target := testContractTarget()
	cases := []struct {
		queue queue.ResultCode
		api   apiv1.ResultCode
	}{
		{queue.CodeApplied, apiv1.ResultCode_RESULT_CODE_APPLIED},
		{queue.CodeAlreadyApplied, apiv1.ResultCode_RESULT_CODE_ALREADY_APPLIED},
		{queue.CodeStaleFence, apiv1.ResultCode_RESULT_CODE_STALE_FENCE},
		{queue.CodeConflict, apiv1.ResultCode_RESULT_CODE_CONFLICT},
		{queue.CodeInvalidState, apiv1.ResultCode_RESULT_CODE_INVALID_STATE},
		{queue.CodeNotFound, apiv1.ResultCode_RESULT_CODE_NOT_FOUND},
		{queue.CodeQueueIDMismatch, apiv1.ResultCode_RESULT_CODE_QUEUE_ID_MISMATCH},
		{queue.CodeQueueDeleted, apiv1.ResultCode_RESULT_CODE_QUEUE_DELETED},
		{queue.CodeInvalidCommand, apiv1.ResultCode_RESULT_CODE_INVALID_COMMAND},
	}
	for _, tc := range cases {
		t.Run(string(tc.queue), func(t *testing.T) {
			input := queue.Result{Code: tc.queue}
			if tc.queue == queue.CodeApplied || tc.queue == queue.CodeAlreadyApplied {
				input.AppliedPosition = queue.Position{Index: 9, Ordinal: 2}
			}
			got, err := MapQueueResult(target, input)
			if err != nil || got.GetCode() != tc.api {
				t.Fatalf("映射 %s: code=%s err=%v", tc.queue, got.GetCode(), err)
			}
		})
	}
}

func TestMapQueueResultRequiresAppliedPositionAndValidEntry(t *testing.T) {
	target := testContractTarget()
	if _, err := MapQueueResult(target, queue.Result{Code: queue.CodeApplied}); !errors.Is(err, ErrProtocol) {
		t.Fatalf("成功缺少 applied 位置应拒绝: %v", err)
	}
	if _, err := MapQueueResult(target, queue.Result{Code: queue.CodeApplied, AppliedPosition: queue.Position{Index: 4}, EntryID: queue.EntryID{PartitionUID: target.PartitionUID, Position: queue.Position{Index: 5}}}); !errors.Is(err, ErrProtocol) {
		t.Fatalf("EntryID 晚于命令位置应拒绝: %v", err)
	}
	if _, err := MapQueueResult(target, queue.Result{Code: queue.CodeApplied, AppliedPosition: queue.Position{Index: 4}, EntryID: queue.EntryID{PartitionUID: "other", Position: queue.Position{Index: 3}}}); !errors.Is(err, ErrProtocol) {
		t.Fatalf("其他分区 EntryID 应拒绝: %v", err)
	}
}

func TestUnknownAfterCallDiscardsCauseAndHasNoRetrySignal(t *testing.T) {
	got, err := UnknownAfterCall(testContractTarget(), errors.New("sensitive transport detail"))
	if err != nil || got.GetCode() != apiv1.ResultCode_RESULT_CODE_OUTCOME_UNKNOWN {
		t.Fatalf("调用后失败必须固定 UNKNOWN: result=%v err=%v", got, err)
	}
	if got.GetAppliedPosition() != nil || got.GetEntryId() != nil || strings.Contains(got.String(), "sensitive transport detail") {
		t.Fatalf("UNKNOWN 不得携带伪造裁决或 cause: %v", got)
	}
}

func TestLocalRejectionCannotClaimCommittedOrStateMachineResult(t *testing.T) {
	for _, code := range []apiv1.ResultCode{
		apiv1.ResultCode_RESULT_CODE_APPLIED,
		apiv1.ResultCode_RESULT_CODE_ALREADY_APPLIED,
		apiv1.ResultCode_RESULT_CODE_OUTCOME_UNKNOWN,
		apiv1.ResultCode_RESULT_CODE_NOT_FOUND,
		apiv1.ResultCode_RESULT_CODE_NOT_LEADER,
		apiv1.ResultCode_RESULT_CODE_RESULT_NOT_RETAINED,
	} {
		if _, err := LocalRejection(testContractTarget(), code); !errors.Is(err, ErrInvalidArgument) {
			t.Errorf("LocalRejection(%s) 应拒绝: %v", code, err)
		}
	}
	got, err := LocalRejection(testContractTarget(), apiv1.ResultCode_RESULT_CODE_PERMISSION_DENIED)
	if err != nil || got.GetCode() != apiv1.ResultCode_RESULT_CODE_PERMISSION_DENIED {
		t.Fatalf("本地授权拒绝映射失败: result=%v err=%v", got, err)
	}
}

func TestNormalizeOperationResultRejectsWrongTargetOrSuccessWithoutPosition(t *testing.T) {
	good := &apiv1.OperationResult{Code: apiv1.ResultCode_RESULT_CODE_APPLIED, Target: targetProto(testContractTarget())}
	if _, err := NormalizeOperationResult(testContractTarget(), good); !errors.Is(err, ErrProtocol) {
		t.Fatalf("成功缺应用位置应拒绝: %v", err)
	}
	good.AppliedPosition = &apiv1.Position{Index: 4}
	good.Target.PartitionUid = "other"
	if _, err := NormalizeOperationResult(testContractTarget(), good); !errors.Is(err, ErrProtocol) {
		t.Fatalf("错目标响应应拒绝: %v", err)
	}
}

func TestResultBuildersRejectInvalidTarget(t *testing.T) {
	invalid := Target{ClusterUID: "cluster-a", QueueUID: "queue-a", PartitionUID: "partition-a"}
	if _, err := MapQueueResult(invalid, queue.Result{Code: queue.CodeNotFound}); err == nil {
		t.Error("MapQueueResult 接受了 placement epoch 为零的目标")
	}
	if _, err := UnknownAfterCall(invalid, errors.New("transport failure")); err == nil {
		t.Error("UnknownAfterCall 接受了 placement epoch 为零的目标")
	}
	if _, err := LocalRejection(invalid, apiv1.ResultCode_RESULT_CODE_PERMISSION_DENIED); err == nil {
		t.Error("LocalRejection 接受了 placement epoch 为零的目标")
	}
}

func TestMapQueueResultRejectsMalformedAuditAndActionMetadata(t *testing.T) {
	target := testContractTarget()
	base := queue.Result{Code: queue.CodeApplied, AppliedPosition: queue.Position{Index: 4}}
	base.AuditID = queue.AuditID{OwnerGroupUID: "owner-a", Position: queue.Position{Index: 0}}
	base.ActionID = "action-a"
	if _, err := MapQueueResult(target, base); err == nil {
		t.Error("AuditID 的 position 为零时应拒绝")
	}

	badAction := queue.Result{Code: queue.CodeApplied, AppliedPosition: queue.Position{Index: 4}, ActionID: queue.ActionID(string([]byte{0xff}))}
	badAction.AuditID = queue.AuditID{OwnerGroupUID: "owner-a", Position: queue.Position{Index: 4}}
	if utf8.ValidString(string(badAction.ActionID)) {
		t.Fatal("测试哨兵意外成为合法 UTF-8")
	}
	if _, err := MapQueueResult(target, badAction); err == nil {
		t.Error("非法 UTF-8 ActionID 应拒绝")
	}

	unpaired := queue.Result{Code: queue.CodeApplied, AppliedPosition: queue.Position{Index: 4}, ActionID: "action-a"}
	if _, err := MapQueueResult(target, unpaired); err == nil {
		t.Error("没有 AuditID 的 ActionID 应拒绝")
	}
}

func TestNormalizeOperationResultValidatesEveryPresentPositionAndAudit(t *testing.T) {
	target := testContractTarget()
	queueResult := queue.Result{
		Code: queue.CodeApplied, AppliedPosition: queue.Position{Index: 4}, ActionID: "action-a",
		AuditID: queue.AuditID{OwnerGroupUID: "owner-a", Position: queue.Position{Index: 4}},
	}
	mapped, err := MapQueueResult(target, queueResult)
	if err != nil {
		t.Fatalf("合法审计结果映射失败: %v", err)
	}
	normalized, err := NormalizeOperationResult(target, mapped)
	if err != nil || normalized.GetAuditId().GetOwnerGroupUid() != "owner-a" || normalized.GetActionId() != "action-a" {
		t.Fatalf("合法审计结果规范化失败: result=%v err=%v", normalized, err)
	}
	if _, err := proto.Marshal(normalized); err != nil {
		t.Fatalf("合法审计结果无法编码: %v", err)
	}
	emptyOwner := proto.Clone(normalized).(*apiv1.OperationResult)
	emptyOwner.GetAuditId().OwnerGroupUid = ""
	if _, err := NormalizeOperationResult(target, emptyOwner); err == nil {
		t.Fatal("位置有效但 OwnerGroupUID 为空的审计结果应拒绝")
	}

	malformedApplied := &apiv1.OperationResult{
		Code: apiv1.ResultCode_RESULT_CODE_NOT_FOUND, Target: targetProto(target),
		AppliedPosition: &apiv1.Position{Ordinal: 1},
	}
	if _, err := NormalizeOperationResult(target, malformedApplied); err == nil {
		t.Error("非成功响应中存在的零 index applied position 也应拒绝")
	}

	badAudits := []*apiv1.OperationResult{
		{Code: apiv1.ResultCode_RESULT_CODE_NOT_FOUND, Target: targetProto(target), AuditId: &apiv1.AuditID{Position: &apiv1.Position{Index: 1}}, ActionId: "action-a"},
		{Code: apiv1.ResultCode_RESULT_CODE_NOT_FOUND, Target: targetProto(target), AuditId: &apiv1.AuditID{OwnerGroupUid: "owner-a", Position: &apiv1.Position{}}},
		{Code: apiv1.ResultCode_RESULT_CODE_NOT_FOUND, Target: targetProto(target), AppliedPosition: &apiv1.Position{Index: 2}, AuditId: &apiv1.AuditID{OwnerGroupUid: "owner-a", Position: &apiv1.Position{Index: 1}}, ActionId: "action-a"},
		{Code: apiv1.ResultCode_RESULT_CODE_NOT_FOUND, Target: targetProto(target), ActionId: "action-a"},
	}
	for i, wire := range badAudits {
		if _, err := NormalizeOperationResult(target, wire); err == nil {
			t.Errorf("malformed ActionID/AuditID case %d 应拒绝", i)
		}
	}
}

func testContractTarget() Target {
	return Target{ClusterUID: "cluster-a", QueueUID: "queue-a", PartitionUID: "partition-a", PlacementEpoch: 2}
}
