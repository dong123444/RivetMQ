package apicontract

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"github.com/dong123444/RivetMQ/internal/dataquery"
	"github.com/dong123444/RivetMQ/internal/queue"
)

func TestNormalizeDeliveryStatusValidGenerationZero(t *testing.T) {
	rawToken := bytes.Repeat([]byte("Q"), 32)
	wire := &apiv1.GetDeliveryStatusRequest{
		Target:     &apiv1.QueueTarget{ClusterUid: "cluster-1", QueueUid: "queue-1", PartitionUid: "partition-1", PlacementEpoch: 1},
		EntryId:    &apiv1.EntryID{PartitionUid: "partition-1", Position: &apiv1.Position{Index: 7}},
		Generation: 0,
		RawToken:   rawToken,
	}
	target, request, err := NormalizeDeliveryStatusRequest(wire)
	if err != nil {
		t.Fatalf("合法的 generation=0 Delivery 请求被拒绝：%v", err)
	}
	if target.ClusterUID != "cluster-1" || target.QueueUID != "queue-1" || target.PartitionUID != "partition-1" || target.PlacementEpoch != 1 {
		t.Fatalf("目标未按白名单规范化：%+v", target)
	}
	query := request.Query()
	if query.Kind != dataquery.KindDeliveryStatus || query.Consistency != dataquery.ConsistencyLinearizable {
		t.Fatalf("Delivery 请求未规范为线性能力查询：kind=%v consistency=%v", query.Kind, query.Consistency)
	}
	jsonValue, err := json.Marshal(request)
	if err != nil {
		t.Fatal(err)
	}
	formatted := fmt.Sprintf("%v %#v %s", request, request, jsonValue)
	if bytes.Contains([]byte(formatted), rawToken) {
		t.Fatal("规范化 Delivery 能力请求的默认格式或 JSON 泄露了raw token")
	}
}

func TestMapDeliveryStatusResponseMapsMatchedReceipt(t *testing.T) {
	target := Target{ClusterUID: "cluster-1", QueueUID: "queue-1", PartitionUID: "partition-1", PlacementEpoch: 1}
	observation := QueryObservation{
		OwnerGroupUID: "owner-1", SourceNodeUID: "node-1", ObservedTerm: 3,
		CommitIndex: 8, AppliedIndex: 8, ReadIndex: 8, Consistency: dataquery.ConsistencyLinearizable,
	}
	view := dataquery.DeliveryView{
		State: dataquery.DeliveryActive,
		Receipts: dataquery.MatchingReceipts{Renew: &dataquery.MatchingRenew{
			FromRevision: 1, ToRevision: 2, Duration: 5,
			FirstResult: queue.Result{
				Code:       queue.CodeApplied,
				EntryID:    queue.EntryID{PartitionUID: "partition-1", Position: queue.Position{Index: 1}},
				Generation: 0, DeliveryCount: 1, LeaseRevision: 2, LeaseDuration: 5,
				AppliedPosition: queue.Position{Index: 4},
			},
		}},
		LeaseRevision: 2, LeaseDuration: 5, DeliveryCount: 1,
	}
	response, err := MapDeliveryStatusResponse(target, observation, view)
	if err != nil {
		t.Fatalf("合法线性化 Delivery 状态映射失败：%v", err)
	}
	if response.GetState() != apiv1.DeliveryState_DELIVERY_STATE_ACTIVE || response.GetLeaseRevision() != 2 || response.GetLeaseDurationNanos() != 5 || response.GetDeliveryCount() != 1 {
		t.Fatalf("Delivery 当前资格字段错误：%+v", response)
	}
	if response.GetObservation().GetReadIndex() != 8 || response.GetObservation().GetAppliedIndex() != 8 {
		t.Fatalf("线性读取证明未被保留：%+v", response.GetObservation())
	}
	if response.GetMatchingReceipts().GetRenew() == nil || response.GetMatchingReceipts().GetRenew().GetFirstResult().GetCode() != apiv1.ResultCode_RESULT_CODE_APPLIED {
		t.Fatalf("匹配的首次续租回执未映射：%+v", response.GetMatchingReceipts())
	}
}

func TestMapDeliveryStatusRejectsMissingReceiptPositionAndInactiveLeaseDetails(t *testing.T) {
	target := Target{ClusterUID: "cluster-1", QueueUID: "queue-1", PartitionUID: "partition-1", PlacementEpoch: 1}
	observation := QueryObservation{OwnerGroupUID: "owner-1", SourceNodeUID: "node-1", ObservedTerm: 2, CommitIndex: 8, AppliedIndex: 8, ReadIndex: 8, Consistency: dataquery.ConsistencyLinearizable}
	missingPosition := dataquery.DeliveryView{
		State: dataquery.DeliveryActive, LeaseRevision: 2, LeaseDuration: 5, DeliveryCount: 1,
		Receipts: dataquery.MatchingReceipts{Renew: &dataquery.MatchingRenew{
			FromRevision: 1, ToRevision: 2, Duration: 5,
			FirstResult: queue.Result{Code: queue.CodeApplied, EntryID: queue.EntryID{PartitionUID: "partition-1", Position: queue.Position{Index: 1}}, Generation: 0, DeliveryCount: 1, LeaseRevision: 2, LeaseDuration: 5},
		}},
	}
	if _, err := MapDeliveryStatusResponse(target, observation, missingPosition); !errors.Is(err, ErrProtocol) {
		t.Fatalf("缺少持久回执position的线性结果错误=%v，期望 protocol", err)
	}
	inactiveWithLease := dataquery.DeliveryView{State: dataquery.DeliveryInactiveOrResultNotRetained, LeaseRevision: 1}
	if _, err := MapDeliveryStatusResponse(target, observation, inactiveWithLease); !errors.Is(err, ErrProtocol) {
		t.Fatalf("INACTIVE带当前lease详情错误=%v，期望 protocol", err)
	}
	badObservation := observation
	badObservation.ReadIndex = 0
	if _, err := MapDeliveryStatusResponse(target, badObservation, dataquery.DeliveryView{State: dataquery.DeliveryInactiveOrResultNotRetained}); !errors.Is(err, ErrProtocol) {
		t.Fatalf("缺失线性ReadIndex错误=%v，期望 protocol", err)
	}
}

func TestMapDeliveryStatusAcceptsRealNACKReceiptWithoutLeaseDetails(t *testing.T) {
	target := Target{ClusterUID: "cluster-1", QueueUID: "queue-1", PartitionUID: "partition-1", PlacementEpoch: 1}
	observation := QueryObservation{OwnerGroupUID: "owner-1", SourceNodeUID: "node-1", ObservedTerm: 3, CommitIndex: 8, AppliedIndex: 8, ReadIndex: 8, Consistency: dataquery.ConsistencyLinearizable}
	rawToken := bytes.Repeat([]byte{0x31}, 32)
	entryID := queue.EntryID{PartitionUID: target.PartitionUID, Position: queue.Position{Index: 2}}
	policy := queue.DefaultTaskPolicy(1)
	task := queue.TaskRecord{
		QueueUID: target.QueueUID, ID: entryID, Metadata: queue.EnvelopeMetadata{MessageID: "message-1"}, Policy: policy,
		State: queue.StateLeased, DeliveryCount: 1, HasActiveToken: true,
		ActiveTokenHash: queue.TokenHash(sha256.Sum256(rawToken)), LeaseRevision: 1, LeaseDuration: policy.LeaseDuration,
	}
	if err := task.Validate(); err != nil {
		t.Fatalf("真实 NACK 前租约任务夹具无效：%v", err)
	}
	viewState := queue.QueueState{
		QueueUID: target.QueueUID, PartitionUID: target.PartitionUID, OwnerGroupUID: "owner-1",
		Fence: queue.QueueFence{Epoch: 1, Mode: queue.ModeActive, Position: queue.Position{Index: 3}}, OwnerState: queue.OwnerActive,
	}
	readView := &deliveryStatusReadView{queueState: viewState, task: task, hasTask: true}
	command := queue.Command{
		Kind: queue.CmdRetryableNACK, QueueUID: target.QueueUID, PartitionUID: target.PartitionUID,
		EntryID: entryID, Generation: 0,
		NACK: &queue.NACKInput{TokenHash: task.ActiveTokenHash, ExpectedRevision: 1, RetryDelay: time.Second, NextRetryGeneration: 1, Reason: "temporary failure"},
	}
	batch, firstResult, _, err := queue.Reduce(readView, command, queue.ApplyContext{QueueUID: target.QueueUID, PartitionUID: target.PartitionUID, Position: queue.Position{Index: 4}})
	if err != nil || firstResult.Code != queue.CodeApplied || len(batch.TaskWrites) != 1 || len(batch.DispositionReceiptWrites) != 1 {
		t.Fatalf("真实 RetryableNACK reducer 结果构造失败：result=%+v writes=%d receipts=%d err=%v", firstResult, len(batch.TaskWrites), len(batch.DispositionReceiptWrites), err)
	}
	receipt := batch.DispositionReceiptWrites[0]
	after := batch.TaskWrites[0]
	if err := after.Validate(); err != nil {
		t.Fatalf("真实 NACK 后任务夹具无效：%v", err)
	}
	if receipt.FromRevision != 1 || receipt.FirstResult.LeaseRevision != 0 || receipt.FirstResult.LeaseDuration != 0 {
		t.Fatalf("reducer NACK receipt lease 字段错误：%+v", receipt)
	}
	request, err := dataquery.NewDeliveryRequest(entryID, 0, rawToken)
	if err != nil {
		t.Fatal(err)
	}
	view := dataquery.ProjectDelivery(request.Query(), &after, nil, nil, &receipt)
	if view.State != dataquery.DeliveryInactiveOrResultNotRetained || view.Receipts.Disposition == nil ||
		view.Receipts.Disposition.FromRevision != 1 || view.Receipts.Disposition.FirstResult.LeaseRevision != 0 || view.Receipts.Disposition.FirstResult.LeaseDuration != 0 {
		t.Fatalf("ProjectDelivery 未保留真实 NACK 首回执/状态：%+v", view)
	}
	response, err := MapDeliveryStatusResponse(target, observation, view)
	if err != nil {
		t.Fatalf("NACK 首次结果的租约字段为零且 FromRevision=1 应合法：%v", err)
	}
	got := response.GetMatchingReceipts().GetDisposition()
	if got == nil || got.GetFromRevision() != 1 || got.GetFirstResult().GetLeaseRevision() != 0 || got.GetFirstResult().GetLeaseDurationNanos() != 0 {
		t.Fatalf("NACK回执映射错误：%+v", got)
	}
}

type deliveryStatusReadView struct {
	queueState queue.QueueState
	task       queue.TaskRecord
	hasTask    bool
}

func (v *deliveryStatusReadView) Queue() queue.QueueState { return v.queueState }
func (v *deliveryStatusReadView) Task(id queue.EntryID) (queue.TaskRecord, bool) {
	return v.task, v.hasTask && id == v.task.ID
}
func (*deliveryStatusReadView) RenewReceipt(queue.EntryID) (queue.RenewReceipt, bool) {
	return queue.RenewReceipt{}, false
}
func (*deliveryStatusReadView) CompletionReceipt(queue.EntryID) (queue.CompletionReceipt, bool) {
	return queue.CompletionReceipt{}, false
}
func (*deliveryStatusReadView) DispositionReceipt(queue.EntryID) (queue.DispositionReceipt, bool) {
	return queue.DispositionReceipt{}, false
}
func (v *deliveryStatusReadView) Retention() queue.RetentionState {
	return queue.RetentionState{OwnerGroupUID: v.queueState.OwnerGroupUID}
}
func (*deliveryStatusReadView) TerminalReceipt(queue.RetentionSequence) (queue.TerminalReceipt, bool) {
	return queue.TerminalReceipt{}, false
}
func (*deliveryStatusReadView) AuditRecord(queue.RetentionSequence) (queue.AuditRecord, bool) {
	return queue.AuditRecord{}, false
}
func (*deliveryStatusReadView) AdminAction(queue.ActionID) (queue.AdminActionReceipt, bool) {
	return queue.AdminActionReceipt{}, false
}
func (*deliveryStatusReadView) AdminActionBySequence(queue.RetentionSequence) (queue.AdminActionReceipt, bool) {
	return queue.AdminActionReceipt{}, false
}
