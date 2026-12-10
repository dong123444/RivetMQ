package node

import (
	"testing"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"github.com/dong123444/RivetMQ/internal/queue"
)

func TestPublicNodeStatusReportsLocalAuthorityState(t *testing.T) {
	f := newPublicRuntimeFixture(t)
	response, err := f.runtime.publicNodeStatus(f.ctx, f.adminSession(t), &apiv1.GetNodeStatusRequest{ClusterUid: string(f.options.ClusterUID)})
	if err != nil {
		t.Fatalf("查询本机状态失败: %v", err)
	}
	status, ok := response.(*apiv1.GetNodeStatusResponse)
	if !ok || status.GetConsistency() != apiv1.Consistency_CONSISTENCY_EVENTUAL || status.GetObservation().GetSourceNodeUid() != string(f.options.NodeUID) {
		t.Fatalf("本机状态响应不符合EVENTUAL来源约束: %#v", response)
	}
	if status.GetServiceEpoch() == 0 || status.GetRuntimePhase() != "REGISTERED" || !status.GetManagementInstalled() || !status.GetManagementReady() {
		t.Fatalf("本机Management运行状态缺失或未就绪: %+v", status)
	}
	if status.GetDataReady() && !status.GetDataInstalled() {
		t.Fatalf("DATA READY 不可早于安装标记: %+v", status)
	}
}

func TestPublicPartitionStatusUsesRealAppliedDataCounts(t *testing.T) {
	f := newNodeDataReadFixture(t)
	response, err := f.runtime.publicPartitionStatus(f.ctx, f.session, &apiv1.GetPartitionStatusRequest{
		Target:      &apiv1.QueueTarget{ClusterUid: string(f.runtime.options.ClusterUID), QueueUid: string(f.scope.QueueUID), PartitionUid: string(f.scope.PartitionUID), PlacementEpoch: 1},
		Consistency: apiv1.Consistency_CONSISTENCY_LINEARIZABLE,
	})
	if err != nil {
		t.Fatalf("公共分区状态查询失败: %v", err)
	}
	status, ok := response.(*apiv1.GetPartitionStatusResponse)
	if !ok || status.GetOutcome() != apiv1.QueryOutcome_QUERY_OUTCOME_OK || status.GetStatus() == nil {
		t.Fatalf("公共分区状态响应无效: %#v", response)
	}
	if !status.GetStatus().GetAvailableCountKnown() || status.GetStatus().GetAvailableCount() != 1 {
		t.Fatalf("状态计数未对应真实已提交 Publish: %+v", status.GetStatus())
	}
	if status.GetStatus().GetObservation().GetConsistency() != apiv1.Consistency_CONSISTENCY_LINEARIZABLE || status.GetStatus().GetObservation().GetReadIndex() == 0 {
		t.Fatalf("计数缺少 Data ReadIndex 证明: %+v", status.GetStatus().GetObservation())
	}
	group := f.runtime.groupForQueuePart(f.scope.QueueUID, f.scope.PartitionUID)
	if group == nil {
		t.Fatal("缺少实际分区 owner")
	}
	target := group.runner.Status().DataTarget
	if target.Validate() != nil || !f.runtime.hasServingDataTarget([]queue.ServiceTarget{target}) {
		t.Fatal("实际已授权分区应被计入本机 DATA ready")
	}
	target.PlacementEpoch++
	if f.runtime.hasServingDataTarget([]queue.ServiceTarget{target}) {
		t.Fatal("不同放置代次不能被计入本机 DATA ready")
	}
}
