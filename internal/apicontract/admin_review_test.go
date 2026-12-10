package apicontract

import (
	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"testing"
)

func TestReviewEntryAdminAcceptsInitialGenerationZero(t *testing.T) {
	wire := &apiv1.EntryAdminRequest{Target: &apiv1.QueueTarget{ClusterUid: "c", QueueUid: "q", PartitionUid: "p", PlacementEpoch: 1}, EntryId: &apiv1.EntryID{PartitionUid: "p", Position: &apiv1.Position{Index: 3}}, ExpectedGeneration: 0, ExpectedLifecycleEpoch: 1, ActionId: "discard-initial", Reason: "operator decision"}
	if err := ValidateAdminRequest(wire); err != nil {
		t.Fatalf("初始generation为0的真实任务仍须允许带fence的管理请求：%v", err)
	}
}
