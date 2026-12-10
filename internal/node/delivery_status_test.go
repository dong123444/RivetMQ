package node

import (
	"reflect"
	"testing"

	"github.com/dong123444/RivetMQ/internal/dataquery"
)

func TestDeliveryStatusAuthorizedUsesRealConsumeSessionAndGenerationZeroClaim(t *testing.T) {
	f := newNodeDataReadFixture(t)
	rawToken := []byte("0123456789abcdef0123456789abcdef")
	claimFixtureTask(t, f, rawToken)
	request, err := dataquery.NewDeliveryRequest(f.entryID, 0, rawToken)
	if err != nil {
		t.Fatal(err)
	}
	proof, err := f.runtime.GetDeliveryStatusAuthorized(f.ctx, f.session, f.scope, request)
	if err != nil {
		t.Fatalf("真实 consume session 与活动 generation-0 token 的合法 Delivery 查询应成功：%v", err)
	}
	if proof.Scope != f.scope || proof.Value.Delivery == nil || proof.Value.Delivery.State != dataquery.DeliveryActive || proof.Value.Delivery.DeliveryCount != 1 {
		t.Fatalf("读取证明没有返回该次 Claim 的活动状态：%+v", proof)
	}
	if proof.Value.Delivery.LeaseRevision == 0 || proof.Value.Delivery.LeaseDuration != f.policy.LeaseDuration {
		t.Fatalf("活动 Delivery 证明缺少当前租约信息：%+v", proof.Value.Delivery)
	}
	if proof.Value.Task != nil || len(proof.Value.Messages) != 0 {
		t.Fatalf("Delivery 查询返回了任务详情或列表：%+v", proof.Value)
	}
	wrongToken, err := dataquery.NewDeliveryRequest(f.entryID, 0, []byte("abcdef0123456789abcdef0123456789"))
	if err != nil {
		t.Fatal(err)
	}
	wrongProof, err := f.runtime.GetDeliveryStatusAuthorized(f.ctx, f.session, f.scope, wrongToken)
	if err != nil {
		t.Fatalf("错误token的能力查询应返回统一无活动投影：%v", err)
	}
	missingID := f.entryID
	missingID.Position.Index += 10000
	missing, err := dataquery.NewDeliveryRequest(missingID, 0, rawToken)
	if err != nil {
		t.Fatal(err)
	}
	missingProof, err := f.runtime.GetDeliveryStatusAuthorized(f.ctx, f.session, f.scope, missing)
	if err != nil {
		t.Fatalf("不存在任务的能力查询应返回统一无活动投影：%v", err)
	}
	if wrongProof.Value.Delivery == nil || missingProof.Value.Delivery == nil || !reflect.DeepEqual(wrongProof.Value.Delivery, missingProof.Value.Delivery) {
		t.Fatalf("错误token与不存在任务泄露不同投影：wrong=%+v missing=%+v", wrongProof.Value.Delivery, missingProof.Value.Delivery)
	}
}
