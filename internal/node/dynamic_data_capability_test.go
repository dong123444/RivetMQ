package node

import (
	"context"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/queue"
)

func TestDataAutoManagement(t *testing.T) {
	controller, data, receipt := dataActivationFixture(t, false)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if result, err := controller.ActivateDataNode(ctx, meta.AdminContext{ActionID: "auto-data-activate", Principal: "test", Reason: "自动服务纵向验证"}, receipt); err != nil || result.Code != meta.CodeApplied {
		t.Fatal(result, err)
	}
	activateServiceControllerForTest(t, ctx, controller, controller)
	waitServiceOwnedForTest(t, ctx, controller)
	owned := waitServiceOwnedForTest(t, ctx, data)
	role := meta.RoleRecord{ID: "root", Revision: 1, Grants: []meta.Grant{{Permission: meta.PermissionCredentialManage, Resource: meta.Resource{Kind: meta.ResourceCluster, ClusterUID: controller.options.ClusterUID}}}}
	credential := meta.CredentialRecord{ID: "00000000000000000000000000000001", SecretHash: [32]byte{1}, Principal: "test", Roles: []meta.RoleID{"root"}, Status: meta.CredentialActive, Revision: 1, SecurityEpoch: 1}
	proposal, err := controller.BootstrapSecurity(ctx, meta.BootstrapSecurityInput{Credential: credential, Role: role})
	if err != nil {
		t.Fatal(err)
	}
	if out := waitMetaOutcome(t, ctx, proposal.Done); out.Err != nil || out.Result.Code != meta.CodeApplied {
		t.Fatal(out)
	}
	data.serviceDataPausedForTest.Store(false)
	for !data.registered.Load() || !data.authInstalled.Load() {
		select {
		case <-ctx.Done():
			t.Fatal("D未自动完成真实登记和管理安装", ctx.Err())
		case <-time.After(25 * time.Millisecond):
		}
	}
	proof, err := controller.ReadMeta(ctx, metastore.Query{Kind: metastore.QueryService, Instance: owned.Claim.Instance})
	if err != nil || proof.Value.Service == nil || proof.Value.Service.ManagementInstall == nil || proof.Value.Service.ManagementInstall.Claim != owned.Claim || proof.Value.Service.ManagementInstall.Use != meta.AuthorityManagement {
		t.Fatal("本地状态未对应实际Meta安装回执", err)
	}
	if data.meta.Load() != nil || data.dataAuthorityInstalled.Load() {
		t.Fatal("管理安装越权成为Meta或DATA资格")
	}
}

func TestDynamicDataOwnerCapabilityUsesCurrentMetaContext(t *testing.T) {
	ctx, controller, data, _, original := ownDataGrantFixture(t)
	definition, _ := createOwnLayoutForTest(t, ctx, controller, data)
	// 本用例手动验证原grant与安装，不启动会竞争唯一发送槽的自动授权任务。
	// 分区仍通过真实自身布局查询、WAL打开与创建门禁协议准备。
	var topology *metastore.QueueTopology
	for ctx.Err() == nil {
		if err := data.reconcileDataAssignments(ctx); err == nil {
			_ = data.refreshGates(ctx)
		}
		proof, err := controller.ReadMeta(ctx, metastore.Query{Kind: metastore.QueryQueueTopology, QueueUID: definition.UID})
		if err != nil {
			t.Fatal(err)
		}
		if proof.Value.Topology != nil && proof.Value.Topology.Definition.Mode == queue.ModeActive {
			topology = proof.Value.Topology
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if topology == nil {
		t.Fatal("D实际分区未完成创建")
	}
	data.serviceDataPausedForTest.Store(true)
	part := topology.Partitions[0]
	digest, err := meta.ServiceTargetPlacementDigest(part)
	if err != nil {
		t.Fatal(err)
	}
	target := queue.ServiceTarget{ClusterUID: string(data.options.ClusterUID), MetaGroupUID: string(data.options.MetaGroupUID), QueueUID: definition.UID, PartitionUID: part.UID, OwnerGroupUID: part.OwnerGroupUID, LifecycleEpoch: topology.Definition.LifecycleEpoch, PlacementEpoch: part.PlacementEpoch, PlacementDigest: digest}
	admin := meta.AdminContext{ActionID: "dynamic-owner-grant", Principal: "node", Reason: "当前动态owner实际目标"}
	input, err := data.sessionSigner.SignServiceDataGrant(admin, meta.GrantServiceDataInput{Claim: *data.serviceClaim.Load(), SecurityEpoch: original.SecurityEpoch, SecurityDigest: original.SecurityDigest, Targets: []queue.ServiceTarget{target}, Nonce: randomNonce()})
	if err != nil {
		t.Fatal(err)
	}
	granted, err := data.requestServiceDataGrant(ctx, admin, input)
	if err != nil || granted.Grant == nil {
		t.Logf("OWNER_GRANT_DIAG error_type=%T slots=%d refresh_slots=%d paused=%t current_claim=%t", err, len(data.dataServiceSlots), len(data.refreshSlots), data.serviceDataPausedForTest.Load(), data.serviceClaim.Load() != nil && *data.serviceClaim.Load() == input.Claim)
		probeCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		originalResult, readErr := data.readServiceDataGrantResult(probeCtx, admin, input)
		t.Logf("OWNER_GRANT_DIAG original_grant_present=%t read_error_type=%T", originalResult.Grant != nil, readErr)
		t.Fatal("当前D原grant未持久提交", err)
	}
	probe, err := controller.callTargetCapabilityControl(ctx, data.options.NodeUID, *granted.Grant, target, meta.ServiceTargetProbeKind)
	if err != nil || probe.TargetProbe == nil || probe.TargetProbe.Reporter != input.Claim || !probe.TargetProbe.Leader {
		t.Fatal("动态D owner路由探测被Meta副本假设阻断", err)
	}
	if _, err := controller.observeServiceCapabilityOn(ctx, data.options.NodeUID, *granted.Grant, target); err == nil {
		t.Fatal("未安装capability便发布资格观察")
	}
	applied, err := controller.installServiceCapabilityOn(ctx, data.options.NodeUID, *granted.Grant, target)
	if err != nil || applied.Code != queue.ServiceFenceApplied {
		t.Fatal("原Meta grant未持久安装到真实D owner", err)
	}
	observed, err := controller.observeServiceTargetForMeta(ctx, data.options.NodeUID, *granted.Grant, target)
	if err != nil || observed.Observation.Reporter != input.Claim || observed.Observation.ReadIndex < applied.AppliedPosition.Index || observed.Observation.Capability.Input.GrantActionID != string(admin.ActionID) {
		t.Fatal("D没有取得新quorum持久head观察", err)
	}
	forged := granted.Grant.Clone()
	forged.SecurityEpoch++
	forged.Digest, err = meta.ServiceDataGrantDigest(forged)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := controller.installServiceCapabilityOn(ctx, data.options.NodeUID, forged, target); err == nil {
		t.Fatal("重算摘要并由真实协调者签名的伪grant绕过原Meta来源")
	}
	if data.meta.Load() != nil || data.dataAuthorityInstalled.Load() {
		t.Fatal("控制上下文冒充Meta或业务DATA资格")
	}
	options := data.options
	if err := data.Close(ctx); err != nil {
		t.Fatal(err)
	}
	next := openDataRuntimeFixture(t, options)
	waitServiceOwnedForTest(t, ctx, next)
	next.serviceDataPausedForTest.Store(false)
	if _, err := controller.callTargetCapabilityControl(ctx, next.options.NodeUID, *granted.Grant, target, meta.ServiceTargetProbeKind); err == nil {
		t.Fatal("旧subject代次在owner重开后仍被接受")
	}
}
