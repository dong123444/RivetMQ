package node

import (
	"context"
	"errors"
	"github.com/dong123444/RivetMQ/internal/metaraft"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/queue"
)

func TestOwnServiceDataPlanIssuesOnceAndReusesCurrentGrant(t *testing.T) {
	ctx, controller, subject, _, expected := ownDataGrantFixture(t)
	planner, ok := any(subject).(interface {
		reconcileOwnDataGrant(context.Context, []queue.QueueUID) (*meta.ServiceDataGrant, error)
	})
	if !ok {
		t.Fatal("缺少基于原子规划投影的本机授权协调")
	}
	first, err := planner.reconcileOwnDataGrant(ctx, []queue.QueueUID{expected.Targets[0].QueueUID})
	if err != nil || first == nil || first.Validate() != nil || first.Claim != expected.Claim || !reflect.DeepEqual(first.Targets, expected.Targets) || first.SecurityEpoch != expected.SecurityEpoch || first.SecurityDigest != expected.SecurityDigest {
		t.Fatal("未从真实原子规划提交完整当前授权", err)
	}
	second, err := planner.reconcileOwnDataGrant(ctx, []queue.QueueUID{expected.Targets[0].QueueUID})
	if err != nil || second == nil || second == first || !reflect.DeepEqual(*first, *second) {
		t.Fatal("相同当前资源产生第二次grant或共享可变记录", err)
	}
	admin := meta.AdminContext{ActionID: "plan-never-submitted", Principal: "node", Reason: "验证查无时恢复原授权动作"}
	pending, err := subject.sessionSigner.SignServiceDataGrant(admin, expected)
	if err != nil {
		t.Fatal(err)
	}
	subject.pendingOwnDataGrant = &pendingOwnDataGrant{Admin: admin, Input: pending}
	grant, err := planner.reconcileOwnDataGrant(ctx, []queue.QueueUID{expected.Targets[0].QueueUID})
	if err != nil || grant == nil || grant.Validate() != nil || subject.pendingOwnDataGrant != nil {
		t.Fatal("已线性证明查无后未恢复原DATA授权", err)
	}
	proof, err := controller.ReadMeta(ctx, metastore.Query{Kind: metastore.QueryAction, ActionID: admin.ActionID})
	if err != nil || !proof.Value.Found || proof.Value.Action == nil {
		t.Fatal("恢复没有沿用原ActionID", err)
	}
	auditProof, err := controller.ReadMeta(ctx, metastore.Query{Kind: metastore.QueryAudit, AuditSequence: proof.Value.Action.AuditSequence})
	audit := auditProof.Value.Audit
	if err != nil || !auditProof.Value.Found || audit == nil || audit.Context != admin || audit.GrantRequest == nil || !reflect.DeepEqual(*audit.GrantRequest, pending) || audit.Position != grant.Position {
		t.Fatal("恢复授权未保留原签名请求或提交位置", err)
	}
	recoveredAgain, err := planner.reconcileOwnDataGrant(ctx, []queue.QueueUID{expected.Targets[0].QueueUID})
	if err != nil || recoveredAgain == nil || !reflect.DeepEqual(*grant, *recoveredAgain) {
		t.Fatal("已提交的原授权结果未能幂等恢复", err)
	}
}

func TestOwnServiceDataPlanRecoversAlreadyCommittedPendingGrant(t *testing.T) {
	ctx, controller, subject, admin, input := ownDataGrantFixture(t)
	result, err := subject.requestServiceDataGrant(ctx, admin, input)
	if err != nil || !result.Found || result.Grant == nil {
		t.Fatal("夹具未能先提交原授权", err)
	}
	subject.pendingOwnDataGrant = &pendingOwnDataGrant{Admin: admin, Input: input.Clone()}
	grant, err := subject.reconcileOwnDataGrant(ctx, []queue.QueueUID{input.Targets[0].QueueUID})
	if err != nil || grant == nil || !reflect.DeepEqual(*grant, *result.Grant) || subject.pendingOwnDataGrant != nil {
		t.Fatal("已提交pending没有直接恢复原授权结果", err)
	}
	proof, err := controller.ReadMeta(ctx, metastore.Query{Kind: metastore.QueryAction, ActionID: admin.ActionID})
	if err != nil || !proof.Value.Found {
		t.Fatal("恢复已提交结果时原动作消失", err)
	}
}

func TestOwnDataGrantLocalSaturationDoesNotBecomeUnknown(t *testing.T) {
	ctx, _, subject, _, input := ownDataGrantFixture(t)
	// 发送入口在本机槽位检查即拒绝，尚无任何网络请求或Meta接纳。
	subject.dataServiceSlots <- struct{}{}
	_, err := subject.reconcileOwnDataGrant(ctx, []queue.QueueUID{input.Targets[0].QueueUID})
	<-subject.dataServiceSlots
	if !errors.Is(err, auth.ErrResourceLimit) || subject.pendingOwnDataGrant != nil {
		t.Fatal("已知本机未发送的拒绝被永久记为未知授权", err)
	}
	grant, err := subject.reconcileOwnDataGrant(ctx, []queue.QueueUID{input.Targets[0].QueueUID})
	if err != nil || grant == nil || grant.Claim != input.Claim {
		t.Fatal("本机容量恢复后不能首次申请DATA授权", err)
	}
}

func TestManagementReadDoesNotPlanData(t *testing.T) {
	ctx, controller, subject, _, input := ownDataGrantFixture(t)
	uid := input.Targets[0].QueueUID
	if group := subject.groupForQueuePart(uid, input.Targets[0].PartitionUID); group != nil {
		t.Fatal("夹具D不能承载管理查询目标")
	}
	release, err := subject.reserveAuthorityResource(uid)
	if err != nil {
		t.Fatal(err)
	}
	if err := subject.refreshAuthority(ctx); err != nil {
		release(false)
		t.Fatal(err)
	}
	release(true)
	resources, err := subject.authorityQueueUIDs()
	if err != nil || !reflect.DeepEqual(resources, []queue.QueueUID{uid}) {
		t.Fatal("管理资源正例未安装", resources, err)
	}
	query := metastore.Query{Kind: metastore.QueryServiceDataPlan, Instance: input.Claim.Instance}
	before, err := controller.ReadMeta(ctx, query)
	if err != nil || before.Value.ServiceDataPlan == nil || before.Value.ServiceDataPlan.Grant != nil {
		t.Fatal("初始DATA授权不是空", err)
	}
	_ = subject.reconcileLocalDataAuthority(ctx)
	after, err := controller.ReadMeta(ctx, query)
	if err != nil || after.Value.ServiceDataPlan == nil || after.Value.ServiceDataPlan.Grant != nil || subject.dataAuthorityInstalled.Load() {
		t.Fatal("只读管理资源产生了隐式DATA授权", err, after.Value.ServiceDataPlan)
	}
}

func TestDataManagementDiscovery(t *testing.T) {
	ctx, controller, subject, _, input := ownDataGrantFixture(t)
	key, err := auth.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(key.Discard)
	limited, err := auth.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(limited.Discard)
	apply := func(c meta.Command) {
		t.Helper()
		p, err := controller.ProposeMeta(ctx, c)
		if err != nil {
			t.Fatal(err)
		}
		if out := waitMetaOutcome(t, ctx, p.Done); out.Err != nil || out.Result.Code != meta.CodeApplied {
			t.Fatal(out)
		}
	}
	cluster, group, uid := subject.options.ClusterUID, subject.options.MetaGroupUID, input.Targets[0].QueueUID
	role := meta.RoleRecord{ID: "discovery-reader", Revision: 1, Grants: []meta.Grant{{Permission: meta.PermissionClusterInspect, Resource: meta.Resource{Kind: meta.ResourceCluster, ClusterUID: cluster}}, {Permission: meta.PermissionQueueInspect, Resource: meta.Resource{Kind: meta.ResourceQueue, ClusterUID: cluster, QueueUID: uid}}}}
	apply(meta.Command{Kind: meta.CmdUpsertRole, ClusterUID: cluster, MetaGroupUID: group, Admin: &meta.AdminContext{ActionID: "discovery-role", Principal: "test", Reason: "D用户管理发现"}, UpsertRole: &meta.UpsertRoleInput{Role: role}})
	for i, item := range []struct {
		key   auth.GeneratedKey
		roles []meta.RoleID
	}{{key, []meta.RoleID{role.ID}}, {limited, []meta.RoleID{"root"}}} {
		apply(meta.Command{Kind: meta.CmdCreateCredential, ClusterUID: cluster, MetaGroupUID: group, Admin: &meta.AdminContext{ActionID: meta.ActionID("discovery-key-" + string(rune('a'+i))), Principal: "test", Reason: "真实客户端凭据"}, CreateCredential: &meta.CreateCredentialInput{Credential: meta.CredentialRecord{ID: meta.KeyID(item.key.ID()), SecretHash: item.key.Hash(), Principal: "reader", Roles: item.roles, Status: meta.CredentialActive, Revision: 1, SecurityEpoch: uint64(3 + i)}}})
	}
	if err := subject.BootstrapDataService(ctx); err != nil {
		t.Fatal(err)
	}
	session, err := subject.AuthenticateAPIKey(key.Reveal())
	if err != nil {
		t.Fatal(err)
	}
	for _, query := range []metastore.Query{{Kind: metastore.QueryClusterNodes}, {Kind: metastore.QueryQueueTopology, QueueUID: uid}, {Kind: metastore.QueryQueueName, Name: "grant-q"}} {
		proof, err := subject.ReadMetaAuthorized(ctx, session, query)
		if err != nil || !proof.Value.Found || proof.ManagementClaim != input.Claim || proof.ReadIndex == 0 {
			t.Fatal("D没有受控完整管理发现", query.Kind, err)
		}
	}
	denied, err := subject.AuthenticateAPIKey(limited.Reveal())
	if err != nil {
		t.Fatal(err)
	}
	if proof, err := subject.ReadMetaAuthorized(ctx, denied, metastore.Query{Kind: metastore.QueryClusterNodes}); !errors.Is(err, auth.ErrPermissionDenied) || proof.Value.Found {
		t.Fatal("D发现绕过用户RBAC", err)
	}
	if proof, err := subject.ReadMetaAuthorized(ctx, session, metastore.Query{Kind: metastore.QueryCredential, KeyID: meta.KeyID(key.ID())}); !errors.Is(err, auth.ErrPermissionDenied) || proof.Value.Found {
		t.Fatal("发现通路扩大为凭据查询", err)
	}
	if subject.meta.Load() != nil || subject.groupForQueuePart(uid, input.Targets[0].PartitionUID) != nil {
		t.Fatal("发现外部队列产生了本机Meta/分区")
	}
}

func TestServiceTargetCoordinatorCompletesRealDataEligibility(t *testing.T) {
	ctx, controller, subject, admin, input := ownDataGrantFixture(t)
	if err := controller.registerService(ctx); err != nil {
		t.Fatal(err)
	}
	result, err := subject.requestServiceDataGrant(ctx, admin, input)
	if err != nil || result.Grant == nil {
		t.Fatal(err)
	}
	coordinator, ok := any(controller).(interface {
		reconcileServiceDataTarget(context.Context, meta.ServiceDataGrant, queue.ServiceTarget) error
	})
	if !ok {
		t.Fatal("缺少从真实leader探测到Meta资格记录的目标协调")
	}
	if err := coordinator.reconcileServiceDataTarget(ctx, *result.Grant, input.Targets[0]); err != nil {
		t.Fatal("目标协调未闭合安装、fresh观察及Meta记录", err)
	}
	if err := subject.refreshDataAuthority(ctx, []queue.QueueUID{input.Targets[0].QueueUID}); err != nil || !subject.dataAuthorityInstalled.Load() {
		t.Fatal("实际D未取得独立DATA安装确认", err)
	}
	if err := coordinator.reconcileServiceDataTarget(ctx, *result.Grant, input.Targets[0]); err != nil {
		t.Fatal("已完成目标无法幂等收敛", err)
	}
}

func TestBackgroundServiceDataCoordinationCompletesAllThreeSubjects(t *testing.T) {
	ctx, nodes, leader, _, _ := serviceControlClusterForTest(t)
	for _, node := range nodes {
		node.serviceDataPausedForTest.Store(false)
	}
	definition := meta.QueueDefinition{UID: "auto-data-q", Name: "auto-data-q", Revision: 1, Policy: queue.DefaultTaskPolicy(1), RF: 3, LifecycleEpoch: 1, Mode: queue.ModeCreating, Partitions: []queue.PartitionUID{"auto-data-p"}}
	part := meta.PartitionDefinition{UID: "auto-data-p", QueueUID: definition.UID, OwnerGroupUID: "auto-data-g", PlacementEpoch: 1, State: meta.PartitionCreating, Replicas: []meta.ReplicaPlacement{{NodeUID: nodes[0].options.NodeUID, ReplicaID: 11}, {NodeUID: nodes[1].options.NodeUID, ReplicaID: 12}, {NodeUID: nodes[2].options.NodeUID, ReplicaID: 13}}}
	proposal, err := leader.ProposeMeta(ctx, meta.Command{Kind: meta.CmdCreateQueue, ClusterUID: leader.options.ClusterUID, MetaGroupUID: leader.options.MetaGroupUID, Admin: &meta.AdminContext{ActionID: "automatic-data-create", Principal: "test", Reason: "验证完整后台协调"}, CreateQueue: &meta.CreateQueueInput{Definition: definition, Partitions: []meta.PartitionDefinition{part}}})
	if err != nil {
		t.Fatal(err)
	}
	if out := waitMetaOutcome(t, ctx, proposal.Done); out.Err != nil || out.Result.Code != meta.CodeApplied {
		t.Fatal(out)
	}
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		ready := true
		for _, node := range nodes {
			if !node.dataAuthorityInstalled.Load() {
				ready = false
				break
			}
		}
		if ready {
			for _, node := range nodes {
				proof, err := leader.meta.Load().ReadLinearizable(ctx, metaraft.ReadRequest{RequestID: randomNonce(), Query: metastore.Query{Kind: metastore.QueryServiceDataPlan, Instance: node.serviceClaim.Load().Instance}})
				if err != nil || proof.Value.ServiceDataPlan == nil || proof.Value.ServiceDataPlan.Grant == nil || !meta.ServiceDataTargetsObserved(proof.Value.ServiceDataPlan.Ledger, *proof.Value.ServiceDataPlan.Grant) {
					t.Fatal("后台DATA标记缺完整持久目标资格", err)
				}

			}
			for _, node := range nodes {
				if err := node.Close(ctx); err != nil {
					t.Fatal("后台任务未能真实join关闭", err)
				}
			}
			return
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(40 * time.Millisecond):
		}
	}
	t.Fatal("后台未自动完成三个subject的grant、目标观察及DATA确认")
}

func TestTargetProbeDoesNotWaitForBlockedDataOwner(t *testing.T) {
	ctx, controller, subject, admin, input := ownDataGrantFixture(t)
	if err := controller.registerService(ctx); err != nil {
		t.Fatal(err)
	}
	grant, err := subject.requestServiceDataGrant(ctx, admin, input)
	if err != nil || grant.Grant == nil {
		t.Fatal(err)
	}
	group := controller.groupForQueuePart(input.Targets[0].QueueUID, input.Targets[0].PartitionUID)
	if group == nil {
		t.Fatal("缺少实际Data组")
	}
	entered, release, readDone := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	go func() {
		readDone <- group.runner.Read(ctx, func(queue.ReadView) error { close(entered); <-release; return nil })
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	probeCtx, stop := context.WithTimeout(ctx, time.Second)
	defer stop()
	response, err := controller.callTargetCapabilityControl(probeCtx, controller.options.NodeUID, *grant.Grant, input.Targets[0], meta.ServiceTargetProbeKind)
	unblock()
	select {
	case readErr := <-readDone:
		if readErr != nil {
			t.Fatal(readErr)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err != nil || response.TargetProbe == nil || response.TargetObservation != nil || response.CapabilityInstalled != nil {
		t.Fatal("只读路由提示等待Data owner或触发目标更新", err)
	}
}
