package node

import (
	"context"
	"errors"
	"path/filepath"
	"reflect"
	"sort"
	"testing"
	"time"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"github.com/dong123444/RivetMQ/client"
	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metaraft"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/partition"
	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/raftplane"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestServiceLifecycleRF3RestartAndFence(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Second)
	defer cancel()
	network := newProcessNetwork(t, 4)
	const dataIndex = 3
	const dataReplica = 34
	const queueUID, partitionUID, groupUID = "process-lifecycle-q", "process-lifecycle-p", "process-lifecycle-g"
	starts := make([]publicProcessStart, 4)
	for index := range starts {
		base := network.startJSON(index)
		base.MetaPeers = base.MetaPeers[:dataIndex]
		public := dataPublicOptions(t)
		if index < dataIndex {
			base.Peers = base.Peers[:dataIndex]
			public.Observability = &ObservationOptions{Environment: "lifecycle-process"}
		}
		starts[index] = publicProcessStart{Base: base, Public: *public}
	}
	controllers := make([]*publicProcess, dataIndex)
	for index := range controllers {
		controllers[index] = startPublicProcess(t, starts[index])
	}
	leader := waitPublicProcessMetaLeader(t, ctx, controllers)
	key, err := auth.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	defer key.Discard()
	cluster := starts[0].Base.ClusterUID
	clusterResource := meta.Resource{Kind: meta.ResourceCluster, ClusterUID: meta.ClusterUID(cluster)}
	queueResource := meta.Resource{Kind: meta.ResourceQueue, ClusterUID: meta.ClusterUID(cluster), QueueUID: queueUID}
	role := meta.RoleRecord{ID: "process-lifecycle-root", Revision: 1, Grants: []meta.Grant{
		{Permission: meta.PermissionClusterInspect, Resource: clusterResource}, {Permission: meta.PermissionClusterMembership, Resource: clusterResource},
		{Permission: meta.PermissionClusterConfigure, Resource: clusterResource}, {Permission: meta.PermissionAuditRead, Resource: clusterResource},
		{Permission: meta.PermissionCredentialManage, Resource: clusterResource}, {Permission: meta.PermissionQueueConfigure, Resource: queueResource},
		{Permission: meta.PermissionQueueInspect, Resource: queueResource}, {Permission: meta.PermissionQueuePublish, Resource: queueResource},
		{Permission: meta.PermissionQueueConsume, Resource: queueResource},
	}}
	sort.Slice(role.Grants, func(i, j int) bool { return role.Grants[i].Permission < role.Grants[j].Permission })
	bootstrap := meta.BootstrapSecurityInput{Credential: meta.CredentialRecord{ID: meta.KeyID(key.ID()), SecretHash: key.Hash(), Principal: "process-lifecycle-root", Roles: []meta.RoleID{role.ID}, Status: meta.CredentialActive, Revision: 1, SecurityEpoch: 1}, Role: role}
	response, err := controllers[leader].request(ctx, publicProcessMessage{Op: "bootstrap", Bootstrap: &bootstrap})
	if err != nil || response.Result == nil || response.Result.Code != meta.CodeApplied {
		t.Fatal("三进程安全初始化未提交", response.Result, err)
	}
	rawKey := key.Reveal()
	sdk := newPublicProcessClient(t, starts[:dataIndex], rawKey)
	defer closePublicProcessClient(t, sdk)
	admin := sdk.Admin()
	waitPublicProcessAuthentication(t, ctx, starts[:dataIndex], controllers, rawKey)
	dStart := starts[dataIndex]
	dNode := dStart.Base.NodeUID
	peer := network.peers[dataIndex]
	enrollment := client.EnrollDataNodeInput{ActionID: "process-lifecycle-enroll", Reason: "独立 DATA 进程在线加入", NodeUID: dNode,
		ClientEndpoint: dStart.Public.Client.ListenAddress, AdminEndpoint: dStart.Public.Admin.ListenAddress, RaftEndpoint: peer.Endpoint,
		CertificateSAN: peer.SAN, CertificateFingerprint: peer.Fingerprint, FaultDomain: peer.FaultDomain}
	first, err := admin.EnrollDataNode(ctx, enrollment)
	if err != nil || first.Outcome != client.OutcomeKnownApplied {
		t.Fatal("公开 DATA 登记未明确提交", first, err)
	}
	d := startPublicProcess(t, dStart)
	dSDK := newPublicProcessClient(t, starts[dataIndex:], rawKey)
	defer closePublicProcessClient(t, dSDK)
	waitUntil := func(phase string, ready func() bool) {
		t.Helper()
		for !ready() {
			select {
			case <-ctx.Done():
				t.Fatal(phase, ctx.Err())
			case <-time.After(75 * time.Millisecond):
			}
		}
	}
	waitUntil("纯 DATA 进程未完成公开加入", func() bool {
		observed, err := admin.GetOperation(ctx, enrollment.ActionID)
		return err == nil && observed.Operation != nil && observed.Operation.FirstResult == first && observed.Operation.Execution != nil && observed.Operation.Execution.Completed
	})
	if response, err := d.request(ctx, publicProcessMessage{Op: "status"}); err != nil || response.MetaStatus == nil || response.MetaStatus.Enabled {
		t.Fatal("D 意外托管 Meta", response.MetaStatus, err)
	}
	ref := client.QueueRef{UID: queueUID}
	partition := client.QueuePartitionPlan{PartitionUID: partitionUID, OwnerGroupUID: groupUID, Replicas: []client.ReplicaPlacement{
		{NodeUID: starts[0].Base.NodeUID, ReplicaID: 31}, {NodeUID: starts[1].Base.NodeUID, ReplicaID: 32}, {NodeUID: dNode, ReplicaID: dataReplica},
	}}
	policy := queue.DefaultTaskPolicy(1)
	created, err := admin.CreateQueue(ctx, client.CreateQueueInput{QueueUID: queueUID, Name: queueUID, RF: 3, ActionID: "process-lifecycle-create", Reason: "三个真实 DATA 副本包含 D", Partitions: []client.QueuePartitionPlan{partition},
		Policy: client.QueuePolicy{MaxDeliveryAttempts: policy.MaxDeliveryAttempts, LeaseDurationNanos: uint64(policy.LeaseDuration), RetryAlgorithm: policy.RetryAlgorithm, RetryBaseDelayNanos: uint64(policy.RetryBaseDelay), RetryMultiplier: policy.RetryMultiplier, RetryMaxDelayNanos: uint64(policy.RetryMaxDelay), TerminalResultRetentionNanos: uint64(policy.TerminalResultRetention), RedriveCooldownNanos: uint64(policy.RedriveCooldown), MaxMessageBytes: policy.MaxMessageBytes, PolicyVersion: policy.PolicyVersion}})
	if err != nil || created.Outcome != client.OutcomeKnownApplied {
		logPublicProcessWriteDiagnostics(t, ctx, controllers, starts[:dataIndex], rawKey, admin, "process-lifecycle-create")
		t.Fatal("公开创建 RF3 未明确提交", created, err)
	}
	scope := logcodec.Scope{ClusterUID: cluster, QueueUID: queueUID, PartitionUID: partitionUID, OwnerGroupUID: groupUID}
	readData := func(p *publicProcess) *publicProcessDataStatus {
		response, _ := p.request(ctx, publicProcessMessage{Op: "data_status", Scope: scope})
		return response.DataStatus
	}
	readService := func(p *publicProcess) publicProcessServiceStatus {
		t.Helper()
		response, err := p.request(ctx, publicProcessMessage{Op: "service_status"})
		if err != nil || response.Service == nil {
			t.Fatal("读取子进程本地持久启动状态失败", err)
		}
		return *response.Service
	}
	waitRoute := func(phase string, expected func(client.PartitionRoute) bool) client.PartitionRoute {
		t.Helper()
		var route client.PartitionRoute
		waitUntil(phase, func() bool {
			observed, err := admin.DescribeQueue(ctx, ref)
			route = routeForPartition(observed, partitionUID)
			return err == nil && route.Ready && route.PlacementEpoch == 1 && route.LeaderTerm > 0 && expected(route)
		})
		return route
	}
	electD := func(process *publicProcess, previous client.PartitionRoute) client.PartitionRoute {
		t.Helper()
		if previous.LeaderNodeUID == dNode {
			return previous
		}
		sourceIndex := 0
		if partition.Replicas[1].NodeUID == previous.LeaderNodeUID {
			sourceIndex = 1
		} else if partition.Replicas[0].NodeUID != previous.LeaderNodeUID {
			t.Fatal("RF3 路由出现未分配的 leader", previous)
		}
		waitUntil("D 数据副本没有追平真实 leader", func() bool {
			source, target := readData(controllers[sourceIndex]), readData(process)
			return source != nil && target != nil && source.Leader && source.Ready && source.Term == previous.LeaderTerm && !target.Leader && target.Enabled && target.Fault == "" && target.ReplicaID == dataReplica && target.Term == source.Term && target.Applied >= source.Applied && target.Persisted >= source.Commit
		})
		if _, err := process.request(ctx, publicProcessMessage{Op: "campaign_data_leader", Scope: scope, TransferFrom: partition.Replicas[sourceIndex].ReplicaID, TransferTo: dataReplica, TransferTerm: previous.LeaderTerm}); err != nil {
			t.Fatal("D 测试选举未启动", err)
		}
		return waitRoute("D 没有在新 term 接任数据 leader", func(route client.PartitionRoute) bool {
			return route.LeaderNodeUID == dNode && route.LeaderTerm > previous.LeaderTerm
		})
	}
	firstLeader := electD(d, waitRoute("RF3 初始路由未就绪", func(client.PartitionRoute) bool { return true }))
	waitUntil("D 没有同时开放管理及 DATA 权限", func() bool {
		observed, err := dSDK.Admin().GetNodeStatus(ctx)
		return err == nil && observed.NodeUID == dNode && observed.ManagementInstalled && observed.ManagementReady && observed.DataInstalled && observed.DataReady
	})
	oldService, oldData := readService(d), readData(d)
	if oldService.Claim.Instance.BootID != d.bootID || oldData == nil || !oldData.Leader || oldData.RunID == ([16]byte{}) {
		t.Fatal("D 未用当前进程及本地分区提供真实 leader", oldData)
	}
	exerciseDataSDKMessage(t, ctx, dSDK, cluster, queueUID, partitionUID, "process-lifecycle-first")
	const retainedID, retainedBody = "process-lifecycle-retained", "same-original-message-after-restart"
	retained, err := dSDK.Producer().Publish(ctx, ref, client.Message{ID: retainedID, Body: []byte(retainedBody), ContentType: "text/plain", ProducedAt: time.Now().UTC().Format(time.RFC3339Nano)})
	if err != nil || retained.Outcome != client.OutcomeKnownApplied {
		t.Fatal("D leader 未明确提交待恢复的消息", retained, err)
	}
	d.kill(t, "D 数据 leader 丢失")
	newLeader := waitRoute("D 被终止后 RF3 没有选出新 leader", func(route client.PartitionRoute) bool {
		return route.LeaderNodeUID != dNode && route.LeaderTerm > firstLeader.LeaderTerm
	})
	if observed, err := admin.GetTask(ctx, retained.Target, client.ConsistencyLinearizable, retained.Entry); err != nil || observed.Task == nil || observed.Task.State != apiv1.TaskState_TASK_STATE_AVAILABLE {
		t.Fatal("更高 term 的 leader 无法强一致读取原消息", observed, err)
	}
	t.Logf("RF3 Data leader %s term=%d -> %s term=%d，原消息仍可线性读", dNode, firstLeader.LeaderTerm, newLeader.LeaderNodeUID, newLeader.LeaderTerm)
	setControllersBlocked := func(blocked bool) {
		for index := range controllers {
			network.proxies[index].setBlocked(blocked)
		}
	}
	defer setControllersBlocked(false)
	setControllersBlocked(true)
	next := startPublicProcess(t, dStart)
	if next.pid == d.pid || next.bootID == d.bootID {
		t.Fatal("D 未真正开始新的 OS 进程和 Boot")
	}
	startControl := func(op string) {
		t.Helper()
		if _, err := next.request(ctx, publicProcessMessage{Op: op}); err != nil {
			t.Fatal("子进程冻结启动控制失败", op, err)
		}
	}
	startControl("hold_service_start")
	setControllersBlocked(false)
	waitPublicProcessMetaLeader(t, ctx, controllers)
	startControl("save_service_start")
	frozen := readService(next)
	if frozen.PendingAction == "" || frozen.PendingFingerprint == ([32]byte{}) || frozen.ExpectedEpoch != oldService.Claim.Instance.ServiceEpoch || frozen.ExpectedBoot != d.bootID || frozen.Claim != (meta.ServiceClaim{}) {
		t.Fatal("D 冷启动未持久保存绑定原 Boot 前代的固定申请", frozen)
	}
	setControllersBlocked(true)
	startControl("resume_service_start")
	// 跨过一次启动重试调度周期，期间所有 Meta TCP 入口均阻断。
	time.Sleep(1200 * time.Millisecond)
	if observed := readService(next); observed != frozen {
		t.Fatal("断连期间 D 丢弃或替换了持久原启动申请", observed)
	}
	t.Logf("断连时 D 保留原启动动作 %s，预期前代为 %d", frozen.PendingAction, frozen.ExpectedEpoch)
	setControllersBlocked(false)
	waitUntil("D 未在网络恢复后原样完成启动", func() bool {
		observed := readService(next)
		return observed.PendingAction == "" && observed.Claim.Instance.BootID == next.bootID && observed.Claim.Instance.ServiceEpoch == frozen.ExpectedEpoch+1 && observed.Claim.ActionID == frozen.PendingAction && observed.OwnedFingerprint == frozen.PendingFingerprint
	})
	waitUntil("D 未重开原副本 WAL 或恢复管理权限", func() bool {
		data := readData(next)
		observed, err := dSDK.Admin().GetNodeStatus(ctx)
		return data != nil && data.Enabled && data.Fault == "" && data.ReplicaID == dataReplica && data.RunID != ([16]byte{}) && data.RunID != oldData.RunID && data.Applied >= oldData.Applied && err == nil && observed.NodeUID == dNode && observed.ServiceEpoch == frozen.ExpectedEpoch+1 && observed.ManagementReady
	})
	waitUntil("真实旧 epoch 未取得 FENCED 确证", func() bool {
		for _, controller := range controllers {
			status, err := controller.request(ctx, publicProcessMessage{Op: "service_retirement", Subject: oldService.Claim.Instance})
			record := status.Retirement
			if err != nil || record == nil || record.Progress.CompletedAt.Index == 0 {
				continue
			}
			if len(record.Missing) != 0 || record.Progress.Proven != 1 || record.Stopped || record.Record.Subject != oldService.Claim {
				t.Fatal("旧进程的退休缺少真实分区证明或伪造了 Stop", record)
			}
			t.Logf("旧服务代次 %d 已 FENCED，Meta 位置=%d，原目录已由后继进程重开", oldService.Claim.Instance.ServiceEpoch, record.Progress.CompletedAt.Index)
			return true
		}
		return false
	})
	electD(next, waitRoute("网络恢复后无 RF3 公共路由", func(client.PartitionRoute) bool { return true }))
	waitUntil("重新接任 leader 的 D 没有恢复本地 DATA 权限", func() bool {
		observed, err := dSDK.Admin().GetNodeStatus(ctx)
		return err == nil && observed.NodeUID == dNode && observed.ServiceEpoch == frozen.ExpectedEpoch+1 && observed.DataInstalled && observed.DataReady
	})
	consumerCtx, stopConsumer := context.WithCancel(ctx)
	defer stopConsumer()
	done := make(chan error, 1)
	go func() {
		done <- dSDK.Consumer().Run(consumerCtx, ref, func(_ context.Context, delivery *client.Delivery) error {
			if delivery.Message().ID != retainedID || string(delivery.Message().Body) != retainedBody {
				return errors.New("重启后原消息的标识或正文变化")
			}
			return nil
		})
	}()
	waitUntil("原消息实际正文未经消费并确认", func() bool {
		observed, err := dSDK.Admin().GetTask(ctx, retained.Target, client.ConsistencyLinearizable, retained.Entry)
		return err == nil && observed.Task != nil && observed.Task.State == apiv1.TaskState_TASK_STATE_COMPLETED
	})
	stopConsumer()
	if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func waitServiceOwnedForTest(t *testing.T, ctx context.Context, r *Runtime) ownedServiceClaim {
	t.Helper()
	tick := time.NewTicker(20 * time.Millisecond)
	defer tick.Stop()
	for {
		if claim := r.serviceClaim.Load(); claim != nil {
			_, pending, owned, found, err := r.nodeState.ReadCurrent()
			if err != nil || pending || !found || owned.Claim != *claim || claim.Instance.BootID != r.bootID || claim.PublicKey != r.sessionSigner.PublicKey() || r.authGate.Load() == nil || r.dataGate.Load() == nil {
				t.Fatal("自动发布Gate缺少同步持久且匹配当前Boot/key的Claim", found, pending, err)
			}
			return owned
		}
		select {
		case <-ctx.Done():
			t.Fatal("Runtime后台未完成统一启动", ctx.Err())
		case <-tick.C:
		}
	}
}

func TestRuntimeAutomaticallyClaimsControllerAndData(t *testing.T) {
	controller, target, receipt := dataActivationFixture(t, false)
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	if result, err := controller.ActivateDataNode(ctx, meta.AdminContext{ActionID: "automatic-own-activate", Principal: "test", Reason: "验证后台统一启动"}, receipt); err != nil || result.Code != meta.CodeApplied {
		t.Fatal(result, err)
	}
	activateServiceControllerForTest(t, ctx, controller, controller)
	waitCtx, stop := context.WithTimeout(ctx, 4*time.Second)
	defer stop()
	for _, r := range []*Runtime{controller, target} {
		owned := waitServiceOwnedForTest(t, waitCtx, r)
		proof, err := controller.ReadMeta(ctx, metastore.Query{Kind: metastore.QueryServiceSession, NodeUID: r.options.NodeUID})
		if err != nil || proof.Value.ServiceSession == nil || proof.Value.ServiceSession.Instance != owned.Claim.Instance || proof.Value.ServiceSession.ClaimPosition != owned.Claim.Position {
			t.Fatal("后台Claim与真实Meta线性事实不一致", err)
		}
	}
	if target.registered.Load() || target.authInstalled.Load() || target.dataRenewEnabled.Load() {
		t.Fatal("取得Claim不得自动冒充D登记、安装或DATA资格")
	}
	if err := target.Close(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case <-target.serviceDone:
	default:
		t.Fatal("关闭未等待统一启动任务退出")
	}
}

func TestAutomaticServiceClaimRestartUsesOwnedPredecessor(t *testing.T) {
	controller, target, receipt := dataActivationFixture(t, false)
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	if result, err := controller.ActivateDataNode(ctx, meta.AdminContext{ActionID: "automatic-restart-activate", Principal: "test", Reason: "验证持久前代恢复"}, receipt); err != nil || result.Code != meta.CodeApplied {
		t.Fatal(result, err)
	}
	first := waitServiceOwnedForTest(t, ctx, target)
	if err := target.Close(ctx); err != nil {
		t.Fatal(err)
	}
	restarted := openDataRuntimeFixture(t, target.options)
	second := waitServiceOwnedForTest(t, ctx, restarted)
	if second.Claim.Instance.ServiceEpoch != first.Claim.Instance.ServiceEpoch+1 || second.Claim.Instance.BootID == first.Claim.Instance.BootID || second.Claim.PublicKey == first.Claim.PublicKey || second.Claim.Position.Compare(first.Claim.Position) <= 0 {
		t.Fatal("重启未基于持久前代建立新Boot/key和后继代次")
	}
	proof, err := controller.ReadMeta(ctx, metastore.Query{Kind: metastore.QueryAction, ActionID: first.Claim.ActionID})
	if err != nil || !proof.Value.Found || proof.Value.Action == nil || proof.Value.Action.Fingerprint != first.ActionFingerprint || proof.Value.Action.FirstResult.AppliedPosition != first.Claim.Position {
		t.Fatal("新Boot启动改写了旧Action历史", err)
	}
	if restarted.registered.Load() || restarted.authInstalled.Load() || restarted.dataRenewEnabled.Load() {
		t.Fatal("重启不得继承旧Boot服务资格")
	}
}

func TestAutomaticServiceClaimRecoversFrozenIntentAfterDisconnect(t *testing.T) {
	network := newProcessNetwork(t, 2)
	controller := openDataRuntimeFixture(t, dataRuntimeOptions(t, network, 0, 1))
	target := openDataRuntimeFixture(t, dataRuntimeOptions(t, network, 1, 1))
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	for !controller.MetaStatus().Ready {
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(20 * time.Millisecond):
		}
	}
	peer := network.peers[1]
	enrollment := meta.Command{Kind: meta.CmdEnrollDataNode, ClusterUID: controller.options.ClusterUID, MetaGroupUID: controller.options.MetaGroupUID,
		Admin:          &meta.AdminContext{ActionID: "automatic-disconnect-enroll", Principal: "test", Reason: "登记实际Raft端点"},
		EnrollDataNode: &meta.EnrollDataNodeInput{NodeUID: target.options.NodeUID, Endpoints: meta.EndpointSet{Raft: peer.Endpoint}, Binding: meta.CertificateBinding{SAN: peer.SAN, Fingerprint: peer.Fingerprint}}}
	proposal, err := controller.meta.Load().Propose(ctx, enrollment)
	if err != nil {
		t.Fatal(err)
	}
	if outcome := waitMetaOutcome(t, ctx, proposal.Done); outcome.Err != nil || outcome.Result.Code != meta.CodeApplied {
		t.Fatal(outcome)
	}
	target.serviceStartMu.Lock()
	locked := true
	defer func() {
		if locked {
			target.serviceStartMu.Unlock()
		}
	}()
	receipt, err := target.localInitReceipt(ctx, [16]byte{88})
	if err != nil {
		t.Fatal(err)
	}
	if result, err := controller.ActivateDataNode(ctx, meta.AdminContext{ActionID: "automatic-disconnect-activate", Principal: "test", Reason: "验证断连恢复原意图"}, receipt); err != nil || result.Code != meta.CodeApplied {
		t.Fatal(result, err)
	}
	admin := meta.AdminContext{ActionID: "automatic-disconnect-frozen", Principal: "node", Reason: "固定持久启动"}
	input, err := target.PrepareServiceStart(ctx, admin, 0, [16]byte{})
	if err != nil {
		t.Fatal(err)
	}
	fp, err := meta.AdminFingerprint(meta.Command{Kind: meta.CmdBeginServiceTakeover, ClusterUID: target.options.ClusterUID, MetaGroupUID: target.options.MetaGroupUID, Admin: &admin, BeginServiceTakeover: &input})
	if err != nil {
		t.Fatal(err)
	}
	frozen := serviceStartIntent{Boot: input.Start.Identity, Command: input, Admin: admin, Fingerprint: fp}
	if err := target.nodeState.SaveStartIntent(frozen); err != nil {
		t.Fatal(err)
	}
	network.proxies[0].setBlocked(true)
	defer network.proxies[0].setBlocked(false)
	target.serviceStartMu.Unlock()
	locked = false
	if _, err := target.ReadNodeBootstrap(ctx); err == nil {
		t.Fatal("TCP代理断连未阻止真实控制读取")
	}
	time.Sleep(1100 * time.Millisecond)
	intent, pending, _, owned, err := target.nodeState.ReadCurrent()
	if err != nil || !pending || owned || !reflect.DeepEqual(intent, frozen) || target.serviceClaim.Load() != nil {
		t.Fatal("断连丢弃或改签持久原意图", err)
	}
	network.proxies[0].setBlocked(false)
	claim := waitServiceOwnedForTest(t, ctx, target)
	if claim.Claim.ActionID != admin.ActionID || claim.ActionFingerprint != frozen.Fingerprint || claim.Claim.Instance.ServiceEpoch != 1 {
		t.Fatal("网络恢复后使用了另一份启动请求")
	}
}

func TestAutomaticServiceClaimDoesNotRebaseConflictingIntent(t *testing.T) {
	controller, target, receipt := dataActivationFixture(t, false)
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	// JOINING时暂停自动申请，让另一个真实Action先赢得同一空前代CAS。
	target.serviceStartMu.Lock()
	locked := true
	defer func() {
		if locked {
			target.serviceStartMu.Unlock()
		}
	}()
	if result, err := controller.ActivateDataNode(ctx, meta.AdminContext{ActionID: "automatic-conflict-activate", Principal: "test", Reason: "验证冲突后固定CAS"}, receipt); err != nil || result.Code != meta.CodeApplied {
		t.Fatal(result, err)
	}
	admin := meta.AdminContext{ActionID: "automatic-conflicting-intent", Principal: "node", Reason: "固定原意图"}
	input, err := target.PrepareServiceStart(ctx, admin, 0, [16]byte{})
	if err != nil {
		t.Fatal(err)
	}
	fp, err := meta.AdminFingerprint(meta.Command{Kind: meta.CmdBeginServiceTakeover, ClusterUID: target.options.ClusterUID, MetaGroupUID: target.options.MetaGroupUID, Admin: &admin, BeginServiceTakeover: &input})
	if err != nil {
		t.Fatal(err)
	}
	frozen := serviceStartIntent{Boot: input.Start.Identity, Command: input, Admin: admin, Fingerprint: fp}
	if err := target.nodeState.SaveStartIntent(frozen); err != nil {
		t.Fatal(err)
	}
	_, winner := claimDataServiceForTest(t, ctx, controller, target, "automatic-other-winner", 0, [16]byte{})
	target.serviceStartMu.Unlock()
	locked = false
	for {
		proof, err := controller.ReadMeta(ctx, metastore.Query{Kind: metastore.QueryAction, ActionID: admin.ActionID})
		if err != nil {
			t.Fatal(err)
		}
		if proof.Value.Found {
			if proof.Value.Action == nil || proof.Value.Action.FirstResult.Code == meta.CodeApplied {
				t.Fatal("固定空前代冲突申请错误地成功")
			}
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("自动任务未提交固定原请求", ctx.Err())
		case <-time.After(20 * time.Millisecond):
		}
	}
	// 跨越后续调度，确认拒绝后不会读取head并另签后继请求。
	time.Sleep(1100 * time.Millisecond)
	intent, pending, _, found, err := target.nodeState.ReadCurrent()
	if err != nil || !pending || found || intent.Fingerprint != frozen.Fingerprint || intent.Command.ExpectedEpoch != 0 || intent.Command.ExpectedBootID != ([16]byte{}) || target.serviceClaim.Load() != nil || target.authGate.Load() != nil || target.dataGate.Load() != nil {
		t.Fatal("冲突后覆盖意图、认领陌生head或开放Gate", err)
	}
	proof, err := controller.ReadMeta(ctx, metastore.Query{Kind: metastore.QueryServiceSession, NodeUID: target.options.NodeUID})
	if err != nil || proof.Value.ServiceSession == nil || proof.Value.ServiceSession.ClaimPosition != winner.AppliedPosition || proof.Value.ServiceSession.Epoch != 1 {
		t.Fatal("后台冲突被自动rebase为另一次接管", err)
	}
	// 已取得权威拒绝后调度应终止，而不是等到调用者预算用尽才停止查询。
	runCtx, stop := context.WithTimeout(ctx, 2*time.Second)
	defer stop()
	done := make(chan struct{})
	go func() { defer close(done); target.serviceBootstrapWorker(runCtx) }()
	select {
	case <-done:
		if runCtx.Err() != nil {
			t.Fatal("权威拒绝后仍持续调度直到超时")
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

func TestServiceLifecycleOwnStartOverTLS(t *testing.T) {
	controller, target, receipt := dataActivationFixture(t, false)
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	if result, err := controller.ActivateDataNode(ctx, meta.AdminContext{ActionID: "own-start-activate", Principal: "test", Reason: "真实TLS启动前置"}, receipt); err != nil || result.Code != meta.CodeApplied {
		t.Fatal(result, err)
	}
	directory, err := controller.ReadMeta(ctx, metastore.Query{Kind: metastore.QueryClusterNodes})
	if err != nil || controller.validateServiceStartDirectory(directory) != nil {
		t.Fatal("真实目录证明无效", err)
	}
	malformed := directory
	malformed.Value = directory.Value.Clone()
	malformed.Value.Found = false
	if controller.validateServiceStartDirectory(malformed) == nil {
		t.Fatal("Found=false的匹配pin目录不能证明当前TLS身份")
	}
	admin := meta.AdminContext{ActionID: "own-start-tls", Principal: "node", Reason: "自身固定签名启动"}
	input, err := target.PrepareServiceStart(ctx, admin, 0, [16]byte{})
	if err != nil {
		t.Fatal(err)
	}
	fingerprint, err := meta.AdminFingerprint(meta.Command{Kind: meta.CmdBeginServiceTakeover, ClusterUID: target.options.ClusterUID, MetaGroupUID: target.options.MetaGroupUID, Admin: &admin, BeginServiceTakeover: &input})
	if err != nil {
		t.Fatal(err)
	}
	request := raftplane.ServiceLifecycleRequest{Kind: raftplane.ServiceLifecycleOwnStart, Admin: admin, Takeover: input, ExpectedFingerprint: fingerprint,
		Bootstrap: raftplane.BootstrapRequest{ClusterUID: string(target.options.ClusterUID), MetaGroupUID: string(target.options.MetaGroupUID), FromNodeUID: string(target.options.NodeUID), ToNodeUID: string(controller.options.NodeUID), ControllerReplicaID: localMetaReplica(controller.options), FromBootID: target.bootID, Nonce: input.Start.Nonce, MetaBootstrapDigest: target.options.metaBootstrapDigest()}}
	response, err := target.client.ServiceLifecycle(ctx, request)
	if err != nil || response.ActionProof == nil || response.ActionProof.Value.Action == nil {
		t.Fatal("自身启动未返回真实原Action线性证明", err)
	}
	action := response.ActionProof.Value.Action
	if action.ActionID != admin.ActionID || action.Fingerprint != fingerprint || action.FirstResult.Code != meta.CodeApplied || action.FirstResult.NodeUID != target.options.NodeUID || action.FirstResult.AppliedPosition.Index == 0 {
		t.Fatal("自身启动证明不是原始接管结果", action)
	}
	request.Kind = raftplane.ServiceLifecycleOwnClaimResult
	request.Bootstrap.Nonce[0]++
	confirmed, err := target.client.ServiceLifecycle(ctx, request)
	if err != nil || confirmed.ActionProof == nil || confirmed.ActionProof.Value.Action == nil || *confirmed.ActionProof.Value.Action != *action {
		t.Fatal("自身历史查询改变原始结果", err)
	}
	request.Kind = raftplane.ServiceLifecycleOwnStart
	request.Bootstrap.Nonce = input.Start.Nonce
	retried, err := target.client.ServiceLifecycle(ctx, request)
	if err != nil || retried.ActionProof == nil || retried.ActionProof.Value.Action == nil || *retried.ActionProof.Value.Action != *action {
		t.Fatal("当前进程原样重试改变原动作", err)
	}
}

func TestServiceBootstrapPersistsClaimBeforePublishingManagementGate(t *testing.T) {
	controller, target, receipt := dataActivationFixture(t, false)
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	if result, err := controller.ActivateDataNode(ctx, meta.AdminContext{ActionID: "bootstrap-own-activate", Principal: "test", Reason: "启动状态接线"}, receipt); err != nil || result.Code != meta.CodeApplied {
		t.Fatal(result, err)
	}
	if err := target.reconcileServiceBootstrap(ctx); err != nil {
		t.Fatal("当前Boot未完成真实签名启动与持久claim", err)
	}
	_, pending, owned, found, err := target.nodeState.ReadCurrent()
	if err != nil || pending || !found || target.serviceClaim.Load() == nil || owned.Claim != *target.serviceClaim.Load() || owned.Claim.Instance.BootID != target.bootID || target.authGate.Load() == nil {
		t.Fatal("管理Gate发布前缺可信本机OwnedClaim", found, pending, err)
	}
	if target.authInstalled.Load() || target.registered.Load() {
		t.Fatal("仅接管不能冒充登记或authority安装")
	}
	if err := target.reconcileServiceBootstrap(ctx); err != nil {
		t.Fatal("同Boot重复启动不应重新接管", err)
	}
	_, pending, again, found, err := target.nodeState.ReadCurrent()
	if err != nil || pending || !found || again != owned {
		t.Fatal("同Boot幂等启动更改原OwnedClaim", err)
	}
	activateServiceControllerForTest(t, ctx, controller, controller)
	if err := controller.reconcileServiceBootstrap(ctx); err != nil {
		t.Fatal("RF1 controller自身启动未按同契约完成", err)
	}
	_, pending, controllerOwned, found, err := controller.nodeState.ReadCurrent()
	if err != nil || pending || !found || controllerOwned.Claim.Instance.BootID != controller.bootID || controller.authGate.Load() == nil {
		t.Fatal("RF1 controller缺完整持久启动结果", err)
	}
	key, err := auth.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	defer key.Discard()
	resource := meta.Resource{Kind: meta.ResourceCluster, ClusterUID: controller.options.ClusterUID}
	role := meta.RoleRecord{ID: "root", Revision: 1, Grants: []meta.Grant{{Permission: meta.PermissionClusterInspect, Resource: resource}, {Permission: meta.PermissionCredentialManage, Resource: resource}}}
	credential := meta.CredentialRecord{ID: meta.KeyID(key.ID()), SecretHash: key.Hash(), Principal: "root", Roles: []meta.RoleID{"root"}, Status: meta.CredentialActive, Revision: 1, SecurityEpoch: 1}
	bootstrap, err := controller.BootstrapSecurity(ctx, meta.BootstrapSecurityInput{Credential: credential, Role: role})
	if err != nil {
		t.Fatal(err)
	}
	if outcome := waitMetaOutcome(t, ctx, bootstrap.Done); outcome.Err != nil || outcome.Result.Code != meta.CodeApplied {
		t.Fatal(outcome)
	}
	if err := target.registerService(ctx); err != nil {
		t.Fatal("真实claim未用于服务登记", err)
	}
	if err := target.refreshAuthority(ctx); err != nil {
		t.Fatal("真实管理用途proof未完成安装", err)
	}
	raw := key.Reveal()
	session, err := target.managementAuthority.Authenticate(raw)
	if err != nil {
		t.Fatal("安装后管理鉴权失败", err)
	}
	claim, err := target.managementAuthority.ExecutionClaim(session)
	if err != nil || claim != owned.Claim {
		t.Fatal("管理会话未保留原持久claim", err)
	}
	dataGate := target.dataGate.Load()
	if dataGate == nil {
		t.Fatal("缺少独立DATA Gate")
	}
	if _, err := dataGate.Authenticate(raw); !errors.Is(err, auth.ErrAuthorityUnavailable) {
		t.Fatal("管理安装不能代替DATA资格", err)
	}
	// 截获打开参数，验证内部副本准备携带真实Meta目标与独立DATA Gate；不伪称已取得业务资格。
	nodeProof, err := controller.ReadMeta(ctx, metastore.Query{Kind: metastore.QueryNode, NodeUID: target.options.NodeUID})
	if err != nil || nodeProof.Value.Node == nil {
		t.Fatal(err)
	}
	definition := meta.QueueDefinition{UID: "data-gate-q", Name: "data-gate-q", Revision: 1, Policy: queue.DefaultTaskPolicy(1), RF: 1, DevelopmentSingleNode: true, LifecycleEpoch: 1, Mode: queue.ModeCreating, Partitions: []queue.PartitionUID{"data-gate-p"}}
	// 用Genesis placement直达副本打开边界；更高代次必须先有真实Meta切换链证明。
	part := meta.PartitionDefinition{UID: "data-gate-p", QueueUID: definition.UID, OwnerGroupUID: "data-gate-g", PlacementEpoch: 1, State: meta.PartitionCreating, Replicas: []meta.ReplicaPlacement{{NodeUID: target.options.NodeUID, ReplicaID: 41}}}
	topology := metastore.QueueTopology{Definition: definition, Partitions: []meta.PartitionDefinition{part}, Nodes: []meta.NodeRecord{*nodeProof.Value.Node}}
	oldOpen := openPartition
	defer func() { openPartition = oldOpen }()
	intercept := errors.New("已截获内部副本打开参数")
	called := false
	openPartition = func(options partition.Options) (*partition.Runner, error) {
		called = true
		digest, digestErr := meta.ServiceTargetPlacementDigest(part)
		if digestErr != nil {
			t.Fatal(digestErr)
		}
		want := queue.ServiceTarget{ClusterUID: string(target.options.ClusterUID), MetaGroupUID: string(target.options.MetaGroupUID), QueueUID: definition.UID, PartitionUID: part.UID, OwnerGroupUID: part.OwnerGroupUID, LifecycleEpoch: definition.LifecycleEpoch, PlacementEpoch: part.PlacementEpoch, PlacementDigest: digest}
		if options.AuthGate != dataGate || options.AuthGate == target.authGate.Load() || options.DataTarget != want {
			t.Error("分区使用管理Gate或丢失Meta目标来源")
		}
		return nil, intercept
	}
	if _, err := target.openLocalPartition(ctx, topology, part); !errors.Is(err, intercept) || !called {
		t.Fatal("未到达内部副本打开边界", err)
	}
	openPartition = oldOpen
	entered, released, callbackDone := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	go func() {
		callbackDone <- target.managementAuthority.Admit(session, auth.Admission{Scope: auth.ScopeCluster, Permission: auth.Permission(meta.PermissionClusterInspect)}, func() error { close(entered); <-released; return nil })
	}()
	select {
	case <-entered:
	case err := <-callbackDone:
		t.Fatal("未进入真实管理回调", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	short, stop := context.WithTimeout(ctx, 50*time.Millisecond)
	_, sealErr := target.sealExternalAndJoin(short)
	stop()
	if !errors.Is(sealErr, context.DeadlineExceeded) {
		close(released)
		t.Fatal("阻塞接纳回调不能宣称已排空", sealErr)
	}
	// 管理回调持锁超时，另一用途仍必须已经永久封口。
	if err := dataGate.CheckSession(session); !errors.Is(err, auth.ErrServiceSealed) {
		close(released)
		t.Fatal("管理排空超时导致DATA未封口", err)
	}
	if _, err := target.managementAuthority.Authenticate(raw); !errors.Is(err, auth.ErrServiceSealed) {
		close(released)
		t.Fatal("超时后管理对象重新开放", err)
	}
	close(released)
	if err := <-callbackDone; err != nil {
		t.Fatal(err)
	}
	if err := target.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if err := dataGate.CheckSession(session); !errors.Is(err, auth.ErrServiceSealed) {
		t.Fatal("关闭节点后DATA Gate仍未永久封口", err)
	}
}

func TestServiceStartCrashAfterClaimBeforeOwnedSync(t *testing.T) {
	controller, previous, receipt := dataActivationFixture(t, false)
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	previous.serviceStartMu.Lock()
	held := true
	defer func() {
		if held {
			previous.serviceStartMu.Unlock()
		}
	}()
	if result, err := controller.ActivateDataNode(ctx, meta.AdminContext{ActionID: "claim-before-owned-activate", Principal: "test", Reason: "准备真实接管中断窗口"}, receipt); err != nil || result.Code != meta.CodeApplied {
		t.Fatal("激活未提交", result, err)
	}
	admin := meta.AdminContext{ActionID: "claim-before-owned-frozen", Principal: "test-node", Reason: "保留 Meta 已提交且本机未确认的窗口"}
	input, err := previous.PrepareServiceStart(ctx, admin, 0, [16]byte{})
	if err != nil {
		t.Fatal(err)
	}
	cmd := meta.Command{Kind: meta.CmdBeginServiceTakeover, ClusterUID: previous.options.ClusterUID, MetaGroupUID: previous.options.MetaGroupUID, Admin: &admin, BeginServiceTakeover: &input}
	fingerprint, err := meta.AdminFingerprint(cmd)
	if err != nil {
		t.Fatal(err)
	}
	frozen := serviceStartIntent{Boot: input.Start.Identity, Command: input, Admin: admin, Fingerprint: fingerprint}
	if err := previous.nodeState.SaveStartIntent(frozen); err != nil {
		t.Fatal(err)
	}
	// 使用同一个生产 TLS 调用，停在收到真实 Meta 提交回执与保存 OwnedClaim 之间。
	_, response, err := previous.queryServiceStart(ctx, frozen, raftplane.ServiceLifecycleOwnStart)
	if err != nil || response.ActionProof == nil || response.ActionProof.Value.Action == nil || response.ActionProof.Value.Action.FirstResult.Code != meta.CodeApplied {
		t.Fatal("前代启动原动作未真实提交", err)
	}
	original := *response.ActionProof.Value.Action
	actualIntent, pending, _, found, err := previous.nodeState.ReadCurrent()
	if err != nil || !pending || found || !reflect.DeepEqual(actualIntent, frozen) || previous.serviceClaim.Load() != nil {
		t.Fatal("未能停在本机 OwnedClaim 同步之前", pending, found, err)
	}
	previous.externalCancel()
	previous.serviceStartMu.Unlock()
	held = false
	if err := previous.Close(ctx); err != nil {
		t.Fatal("关闭原 Runtime 实例", err)
	}
	next := openDataRuntimeFixture(t, previous.options)
	owned := waitServiceOwnedForTest(t, ctx, next)
	if owned.Claim.Instance.BootID == previous.bootID || owned.Claim.Instance.ServiceEpoch != 2 || owned.Claim.PublicKey == input.Start.PublicKey || owned.Claim.ActionID == admin.ActionID || original.FirstResult.AppliedPosition.Compare(owned.Claim.Position) >= 0 {
		t.Fatal("真实重开未用已提交旧动作取得严格后继", owned.Claim, original)
	}
	proof, err := controller.ReadMeta(ctx, metastore.Query{Kind: metastore.QueryAction, ActionID: admin.ActionID})
	if err != nil || proof.Value.Action == nil || *proof.Value.Action != original {
		t.Fatal("已提交旧动作在恢复中变化", proof.Value.Action, err)
	}
	retired, err := controller.ReadMeta(ctx, metastore.Query{Kind: metastore.QueryServiceRetirement, Instance: meta.ServiceInstanceID{NodeUID: next.options.NodeUID, BootID: previous.bootID, ServiceEpoch: 1}})
	if err != nil || retired.Value.ServiceRetirement == nil || retired.Value.ServiceRetirement.Progress.CompletedAt.Index == 0 || retired.Value.ServiceRetirement.Stopped {
		t.Fatal("重开缺失原前代的独立退休事实", retired.Value.ServiceRetirement, err)
	}
}

func TestControllerOnlyRuntimeHasManagementWithoutData(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	base := testNodeOptions(t)

	seed := func(name string, wrongFingerprint bool) (Options, meta.Result) {
		t.Helper()
		seedOptions := cloneOptions(base)
		seedOptions.DataDir = shortNodeRoot(t)
		seedPeer := &seedOptions.Peers[0]
		seedPeer.Endpoint = freeProcessLoopbackAddress(t)
		seedOptions.ListenAddress = seedPeer.Endpoint
		pub := dataPublicOptions(t)
		seedOptions.Public = pub
		seedEndpoints := meta.EndpointSet{Raft: seedPeer.Endpoint, Client: pub.Client.ListenAddress, Admin: pub.Admin.ListenAddress}
		binding := meta.CertificateBinding{SAN: seedPeer.SAN, Fingerprint: seedPeer.Fingerprint}
		if wrongFingerprint {
			binding.Fingerprint[0] ^= 1
		}
		metaRunner, openErr := metaraft.Open(metaraft.Options{DataDir: filepath.Join(seedOptions.DataDir, "meta"), Identity: seedOptions.MetaIdentity(), BootstrapDigest: seedOptions.metaBootstrapDigest()})
		if openErr != nil {
			t.Fatalf("%s 预置 MetaRaft 启动失败: %v", name, openErr)
		}
		defer func() {
			closeCtx, stop := context.WithTimeout(context.Background(), 10*time.Second)
			defer stop()
			if closeErr := metaRunner.Close(closeCtx); closeErr != nil {
				t.Errorf("%s 关闭预置 MetaRaft 失败: %v", name, closeErr)
			}
		}()
		for {
			status := metaRunner.Status()
			if status.Ready && status.Leader {
				break
			}
			select {
			case <-ctx.Done():
				t.Fatalf("%s 预置 MetaRaft 未 ready: %+v", name, status)
			case <-time.After(10 * time.Millisecond):
			}
		}
		await := func(action string, command meta.Command) meta.Result {
			t.Helper()
			proposal, proposeErr := metaRunner.Propose(ctx, command)
			if proposeErr != nil {
				t.Fatalf("%s 提交 %s 失败: %v", name, action, proposeErr)
			}
			select {
			case outcome, ok := <-proposal.Done:
				if !ok || outcome.Err != nil || outcome.Result.Code != meta.CodeApplied {
					t.Fatalf("%s %s 未真实提交: %+v", name, action, outcome)
				}
				return outcome.Result
			case <-ctx.Done():
				t.Fatalf("%s 等待 %s 超时: %v", name, action, ctx.Err())
				return meta.Result{}
			}
		}
		node := meta.NodeRecord{UID: seedOptions.NodeUID, Revision: 1, Endpoints: seedEndpoints, Binding: binding, State: meta.NodeJoining}
		await("RegisterNode", meta.Command{Kind: meta.CmdRegisterNode, ClusterUID: seedOptions.ClusterUID, MetaGroupUID: seedOptions.MetaGroupUID,
			Admin: &meta.AdminContext{ActionID: meta.ActionID(name + "-register"), Principal: "trusted-fixture", Reason: "注册固定 voter 和真实服务端点"}, RegisterNode: &meta.RegisterNodeInput{Node: node}})
		await("ActivateNode", meta.Command{Kind: meta.CmdActivateNode, ClusterUID: seedOptions.ClusterUID, MetaGroupUID: seedOptions.MetaGroupUID,
			Admin: &meta.AdminContext{ActionID: meta.ActionID(name + "-activate"), Principal: "trusted-fixture", Reason: "激活固定 voter"},
			ActivateNode: &meta.ActivateNodeInput{NodeUID: node.UID, ExpectedRevision: 1,
				Receipt: meta.InitReceipt{NodeUID: node.UID, Revision: 1, Endpoints: node.Endpoints, Binding: node.Binding, BootID: [16]byte{3}, Nonce: [16]byte{4}, Capacity: 1}}})
		action := meta.ActionID(name + "-enable-controller")
		result := await("EnableControlCatalog", meta.Command{Kind: meta.CmdEnableControlCatalog, ClusterUID: seedOptions.ClusterUID, MetaGroupUID: seedOptions.MetaGroupUID,
			Admin: &meta.AdminContext{ActionID: action, Principal: "trusted-fixture", Reason: "真实 WAL 的 controller-only 角色"},
			EnableControlCatalog: &meta.EnableControlCatalogInput{ExpectedFeatureRevision: 0,
				Attributes: []meta.NodeAttributes{{NodeUID: node.UID, NodeRevision: 2, Roles: meta.NodeRoleController, FaultDomain: seedPeer.FaultDomain}}}})
		if result.AppliedPosition.Index == 0 {
			t.Fatalf("%s EnableControlCatalog 缺少真实 applied position", name)
		}
		return seedOptions, result
	}

	seedOptions, enabled := seed("t8-controller-only", false)
	metaDigest := seedOptions.metaBootstrapDigest()
	t.Logf("CONTROLLER_ONLY_WAL digest=%x node=%s replica=%d enable_index=%d", metaDigest, seedOptions.NodeUID, localMetaReplica(seedOptions), enabled.AppliedPosition.Index)
	runtime, err := Open(ctx, seedOptions)
	if err != nil {
		t.Fatalf("原 digest 下恢复真实 controller-only WAL 失败: %v", err)
	}
	t.Cleanup(func() {
		closeCtx, stop := context.WithTimeout(context.Background(), 12*time.Second)
		defer stop()
		if closeErr := runtime.Close(closeCtx); closeErr != nil {
			t.Errorf("关闭恢复后的 controller-only Runtime 失败: %v", closeErr)
		}
	})
	claim := waitServiceOwnedForTest(t, ctx, runtime)
	if claim.Claim.Instance.NodeUID != seedOptions.NodeUID || claim.Claim.Instance.ServiceEpoch == 0 {
		t.Fatalf("controller-only 没有取得本机统一管理 Claim: %+v", claim)
	}
	key, err := auth.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(key.Discard)
	cluster := meta.Resource{Kind: meta.ResourceCluster, ClusterUID: seedOptions.ClusterUID}
	role := meta.RoleRecord{ID: "t8-controller-inspector", Revision: 1, Grants: []meta.Grant{{Permission: meta.PermissionClusterInspect, Resource: cluster}, {Permission: meta.PermissionCredentialManage, Resource: cluster}}}
	credential := meta.CredentialRecord{ID: meta.KeyID(key.ID()), SecretHash: key.Hash(), Principal: "t8-controller", Roles: []meta.RoleID{role.ID}, Status: meta.CredentialActive, Revision: 1, SecurityEpoch: 1}
	bootstrapAction := meta.ActionID("t8-controller-bootstrap-security")
	proposal, err := runtime.ProposeMeta(ctx, meta.Command{Kind: meta.CmdBootstrapSecurity, ClusterUID: seedOptions.ClusterUID, MetaGroupUID: seedOptions.MetaGroupUID,
		Admin:             &meta.AdminContext{ActionID: bootstrapAction, Principal: "system:bootstrap", Reason: "controller-only TLS 管理验证", Source: "test"},
		BootstrapSecurity: &meta.BootstrapSecurityInput{Credential: credential, Role: role}})
	if err != nil {
		t.Fatal("controller-only BootstrapSecurity 提交失败", err)
	}
	if result := waitMetaOutcome(t, ctx, proposal.Done); result.Err != nil || result.Result.Code != meta.CodeApplied {
		t.Fatalf("controller-only BootstrapSecurity 未应用: %+v", result)
	}
	rawKey := key.Reveal()
	for {
		if _, err := runtime.AuthenticateAPIKeyForUse(rawKey, meta.AuthorityManagement); err == nil {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("controller-only 管理 authority 未安装", ctx.Err())
		case <-time.After(20 * time.Millisecond):
		}
	}
	f := publicRuntimeFixture{runtime: runtime, ctx: ctx, apiKey: rawKey, keyID: meta.KeyID(key.ID()), options: seedOptions}
	sdk := newPublicOperationSDK(t, f)
	description, err := sdk.Admin().DescribeCluster(ctx)
	if err != nil || len(description.Nodes) != 1 || description.Nodes[0].Attributes == nil || !description.Nodes[0].Attributes.Controller || description.Nodes[0].Attributes.Data {
		t.Fatalf("真实 TLS SDK 未发现 controller-only 权威角色: %+v err=%v", description, err)
	}
	observed, err := sdk.Admin().GetNodeStatus(ctx)
	if err != nil || !observed.ManagementInstalled || !observed.ManagementReady || observed.DataInstalled || observed.DataReady || observed.ServiceEpoch != claim.Claim.Instance.ServiceEpoch {
		t.Fatalf("controller-only GetNodeStatus 错误: %+v err=%v", observed, err)
	}
	if _, err := runtime.AuthenticateAPIKeyForUse(rawKey, meta.AuthorityData); !errors.Is(err, auth.ErrAuthorityUnavailable) && !errors.Is(err, ErrExternalNotReady) {
		t.Fatalf("controller-only 意外取得 DATA 新消息资格: %v", err)
	}
	publicClient, _, clientCtx := f.clientClient(t)
	_, err = publicClient.Publish(clientCtx, &apiv1.PublishRequest{
		Target:   &apiv1.QueueTarget{ClusterUid: string(seedOptions.ClusterUID), QueueUid: "controller-only-queue", PartitionUid: "controller-only-partition", PlacementEpoch: 1},
		Envelope: &apiv1.MessageEnvelope{MessageId: "controller-only-publish", Body: []byte("data"), ProducedAt: time.Now().UTC().Format(time.RFC3339Nano)},
	})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("纯 Controller 的公开 DATA 请求未在用途接纳处拒绝: %v", err)
	}
	actual, err := runtime.ReadMeta(ctx, metastore.Query{Kind: metastore.QueryAction, ActionID: meta.ActionID("t8-controller-only-enable-controller")})
	if err != nil || actual.Value.Action == nil || actual.Value.Action.FirstResult != enabled {
		t.Fatalf("真实线性 QueryAction 未保留原目录启用回执: %+v err=%v", actual.Value.Action, err)
	}

	t.Run("不同固定证书pin仍拒绝", func(t *testing.T) {
		badOptions, _ := seed("t8-controller-bad-pin", true)
		opened, openErr := Open(ctx, badOptions)
		if opened != nil {
			closeCtx, stop := context.WithTimeout(context.Background(), 10*time.Second)
			_ = opened.Close(closeCtx)
			stop()
		}
		if !errors.Is(openErr, metaraft.ErrBootstrapMismatch) {
			t.Fatalf("固定证书 pin 不匹配必须 fail-closed，got %v", openErr)
		}
	})
}
