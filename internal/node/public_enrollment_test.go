package node

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	sdkclient "github.com/dong123444/RivetMQ/client"
	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/raftplane"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// TestOrderWebhook 用临时 TLS 节点和回环 HTTP 接收端跑通订单投递，无需预先启动集群。
func TestOrderWebhook(t *testing.T) {
	f := newPublicRuntimeFixtureWithTimeout(t, 90*time.Second)
	policy := queue.DefaultTaskPolicy(1)
	policy.MaxDeliveryAttempts = 2 // 包含首次领取。
	target := createPublicTestQueueWithPolicy(t, f, 1, policy)
	ref := sdkclient.QueueRef{UID: target.GetQueueUid()}
	sdk := newPublicOperationSDK(t, f)

	const paid, unavailable = "order-1042-webhook", "order-1043-webhook"
	bodies := map[string]string{
		paid:        `{"order_id":"1042","event":"order.paid"}`,
		unavailable: `{"order_id":"1043","event":"order.paid"}`,
	}
	// 仅在测试中用内存表模拟接收端的业务记录。生产中应原子地持久化幂等键与业务变更。
	var receipts sync.Map
	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := r.Header.Get("Idempotency-Key")
		want, known := bodies[id]
		body, err := io.ReadAll(io.LimitReader(r.Body, int64(len(want)+1)))
		if err != nil || r.Method != http.MethodPost || !known || string(body) != want {
			t.Error("接收端收到意外的请求、幂等键或订单正文")
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if id == unavailable {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		// 模拟对方已记账，首次响应却是 503。重试命中同一条记录，直接返回成功。
		if _, duplicate := receipts.LoadOrStore(id, want); !duplicate {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer receiver.Close()
	receiver.Client().Timeout = 5 * time.Second

	// 由业务 Worker 发起 HTTP 请求。返回普通错误让 SDK 发送可重试 NACK，返回 nil 则 ACK。
	var mu sync.Mutex
	responses := make(map[string][]int)
	worker := func(ctx context.Context, d *sdkclient.Delivery) error {
		msg := d.Message()
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, receiver.URL, bytes.NewReader(msg.Body))
		if err != nil {
			return err
		}
		req.Header.Set("Content-Type", msg.ContentType)
		req.Header.Set("Idempotency-Key", msg.ID)
		resp, err := receiver.Client().Do(req)
		if err != nil {
			t.Errorf("回环 HTTP 请求失败: %v", err)
			return err
		}
		defer resp.Body.Close()
		mu.Lock()
		responses[msg.ID] = append(responses[msg.ID], resp.StatusCode)
		mu.Unlock()
		if resp.StatusCode != http.StatusOK {
			t.Logf("%s attempt=%d HTTP=%d NACK", msg.ID, d.DeliveryCount(), resp.StatusCode)
			return fmt.Errorf("Webhook 返回 HTTP %d", resp.StatusCode)
		}
		t.Logf("%s attempt=%d HTTP=%d ACK", msg.ID, d.DeliveryCount(), resp.StatusCode)
		return nil
	}
	ctx, stop := context.WithCancel(f.ctx)
	done := make(chan error, 1)
	go func() {
		defer close(done)
		done <- sdk.Consumer().Run(ctx, ref, worker)
	}()
	defer func() {
		stop()
		select {
		case err := <-done:
			if err != nil && !errors.Is(err, context.Canceled) {
				t.Errorf("Worker 退出失败: %v", err)
			}
		case <-time.After(10 * time.Second):
			t.Error("等待 Worker 退出超时")
		}
	}()

	for _, tc := range []struct {
		id       string
		wantHTTP []int
		want     sdkclient.TaskState
	}{
		{paid, []int{503, 200}, apiv1.TaskState_TASK_STATE_COMPLETED},
		{unavailable, []int{503, 503}, apiv1.TaskState_TASK_STATE_DLQ},
	} {
		msg := sdkclient.Message{ID: tc.id, Body: []byte(bodies[tc.id]), ContentType: "application/json", ProducedAt: time.Now().UTC().Format(time.RFC3339Nano)}
		result, err := sdk.Producer().Publish(ctx, ref, msg)
		if err != nil || result.Outcome != sdkclient.OutcomeKnownApplied {
			t.Fatalf("%s 发布未获确认，停止且不盲目重投: outcome=%v err=%v", tc.id, result.Outcome, err)
		}
		// 本例在空队列中每个 ID 只发布一次，核对查到的唯一条目与发布回执一致。
		page, err := sdk.Admin().LookupMessageIDs(ctx, result.Target, sdkclient.ConsistencyLinearizable, tc.id, sdkclient.PageRequest{Limit: 2})
		if err != nil || page.Outcome != apiv1.QueryOutcome_QUERY_OUTCOME_OK || page.Page.HasMore || len(page.Items) != 1 ||
			page.Items[0].Entry != result.Entry || page.Items[0].Metadata.MessageID != tc.id {
			t.Fatalf("%s 无法核对发布条目: 命中数=%d err=%v", tc.id, len(page.Items), err)
		}
		for {
			query, err := sdk.Admin().GetTask(ctx, result.Target, sdkclient.ConsistencyLinearizable, page.Items[0].Entry)
			task := query.Task
			if err != nil || query.Outcome != apiv1.QueryOutcome_QUERY_OUTCOME_OK || task == nil || task.Entry != result.Entry || task.Metadata.MessageID != tc.id {
				t.Fatalf("%s 查询条目失败: outcome=%v err=%v", tc.id, query.Outcome, err)
			}
			if task.State == apiv1.TaskState_TASK_STATE_COMPLETED || task.State == apiv1.TaskState_TASK_STATE_DLQ {
				if task.State != tc.want || task.DeliveryCount != policy.MaxDeliveryAttempts {
					t.Fatalf("%s 状态或领取次数不符: %v deliveries=%d", tc.id, task.State, task.DeliveryCount)
				}
				t.Logf("%s LookupMessageIDs=%d GetTask=%s deliveries=%d", tc.id, len(page.Items), strings.TrimPrefix(task.State.String(), "TASK_STATE_"), task.DeliveryCount)
				break
			}
			select {
			case err := <-done:
				t.Fatal("Worker 提前退出", err)
			case <-ctx.Done():
				t.Fatal("等待订单投递结果超时", tc.id, task.State, ctx.Err())
			case <-time.After(100 * time.Millisecond):
			}
		}
		mu.Lock()
		got := slices.Clone(responses[tc.id])
		mu.Unlock()
		if !slices.Equal(got, tc.wantHTTP) {
			t.Fatalf("%s HTTP 响应序列=%v，期望 %v", tc.id, got, tc.wantHTTP)
		}
		// 队列的 ACK 只说明 Worker 确认完成，接收端是否记账要单独核对。
		if _, recorded := receipts.Load(tc.id); recorded != (tc.id == paid) {
			t.Fatal("接收端业务记录与预期不符", tc.id)
		}
	}
}

func TestPublicEnrollmentSDKAdmission(t *testing.T) {
	f := newPublicRuntimeFixture(t)
	sdk := newPublicOperationSDK(t, f)
	input := sdkclient.EnrollDataNodeInput{ActionID: "public-enroll-d", Reason: "公开登记DATA", NodeUID: "public-data-d", RaftEndpoint: "127.0.0.1:29503", CertificateSAN: "d.example", CertificateFingerprint: [32]byte{1}}
	raw, _, rawCtx := f.adminClient(t)
	_, denied := raw.EnrollDataNode(rawCtx, &apiv1.EnrollDataNodeRequest{ClusterUid: string(f.options.ClusterUID), ActionId: input.ActionID, Reason: input.Reason, NodeUid: input.NodeUID, RaftEndpoint: input.RaftEndpoint, CertificateSan: input.CertificateSAN, CertificateFingerprint: input.CertificateFingerprint[:]})
	if status.Code(denied) != codes.PermissionDenied {
		t.Fatal("服务端缺少membership权限未拒绝", denied)
	}
	result, err := sdk.Admin().EnrollDataNode(f.ctx, input)
	if err == nil || result.Outcome != sdkclient.OutcomeUnknown {
		t.Fatal("SDK派发后错误未遵守现有保守UNKNOWN合同", result, err)
	}
	proof, readErr := f.runtime.ReadMeta(f.ctx, metastore.Query{Kind: metastore.QueryAction, ActionID: meta.ActionID(input.ActionID)})
	if readErr != nil || proof.Value.Found {
		t.Fatal("拒绝登记留下了回执", readErr)
	}
	grantEnrollmentMembership(t, f)
	result, err = sdk.Admin().EnrollDataNode(f.ctx, input)
	if err != nil || result.Outcome != sdkclient.OutcomeKnownApplied || result.NodeUID != input.NodeUID || result.Revision != 1 {
		t.Fatal("公开登记未提交", result, err)
	}
	query, err := sdk.Admin().GetOperation(f.ctx, input.ActionID)
	if err != nil || query.Operation == nil || query.Operation.Execution == nil || query.Operation.Execution.Phase != meta.EnrollmentPhaseEnrolled || query.Operation.Execution.Completed || query.Operation.FirstResult != result {
		t.Fatal("操作查询未保留原登记回执", query, err)
	}
	result2, err := sdk.Admin().EnrollDataNode(f.ctx, input)
	if err != nil || result2.Code != apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_ALREADY_APPLIED || result2.AppliedPosition != result.AppliedPosition {
		t.Fatal("同一原动作丢失首次结果", result2, err)
	}
	input.FaultDomain = "conflicting-zone"
	conflict, err := sdk.Admin().EnrollDataNode(f.ctx, input)
	if err == nil || conflict.Code != apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_CONFLICT {
		t.Fatal("同ID变更内容未冲突", conflict, err)
	}
}

func grantEnrollmentMembership(t *testing.T, f publicRuntimeFixture) {
	t.Helper()
	grants := []*apiv1.RoleGrant{}
	for _, permission := range []apiv1.AdminPermission{apiv1.AdminPermission_ADMIN_PERMISSION_CLUSTER_INSPECT, apiv1.AdminPermission_ADMIN_PERMISSION_CLUSTER_CONFIGURE, apiv1.AdminPermission_ADMIN_PERMISSION_CREDENTIAL_MANAGE, apiv1.AdminPermission_ADMIN_PERMISSION_CLUSTER_MEMBERSHIP} {
		grants = append(grants, &apiv1.RoleGrant{Permission: permission, ResourceKind: apiv1.AdminResourceKind_ADMIN_RESOURCE_KIND_CLUSTER})
	}
	for _, permission := range []apiv1.AdminPermission{apiv1.AdminPermission_ADMIN_PERMISSION_QUEUE_CONFIGURE, apiv1.AdminPermission_ADMIN_PERMISSION_QUEUE_INSPECT, apiv1.AdminPermission_ADMIN_PERMISSION_QUEUE_PUBLISH, apiv1.AdminPermission_ADMIN_PERMISSION_QUEUE_CONSUME} {
		grants = append(grants, &apiv1.RoleGrant{Permission: permission, ResourceKind: apiv1.AdminResourceKind_ADMIN_RESOURCE_KIND_QUEUE, ResourceUid: "public-test-queue"})
	}
	message, err := f.runtime.AdminRPC(f.ctx, f.adminSession(t), apiv1.Admin_UpsertRole_FullMethodName, &apiv1.UpsertRoleRequest{ClusterUid: string(f.options.ClusterUID), RoleId: "public-test-inspector", ExpectedRevision: 1, Grants: grants, ActionId: "grant-enrollment-membership", Reason: "登记权限验收"})
	if err != nil || message.(*apiv1.UpsertRoleResponse).GetResult().GetCode() != apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_APPLIED {
		t.Fatal(message, err)
	}
	waitWorkflowEnforced(t, &f, string(f.options.ClusterUID), "grant-enrollment-membership")
}

func TestPublicEnrollmentAutomaticService(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 140*time.Second)
	defer cancel()
	network := newProcessNetwork(t, 2)
	aOptions, dOptions := dataRuntimeOptions(t, network, 0, 1), dataRuntimeOptions(t, network, 1, 1)
	aOptions.Public, dOptions.Public = dataPublicOptions(t), dataPublicOptions(t)
	a := openDataRuntimeFixture(t, aOptions)
	a.serviceDataPausedForTest.Store(false)
	waitBatchMetaLeader(t, ctx, a)
	waitBatchNodeActive(t, ctx, a)
	waitServiceOwnedForTest(t, ctx, a)
	key, err := auth.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(key.Discard)
	uid := queue.QueueUID("enrollment-service-q")
	resource := meta.Resource{Kind: meta.ResourceCluster, ClusterUID: a.options.ClusterUID}
	qResource := meta.Resource{Kind: meta.ResourceQueue, ClusterUID: a.options.ClusterUID, QueueUID: uid}
	role := meta.RoleRecord{ID: "enrollment-admin", Revision: 1, Grants: []meta.Grant{{Permission: meta.PermissionClusterInspect, Resource: resource}, {Permission: meta.PermissionClusterConfigure, Resource: resource}, {Permission: meta.PermissionClusterMembership, Resource: resource}, {Permission: meta.PermissionCredentialManage, Resource: resource}, {Permission: meta.PermissionQueueInspect, Resource: qResource}, {Permission: meta.PermissionQueueConfigure, Resource: qResource}, {Permission: meta.PermissionQueuePublish, Resource: qResource}, {Permission: meta.PermissionQueueConsume, Resource: qResource}}}
	sort.Slice(role.Grants, func(i, j int) bool { return role.Grants[i].Permission < role.Grants[j].Permission })
	p, err := a.BootstrapSecurity(ctx, meta.BootstrapSecurityInput{Credential: meta.CredentialRecord{ID: meta.KeyID(key.ID()), SecretHash: key.Hash(), Principal: "enrollment-admin", Roles: []meta.RoleID{role.ID}, Status: meta.CredentialActive, Revision: 1, SecurityEpoch: 1}, Role: role})
	if err != nil {
		t.Fatal(err)
	}
	if out := waitMetaOutcome(t, ctx, p.Done); out.Err != nil || out.Result.Code != meta.CodeApplied {
		t.Fatal(out)
	}
	rawKey := key.Reveal()
	authCtx, stopAuth := context.WithTimeout(ctx, 15*time.Second)
	defer stopAuth()
	var authErr error
	for {
		if _, authErr = a.AuthenticateAPIKeyForUse(rawKey, meta.AuthorityManagement); authErr == nil {
			break
		}
		select {
		case <-authCtx.Done():
			t.Logf("A registered=%t installed=%t meta=%+v authErr=%v", a.registered.Load(), a.authInstalled.Load(), a.MetaStatus(), authErr)
			diag, stop := context.WithTimeout(context.Background(), 2*time.Second)
			defer stop()
			claim := a.serviceClaim.Load()
			if claim != nil {
				proof, err := a.readAuthority(diag, randomNonce(), raftplane.AuthorityRequest{Claim: *claim, Use: meta.AuthorityManagement, Instance: claim.Instance, PublicKey: claim.PublicKey})
				t.Logf("A读取自身管理来源 found=%t snapshot=%t err=%v", proof.Value.Found, proof.Value.AuthSnapshot != nil, err)
			}
			t.Fatal("固定controller未完成管理认证", authCtx.Err())
		case <-time.After(25 * time.Millisecond):
		}
	}
	t.Log("A管理认证已就绪")
	f := publicRuntimeFixture{runtime: a, ctx: ctx, apiKey: rawKey, options: aOptions}
	sdk := newPublicOperationSDK(t, f)
	clientEndpoint, err := publicEndpointHostPort(dOptions.Public.Client.AdvertiseEndpoint)
	if err != nil {
		t.Fatal(err)
	}
	adminEndpoint, err := publicEndpointHostPort(dOptions.Public.Admin.AdvertiseEndpoint)
	if err != nil {
		t.Fatal(err)
	}
	peer := network.peers[1]
	input := sdkclient.EnrollDataNodeInput{ActionID: "sdk-online-enrollment", Reason: "通过用户SDK在线加入D", NodeUID: string(dOptions.NodeUID), ClientEndpoint: clientEndpoint, AdminEndpoint: adminEndpoint, RaftEndpoint: peer.Endpoint, CertificateSAN: peer.SAN, CertificateFingerprint: peer.Fingerprint, FaultDomain: peer.FaultDomain}
	first, err := sdk.Admin().EnrollDataNode(ctx, input)
	if err != nil || first.Outcome != sdkclient.OutcomeKnownApplied {
		t.Fatal("公开登记失败", first, err)
	}
	t.Log("SDK已持久登记离线D")
	initial, err := sdk.Admin().GetOperation(ctx, input.ActionID)
	if err != nil || initial.Operation == nil || initial.Operation.Execution == nil || initial.Operation.Execution.Phase != meta.EnrollmentPhaseEnrolled || initial.Operation.Execution.Completed {
		t.Fatal("离线D被宣布加入完成", initial, err)
	}
	d := openDataRuntimeFixture(t, dOptions)
	var activated sdkclient.OperationQuery
	for {
		activated, err = sdk.Admin().GetOperation(ctx, input.ActionID)
		if err == nil && activated.Operation != nil && activated.Operation.Execution != nil && activated.Operation.Execution.Phase == meta.EnrollmentPhaseActivated {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("D上线后没有自动激活持久进度", ctx.Err(), err)
		case <-time.After(25 * time.Millisecond):
		}
	}
	if activated.Operation.FirstResult != first || activated.Operation.Execution.Completed || d.authInstalled.Load() {
		t.Fatal("激活阶段误报管理安装或改写首次回执")
	}
	t.Log("D自动激活与ACTIVATED进度已完成")
	d.serviceDataPausedForTest.Store(false)
	for {
		progress, err := sdk.Admin().GetOperation(ctx, input.ActionID)
		if err == nil && progress.Operation != nil && progress.Operation.Execution != nil && progress.Operation.Execution.Completed {
			if progress.Operation.Execution.Phase != meta.EnrollmentPhaseManagementActive || progress.Operation.Execution.Revision != 3 || progress.Operation.FirstResult != first {
				t.Fatal("加入完成不是原操作的真实管理安装", progress)
			}
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("管理安装未持久关闭加入操作", ctx.Err(), err)
		case <-time.After(25 * time.Millisecond):
		}
	}
	// 加入完成只说明管理安装；消息资格仍需真实分区、DATA授权和策略观察。
	t.Log("D首次管理安装与MANAGEMENT_ACTIVE进度已完成")
	policy := queue.DefaultTaskPolicy(1)
	created, err := sdk.Admin().CreateQueue(ctx, sdkclient.CreateQueueInput{QueueUID: string(uid), Name: "enrollment-service", RF: 1, DevSingleReplica: true, ActionID: "sdk-enrollment-create", Reason: "新D实际承载消息", Policy: sdkclient.QueuePolicy{MaxDeliveryAttempts: policy.MaxDeliveryAttempts, LeaseDurationNanos: uint64(policy.LeaseDuration), RetryAlgorithm: policy.RetryAlgorithm, RetryBaseDelayNanos: uint64(policy.RetryBaseDelay), RetryMultiplier: policy.RetryMultiplier, RetryMaxDelayNanos: uint64(policy.RetryMaxDelay), TerminalResultRetentionNanos: uint64(policy.TerminalResultRetention), RedriveCooldownNanos: uint64(policy.RedriveCooldown), MaxMessageBytes: policy.MaxMessageBytes, PolicyVersion: policy.PolicyVersion}, Partitions: []sdkclient.QueuePartitionPlan{{PartitionUID: "enrollment-service-p", OwnerGroupUID: "enrollment-service-g", Replicas: []sdkclient.ReplicaPlacement{{NodeUID: input.NodeUID, ReplicaID: 31}}}}})
	if err != nil || created.Outcome != sdkclient.OutcomeKnownApplied {
		t.Fatal("用户SDK无法在新D创建分区", created, err)
	}
	for {
		description, err := sdk.Admin().DescribeQueue(ctx, sdkclient.QueueRef{UID: string(uid)})
		if err == nil && len(description.Partitions) == 1 && description.Partitions[0].Ready {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("新D消息资格未就绪", ctx.Err(), err)
		case <-time.After(25 * time.Millisecond):
		}
	}
	dSDK := newPublicOperationSDK(t, publicRuntimeFixture{runtime: d, ctx: ctx, apiKey: rawKey, options: dOptions})
	exerciseDataSDKMessage(t, ctx, dSDK, string(a.options.ClusterUID), string(uid), "enrollment-service-p", "enrolled-data-message")
	if d.meta.Load() != nil {
		t.Fatal("公开登记扩大为Meta voter")
	}
	owned := waitServiceOwnedForTest(t, ctx, d)
	if err := dSDK.Close(ctx); err != nil {
		t.Fatal(err)
	}
	closeCtx, stopClose := context.WithTimeout(ctx, 10*time.Second)
	err = d.Close(closeCtx)
	stopClose()
	if err != nil {
		t.Fatal(err)
	}
	reopened := openDataRuntimeFixture(t, dOptions)
	reopened.serviceDataPausedForTest.Store(false)
	next := waitServiceOwnedForTest(t, ctx, reopened)
	if next.Claim.Instance.ServiceEpoch != owned.Claim.Instance.ServiceEpoch+1 || next.Claim.Instance.BootID == owned.Claim.Instance.BootID {
		t.Fatal("D重开未取得真实后继Claim")
	}
	progress, err := sdk.Admin().GetOperation(ctx, input.ActionID)
	if err != nil || progress.Operation == nil || progress.Operation.Execution == nil || progress.Operation.Execution.Revision != 3 || !progress.Operation.Execution.Completed || progress.Operation.FirstResult != first {
		t.Fatal("重启改写原登记完成记录", progress, err)
	}
	reopenedSDK := newPublicOperationSDK(t, publicRuntimeFixture{runtime: reopened, ctx: ctx, apiKey: rawKey, options: dOptions})
	for {
		description, err := reopenedSDK.Admin().DescribeQueue(ctx, sdkclient.QueueRef{UID: string(uid)})
		if err == nil && reopened.publicReady() && reopened.dataAuthorityInstalled.Load() && len(description.Partitions) == 1 && description.Partitions[0].Ready {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("公开加入D重开后没有恢复消息资格", ctx.Err(), err)
		case <-time.After(50 * time.Millisecond):
		}
	}
	exerciseDataSDKMessage(t, ctx, reopenedSDK, string(a.options.ClusterUID), string(uid), "enrollment-service-p", "enrolled-data-after-reopen")
}

func TestPublicEnrollmentResumesAfterMetaLeaderClose(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	network := newProcessNetwork(t, 4)
	committed := make(chan meta.Command, 1)
	var activationOwner atomic.Pointer[Runtime]
	var activationResults atomic.Int32
	securityTestHooks.AfterDataActivationResult = func(command meta.Command, result meta.Result) error {
		if command.ActivateNode == nil || command.ActivateNode.NodeUID != meta.NodeUID(network.peers[3].NodeUID) {
			return nil
		}
		activationResults.Add(1)
		select {
		case committed <- command.Clone():
		default:
		}
		owner := activationOwner.Load()
		if owner != nil {
			<-owner.externalCtx.Done()
		}
		return errors.New("已提交激活在协调者收到结果前停止")
	}
	// 先登记清理，后创建Runtime，保证全部后台任务退出后才清除全局探针。
	t.Cleanup(func() { securityTestHooks.AfterDataActivationResult = nil })
	nodes := make([]*Runtime, 3)
	options := make([]Options, 4)
	for i := range options {
		options[i] = dataRuntimeOptions(t, network, i, 3)
		options[i].Public = dataPublicOptions(t)
		if i < 3 {
			nodes[i] = openDataRuntimeFixture(t, options[i])
		}
	}
	leader := waitPublicDataMetaLeader(t, ctx, nodes)
	a := nodes[leader]
	activationOwner.Store(a)
	for _, node := range nodes {
		for {
			proof, err := a.ReadMeta(ctx, metastore.Query{Kind: metastore.QueryNode, NodeUID: node.options.NodeUID})
			if err == nil && proof.Value.Node != nil && proof.Value.Node.State == meta.NodeActive {
				break
			}
			select {
			case <-ctx.Done():
				t.Fatal("固定Meta节点未激活", node.options.NodeUID, err)
			case <-time.After(25 * time.Millisecond):
			}
		}
		waitServiceOwnedForTest(t, ctx, node)
	}
	t.Log("ABC固定Meta已激活并取得各自Claim")
	key, err := auth.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(key.Discard)
	resource := meta.Resource{Kind: meta.ResourceCluster, ClusterUID: a.options.ClusterUID}
	role := meta.RoleRecord{ID: "enrollment-rf3", Revision: 1, Grants: []meta.Grant{{Permission: meta.PermissionClusterInspect, Resource: resource}, {Permission: meta.PermissionClusterMembership, Resource: resource}, {Permission: meta.PermissionCredentialManage, Resource: resource}}}
	sort.Slice(role.Grants, func(i, j int) bool { return role.Grants[i].Permission < role.Grants[j].Permission })
	p, err := a.BootstrapSecurity(ctx, meta.BootstrapSecurityInput{Credential: meta.CredentialRecord{ID: meta.KeyID(key.ID()), SecretHash: key.Hash(), Principal: "enrollment-rf3", Roles: []meta.RoleID{role.ID}, Status: meta.CredentialActive, Revision: 1, SecurityEpoch: 1}, Role: role})
	if err != nil {
		t.Fatal(err)
	}
	if outcome := waitMetaOutcome(t, ctx, p.Done); outcome.Err != nil || outcome.Result.Code != meta.CodeApplied {
		t.Fatal(outcome)
	}
	rawKey := key.Reveal()
	for {
		if _, err := a.AuthenticateAPIKey(rawKey); err == nil {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("Meta管理认证未完成", ctx.Err())
		case <-time.After(25 * time.Millisecond):
		}
	}
	sdk := newPublicOperationSDK(t, publicRuntimeFixture{runtime: a, ctx: ctx, apiKey: rawKey, options: options[leader]})
	peer := network.peers[3]
	clientEndpoint, err := publicEndpointHostPort(options[3].Public.Client.AdvertiseEndpoint)
	if err != nil {
		t.Fatal(err)
	}
	adminEndpoint, err := publicEndpointHostPort(options[3].Public.Admin.AdvertiseEndpoint)
	if err != nil {
		t.Fatal(err)
	}
	input := sdkclient.EnrollDataNodeInput{ActionID: "rf3-public-enrollment", Reason: "换主后恢复已提交在线加入", NodeUID: peer.NodeUID, ClientEndpoint: clientEndpoint, AdminEndpoint: adminEndpoint, RaftEndpoint: peer.Endpoint, CertificateSAN: peer.SAN, CertificateFingerprint: peer.Fingerprint, FaultDomain: peer.FaultDomain}
	first, err := sdk.Admin().EnrollDataNode(ctx, input)
	if err != nil || first.Outcome != sdkclient.OutcomeKnownApplied {
		t.Fatal(first, err)
	}
	t.Log("D离线登记已由真实Meta多数派提交")
	d := openDataRuntimeFixture(t, options[3])
	a.serviceDataPausedForTest.Store(false)
	var originalActivation meta.Command
	select {
	case originalActivation = <-committed:
	case <-ctx.Done():
		t.Fatal("未命中真实激活提交后结果丢失窗口", ctx.Err())
	}
	t.Log("原激活已提交，协调者尚未收到结果即关闭")
	// 故障类型是graceful Close；不是hard Kill或断电验收。
	closeCtx, stopClose := context.WithTimeout(ctx, 10*time.Second)
	err = a.Close(closeCtx)
	stopClose()
	if err != nil {
		t.Fatal(err)
	}
	remaining := []*Runtime{}
	for i, node := range nodes {
		if i != leader {
			node.serviceDataPausedForTest.Store(false)
			remaining = append(remaining, node)
		}
	}
	next := remaining[waitPublicDataMetaLeader(t, ctx, remaining)]
	if next.options.NodeUID == a.options.NodeUID {
		t.Fatal("故障后未换Meta领导者")
	}
	t.Log("关闭原Meta leader后剩余两票已换主")
	d.serviceDataPausedForTest.Store(false)
	sdk2 := newPublicOperationSDK(t, publicRuntimeFixture{runtime: next, ctx: ctx, apiKey: rawKey, options: next.options})
	for {
		progress, err := sdk2.Admin().GetOperation(ctx, input.ActionID)
		if err == nil && progress.Operation != nil && progress.Operation.Execution != nil && progress.Operation.Execution.Completed {
			if progress.Operation.FirstResult != first || progress.Operation.Execution.Revision != 3 || progress.Operation.Execution.Phase != meta.EnrollmentPhaseManagementActive {
				t.Fatal("换主改写原动作或虚报完成", progress)
			}
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("Meta换主后未从持久登记恢复D加入", ctx.Err(), err)
		case <-time.After(50 * time.Millisecond):
		}
	}
	if d.meta.Load() != nil || len(next.MetaStatus().ConfState.Voters) != 3 || len(next.MetaStatus().ConfState.Learners) != 0 {
		t.Fatal("D加入改变固定Meta成员")
	}
	proof, err := next.ReadMeta(ctx, metastore.Query{Kind: metastore.QueryNode, NodeUID: d.options.NodeUID})
	if err != nil || proof.Value.Node == nil || proof.Value.Node.State != meta.NodeActive || proof.Value.Node.Revision != 2 {
		t.Fatal("加入恢复不是唯一激活演进", err)
	}
	if activationResults.Load() != 1 {
		t.Fatal("丢失结果后重复产生激活提交", activationResults.Load())
	}
	history, err := next.ReadMeta(ctx, metastore.Query{Kind: metastore.QueryAction, ActionID: originalActivation.Admin.ActionID})
	fingerprint, fpErr := meta.AdminFingerprint(originalActivation)
	if err != nil || fpErr != nil || history.Value.Action == nil || history.Value.Action.Fingerprint != fingerprint || history.Value.Action.FirstResult.Code != meta.CodeApplied || history.Value.Action.FirstResult.NodeUID != d.options.NodeUID {
		t.Fatal("换主未保留丢失结果的原激活动作", err, fpErr)
	}
}
