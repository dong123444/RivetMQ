package node

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"github.com/dong123444/RivetMQ/internal/apicontract"
	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/dataquery"
	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/partition"
	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/storage"
)

type claimIOBlock struct {
	mu      sync.Mutex
	point   storage.Point
	entered chan struct{}
	release chan struct{}
}

func (b *claimIOBlock) arm(point storage.Point) (<-chan struct{}, chan<- struct{}) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.point, b.entered, b.release = point, make(chan struct{}), make(chan struct{})
	return b.entered, b.release
}

func (b *claimIOBlock) hook(point storage.Point) {
	b.mu.Lock()
	if b.point != point || b.entered == nil || b.release == nil {
		b.mu.Unlock()
		return
	}
	entered, release := b.entered, b.release
	b.point, b.entered, b.release = "", nil, nil
	close(entered)
	b.mu.Unlock()
	<-release
}

func TestClaimRuntimeAuthorizedUsesRealActivePublishedQueue(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	block := &claimIOBlock{}
	previousOpen := openPartition
	var openedOptions partition.Options
	openPartition = func(options partition.Options) (*partition.Runner, error) {
		openedOptions = options
		previousHook := options.Hook
		options.Hook = func(point storage.Point) error {
			block.hook(point)
			if previousHook != nil {
				return previousHook(point)
			}
			return nil
		}
		return previousOpen(options)
	}
	defer func() { openPartition = previousOpen }()

	options := testNodeOptions(t)
	useEphemeralNodeListenAddress(t, &options)
	options.DataDir = shortNodeRoot(t)
	runtime, err := Open(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		closeCtx, closeCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer closeCancel()
		if err := runtime.Close(closeCtx); err != nil {
			t.Errorf("关闭测试 Runtime 失败：%v", err)
		}
	})
	waitBatchMetaLeader(t, ctx, runtime)

	const queueUID queue.QueueUID = "node-claim-authorized-queue"
	key, err := auth.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	defer key.Discard()
	clusterResource := meta.Resource{Kind: meta.ResourceCluster, ClusterUID: options.ClusterUID}
	queueResource := meta.Resource{Kind: meta.ResourceQueue, ClusterUID: options.ClusterUID, QueueUID: queueUID}
	role := meta.RoleRecord{ID: "claim-root", Revision: 1, Grants: []meta.Grant{
		{Permission: meta.PermissionClusterConfigure, Resource: clusterResource},
		{Permission: meta.PermissionCredentialManage, Resource: clusterResource},
		{Permission: meta.PermissionQueueConfigure, Resource: queueResource},
		{Permission: meta.PermissionQueueConsume, Resource: queueResource},
		{Permission: meta.PermissionQueueInspect, Resource: queueResource},
		{Permission: meta.PermissionQueuePublish, Resource: queueResource},
	}}
	credential := meta.CredentialRecord{ID: meta.KeyID(key.ID()), SecretHash: key.Hash(), Principal: "claim-root", Roles: []meta.RoleID{"claim-root"}, Status: meta.CredentialActive, Revision: 1, SecurityEpoch: 1}
	bootstrap, err := runtime.ProposeMeta(ctx, meta.Command{Kind: meta.CmdBootstrapSecurity, ClusterUID: options.ClusterUID, MetaGroupUID: options.MetaGroupUID,
		Admin:             &meta.AdminContext{ActionID: "node-claim-bootstrap", Principal: "system:bootstrap", Reason: "准备领取授权测试", Source: "test"},
		BootstrapSecurity: &meta.BootstrapSecurityInput{Credential: credential, Role: role}})
	if err != nil {
		t.Fatal(err)
	}
	if outcome := waitMetaOutcome(t, ctx, bootstrap.Done); outcome.Err != nil || outcome.Result.Code != meta.CodeApplied {
		t.Fatalf("Bootstrap 未应用：%+v", outcome)
	}
	rawKey := key.Reveal()
	if rawKey == "" {
		t.Fatal("生成的 API key 未能一次性 Reveal")
	}
	var session auth.Session
	for {
		if runtime.registered.Load() && runtime.authInstalled.Load() {
			session, err = runtime.AuthenticateAPIKey(rawKey)
			if err == nil {
				break
			}
		}
		select {
		case <-ctx.Done():
			t.Fatalf("真实服务实例 authority/session 未就绪：registered=%t installed=%t err=%v", runtime.registered.Load(), runtime.authInstalled.Load(), err)
		case <-time.After(20 * time.Millisecond):
		}
	}
	waitBatchNodeActive(t, ctx, runtime)

	const partitionUID queue.PartitionUID = "node-claim-authorized-partition"
	definition := meta.QueueDefinition{UID: queueUID, Name: "node-claim-authorized", Revision: 1, Policy: queue.DefaultTaskPolicy(1), RF: 1,
		DevelopmentSingleNode: true, LifecycleEpoch: 1, Mode: queue.ModeCreating, Partitions: []queue.PartitionUID{partitionUID}}
	part := meta.PartitionDefinition{UID: partitionUID, QueueUID: queueUID, OwnerGroupUID: "node-claim-authorized-owner", PlacementEpoch: 1, State: meta.PartitionCreating,
		Replicas: []meta.ReplicaPlacement{{NodeUID: options.NodeUID, ReplicaID: 1}}}
	create, err := runtime.ProposeMetaAuthorized(ctx, session, meta.Command{Kind: meta.CmdCreateQueue, ClusterUID: options.ClusterUID, MetaGroupUID: options.MetaGroupUID,
		Admin:       &meta.AdminContext{ActionID: "node-claim-create-queue", Principal: "ignored-by-owner", Reason: "准备领取授权队列", Source: "test"},
		CreateQueue: &meta.CreateQueueInput{Definition: definition, Partitions: []meta.PartitionDefinition{part}}})
	if err != nil {
		t.Fatalf("真实 Meta owner 拒绝授权创建队列：%v", err)
	}
	if outcome := waitMetaOutcome(t, ctx, create.Done); outcome.Err != nil || outcome.Result.Code != meta.CodeApplied {
		t.Fatalf("授权创建队列未应用：%+v", outcome)
	}
	var topology *metastore.QueueTopology
	for {
		proof, readErr := runtime.ReadMeta(ctx, metastore.Query{Kind: metastore.QueryQueueTopology, QueueUID: queueUID})
		if readErr == nil && proof.Value.Found && proof.Value.Topology != nil && proof.Value.Topology.Definition.Mode == queue.ModeActive {
			topology = proof.Value.Topology
			break
		}
		select {
		case <-ctx.Done():
			t.Fatalf("授权测试队列未进入 ACTIVE：err=%v", readErr)
		case <-time.After(50 * time.Millisecond):
		}
	}
	if len(topology.Partitions) != 1 || topology.Partitions[0].UID != partitionUID || topology.Partitions[0].PlacementEpoch != part.PlacementEpoch {
		t.Fatalf("测试拓扑分区不符：%+v", topology.Partitions)
	}
	scope := logcodec.Scope{ClusterUID: string(options.ClusterUID), QueueUID: queueUID, PartitionUID: partitionUID, OwnerGroupUID: part.OwnerGroupUID}
	if err := runtime.refreshAuthority(ctx); err != nil {
		t.Fatalf("安装完整 Meta authority proof 失败：%v", err)
	}
	if err := runtime.refreshGates(ctx); err != nil {
		t.Fatalf("安装 Data owner creation/read proof 失败：%v", err)
	}
	if err := runtime.reconcilePolicyRollouts(ctx); err != nil {
		t.Fatalf("安装当前队列策略 proof 失败：%v", err)
	}
	group, err := runtime.externalGroup(scope)
	if err != nil {
		t.Fatal(err)
	}
	if runtime.claimBudget == nil || openedOptions.ClaimBudget != runtime.claimBudget || openedOptions.PlacementEpoch != part.PlacementEpoch {
		t.Fatalf("Claim runner 未接收 Runtime 共享预算和实际 PlacementEpoch：budget=%p runnerBudget=%p placement=%d want=%d", runtime.claimBudget, openedOptions.ClaimBudget, openedOptions.PlacementEpoch, part.PlacementEpoch)
	}
	for {
		status := group.runner.Status()
		if status.Enabled && status.Ready && status.Leader && status.Fault == "" {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatalf("真实 Data owner 未成为 ready leader：%+v", status)
		case <-time.After(20 * time.Millisecond):
		}
	}
	assertNodeDataAuthorityReady(t, ctx, runtime, group)

	envelopes := make([]queue.MessageEnvelope, 33)
	for i := range envelopes {
		envelopes[i] = queue.MessageEnvelope{Metadata: queue.EnvelopeMetadata{MessageID: fmt.Sprintf("node-claim-%02d", i)}, Body: []byte(fmt.Sprintf("claim fixture body %02d", i))}
	}
	publishFixtureBatch := func(batchEnvelopes []queue.MessageEnvelope, wantCount int) uint64 {
		t.Helper()
		command := queue.BatchCommand{Kind: queue.CmdPublishBatch, QueueUID: queueUID, PartitionUID: partitionUID,
			Publish: &queue.PublishBatchInput{Policy: topology.Definition.Policy, Envelopes: batchEnvelopes}}
		proposal, err := runtime.ProposeBatchAuthorized(ctx, session, scope, command)
		if err != nil {
			t.Fatalf("真实 Runtime 拒绝合法 ACTIVE 队列的 PublishBatch：%v", err)
		}
		select {
		case outcome := <-proposal.Done:
			if outcome.Err != nil || len(outcome.Result.Items) != wantCount {
				t.Fatalf("PublishBatch 未真实应用：%+v", outcome)
			}
			batchIndex := outcome.Result.Items[0].AppliedPosition.Index
			if batchIndex == 0 {
				t.Fatalf("PublishBatch 未返回真实应用位置：%+v", outcome.Result.Items)
			}
			for i, result := range outcome.Result.Items {
				if result.Code != queue.CodeApplied || result.AppliedPosition.Index != batchIndex || result.AppliedPosition.Ordinal != uint32(i) {
					t.Fatalf("PublishBatch 第%d项未应用于预期ordinal：%+v", i, result)
				}
			}
			return batchIndex
		case <-ctx.Done():
			t.Fatalf("PublishBatch completion 超时：%v", ctx.Err())
		}
		return 0
	}
	firstBatchIndex := publishFixtureBatch(envelopes[:32], 32)
	secondBatchIndex := publishFixtureBatch(envelopes[32:], 1)
	if secondBatchIndex <= firstBatchIndex {
		t.Fatalf("两次真实 PublishBatch 未得到递增的提交位置：first=%d second=%d", firstBatchIndex, secondBatchIndex)
	}

	request, err := apicontract.NormalizeClaim(&apiv1.ClaimRequest{
		Target:      &apiv1.QueueTarget{ClusterUid: string(options.ClusterUID), QueueUid: string(queueUID), PartitionUid: string(partitionUID), PlacementEpoch: part.PlacementEpoch},
		MaxMessages: 32, MaxResponseBytes: apicontract.MaxClaimResponseBytes,
	})
	if err != nil {
		t.Fatal(err)
	}

	inspectKey := createClaimTestCredential(t, ctx, runtime, options, queueUID, "claim-inspect-only", meta.PermissionQueueInspect, 2, 3)
	consumeKey := createClaimTestCredential(t, ctx, runtime, options, queueUID, "claim-consume-only", meta.PermissionQueueConsume, 4, 5)
	inspectSession := waitClaimSession(t, ctx, runtime, inspectKey)
	consumeSession := waitClaimSession(t, ctx, runtime, consumeKey)
	for {
		err = runtime.reconcileLocalDataAuthority(ctx)
		dataGate := runtime.dataGate.Load()
		if err == nil && runtime.dataAuthorityInstalled.Load() && dataGate != nil && dataGate.CheckSession(inspectSession) == nil && dataGate.CheckSession(consumeSession) == nil {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatalf("新建 inspect/consume 凭据后的当前 DATA proof 未安装：err=%v data_installed=%t", err, runtime.dataAuthorityInstalled.Load())
		case <-time.After(50 * time.Millisecond):
		}
	}

	if _, err := runtime.ClaimAuthorized(ctx, auth.Session{}, scope, request); !errors.Is(err, auth.ErrUnauthenticated) {
		t.Fatalf("未认证 session 必须被 Claim 入口拒绝，实际 err=%v", err)
	}
	wrongScope := scope
	wrongScope.PartitionUID = "node-claim-other-partition"
	if _, err := runtime.ClaimAuthorized(ctx, consumeSession, wrongScope, request); !errors.Is(err, auth.ErrAuthorityUnavailable) {
		t.Fatalf("未知跨分区 scope 必须在绑定 managed group 时拒绝：%v", err)
	}
	wrongTarget, err := apicontract.NormalizeClaim(&apiv1.ClaimRequest{
		Target:      &apiv1.QueueTarget{ClusterUid: string(options.ClusterUID), QueueUid: string(queueUID), PartitionUid: "node-claim-other-partition", PlacementEpoch: part.PlacementEpoch},
		MaxMessages: 32, MaxResponseBytes: apicontract.MaxClaimResponseBytes,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := runtime.ClaimAuthorized(ctx, consumeSession, scope, wrongTarget); !errors.Is(err, auth.ErrPermissionDenied) {
		t.Fatalf("target 与真实 scope 不匹配必须拒绝：%v", err)
	}
	wrongPlacement, err := apicontract.NormalizeClaim(&apiv1.ClaimRequest{
		Target:      &apiv1.QueueTarget{ClusterUid: string(options.ClusterUID), QueueUid: string(queueUID), PartitionUid: string(partitionUID), PlacementEpoch: part.PlacementEpoch + 1},
		MaxMessages: 32, MaxResponseBytes: apicontract.MaxClaimResponseBytes,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := runtime.ClaimAuthorized(ctx, consumeSession, scope, wrongPlacement); !errors.Is(err, partition.ErrNotAdmitted) {
		t.Fatalf("错误 PlacementEpoch 必须在追加前拒绝：%v", err)
	}
	if _, err := runtime.ClaimAuthorized(ctx, inspectSession, scope, request); !errors.Is(err, auth.ErrPermissionDenied) {
		t.Fatalf("仅有 queue.inspect 的 session 不得 Claim：%v", err)
	}
	outcome, err := runtime.ClaimAuthorized(ctx, consumeSession, scope, request)
	if err != nil {
		t.Fatalf("真实 consume-only session 未能 Claim：%v", err)
	}
	if outcome.Empty || outcome.Result.Code != queue.CodeApplied || len(outcome.Deliveries) != 32 {
		t.Fatalf("真实 Claim 未交付32项已发布任务：%+v", outcome)
	}
	for i, delivery := range outcome.Deliveries {
		result := delivery.Result()
		if result.Code != queue.CodeApplied || result.AppliedPosition.Index != outcome.Result.AppliedPosition.Index || result.AppliedPosition.Ordinal != uint32(i) {
			t.Fatalf("Claim 第%d项位置或结果不符：%+v", i, result)
		}
		if got := delivery.Envelope(); string(got.Body) != fmt.Sprintf("claim fixture body %02d", i) {
			t.Fatalf("Claim 第%d项正文与 PublishBatch 不一致：%q", i, got.Body)
		}
	}

	first := outcome.Deliveries[0].Result()
	rawToken := outcome.Deliveries[0].RawToken()
	deliveryRequest, err := dataquery.NewDeliveryRequest(first.EntryID, first.Generation, rawToken)
	if err != nil {
		t.Fatal(err)
	}
	status, err := runtime.GetDeliveryStatusAuthorized(ctx, consumeSession, scope, deliveryRequest)
	if err != nil || status.Value.Delivery == nil || status.Value.Delivery.State != dataquery.DeliveryActive || status.Value.Delivery.DeliveryCount != 1 {
		t.Fatalf("真实 Claim 的 DeliveryStatus 未显示当前活跃租约：value=%+v err=%v", status.Value.Delivery, err)
	}
	hash := sha256.Sum256(rawToken)
	ack := queue.Command{Kind: queue.CmdACK, QueueUID: queueUID, PartitionUID: partitionUID, EntryID: first.EntryID, Generation: first.Generation,
		ACK: &queue.ACKInput{TokenHash: queue.TokenHash(hash)}}
	ackProposal, err := runtime.ProposeAuthorized(ctx, consumeSession, scope, ack)
	if err != nil {
		t.Fatalf("consume-only session 无法 ACK 自身 Claim：%v", err)
	}
	select {
	case ackOutcome := <-ackProposal.Done:
		if ackOutcome.Err != nil || ackOutcome.Result.Code != queue.CodeApplied {
			t.Fatalf("Claim 后 ACK 未应用：%+v", ackOutcome)
		}
	case <-ctx.Done():
		t.Fatalf("Claim 后 ACK completion 超时：%v", ctx.Err())
	}

	claimAndCloseAtHook := func(point storage.Point) {
		t.Helper()
		entered, release := block.arm(point)
		request := apicontractRequest(t, options, queueUID, partitionUID, part.PlacementEpoch, 1)
		claimDone := make(chan error, 1)
		go func() {
			_, claimErr := runtime.ClaimAuthorized(context.Background(), consumeSession, scope, request)
			claimDone <- claimErr
		}()
		select {
		case <-entered:
		case <-ctx.Done():
			t.Fatalf("Claim 未进入真实 IO hook %q：%v", point, ctx.Err())
		}
		closeDone := make(chan error, 1)
		go func() {
			closeCtx, closeCancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
			defer closeCancel()
			closeDone <- runtime.Close(closeCtx)
		}()
		select {
		case closeErr := <-closeDone:
			if !errors.Is(closeErr, context.DeadlineExceeded) {
				t.Fatalf("Close 应等待未退出的 Claim IO，而非提前完成：%v", closeErr)
			}
		case <-time.After(150 * time.Millisecond):
			t.Fatal("Close 在 IO hook 阻塞期间未按短 context 返回")
		}
		close(release)
		select {
		case <-claimDone:
		case <-time.After(5 * time.Second):
			t.Fatal("真实 IO 释放后 Claim 未完成收敛")
		}
		closeCtx, closeCancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer closeCancel()
		if err := runtime.Close(closeCtx); err != nil {
			t.Fatalf("释放真实 IO 后 Runtime.Close 未收敛：%v", err)
		}
	}
	previousBootID := runtime.BootID()
	claimAndCloseAtHook("before_claim_candidates")

	runtime, err = Open(ctx, options)
	if err != nil {
		t.Fatalf("Close 等待候选读取后，Runtime 未能从同一真实目录重开：%v", err)
	}
	for {
		if runtime.BootID() != previousBootID && runtime.registered.Load() && runtime.authInstalled.Load() {
			_, err = runtime.AuthenticateAPIKey(consumeKey)
			if err == nil {
				break
			}
		}
		select {
		case <-ctx.Done():
			t.Fatalf("重启后的新 BootID 服务实例未完成登记、authority 安装及消费凭据认证：boot=%x previous=%x registered=%t installed=%t err=%v", runtime.BootID(), previousBootID, runtime.registered.Load(), runtime.authInstalled.Load(), err)
		case <-time.After(20 * time.Millisecond):
		}
	}
	waitBatchMetaLeader(t, ctx, runtime)
	if err := runtime.refreshAuthority(ctx); err != nil {
		t.Fatalf("重启后刷新现有凭据的 authority 失败：%v", err)
	}
	if err := runtime.refreshGates(ctx); err != nil {
		t.Fatalf("重启后刷新 Data owner gates 失败：%v", err)
	}
	if err := runtime.reconcilePolicyRollouts(ctx); err != nil {
		t.Fatalf("重启后刷新队列策略 proof 失败：%v", err)
	}
	group, err = runtime.externalGroup(scope)
	if err != nil {
		t.Fatalf("重启后真实 Data owner group 未管理：%v", err)
	}
	for {
		status := group.runner.Status()
		if status.Enabled && status.Ready && status.Leader && status.Fault == "" {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatalf("重启后真实 Data owner 未恢复为 ready leader：%+v", status)
		case <-time.After(20 * time.Millisecond):
		}
	}
	assertNodeDataAuthorityReady(t, ctx, runtime, group)
	consumeSession = waitClaimSession(t, ctx, runtime, consumeKey)
	claimAndCloseAtHook("before_claim_body_read")
}

func apicontractRequest(t *testing.T, options Options, queueUID queue.QueueUID, partitionUID queue.PartitionUID, placementEpoch uint64, maxMessages uint32) apicontract.ClaimRequest {
	t.Helper()
	request, err := apicontract.NormalizeClaim(&apiv1.ClaimRequest{Target: &apiv1.QueueTarget{
		ClusterUid: string(options.ClusterUID), QueueUid: string(queueUID), PartitionUid: string(partitionUID), PlacementEpoch: placementEpoch,
	}, MaxMessages: maxMessages, MaxResponseBytes: apicontract.MaxClaimResponseBytes})
	if err != nil {
		t.Fatal(err)
	}
	return request
}

func createClaimTestCredential(t *testing.T, ctx context.Context, runtime *Runtime, options Options, queueUID queue.QueueUID, roleID meta.RoleID, permission meta.Permission, roleEpoch, credentialEpoch uint64) string {
	t.Helper()
	resource := meta.Resource{Kind: meta.ResourceQueue, ClusterUID: options.ClusterUID, QueueUID: queueUID}
	role := meta.RoleRecord{ID: roleID, Revision: 1, Grants: []meta.Grant{{Permission: permission, Resource: resource}}}
	roleProposal, err := runtime.ProposeMeta(ctx, meta.Command{Kind: meta.CmdUpsertRole, ClusterUID: options.ClusterUID, MetaGroupUID: options.MetaGroupUID,
		Admin:      &meta.AdminContext{ActionID: meta.ActionID("node-claim-role-" + string(roleID)), Principal: "root", Reason: "准备 Claim 权限测试", Source: "test"},
		UpsertRole: &meta.UpsertRoleInput{Role: role}})
	if err != nil {
		t.Fatalf("提交测试角色失败：%v", err)
	}
	if outcome := waitMetaOutcome(t, ctx, roleProposal.Done); outcome.Err != nil || outcome.Result.Code != meta.CodeApplied {
		t.Fatalf("测试角色未应用：%+v", outcome)
	}
	key, err := auth.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	defer key.Discard()
	credential := meta.CredentialRecord{ID: meta.KeyID(key.ID()), SecretHash: key.Hash(), Principal: string(roleID), Roles: []meta.RoleID{roleID}, Status: meta.CredentialActive, Revision: 1, SecurityEpoch: credentialEpoch}
	credentialProposal, err := runtime.ProposeMeta(ctx, meta.Command{Kind: meta.CmdCreateCredential, ClusterUID: options.ClusterUID, MetaGroupUID: options.MetaGroupUID,
		Admin:            &meta.AdminContext{ActionID: meta.ActionID("node-claim-credential-" + string(roleID)), Principal: "root", Reason: "准备 Claim 凭据测试", Source: "test"},
		CreateCredential: &meta.CreateCredentialInput{Credential: credential}})
	if err != nil {
		t.Fatalf("提交测试凭据失败：%v", err)
	}
	if outcome := waitMetaOutcome(t, ctx, credentialProposal.Done); outcome.Err != nil || outcome.Result.Code != meta.CodeApplied {
		t.Fatalf("测试凭据未应用：%+v", outcome)
	}
	if roleEpoch+1 != credentialEpoch {
		t.Fatalf("测试安全epoch序列错误：role=%d credential=%d", roleEpoch, credentialEpoch)
	}
	return key.Reveal()
}

func waitClaimSession(t *testing.T, ctx context.Context, runtime *Runtime, rawKey string) auth.Session {
	t.Helper()
	for {
		if err := runtime.refreshAuthority(ctx); err == nil {
			if session, authErr := runtime.AuthenticateAPIKey(rawKey); authErr == nil {
				return session
			}
		}
		select {
		case <-ctx.Done():
			t.Fatalf("测试 Claim 凭据未能生成真实 session：%v", ctx.Err())
		case <-time.After(30 * time.Millisecond):
		}
	}
}
