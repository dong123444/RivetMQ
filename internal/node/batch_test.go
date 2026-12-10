package node

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/partition"
	"github.com/dong123444/RivetMQ/internal/queue"
)

func TestBatchRuntimeAuthorizedPublishUsesAuthenticatedRuntimeAndCurrentPolicy(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	options := testNodeOptions(t)
	useEphemeralNodeListenAddress(t, &options)
	options.DataDir = shortNodeRoot(t)
	t.Logf("batch-runtime-data-root=%s", options.DataDir)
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

	const queueUID queue.QueueUID = "node-batch-authorized-queue"
	key, err := auth.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	defer key.Discard()
	clusterResource := meta.Resource{Kind: meta.ResourceCluster, ClusterUID: options.ClusterUID}
	queueResource := meta.Resource{Kind: meta.ResourceQueue, ClusterUID: options.ClusterUID, QueueUID: queueUID}
	role := meta.RoleRecord{ID: "batch-root", Revision: 1, Grants: []meta.Grant{
		{Permission: meta.PermissionClusterConfigure, Resource: clusterResource},
		{Permission: meta.PermissionCredentialManage, Resource: clusterResource},
		{Permission: meta.PermissionQueueConfigure, Resource: queueResource},
		{Permission: meta.PermissionQueueConsume, Resource: queueResource},
		{Permission: meta.PermissionQueueInspect, Resource: queueResource},
		{Permission: meta.PermissionQueuePublish, Resource: queueResource},
	}}
	credential := meta.CredentialRecord{ID: meta.KeyID(key.ID()), SecretHash: key.Hash(), Principal: "batch-root", Roles: []meta.RoleID{"batch-root"}, Status: meta.CredentialActive, Revision: 1, SecurityEpoch: 1}
	bootstrap, err := runtime.ProposeMeta(ctx, meta.Command{Kind: meta.CmdBootstrapSecurity, ClusterUID: options.ClusterUID, MetaGroupUID: options.MetaGroupUID,
		Admin:             &meta.AdminContext{ActionID: "node-batch-bootstrap", Principal: "system:bootstrap", Reason: "准备批次授权测试", Source: "test"},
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

	const partitionUID queue.PartitionUID = "node-batch-authorized-partition"
	definition := meta.QueueDefinition{UID: queueUID, Name: "node-batch-authorized", Revision: 1, Policy: queue.DefaultTaskPolicy(1), RF: 1,
		DevelopmentSingleNode: true, LifecycleEpoch: 1, Mode: queue.ModeCreating, Partitions: []queue.PartitionUID{partitionUID}}
	part := meta.PartitionDefinition{UID: partitionUID, QueueUID: queueUID, OwnerGroupUID: "node-batch-authorized-owner", PlacementEpoch: 1, State: meta.PartitionCreating,
		Replicas: []meta.ReplicaPlacement{{NodeUID: options.NodeUID, ReplicaID: 1}}}
	create, err := runtime.ProposeMetaAuthorized(ctx, session, meta.Command{Kind: meta.CmdCreateQueue, ClusterUID: options.ClusterUID, MetaGroupUID: options.MetaGroupUID,
		Admin:       &meta.AdminContext{ActionID: "node-batch-create-queue", Principal: "ignored-by-owner", Reason: "准备批次授权队列", Source: "test"},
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
	if len(topology.Partitions) != 1 || topology.Partitions[0].UID != partitionUID {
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

	currentPolicy := topology.Definition.Policy
	callerPolicy := queue.DefaultTaskPolicy(currentPolicy.PolicyVersion + 99)
	if callerPolicy == currentPolicy {
		t.Fatal("测试提供的 caller policy 必须与当前 Meta 策略不同")
	}
	command := queue.BatchCommand{
		Kind: queue.CmdPublishBatch, QueueUID: queueUID, PartitionUID: partitionUID,
		Publish: &queue.PublishBatchInput{Policy: callerPolicy, Envelopes: []queue.MessageEnvelope{
			{Metadata: queue.EnvelopeMetadata{MessageID: "node-batch-one"}, Body: []byte("batch body one")},
			{Metadata: queue.EnvelopeMetadata{MessageID: "node-batch-two"}, Body: []byte("batch body two")},
		}},
	}
	if proposal, invalidErr := runtime.ProposeBatchAuthorized(ctx, auth.Session{}, scope, command); !errors.Is(invalidErr, auth.ErrUnauthenticated) || proposal.Done != nil {
		t.Fatalf("无效 session 必须在 owner completion 建立前拒绝：proposal=%+v err=%v", proposal, invalidErr)
	}
	proposal, err := runtime.ProposeBatchAuthorized(ctx, session, scope, command)
	if err != nil {
		t.Fatalf("真实 Runtime 拒绝合法且已认证的双项 PublishBatch（本断言应在当前未实现壳处失败）：%v", err)
	}
	var outcome partition.BatchOutcome
	select {
	case outcome = <-proposal.Done:
	case <-ctx.Done():
		t.Fatalf("真实双项 PublishBatch completion 超时：%v", ctx.Err())
	}
	if outcome.Err != nil || len(outcome.Result.Items) != 2 {
		t.Fatalf("双项 PublishBatch 未整体成功：%+v", outcome)
	}
	first, second := outcome.Result.Items[0], outcome.Result.Items[1]
	if first.Code != queue.CodeApplied || second.Code != queue.CodeApplied || first.EntryID.Position.Index == 0 || first.EntryID.Position.Index != second.EntryID.Position.Index || first.EntryID.Position.Ordinal != 0 || second.EntryID.Position.Ordinal != 1 {
		t.Fatalf("双项 PublishBatch 未使用同一 Raft index 的稠密 ordinal：%+v", outcome.Result.Items)
	}
	for _, id := range []queue.EntryID{first.EntryID, second.EntryID} {
		var task queue.TaskRecord
		var found bool
		if err := group.runner.Read(ctx, func(view queue.ReadView) error {
			task, found = view.Task(id)
			return nil
		}); err != nil {
			t.Fatalf("读取真实 owner 中的批次 task 失败：%v", err)
		}
		if !found || task.Policy != currentPolicy {
			t.Fatalf("批次 task 未覆盖 caller policy 为当前 Meta 候选：found=%t got=%+v want=%+v", found, task.Policy, currentPolicy)
		}
	}
}

func TestBatchForwardProposalReportsClosedOwnerAsUnknownAndJoinsOnce(t *testing.T) {
	ownerDone := make(chan partition.BatchOutcome)
	close(ownerDone)
	joined := make(chan struct{})
	forwarded := forwardBatchProposal(func() { close(joined) }, partition.BatchProposal{Done: ownerDone})
	select {
	case outcome, ok := <-forwarded.Done:
		if !ok || !errors.Is(outcome.Err, partition.ErrUnknown) {
			t.Fatalf("owner 缺少 outcome 时必须转发 UNKNOWN：outcome=%+v open=%t", outcome, ok)
		}
	case <-time.After(time.Second):
		t.Fatal("关闭的 owner Done 未被转发")
	}
	select {
	case _, ok := <-forwarded.Done:
		if ok {
			t.Fatal("转发 outcome 后应关闭 completion channel")
		}
	case <-time.After(time.Second):
		t.Fatal("转发 outcome 后未关闭 completion channel")
	}
	select {
	case <-joined:
	case <-time.After(time.Second):
		t.Fatal("forwarder 未释放 Runtime 外部操作登记")
	}
}

func TestBatchForwardProposalClonesOutcomeBeforeJoining(t *testing.T) {
	ownerDone := make(chan partition.BatchOutcome, 1)
	ownerOutcome := partition.BatchOutcome{Result: queue.BatchResult{Items: []queue.Result{{Code: queue.CodeApplied}}}}
	ownerDone <- ownerOutcome
	joined := make(chan struct{})
	forwarded := forwardBatchProposal(func() { close(joined) }, partition.BatchProposal{Done: ownerDone})
	var received partition.BatchOutcome
	select {
	case received = <-forwarded.Done:
	case <-time.After(time.Second):
		t.Fatal("owner outcome 未被转发")
	}
	ownerOutcome.Result.Items[0].Code = queue.CodeConflict
	select {
	case <-joined:
	case <-time.After(time.Second):
		t.Fatal("forwarder 未在真实 Done 后释放外部登记")
	}
	if len(received.Result.Items) != 1 || received.Result.Items[0].Code != queue.CodeApplied {
		t.Fatalf("转发 outcome 与 owner 结果发生 slice 别名：%+v", received)
	}
}

func TestBatchRetryRequiresExactNotAdmittedReadinessError(t *testing.T) {
	cases := []struct {
		name              string
		message           string
		admissionRejected bool
		wantRetry         bool
	}{
		{name: "未接纳的metadata尚未就绪可重试", message: partition.ErrMetadataUnavailable.Error(), admissionRejected: true, wantRetry: true},
		{name: "未接纳的authority尚未就绪可重试", message: auth.ErrAuthorityUnavailable.Error(), admissionRejected: true, wantRetry: true},
		{name: "未接纳的Runtime尚未就绪可重试", message: ErrExternalNotReady.Error(), admissionRejected: true, wantRetry: true},
		{name: "未接纳的CreationProof尚未就绪可重试", message: ErrCreationProof.Error(), admissionRejected: true, wantRetry: true},
		{name: "无拒绝标记的metadata错误不可重试", message: partition.ErrMetadataUnavailable.Error(), wantRetry: false},
		{name: "无拒绝标记的CreationProof不可重试", message: ErrCreationProof.Error(), wantRetry: false},
		{name: "已有Done的CreationProof不可重试", message: ErrCreationProof.Error(), admissionRejected: false, wantRetry: false},
		{name: "已接纳UNKNOWN不得重提", message: partition.ErrUnknown.Error(), wantRetry: false},
		{name: "UNKNOWN即使带拒绝标记也不可重提", message: partition.ErrUnknown.Error(), admissionRejected: true, wantRetry: false},
		{name: "context取消不可重试", message: context.Canceled.Error(), admissionRejected: true, wantRetry: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := batchRetryableNotAdmitted(tc.message, tc.admissionRejected); got != tc.wantRetry {
				t.Fatalf("batchRetryableNotAdmitted(%q, %t)=%t，want %t", tc.message, tc.admissionRejected, got, tc.wantRetry)
			}
		})
	}
}

func waitBatchMetaLeader(t *testing.T, ctx context.Context, runtime *Runtime) {
	t.Helper()
	for {
		status := runtime.MetaStatus()
		if status.Ready && status.Leader && status.Fault == nil {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("Meta 未就绪为 leader：%+v", status)
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func waitBatchNodeActive(t *testing.T, ctx context.Context, runtime *Runtime) {
	t.Helper()
	for {
		proof, err := runtime.ReadMeta(ctx, metastore.Query{Kind: metastore.QueryNode, NodeUID: runtime.options.NodeUID})
		if err == nil && proof.Value.Found && proof.Value.Node != nil && proof.Value.Node.State == meta.NodeActive {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("本机 Node 未进入 ACTIVE：err=%v", err)
		case <-time.After(25 * time.Millisecond):
		}
	}
}
