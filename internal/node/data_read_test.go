package node

import (
	"context"
	"crypto/sha256"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/dataquery"
	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/partition"
	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/storage"
)

type nodeDataReadFixture struct {
	runtime *Runtime
	session auth.Session
	scope   logcodec.Scope
	entryID queue.EntryID
	policy  queue.TaskPolicySnapshot
	ctx     context.Context
}

type dataReadCompletion struct{ err error }

func newNodeDataReadFixture(t *testing.T) nodeDataReadFixture {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	t.Cleanup(cancel)
	options := testNodeOptions(t)
	useEphemeralNodeListenAddress(t, &options)
	options.DataDir = shortNodeRoot(t)
	runtime, err := Open(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		closeCtx, closeCancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer closeCancel()
		if closeErr := runtime.Close(closeCtx); closeErr != nil {
			t.Errorf("关闭 Data 查询 Runtime 失败：%v", closeErr)
		}
	})
	waitBatchMetaLeader(t, ctx, runtime)

	const queueUID queue.QueueUID = "node-data-read-queue"
	const partitionUID queue.PartitionUID = "node-data-read-partition"
	const ownerUID queue.OwnerGroupUID = "node-data-read-owner"
	key, err := auth.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(key.Discard)
	clusterResource := meta.Resource{Kind: meta.ResourceCluster, ClusterUID: options.ClusterUID}
	queueResource := meta.Resource{Kind: meta.ResourceQueue, ClusterUID: options.ClusterUID, QueueUID: queueUID}
	role := meta.RoleRecord{ID: "node-data-read-root", Revision: 1, Grants: []meta.Grant{
		{Permission: meta.PermissionClusterConfigure, Resource: clusterResource},
		{Permission: meta.PermissionCredentialManage, Resource: clusterResource},
		{Permission: meta.PermissionQueueConfigure, Resource: queueResource},
		{Permission: meta.PermissionQueueConsume, Resource: queueResource},
		{Permission: meta.PermissionQueueInspect, Resource: queueResource},
		{Permission: meta.PermissionQueuePublish, Resource: queueResource},
	}}
	credential := meta.CredentialRecord{ID: meta.KeyID(key.ID()), SecretHash: key.Hash(), Principal: "node-data-read-root", Roles: []meta.RoleID{role.ID}, Status: meta.CredentialActive, Revision: 1, SecurityEpoch: 1}
	bootstrap, err := runtime.ProposeMeta(ctx, meta.Command{Kind: meta.CmdBootstrapSecurity, ClusterUID: options.ClusterUID, MetaGroupUID: options.MetaGroupUID,
		Admin:             &meta.AdminContext{ActionID: "node-data-read-bootstrap", Principal: "system:bootstrap", Reason: "准备 Data 查询授权夹具", Source: "test"},
		BootstrapSecurity: &meta.BootstrapSecurityInput{Credential: credential, Role: role}})
	if err != nil {
		t.Fatal(err)
	}
	if result := waitMetaOutcome(t, ctx, bootstrap.Done); result.Err != nil || result.Result.Code != meta.CodeApplied {
		t.Fatalf("安全初始化未提交：%+v", result)
	}
	rawKey := key.Reveal()
	if rawKey == "" {
		t.Fatal("测试 API key 未能 Reveal")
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
			t.Fatalf("真实服务 session 未就绪：%v", err)
		case <-time.After(20 * time.Millisecond):
		}
	}
	waitBatchNodeActive(t, ctx, runtime)

	policy := queue.DefaultTaskPolicy(1)
	definition := meta.QueueDefinition{UID: queueUID, Name: "node-data-read", Revision: 1, Policy: policy, RF: 1,
		DevelopmentSingleNode: true, LifecycleEpoch: 1, Mode: queue.ModeCreating, Partitions: []queue.PartitionUID{partitionUID}}
	part := meta.PartitionDefinition{UID: partitionUID, QueueUID: queueUID, OwnerGroupUID: ownerUID, PlacementEpoch: 1, State: meta.PartitionCreating,
		Replicas: []meta.ReplicaPlacement{{NodeUID: options.NodeUID, ReplicaID: 1}}}
	create, err := runtime.ProposeMetaAuthorized(ctx, session, meta.Command{Kind: meta.CmdCreateQueue, ClusterUID: options.ClusterUID, MetaGroupUID: options.MetaGroupUID,
		Admin:       &meta.AdminContext{ActionID: "node-data-read-create", Principal: "ignored-by-owner", Reason: "建立真实 ACTIVE Data 查询目标", Source: "test"},
		CreateQueue: &meta.CreateQueueInput{Definition: definition, Partitions: []meta.PartitionDefinition{part}}})
	if err != nil {
		t.Fatal(err)
	}
	if result := waitMetaOutcome(t, ctx, create.Done); result.Err != nil || result.Result.Code != meta.CodeApplied {
		t.Fatalf("队列创建未提交：%+v", result)
	}
	for {
		proof, readErr := runtime.ReadMeta(ctx, metastore.Query{Kind: metastore.QueryQueueTopology, QueueUID: queueUID})
		if readErr == nil && proof.Value.Found && proof.Value.Topology != nil && proof.Value.Topology.Definition.Mode == queue.ModeActive {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatalf("真实队列未进入 ACTIVE：%v", readErr)
		case <-time.After(25 * time.Millisecond):
		}
	}
	scope := logcodec.Scope{ClusterUID: string(options.ClusterUID), QueueUID: queueUID, PartitionUID: partitionUID, OwnerGroupUID: ownerUID}
	if err = runtime.refreshAuthority(ctx); err != nil {
		t.Fatalf("刷新真实 authority 失败：%v", err)
	}
	if err = runtime.reconcilePolicyRollouts(ctx); err != nil {
		t.Fatalf("刷新策略 rollout 失败：%v", err)
	}
	if err = runtime.refreshGates(ctx); err != nil {
		t.Fatalf("刷新 owner gate 失败：%v", err)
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
			t.Fatalf("真实 Data owner 未就绪：%+v", status)
		case <-time.After(20 * time.Millisecond):
		}
	}
	assertNodeReadCreationProofReady(t, ctx, group)
	assertNodeDataAuthorityReady(t, ctx, runtime, group)
	entryID := publishNodeDataReadFixtureTask(t, ctx, runtime, session, scope, policy)
	if entryID.Position.Index == 0 || entryID.Position.Ordinal != 0 {
		t.Fatalf("提交任务位置无效：%+v", entryID)
	}
	return nodeDataReadFixture{runtime: runtime, session: session, scope: scope, entryID: entryID, policy: policy, ctx: ctx}
}

func useEphemeralNodeListenAddress(t *testing.T, options *Options) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	options.ListenAddress = address
	if len(options.Peers) == 0 {
		t.Fatal("测试节点缺少初始Raft peer")
	}
	options.Peers[0].Endpoint = address
}

func assertNodeDataAuthorityReady(t *testing.T, ctx context.Context, runtime *Runtime, group *managedGroup) {
	t.Helper()
	var lastErr error
	for {
		if runtime.dataAuthorityInstalled.Load() && !runtime.dataGroupNeedsAuthorityRefresh(group) {
			return
		}
		lastErr = runtime.reconcileLocalDataAuthority(ctx)
		if runtime.dataAuthorityInstalled.Load() && !runtime.dataGroupNeedsAuthorityRefresh(group) {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("真实Data authority proof未就绪：lastErr=%v data_installed=%t stale_group=%t: %v", lastErr, runtime.dataAuthorityInstalled.Load(), runtime.dataGroupNeedsAuthorityRefresh(group), ctx.Err())
		case <-time.After(50 * time.Millisecond):
		}
	}
}

func assertNodeReadCreationProofReady(t *testing.T, ctx context.Context, group *managedGroup) {
	t.Helper()
	for {
		status := group.runner.Status()
		group.gate.mu.Lock()
		ready := group.gate.valid && group.gate.runID == status.RunID && group.gate.epoch == status.Epoch && time.Since(group.gate.started) >= 0 && time.Since(group.gate.started) < creationProofTTL
		group.gate.mu.Unlock()
		if ready {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("真实owner的短期 creation proof 未安装：%v", ctx.Err())
		case <-time.After(20 * time.Millisecond):
		}
	}
}

func publishNodeDataReadFixtureTask(t *testing.T, ctx context.Context, runtime *Runtime, session auth.Session, scope logcodec.Scope, policy queue.TaskPolicySnapshot) queue.EntryID {
	t.Helper()
	command := queue.BatchCommand{Kind: queue.CmdPublishBatch, QueueUID: scope.QueueUID, PartitionUID: scope.PartitionUID,
		Publish: &queue.PublishBatchInput{Policy: policy, Envelopes: []queue.MessageEnvelope{{Metadata: queue.EnvelopeMetadata{MessageID: "node-data-read-message", Headers: []queue.Header{{Key: "source", Value: "fixture"}}}, Body: []byte("committed task")}}}}
	for {
		proposal, err := runtime.ProposeBatchAuthorized(ctx, session, scope, command)
		if err != nil && proposal.Done == nil && (errors.Is(err, ErrCreationProof) || errors.Is(err, partition.ErrMetadataUnavailable)) {
			// 这两个错误只在 creation/policy proof 的owner同步接纳前检查产生；
			// 一旦出现真实 Done，无论同步err为何都绝不重新提交。
			group, groupErr := runtime.externalGroup(scope)
			if groupErr != nil {
				t.Fatalf("刷新批次证明前无法定位真实 owner：%v", groupErr)
			}
			if refreshErr := runtime.reconcilePolicyRollouts(ctx); refreshErr != nil {
				t.Fatalf("等待当前 policy proof 安装失败：%v", refreshErr)
			}
			if refreshErr := runtime.refreshGates(ctx); refreshErr != nil {
				t.Fatalf("等待当前 creation proof 安装失败：%v", refreshErr)
			}
			assertNodeReadCreationProofReady(t, ctx, group)
			select {
			case <-ctx.Done():
				t.Fatalf("等待策略或创建证明后重试超时：%v", ctx.Err())
			case <-time.After(20 * time.Millisecond):
			}
			continue
		}
		if proposal.Done == nil {
			t.Fatalf("真实合法 PublishBatch 未进入 owner completion：proposal=%+v err=%v", proposal, err)
		}
		var outcome partition.BatchOutcome
		select {
		case outcome = <-proposal.Done:
		case <-ctx.Done():
			t.Fatalf("PublishBatch completion 未返回：%v", ctx.Err())
		}
		if err != nil || outcome.Err != nil || len(outcome.Result.Items) != 1 || outcome.Result.Items[0].Code != queue.CodeApplied {
			t.Fatalf("真实任务没有提交：syncErr=%v outcome=%+v", err, outcome)
		}
		return outcome.Result.Items[0].EntryID
	}
}

func TestDataReadAuthorizedUsesRealSessionActiveOwnerAndCommittedTask(t *testing.T) {
	f := newNodeDataReadFixture(t)
	query := dataquery.Query{Kind: dataquery.KindTask, Consistency: dataquery.ConsistencyLinearizable, EntryID: f.entryID}
	proof, err := f.runtime.ReadDataAuthorized(f.ctx, f.session, f.scope, query)
	if err != nil {
		t.Fatalf("真实 inspect session、ACTIVE owner 与已提交 generation-0 task 的合法读取应成功：%v", err)
	}
	if proof.Scope != f.scope || proof.Value.Task == nil || proof.Value.Task.EntryID != f.entryID || proof.Value.Task.Generation != 0 {
		t.Fatalf("读取证明没有返回所请求的 generation-0 task：%+v", proof)
	}
	if len(proof.Value.Task.Metadata.Headers) != 1 || proof.Value.Task.Metadata.Headers[0] != (queue.Header{Key: "source", Value: "fixture"}) {
		t.Fatalf("读取证明没有返回原始metadata header：%+v", proof.Value.Task.Metadata.Headers)
	}
	proof.Value.Task.Metadata.Headers[0].Value = "mutated by caller"
	second, err := f.runtime.ReadDataAuthorized(f.ctx, f.session, f.scope, query)
	if err != nil || second.Value.Task == nil || len(second.Value.Task.Metadata.Headers) != 1 || second.Value.Task.Metadata.Headers[0] != (queue.Header{Key: "source", Value: "fixture"}) {
		t.Fatalf("节点返回值与存储结果共享可变metadata：proof=%+v err=%v", second, err)
	}
}

func TestDataReadGenericEntryRejectsDeliveryCapability(t *testing.T) {
	f := newNodeDataReadFixture(t)
	rawToken := []byte("0123456789abcdef0123456789abcdef")
	request, err := dataquery.NewDeliveryRequest(f.entryID, 0, rawToken)
	if err != nil {
		t.Fatal(err)
	}
	proof, err := f.runtime.ReadDataAuthorized(f.ctx, f.session, f.scope, request.Query())
	if err != auth.ErrPermissionDenied || proof.Scope != (logcodec.Scope{}) || proof.Value.Task != nil || proof.Value.Delivery != nil {
		t.Fatalf("generic查询入口不得接收DeliveryStatus：proof=%+v err=%v", proof, err)
	}
}

func TestNodeDataReadBudgetAccepts64AndRejects65WithoutEarlyRelease(t *testing.T) {
	runtime := &Runtime{dataReadSlots: make(chan struct{}, 64)}
	releases := make([]func(), 0, 64)
	for index := 0; index < 64; index++ {
		release, err := runtime.reserveDataRead()
		if err != nil {
			t.Fatalf("第%d个真实预算预留意外失败：%v", index+1, err)
		}
		releases = append(releases, release)
		if index == 62 && (len(runtime.dataReadSlots) != 63 || runtime.dataReadBytes.Load() != 63*maxNodeDataReadResult) {
			t.Fatalf("63个在途读取预算错误：slots=%d bytes=%d", len(runtime.dataReadSlots), runtime.dataReadBytes.Load())
		}
	}
	if got := runtime.dataReadBytes.Load(); got != maxNodeDataReadBytes {
		t.Fatalf("64个在途读取未预留64MiB：got=%d", got)
	}
	if _, err := runtime.reserveDataRead(); err != errNodeDataReadCapacity {
		t.Fatalf("第65个读取应在接纳owner前被拒绝：%v", err)
	}
	if got := len(runtime.dataReadSlots); got != 64 || runtime.dataReadBytes.Load() != maxNodeDataReadBytes {
		t.Fatalf("拒绝第65个读取时已释放既有额度：slots=%d bytes=%d", got, runtime.dataReadBytes.Load())
	}
	for _, release := range releases {
		release()
	}
	if len(runtime.dataReadSlots) != 0 || runtime.dataReadBytes.Load() != 0 {
		t.Fatalf("所有owner答复后额度未恰好释放：slots=%d bytes=%d", len(runtime.dataReadSlots), runtime.dataReadBytes.Load())
	}
}

func TestDataReadCallerCancellationDoesNotReleaseRealOwnerRead(t *testing.T) {
	entered := make(chan struct{}, 1)
	releaseIO := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseIO) }) }
	var blocked atomic.Bool
	f := newNodeDataReadFixtureWithReadHook(t, func(point storage.Point) error {
		if point == storage.Point("before_data_read_query") && blocked.CompareAndSwap(false, true) {
			entered <- struct{}{}
			<-releaseIO
		}
		return nil
	})
	queryCtx, cancel := context.WithCancel(f.ctx)
	t.Cleanup(cancel)
	result := make(chan error, 1)
	readDone := make(chan struct{})
	go func() {
		defer close(readDone)
		_, err := f.runtime.ReadDataAuthorized(queryCtx, f.session, f.scope, dataquery.Query{Kind: dataquery.KindTask, Consistency: dataquery.ConsistencyLinearizable, EntryID: f.entryID})
		result <- err
	}()
	registerDataReadIOCleanup(t, release, readDone)
	select {
	case <-entered:
	case <-f.ctx.Done():
		t.Fatalf("真实 owner 查询没有进入阻塞的DB读取Hook：%v", f.ctx.Err())
	}
	cancel()
	select {
	case err := <-result:
		t.Fatalf("ctx取消在真实IO退出前提前返回并释放读取：%v", err)
	case <-time.After(100 * time.Millisecond):
	}
	if len(f.runtime.dataReadSlots) != 1 || f.runtime.dataReadBytes.Load() != maxNodeDataReadResult {
		t.Fatalf("ctx取消提前释放节点读取预算：slots=%d bytes=%d", len(f.runtime.dataReadSlots), f.runtime.dataReadBytes.Load())
	}
	release()
	select {
	case err := <-result:
		if err == nil {
			t.Fatal("已取消查询不应发布成功读取证明")
		}
	case <-f.ctx.Done():
		t.Fatalf("释放真实IO后owner没有完成查询退出：%v", f.ctx.Err())
	}
	if len(f.runtime.dataReadSlots) != 0 || f.runtime.dataReadBytes.Load() != 0 {
		t.Fatalf("真实owner读取退出后节点预算未释放：slots=%d bytes=%d", len(f.runtime.dataReadSlots), f.runtime.dataReadBytes.Load())
	}
}

func TestDataReadTaskSharedScanBudgetCaps32CancellationAndCloseJoin(t *testing.T) {
	entered := make(chan struct{}, 64)
	releaseIO := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseIO) }) }
	f := newNodeDataReadFixtureWithReadHook(t, func(point storage.Point) error {
		if point == storage.Point("before_data_read_query") {
			entered <- struct{}{}
			<-releaseIO
		}
		return nil
	})
	results := make(chan dataReadCompletion, 32)
	cancels := make([]context.CancelFunc, 32)
	var readWG sync.WaitGroup
	startRead := func(index int) {
		readCtx, cancel := context.WithCancel(f.ctx)
		cancels[index] = cancel
		readWG.Add(1)
		go func() {
			defer readWG.Done()
			_, err := f.runtime.ReadDataAuthorized(readCtx, f.session, f.scope, dataquery.Query{Kind: dataquery.KindTask, Consistency: dataquery.ConsistencyLinearizable, EntryID: f.entryID})
			results <- dataReadCompletion{err: err}
		}()
	}
	allReadsDone := make(chan struct{})
	t.Cleanup(func() {
		release()
		for _, cancel := range cancels {
			if cancel != nil {
				cancel()
			}
		}
		waitForDataReadCleanup(t, allReadsDone)
	})
	startRead(0)
	go func() { readWG.Wait(); close(allReadsDone) }()
	select {
	case <-entered:
	case <-f.ctx.Done():
		t.Fatalf("首个真实读取没有进入阻塞的owner DB hook：%v", f.ctx.Err())
	}
	for index := 1; index < 32; index++ {
		startRead(index)
	}
	waitForNodeReadSlotsWithFailures(t, f, 32, results)
	// 首个hook已在前面的首读同步中消费，其余31个hook在此确认。
	waitForDataReadHooks(t, f, entered, 31)
	_, overflowErr := f.runtime.ReadDataAuthorized(f.ctx, f.session, f.scope, dataquery.Query{Kind: dataquery.KindTask, Consistency: dataquery.ConsistencyLinearizable, EntryID: f.entryID})
	if !errors.Is(overflowErr, partition.ErrNotAdmitted) {
		t.Fatalf("超出共享64MiB单记录扫描预算的额外Task读取应拒绝：%v", overflowErr)
	}
	cancels[0]()
	select {
	case result := <-results:
		t.Fatalf("调用方取消在真实owner IO退出前提前退还容量：%v", result.err)
	case <-time.After(100 * time.Millisecond):
	}
	if len(f.runtime.dataReadSlots) != 32 || f.runtime.dataReadBytes.Load() != 32*maxNodeDataReadResult {
		t.Fatalf("取消后的32个真实在途Task仍应占住两层预算：slots=%d bytes=%d", len(f.runtime.dataReadSlots), f.runtime.dataReadBytes.Load())
	}
	closeCtx, closeCancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	closeErr := f.runtime.Close(closeCtx)
	closeCancel()
	if !errors.Is(closeErr, context.DeadlineExceeded) {
		t.Fatalf("Close在32个Task真实IO仍阻塞时应报告截止：%v", closeErr)
	}
	if len(f.runtime.dataReadSlots) != 32 || f.runtime.dataReadBytes.Load() != 32*maxNodeDataReadResult {
		t.Fatalf("Close截止后仍在执行的owner IO已提前退还预算：slots=%d bytes=%d", len(f.runtime.dataReadSlots), f.runtime.dataReadBytes.Load())
	}
	release()
	for index := 0; index < 32; index++ {
		select {
		case <-results:
		case <-time.After(10 * time.Second):
			t.Fatalf("释放owner DB hook后第%d个真实Task读取没有join", index+1)
		}
	}
	for _, cancel := range cancels {
		if cancel != nil {
			cancel()
		}
	}
	if len(f.runtime.dataReadSlots) != 0 || f.runtime.dataReadBytes.Load() != 0 {
		t.Fatalf("64个owner答复全部join后预算未归零：slots=%d bytes=%d", len(f.runtime.dataReadSlots), f.runtime.dataReadBytes.Load())
	}
	finalCtx, finalCancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer finalCancel()
	if err := f.runtime.Close(finalCtx); err != nil {
		t.Fatalf("释放IO后Close没有完成真实join：%v", err)
	}
}

func waitForDataReadHooks(t *testing.T, fixture nodeDataReadFixture, entered <-chan struct{}, target int) {
	t.Helper()
	for index := 0; index < target; index++ {
		select {
		case <-entered:
		case <-fixture.ctx.Done():
			t.Fatalf("真实owner IO hook未达到%d：%v", target, fixture.ctx.Err())
		case <-time.After(15 * time.Second):
			t.Fatalf("真实owner IO hook未达到%d", target)
		}
	}
}

func waitForNodeReadSlots(t *testing.T, fixture nodeDataReadFixture, target int) {
	t.Helper()
	deadline := time.NewTimer(15 * time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for len(fixture.runtime.dataReadSlots) != target {
		select {
		case <-fixture.ctx.Done():
			t.Fatalf("读取预算没有达到%d：%v", target, fixture.ctx.Err())
		case <-deadline.C:
			t.Fatalf("真实node入口读取预算未达到%d，当前=%d", target, len(fixture.runtime.dataReadSlots))
		case <-ticker.C:
		}
	}
}

func waitForNodeReadSlotsWithFailures(t *testing.T, fixture nodeDataReadFixture, target int, results <-chan dataReadCompletion) {
	t.Helper()
	deadline := time.NewTimer(15 * time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for len(fixture.runtime.dataReadSlots) != target {
		select {
		case <-fixture.ctx.Done():
			t.Fatalf("读取预算没有达到%d：%v", target, fixture.ctx.Err())
		case <-deadline.C:
			var failures []error
			for {
				select {
				case result := <-results:
					failures = append(failures, result.err)
				default:
					t.Fatalf("真实node入口读取预算未达到%d，当前=%d，已完成并返回的读取错误=%v", target, len(fixture.runtime.dataReadSlots), failures)
					return
				}
			}
		case <-ticker.C:
		}
	}
}

func TestDataReadCloseDeadlineDoesNotTreatBlockedNativeReadAsJoined(t *testing.T) {
	entered := make(chan struct{}, 1)
	releaseIO := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseIO) }) }
	var blocked atomic.Bool
	f := newNodeDataReadFixtureWithReadHook(t, func(point storage.Point) error {
		if point == storage.Point("before_data_read_query") && blocked.CompareAndSwap(false, true) {
			entered <- struct{}{}
			<-releaseIO
		}
		return nil
	})
	result := make(chan error, 1)
	readDone := make(chan struct{})
	go func() {
		defer close(readDone)
		_, err := f.runtime.ReadDataAuthorized(f.ctx, f.session, f.scope, dataquery.Query{Kind: dataquery.KindTask, Consistency: dataquery.ConsistencyLinearizable, EntryID: f.entryID})
		result <- err
	}()
	var closeDone chan struct{}
	t.Cleanup(func() {
		release()
		waitForDataReadCleanup(t, readDone)
		if closeDone != nil {
			waitForDataReadCleanup(t, closeDone)
		}
	})
	select {
	case <-entered:
	case <-f.ctx.Done():
		t.Fatalf("真实 owner 查询没有进入阻塞的DB读取Hook：%v", f.ctx.Err())
	}
	closeCtx, closeCancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer closeCancel()
	closeResult := make(chan error, 1)
	closeDone = make(chan struct{})
	go func() { defer close(closeDone); closeResult <- f.runtime.Close(closeCtx) }()
	select {
	case err := <-closeResult:
		if err == nil || !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Close在真实owner读取仍阻塞时应报告自身截止：%v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Close没有遵守自己的短截止时间")
	}
	select {
	case err := <-result:
		t.Fatalf("Close超时期间把仍在执行的真实IO误判为已join：%v", err)
	case <-time.After(50 * time.Millisecond):
	}
	if len(f.runtime.dataReadSlots) != 1 || f.runtime.dataReadBytes.Load() != maxNodeDataReadResult {
		t.Fatalf("Close超时提前释放读取预算：slots=%d bytes=%d", len(f.runtime.dataReadSlots), f.runtime.dataReadBytes.Load())
	}
	release()
	closeCancel()
	select {
	case err := <-result:
		if err == nil {
			t.Fatal("Close中断后的读取不能发布成功证明")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("释放真实IO后owner查询没有退出")
	}
	finalCtx, finalCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer finalCancel()
	if err := f.runtime.Close(finalCtx); err != nil {
		t.Fatalf("真实读取退出后Close未能完成join：%v", err)
	}
	if len(f.runtime.dataReadSlots) != 0 || f.runtime.dataReadBytes.Load() != 0 {
		t.Fatalf("读取真实退出后预算未释放：slots=%d bytes=%d", len(f.runtime.dataReadSlots), f.runtime.dataReadBytes.Load())
	}
}

func registerDataReadIOCleanup(t *testing.T, release func(), waits ...<-chan struct{}) {
	t.Helper()
	t.Cleanup(func() {
		release()
		for _, wait := range waits {
			waitForDataReadCleanup(t, wait)
		}
	})
}

func waitForDataReadCleanup(t *testing.T, done <-chan struct{}) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(15 * time.Second):
		t.Error("清理时真实Data读取或Close仍未join")
	}
}

func newNodeDataReadFixtureWithReadHook(t *testing.T, hook storage.Hook) nodeDataReadFixture {
	t.Helper()
	previous := openPartition
	var hookArmed atomic.Bool
	t.Cleanup(func() { openPartition = previous })
	openPartition = func(options partition.Options) (*partition.Runner, error) {
		oldHook := options.Hook
		options.Hook = func(point storage.Point) error {
			if hookArmed.Load() {
				if err := hook(point); err != nil {
					return err
				}
			}
			if oldHook != nil {
				return oldHook(point)
			}
			return nil
		}
		return previous(options)
	}
	fixture := newNodeDataReadFixture(t)
	hookArmed.Store(true)
	openPartition = previous
	return fixture
}

func claimFixtureTask(t *testing.T, f nodeDataReadFixture, token []byte) {
	t.Helper()
	hash := sha256.Sum256(token)
	proposal, err := f.runtime.ProposeAuthorized(f.ctx, f.session, f.scope, queue.Command{Kind: queue.CmdClaim, QueueUID: f.scope.QueueUID,
		PartitionUID: f.scope.PartitionUID, EntryID: f.entryID, Claim: &queue.ClaimInput{ExpectedReadySequence: f.entryID.Position,
			TokenHash: queue.TokenHash(hash), LeaseDuration: f.policy.LeaseDuration}})
	if err != nil {
		t.Fatalf("真实 consume session 未能提交 Claim：%v", err)
	}
	select {
	case outcome, ok := <-proposal.Done:
		if !ok || outcome.Err != nil || outcome.Result.Code != queue.CodeApplied {
			t.Fatalf("Claim 未应用：ok=%t outcome=%+v", ok, outcome)
		}
	case <-f.ctx.Done():
		t.Fatalf("Claim 未完成：%v", f.ctx.Err())
	}
}
