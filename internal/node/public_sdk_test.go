package node

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net/url"
	"runtime"
	"sync"
	"testing"
	"time"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	sdkclient "github.com/dong123444/RivetMQ/client"
	"github.com/dong123444/RivetMQ/internal/apicontract"
	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/partition"
	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/raftplane"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func TestPublicRuntimeSDKPublishesRoutesConsumesAndQueriesRealTasks(t *testing.T) {
	f := newPublicRuntimeFixtureWithTimeout(t, 120*time.Second)
	target := createPublicTestQueuePartitions(t, f, 2)
	endpoints := f.runtime.PublicEndpoints()
	clientURL, err := url.Parse(endpoints.Client)
	if err != nil || clientURL.Scheme != "https" {
		t.Fatalf("SDK Client endpoint 无效: %q err=%v", endpoints.Client, err)
	}
	adminURL, err := url.Parse(endpoints.Admin)
	if err != nil || adminURL.Scheme != "https" {
		t.Fatalf("SDK Admin endpoint 无效: %q err=%v", endpoints.Admin, err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(f.options.CA) {
		t.Fatal("SDK 测试 CA 无法加载")
	}
	client, err := sdkclient.New(sdkclient.Config{
		Seeds:      []sdkclient.Endpoint{{Client: clientURL.String(), Admin: adminURL.String()}},
		ClusterUID: string(f.options.ClusterUID), APIKey: f.apiKey,
		TLS:         &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS13},
		MaxInflight: 8, ClaimSlots: 2, ExecutionSlots: 4,
		RPCTimeout: 2 * time.Second, DiscoveryTimeout: 8 * time.Second, ResolveTimeout: 8 * time.Second,
	})
	if err != nil {
		t.Fatalf("创建真实 SDK 失败: %v", err)
	}
	t.Cleanup(func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
		defer cancel()
		if err := client.Close(closeCtx); err != nil {
			t.Errorf("SDK 有界关闭失败: %v", err)
		}
	})
	ctx, cancel := context.WithTimeout(f.ctx, 100*time.Second)
	defer cancel()

	queueRef := sdkclient.QueueRef{UID: target.GetQueueUid()}
	description, err := client.Admin().DescribeQueue(ctx, queueRef)
	if err != nil {
		t.Fatalf("真实 SDK DescribeQueue 失败: %v", err)
	}
	if len(description.Partitions) != 2 {
		t.Fatalf("SDK 未发现两个权威分区: %+v", description.Partitions)
	}
	partitionByIndex := make(map[uint32]sdkclient.PartitionRoute, len(description.Partitions))
	for _, route := range description.Partitions {
		if route.Index > 1 || route.PartitionUID == "" || !route.Ready || route.LeaderEndpoint == "" {
			t.Fatalf("SDK 分区发现缺少有效实际路由: %+v", route)
		}
		partitionByIndex[route.Index] = route
	}
	if len(partitionByIndex) != 2 {
		t.Fatalf("SDK 分区索引不完整: %+v", partitionByIndex)
	}

	const count = 34
	messages := make([]sdkclient.Message, count)
	partitionZeroKey := findPublicSDKRoutingKey(t, 0, 2)
	for i := 0; i < 33; i++ {
		id := fmt.Sprintf("sdk-rf1-p0-%03d", i)
		messages[i] = sdkclient.Message{ID: id, RoutingKey: partitionZeroKey, ContentType: "text/plain", Body: []byte("body-" + id), ProducedAt: time.Now().UTC().Format(time.RFC3339Nano)}
	}
	partitionOneKey := findPublicSDKRoutingKey(t, 1, 2)
	lastID := "sdk-rf1-p1-last"
	messages[33] = sdkclient.Message{ID: lastID, RoutingKey: partitionOneKey, ContentType: "text/plain", Body: []byte("body-" + lastID), ProducedAt: time.Now().UTC().Format(time.RFC3339Nano)}

	items, err := client.Producer().PublishBatch(ctx, queueRef, messages)
	if err != nil {
		t.Fatalf("真实 SDK 34 条 PublishBatch 失败: %v", err)
	}
	if len(items) != count {
		t.Fatalf("PublishBatch 结果数=%d，期望 %d", len(items), count)
	}
	entries := make([]sdkclient.EntryID, count)
	for i, item := range items {
		if item.InputIndex != i || item.Err != nil || item.Result.Outcome != sdkclient.OutcomeKnownApplied || item.Result.Entry.PartitionUID == "" || item.Result.Position.Index == 0 || item.Result.Entry.Position != item.Result.Position {
			t.Fatalf("输入 ordinal %d 未映射到唯一 APPLIED entry: %+v", i, item)
		}
		wantIndex := uint32(0)
		if i == 33 {
			wantIndex = 1
		}
		route, ok := partitionByIndex[wantIndex]
		if !ok || item.Result.Entry.PartitionUID != route.PartitionUID {
			t.Fatalf("输入 ordinal %d 被路由到错误分区: got=%+v want index=%d route=%+v", i, item.Result.Entry, wantIndex, route)
		}
		entries[i] = item.Result.Entry
	}
	firstIndex := entries[0].Position.Index
	firstOrdinal := entries[0].Position.Ordinal
	for i := 1; i < 32; i++ {
		if entries[i].Position.Index != firstIndex || entries[i].Position.Ordinal != firstOrdinal+uint32(i) {
			t.Fatalf("首个32条分区批次未保留连续日志 ordinal: first=%+v item[%d]=%+v", entries[0], i, entries[i])
		}
	}
	if entries[32].Position.Index <= firstIndex || entries[32].Position.Ordinal != firstOrdinal {
		t.Fatalf("第33条同分区消息未进入后续位置: first=%+v item[32]=%+v", entries[0], entries[32])
	}

	// SDK Consumer 对固定消息执行一次永久 NACK，其余消息由成功 handler 自动 ACK。
	permanentID := messages[7].ID
	type handlerObservation struct {
		calls                 int
		startedAt             time.Time
		returnedAt            time.Time
		leaseRevisionAtStart  uint64
		leaseRevisionAtReturn uint64
	}
	var handledMu sync.Mutex
	handled := make(map[string]int, count)
	handlerObservations := make(map[string]handlerObservation, count)
	consumer := client.Consumer()
	runCtx, cancelRun := context.WithTimeout(ctx, 80*time.Second)
	runDone := make(chan error, 1)
	go func() {
		runDone <- consumer.Run(runCtx, queueRef, func(_ context.Context, delivery *sdkclient.Delivery) error {
			messageID := delivery.Message().ID
			startedAt := time.Now()
			leaseRevisionAtStart := delivery.LeaseRevision()
			handledMu.Lock()
			handled[messageID]++
			duplicate := handled[messageID] > 1
			observation := handlerObservations[messageID]
			observation.calls++
			observation.startedAt = startedAt
			observation.leaseRevisionAtStart = leaseRevisionAtStart
			handlerObservations[messageID] = observation
			handledMu.Unlock()
			defer func() {
				handledMu.Lock()
				observation := handlerObservations[messageID]
				observation.returnedAt = time.Now()
				observation.leaseRevisionAtReturn = delivery.LeaseRevision()
				handlerObservations[messageID] = observation
				handledMu.Unlock()
			}()
			if duplicate {
				return errors.New("实际消费handler收到重复消息")
			}
			if messageID == permanentID {
				return sdkclient.Permanent(errors.New("固定集成测试永久拒绝"))
			}
			return nil
		})
	}()
	defer cancelRun()

	var queueStatus sdkclient.QueueStatus
	// 两个 Claim worker 会随机轮询两个分区；访问已空分区时，Claim 最长 long-poll 1s。
	// 33 条消息集中在一个分区，故该真实 TLS SDK 测试使用有界但充足的消费窗口。
	statusDeadline := time.Now().Add(70 * time.Second)
	for time.Now().Before(statusDeadline) {
		queueStatus, err = client.Admin().GetQueueStatus(ctx, queueRef, sdkclient.ConsistencyLinearizable)
		if err == nil && !queueStatus.Partial && len(queueStatus.Partitions) == 2 {
			var completed, dlq uint64
			known := true
			for _, partition := range queueStatus.Partitions {
				known = known && partition.CompletedCountKnown && partition.DLQCountKnown
				completed += partition.CompletedCount
				dlq += partition.DLQCount
			}
			if known && completed == count-1 && dlq == 1 {
				break
			}
		}
		select {
		case runErr := <-runDone:
			if !errors.Is(runErr, context.DeadlineExceeded) && !errors.Is(runErr, context.Canceled) {
				t.Fatalf("SDK Consumer 提前停止: %v", runErr)
			}
			t.Fatalf("SDK Consumer 在全部任务进入终态前停止: status=%+v err=%v queryErr=%v", queueStatus, runErr, err)
		case <-time.After(50 * time.Millisecond):
		}
	}
	if time.Now().After(statusDeadline) {
		diagCtx, diagCancel := context.WithTimeout(ctx, 5*time.Second)
		defer diagCancel()
		unresolved := 0
		for i, entry := range entries {
			if diagCtx.Err() != nil || unresolved >= 2 {
				break
			}
			wantIndex := uint32(0)
			if i == 33 {
				wantIndex = 1
			}
			route := partitionByIndex[wantIndex]
			taskTarget := sdkclient.QueueTarget{ClusterUID: description.ClusterUID, QueueUID: description.QueueUID, PartitionUID: route.PartitionUID, PlacementEpoch: route.PlacementEpoch}
			queryCtx, queryCancel := context.WithTimeout(diagCtx, time.Second)
			task, taskErr := client.Admin().GetTask(queryCtx, taskTarget, sdkclient.ConsistencyLinearizable, entry)
			queryCancel()
			if taskErr != nil || task.Task == nil {
				if taskErr != nil {
					t.Logf("超时诊断 GetTask input=%d entry=%+v err=%v", i, entry, taskErr)
				}
				continue
			}
			state := task.Task.State
			if state != apiv1.TaskState_TASK_STATE_COMPLETED && state != apiv1.TaskState_TASK_STATE_DLQ && state != apiv1.TaskState_TASK_STATE_DISCARDED {
				unresolved++
				t.Logf("超时诊断非终态 input=%d message_id=%q entry=%+v state=%s generation=%d delivery_count=%d lease_revision=%d", i, messages[i].ID, entry, state, task.Task.Generation, task.Task.DeliveryCount, task.Task.LeaseRevision)
			}
		}
		handledMu.Lock()
		for i, message := range messages {
			observation := handlerObservations[message.ID]
			t.Logf("超时诊断 handler input=%d message_id=%q calls=%d started=%s returned=%s lease_revision_start=%d lease_revision_return=%d", i, message.ID, observation.calls, observation.startedAt.Format(time.RFC3339Nano), observation.returnedAt.Format(time.RFC3339Nano), observation.leaseRevisionAtStart, observation.leaseRevisionAtReturn)
		}
		handledMu.Unlock()
		t.Fatalf("SDK Consumer 未在期限内 ACK/NACK 全部任务: status=%+v err=%v", queueStatus, err)
	}
	cancelRun()
	select {
	case runErr := <-runDone:
		if !errors.Is(runErr, context.Canceled) {
			t.Fatalf("SDK Consumer 在主动取消后返回错误: %v", runErr)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("SDK Consumer 未在取消后有界退出")
	}

	handledMu.Lock()
	if len(handled) != count {
		handledMu.Unlock()
		t.Fatalf("实际 handler 收到 %d 个不同消息，期望 %d", len(handled), count)
	}
	for i, message := range messages {
		if handled[message.ID] != 1 {
			handledMu.Unlock()
			t.Fatalf("实际 handler 对输入 %d 调用 %d 次，期望恰好一次", i, handled[message.ID])
		}
	}
	handledMu.Unlock()

	for i, message := range messages {
		wantIndex := uint32(0)
		wantState := apiv1.TaskState_TASK_STATE_COMPLETED
		if i == 33 {
			wantIndex = 1
		}
		if message.ID == permanentID {
			wantState = apiv1.TaskState_TASK_STATE_DLQ
		}
		route := partitionByIndex[wantIndex]
		taskTarget := sdkclient.QueueTarget{ClusterUID: description.ClusterUID, QueueUID: description.QueueUID, PartitionUID: route.PartitionUID, PlacementEpoch: route.PlacementEpoch}
		lookup, lookupErr := client.Admin().LookupMessageIDs(ctx, taskTarget, sdkclient.ConsistencyLinearizable, message.ID, sdkclient.PageRequest{Limit: 2})
		if lookupErr != nil || lookup.Outcome != apiv1.QueryOutcome_QUERY_OUTCOME_OK || len(lookup.Items) != 1 || lookup.Items[0].Metadata.MessageID != message.ID || lookup.Items[0].Entry != entries[i] || lookup.Page.HasMore {
			diagnosePublicSDKReadFailure(t, f, ctx, adminURL.Host, roots, taskTarget, entries[i], message.ID, "lookup", lookupErr)
			t.Fatalf("LookupMessageIDs 未证明输入 %d 唯一落盘: page=%+v err=%v", i, lookup, lookupErr)
		}
		if i == 0 || i == 31 || i == 32 || i == 33 || message.ID == permanentID {
			task, taskErr := client.Admin().GetTask(ctx, taskTarget, sdkclient.ConsistencyLinearizable, entries[i])
			if taskErr != nil || task.Outcome != apiv1.QueryOutcome_QUERY_OUTCOME_OK || task.Task == nil || task.Task.State != wantState || task.Task.Entry != entries[i] || task.Task.Metadata.MessageID != message.ID {
				diagnosePublicSDKReadFailure(t, f, ctx, adminURL.Host, roots, taskTarget, entries[i], message.ID, "get-task", taskErr)
				t.Fatalf("GetTask 未证明输入 %d 的提交/消费状态: task=%+v err=%v", i, task, taskErr)
			}
		}
	}
}

func TestPublicRuntimeRestartRefreshesAuthorityForRecoveredQueue(t *testing.T) {
	f := newPublicRuntimeFixtureWithTimeout(t, 45*time.Second)
	target := createPublicTestQueue(t, f)
	queueUID := queue.QueueUID(target.GetQueueUid())
	topologyProof, err := f.runtime.ReadMeta(f.ctx, metastore.Query{Kind: metastore.QueryQueueTopology, QueueUID: queueUID})
	if err != nil || topologyProof.Value.Topology == nil || len(topologyProof.Value.Topology.Partitions) != 1 {
		t.Fatalf("重启前读取已创建队列拓扑失败: proof=%+v err=%v", topologyProof, err)
	}
	part := topologyProof.Value.Topology.Partitions[0]
	scope := logcodec.Scope{ClusterUID: string(f.options.ClusterUID), QueueUID: queueUID, PartitionUID: part.UID, OwnerGroupUID: part.OwnerGroupUID}
	oldClaim := f.runtime.serviceClaim.Load()
	if oldClaim == nil || oldClaim.Validate() != nil {
		t.Fatal("待重启节点缺少已持久化的服务声明")
	}

	closeCtx, closeCancel := context.WithTimeout(context.Background(), 15*time.Second)
	if err := f.runtime.Close(closeCtx); err != nil {
		closeCancel()
		t.Fatalf("关闭创建队列的 Runtime 失败: %v", err)
	}
	closeCancel()

	registered := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	var hookOnce sync.Once
	previousRegistrationHook := securityTestHooks.AfterServiceRegistration
	securityTestHooks.AfterServiceRegistration = func(instance meta.ServiceInstanceID) {
		if instance.NodeUID == f.options.NodeUID {
			hookOnce.Do(func() { close(registered) })
			<-release
			return
		}
		if previousRegistrationHook != nil {
			previousRegistrationHook(instance)
		}
	}
	restored, err := Open(f.ctx, f.options)
	if err != nil {
		releaseOnce.Do(func() { close(release) })
		securityTestHooks.AfterServiceRegistration = previousRegistrationHook
		t.Fatalf("使用原 Options 和数据目录重启 Runtime 失败: %v", err)
	}
	var cleanupOnce sync.Once
	t.Cleanup(func() {
		cleanupOnce.Do(func() {
			releaseOnce.Do(func() { close(release) })
			cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cleanupCancel()
			if err := restored.Close(cleanupCtx); err != nil {
				t.Errorf("关闭重启后的 Runtime 失败: %v", err)
			}
			securityTestHooks.AfterServiceRegistration = previousRegistrationHook
		})
	})

	select {
	case <-registered:
	case <-f.ctx.Done():
		t.Fatalf("重启 Runtime 未到达登记后、首次 authority 刷新前的屏障: %v", f.ctx.Err())
	}

	var statusFound bool
	readyDeadline := time.Now().Add(12 * time.Second)
	for time.Now().Before(readyDeadline) {
		if status, ok := restored.DataStatus(scope); ok && status.Enabled && status.Ready && status.Leader && status.Fault == "" {
			statusFound = true
			break
		}
		select {
		case <-f.ctx.Done():
			t.Fatalf("已有队列恢复期间 Data owner 未 Ready: %v", f.ctx.Err())
		case <-time.After(20 * time.Millisecond):
		}
	}
	if !statusFound {
		t.Fatalf("登记屏障保持期间已有队列 Data owner 未恢复 Ready: %+v", restored.MetaStatus())
	}

	// 在首次后台刷新前按真实 authority ReadProof 安装空资源快照，再让真实 Runtime
	// 对恢复的 managed group 执行同一 Meta 位置的完整队列 authority 刷新。
	baseline := restored.MetaStatus()
	if !baseline.Ready || !baseline.Leader || baseline.CommitIndex == 0 {
		t.Fatalf("重启 Runtime 的 Meta 尚未稳定: %+v", baseline)
	}
	emptyRequest, err := restored.authGate.Load().BeginProof(nil)
	if err != nil {
		t.Fatalf("开始空资源 authority proof: %v", err)
	}
	claim := restored.serviceClaim.Load()
	if claim == nil || claim.Validate() != nil {
		t.Fatal("重启后的服务声明未持久确认")
	}
	emptyProof, err := restored.readAuthority(f.ctx, emptyRequest.ID(), raftplane.AuthorityRequest{
		Claim: *claim, Use: meta.AuthorityManagement, Instance: claim.Instance, PublicKey: claim.PublicKey,
	})
	if err != nil {
		_ = restored.authGate.Load().CancelProof(emptyRequest)
		t.Fatalf("读取真实空资源 authority proof: %v", err)
	}
	emptySnapshot, err := convertAuthSnapshot(emptyProof.Value.AuthSnapshot)
	if err != nil {
		_ = restored.authGate.Load().CancelProof(emptyRequest)
		t.Fatalf("转换真实空资源 authority snapshot: %v", err)
	}
	emptyReceipt, err := restored.authGate.Load().Install(emptyRequest, auth.AuthorityProof{
		Claim: *claim, Use: meta.AuthorityManagement,
		RequestID: emptyRequest.ID(), ClusterUID: emptyProof.ClusterUID, MetaGroupUID: emptyProof.MetaGroupUID,
		ReplicaID: emptyProof.ReplicaID, RunID: emptyProof.RunID, ReadIndex: emptyProof.ReadIndex,
		ObservedTerm: emptyProof.ObservedTerm, CommitIndex: emptyProof.CommitIndex, AppliedIndex: emptyProof.AppliedIndex,
		Snapshot: emptySnapshot,
	})
	if err != nil {
		t.Fatalf("安装真实空资源 authority proof: %v", err)
	}
	if len(emptySnapshot.Resources) != 0 {
		t.Fatalf("空资源 authority proof 意外包含队列资源: %+v", emptySnapshot.Resources)
	}
	restored.rememberAuthorityProjection(emptySnapshot, emptyProof.ReadIndex)
	signedEmptyReceipt, err := restored.sessionSigner.SignInstall(emptyReceipt)
	if err != nil {
		t.Fatalf("签署空资源安装回执: %v", err)
	}
	if err := restored.recordInstall(f.ctx, signedEmptyReceipt); err != nil {
		t.Fatalf("记录空资源安装回执: %v", err)
	}
	restored.authInstalled.Store(true)
	if current := restored.MetaStatus(); current.CommitIndex != baseline.CommitIndex || current.AppliedIndex != baseline.AppliedIndex {
		t.Fatalf("安装空资源 proof 期间 Meta 发生额外推进: before=%+v after=%+v", baseline, current)
	}

	if err := restored.refreshAuthority(f.ctx); err != nil {
		t.Fatalf("恢复队列后同一 Meta 位置 authority 覆盖扩展失败: %v", err)
	}
	restored.resourceMu.Lock()
	expandedReadIndex := restored.authorityReadIndex
	expandedProjection, expandedFound := restored.authorityProjection[queueUID]
	restored.resourceMu.Unlock()
	if expandedReadIndex != emptyProof.ReadIndex {
		t.Fatalf("队列资源覆盖扩展改变了 ReadIndex: empty=%d expanded=%d", emptyProof.ReadIndex, expandedReadIndex)
	}
	if !expandedFound || !expandedProjection.found || expandedProjection.mode == "" {
		t.Fatalf("扩展后的 authority projection 未覆盖恢复队列: %+v", expandedProjection)
	}
	if current := restored.MetaStatus(); current.CommitIndex != baseline.CommitIndex || current.AppliedIndex != baseline.AppliedIndex {
		t.Fatalf("空资源到队列资源 proof 期间 Meta 发生额外推进: before=%+v after=%+v", baseline, current)
	}

	// 释放正常后台刷新器后，通过真实 TLS Admin API 跨两个完整 TTL 持续验证认证和发现。
	releaseOnce.Do(func() { close(release) })
	// 让后台完成本次启动的 DATA 授权和旧代围栏，再核对周期续期只读。
	var stableReadIndex uint64
	for stableReadIndex == 0 {
		retirement, readErr := restored.ReadMeta(f.ctx, metastore.Query{Kind: metastore.QueryServiceRetirement, Instance: oldClaim.Instance})
		if status := retirement.Value.ServiceRetirement; readErr == nil && status != nil && status.Progress.CompletedAt.Index != 0 && processDataTargetReady(restored, scope) {
			stableReadIndex = retirement.ReadIndex
			break
		}
		select {
		case <-f.ctx.Done():
			t.Fatalf("未观察到新 DATA 授权和旧代围栏完成: %v", readErr)
		case <-time.After(50 * time.Millisecond):
		}
	}
	endpoints := restored.PublicEndpoints()
	adminURL, err := url.Parse(endpoints.Admin)
	if err != nil || adminURL.Scheme != "https" {
		t.Fatalf("重启 Runtime Admin endpoint 无效: %q err=%v", endpoints.Admin, err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(f.options.CA) {
		t.Fatal("重启 Runtime 测试 CA 无法加载")
	}
	connection, err := grpc.NewClient(adminURL.Host, grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS13})))
	if err != nil {
		t.Fatalf("创建重启 Runtime TLS Admin 连接失败: %v", err)
	}
	t.Cleanup(func() { _ = connection.Close() })
	admin := apiv1.NewAdminClient(connection)
	apiCtx := metadata.AppendToOutgoingContext(f.ctx, "authorization", "Bearer "+f.apiKey)
	stableCommitIndex := restored.MetaStatus().CommitIndex
	deadline := time.Now().Add(2*auth.MaxTTL + 500*time.Millisecond)
	requests := 0
	for time.Now().Before(deadline) {
		if _, err := restored.AuthenticateAPIKey(f.apiKey); err != nil {
			t.Fatalf("跨 TTL AuthenticateAPIKey 失败: %v", err)
		}
		clusterCtx, clusterCancel := context.WithTimeout(apiCtx, 2*time.Second)
		cluster, err := admin.DescribeCluster(clusterCtx, &apiv1.DescribeClusterRequest{ClusterUid: string(f.options.ClusterUID)})
		clusterCancel()
		if err != nil {
			t.Fatalf("重启后 TLS DescribeCluster 失败: %v", err)
		}
		if observation := cluster.GetObservation(); observation == nil || observation.GetReadIndex() != stableReadIndex {
			t.Fatalf("DescribeCluster Meta ReadIndex 漂移: want=%d observation=%+v", stableReadIndex, observation)
		}
		queueCtx, queueCancel := context.WithTimeout(apiCtx, 2*time.Second)
		queueDescription, err := admin.DescribeQueue(queueCtx, &apiv1.DescribeQueueRequest{ClusterUid: string(f.options.ClusterUID), QueueUid: string(queueUID)})
		queueCancel()
		if err != nil {
			t.Fatalf("重启后 TLS DescribeQueue 失败: %v", err)
		}
		if observation := queueDescription.GetObservation(); observation == nil || observation.GetReadIndex() != stableReadIndex {
			t.Fatalf("DescribeQueue Meta ReadIndex 漂移: want=%d observation=%+v", stableReadIndex, observation)
		}
		current := restored.MetaStatus()
		if current.CommitIndex != stableCommitIndex || current.AppliedIndex != stableCommitIndex {
			t.Fatalf("跨 TTL 查询期间 Meta 位置推进: baseline=%d current=%+v", stableCommitIndex, current)
		}
		requests++
		select {
		case <-f.ctx.Done():
			t.Fatalf("跨 TTL 验收 context 结束: %v", f.ctx.Err())
		case <-time.After(250 * time.Millisecond):
		}
	}
	if requests < 2 {
		t.Fatalf("跨 TTL 验收请求次数不足: %d", requests)
	}
}

func TestPublicRuntimeRestartRestoresQueueAfterSlowWALReplay(t *testing.T) {
	f := newPublicRuntimeFixtureWithTimeout(t, 50*time.Second)
	target := createPublicTestQueue(t, f)
	queueUID := queue.QueueUID(target.GetQueueUid())
	topologyProof, err := f.runtime.ReadMeta(f.ctx, metastore.Query{Kind: metastore.QueryQueueTopology, QueueUID: queueUID})
	if err != nil || topologyProof.Value.Topology == nil || len(topologyProof.Value.Topology.Partitions) != 1 {
		t.Fatalf("重启前读取已创建队列拓扑失败: proof=%+v err=%v", topologyProof, err)
	}
	part := topologyProof.Value.Topology.Partitions[0]
	scope := logcodec.Scope{ClusterUID: string(f.options.ClusterUID), QueueUID: queueUID, PartitionUID: part.UID, OwnerGroupUID: part.OwnerGroupUID}

	closeCtx, closeCancel := context.WithTimeout(context.Background(), 15*time.Second)
	if err := f.runtime.Close(closeCtx); err != nil {
		closeCancel()
		t.Fatalf("关闭创建队列的 Runtime 失败: %v", err)
	}
	closeCancel()

	const replayDelay = 6 * time.Second
	releaseDelay := make(chan struct{})
	var releaseOnce sync.Once
	delayStarted := make(chan struct{}, 64)
	previousOpenPartition := openPartition
	openPartition = func(options partition.Options) (*partition.Runner, error) {
		select {
		case delayStarted <- struct{}{}:
		default:
		}
		timer := time.NewTimer(replayDelay)
		defer timer.Stop()
		select {
		case <-timer.C:
			return previousOpenPartition(options)
		case <-releaseDelay:
			return nil, errors.New("测试清理取消了受控 WAL 恢复延迟")
		}
	}

	restored, err := Open(f.ctx, f.options)
	if err != nil {
		releaseOnce.Do(func() { close(releaseDelay) })
		openPartition = previousOpenPartition
		t.Fatalf("使用原 Options 和数据目录重启 Runtime 失败: %v", err)
	}
	t.Cleanup(func() {
		// 先让所有受控延迟退出，再由 Close 等待 coordinator 和后台 operation 加入。
		releaseOnce.Do(func() { close(releaseDelay) })
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 25*time.Second)
		defer cleanupCancel()
		if err := restored.Close(cleanupCtx); err != nil {
			t.Errorf("关闭慢 WAL 恢复后的 Runtime 失败: %v", err)
		}
		openPartition = previousOpenPartition
	})

	select {
	case <-delayStarted:
	case <-f.ctx.Done():
		t.Fatalf("重启 Runtime 未开始恢复本地分区: %v", f.ctx.Err())
	}

	var statusFound bool
	readyDeadline := time.Now().Add(18 * time.Second)
	for time.Now().Before(readyDeadline) {
		if status, ok := restored.DataStatus(scope); ok && status.Enabled && status.Ready && status.Leader && status.Fault == "" {
			statusFound = true
			break
		}
		select {
		case <-f.ctx.Done():
			t.Fatalf("慢 WAL 恢复期间 Runtime context 结束: %v", f.ctx.Err())
		case <-time.After(25 * time.Millisecond):
		}
	}
	if !statusFound {
		attempts := 1
		for {
			select {
			case <-delayStarted:
				attempts++
			default:
				t.Fatalf("6秒受控 WAL 恢复后队列仍未本地 Ready；恢复尝试数=%d Meta=%+v", attempts, restored.MetaStatus())
			}
		}
	}
}

func TestPublicRuntimeCloseDuringWALReplayClosesLateRunner(t *testing.T) {
	f := newPublicRuntimeFixtureWithTimeout(t, 50*time.Second)
	target := createPublicTestQueue(t, f)
	queueUID := queue.QueueUID(target.GetQueueUid())
	topologyProof, err := f.runtime.ReadMeta(f.ctx, metastore.Query{Kind: metastore.QueryQueueTopology, QueueUID: queueUID})
	if err != nil || topologyProof.Value.Topology == nil || len(topologyProof.Value.Topology.Partitions) != 1 {
		t.Fatalf("重启前读取已创建队列拓扑失败: proof=%+v err=%v", topologyProof, err)
	}
	part := topologyProof.Value.Topology.Partitions[0]
	scope := logcodec.Scope{ClusterUID: string(f.options.ClusterUID), QueueUID: queueUID, PartitionUID: part.UID, OwnerGroupUID: part.OwnerGroupUID}

	closeCtx, closeCancel := context.WithTimeout(context.Background(), 15*time.Second)
	if err := f.runtime.Close(closeCtx); err != nil {
		closeCancel()
		t.Fatalf("关闭创建队列的 Runtime 失败: %v", err)
	}
	closeCancel()

	openBlocked := make(chan struct{})
	releaseOpen := make(chan struct{})
	var releaseOnce sync.Once
	var openBlockedOnce sync.Once
	opened := make(chan *partition.Runner, 1)
	previousOpenPartition := openPartition
	openPartition = func(options partition.Options) (*partition.Runner, error) {
		openBlockedOnce.Do(func() { close(openBlocked) })
		<-releaseOpen
		runner, openErr := previousOpenPartition(options)
		if openErr == nil {
			opened <- runner
		}
		return runner, openErr
	}

	restored, err := Open(f.ctx, f.options)
	if err != nil {
		releaseOnce.Do(func() { close(releaseOpen) })
		openPartition = previousOpenPartition
		t.Fatalf("使用原 Options 和数据目录重启 Runtime 失败: %v", err)
	}
	closeDone := make(chan error, 1)
	var closeCallMu sync.Mutex
	closeCallRunning := false
	t.Cleanup(func() {
		releaseOnce.Do(func() { close(releaseOpen) })
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 25*time.Second)
		defer cleanupCancel()
		closeCallMu.Lock()
		running := closeCallRunning
		closeCallMu.Unlock()
		if running {
			select {
			case <-closeDone:
			case <-cleanupCtx.Done():
				t.Errorf("等待已启动的 Runtime.Close 完成失败: %v", cleanupCtx.Err())
			}
		} else if err := restored.Close(cleanupCtx); err != nil {
			t.Errorf("关闭阻塞 WAL 恢复后的 Runtime 失败: %v", err)
		}
		openPartition = previousOpenPartition
	})

	select {
	case <-openBlocked:
	case <-f.ctx.Done():
		t.Fatalf("重启 Runtime 未进入受控的本地分区恢复: %v", f.ctx.Err())
	}

	closeCallMu.Lock()
	closeCallRunning = true
	closeCallMu.Unlock()
	go func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
		defer cancel()
		closeDone <- restored.Close(closeCtx)
		close(closeDone)
	}()
	select {
	case <-restored.ctx.Done():
	case <-f.ctx.Done():
		t.Fatalf("Runtime.Close 启动后测试 context 结束: %v", f.ctx.Err())
	}
	releaseOnce.Do(func() { close(releaseOpen) })

	var lateRunner *partition.Runner
	select {
	case lateRunner = <-opened:
	case <-f.ctx.Done():
		t.Fatalf("释放恢复屏障后真实 partition.Open 未完成: %v", f.ctx.Err())
	}
	select {
	case closeErr := <-closeDone:
		if closeErr != nil {
			t.Fatalf("恢复屏障释放后 Runtime.Close 失败: %v", closeErr)
		}
	case <-f.ctx.Done():
		t.Fatalf("恢复屏障释放后 Runtime.Close 未完成: %v", f.ctx.Err())
	}
	if status := lateRunner.Status(); status.Enabled || status.Fault != "STOPPED" {
		t.Fatalf("Runtime.Close 返回后迟到 Runner 未被关闭: %+v", status)
	}

	if status, ok := restored.DataStatus(scope); ok {
		t.Fatalf("Runtime.Close 后迟到 Runner 仍发布了 DataStatus: %+v", status)
	}
	if group := restored.groups[scope]; group != nil {
		t.Fatalf("Runtime.Close 后迟到 Runner 仍发布到 managed groups: %+v", group)
	}
}

func TestPublicRuntimeConcurrentPublishWithSDKConsumerClassifiesMetadataRejections(t *testing.T) {
	f := newPublicRuntimeFixtureWithTimeout(t, 300*time.Second)
	wireTarget := createPublicTestQueue(t, f)
	target, err := apicontract.NormalizeQueueTarget(&wireTarget)
	if err != nil {
		t.Fatalf("规范化诊断队列目标失败: %v", err)
	}
	session := f.adminSession(t)
	definition, scope, err := f.runtime.resolvePublicTarget(f.ctx, session, target, queue.CmdPublish)
	if err != nil {
		t.Fatalf("解析诊断队列作用域失败: %v", err)
	}
	group := f.runtime.group(scope)
	if group == nil || group.runner == nil || group.gate == nil {
		t.Fatal("真实 Data owner 或创建门禁不存在")
	}
	readyDeadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(readyDeadline) {
		status := group.runner.Status()
		if status.Enabled && status.Ready && status.Leader {
			break
		}
		select {
		case <-f.ctx.Done():
			t.Fatalf("诊断队列 owner 未就绪: %v", f.ctx.Err())
		case <-time.After(20 * time.Millisecond):
		}
	}
	if status := group.runner.Status(); !status.Enabled || !status.Ready || !status.Leader {
		t.Fatalf("诊断测量开始前 owner 未稳定就绪: %+v", status)
	}

	var outcomeMu sync.Mutex
	var accepted, metadataRejected, creationProofRejected, otherRejected int
	var acceptedFailure, unknown int
	var sampleMu sync.Mutex
	samplesByCause := make(map[string]int)
	logCause := func(phase, messageID string, cause error) {
		class := "其他错误"
		switch {
		case errors.Is(cause, partition.ErrUnknown):
			class = "partition.ErrUnknown"
		case errors.Is(cause, partition.ErrMetadataUnavailable):
			class = "partition.ErrMetadataUnavailable"
		case errors.Is(cause, ErrCreationProof):
			class = "node.ErrCreationProof"
		}
		sampleMu.Lock()
		samplesByCause[class]++
		shouldSample := samplesByCause[class] <= 5
		sampleMu.Unlock()
		if !shouldSample {
			return
		}
		status := group.runner.Status()
		gate := group.gate
		gate.mu.Lock()
		age := gate.now().Sub(gate.started)
		valid, runID, epoch := gate.valid, gate.runID, gate.epoch
		lifecycle, revision := gate.lifecycle, gate.revision
		readIndex, observedTerm := gate.readIndex, gate.observedTerm
		pendingRunID, pendingEpoch := gate.pendingRunID, gate.pendingEpoch
		gate.mu.Unlock()
		t.Logf("内部调用结果采样 phase=%s message_id=%q cause=%s error=%v owner={enabled:%t ready:%t leader:%t commit:%d applied:%d run_id:%x term:%d leader_session:%d} creation_proof={valid:%t age:%s run_id:%x epoch:%d lifecycle:%d revision:%d read_index:%d observed_term:%d pending_run_id:%x pending_epoch:%d}",
			phase, messageID, class, cause, status.Enabled, status.Ready, status.Leader, status.Commit, status.Applied, status.RunID, status.Term, status.LeaderSession,
			valid, age, runID, epoch, lifecycle, revision, readIndex, observedTerm, pendingRunID, pendingEpoch)
	}
	publishOne := func(phase, messageID string) {
		command := queue.Command{Kind: queue.CmdPublish, QueueUID: scope.QueueUID, PartitionUID: scope.PartitionUID,
			Publish: &queue.PublishInput{Policy: definition.Policy, Envelope: queue.MessageEnvelope{Metadata: queue.EnvelopeMetadata{
				MessageID: messageID, ProducedAt: time.Now().UTC().Format(time.RFC3339Nano)}, Body: []byte("isolated-diagnostic-payload")}}}
		proposal, proposeErr := f.runtime.ProposeAuthorized(f.ctx, session, scope, command)
		if proposeErr != nil {
			outcomeMu.Lock()
			switch {
			case errors.Is(proposeErr, partition.ErrUnknown):
				unknown++
			case errors.Is(proposeErr, partition.ErrMetadataUnavailable):
				metadataRejected++
			case errors.Is(proposeErr, ErrCreationProof):
				creationProofRejected++
			default:
				otherRejected++
			}
			outcomeMu.Unlock()
			logCause(phase, messageID, proposeErr)
			return
		}
		select {
		case result, ok := <-proposal.Done:
			if !ok {
				outcomeMu.Lock()
				unknown++
				outcomeMu.Unlock()
				t.Logf("已接纳提议结果通道提前关闭，结果未知 phase=%s message_id=%q；不重发", phase, messageID)
				return
			}
			if result.Err != nil {
				outcomeMu.Lock()
				acceptedFailure++
				outcomeMu.Unlock()
				t.Logf("已接纳提议返回完成错误 phase=%s message_id=%q error=%v；不记为同步拒绝且不重发", phase, messageID, result.Err)
				return
			}
			if result.Result.Code != queue.CodeApplied {
				outcomeMu.Lock()
				acceptedFailure++
				outcomeMu.Unlock()
				t.Logf("已接纳提议完成码非 APPLIED phase=%s message_id=%q code=%s；不记为同步拒绝且不重发", phase, messageID, result.Result.Code)
				return
			}
			outcomeMu.Lock()
			accepted++
			outcomeMu.Unlock()
		case <-f.ctx.Done():
			outcomeMu.Lock()
			unknown++
			outcomeMu.Unlock()
			t.Logf("已接纳提议等待结果超时，结果未知 phase=%s message_id=%q err=%v；不记为同步拒绝且不重发", phase, messageID, f.ctx.Err())
		}
	}

	// 串行无消费者基线与后续并发消费阶段分开统计；每个发布调用只发一次。
	const baselineCount = 20
	for i := 0; i < baselineCount; i++ {
		publishOne("无消费基线", fmt.Sprintf("metadata-diagnostic-baseline-%03d", i))
	}
	outcomeMu.Lock()
	baselineAccepted, baselineMetadata := accepted, metadataRejected+creationProofRejected
	outcomeMu.Unlock()

	endpoints := f.runtime.PublicEndpoints()
	clientURL, err := url.Parse(endpoints.Client)
	if err != nil || clientURL.Scheme != "https" {
		t.Fatalf("诊断 SDK Client endpoint 无效: %q err=%v", endpoints.Client, err)
	}
	adminURL, err := url.Parse(endpoints.Admin)
	if err != nil || adminURL.Scheme != "https" {
		t.Fatalf("诊断 SDK Admin endpoint 无效: %q err=%v", endpoints.Admin, err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(f.options.CA) {
		t.Fatal("诊断 SDK 测试 CA 无法加载")
	}
	client, err := sdkclient.New(sdkclient.Config{Seeds: []sdkclient.Endpoint{{Client: clientURL.String(), Admin: adminURL.String()}},
		ClusterUID: string(f.options.ClusterUID), APIKey: f.apiKey,
		TLS: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS13}, MaxInflight: 8, ClaimSlots: 2, ExecutionSlots: 4,
		// 与真实负载工具保持相同RPC超时，避免竞态检测下短Claim超时引发无谓UNKNOWN。
		RPCTimeout: 15 * time.Second, DiscoveryTimeout: 8 * time.Second, ResolveTimeout: 8 * time.Second})
	if err != nil {
		t.Fatalf("创建诊断 SDK 失败: %v", err)
	}
	consumerCtx, cancelConsumer := context.WithCancel(f.ctx)
	consumerDone := make(chan error, 1)
	consumerExited := make(chan struct{})
	go func() {
		consumerDone <- client.Consumer().Run(consumerCtx, sdkclient.QueueRef{UID: wireTarget.GetQueueUid()}, func(context.Context, *sdkclient.Delivery) error { return nil })
		close(consumerExited)
	}()
	consumerFinished := false
	defer func() {
		if !consumerFinished {
			cancelConsumer()
			select {
			case consumerErr := <-consumerDone:
				if !errors.Is(consumerErr, context.Canceled) && !errors.Is(consumerErr, context.DeadlineExceeded) {
					t.Errorf("诊断 SDK consumer 退出异常: %v", consumerErr)
				}
			case <-time.After(5 * time.Second):
				t.Error("诊断 SDK consumer 未有界退出")
			}
		}
		closeCtx, closeCancel := context.WithTimeout(context.Background(), 8*time.Second)
		defer closeCancel()
		if closeErr := client.Close(closeCtx); closeErr != nil {
			t.Errorf("关闭诊断 SDK 失败: %v", closeErr)
		}
	}()

	const producers, perProducer = 4, 50
	var producerWG sync.WaitGroup
	for producer := 0; producer < producers; producer++ {
		producerWG.Add(1)
		go func(producer int) {
			defer producerWG.Done()
			for i := 0; i < perProducer; i++ {
				publishOne("SDK消费并发", fmt.Sprintf("metadata-diagnostic-live-%02d-%03d", producer, i))
			}
		}(producer)
	}
	productionDone := make(chan struct{})
	go func() {
		producerWG.Wait()
		close(productionDone)
	}()
	watchdogStop := make(chan struct{})
	watchdogJoined := make(chan struct{})
	var watchdogStopOnce sync.Once
	stopAndJoinWatchdog := func() {
		watchdogStopOnce.Do(func() { close(watchdogStop) })
		<-watchdogJoined
	}
	defer stopAndJoinWatchdog()
	go func() {
		defer close(watchdogJoined)
		timer := time.NewTimer(45 * time.Second)
		defer timer.Stop()
		select {
		case <-watchdogStop:
			return
		case <-timer.C:
		}
		select {
		case <-productionDone:
			return
		default:
		}

		outcomeMu.Lock()
		acceptedSnapshot := accepted
		metadataSnapshot := metadataRejected
		creationSnapshot := creationProofRejected
		otherSnapshot := otherRejected
		failureSnapshot := acceptedFailure
		unknownSnapshot := unknown
		outcomeMu.Unlock()
		status := group.runner.Status()
		consumerDoneState := false
		select {
		case <-consumerExited:
			consumerDoneState = true
		default:
		}
		t.Logf("并发生产45秒watchdog accepted=%d rejected=%d(metadata=%d creation=%d other=%d) accepted_failure=%d unknown=%d owner={enabled:%t ready:%t leader:%t commit:%d applied:%d completed:%d} consumer_exited=%t",
			acceptedSnapshot, metadataSnapshot+creationSnapshot+otherSnapshot, metadataSnapshot, creationSnapshot, otherSnapshot, failureSnapshot, unknownSnapshot,
			status.Enabled, status.Ready, status.Leader, status.Commit, status.Applied, status.Completed, consumerDoneState)
		stack := make([]byte, 2<<20)
		n := runtime.Stack(stack, true)
		t.Logf("goroutine stacks (bytes=%d truncated=%t):\n%s", n, n == len(stack), stack[:n])
	}()
	<-productionDone
	stopAndJoinWatchdog()

	// 排空预算单独覆盖真实负载工具在长尾消费时的完成时间。
	completionDeadline := time.Now().Add(120 * time.Second)
	var consumerExitErr error
	var completionWaitErr error
	for time.Now().Before(completionDeadline) {
		outcomeMu.Lock()
		wantCompleted := uint64(accepted)
		outcomeMu.Unlock()
		status := group.runner.Status()
		if status.Completed >= wantCompleted {
			break
		}
		select {
		case consumerErr := <-consumerDone:
			consumerFinished = true
			consumerExitErr = consumerErr
			break
		default:
		}
		if consumerFinished {
			break
		}
		select {
		case <-f.ctx.Done():
			completionWaitErr = f.ctx.Err()
		case <-time.After(50 * time.Millisecond):
		}
		if completionWaitErr != nil {
			break
		}
	}
	status := group.runner.Status()
	t.Logf("隔离并发诊断汇总 baseline_accepted=%d baseline_metadata_rejected=%d concurrent_accepted=%d metadata_unavailable=%d creation_proof=%d other_rejected=%d accepted_failure=%d unknown=%d consumer_completed=%d owner={ready:%t leader:%t commit:%d applied:%d}",
		baselineAccepted, baselineMetadata, accepted-baselineAccepted, metadataRejected, creationProofRejected, otherRejected, acceptedFailure, unknown, status.Completed, status.Ready, status.Leader, status.Commit, status.Applied)
	if consumerExitErr != nil {
		t.Errorf("SDK consumer 在任务闭环前退出: completed=%d accepted=%d err=%v", status.Completed, accepted, consumerExitErr)
	}
	if completionWaitErr != nil {
		t.Errorf("等待已接纳任务消费闭环时 context 结束: %v", completionWaitErr)
	}
	if status.Completed < uint64(accepted) {
		t.Errorf("SDK consumer 未闭环全部已确认 APPLIED 的任务: completed=%d accepted=%d", status.Completed, accepted)
	}
	if baselineAccepted != baselineCount || baselineMetadata != 0 {
		t.Errorf("无消费健康基线未达标: accepted=%d metadata拒绝=%d，期望accepted=%d/拒绝0", baselineAccepted, baselineMetadata, baselineCount)
	}
	if metadataRejected+creationProofRejected != 0 {
		t.Errorf("真实Runtime测得元数据类同步拒绝：partition.ErrMetadataUnavailable=%d, node.ErrCreationProof=%d", metadataRejected, creationProofRejected)
	}
	if otherRejected != 0 {
		t.Errorf("真实Runtime测得其他同步拒绝：%d", otherRejected)
	}
	if acceptedFailure != 0 || unknown != 0 {
		t.Errorf("已接纳提议存在失败或结果未知：acceptedFailure=%d unknown=%d", acceptedFailure, unknown)
	}
	if accepted != baselineCount+producers*perProducer {
		t.Errorf("APPLIED总数不符：%d，期望%d", accepted, baselineCount+producers*perProducer)
	}
	cancelConsumer()
	if !consumerFinished {
		select {
		case consumerErr := <-consumerDone:
			consumerFinished = true
			if !errors.Is(consumerErr, context.Canceled) && !errors.Is(consumerErr, context.DeadlineExceeded) {
				t.Errorf("诊断 SDK consumer 非预期停止: %v", consumerErr)
			}
		case <-time.After(5 * time.Second):
			t.Error("诊断 SDK consumer 未在结束诊断时响应取消")
		}
	}
}

func findPublicSDKRoutingKey(t *testing.T, want, partitions uint32) string {
	t.Helper()
	for i := 0; i < 10000; i++ {
		routingKey := fmt.Sprintf("sdk-routing-%d", i)
		index, err := apicontract.PartitionIndex("sdk-route-probe", routingKey, partitions)
		if err != nil {
			t.Fatal(err)
		}
		if index == want {
			return routingKey
		}
	}
	t.Fatalf("未找到对应 partition index=%d 的 routing key", want)
	return ""
}

// diagnosePublicSDKReadFailure 只记录失败后的独立只读观察，不替代原请求结论。
func diagnosePublicSDKReadFailure(t *testing.T, f publicRuntimeFixture, original context.Context, endpoint string, roots *x509.CertPool, target sdkclient.QueueTarget, entry sdkclient.EntryID, messageID, stage string, sdkErr error) {
	t.Helper()
	remaining := time.Duration(-1)
	if deadline, ok := original.Deadline(); ok {
		remaining = time.Until(deadline)
	}
	t.Logf("SDK_READ_DIAG stage=%s sdk_error_type=%T context_error=%v remaining=%s registered=%t auth_installed=%t meta=%+v", stage, sdkErr, original.Err(), remaining, f.runtime.registered.Load(), f.runtime.authInstalled.Load(), f.runtime.MetaStatus())
	// 此处不复用SDK或失败请求context，且不发送任何写RPC。
	diagnostic, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	connection, err := grpc.NewClient(endpoint, grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS13})))
	if err != nil {
		t.Logf("SDK_READ_DIAG connection_code=%s error_type=%T", status.Code(err), err)
		return
	}
	defer connection.Close()
	stub := apiv1.NewAdminClient(connection)
	authorized := metadata.AppendToOutgoingContext(diagnostic, "authorization", "Bearer "+f.apiKey)
	call := func() (context.Context, context.CancelFunc) { return context.WithTimeout(authorized, 2*time.Second) }
	ctx, done := call()
	described, err := stub.DescribeQueue(ctx, &apiv1.DescribeQueueRequest{ClusterUid: target.ClusterUID, QueueUid: target.QueueUID})
	done()
	t.Logf("SDK_READ_DIAG describe_code=%s error_type=%T present=%t", status.Code(err), err, described != nil)
	wireTarget := &apiv1.QueueTarget{ClusterUid: target.ClusterUID, QueueUid: target.QueueUID, PartitionUid: target.PartitionUID, PlacementEpoch: target.PlacementEpoch}
	ctx, done = call()
	lookup, err := stub.LookupMessageIDs(ctx, &apiv1.LookupMessageIDsRequest{Target: wireTarget, Consistency: apiv1.Consistency_CONSISTENCY_LINEARIZABLE, MessageId: messageID, Limit: 2})
	done()
	if lookup == nil {
		t.Logf("SDK_READ_DIAG lookup_code=%s error_type=%T present=false", status.Code(err), err)
	} else {
		t.Logf("SDK_READ_DIAG lookup_code=%s outcome=%s items=%d observation=%+v", status.Code(err), lookup.GetOutcome(), len(lookup.GetItems()), lookup.GetObservation())
	}
	ctx, done = call()
	task, err := stub.GetTask(ctx, &apiv1.GetTaskRequest{Target: wireTarget, Consistency: apiv1.Consistency_CONSISTENCY_LINEARIZABLE, EntryId: &apiv1.EntryID{PartitionUid: entry.PartitionUID, Position: &apiv1.Position{Index: entry.Position.Index, Ordinal: entry.Position.Ordinal}}})
	done()
	if task == nil {
		t.Logf("SDK_READ_DIAG task_code=%s error_type=%T present=false", status.Code(err), err)
	} else {
		t.Logf("SDK_READ_DIAG task_code=%s outcome=%s task_present=%t observation=%+v", status.Code(err), task.GetOutcome(), task.GetTask() != nil, task.GetObservation())
	}
}
