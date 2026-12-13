package node

import (
	"context"
	"errors"
	"math/rand"
	"net"
	"os"
	"slices"
	"sort"
	"strconv"
	"sync"
	"testing"
	"time"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	sdkclient "github.com/dong123444/RivetMQ/client"
	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metaraft"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/raftplane"
)

func dataPublicOptions(t *testing.T) *PublicOptions {
	t.Helper()
	listeners := make([]net.Listener, 3)
	options := make([]PublicListenerOptions, 3)
	defer func() {
		for _, listener := range listeners {
			if listener != nil {
				_ = listener.Close()
			}
		}
	}()
	for i := range listeners {
		var listener net.Listener
		for attempt := 0; attempt < 128; attempt++ {
			// 选择 Ubuntu 和 Windows 默认临时出站端口范围之外的测试端口，供节点重启后复用。
			port := 21000 + rand.Intn(10000)
			candidate, err := net.Listen("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(port)))
			if err == nil {
				listener = candidate
				break
			}
		}
		if listener == nil {
			t.Fatal("无法取得三个稳定的公共测试端口")
		}
		listeners[i] = listener
		options[i] = PublicListenerOptions{ListenAddress: listener.Addr().String(), AdvertiseEndpoint: "https://" + listener.Addr().String()}
	}
	return &PublicOptions{Client: options[0], Admin: options[1], HTTP: options[2]}
}

func TestDataPublicSDK(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Second)
	defer cancel()
	network := newProcessNetwork(t, 2)
	aOptions, dOptions := dataRuntimeOptions(t, network, 0, 1), dataRuntimeOptions(t, network, 1, 1)
	aOptions.Public, dOptions.Public = dataPublicOptions(t), dataPublicOptions(t)
	controller := openDataRuntimeFixture(t, aOptions)
	data := openDataRuntimeFixture(t, dOptions)
	if endpoints := data.PublicEndpoints(); endpoints.Client == "" || endpoints.Admin == "" || endpoints.HTTP == "" || data.publicReady() || data.meta.Load() != nil {
		t.Fatal("未登记D没有实际公共监听或过早发布就绪")
	}
	waitBatchMetaLeader(t, ctx, controller)
	// 公共端点需由真实初始化协调器登记后激活，不能直接拿初始目录回执跳过更新。
	waitBatchNodeActive(t, ctx, controller)
	waitServiceOwnedForTest(t, ctx, controller)
	peer := network.peers[1]
	clientEndpoint, err := publicEndpointHostPort(dOptions.Public.Client.AdvertiseEndpoint)
	if err != nil {
		t.Fatal(err)
	}
	adminEndpoint, err := publicEndpointHostPort(dOptions.Public.Admin.AdvertiseEndpoint)
	if err != nil {
		t.Fatal(err)
	}
	enroll := meta.Command{Kind: meta.CmdEnrollDataNode, ClusterUID: controller.options.ClusterUID, MetaGroupUID: controller.options.MetaGroupUID, Admin: &meta.AdminContext{ActionID: "public-data-enroll", Principal: "test", Reason: "真实D公共服务"}, EnrollDataNode: &meta.EnrollDataNodeInput{NodeUID: data.options.NodeUID, Endpoints: meta.EndpointSet{Client: clientEndpoint, Admin: adminEndpoint, Raft: peer.Endpoint}, Binding: meta.CertificateBinding{SAN: peer.SAN, Fingerprint: peer.Fingerprint}, FaultDomain: "zone-data"}}
	p, err := controller.meta.Load().Propose(ctx, enroll)
	if err != nil {
		t.Fatal(err)
	}
	if out := waitMetaOutcome(t, ctx, p.Done); out.Err != nil || out.Result.Code != meta.CodeApplied {
		t.Fatal(out)
	}
	receipt, err := data.localInitReceipt(ctx, randomNonce())
	if err != nil {
		t.Fatal(err)
	}
	if r, err := controller.ActivateDataNode(ctx, meta.AdminContext{ActionID: "public-data-activate", Principal: "test", Reason: "真实反向挑战"}, receipt); err != nil || r.Code != meta.CodeApplied {
		t.Fatal(r, err)
	}
	waitServiceOwnedForTest(t, ctx, data)
	key, err := auth.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(key.Discard)
	uid := queue.QueueUID("public-data-q")
	resource := meta.Resource{Kind: meta.ResourceQueue, ClusterUID: controller.options.ClusterUID, QueueUID: uid}
	role := meta.RoleRecord{ID: "public-data-user", Revision: 1, Grants: []meta.Grant{{Permission: meta.PermissionClusterInspect, Resource: meta.Resource{Kind: meta.ResourceCluster, ClusterUID: controller.options.ClusterUID}}, {Permission: meta.PermissionCredentialManage, Resource: meta.Resource{Kind: meta.ResourceCluster, ClusterUID: controller.options.ClusterUID}}, {Permission: meta.PermissionQueueInspect, Resource: resource}, {Permission: meta.PermissionQueuePublish, Resource: resource}, {Permission: meta.PermissionQueueConsume, Resource: resource}}}
	sort.Slice(role.Grants, func(i, j int) bool { return role.Grants[i].Permission < role.Grants[j].Permission })
	p, err = controller.BootstrapSecurity(ctx, meta.BootstrapSecurityInput{Credential: meta.CredentialRecord{ID: meta.KeyID(key.ID()), SecretHash: key.Hash(), Principal: "public-data-user", Roles: []meta.RoleID{role.ID}, Status: meta.CredentialActive, Revision: 1, SecurityEpoch: 1}, Role: role})
	if err != nil {
		t.Fatal(err)
	}
	if out := waitMetaOutcome(t, ctx, p.Done); out.Err != nil || out.Result.Code != meta.CodeApplied {
		t.Fatal(out)
	}
	controller.serviceDataPausedForTest.Store(false)
	data.serviceDataPausedForTest.Store(false)
	definition := meta.QueueDefinition{UID: uid, Name: "public-data-name", Revision: 1, Policy: queue.DefaultTaskPolicy(1), RF: 1, DevelopmentSingleNode: true, LifecycleEpoch: 1, Mode: queue.ModeCreating, Partitions: []queue.PartitionUID{"public-data-p"}}
	part := meta.PartitionDefinition{UID: "public-data-p", QueueUID: uid, OwnerGroupUID: "public-data-g", PlacementEpoch: 1, State: meta.PartitionCreating, Replicas: []meta.ReplicaPlacement{{NodeUID: data.options.NodeUID, ReplicaID: 31}}}
	p, err = controller.ProposeMeta(ctx, meta.Command{Kind: meta.CmdCreateQueue, ClusterUID: controller.options.ClusterUID, MetaGroupUID: controller.options.MetaGroupUID, Admin: &meta.AdminContext{ActionID: "public-data-create", Principal: "test", Reason: "D真实消息分区"}, CreateQueue: &meta.CreateQueueInput{Definition: definition, Partitions: []meta.PartitionDefinition{part}}})
	if err != nil {
		t.Fatal(err)
	}
	if out := waitMetaOutcome(t, ctx, p.Done); out.Err != nil || out.Result.Code != meta.CodeApplied {
		t.Fatal(out)
	}
	for !data.authInstalled.Load() || !data.dataAuthorityInstalled.Load() {
		select {
		case <-ctx.Done():
			diagCtx, diagCancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer diagCancel()
			proof, readErr := controller.ReadMeta(diagCtx, metastore.Query{Kind: metastore.QueryQueueTopology, QueueUID: uid})
			if topology := proof.Value.Topology; topology != nil {
				t.Logf("队列mode=%s part=%s readErr=%v", topology.Definition.Mode, topology.Partitions[0].State, readErr)
			}
			if claim := data.serviceClaim.Load(); claim != nil {
				plan, planErr := controller.ReadMeta(diagCtx, metastore.Query{Kind: metastore.QueryServiceDataPlan, Instance: claim.Instance})
				if value := plan.Value.ServiceDataPlan; value != nil {
					t.Logf("DATA grant=%t targets=%d observed=%v planErr=%v", value.Grant != nil, len(value.Ledger.Targets), value.Ledger.ObservedPositions, planErr)
				}
			}
			select {
			case data.ownDataGrantSlot <- struct{}{}:
				if pending := data.pendingOwnDataGrant; pending != nil {
					t.Logf("未确认grant action=%s", pending.Admin.ActionID)
				}
				<-data.ownDataGrantSlot
			default:
			}
			t.Logf("管理installed=%t DATAinstalled=%t Meta=%+v", data.authInstalled.Load(), data.dataAuthorityInstalled.Load(), controller.MetaStatus())
			t.Fatal("D管理和DATA资格未完成", ctx.Err())
		case <-time.After(25 * time.Millisecond):
		}
	}
	if !data.publicReady() {
		t.Fatal("D真实资格已完成仍不能发布公共就绪")
	}
	f := publicRuntimeFixture{runtime: data, ctx: ctx, apiKey: key.Reveal(), keyID: meta.KeyID(key.ID()), options: dOptions}
	sdk := newPublicOperationSDK(t, f)
	cluster, err := sdk.Admin().DescribeCluster(ctx)
	if err != nil || len(cluster.Nodes) != 2 || cluster.MetaLeaderNodeUID != string(controller.options.NodeUID) {
		t.Fatal("仅D seed未发现真实目录/Meta领导者", cluster, err)
	}
	description, err := sdk.Admin().DescribeQueue(ctx, sdkclient.QueueRef{Name: definition.Name})
	if err != nil || len(description.Partitions) != 1 || !description.Partitions[0].Ready || description.Partitions[0].LeaderNodeUID != string(data.options.NodeUID) {
		t.Fatal("仅D seed没有发现D实际消息路由", description, err)
	}
	exerciseDataSDKMessage(t, ctx, sdk, string(controller.options.ClusterUID), string(uid), string(part.UID), "public-data-message")
	oldClaim := *data.serviceClaim.Load()
	if err := sdk.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if err := data.Close(ctx); err != nil {
		t.Fatal("关闭D真实公共服务失败", err)
	}
	data = openDataRuntimeFixture(t, dOptions)
	owned := waitServiceOwnedForTest(t, ctx, data)
	if owned.Claim.Instance.ServiceEpoch != oldClaim.Instance.ServiceEpoch+1 || owned.Claim.Instance.BootID == oldClaim.Instance.BootID {
		t.Fatal("D重启没有取得严格后继服务身份")
	}
	data.serviceDataPausedForTest.Store(false)
	f.runtime = data
	sdk = newPublicOperationSDK(t, f)
	for {
		description, err := sdk.Admin().DescribeQueue(ctx, sdkclient.QueueRef{UID: string(uid)})
		if err == nil && len(description.Partitions) == 1 && description.Partitions[0].Ready {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("D重启未恢复真实消息资格", ctx.Err(), err)
		case <-time.After(50 * time.Millisecond):
		}
	}
	exerciseDataSDKMessage(t, ctx, sdk, string(controller.options.ClusterUID), string(uid), string(part.UID), "public-data-after-restart")
	if data.meta.Load() != nil {
		t.Fatal("D公共服务创建了本机Meta")
	}
	if proof, err := controller.ReadMeta(ctx, metastore.Query{Kind: metastore.QueryQueueTopology, QueueUID: uid}); err != nil || proof.Value.Topology == nil || proof.Value.Topology.Partitions[0].Replicas[0].NodeUID != data.options.NodeUID {
		t.Fatal("消息没有由真实D承载", err)
	}
}

func exerciseDataSDKMessage(t *testing.T, ctx context.Context, sdk *sdkclient.Client, cluster, uid, part, messageID string, diagnostics ...func()) {
	t.Helper()
	t.Logf("SDK开始独立消息 %s", messageID)
	result, err := sdk.Producer().Publish(ctx, sdkclient.QueueRef{UID: uid}, sdkclient.Message{ID: messageID, Body: []byte("actual-data-body"), ContentType: "text/plain", ProducedAt: time.Now().UTC().Format(time.RFC3339Nano)})
	if err != nil || result.Outcome != sdkclient.OutcomeKnownApplied {
		for _, diagnose := range diagnostics {
			diagnose()
		}
		t.Fatal("D真实Publish未明确提交", result, err)
	}
	t.Logf("SDK明确提交消息 %s", messageID)
	runCtx, stop := context.WithCancel(ctx)
	defer stop()
	done := make(chan error, 1)
	go func() {
		done <- sdk.Consumer().Run(runCtx, sdkclient.QueueRef{UID: uid}, func(_ context.Context, d *sdkclient.Delivery) error {
			if d.Message().ID != messageID || string(d.Message().Body) != "actual-data-body" {
				return errors.New("D交付的实际正文不符")
			}
			return nil
		})
	}()
	target := result.Target
	if target.ClusterUID != cluster || target.QueueUID != uid || target.PartitionUID != part || target.PlacementEpoch == 0 {
		t.Fatal("SDK 发布回执未绑定实际路由", target)
	}
	for {
		task, err := sdk.Admin().GetTask(ctx, target, sdkclient.ConsistencyLinearizable, result.Entry)
		if err == nil && task.Task != nil && task.Task.State == apiv1.TaskState_TASK_STATE_COMPLETED {
			break
		}
		select {
		case err := <-done:
			t.Fatal("D消费提前退出", err)
		case <-ctx.Done():
			t.Fatal("D实际Claim/正文/ACK未闭合", ctx.Err(), err)
		case <-time.After(50 * time.Millisecond):
		}
	}
	stop()
	if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	t.Logf("SDK消息完成并排空 %s", messageID)
}

func TestPublicDataRF3Fault(t *testing.T) {
	runPublicDataRF3Fault(t, false, false, false)
}

func TestReplicaJoinPreparationOnUnassignedD(t *testing.T) {
	runPublicDataRF3Fault(t, true, false, false)
}

func TestAutoReplaceRF3(t *testing.T) {
	runPublicDataRF3Fault(t, true, true, false)
}

func TestOfflineOldRF3(t *testing.T) {
	runPublicDataRF3Fault(t, true, true, true, false)
}

func TestReplicaReAddAfterRetirement(t *testing.T) {
	runPublicDataRF3Fault(t, true, true, false, true)
}

// 替换意图已提交。这里只重新观察同一动作，不重发写请求，也不重试缺失或无效的证明。
func readReplacementProjection(t *testing.T, ctx context.Context, action meta.ActionID, read func(context.Context, metastore.Query, [16]byte) (metaraft.ReadProof, error)) (metaraft.ReadProof, error) {
	t.Helper()
	const maxRetries = 3
	query := metastore.Query{Kind: metastore.QueryOwnReplicaReplacement, ActionID: action}
	for attempt := 0; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return metaraft.ReadProof{}, err
		}
		proof, err := read(ctx, query, randomNonce())
		// 只接受明确的入场拒绝，不能因多控制器聚合错误中含有限流就掩盖其他失败。
		status, direct := err.(*raftplane.HTTPError)
		busy := err == raftplane.ErrHandlerCapacity || direct && errors.Is(status, raftplane.ErrHandlerCapacity)
		if !busy || attempt == maxRetries {
			return proof, err
		}
		delay := 50 * time.Millisecond << attempt
		t.Logf("动作 %s 读取加入投影时处理名额已满，%v 后重读 (%d/%d)", action, delay, attempt+1, maxRetries)
		select {
		case <-ctx.Done():
			return metaraft.ReadProof{}, ctx.Err()
		case <-time.After(delay):
		}
	}
}

func TestReplacementProjectionReadBackpressure(t *testing.T) {
	const action = meta.ActionID("rf3-read-projection")
	busy := raftplane.ErrHandlerCapacity
	unavailable := &raftplane.HTTPError{StatusCode: 503}
	mixed := errors.Join(busy, auth.ErrPermissionDenied)
	for _, tc := range []struct {
		name    string
		returns []error
		cancel  bool
		want    error
	}{
		{"首次读到空投影交由调用方校验", []error{nil}, false, nil},
		{"容量恢复", []error{busy, busy, nil}, false, nil},
		{"持续满载", []error{busy, busy, busy, busy}, false, busy},
		{"其他503", []error{unavailable}, false, unavailable},
		{"拒绝授权", []error{auth.ErrPermissionDenied}, false, auth.ErrPermissionDenied},
		{"限流后授权失效", []error{busy, auth.ErrPermissionDenied}, false, auth.ErrPermissionDenied},
		{"复合错误", []error{mixed}, false, mixed},
		{"取消", []error{busy}, true, context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			seen := make(map[[16]byte]bool)
			proof, err := readReplacementProjection(t, ctx, action, func(attempt context.Context, q metastore.Query, id [16]byte) (metaraft.ReadProof, error) {
				if attempt != ctx || q.Kind != metastore.QueryOwnReplicaReplacement || q.ActionID != action || id == ([16]byte{}) || seen[id] || len(seen) >= len(tc.returns) {
					t.Fatal("读取改变了动作、预算、请求身份或超出尝试次数")
				}
				seen[id] = true
				if tc.cancel {
					cancel()
				}
				return metaraft.ReadProof{ReadIndex: uint64(len(seen))}, tc.returns[len(seen)-1]
			})
			if !errors.Is(err, tc.want) || len(seen) != len(tc.returns) || err == nil && proof.ReadIndex != uint64(len(seen)) {
				t.Fatalf("读取次数=%d 返回位置=%d 错误=%v", len(seen), proof.ReadIndex, err)
			}
		})
	}
}

func runPublicDataRF3Fault(t *testing.T, unassignedD, automatic, offlineOld bool, repeatRetired ...bool) {
	t.Helper()
	// 启动前安装、全部Runtime关闭后恢复；仅保留最近16个候选读取失败的固定分类。
	var candidateMu sync.Mutex
	type candidateFailure struct {
		controller meta.NodeUID
		node       string
		elapsed    time.Duration
		code       string
	}
	var candidateFailures []candidateFailure
	previousCandidateHook := securityTestHooks.AfterBootstrapCandidateRead
	securityTestHooks.AfterBootstrapCandidateRead = func(controller meta.NodeUID, node string, elapsed time.Duration, err error) {
		if err == nil {
			return
		}
		code := "candidate_rejected"
		if errors.Is(err, context.DeadlineExceeded) {
			code = "deadline"
		} else if errors.Is(err, context.Canceled) {
			code = "canceled"
		}
		candidateMu.Lock()
		defer candidateMu.Unlock()
		if len(candidateFailures) == 16 {
			copy(candidateFailures, candidateFailures[1:])
			candidateFailures = candidateFailures[:15]
		}
		candidateFailures = append(candidateFailures, candidateFailure{controller: controller, node: node, elapsed: elapsed, code: code})
	}
	t.Cleanup(func() { securityTestHooks.AfterBootstrapCandidateRead = previousCandidateHook })
	dumpCandidateFailures := func() {
		candidateMu.Lock()
		defer candidateMu.Unlock()
		for _, failure := range candidateFailures {
			t.Logf("BOOTSTRAP_CANDIDATE_DIAG controller=%s node=%s elapsed=%s code=%s", failure.controller, failure.node, failure.elapsed, failure.code)
		}
	}
	sourceNodes := []int{0, 1, 3}
	oldNode, targetNode := 3, 2
	targetReplica := uint64(35)
	if unassignedD {
		sourceNodes = []int{0, 1, 2}
		oldNode, targetNode = 2, 3
		targetReplica = 34
	}
	ctx, cancel := context.WithTimeout(context.Background(), 180*time.Second)
	defer cancel()
	network := newProcessNetwork(t, 4)
	nodes := make([]*Runtime, 4)
	options := make([]Options, 4)
	for i := range nodes {
		options[i] = dataRuntimeOptions(t, network, i, 3)
		options[i].Public = dataPublicOptions(t)
		nodes[i] = openDataRuntimeFixture(t, options[i])
	}
	leader := waitPublicDataMetaLeader(t, ctx, nodes)
	controller := nodes[leader]
	for _, node := range nodes[:3] {
		for {
			proof, err := controller.readMetaWithID(ctx, metastore.Query{Kind: metastore.QueryNode, NodeUID: node.options.NodeUID}, randomNonce())
			if err == nil && proof.Value.Node != nil && proof.Value.Node.State == meta.NodeActive {
				break
			}
			select {
			case <-ctx.Done():
				t.Fatal("实际Meta节点未激活", node.options.NodeUID, err)
			case <-time.After(25 * time.Millisecond):
			}
		}
		waitServiceOwnedForTest(t, ctx, node)
	}
	d := nodes[3]
	peer := network.peers[3]
	clientEndpoint, err := publicEndpointHostPort(options[3].Public.Client.AdvertiseEndpoint)
	if err != nil {
		t.Fatal(err)
	}
	adminEndpoint, err := publicEndpointHostPort(options[3].Public.Admin.AdvertiseEndpoint)
	if err != nil {
		t.Fatal(err)
	}
	p, err := controller.meta.Load().Propose(ctx, meta.Command{Kind: meta.CmdEnrollDataNode, ClusterUID: controller.options.ClusterUID, MetaGroupUID: controller.options.MetaGroupUID, Admin: &meta.AdminContext{ActionID: "public-rf3-enroll", Principal: "test", Reason: "四节点真实公共故障"}, EnrollDataNode: &meta.EnrollDataNodeInput{NodeUID: d.options.NodeUID, Endpoints: meta.EndpointSet{Client: clientEndpoint, Admin: adminEndpoint, Raft: peer.Endpoint}, Binding: meta.CertificateBinding{SAN: peer.SAN, Fingerprint: peer.Fingerprint}, FaultDomain: peer.FaultDomain}})
	if err != nil {
		t.Fatal(err)
	}
	if out := waitMetaOutcome(t, ctx, p.Done); out.Err != nil || out.Result.Code != meta.CodeApplied {
		t.Fatal(out)
	}
	receipt, err := d.localInitReceipt(ctx, randomNonce())
	if err != nil {
		t.Fatal(err)
	}
	if result, err := controller.ActivateDataNode(ctx, meta.AdminContext{ActionID: "public-rf3-activate", Principal: "test", Reason: "实际反向挑战"}, receipt); err != nil || result.Code != meta.CodeApplied {
		t.Fatal(result, err)
	}
	waitServiceOwnedForTest(t, ctx, d)
	key, err := auth.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(key.Discard)
	uid := queue.QueueUID("public-rf3-q")
	clusterResource := meta.Resource{Kind: meta.ResourceCluster, ClusterUID: controller.options.ClusterUID}
	resource := meta.Resource{Kind: meta.ResourceQueue, ClusterUID: controller.options.ClusterUID, QueueUID: uid}
	role := meta.RoleRecord{ID: "public-rf3-user", Revision: 1, Grants: []meta.Grant{{Permission: meta.PermissionClusterInspect, Resource: clusterResource}, {Permission: meta.PermissionCredentialManage, Resource: clusterResource}, {Permission: meta.PermissionQueueInspect, Resource: resource}, {Permission: meta.PermissionQueuePublish, Resource: resource}, {Permission: meta.PermissionQueueConsume, Resource: resource}}}
	if automatic {
		role.Grants = append(role.Grants, meta.Grant{Permission: meta.PermissionClusterMembership, Resource: clusterResource})
	}
	sort.Slice(role.Grants, func(i, j int) bool { return role.Grants[i].Permission < role.Grants[j].Permission })
	p, err = controller.BootstrapSecurity(ctx, meta.BootstrapSecurityInput{Credential: meta.CredentialRecord{ID: meta.KeyID(key.ID()), SecretHash: key.Hash(), Principal: "public-rf3-user", Roles: []meta.RoleID{role.ID}, Status: meta.CredentialActive, Revision: 1, SecurityEpoch: 1}, Role: role})
	if err != nil {
		t.Fatal(err)
	}
	if out := waitMetaOutcome(t, ctx, p.Done); out.Err != nil || out.Result.Code != meta.CodeApplied {
		t.Fatal(out)
	}
	for _, node := range nodes {
		node.serviceDataPausedForTest.Store(false)
	}
	definition := meta.QueueDefinition{UID: uid, Name: string(uid), Revision: 1, Policy: queue.DefaultTaskPolicy(1), RF: 3, LifecycleEpoch: 1, Mode: queue.ModeCreating, Partitions: []queue.PartitionUID{"public-rf3-p"}}
	part := meta.PartitionDefinition{UID: definition.Partitions[0], QueueUID: uid, OwnerGroupUID: "public-rf3-g", PlacementEpoch: 1, State: meta.PartitionCreating}
	for _, i := range sourceNodes {
		part.Replicas = append(part.Replicas, meta.ReplicaPlacement{NodeUID: nodes[i].options.NodeUID, ReplicaID: uint64(31 + i)})
	}
	p, err = controller.ProposeMeta(ctx, meta.Command{Kind: meta.CmdCreateQueue, ClusterUID: controller.options.ClusterUID, MetaGroupUID: controller.options.MetaGroupUID, Admin: &meta.AdminContext{ActionID: "public-rf3-create", Principal: "test", Reason: "AB与D实际RF3"}, CreateQueue: &meta.CreateQueueInput{Definition: definition, Partitions: []meta.PartitionDefinition{part}}})
	if err != nil {
		t.Fatal(err)
	}
	if out := waitMetaOutcome(t, ctx, p.Done); out.Err != nil || out.Result.Code != meta.CodeApplied {
		t.Fatal(out)
	}
	rawKey := key.Reveal()
	newSDK := func(seed int) *sdkclient.Client {
		t.Helper()
		return newPublicOperationSDK(t, publicRuntimeFixture{runtime: nodes[seed], ctx: ctx, apiKey: rawKey, options: options[seed]})
	}
	waitRoute := func(sdk *sdkclient.Client, oldTerm uint64) sdkclient.PartitionRoute {
		t.Helper()
		for {
			q, err := sdk.Admin().DescribeQueue(ctx, sdkclient.QueueRef{UID: string(uid)})
			if err == nil && len(q.Partitions) == 1 && q.Partitions[0].Ready && q.Partitions[0].LeaderTerm > oldTerm {
				return q.Partitions[0]
			}
			select {
			case <-ctx.Done():
				t.Fatal("RF3公共消息路由未恢复", ctx.Err(), err)
			case <-time.After(50 * time.Millisecond):
			}
		}
	}
	sdk := newSDK(3)
	route := waitRoute(sdk, 0)
	exerciseDataSDKMessage(t, ctx, sdk, string(controller.options.ClusterUID), string(uid), string(part.UID), "rf3-before-fault")
	if err := sdk.Close(ctx); err != nil {
		t.Fatal(err)
	}
	failed := -1
	for i, node := range nodes {
		if string(node.options.NodeUID) == route.LeaderNodeUID {
			failed = i
		}
	}
	if failed < 0 {
		t.Fatal("SDK leader不属于实际四节点")
	}
	oldClaim := *nodes[failed].serviceClaim.Load()
	oldRun := nodes[failed].groupForQueuePart(uid, part.UID).runner.Status().RunID
	t.Logf("开始关闭实际leader node=%d", failed)
	if err := nodes[failed].Close(ctx); err != nil {
		t.Fatal(err)
	}
	t.Logf("实际leader已关闭 node=%d", failed)
	seed := 3
	if failed == seed {
		seed = 0
	}
	sdk = newSDK(seed)
	after := waitRoute(sdk, route.LeaderTerm)
	if after.LeaderNodeUID == route.LeaderNodeUID {
		t.Fatal("关闭的消息leader仍被宣称可用")
	}
	exerciseDataSDKMessage(t, ctx, sdk, string(controller.options.ClusterUID), string(uid), string(part.UID), "rf3-with-one-node-down")
	if err := sdk.Close(ctx); err != nil {
		t.Fatal(err)
	}
	nodes[failed] = openDataRuntimeFixture(t, options[failed])
	owned := waitServiceOwnedForTest(t, ctx, nodes[failed])
	if owned.Claim.Instance.ServiceEpoch != oldClaim.Instance.ServiceEpoch+1 {
		t.Fatal("RF3重开未取得严格后继claim")
	}
	nodes[failed].serviceDataPausedForTest.Store(false)
	sdk = newSDK(3)
	waitRoute(sdk, 0)
	exerciseDataSDKMessage(t, ctx, sdk, string(controller.options.ClusterUID), string(uid), string(part.UID), "rf3-after-recovery", func() {
		// 失败后只读本机事实；不重发Publish，不改变原未知结果。
		for i, node := range nodes {
			if node.closing.Load() {
				t.Logf("RF3_RECOVERY_DIAG node=%d closing=true", i)
				continue
			}
			t.Logf("RF3_RECOVERY_DIAG node=%d public_ready=%t data_installed=%t grant_slots=%d refresh_slots=%d", i, node.publicReady(), node.dataAuthorityInstalled.Load(), len(node.dataServiceSlots), len(node.refreshSlots))
			if group := node.groupForQueuePart(uid, part.UID); group != nil {
				t.Logf("RF3_RECOVERY_DIAG node=%d runner=%+v", i, group.runner.Status())
			}
		}
	})
	var floor uint64
	for _, i := range sourceNodes {
		group := nodes[i].groupForQueuePart(uid, part.UID)
		if group == nil {
			continue // 重开副本尚待自身分配worker打开；下面仍须等待它落盘追平。
		}
		if state := group.runner.Status(); state.Commit > floor {
			floor = state.Commit
		}
	}
	for {
		group := nodes[failed].groupForQueuePart(uid, part.UID)
		if group != nil {
			state := group.runner.Status()
			if state.Applied >= floor && state.PersistedIndex >= state.Applied && state.RunID != oldRun && len(state.ConfState.Voters) == 3 {
				break
			}
		}
		select {
		case <-ctx.Done():
			t.Fatal("重开原副本没有实际追平故障后的消息日志", ctx.Err())
		case <-time.After(25 * time.Millisecond):
		}
	}
	if nodes[3].meta.Load() != nil {
		t.Fatal("D在RF3故障恢复后创建了本机Meta")
	}
	// 在真实现存分区上提交准备意图，再经D当前签名Session读取原组来源。
	// D分别作为源成员或尚未承载的目标；此处不执行成员变更。
	currentMeta := nodes[waitPublicDataMetaLeader(t, ctx, nodes)]
	for _, node := range nodes {
		node.replacementPausedForTest.Store(!automatic)
	}
	queueProof, err := currentMeta.ReadMeta(ctx, metastore.Query{Kind: metastore.QueryQueueTopology, QueueUID: uid})
	if err != nil || queueProof.Value.Topology == nil {
		t.Fatal("准备替换缺少当前拓扑", err)
	}
	currentTopology := queueProof.Value.Topology
	nodeProof, err := currentMeta.ReadMeta(ctx, metastore.Query{Kind: metastore.QueryNode, NodeUID: nodes[targetNode].options.NodeUID})
	if err != nil || nodeProof.Value.Node == nil {
		t.Fatal("准备目标C目录缺失", err)
	}
	const prepareAction = meta.ActionID("rf3-join-projection")
	command := meta.Command{Kind: meta.CmdBeginReplicaReplacement, ClusterUID: currentMeta.options.ClusterUID, MetaGroupUID: currentMeta.options.MetaGroupUID, Admin: &meta.AdminContext{ActionID: prepareAction, Principal: "test", Reason: "真实TLS固定原动作准备投影"}, BeginReplicaReplacement: &meta.BeginReplicaReplacementInput{QueueUID: uid, PartitionUID: part.UID, OwnerGroupUID: part.OwnerGroupUID, ExpectedQueueRevision: currentTopology.Definition.Revision, ExpectedLifecycleEpoch: currentTopology.Definition.LifecycleEpoch, ExpectedPlacementEpoch: part.PlacementEpoch, OldNodeUID: nodes[oldNode].options.NodeUID, OldReplicaID: uint64(31 + oldNode), TargetNodeUID: nodes[targetNode].options.NodeUID, ExpectedTargetNodeRevision: nodeProof.Value.Node.Revision, TargetReplicaID: targetReplica, AttemptID: meta.AttemptID{26}}}
	if automatic {
		if offlineOld {
			if err := nodes[oldNode].Close(ctx); err != nil {
				t.Fatal("替换前关闭 C 失败", err)
			}
			// 等候故障后的公共 SDK 路由与真实管理授权，写入依旧只提交原动作一次。
			for {
				leader := nodes[waitPublicDataMetaLeader(t, ctx, nodes)]
				cluster, routeErr := sdk.Admin().DescribeCluster(ctx)
				_, authErr := leader.AuthenticateAPIKeyForUse(rawKey, meta.AuthorityManagement)
				if routeErr == nil && authErr == nil && cluster.MetaLeaderNodeUID == string(leader.options.NodeUID) && cluster.MetaLeaderTerm == leader.MetaStatus().Term {
					break
				}
				select {
				case <-ctx.Done():
					t.Fatal("旧节点离线后管理路由未恢复", ctx.Err(), routeErr, authErr)
				case <-time.After(50 * time.Millisecond):
				}
			}
		}
		in := command.BeginReplicaReplacement
		res, err := sdk.Admin().BeginReplicaReplacement(ctx, sdkclient.ReplicaReplacementInput{Target: sdkclient.QueueTarget{ClusterUID: string(command.ClusterUID), QueueUID: string(in.QueueUID), PartitionUID: string(in.PartitionUID), PlacementEpoch: in.ExpectedPlacementEpoch}, OwnerGroupUID: string(in.OwnerGroupUID), ExpectedQueueRevision: in.ExpectedQueueRevision, ExpectedLifecycleEpoch: in.ExpectedLifecycleEpoch, OldNodeUID: string(in.OldNodeUID), TargetNodeUID: string(in.TargetNodeUID), OldReplicaID: in.OldReplicaID, TargetReplicaID: in.TargetReplicaID, ExpectedTargetNodeRevision: in.ExpectedTargetNodeRevision, AttemptID: in.AttemptID, ActionID: string(prepareAction), Reason: command.Admin.Reason})
		if err != nil || res.Outcome != sdkclient.OutcomeKnownApplied {
			// 权威原操作仅用于定位请求有没有落盘，UNKNOWN 不重放。
			diag, stop := context.WithTimeout(context.Background(), 5*time.Second)
			observed, readErr := sdk.Admin().GetOperation(diag, string(prepareAction))
			stop()
			t.Fatal("SDK 未确认原替换意图", res, err, "原动作权威查询", observed, readErr)
		}
	} else {
		proposal, err := currentMeta.ProposeMeta(ctx, command)
		if err != nil {
			t.Fatal("提交准备意图失败", err)
		}
		if result := waitMetaOutcome(t, ctx, proposal.Done); result.Err != nil || result.Result.Code != meta.CodeApplied {
			t.Fatal("准备意图未持久提交", result)
		}
	}
	proof, err := readReplacementProjection(t, ctx, prepareAction, nodes[3].readOwnDataProof)
	if err != nil || proof.Value.ReplicaJoin == nil || proof.Value.Topology == nil {
		dumpCandidateFailures()
		t.Fatal("实际D TLS缺少原加入投影", err)
	}
	join := proof.Value.ReplicaJoin
	if join.Replacement.ActionID != prepareAction || join.Target.UID != nodes[targetNode].options.NodeUID || len(join.Genesis.Replicas) != 3 || join.Genesis.Replicas[2].ReplicaID != uint64(31+sourceNodes[2]) || join.Validate(*proof.Value.Topology, nodes[3].options.NodeUID) != nil {
		t.Fatal("实际加入投影未绑定原Genesis和目标")
	}
	if automatic {
		waitAutomaticReplicaLearner(t, ctx, nodes, prepareAction, uid, part.UID)
		waitReplacementPublicRoute(t, ctx, sdk, nodes, uid, part.UID)
		exerciseDataSDKMessage(t, ctx, sdk, string(controller.options.ClusterUID), string(uid), string(part.UID), "rf3-after-replacement")
		if offlineOld {
			q, err := sdk.Admin().GetOperation(ctx, string(prepareAction))
			if err != nil || q.Operation == nil || q.Operation.Execution == nil || q.Operation.Execution.Phase != "CLEANUP_PENDING" || q.Operation.Execution.Completed {
				t.Fatal("旧 C 离线时应保留待收敛状态", q, err)
			}
			nodes[oldNode] = openDataRuntimeFixture(t, options[oldNode])
			nodes[oldNode].serviceDataPausedForTest.Store(false)
		}
		waitReplacementFence(t, ctx, nodes[2], sdk, prepareAction, uid, part)
		if err := nodes[2].Close(ctx); err != nil {
			t.Fatal("旧 C 退出失败", err)
		}
		nodes[2] = openDataRuntimeFixture(t, options[2])
		if retired, err := nodes[2].nodeState.isReplicaRetired(partitionScope(string(controller.options.ClusterUID), part)); err != nil || !retired || !nodes[2].MetaStatus().Enabled || nodes[2].groupForQueuePart(uid, part.UID) != nil {
			t.Fatal("C 重开未保留 Meta 或永久封口", retired, err)
		}
		oldRun := nodes[3].groupForQueuePart(uid, part.UID).runner.Status().RunID
		if err := sdk.Close(ctx); err != nil {
			t.Fatal(err)
		}
		if err := nodes[3].Close(ctx); err != nil {
			t.Fatal("目标 D 退出失败", err)
		}
		nodes[3] = openDataRuntimeFixture(t, options[3])
		nodes[3].serviceDataPausedForTest.Store(false)
		resumed := waitReplacementReplicaReopened(t, ctx, nodes[3], uid, part.UID, oldRun)
		if resumed.plan.identity.Join == nil || resumed.plan.identity.Join.OperationID != string(prepareAction) {
			t.Fatal("D 冷重开丢失原出生")
		}
		sdk = newSDK(3)
		waitReplacementPublicRoute(t, ctx, sdk, nodes, uid, part.UID)
		exerciseDataSDKMessage(t, ctx, sdk, string(controller.options.ClusterUID), string(uid), string(part.UID), "rf3-after-target-restart")
		if len(repeatRetired) > 0 && repeatRetired[0] {
			// C 已以原Genesis身份封口并重开；新一代必须使用不同物理ReplicaID和独立目录。
			currentMeta = nodes[waitPublicDataMetaLeader(t, ctx, nodes)]
			current, err := currentMeta.ReadMeta(ctx, metastore.Query{Kind: metastore.QueryQueueTopology, QueueUID: uid})
			if err != nil || current.Value.Topology == nil {
				t.Fatal("第二次替换缺当前Meta拓扑", err)
			}
			cNode, err := currentMeta.ReadMeta(ctx, metastore.Query{Kind: metastore.QueryNode, NodeUID: nodes[2].options.NodeUID})
			if err != nil || cNode.Value.Node == nil {
				t.Fatal("第二次替换缺C节点目录", err)
			}
			currentPart := findPartition(current.Value.Topology.Partitions, part.UID)
			if currentPart == nil || currentPart.PlacementEpoch != 2 || !hasPlacement(currentPart.Replicas, nodes[3].options.NodeUID) || hasPlacement(currentPart.Replicas, nodes[2].options.NodeUID) {
				t.Fatal("第一次替换没有形成AB+D布局", currentPart)
			}
			metaVoters := slices.Clone(currentMeta.MetaStatus().ConfState.Voters)
			if len(metaVoters) != 3 {
				t.Fatal("第二次替换前Meta voter集合无效", metaVoters)
			}
			secondAction := meta.ActionID("rf3-rejoin-retired-c")
			input := sdkclient.ReplicaReplacementInput{Target: sdkclient.QueueTarget{ClusterUID: string(controller.options.ClusterUID), QueueUID: string(uid), PartitionUID: string(part.UID), PlacementEpoch: currentPart.PlacementEpoch}, OwnerGroupUID: string(part.OwnerGroupUID), ExpectedQueueRevision: current.Value.Topology.Definition.Revision, ExpectedLifecycleEpoch: current.Value.Topology.Definition.LifecycleEpoch, OldNodeUID: string(nodes[3].options.NodeUID), OldReplicaID: targetReplica, TargetNodeUID: string(nodes[2].options.NodeUID), TargetReplicaID: 99, ExpectedTargetNodeRevision: cNode.Value.Node.Revision, AttemptID: meta.AttemptID{27}, ActionID: string(secondAction), Reason: "已封口C以新物理副本身份重新加入"}
			// 暂停第二轮执行者，手工控制出生目录创建、冷重开和之后的恢复。
			for _, node := range nodes {
				node.replacementPausedForTest.Store(true)
			}
			secondSDK := newSDK(0)
			if result, err := secondSDK.Admin().BeginReplicaReplacement(ctx, input); err != nil || result.Outcome != sdkclient.OutcomeKnownApplied {
				t.Fatal("第二次替换意图未提交", result, err)
			}
			_ = secondSDK.Close(ctx)
			joinProof, proofErr := readReplacementProjection(t, ctx, secondAction, nodes[2].readOwnDataProof)
			if proofErr != nil || joinProof.Value.ReplicaJoin == nil {
				t.Fatalf("Meta未投影已提交的C新ReplicaID出生来源: proof=%v projection=%+v", proofErr, joinProof.Value.ReplicaJoin)
			}
			planDeadline := time.NewTimer(45 * time.Second)
			planReady := false
			for !planReady {
				_, _, planErr := nodes[2].loadReplicaJoinPlan(ctx, secondAction)
				if planErr == nil {
					planReady = true
					break
				}
				select {
				case <-ctx.Done():
					planDeadline.Stop()
					t.Fatal("C新物理副本尚未取得登记并构建Join plan", planErr, ctx.Err())
				case <-planDeadline.C:
					t.Fatal("C新物理副本在登记后仍不能构建Join plan", planErr)
				case <-time.After(50 * time.Millisecond):
				}
			}
			planDeadline.Stop()
			pendingGroup, err := nodes[2].openReplicaJoin(ctx, secondAction)
			if err != nil || pendingGroup == nil || pendingGroup.plan.identity.ReplicaID != 99 || pendingGroup.plan.identity.Join == nil || pendingGroup.plan.identity.Join.OperationID != string(secondAction) {
				t.Fatal("Meta已授权的pending birth未按C#99受控打开", pendingGroup, err)
			}
			pendingRunID := pendingGroup.runner.Status().RunID
			pendingOperation, operationErr := currentMeta.ReadMeta(ctx, metastore.Query{Kind: metastore.QueryOperation, ActionID: secondAction})
			pendingTopology, topologyErr := currentMeta.ReadMeta(ctx, metastore.Query{Kind: metastore.QueryQueueTopology, QueueUID: uid})
			if operationErr != nil || pendingOperation.Value.Operation == nil || pendingOperation.Value.Operation.Execution == nil || pendingOperation.Value.Operation.Execution.Completed || topologyErr != nil || pendingTopology.Value.Topology == nil {
				t.Fatal("暂停中的pending birth意外完成Meta切换", pendingOperation.Value.Operation, operationErr, pendingTopology.Value.Topology, topologyErr)
			}
			pendingPart := findPartition(pendingTopology.Value.Topology.Partitions, part.UID)
			if pendingPart == nil || pendingPart.PlacementEpoch != 2 || !hasPlacement(pendingPart.Replicas, nodes[3].options.NodeUID) || hasPlacement(pendingPart.Replicas, nodes[2].options.NodeUID) {
				t.Fatal("pending birth冷开前Meta正式placement已经切换", pendingPart)
			}
			if err := nodes[2].Close(ctx); err != nil {
				t.Fatal("Meta正式切换前关闭C pending birth失败", err)
			}
			nodes[2] = openDataRuntimeFixture(t, options[2])
			nodes[2].replacementPausedForTest.Store(true)
			nodes[2].serviceDataPausedForTest.Store(false)
			birthPlanDeadline := time.NewTimer(45 * time.Second)
			for {
				_, _, planErr := nodes[2].loadReplicaJoinPlan(ctx, secondAction)
				if planErr == nil {
					break
				}
				select {
				case <-ctx.Done():
					birthPlanDeadline.Stop()
					t.Fatal("冷开C pending birth未取得当前Claim及原Meta plan", planErr, ctx.Err())
				case <-birthPlanDeadline.C:
					t.Fatal("冷开C pending birth未取得当前Claim及原Meta plan", planErr)
				case <-time.After(50 * time.Millisecond):
				}
			}
			birthPlanDeadline.Stop()
			pendingGroup, err = nodes[2].openReplicaJoin(ctx, secondAction)
			if err != nil || pendingGroup == nil || pendingGroup.plan.identity.ReplicaID != 99 || pendingGroup.runner.Status().RunID == pendingRunID {
				t.Fatal("Meta正式切换前同目录pending birth冷重开失败", pendingGroup, err)
			}
			oldPath := partitionDirectory(nodes[2].options.DataDir, partitionScope(string(controller.options.ClusterUID), part))
			pendingPath := partitionDirectoryForIdentity(nodes[2].options.DataDir, pendingGroup.plan.scope, pendingGroup.plan.identity)
			if pendingPath == oldPath {
				t.Fatal("pending birth冷开复用了旧封口C目录")
			}
			if _, err := os.Stat(oldPath); err != nil {
				t.Fatal("pending birth冷开丢失旧C物理目录", err)
			}
			for _, node := range nodes {
				node.replacementPausedForTest.Store(false)
			}
			deadline := time.NewTimer(45 * time.Second)
			defer deadline.Stop()
			for {
				g := nodes[2].groupForQueuePart(uid, part.UID)
				if g != nil && g.plan.identity.ReplicaID == 99 && g.plan.identity.Join != nil && g.plan.identity.Join.OperationID == string(secondAction) {
					_, record, observeErr := g.runner.ObserveReplicaMembership(ctx, g.plan.joinContract)
					if observeErr == nil && record.Phase == queue.ReplicaMembershipSwitched && g.runner.Status().Completed >= 4 {
						break
					}
				}
				select {
				case <-ctx.Done():
					t.Fatal("C未以新ReplicaID打开join目录", ctx.Err())
				case <-deadline.C:
					p, pe := nodes[2].readOwnDataProof(ctx, metastore.Query{Kind: metastore.QueryOwnReplicaReplacement, ActionID: secondAction}, randomNonce())
					joinPlan, _, joinPlanErr := nodes[2].loadReplicaJoinPlan(ctx, secondAction)
					_, directErr := nodes[2].openReplicaJoin(ctx, secondAction)
					for i, actual := range nodes {
						group := actual.groupForQueuePart(uid, part.UID)
						if group == nil {
							t.Logf("REJOIN_MEMBERSHIP_DIAG node=%d group=absent meta_enabled=%t", i, actual.MetaStatus().Enabled)
							continue
						}
						status := group.runner.Status()
						record := status.Membership
						routing := group.membershipRouting.Load()
						routeOperation := "<nil>"
						routeConfErr := error(nil)
						if routing != nil {
							routeOperation = routing.plan.OperationID
							_, _, routeConfErr = routing.forConfiguration(status.ConfState)
						}
						peerAvailability := make([]bool, 0, 4)
						for _, uid := range []meta.NodeUID{nodes[0].options.NodeUID, nodes[1].options.NodeUID, nodes[2].options.NodeUID, nodes[3].options.NodeUID} {
							_, peerErr := actual.routes.dataPeer(groupRouteScope(group.plan.scope), string(uid))
							peerAvailability = append(peerAvailability, peerErr == nil)
						}
						t.Logf("REJOIN_MEMBERSHIP_DIAG node=%d replica=%d run=%x enabled=%t leader=%t term=%d commit=%d applied=%d persisted=%d snapshot=%d voters=%v learners=%v membership_phase=%d prepared=%+v learner=%+v joint=%+v switched=%+v floor_epoch=%d completed=%d routing_operation=%s routing_conf_error=%v peers_available=%v", i, group.plan.identity.ReplicaID, status.RunID, status.Enabled, status.Leader, status.Term, status.Commit, status.Applied, status.PersistedIndex, status.SnapshotIndex, status.ConfState.Voters, status.ConfState.Learners, record.Phase, record.Prepared, record.Learner, record.Joint, record.Switched, record.Floor.PlacementEpoch, status.Completed, routeOperation, routeConfErr, peerAvailability)
					}
					op, operationErr := currentMeta.ReadMeta(ctx, metastore.Query{Kind: metastore.QueryOperation, ActionID: secondAction})
					if operationErr == nil && op.Value.Operation != nil && op.Value.Operation.Execution != nil {
						t.Logf("REJOIN_OPERATION_DIAG phase=%s revision=%d completed=%t source=%s", op.Value.Operation.Execution.Phase, op.Value.Operation.Execution.Revision, op.Value.Operation.Execution.Completed, op.Value.Operation.Source)
					} else {
						t.Logf("REJOIN_OPERATION_DIAG operation_missing=%t err=%v", op.Value.Operation == nil, operationErr)
					}
					var projectionErr, membershipPlanErr error
					if p.Value.ReplicaJoin != nil && p.Value.Topology != nil {
						projectionErr = p.Value.ReplicaJoin.Validate(*p.Value.Topology, nodes[2].options.NodeUID)
						_, membershipPlanErr = replicaMembershipPlanFromProjection(*p.Value.ReplicaJoin, *p.Value.Topology, nodes[2].options.NodeUID)
					}
					t.Fatalf("C新物理副本加入超时 proof=%v projectionErr=%v membershipPlanErr=%v plan=%+v planErr=%v direct=%v claim=%+v session=%+v target=%+v registered=%t auth=%t", pe, projectionErr, membershipPlanErr, joinPlan, joinPlanErr, directErr, nodes[2].serviceClaim.Load(), p.Value.ServiceSession, p.Value.Node, nodes[2].registered.Load(), nodes[2].authInstalled.Load())
				case <-time.After(50 * time.Millisecond):
				}
			}
			newC := nodes[2].groupForQueuePart(uid, part.UID)
			operationBeforeClose, operationReadErr := currentMeta.ReadMeta(ctx, metastore.Query{Kind: metastore.QueryOperation, ActionID: secondAction})
			topologyBeforeClose, topologyReadErr := currentMeta.ReadMeta(ctx, metastore.Query{Kind: metastore.QueryQueueTopology, QueueUID: uid})
			if operationReadErr == nil && operationBeforeClose.Value.Operation != nil && operationBeforeClose.Value.Operation.Execution != nil {
				t.Logf("REJOIN_BEFORE_COLD_CLOSE operation_phase=%s revision=%d completed=%t", operationBeforeClose.Value.Operation.Execution.Phase, operationBeforeClose.Value.Operation.Execution.Revision, operationBeforeClose.Value.Operation.Execution.Completed)
			} else {
				t.Logf("REJOIN_BEFORE_COLD_CLOSE operation_missing=%t err=%v", operationBeforeClose.Value.Operation == nil, operationReadErr)
			}
			if topologyReadErr == nil && topologyBeforeClose.Value.Topology != nil {
				published := findPartition(topologyBeforeClose.Value.Topology.Partitions, part.UID)
				t.Logf("REJOIN_BEFORE_COLD_CLOSE topology_epoch=%d topology_replicas=%+v", published.PlacementEpoch, published.Replicas)
			} else {
				t.Logf("REJOIN_BEFORE_COLD_CLOSE topology_missing=%t err=%v", topologyBeforeClose.Value.Topology == nil, topologyReadErr)
			}
			oldRunID := newC.runner.Status().RunID
			if err := nodes[2].Close(ctx); err != nil {
				t.Fatal("C新物理副本关闭失败", err)
			}
			nodes[2] = openDataRuntimeFixture(t, options[2])
			nodes[2].serviceDataPausedForTest.Store(false)
			for _, node := range nodes {
				node.replacementPausedForTest.Store(false)
			}
			group := waitReplacementReplicaReopened(t, ctx, nodes[2], uid, part.UID, oldRunID)
			if group.plan.identity.ReplicaID != 99 {
				t.Fatal("重开回退到旧C ReplicaID", group.plan.identity.ReplicaID)
			}
			if retired, err := nodes[2].nodeState.isReplicaRetired(partitionScope(string(controller.options.ClusterUID), part)); err != nil || !retired {
				t.Fatal("C新代次重开清除了旧副本封口marker", retired, err)
			}
			retiredOldPath := partitionDirectory(nodes[2].options.DataDir, partitionScope(string(controller.options.ClusterUID), part))
			retiredNewPath := partitionDirectoryForIdentity(nodes[2].options.DataDir, group.plan.scope, group.plan.identity)
			if retiredOldPath == retiredNewPath {
				t.Fatal("新C复用了旧封口目录")
			}
			if _, err := os.Stat(retiredOldPath); err != nil {
				t.Fatal("旧C封口目录被丢失", err)
			}
			if _, err := os.Stat(retiredNewPath); err != nil {
				t.Fatal("新C副本目录未持久保留", err)
			}
			finalSDK := newSDK(0)
			for {
				q, err := finalSDK.Admin().DescribeQueue(ctx, sdkclient.QueueRef{UID: string(uid)})
				if err == nil && len(q.Partitions) == 1 && q.Partitions[0].Ready && q.Partitions[0].PlacementEpoch == 3 {
					if !slices.Equal(currentMeta.MetaStatus().ConfState.Voters, metaVoters) {
						t.Fatal("两轮数据副本替换改变了Meta voter集合", metaVoters, currentMeta.MetaStatus().ConfState.Voters)
					}
					break
				}
				select {
				case <-ctx.Done():
					t.Fatal("C新代次未接管公共路由", err)
				case <-time.After(75 * time.Millisecond):
				}
			}
			exerciseDataSDKMessage(t, ctx, finalSDK, string(controller.options.ClusterUID), string(uid), string(part.UID), "rf3-after-retired-c-rejoin")
			_ = finalSDK.Close(ctx)
		}
		return
	}
	if unassignedD && (nodes[3].groupForQueuePart(uid, part.UID) != nil || nodes[3].dataAuthorityInstalled.Load()) {
		t.Fatal("读取加入来源提前打开D副本或授予业务资格")
	}
	// 固定Meta中的源成员也须以自己的当前管理Claim读取同一原动作，不能伪装成纯DATA会话。
	for _, source := range sourceNodes {
		sourceProof, err := readReplacementProjection(t, ctx, prepareAction, nodes[source].readOwnDataProof)
		if err != nil || sourceProof.Value.ReplicaJoin == nil || sourceProof.Value.Topology == nil || sourceProof.Value.ReplicaJoin.Validate(*sourceProof.Value.Topology, nodes[source].options.NodeUID) != nil {
			t.Fatal("实际源成员缺少自身原意图线性证明", source, err)
		}
		group := nodes[source].groupForQueuePart(uid, part.UID)
		prepared, gate, err := nodes[source].loadReplicaMembershipPreparation(ctx, prepareAction, group)
		if err != nil || gate == nil || prepared.OperationID != string(prepareAction) || prepared.MetaPlanDigest != join.Replacement.PlanDigest || prepared.GenesisPosition != join.Genesis.Position {
			t.Fatal("实际源不能准备完整成员合同和目标pin", source, err, "registered", nodes[source].registered.Load(), "management_installed", nodes[source].authInstalled.Load(), "data_installed", nodes[source].dataAuthorityInstalled.Load())
		}
		if _, err := nodes[source].routes.dataPeer(groupRouteScope(group.plan.scope), string(join.Replacement.TargetNodeUID)); err == nil {
			t.Fatal("未提交learner便发布目标D为实际成员")
		}
	}
	if unassignedD {
		exerciseReplicaJoinBirth(t, ctx, nodes[3], prepareAction)
		exerciseRuntimeReplicaLearner(t, ctx, nodes, prepareAction, uid, part.UID)
	}
}

func waitPublicDataMetaLeader(t *testing.T, ctx context.Context, nodes []*Runtime) int {
	t.Helper()
	for {
		for i, node := range nodes {
			if status := node.MetaStatus(); status.Enabled && status.Ready && status.Leader {
				return i
			}
		}
		select {
		case <-ctx.Done():
			t.Fatal("没有实际Meta quorum leader", ctx.Err())
		case <-time.After(25 * time.Millisecond):
		}
	}
}
