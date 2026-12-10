package node

import (
	"context"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metaraft"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/raftplane"
)

func TestAuthorizedMetaProposalRejectsUnregisteredBoot(t *testing.T) {
	r := &Runtime{}
	_, err := r.ProposeMetaAuthorized(context.Background(), auth.Session{}, meta.Command{})
	if err == nil {
		t.Fatal("未登记服务实例不应接纳授权Meta提议")
	}
}

func TestAuthorizedNameOnlyMetaQueryUsesQueueWithoutLocalManagedGroup(t *testing.T) {
	network := newProcessNetwork(t, 3)
	runtimes := make([]*Runtime, 3)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	for i := range runtimes {
		options, err := network.startJSON(i).options()
		if err != nil {
			t.Fatalf("节点%d测试Options无效: %v", i, err)
		}
		runtime, err := Open(ctx, options)
		if err != nil {
			t.Fatalf("打开真实Meta/Data runtime%d失败: %v", i, err)
		}
		runtimes[i] = runtime
	}
	t.Cleanup(func() {
		for i := len(runtimes) - 1; i >= 0; i-- {
			if runtimes[i] == nil {
				continue
			}
			closeCtx, closeCancel := context.WithTimeout(context.Background(), 20*time.Second)
			if err := runtimes[i].Close(closeCtx); err != nil {
				t.Errorf("关闭真实Runtime%d失败: %v", i, err)
			}
			closeCancel()
		}
	})

	var leader int
	for {
		found := false
		for i, runtime := range runtimes {
			status := runtime.MetaStatus()
			if status.Enabled && status.Ready && status.Leader && status.LeaderID != 0 {
				leader, found = i, true
				break
			}
		}
		if found {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatalf("三副本Meta未选出leader: %v", ctx.Err())
		case <-time.After(20 * time.Millisecond):
		}
	}
	for {
		ready := true
		for _, runtime := range runtimes {
			if !runtime.registered.Load() {
				ready = false
				continue
			}
			service, readErr := runtime.meta.Load().ReadLocal(ctx, metastore.Query{Kind: metastore.QueryService, Instance: securityInstance(runtime)})
			if readErr != nil || !service.Value.Found || service.Value.Service == nil || service.Value.Service.PublicKey != runtime.sessionSigner.PublicKey() {
				ready = false
			}
		}
		if ready {
			break
		}
		select {
		case <-ctx.Done():
			for i, runtime := range runtimes {
				diagCtx, diagCancel := context.WithTimeout(context.Background(), 2*time.Second)
				status := runtime.MetaStatus()
				node, nodeErr := runtime.meta.Load().ReadLocal(diagCtx, metastore.Query{Kind: metastore.QueryNode, NodeUID: runtime.options.NodeUID})
				service, serviceErr := runtime.meta.Load().ReadLocal(diagCtx, metastore.Query{Kind: metastore.QueryService, Instance: securityInstance(runtime)})
				authorityErr := runtime.refreshAuthority(diagCtx)
				diagCancel()
				t.Logf("节点%d诊断: status=%+v registered=%t authInstalled=%t node=%+v nodeErr=%v service=%+v serviceErr=%v refreshAuthorityErr=%v", i, status, runtime.registered.Load(), runtime.authInstalled.Load(), node.Value.Node, nodeErr, service.Value.Service, serviceErr, authorityErr)
			}
			t.Fatalf("三节点服务登记/初始Authority安装未完成: %v", ctx.Err())
		case <-time.After(20 * time.Millisecond):
		}
	}

	key, err := auth.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	rawKey := key.Reveal()
	if rawKey == "" {
		t.Fatal("测试root凭据未能Reveal")
	}
	defer key.Discard()
	queueUID := queue.QueueUID("meta-only-authorized-queue")
	clusterResource := meta.Resource{Kind: meta.ResourceCluster, ClusterUID: runtimes[0].options.ClusterUID}
	queueResource := meta.Resource{Kind: meta.ResourceQueue, ClusterUID: runtimes[0].options.ClusterUID, QueueUID: queueUID}
	role := meta.RoleRecord{ID: "meta-only-root", Revision: 1, Grants: []meta.Grant{
		{Permission: meta.PermissionClusterConfigure, Resource: clusterResource},
		{Permission: meta.PermissionCredentialManage, Resource: clusterResource},
		{Permission: meta.PermissionQueueInspect, Resource: queueResource},
	}}
	credential := meta.CredentialRecord{ID: meta.KeyID(key.ID()), SecretHash: key.Hash(), Principal: "meta-only-root", Roles: []meta.RoleID{role.ID}, Status: meta.CredentialActive, Revision: 1, SecurityEpoch: 1}
	bootstrap, err := runtimes[leader].ProposeMeta(ctx, meta.Command{Kind: meta.CmdBootstrapSecurity, ClusterUID: runtimes[leader].options.ClusterUID, MetaGroupUID: runtimes[leader].options.MetaGroupUID,
		Admin:             &meta.AdminContext{ActionID: "meta-only-bootstrap", Principal: "system:bootstrap", Reason: "建立metadata-only查询授权", Source: "test"},
		BootstrapSecurity: &meta.BootstrapSecurityInput{Credential: credential, Role: role}})
	if err != nil {
		t.Fatalf("提交安全Bootstrap失败: %v", err)
	}
	if outcome := waitMetaOutcome(t, ctx, bootstrap.Done); outcome.Err != nil || outcome.Result.Code != meta.CodeApplied {
		t.Fatalf("安全Bootstrap失败: %+v", outcome)
	}
	sessions := make([]auth.Session, len(runtimes))
	for {
		ready := true
		for i, runtime := range runtimes {
			if !runtime.authInstalled.Load() {
				ready = false
				continue
			}
			sessions[i], err = runtime.AuthenticateAPIKey(rawKey)
			if err != nil {
				ready = false
			}
		}
		if ready {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatalf("Bootstrap后各节点新session未就绪: %v", ctx.Err())
		case <-time.After(25 * time.Millisecond):
		}
	}
	hostIndex := (leader + 1) % len(runtimes)
	queryIndex := leader
	hostNodeUID := runtimes[hostIndex].options.NodeUID

	definition := meta.QueueDefinition{UID: queueUID, Name: "meta-only-authorized-name", Revision: 1, Policy: queue.DefaultTaskPolicy(1), RF: 1,
		DevelopmentSingleNode: true, LifecycleEpoch: 1, Mode: queue.ModeCreating, Partitions: []queue.PartitionUID{"meta-only-authorized-partition"}}
	partition := meta.PartitionDefinition{UID: definition.Partitions[0], QueueUID: queueUID, OwnerGroupUID: "meta-only-owner", PlacementEpoch: 1, State: meta.PartitionCreating,
		Replicas: []meta.ReplicaPlacement{{NodeUID: hostNodeUID, ReplicaID: 1}}}
	create, err := runtimes[leader].ProposeMetaAuthorized(ctx, sessions[leader], meta.Command{Kind: meta.CmdCreateQueue, ClusterUID: runtimes[leader].options.ClusterUID, MetaGroupUID: runtimes[leader].options.MetaGroupUID,
		Admin:       &meta.AdminContext{ActionID: "meta-only-create-queue", Principal: "ignored-by-owner", Reason: "创建不在查询节点托管的队列", Source: "test"},
		CreateQueue: &meta.CreateQueueInput{Definition: definition, Partitions: []meta.PartitionDefinition{partition}}})
	if err != nil {
		t.Fatalf("授权创建metadata-only队列失败: %v", err)
	}
	if outcome := waitMetaOutcome(t, ctx, create.Done); outcome.Err != nil || outcome.Result.Code != meta.CodeApplied {
		t.Fatalf("metadata-only队列未真实创建: %+v", outcome)
	}
	creating, err := runtimes[leader].ReadMeta(ctx, metastore.Query{Kind: metastore.QueryQueueTopology, QueueUID: queueUID})
	if err != nil || !creating.Value.Found || creating.Value.Topology == nil || creating.Value.Topology.Definition.Mode != queue.ModeCreating || len(creating.Value.Topology.Partitions) != 1 || creating.Value.Topology.Partitions[0].Replicas[0].NodeUID != hostNodeUID {
		t.Fatalf("测试必须持有可读的真实CREATING拓扑和远端分区目标: topology=%+v err=%v", creating.Value.Topology, err)
	}

	queryRuntime := runtimes[queryIndex]
	sessions[queryIndex], err = queryRuntime.AuthenticateAPIKey(rawKey)
	if err != nil {
		t.Fatalf("metadata-only查询前重新认证session失败: %v", err)
	}
	scope := logcodec.Scope{ClusterUID: string(queryRuntime.options.ClusterUID), QueueUID: queueUID, PartitionUID: definition.Partitions[0], OwnerGroupUID: partition.OwnerGroupUID}
	queryRuntime.groupsMu.RLock()
	_, locallyManaged := queryRuntime.groups[scope]
	queryRuntime.groupsMu.RUnlock()
	if locallyManaged {
		t.Fatal("Name-only查询节点不应托管该Queue的Data partition")
	}
	proof, err := queryRuntime.ReadMetaAuthorized(ctx, sessions[queryIndex], metastore.Query{Kind: metastore.QueryQueueName, Name: definition.Name})
	if err != nil || !proof.Value.Found || proof.Value.QueueUID != queueUID {
		t.Fatalf("有QueueInspect权限的真实Name-only查询失败: uid=%q found=%v err=%v", proof.Value.QueueUID, proof.Value.Found, err)
	}
	queryRuntime.resourceMu.Lock()
	_, promoted := queryRuntime.desiredResources[queueUID]
	_, refRetained := queryRuntime.resourceRefs[queueUID]
	queryRuntime.resourceMu.Unlock()
	if !promoted || refRetained {
		t.Fatalf("授权Found结果未从临时引用提升到持续资源: promoted=%t refRetained=%t", promoted, refRetained)
	}
	sessions[leader], err = runtimes[leader].AuthenticateAPIKey(rawKey)
	if err != nil {
		t.Fatalf("建立无权限资源反例前重新认证leader session失败: %v", err)
	}

	// 非授权资源与调用者伪造的同名UID都不能绕过实际Name索引或污染资源集合。
	deniedUID := queue.QueueUID("meta-only-denied-queue")
	deniedDefinition := definition.Clone()
	deniedDefinition.UID, deniedDefinition.Name, deniedDefinition.Partitions = deniedUID, "meta-only-denied-name", []queue.PartitionUID{"meta-only-denied-partition"}
	deniedPartition := partition.Clone()
	deniedPartition.UID, deniedPartition.QueueUID, deniedPartition.OwnerGroupUID = deniedDefinition.Partitions[0], deniedUID, "meta-only-denied-owner"
	deniedPartition.Replicas[0].ReplicaID = 2
	deniedCreate, err := runtimes[leader].ProposeMetaAuthorized(ctx, sessions[leader], meta.Command{Kind: meta.CmdCreateQueue, ClusterUID: runtimes[leader].options.ClusterUID, MetaGroupUID: runtimes[leader].options.MetaGroupUID,
		Admin:       &meta.AdminContext{ActionID: "meta-only-create-denied-queue", Principal: "ignored-by-owner", Reason: "建立无授权资源反例", Source: "test"},
		CreateQueue: &meta.CreateQueueInput{Definition: deniedDefinition, Partitions: []meta.PartitionDefinition{deniedPartition}}})
	if err != nil {
		t.Fatalf("建立无权限队列用于反例失败: %v", err)
	}
	if outcome := waitMetaOutcome(t, ctx, deniedCreate.Done); outcome.Err != nil || outcome.Result.Code != meta.CodeApplied {
		t.Fatalf("无权限反例队列未真实创建: %+v", outcome)
	}
	if _, err = queryRuntime.ReadMetaAuthorized(ctx, sessions[queryIndex], metastore.Query{Kind: metastore.QueryQueueName, Name: deniedDefinition.Name}); err == nil {
		t.Fatal("对无QueueInspect权限队列的Name-only查询应被owner拒绝")
	}
	queryRuntime.resourceMu.Lock()
	_, deniedPromoted := queryRuntime.desiredResources[deniedUID]
	_, deniedRefRetained := queryRuntime.resourceRefs[deniedUID]
	queryRuntime.resourceMu.Unlock()
	if deniedPromoted || deniedRefRetained {
		t.Fatalf("拒绝的Name-only查询污染了资源集合: promoted=%t refRetained=%t", deniedPromoted, deniedRefRetained)
	}

	forged := metastore.Query{Kind: metastore.QueryQueueName, Name: definition.Name, QueueUID: deniedUID}
	if _, err = queryRuntime.ReadMetaAuthorized(ctx, sessions[queryIndex], forged); err == nil {
		t.Fatal("Name-only query不能携带调用者伪造QueueUID")
	}
	queryRuntime.resourceMu.Lock()
	_, deniedPromoted = queryRuntime.desiredResources[deniedUID]
	_, deniedRefRetained = queryRuntime.resourceRefs[deniedUID]
	queryRuntime.resourceMu.Unlock()
	if deniedPromoted || deniedRefRetained {
		t.Fatalf("伪造同名QueueUID污染了资源集合: promoted=%t refRetained=%t", deniedPromoted, deniedRefRetained)
	}
}

func TestRuntimeAuthorizedPublishUsesCurrentPolicyWithoutPendingRollout(t *testing.T) {
	const rolloutAction meta.ActionID = "authorized-e2e-policy-rollout"
	var hookArmed atomic.Bool
	enteredObservation := make(chan struct{}, 1)
	releaseObservation := make(chan struct{})
	securityTestHooks.BeforePolicyObservation = func(_ queue.QueueUID, _ queue.PartitionUID, action meta.ActionID) {
		if action == rolloutAction && hookArmed.Load() {
			select {
			case enteredObservation <- struct{}{}:
			default:
			}
			<-releaseObservation
		}
	}
	t.Cleanup(func() { securityTestHooks.BeforePolicyObservation = nil })
	options := testNodeOptions(t)
	useEphemeralNodeListenAddress(t, &options)
	options.DataDir = shortNodeRoot(t)
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	r, err := Open(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		closeCtx, closeCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer closeCancel()
		if closeErr := r.Close(closeCtx); closeErr != nil {
			t.Errorf("关闭测试Runtime失败: %v", closeErr)
		}
	})
	for !r.MetaStatus().Ready || !r.MetaStatus().Leader {
		select {
		case <-ctx.Done():
			t.Fatalf("Meta未就绪为leader: %v", ctx.Err())
		case <-time.After(10 * time.Millisecond):
		}
	}

	const queueUID queue.QueueUID = "authorized-e2e-queue"
	key, err := auth.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	clusterResource := meta.Resource{Kind: meta.ResourceCluster, ClusterUID: options.ClusterUID}
	queueResource := meta.Resource{Kind: meta.ResourceQueue, ClusterUID: options.ClusterUID, QueueUID: queueUID}
	role := meta.RoleRecord{ID: "root", Revision: 1, Grants: []meta.Grant{
		{Permission: meta.PermissionClusterConfigure, Resource: clusterResource},
		{Permission: meta.PermissionCredentialManage, Resource: clusterResource},
		{Permission: meta.PermissionQueueConfigure, Resource: queueResource},
		{Permission: meta.PermissionQueueConsume, Resource: queueResource},
		{Permission: meta.PermissionQueueInspect, Resource: queueResource},
		{Permission: meta.PermissionQueuePublish, Resource: queueResource},
	}}
	credential := meta.CredentialRecord{ID: meta.KeyID(key.ID()), SecretHash: key.Hash(), Principal: "root", Roles: []meta.RoleID{"root"}, Status: meta.CredentialActive, Revision: 1, SecurityEpoch: 1}
	bootstrap, err := r.ProposeMeta(ctx, meta.Command{Kind: meta.CmdBootstrapSecurity, ClusterUID: options.ClusterUID, MetaGroupUID: options.MetaGroupUID,
		Admin:             &meta.AdminContext{ActionID: "authorized-e2e-bootstrap", Principal: "system:bootstrap", Reason: "验证授权数据owner闭环", Source: "test"},
		BootstrapSecurity: &meta.BootstrapSecurityInput{Credential: credential, Role: role}})
	if err != nil {
		t.Fatal(err)
	}
	if outcome := waitMetaOutcome(t, ctx, bootstrap.Done); outcome.Err != nil || outcome.Result.Code != meta.CodeApplied {
		t.Fatalf("Bootstrap失败: %+v", outcome)
	}
	rawKey := key.Reveal()
	if rawKey == "" {
		t.Fatal("生成的API key未能一次性Reveal")
	}
	var session auth.Session
	for {
		if r.registered.Load() && r.authInstalled.Load() {
			session, err = r.AuthenticateAPIKey(rawKey)
			if err == nil {
				break
			}
		}
		select {
		case <-ctx.Done():
			t.Fatalf("服务实例Authority未安装: registered=%v installed=%v err=%v", r.registered.Load(), r.authInstalled.Load(), err)
		case <-time.After(20 * time.Millisecond):
		}
	}
	const rejectedQueryQueue queue.QueueUID = "unauthorized-unmanaged-queue"
	if _, err = r.ReadMetaAuthorized(ctx, session, metastore.Query{Kind: metastore.QueryQueue, QueueUID: rejectedQueryQueue}); err == nil {
		t.Fatal("未获该队列权限的Meta查询不应成功")
	}
	r.resourceMu.Lock()
	_, rejectedQueryRetained := r.desiredResources[rejectedQueryQueue]
	r.resourceMu.Unlock()
	if rejectedQueryRetained {
		t.Fatal("被拒绝的授权Meta查询污染了永久Authority资源集合")
	}
	r.resourceMu.Lock()
	_, rejectedRefRetained := r.resourceRefs[rejectedQueryQueue]
	r.resourceMu.Unlock()
	if rejectedRefRetained {
		t.Fatal("被拒绝的授权Meta查询未释放临时Authority引用")
	}
	if _, err = r.ReadMetaAuthorized(ctx, auth.Session{}, metastore.Query{Kind: metastore.QueryQueue, QueueUID: rejectedQueryQueue}); err == nil {
		t.Fatal("零Session不能通过Meta读取预检")
	}
	r.resourceMu.Lock()
	_, rejectedRefRetained = r.resourceRefs[rejectedQueryQueue]
	r.resourceMu.Unlock()
	if rejectedRefRetained {
		t.Fatal("零Session请求不应创建临时Authority引用")
	}
	if _, err = r.ReadMetaAuthorized(ctx, session, metastore.Query{Kind: metastore.QueryQueue}); err == nil {
		t.Fatal("错误shape的Meta查询应在资源预留前拒绝")
	}
	r.resourceMu.Lock()
	_, rejectedRefRetained = r.resourceRefs[rejectedQueryQueue]
	r.resourceMu.Unlock()
	if rejectedRefRetained {
		t.Fatal("错误shape请求不应创建临时Authority引用")
	}
	for {
		nodeProof, readErr := r.ReadMeta(ctx, metastore.Query{Kind: metastore.QueryNode, NodeUID: options.NodeUID})
		if readErr == nil && nodeProof.Value.Found && nodeProof.Value.Node != nil && nodeProof.Value.Node.State == meta.NodeActive {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatalf("本机Node未进入ACTIVE: err=%v", readErr)
		case <-time.After(25 * time.Millisecond):
		}
	}

	definition := meta.QueueDefinition{UID: queueUID, Name: "authorized-e2e", Revision: 1, Policy: queue.DefaultTaskPolicy(1), RF: 1,
		DevelopmentSingleNode: true, LifecycleEpoch: 1, Mode: queue.ModeCreating, Partitions: []queue.PartitionUID{"authorized-e2e-part"}}
	part := meta.PartitionDefinition{UID: "authorized-e2e-part", QueueUID: queueUID, OwnerGroupUID: "authorized-e2e-owner", PlacementEpoch: 1, State: meta.PartitionCreating,
		Replicas: []meta.ReplicaPlacement{{NodeUID: options.NodeUID, ReplicaID: 1}}}
	create, err := r.ProposeMetaAuthorized(ctx, session, meta.Command{Kind: meta.CmdCreateQueue, ClusterUID: options.ClusterUID, MetaGroupUID: options.MetaGroupUID,
		Admin:       &meta.AdminContext{ActionID: "authorized-e2e-create-queue", Principal: "ignored-by-owner", Reason: "创建测试队列", Source: "test"},
		CreateQueue: &meta.CreateQueueInput{Definition: definition, Partitions: []meta.PartitionDefinition{part}}})
	if err != nil {
		t.Fatalf("真实Meta owner拒绝授权创建队列: %v", err)
	}
	if outcome := waitMetaOutcome(t, ctx, create.Done); outcome.Err != nil || outcome.Result.Code != meta.CodeApplied {
		t.Fatalf("授权创建队列失败: %+v", outcome)
	}
	var topology *metastore.QueueTopology
	for {
		proof, readErr := r.ReadMeta(ctx, metastore.Query{Kind: metastore.QueryQueueTopology, QueueUID: queueUID})
		if readErr == nil && proof.Value.Found && proof.Value.Topology != nil && proof.Value.Topology.Definition.Mode == queue.ModeActive {
			topology = proof.Value.Topology
			break
		}
		select {
		case <-ctx.Done():
			t.Fatalf("队列创建未收敛到ACTIVE: err=%v", readErr)
		case <-time.After(50 * time.Millisecond):
		}
	}
	if len(topology.Partitions) != 1 {
		t.Fatalf("测试拓扑分区数无效: %d", len(topology.Partitions))
	}
	nameProof, err := r.ReadMetaAuthorized(ctx, session, metastore.Query{Kind: metastore.QueryQueueName, Name: topology.Definition.Name})
	if err != nil || !nameProof.Value.Found || nameProof.Value.QueueUID != queueUID {
		t.Fatalf("Meta-only Name查询应由实际queue UID发现、刷新完整proof并授权: uid=%q found=%v err=%v", nameProof.Value.QueueUID, nameProof.Value.Found, err)
	}
	scope := logcodec.Scope{ClusterUID: string(options.ClusterUID), QueueUID: queueUID, PartitionUID: topology.Partitions[0].UID, OwnerGroupUID: topology.Partitions[0].OwnerGroupUID}
	instance := securityInstance(r)
	claim := r.serviceClaim.Load()
	if claim == nil {
		t.Fatal("当前服务claim未安装")
	}
	currentAuthority, err := r.meta.Load().ReadLocal(ctx, metastore.Query{Kind: metastore.QueryAuthSnapshot, Authority: &metastore.AuthorityQuery{Claim: *claim, Use: meta.AuthorityManagement, Instance: instance, PublicKey: r.sessionSigner.PublicKey(), QueueUIDs: []queue.QueueUID{queueUID}}})
	if err != nil || currentAuthority.Value.AuthSnapshot == nil || currentAuthority.Value.AuthSnapshot.Resources[0].Mode != queue.ModeActive || len(currentAuthority.Value.AuthSnapshot.Resources[0].Bindings) != 1 || currentAuthority.Value.AuthSnapshot.Resources[0].Bindings[0] != (metastore.OwnerBinding{PartitionUID: scope.PartitionUID, OwnerGroupUID: scope.OwnerGroupUID}) {
		t.Fatalf("授权前未证明当前完整Meta资源快照已绑定ACTIVE owner: value=%+v err=%v", currentAuthority.Value.AuthSnapshot, err)
	}
	if err = r.refreshAuthority(ctx); err != nil {
		t.Fatalf("安装覆盖当前ACTIVE owner的完整Authority proof失败: %v", err)
	}
	group, err := r.externalGroup(scope)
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
			t.Fatalf("真实分区owner未就绪为leader: status=%+v", status)
		case <-time.After(20 * time.Millisecond):
		}
	}
	if err = r.reconcilePolicyRollouts(ctx); err != nil {
		t.Fatalf("向真实ACTIVE分区owner安装完整Meta策略proof失败: %v", err)
	}
	if err = r.refreshGates(ctx); err != nil {
		t.Fatalf("刷新真实owner的短期creation/read proof失败: %v", err)
	}
	group.gate.mu.Lock()
	creationProofReady := group.gate.valid && group.gate.runID == group.runner.Status().RunID && group.gate.epoch == group.runner.Status().Epoch && time.Since(group.gate.started) >= 0 && time.Since(group.gate.started) < creationProofTTL
	group.gate.mu.Unlock()
	if !creationProofReady {
		t.Fatal("授权追加前真实owner的短期creation proof未安装")
	}
	assertNodeDataAuthorityReady(t, ctx, r, group)
	// 证明资源投影已在最近完整安装中覆盖该 ACTIVE分区；正常数据热路径
	// 此时继续使用本机有效proof，不应因每条数据命令都额外依赖Meta quorum。
	metaRunner := r.meta.Swap(nil)
	if metaRunner == nil {
		t.Fatal("测试需要先有真实Meta runner")
	}
	metaRestored := false
	restoreMeta := func() {
		if !metaRestored {
			r.meta.Store(metaRunner)
			metaRestored = true
		}
	}
	defer restoreMeta()
	proposal, err := r.ProposeAuthorized(ctx, session, scope, queue.Command{Kind: queue.CmdPublish, QueueUID: queueUID, PartitionUID: scope.PartitionUID,
		Publish: &queue.PublishInput{Envelope: queue.MessageEnvelope{Metadata: queue.EnvelopeMetadata{MessageID: "initial-policy-publish"}, Body: []byte("secured body")}, Policy: topology.Definition.Policy}})
	if err != nil {
		restoreMeta()
		t.Fatalf("完整ACTIVE Authority与当前策略proof安装后单次授权发布失败: %v", err)
	}
	publish, ok := <-proposal.Done
	if !ok || publish.Err != nil || publish.Result.Code != queue.CodeApplied {
		restoreMeta()
		t.Fatalf("使用当前Meta策略的授权Publish失败: %+v", publish)
	}
	body, err := r.ReadBodyAuthorized(ctx, session, scope, publish.Result.EntryID)
	if err != nil || string(body) != "secured body" {
		restoreMeta()
		t.Fatalf("授权敏感正文读取失败: body=%q err=%v", body, err)
	}
	restoreMeta()
	pending, err := r.meta.Load().ReadLocal(ctx, metastore.Query{Kind: metastore.QueryPendingPolicyRollouts})
	if err != nil || len(pending.Value.PendingPolicyRollouts) != 0 {
		t.Fatalf("仅创建初始策略不应生成rollout: pending=%d err=%v", len(pending.Value.PendingPolicyRollouts), err)
	}

	secondKey, err := auth.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	defer secondKey.Discard()
	credentialAction := meta.ActionID("authorized-e2e-create-credential")
	secondCredential := meta.CredentialRecord{ID: meta.KeyID(secondKey.ID()), SecretHash: secondKey.Hash(), Principal: "e2e-second", Roles: []meta.RoleID{"root"}, Status: meta.CredentialActive, Revision: 1, SecurityEpoch: 2}
	securityChange, err := r.ProposeMetaAuthorized(ctx, session, meta.Command{Kind: meta.CmdCreateCredential, ClusterUID: options.ClusterUID, MetaGroupUID: options.MetaGroupUID,
		Admin:            &meta.AdminContext{ActionID: credentialAction, Principal: "ignored-by-owner", Reason: "验证安装覆盖", Source: "test"},
		CreateCredential: &meta.CreateCredentialInput{Credential: secondCredential}})
	if err != nil {
		t.Fatalf("真实Meta owner拒绝授权安全变更: %v", err)
	}
	if outcome := waitMetaOutcome(t, ctx, securityChange.Done); outcome.Err != nil || outcome.Result.Code != meta.CodeApplied {
		t.Fatalf("安全变更失败: %+v", outcome)
	}
	for {
		enforcement, readErr := r.meta.Load().ReadLocal(ctx, metastore.Query{Kind: metastore.QueryEnforcement, ActionID: credentialAction})
		pending, pendingErr := r.meta.Load().ReadLocal(ctx, metastore.Query{Kind: metastore.QueryPendingEnforcements})
		covered := readErr == nil && enforcement.Value.Found && enforcement.Value.Enforcement != nil && len(enforcement.Value.Enforcement.Targets) == 1 && enforcement.Value.Enforcement.Targets[0].Instance.NodeUID == options.NodeUID && enforcement.Value.Enforcement.Targets[0].Installation(meta.AuthorityManagement) != nil
		if covered && pendingErr == nil && len(pending.Value.PendingEnforcements) == 0 {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatalf("安全变更的完整service target尚未ENFORCED: covered=%v pending=%d readErr=%v pendingErr=%v", covered, len(pending.Value.PendingEnforcements), readErr, pendingErr)
		case <-time.After(50 * time.Millisecond):
		}
	}
	for {
		if r.authInstalled.Load() {
			session, err = r.AuthenticateAPIKey(rawKey)
			if err == nil {
				break
			}
		}
		select {
		case <-ctx.Done():
			t.Fatalf("安全变更后新Authority session未就绪: %v", ctx.Err())
		case <-time.After(20 * time.Millisecond):
		}
	}
	statusProof, err := r.ReadEnforcementStatusAuthorized(ctx, session, credentialAction, 1, nil)
	if err != nil || statusProof.Value.EnforcementPage == nil || statusProof.Value.EnforcementPage.Status != meta.WorkflowEnforced || statusProof.Value.EnforcementPage.TargetCount != 1 || statusProof.Value.EnforcementPage.MissingCount != 0 {
		t.Fatalf("授权workflow分页未返回完整enforced裁决: page=%+v err=%v", statusProof.Value.EnforcementPage, err)
	}

	// 用真实单节点Meta/Data owner验证较新定义不能让已缓存但取消未接纳的旧版观察永久滞留。
	currentTopology, err := r.ReadMeta(ctx, metastore.Query{Kind: metastore.QueryQueueTopology, QueueUID: queueUID})
	if err != nil || !currentTopology.Value.Found || currentTopology.Value.Topology == nil {
		t.Fatalf("读取策略更新前完整topology失败: topology=%+v err=%v", currentTopology.Value.Topology, err)
	}
	newPolicy := queue.DefaultTaskPolicy(currentTopology.Value.Topology.Definition.Policy.PolicyVersion + 1)
	hookArmed.Store(true)
	update, err := r.ProposeMetaAuthorized(ctx, session, meta.Command{Kind: meta.CmdUpdateQueuePolicyRollout, ClusterUID: options.ClusterUID, MetaGroupUID: options.MetaGroupUID,
		Admin:                    &meta.AdminContext{ActionID: rolloutAction, Principal: "ignored-by-owner", Reason: "验证策略观察闭环", Source: "test"},
		UpdateQueuePolicyRollout: &meta.UpdateQueuePolicyRolloutInput{QueueUID: queueUID, ExpectedRevision: currentTopology.Value.Topology.Definition.Revision, Policy: newPolicy}})
	if err != nil {
		t.Fatalf("真实Meta owner拒绝授权策略rollout: %v", err)
	}
	if outcome := waitMetaOutcome(t, ctx, update.Done); outcome.Err != nil || outcome.Result.Code != meta.CodeApplied {
		t.Fatalf("策略rollout未提交: %+v", outcome)
	}
	select {
	case <-enteredObservation:
	case <-ctx.Done():
		t.Fatalf("周期策略worker未安装旧版策略并抵达签名观察窗口: %v", ctx.Err())
	}
	// 先取消worker context，再释放观察窗口；proposal因此明确未获接纳，测试不把它误称为UNKNOWN。
	r.externalCancel()
	close(releaseObservation)
	select {
	case <-r.serviceDone:
	case <-ctx.Done():
		t.Fatalf("取消周期安全worker超时: %v", ctx.Err())
	}
	oldRollout, err := r.meta.Load().ReadLocal(ctx, metastore.Query{Kind: metastore.QueryPolicyRollout, ActionID: rolloutAction})
	if err != nil || !oldRollout.Value.Found || oldRollout.Value.PolicyRollout == nil || oldRollout.Value.PolicyRollout.Status() != meta.WorkflowPending {
		t.Fatalf("旧策略rollout应待完整owner观察: record=%+v err=%v", oldRollout.Value.PolicyRollout, err)
	}
	oldKey := string(rolloutAction) + "\x00" + string(topology.Partitions[0].UID)
	r.resourceMu.Lock()
	oldCommand, cached := r.pendingPolicyCommands[oldKey]
	r.resourceMu.Unlock()
	if !cached || oldCommand.RecordPolicyObservation == nil || oldCommand.RecordPolicyObservation.ActionID != rolloutAction {
		t.Fatalf("取消后的旧版本签名观察应按原payload进入待重试缓存: cached=%t command=%+v", cached, oldCommand)
	}
	canonicalOldCommand, err := r.securityControlCommand(raftplane.ControlRequest{Kind: raftplane.ControlRecordPolicyObservation, Observation: oldCommand.RecordPolicyObservation})
	if err != nil || !reflect.DeepEqual(oldCommand, canonicalOldCommand) {
		t.Fatalf("缓存的Meta命令必须与本地/远端typed安全控制规范命令完全一致: cached=%+v canonical=%+v err=%v", oldCommand, canonicalOldCommand, err)
	}
	oldCommand = canonicalOldCommand
	oldObservation := oldCommand.RecordPolicyObservation.Observation
	if oldObservation.MetaReadIndex < oldRollout.Value.PolicyRollout.CommitPosition.Index {
		t.Fatalf("旧签名观察没有覆盖该版本rollout提交位置: observation=%d commit=%d", oldObservation.MetaReadIndex, oldRollout.Value.PolicyRollout.CommitPosition.Index)
	}
	uncertainAction, err := r.meta.Load().ReadLocal(ctx, metastore.Query{Kind: metastore.QueryAction, ActionID: oldCommand.Admin.ActionID})
	if err != nil || uncertainAction.Value.Found {
		t.Fatalf("被取消的观察必须确认没有形成Meta Action: action=%+v err=%v", uncertainAction.Value.Action, err)
	}

	newerAction := meta.ActionID("authorized-e2e-policy-rollout-newer")
	newerTopologyProof, err := r.meta.Load().ReadLocal(ctx, metastore.Query{Kind: metastore.QueryQueueTopology, QueueUID: queueUID})
	if err != nil || newerTopologyProof.Value.Topology == nil {
		t.Fatalf("读取待更新的当前Topology失败: topology=%+v err=%v", newerTopologyProof.Value.Topology, err)
	}
	newerTopology := newerTopologyProof.Value.Topology
	newerPolicy := queue.DefaultTaskPolicy(newerTopology.Definition.Policy.PolicyVersion + 1)
	newerUpdate, err := r.ProposeMeta(ctx, meta.Command{Kind: meta.CmdUpdateQueuePolicyRollout, ClusterUID: options.ClusterUID, MetaGroupUID: options.MetaGroupUID,
		Admin:                    &meta.AdminContext{ActionID: newerAction, Principal: "ignored-by-owner", Reason: "验证旧观察取消后重试", Source: "test"},
		UpdateQueuePolicyRollout: &meta.UpdateQueuePolicyRolloutInput{QueueUID: queueUID, ExpectedRevision: newerTopology.Definition.Revision, Policy: newerPolicy}})
	if err != nil {
		t.Fatalf("真实Meta owner拒绝更新到更高策略版本: %v", err)
	}
	if outcome := waitMetaOutcome(t, ctx, newerUpdate.Done); outcome.Err != nil || outcome.Result.Code != meta.CodeApplied {
		t.Fatalf("更高策略版本未提交: %+v", outcome)
	}
	if err = r.reconcilePolicyRollouts(ctx); err != nil {
		t.Fatalf("真实Data leader应重投旧签名观察并确认当前策略: %v", err)
	}
	oldAfter, err := r.meta.Load().ReadLocal(ctx, metastore.Query{Kind: metastore.QueryPolicyRollout, ActionID: rolloutAction})
	if err != nil || !oldAfter.Value.Found || oldAfter.Value.PolicyRollout == nil || oldAfter.Value.PolicyRollout.Status() != meta.WorkflowConverged || len(oldAfter.Value.PolicyRollout.Targets) != 1 || oldAfter.Value.PolicyRollout.Targets[0].Observation == nil {
		t.Fatalf("新版本提交后旧版签名观察仍须独立重投并收敛，实际record=%+v err=%v", oldAfter.Value.PolicyRollout, err)
	}
	if !reflect.DeepEqual(*oldAfter.Value.PolicyRollout.Targets[0].Observation, oldObservation) {
		t.Fatal("重投旧版本时必须保留签名观察完整payload及其历史MetaReadIndex")
	}
	newerAfter, err := r.meta.Load().ReadLocal(ctx, metastore.Query{Kind: metastore.QueryPolicyRollout, ActionID: newerAction})
	if err != nil || !newerAfter.Value.Found || newerAfter.Value.PolicyRollout == nil || newerAfter.Value.PolicyRollout.Status() != meta.WorkflowConverged || len(newerAfter.Value.PolicyRollout.Targets) != 1 || newerAfter.Value.PolicyRollout.Targets[0].Observation == nil {
		t.Fatalf("当前新版本rollout也须在同次完整协调后收敛: record=%+v err=%v", newerAfter.Value.PolicyRollout, err)
	}
	actionAfter, err := r.meta.Load().ReadLocal(ctx, metastore.Query{Kind: metastore.QueryAction, ActionID: oldCommand.Admin.ActionID})
	if err != nil || !actionAfter.Value.Found || actionAfter.Value.Action == nil {
		t.Fatalf("旧版观察重投后应创建原稳定Action: action=%+v err=%v", actionAfter.Value.Action, err)
	}
	oldFingerprint, err := meta.SecurityFingerprint(oldCommand)
	if err != nil || actionAfter.Value.Action.Fingerprint != oldFingerprint {
		t.Fatalf("旧版重投必须使用缓存原命令payload: actionFingerprint=%x originalFingerprint=%x err=%v", actionAfter.Value.Action.Fingerprint, oldFingerprint, err)
	}
	auditAfter, err := r.meta.Load().ReadLocal(ctx, metastore.Query{Kind: metastore.QueryAudit, AuditSequence: actionAfter.Value.Action.AuditSequence})
	if err != nil || !auditAfter.Value.Found || auditAfter.Value.Audit == nil || auditAfter.Value.Audit.Kind != oldCommand.Kind || auditAfter.Value.Audit.Context != *oldCommand.Admin || auditAfter.Value.Audit.AfterPolicyRollout == nil || !reflect.DeepEqual(auditAfter.Value.Audit.AfterPolicyRollout.Targets[0].Observation, &oldObservation) {
		t.Fatalf("旧签名观察审计必须绑定原命令上下文与完整原回执: audit=%+v err=%v", auditAfter.Value.Audit, err)
	}
	r.resourceMu.Lock()
	_, cachedOK := r.pendingPolicyCommands[oldKey]
	r.resourceMu.Unlock()
	if cachedOK {
		t.Fatal("旧rollout已收敛后原待重试命令应从内存缓存移除")
	}
}

func waitMetaOutcome(t *testing.T, ctx context.Context, done <-chan metaraft.Outcome) metaraft.Outcome {
	t.Helper()
	select {
	case outcome, ok := <-done:
		if !ok {
			t.Fatal("Meta提议结果channel提前关闭")
			return metaraft.Outcome{}
		}
		return outcome
	case <-ctx.Done():
		t.Fatalf("Meta提议等待超时: %v", ctx.Err())
		return metaraft.Outcome{}
	}
}
