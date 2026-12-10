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

func TestRuntimeServiceRetirementFencesRealGrantedTarget(t *testing.T) {
	ctx, controller, subject, admin, grantRequest := ownDataGrantFixture(t)
	ctx, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	granted, err := subject.requestServiceDataGrant(ctx, admin, grantRequest)
	if err != nil || granted.Grant == nil || granted.Result.Code != meta.CodeApplied {
		t.Fatal("真实 DATA grant 未提交", granted.Result, err)
	}
	target := grantRequest.Targets[0]
	if _, err := controller.installLocalServiceCapability(ctx, *granted.Grant, target); err != nil {
		t.Fatal("真实 DATA grant 未安装到承载组", err)
	}
	// 为同一前代会话建立第二个真实 DATA 授权目标，验证退休可逐目标积累证据。
	secondDefinition := meta.QueueDefinition{UID: "retire-q2", Name: "retire-q2", Revision: 1, Policy: queue.DefaultTaskPolicy(1), RF: 1, DevelopmentSingleNode: true, LifecycleEpoch: 1, Mode: queue.ModeCreating, Partitions: []queue.PartitionUID{"retire-p2"}}
	secondPart := meta.PartitionDefinition{UID: "retire-p2", QueueUID: secondDefinition.UID, OwnerGroupUID: "retire-g2", PlacementEpoch: 1, State: meta.PartitionCreating, Replicas: []meta.ReplicaPlacement{{NodeUID: controller.options.NodeUID, ReplicaID: 12}}}
	createSecond := meta.Command{Kind: meta.CmdCreateQueue, ClusterUID: controller.options.ClusterUID, MetaGroupUID: controller.options.MetaGroupUID, Admin: &meta.AdminContext{ActionID: "retire-create-second", Principal: "test", Reason: "退休部分回执测试第二目标"}, CreateQueue: &meta.CreateQueueInput{Definition: secondDefinition, Partitions: []meta.PartitionDefinition{secondPart}}}
	secondProposal, err := controller.ProposeMeta(ctx, createSecond)
	if err != nil {
		t.Fatal("创建第二个真实退休目标失败", err)
	}
	if outcome := waitMetaOutcome(t, ctx, secondProposal.Done); outcome.Err != nil || outcome.Result.Code != meta.CodeApplied {
		t.Fatal("第二目标创建未提交", outcome)
	}
	var secondTopology *metastore.QueueTopology
	for secondTopology == nil {
		proof, readErr := controller.ReadMeta(ctx, metastore.Query{Kind: metastore.QueryQueueTopology, QueueUID: secondDefinition.UID})
		if readErr == nil && proof.Value.Topology != nil && proof.Value.Topology.Definition.Mode == queue.ModeActive && proof.Value.Topology.Partitions[0].State == meta.PartitionActive {
			secondTopology = proof.Value.Topology
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("第二真实分区未完成激活", ctx.Err(), readErr)
		case <-time.After(20 * time.Millisecond):
		}
	}
	secondPlacement := secondTopology.Partitions[0]
	secondDigest, err := meta.ServiceTargetPlacementDigest(secondPlacement)
	if err != nil {
		t.Fatal(err)
	}
	secondTarget := queue.ServiceTarget{ClusterUID: string(controller.options.ClusterUID), MetaGroupUID: string(controller.options.MetaGroupUID), QueueUID: secondDefinition.UID, PartitionUID: secondPart.UID, OwnerGroupUID: secondPart.OwnerGroupUID, LifecycleEpoch: secondTopology.Definition.LifecycleEpoch, PlacementEpoch: secondPlacement.PlacementEpoch, PlacementDigest: secondDigest}
	secondAdmin := meta.AdminContext{ActionID: "retire-grant-second", Principal: "node", Reason: "建立第二个真实退休授权目标"}
	secondGrantInput, err := subject.sessionSigner.SignServiceDataGrant(secondAdmin, meta.GrantServiceDataInput{Claim: grantRequest.Claim, SecurityEpoch: grantRequest.SecurityEpoch, SecurityDigest: grantRequest.SecurityDigest, Targets: []queue.ServiceTarget{secondTarget}, Nonce: randomNonce()})
	if err != nil {
		t.Fatal(err)
	}
	secondGrant, err := subject.requestServiceDataGrant(ctx, secondAdmin, secondGrantInput)
	if err != nil || secondGrant.Grant == nil || secondGrant.Result.Code != meta.CodeApplied {
		t.Fatal("第二真实 DATA grant 未提交", secondGrant.Result, err)
	}
	if _, err := controller.installLocalServiceCapability(ctx, *secondGrant.Grant, secondTarget); err != nil {
		t.Fatal("第二真实 DATA grant 未安装到承载组", err)
	}
	oldClaim := *subject.serviceClaim.Load()
	// 冻结后台退休 worker，使测试能够观察部分回执时的持久 Pending 状态。
	controller.externalSealed.Store(true)
	if err := subject.Close(ctx); err != nil {
		t.Fatal("旧 Runtime 本地封口失败", err)
	}
	current := openDataRuntimeFixture(t, subject.options)
	second := waitServiceOwnedForTest(t, ctx, current)
	if second.Claim.Instance.NodeUID != oldClaim.Instance.NodeUID || second.Claim.Instance.ServiceEpoch != oldClaim.Instance.ServiceEpoch+1 || second.Claim.Instance.BootID == oldClaim.Instance.BootID {
		t.Fatal("同节点没有形成严格后继服务会话", oldClaim, second.Claim)
	}
	defer current.Close(ctx)

	readRetirement := func(kind metastore.QueryKind, required bool) *metastore.ServiceRetirementStatus {
		t.Helper()
		instance := oldClaim.Instance
		if kind == metastore.QueryPendingServiceRetirement {
			instance = meta.ServiceInstanceID{}
		}
		proof, err := controller.ReadMeta(ctx, metastore.Query{Kind: kind, Instance: instance})
		if err != nil || required && proof.Value.ServiceRetirement == nil {
			t.Fatal("读取真实退休进度失败", err)
		}
		return proof.Value.ServiceRetirement
	}
	initial := readRetirement(metastore.QueryServiceRetirement, true)
	if len(initial.Missing) != 2 || initial.Progress.Proven != 0 {
		t.Fatal("后继claim没有冻结精确的未完成授权目标", initial)
	}
	coordinator := controller.serviceClaim.Load()
	if coordinator == nil {
		t.Fatal("缺少当前协调服务claim")
	}
	reconcile := func(status metastore.ServiceRetirementStatus, original queue.ServiceTarget, round uint64) error {
		t.Helper()
		proof, err := controller.readServiceCapabilityMeta(ctx, metastore.Query{Kind: metastore.QueryQueueTopology, QueueUID: original.QueueUID})
		if err != nil {
			return err
		}
		topology := proof.Value.Topology
		if topology == nil {
			return errors.New("缺少当前topology")
		}
		part := findPartition(topology.Partitions, original.PartitionUID)
		if part == nil || len(part.Replicas) != 1 {
			return errors.New("目标placement不是精确RF1")
		}
		placement := part.Replicas[0]
		node := findNode(topology.Nodes, placement.NodeUID)
		if node == nil {
			return errors.New("当前owner缺少目录记录")
		}
		peer, err := controller.trustedTopologyPeer(*node)
		if err != nil {
			return err
		}
		targetControl := original
		targetControl.PlacementEpoch = part.PlacementEpoch
		targetControl.PlacementDigest, err = meta.ServiceTargetPlacementDigest(*part)
		if err != nil {
			return err
		}
		control, err := controller.sessionSigner.SignServiceRetirementControl(meta.ServiceRetirementControl{Coordinator: *coordinator, Subject: status.Record.Subject, Marker: status.Marker, RetirementDigest: status.Record.Digest, OriginalTarget: original, Target: targetControl, Owner: placement.NodeUID, ReplicaID: placement.ReplicaID, BootstrapDigest: controller.options.metaBootstrapDigest(), Nonce: randomNonce()})
		if err != nil {
			return err
		}
		evidence, err := controller.callServiceRetirementTarget(ctx, peer, control)
		if err != nil {
			return err
		}
		result, err := controller.proposeMetaResult(ctx, meta.Command{Kind: meta.CmdRecordServiceRetirement, ClusterUID: coordinator.ClusterUID, MetaGroupUID: coordinator.MetaGroupUID, RecordServiceRetirement: &evidence})
		if err != nil {
			return err
		}
		if result.Code != meta.CodeApplied && result.Code != meta.CodeAlreadyApplied {
			return errors.New("Meta拒绝退休证据")
		}
		return nil
	}
	// 首个目标先安装marker；安装回执本身不得进入Meta完成进度。
	firstErr := reconcile(*initial, target, 0)
	if !errors.Is(firstErr, auth.ErrAuthorityUnavailable) {
		t.Fatalf("首次控制应只安装marker并返回稍后观察状态，实际=%v", firstErr)
	}
	pending := readRetirement(metastore.QueryPendingServiceRetirement, false)
	if pending == nil || len(pending.Missing) != 2 || pending.Progress.Proven != 0 {
		t.Fatal("仅 marker 安装被误算作退休证明", pending)
	}
	if err := reconcile(*pending, target, 1); err != nil {
		t.Fatal("首个目标安装后的真实fresh ReadIndex未能形成证据", err)
	}
	partial := readRetirement(metastore.QueryPendingServiceRetirement, false)
	if partial == nil || len(partial.Missing) != 1 || partial.Progress.Proven != 1 || partial.Missing[0] != secondTarget {
		t.Fatal("单个真实Data proof后未保持精确部分Pending", partial)
	}
	if err := reconcile(*partial, secondTarget, 2); !errors.Is(err, auth.ErrAuthorityUnavailable) {
		t.Fatalf("第二目标首次控制应只安装marker，实际=%v", err)
	}
	partial = readRetirement(metastore.QueryPendingServiceRetirement, false)
	if partial == nil || len(partial.Missing) != 1 || partial.Progress.Proven != 1 {
		t.Fatal("第二目标仅安装marker后退休不得完成", partial)
	}
	if err := reconcile(*partial, secondTarget, 3); err != nil {
		t.Fatal("第二目标安装后的真实fresh ReadIndex未能形成证据", err)
	}
	complete := readRetirement(metastore.QueryServiceRetirement, true)
	if len(complete.Missing) != 0 || complete.Progress.Proven != 2 || complete.Progress.CompletedAt.Index == 0 {
		t.Fatal("真实 Data quorum 证据没有关闭退休闭包", complete)
	}
	oldInstance, err := controller.ReadMeta(ctx, metastore.Query{Kind: metastore.QueryService, Instance: oldClaim.Instance})
	if err != nil || !oldInstance.Value.Found || oldInstance.Value.Service == nil || oldInstance.Value.Service.Stop != nil {
		t.Fatal("退休权限围栏不得伪造真实 Stop", err)
	}
	oldCapability, err := controller.observeLocalServiceCapability(ctx, *granted.Grant, target, [16]byte{0x73})
	if err != nil && !errors.Is(err, auth.ErrAuthorityUnavailable) || err == nil && oldCapability.Current {
		t.Fatal("已退休旧grant仍可取得当前 DATA capability", err)
	}
	if current.authInstalled.Load() || current.dataRenewEnabled.Load() {
		t.Fatal("新claim不能继承前代已安装权限")
	}
	controller.externalSealed.Store(false)
	if err := current.Close(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestRuntimeServiceRetirementRF3PendingUntilDataQuorumReturns(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Second)
	defer cancel()
	network := newProcessNetwork(t, 4)
	nodes := make([]*Runtime, 4)
	for i := range nodes {
		nodes[i] = openDataRuntimeFixture(t, dataRuntimeOptions(t, network, i, 1))
	}
	controller := nodes[0]
	subject := nodes[3]
	for !controller.MetaStatus().Ready {
		select {
		case <-ctx.Done():
			t.Fatal("Meta voter 未就绪", ctx.Err())
		case <-time.After(20 * time.Millisecond):
		}
	}
	activateServiceControllerForTest(t, ctx, controller, controller)
	waitServiceOwnedForTest(t, ctx, controller)
	for i := 1; i < len(nodes); i++ {
		peer := network.peers[i]
		proposal, err := controller.meta.Load().Propose(ctx, meta.Command{Kind: meta.CmdEnrollDataNode, ClusterUID: controller.options.ClusterUID, MetaGroupUID: controller.options.MetaGroupUID, Admin: &meta.AdminContext{ActionID: meta.ActionID("retirement-rf3-enroll-" + peer.NodeUID), Principal: "test", Reason: "RF3退休故障测试"}, EnrollDataNode: &meta.EnrollDataNodeInput{NodeUID: nodes[i].options.NodeUID, Endpoints: meta.EndpointSet{Raft: peer.Endpoint}, Binding: meta.CertificateBinding{SAN: peer.SAN, Fingerprint: peer.Fingerprint}, FaultDomain: peer.FaultDomain}})
		if err != nil {
			t.Fatal("登记RF3节点失败", err)
		}
		if outcome := waitMetaOutcome(t, ctx, proposal.Done); outcome.Err != nil || outcome.Result.Code != meta.CodeApplied {
			t.Fatal("登记RF3节点未提交", outcome)
		}
		receipt, err := nodes[i].localInitReceipt(ctx, randomNonce())
		if err != nil {
			t.Fatal(err)
		}
		if result, err := controller.ActivateDataNode(ctx, meta.AdminContext{ActionID: meta.ActionID("retirement-rf3-activate-" + peer.NodeUID), Principal: "test", Reason: "RF3真实反向挑战"}, receipt); err != nil || result.Code != meta.CodeApplied {
			t.Fatal("激活RF3节点失败", result, err)
		}
		waitServiceOwnedForTest(t, ctx, nodes[i])
		if err := nodes[i].registerService(ctx); err != nil {
			t.Fatal("登记RF3服务会话失败", err)
		}
		// 只有承载该分区的节点需要后台就绪；旧服务主体先完成下方的显式授权。
		if nodes[i] != subject {
			nodes[i].serviceDataPausedForTest.Store(false)
		}
	}
	if err := controller.registerService(ctx); err != nil {
		t.Fatal(err)
	}
	definition := meta.QueueDefinition{UID: "retirement-rf3-q", Name: "retirement-rf3-q", Revision: 1, Policy: queue.DefaultTaskPolicy(1), RF: 3, LifecycleEpoch: 1, Mode: queue.ModeCreating, Partitions: []queue.PartitionUID{"retirement-rf3-p"}}
	part := meta.PartitionDefinition{UID: definition.Partitions[0], QueueUID: definition.UID, OwnerGroupUID: "retirement-rf3-g", PlacementEpoch: 1, State: meta.PartitionCreating}
	for i := 0; i < 3; i++ {
		part.Replicas = append(part.Replicas, meta.ReplicaPlacement{NodeUID: nodes[i].options.NodeUID, ReplicaID: uint64(11 + i)})
	}
	proposal, err := controller.ProposeMeta(ctx, meta.Command{Kind: meta.CmdCreateQueue, ClusterUID: controller.options.ClusterUID, MetaGroupUID: controller.options.MetaGroupUID, Admin: &meta.AdminContext{ActionID: "retirement-rf3-create", Principal: "test", Reason: "真实RF3退休目标"}, CreateQueue: &meta.CreateQueueInput{Definition: definition, Partitions: []meta.PartitionDefinition{part}}})
	if err != nil {
		t.Fatal(err)
	}
	if outcome := waitMetaOutcome(t, ctx, proposal.Done); outcome.Err != nil || outcome.Result.Code != meta.CodeApplied {
		t.Fatal("创建RF3退休目标失败", outcome)
	}
	var topology *metastore.QueueTopology
	for topology == nil || topology.Definition.Mode != queue.ModeActive {
		proof, readErr := controller.ReadMeta(ctx, metastore.Query{Kind: metastore.QueryQueueTopology, QueueUID: definition.UID})
		if readErr == nil && proof.Value.Topology != nil && proof.Value.Topology.Definition.Mode == queue.ModeActive && proof.Value.Topology.Partitions[0].State == meta.PartitionActive {
			topology = proof.Value.Topology
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("RF3目标未激活", ctx.Err(), readErr)
		case <-time.After(25 * time.Millisecond):
		}
	}
	for i := 0; i < 3; i++ {
		g := nodes[i].groupForQueuePart(definition.UID, part.UID)
		if g == nil || len(g.runner.Status().ConfState.Voters) != 3 {
			t.Fatalf("RF3副本未形成真实三voter配置：node=%d group=%v", i, g)
		}
	}
	key, err := auth.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	defer key.Discard()
	queueUID := queue.QueueUID(definition.UID)
	clusterResource := meta.Resource{Kind: meta.ResourceCluster, ClusterUID: controller.options.ClusterUID}
	queueResource := meta.Resource{Kind: meta.ResourceQueue, ClusterUID: controller.options.ClusterUID, QueueUID: queueUID}
	role := meta.RoleRecord{ID: "retirement-rf3-root", Revision: 1, Grants: []meta.Grant{{Permission: meta.PermissionClusterInspect, Resource: clusterResource}, {Permission: meta.PermissionCredentialManage, Resource: clusterResource}, {Permission: meta.PermissionQueueInspect, Resource: queueResource}, {Permission: meta.PermissionQueuePublish, Resource: queueResource}}}
	credential := meta.CredentialRecord{ID: meta.KeyID(key.ID()), SecretHash: key.Hash(), Principal: "retirement-rf3", Roles: []meta.RoleID{role.ID}, Status: meta.CredentialActive, Revision: 1, SecurityEpoch: 1}
	security, err := meta.SecurityContentDigest([]meta.CredentialRecord{credential}, []meta.RoleRecord{role})
	if err != nil {
		t.Fatal(err)
	}
	securityProposal, err := controller.BootstrapSecurity(ctx, meta.BootstrapSecurityInput{Credential: credential, Role: role})
	if err != nil {
		t.Fatal(err)
	}
	if outcome := waitMetaOutcome(t, ctx, securityProposal.Done); outcome.Err != nil || outcome.Result.Code != meta.CodeApplied {
		t.Fatal("Meta安全初始化失败", outcome)
	}
	controller.serviceDataPausedForTest.Store(false)
	oldClaim := *subject.serviceClaim.Load()
	placement := topology.Partitions[0]
	digest, err := meta.ServiceTargetPlacementDigest(placement)
	if err != nil {
		t.Fatal(err)
	}
	target := queue.ServiceTarget{ClusterUID: string(controller.options.ClusterUID), MetaGroupUID: string(controller.options.MetaGroupUID), QueueUID: definition.UID, PartitionUID: part.UID, OwnerGroupUID: part.OwnerGroupUID, LifecycleEpoch: topology.Definition.LifecycleEpoch, PlacementEpoch: placement.PlacementEpoch, PlacementDigest: digest}
	admin := meta.AdminContext{ActionID: "retirement-rf3-grant", Principal: "node", Reason: "真实RF3旧服务grant"}
	grantInput, err := subject.sessionSigner.SignServiceDataGrant(admin, meta.GrantServiceDataInput{Claim: oldClaim, SecurityEpoch: 1, SecurityDigest: security, Targets: []queue.ServiceTarget{target}, Nonce: randomNonce()})
	if err != nil {
		t.Fatal(err)
	}
	granted, err := subject.requestServiceDataGrant(ctx, admin, grantInput)
	if err != nil || granted.Grant == nil || granted.Result.Code != meta.CodeApplied {
		t.Fatal("真实RF3 grant 未提交", granted.Result, err)
	}
	subject.serviceDataPausedForTest.Store(false)
	ownerIndex := -1
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline) && ownerIndex < 0; {
		for i := 0; i < 3; i++ {
			if g := nodes[i].groupForQueuePart(definition.UID, part.UID); g != nil && g.runner.Status().Leader {
				ownerIndex = i
				break
			}
		}
		if ownerIndex < 0 {
			time.Sleep(25 * time.Millisecond)
		}
	}
	if ownerIndex < 0 {
		t.Fatal("RF3目标未选出实际leader")
	}
	if _, err := controller.installServiceCapabilityOn(ctx, nodes[ownerIndex].options.NodeUID, *granted.Grant, target); err != nil {
		t.Fatalf("RF3实际leader未安装真实grant：%v", err)
	}
	scope := logcodec.Scope{ClusterUID: string(controller.options.ClusterUID), QueueUID: queueUID, PartitionUID: part.UID, OwnerGroupUID: part.OwnerGroupUID}
	rawKey := key.Reveal()
	servingOwner := func() (*Runtime, auth.Session) {
		t.Helper()
		waitCtx, waitCancel := context.WithTimeout(ctx, 20*time.Second)
		defer waitCancel()
		for {
			for _, node := range nodes[:3] {
				if processDataTargetReady(node, scope) {
					if session, authErr := node.AuthenticateAPIKeyForUse(rawKey, meta.AuthorityData); authErr == nil {
						return node, session
					}
				}
			}
			select {
			case <-waitCtx.Done():
				t.Fatal("RF3 没有同时具备真实 DATA 授权和策略的服务 leader", waitCtx.Err())
			case <-time.After(25 * time.Millisecond):
			}
		}
	}
	owner, session := servingOwner()
	messageBody := []byte("retained-rf3-message")
	publishProposal, err := owner.ProposeAuthorized(ctx, session, scope, queue.Command{Kind: queue.CmdPublish, QueueUID: queueUID, PartitionUID: part.UID, Publish: &queue.PublishInput{Envelope: queue.MessageEnvelope{Metadata: queue.EnvelopeMetadata{MessageID: "retirement-rf3-before-fault"}, Body: messageBody}, Policy: definition.Policy}})
	if err != nil {
		t.Fatal("故障前真实Runtime.ProposeAuthorized失败", err)
	}
	var publishOutcome partition.Outcome
	select {
	case publishOutcome = <-publishProposal.Done:
	case <-ctx.Done():
		t.Fatal("真实RF3 Publish未完成", ctx.Err())
	}
	if publishOutcome.Err != nil || publishOutcome.Result.Code != queue.CodeApplied {
		t.Fatal("故障前真实Publish未KNOW_APPLIED", publishOutcome)
	}
	retainedEntry := publishOutcome.Result.EntryID
	preFaultBody, err := owner.ReadBodyAuthorized(ctx, session, scope, retainedEntry)
	if err != nil || string(preFaultBody) != string(messageBody) {
		t.Fatal("故障前真实正文读取失败", string(preFaultBody), err)
	}
	// 只隔离两个不托管 Meta 的 DATA voter，保证接管始终由在线 Meta 决定。
	for i := 1; i < 3; i++ {
		network.proxies[i].setBlocked(true)
	}
	if err := subject.Close(ctx); err != nil {
		t.Fatal("旧服务关闭失败", err)
	}
	current := openDataRuntimeFixture(t, subject.options)
	next := waitServiceOwnedForTest(t, ctx, current)
	if next.Claim.Instance.ServiceEpoch != oldClaim.Instance.ServiceEpoch+1 || next.Claim.Instance.BootID == oldClaim.Instance.BootID {
		t.Fatal("RF3恢复测试没有取得严格后继claim", oldClaim, next.Claim)
	}
	readRetirement := func(kind metastore.QueryKind) *metastore.ServiceRetirementStatus {
		t.Helper()
		instance := oldClaim.Instance
		if kind == metastore.QueryPendingServiceRetirement {
			instance = meta.ServiceInstanceID{}
		}
		proof, err := controller.ReadMeta(ctx, metastore.Query{Kind: kind, Instance: instance})
		if err != nil {
			t.Fatal("Meta不能线性读取退休状态", err)
		}
		return proof.Value.ServiceRetirement
	}
	initial := readRetirement(metastore.QueryServiceRetirement)
	if initial == nil || len(initial.Missing) != 1 || initial.Missing[0] != target || initial.Progress.Proven != 0 {
		t.Fatal("缺少精确的RF3待退休目标", initial)
	}
	coordinator := *controller.serviceClaim.Load()
	makeControl := func(status metastore.ServiceRetirementStatus, owner int) meta.ServiceRetirementControl {
		t.Helper()
		return mustSignRetirementControlForTest(t, controller, coordinator, status, target, nodes[owner].options.NodeUID, part.Replicas[owner].ReplicaID)
	}
	if _, err := controller.callServiceRetirementTarget(ctx, network.peers[ownerIndex], makeControl(*initial, ownerIndex)); err == nil {
		t.Fatal("无DATA quorum时退休目标意外返回真实proof")
	}
	stillPending := readRetirement(metastore.QueryPendingServiceRetirement)
	if stillPending == nil || stillPending.Progress.Proven != 0 || len(stillPending.Missing) != 1 {
		t.Fatal("DATA失去多数派时Meta未保留Pending", stillPending)
	}
	service, err := controller.ReadMeta(ctx, metastore.Query{Kind: metastore.QueryService, Instance: oldClaim.Instance})
	if err != nil || service.Value.Service == nil || service.Value.Service.Stop != nil {
		t.Fatal("故障期间Stop应保持为空", service.Value.Service, err)
	}
	for i := 1; i < 3; i++ {
		network.proxies[i].setBlocked(false)
	}
	// 恢复后让实际退休 worker 选出可给出新鲜证明的 DATA leader，并提交原退休目标。
	recovery, stop := context.WithTimeout(ctx, 25*time.Second)
	defer stop()
	for {
		proof, err := controller.ReadMeta(recovery, metastore.Query{Kind: metastore.QueryServiceRetirement, Instance: oldClaim.Instance})
		complete := proof.Value.ServiceRetirement
		if err == nil && complete != nil && len(complete.Missing) == 0 && complete.Progress.Proven == 1 && complete.Progress.CompletedAt.Index != 0 {
			break
		}
		select {
		case <-recovery.Done():
			for _, node := range nodes[1:] {
				if group := node.groupForQueuePart(definition.UID, part.UID); group != nil {
					t.Log(node.options.NodeUID, group.runner.Status())
				}
			}
			t.Fatal("恢复 DATA 多数派后退休 worker 未提交 FENCED", complete, err)
		case <-time.After(100 * time.Millisecond):
		}
	}
	service, err = controller.ReadMeta(ctx, metastore.Query{Kind: metastore.QueryService, Instance: oldClaim.Instance})
	if err != nil || service.Value.Service == nil || service.Value.Service.Stop != nil {
		t.Fatal("RF3退休不得伪造Stop", service.Value.Service, err)
	}
	owner, session = servingOwner()
	postRecoveryBody, bodyErr := owner.ReadBodyAuthorized(ctx, session, scope, retainedEntry)
	if bodyErr != nil || string(postRecoveryBody) != string(messageBody) {
		t.Fatal("RF3恢复后原正文/回执不可读", string(postRecoveryBody), bodyErr)
	}
	action, err := controller.ReadMeta(ctx, metastore.Query{Kind: metastore.QueryAction, ActionID: admin.ActionID})
	if err != nil || action.Value.Action == nil || action.Value.Action.FirstResult.Code != meta.CodeApplied {
		t.Fatal("旧grant原操作历史未保留", action.Value.Action, err)
	}
	if err := current.Close(ctx); err != nil {
		t.Fatal(err)
	}
}

func mustSignRetirementControlForTest(t *testing.T, controller *Runtime, coordinator meta.ServiceClaim, status metastore.ServiceRetirementStatus, target queue.ServiceTarget, owner meta.NodeUID, replicaID uint64) meta.ServiceRetirementControl {
	t.Helper()
	control, err := controller.sessionSigner.SignServiceRetirementControl(meta.ServiceRetirementControl{Coordinator: coordinator, Subject: status.Record.Subject, Marker: status.Marker, RetirementDigest: status.Record.Digest, OriginalTarget: target, Target: target, Owner: owner, ReplicaID: replicaID, BootstrapDigest: controller.options.metaBootstrapDigest(), Nonce: randomNonce()})
	if err != nil {
		t.Fatal("签署RF3退休控制失败", err)
	}
	return control
}
