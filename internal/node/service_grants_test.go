package node

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http/httptrace"
	"reflect"
	"runtime/pprof"
	"sync"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metaraft"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/partition"
	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/raftplane"
	"github.com/dong123444/RivetMQ/internal/storage"
)

func TestDataAuthorityInstallOnlyRetainsUnknownSubmission(t *testing.T) {
	for _, tc := range []struct {
		name    string
		err     error
		pending bool
	}{
		{name: "本地明确拒绝", err: metaraft.ErrNotAdmitted},
		{name: "固定对端明确拒绝", err: raftplane.ErrControlProposalNotAdmitted},
		{name: "固定对端入场容量拒绝", err: raftplane.ErrHandlerCapacity},
		{name: "发送状态不明", err: context.DeadlineExceeded, pending: true},
		{name: "容量错误不覆盖无法确认的接纳结果", err: errors.Join(metaraft.ErrUnknown, raftplane.ErrHandlerCapacity), pending: true},
		{name: "结果不确定优先", err: errors.Join(metaraft.ErrUnknown, metaraft.ErrNotAdmitted), pending: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var command meta.Command
			r := &Runtime{pendingDataAuthorityInstall: &command}
			err := r.completeDataAuthorityInstall(command, meta.Result{}, tc.err)
			if !errors.Is(err, tc.err) || errors.Is(err, metaraft.ErrUnknown) != tc.pending || (r.pendingDataAuthorityInstall != nil) != tc.pending || r.dataAuthorityInstalled.Load() {
				t.Fatalf("安装状态未按接纳事实处理，pending=%v err=%v", r.pendingDataAuthorityInstall != nil, err)
			}
		})
	}
}

func TestLocalServiceCapabilityInstallsMetaGrantAndObserves(t *testing.T) {
	ctx, controller, subject, admin, input := ownDataGrantFixture(t)
	granted, err := subject.requestServiceDataGrant(ctx, admin, input)
	if err != nil || granted.Grant == nil {
		t.Fatal("缺少真实Meta grant", err)
	}
	control, ok := any(controller).(interface {
		installLocalServiceCapability(context.Context, meta.ServiceDataGrant, queue.ServiceTarget) (storage.AppliedServiceCapability, error)
		observeLocalServiceCapability(context.Context, meta.ServiceDataGrant, queue.ServiceTarget, [16]byte) (partition.ServiceCapabilityObservation, error)
	})
	if !ok {
		t.Fatal("缺少Meta来源核验后的本机安装/观察入口")
	}
	target := input.Targets[0]
	applied, err := control.installLocalServiceCapability(ctx, *granted.Grant, target)
	if err != nil || applied.Code != queue.ServiceFenceApplied {
		t.Fatal("真实Meta授权未安装到目标Data组", applied.Code, err)
	}
	observed, err := control.observeLocalServiceCapability(ctx, *granted.Grant, target, [16]byte{90})
	if err != nil || !observed.Current || observed.Nonce != ([16]byte{90}) || observed.Proof.ReadIndex < applied.AppliedPosition.Index || observed.Capability == nil || observed.Capability.Input.GrantActionID != string(admin.ActionID) {
		t.Fatal("目标组未返回安装后的新实际观察", err)
	}
	if subject.authInstalled.Load() || subject.dataRenewEnabled.Load() {
		t.Fatal("目标安装/观察不得代替DATA proof安装")
	}
	forged := granted.Grant.Clone()
	forged.Targets[0].PlacementEpoch++
	forged.Digest, err = meta.ServiceDataGrantDigest(forged)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := control.installLocalServiceCapability(ctx, forged, forged.Targets[0]); err == nil {
		t.Fatal("重算摘要的伪grant被当作Meta来源")
	}
	wrong := target
	wrong.OwnerGroupUID = "foreign"
	if _, err := control.installLocalServiceCapability(ctx, *granted.Grant, wrong); err == nil {
		t.Fatal("grant外target被安装")
	}
	if err := subject.Close(ctx); err != nil {
		t.Fatal(err)
	}
	restarted := openDataRuntimeFixture(t, subject.options)
	waitServiceOwnedForTest(t, ctx, restarted)
	if _, err := control.observeLocalServiceCapability(ctx, *granted.Grant, target, [16]byte{91}); !errors.Is(err, auth.ErrAuthorityUnavailable) {
		t.Fatal("退休claim仍得到当前目标资格观察", err)
	}
}

func ownDataGrantFixture(t *testing.T) (context.Context, *Runtime, *Runtime, meta.AdminContext, meta.GrantServiceDataInput) {
	t.Helper()
	controller, target, receipt := dataActivationFixture(t, false)
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	t.Cleanup(cancel)
	if result, err := controller.ActivateDataNode(ctx, meta.AdminContext{ActionID: "grant-activate", Principal: "test", Reason: "DATA申请前置"}, receipt); err != nil || result.Code != meta.CodeApplied {
		t.Fatal(result, err)
	}
	activateServiceControllerForTest(t, ctx, controller, controller)
	waitServiceOwnedForTest(t, ctx, controller)
	owned := waitServiceOwnedForTest(t, ctx, target)
	role := meta.RoleRecord{ID: "root", Revision: 1, Grants: []meta.Grant{{Permission: meta.PermissionCredentialManage, Resource: meta.Resource{Kind: meta.ResourceCluster, ClusterUID: controller.options.ClusterUID}}}}
	credential := meta.CredentialRecord{ID: "00000000000000000000000000000001", SecretHash: [32]byte{1}, Principal: "test", Roles: []meta.RoleID{"root"}, Status: meta.CredentialActive, Revision: 1, SecurityEpoch: 1}
	proposal, err := controller.BootstrapSecurity(ctx, meta.BootstrapSecurityInput{Credential: credential, Role: role})
	if err != nil {
		t.Fatal(err)
	}
	if outcome := waitMetaOutcome(t, ctx, proposal.Done); outcome.Err != nil || outcome.Result.Code != meta.CodeApplied {
		t.Fatal(outcome)
	}
	if err := target.registerService(ctx); err != nil {
		t.Fatal(err)
	}
	definition := meta.QueueDefinition{UID: "grant-q", Name: "grant-q", Revision: 1, Policy: queue.DefaultTaskPolicy(1), RF: 1, DevelopmentSingleNode: true, LifecycleEpoch: 1, Mode: queue.ModeCreating, Partitions: []queue.PartitionUID{"grant-p"}}
	part := meta.PartitionDefinition{UID: "grant-p", QueueUID: definition.UID, OwnerGroupUID: "grant-g", PlacementEpoch: 1, State: meta.PartitionCreating, Replicas: []meta.ReplicaPlacement{{NodeUID: controller.options.NodeUID, ReplicaID: 11}}}
	command := meta.Command{Kind: meta.CmdCreateQueue, ClusterUID: controller.options.ClusterUID, MetaGroupUID: controller.options.MetaGroupUID, Admin: &meta.AdminContext{ActionID: "grant-create", Principal: "test", Reason: "真实分区目标"}, CreateQueue: &meta.CreateQueueInput{Definition: definition, Partitions: []meta.PartitionDefinition{part}}}
	proposal, err = controller.ProposeMeta(ctx, command)
	if err != nil {
		t.Fatal(err)
	}
	if outcome := waitMetaOutcome(t, ctx, proposal.Done); outcome.Err != nil || outcome.Result.Code != meta.CodeApplied {
		t.Fatal(outcome)
	}
	var topology *metastore.QueueTopology
	for {
		proof, err := controller.ReadMeta(ctx, metastore.Query{Kind: metastore.QueryQueueTopology, QueueUID: definition.UID})
		if err != nil {
			t.Fatal(err)
		}
		if proof.Value.Topology != nil && proof.Value.Topology.Definition.Mode == queue.ModeActive && proof.Value.Topology.Partitions[0].State == meta.PartitionActive {
			topology = proof.Value.Topology
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("真实RF1分区创建未完成", ctx.Err())
		case <-time.After(20 * time.Millisecond):
		}
	}
	digest, err := meta.ServiceTargetPlacementDigest(topology.Partitions[0])
	if err != nil {
		t.Fatal(err)
	}
	security, err := meta.SecurityContentDigest([]meta.CredentialRecord{credential}, []meta.RoleRecord{role})
	if err != nil {
		t.Fatal(err)
	}
	admin := meta.AdminContext{ActionID: "own-data-grant", Principal: "node", Reason: "申请真实目标"}
	input := meta.GrantServiceDataInput{Claim: owned.Claim, SecurityEpoch: 1, SecurityDigest: security, Nonce: [16]byte{89}, Targets: []queue.ServiceTarget{{ClusterUID: string(controller.options.ClusterUID), MetaGroupUID: string(controller.options.MetaGroupUID), QueueUID: definition.UID, PartitionUID: part.UID, OwnerGroupUID: part.OwnerGroupUID, LifecycleEpoch: topology.Definition.LifecycleEpoch, PlacementEpoch: topology.Partitions[0].PlacementEpoch, PlacementDigest: digest}}}
	input, err = target.sessionSigner.SignServiceDataGrant(admin, input)
	if err != nil {
		t.Fatal(err)
	}
	return ctx, controller, target, admin, input
}

func TestOwnDataGrantCanceledBeforeProposalLeavesNoAction(t *testing.T) {
	ctx, controller, subject, admin, input := ownDataGrantFixture(t)
	directory, err := controller.ReadMeta(ctx, metastore.Query{Kind: metastore.QueryClusterNodes})
	if err != nil || !directory.Value.Found {
		t.Fatal("缺少当前 Meta 目录", err)
	}
	index := directoryNodeIndex(directory.Value, subject.options.NodeUID)
	if index < 0 {
		t.Fatal("申请节点未在当前目录")
	}
	canceled, stop := context.WithCancel(ctx)
	stop()
	request := raftplane.ServiceLifecycleRequest{Admin: admin, Grant: &input}
	err = controller.commitOwnServiceDataGrant(canceled, request, directory.Value, index)
	if !errors.Is(err, raftplane.ErrOwnGrantNotAdmitted) || !errors.Is(err, context.Canceled) || errors.Is(err, metaraft.ErrUnknown) {
		t.Fatal("接纳前取消被当成未决写入", err)
	}
	if result, err := subject.readServiceDataGrantResult(ctx, admin, input); err != nil || result.Found {
		t.Fatal("接纳前拒绝留下了可查询的授权动作", result, err)
	}
	if plan, err := subject.reconcileOwnDataGrant(ctx, []queue.QueueUID{input.Targets[0].QueueUID}); err != nil || plan == nil || plan.Claim != input.Claim || plan.ActionID == admin.ActionID {
		t.Fatal("确认未接纳后不能从当前权威计划建立新授权", err)
	}
}

func TestOwnDataGrantOverTLSCommitsOriginalAudit(t *testing.T) {
	ctx, controller, target, admin, input := ownDataGrantFixture(t)
	request := raftplane.ServiceLifecycleRequest{Kind: raftplane.ServiceLifecycleOwnGrant, Admin: admin, Grant: &input, Bootstrap: raftplane.BootstrapRequest{ClusterUID: string(target.options.ClusterUID), MetaGroupUID: string(target.options.MetaGroupUID), FromNodeUID: string(target.options.NodeUID), ToNodeUID: string(controller.options.NodeUID), ControllerReplicaID: localMetaReplica(controller.options), FromBootID: target.bootID, Nonce: input.Nonce, MetaBootstrapDigest: target.options.metaBootstrapDigest()}}
	response, err := target.client.ServiceLifecycle(ctx, request)
	if err != nil || response.ActionProof == nil || !response.ActionProof.Value.Found || response.GrantProof == nil || response.GrantProof.Value.Audit == nil || response.ActionProof.Value.Action.FirstResult.Code != meta.CodeApplied {
		t.Fatal("真实TLS自身grant未形成原Action与审计", err)
	}
	if target.dataGate.Load() == nil || target.authInstalled.Load() || target.dataRenewEnabled.Load() {
		t.Fatal("提交grant不能冒充DATA proof安装或业务资格")
	}
	confirmed, err := target.readServiceDataGrantResult(ctx, admin, input)
	if err != nil || !confirmed.Found || confirmed.Grant == nil || confirmed.Result != response.ActionProof.Value.Action.FirstResult || confirmed.Grant.Position != confirmed.Result.AppliedPosition {
		t.Fatal("节点只读确认未恢复原提交grant", confirmed.Result, err)
	}
	if replayed, err := target.requestServiceDataGrant(ctx, admin, input); err != nil || !reflect.DeepEqual(replayed.Grant, confirmed.Grant) || replayed.Result != confirmed.Result {
		t.Fatal("显式同请求确认改写首次结果", err)
	}
	absentAdmin := admin
	absentAdmin.ActionID = "own-grant-read-only-absent"
	absent, err := target.sessionSigner.SignServiceDataGrant(absentAdmin, input)
	if err != nil {
		t.Fatal(err)
	}
	if result, err := target.readServiceDataGrantResult(ctx, absentAdmin, absent); err != nil || result.Found || result.Grant != nil {
		t.Fatal("只读查无不应发送申请", result.Result, err)
	}
	peer, _ := controller.trustedPeer(string(controller.options.NodeUID))
	if _, err := controller.HandleServiceLifecycle(ctx, peer, request); err == nil {
		t.Fatal("另一实际TLS主体可替D申请授权")
	}
}

func TestOwnDataGrantRejectsInvalidAndStaleRequests(t *testing.T) {
	ctx, controller, target, admin, input := ownDataGrantFixture(t)
	invalid := input.Clone()
	invalid.Signature[0] ^= 1
	if _, err := target.requestServiceDataGrant(ctx, admin, invalid); !errors.Is(err, auth.ErrPermissionDenied) {
		t.Fatal("错误签名未在发送前拒绝", err)
	}
	if proof, err := controller.ReadMeta(ctx, metastore.Query{Kind: metastore.QueryAction, ActionID: admin.ActionID}); err != nil || proof.Value.Found {
		t.Fatal("错误签名仍产生原Action", err)
	}
	for _, field := range []string{"security", "placement"} {
		bad := input.Clone()
		changedAdmin := admin
		changedAdmin.ActionID = meta.ActionID("own-grant-stale-" + field)
		if field == "security" {
			bad.SecurityEpoch++
		} else {
			bad.Targets[0].PlacementEpoch++
		}
		bad, err := target.sessionSigner.SignServiceDataGrant(changedAdmin, bad)
		if err != nil {
			t.Fatal(err)
		}
		result, err := target.requestServiceDataGrant(ctx, changedAdmin, bad)
		if err != nil || !result.Found || result.Result.Code != meta.CodeStaleFence || result.Grant != nil {
			t.Fatal("过时安全/目标输入未由Meta确定拒绝", result.Result, err)
		}
	}
	target.dataServiceSlots <- struct{}{}
	_, err := target.readServiceDataGrantResult(ctx, admin, input)
	<-target.dataServiceSlots
	if !errors.Is(err, auth.ErrResourceLimit) {
		t.Fatal("自身grant未共享受控在途预算", err)
	}
}

func TestOwnDataGrantHistoryAfterDataRestart(t *testing.T) {
	ctx, _, target, admin, input := ownDataGrantFixture(t)
	first, err := target.requestServiceDataGrant(ctx, admin, input)
	if err != nil || first.Grant == nil || first.Result.Code != meta.CodeApplied {
		t.Fatal(first.Result, err)
	}
	if err := target.Close(ctx); err != nil {
		t.Fatal(err)
	}
	restarted := openDataRuntimeFixture(t, target.options)
	owned := waitServiceOwnedForTest(t, ctx, restarted)
	if owned.Claim.Instance.ServiceEpoch != input.Claim.Instance.ServiceEpoch+1 {
		t.Fatal("新Boot未建立真实后继Claim")
	}
	previous, err := restarted.readServiceDataGrantResult(ctx, admin, input)
	if err != nil || previous.Result != first.Result || !reflect.DeepEqual(previous.Grant, first.Grant) {
		t.Fatal("新Boot不能只读确认旧签名grant", previous.Result, err)
	}
	if _, err := restarted.requestServiceDataGrant(ctx, admin, input); !errors.Is(err, auth.ErrAuthorityUnavailable) {
		t.Fatal("新Boot重发了旧Boot授权写入", err)
	}
	if restarted.registered.Load() || restarted.authInstalled.Load() || restarted.dataRenewEnabled.Load() {
		t.Fatal("历史grant查询恢复了当前服务权限")
	}
}

func TestRemoteServiceCapabilityControlExists(t *testing.T) {
	ctx, controller, subject, admin, input := ownDataGrantFixture(t)
	granted, err := subject.requestServiceDataGrant(ctx, admin, input)
	if err != nil || granted.Grant == nil {
		t.Fatal(err)
	}
	control, ok := any(controller).(interface {
		installServiceCapabilityOn(context.Context, meta.NodeUID, meta.ServiceDataGrant, queue.ServiceTarget) (storage.AppliedServiceCapability, error)
	})
	if !ok {
		t.Fatal("缺少绑定目标节点的单次capability控制入口")
	}
	if err := controller.registerService(ctx); err != nil {
		t.Fatal(err)
	}
	applied, err := control.installServiceCapabilityOn(ctx, controller.options.NodeUID, *granted.Grant, input.Targets[0])
	if err != nil || applied.Code != queue.ServiceFenceApplied {
		t.Fatal(applied.Code, err)
	}
	observed, err := controller.observeServiceCapabilityOn(ctx, controller.options.NodeUID, *granted.Grant, input.Targets[0])
	if err != nil || meta.VerifyServiceTargetObservation(observed) != nil {
		t.Fatal("本机协议观察失败", err)
	}
	oldClaim := *controller.serviceClaim.Load()
	oldControl, err := controller.sessionSigner.SignServiceTargetControl(meta.ServiceTargetControl{Kind: meta.ServiceTargetObserve, Coordinator: oldClaim, Grant: *granted.Grant, Target: input.Targets[0], Owner: controller.options.NodeUID, OwnerReplicaID: 11, BootstrapDigest: controller.options.metaBootstrapDigest(), Nonce: [16]byte{94}})
	if err != nil {
		t.Fatal(err)
	}
	if err := controller.Close(ctx); err != nil {
		t.Fatal(err)
	}
	restarted := openDataRuntimeFixture(t, controller.options)
	waitServiceOwnedForTest(t, ctx, restarted)
	if err := restarted.registerService(ctx); err != nil {
		t.Fatal(err)
	}
	if err := restarted.validateTargetControlClaim(ctx, observed.Reporter, nil, meta.NodeRoleData); !errors.Is(err, auth.ErrAuthorityUnavailable) {
		t.Fatal("旧报告者仍被当作当前Meta身份", err)
	}
	request := raftplane.ServiceLifecycleRequest{Kind: oldControl.Kind, Control: &oldControl, Bootstrap: raftplane.BootstrapRequest{ClusterUID: string(restarted.options.ClusterUID), MetaGroupUID: string(restarted.options.MetaGroupUID), FromNodeUID: string(restarted.options.NodeUID), ToNodeUID: string(restarted.options.NodeUID), ControllerReplicaID: localMetaReplica(restarted.options), FromBootID: oldClaim.Instance.BootID, Nonce: oldControl.Nonce, MetaBootstrapDigest: oldControl.BootstrapDigest}}
	peer, _ := restarted.trustedPeer(string(restarted.options.NodeUID))
	if _, err := restarted.HandleServiceLifecycle(ctx, peer, request); !errors.Is(err, auth.ErrAuthorityUnavailable) {
		t.Fatal("旧Boot持钥控制请求仍取得资格", err)
	}
	group := restarted.groupForQueuePart(input.Targets[0].QueueUID, input.Targets[0].PartitionUID)
	for group == nil && ctx.Err() == nil {
		time.Sleep(20 * time.Millisecond)
		group = restarted.groupForQueuePart(input.Targets[0].QueueUID, input.Targets[0].PartitionUID)
	}
	if group == nil {
		t.Fatal("重启未恢复真实Data组")
	}
	for !group.runner.Status().Ready && ctx.Err() == nil {
		time.Sleep(20 * time.Millisecond)
	}
	after, err := restarted.observeServiceCapabilityOn(ctx, restarted.options.NodeUID, *granted.Grant, input.Targets[0])
	if err != nil || after.Capability != observed.Capability || after.Fence != observed.Fence || after.RunID == observed.RunID || after.Reporter == observed.Reporter {
		t.Fatal("WAL重开改变head或复用旧报告者/Run", err)
	}
	if err := restarted.validateTargetControlClaim(ctx, input.Claim, nil, meta.NodeRoleController); !errors.Is(err, auth.ErrAuthorityUnavailable) {
		t.Fatal("DATA-only subject被当作协调角色", err)
	}
	if err := subject.Close(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestRemoteServiceCapabilityThreeIdentitiesOverTLS(t *testing.T) {
	ctx, nodes, leader, credential, role := serviceControlClusterForTest(t)
	definition := meta.QueueDefinition{UID: "remote-q", Name: "remote-q", Revision: 1, Policy: queue.DefaultTaskPolicy(1), RF: 3, LifecycleEpoch: 1, Mode: queue.ModeCreating, Partitions: []queue.PartitionUID{"remote-p"}}
	part := meta.PartitionDefinition{UID: "remote-p", QueueUID: definition.UID, OwnerGroupUID: "remote-g", PlacementEpoch: 1, State: meta.PartitionCreating, Replicas: []meta.ReplicaPlacement{{NodeUID: nodes[0].options.NodeUID, ReplicaID: 11}, {NodeUID: nodes[1].options.NodeUID, ReplicaID: 12}, {NodeUID: nodes[2].options.NodeUID, ReplicaID: 13}}}
	proposal, err := leader.ProposeMeta(ctx, meta.Command{Kind: meta.CmdCreateQueue, ClusterUID: leader.options.ClusterUID, MetaGroupUID: leader.options.MetaGroupUID, Admin: &meta.AdminContext{ActionID: "remote-create", Principal: "test", Reason: "跨节点控制的真实目标"}, CreateQueue: &meta.CreateQueueInput{Definition: definition, Partitions: []meta.PartitionDefinition{part}}})
	if err != nil {
		t.Fatal(err)
	}
	if out := waitMetaOutcome(t, ctx, proposal.Done); out.Err != nil || out.Result.Code != meta.CodeApplied {
		t.Fatal(out)
	}
	var topology *metastore.QueueTopology
	for ctx.Err() == nil {
		proof, err := leader.ReadMeta(ctx, metastore.Query{Kind: metastore.QueryQueueTopology, QueueUID: definition.UID})
		if err != nil {
			t.Fatal(err)
		}
		if proof.Value.Topology != nil && proof.Value.Topology.Definition.Mode == queue.ModeActive {
			topology = proof.Value.Topology
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if topology == nil {
		t.Fatal("真实目标未创建")
	}
	var owner, coordinator, subject *Runtime
	var ownerReplica uint64
	for owner == nil && ctx.Err() == nil {
		for _, r := range nodes {
			g := r.groupForQueuePart(definition.UID, part.UID)
			if g != nil && g.runner.Status().Ready && g.runner.Status().Leader {
				owner, ownerReplica = r, g.plan.identity.ReplicaID
				break
			}
		}
		if owner == nil {
			time.Sleep(20 * time.Millisecond)
		}
	}
	if owner == nil {
		t.Fatal("RF3 Data组未形成实际leader")
	}
	for _, r := range nodes {
		if r != owner {
			if coordinator == nil {
				coordinator = r
			} else {
				subject = r
			}
		}
	}
	placement, err := meta.ServiceTargetPlacementDigest(topology.Partitions[0])
	if err != nil {
		t.Fatal(err)
	}
	security, err := meta.SecurityContentDigest([]meta.CredentialRecord{credential}, []meta.RoleRecord{role})
	if err != nil {
		t.Fatal(err)
	}
	target := queue.ServiceTarget{ClusterUID: string(leader.options.ClusterUID), MetaGroupUID: string(leader.options.MetaGroupUID), QueueUID: definition.UID, PartitionUID: part.UID, OwnerGroupUID: part.OwnerGroupUID, LifecycleEpoch: 1, PlacementEpoch: 1, PlacementDigest: placement}
	admin := meta.AdminContext{ActionID: "remote-grant", Principal: "node", Reason: "subject与协调者和owner分别持钥"}
	input, err := subject.sessionSigner.SignServiceDataGrant(admin, meta.GrantServiceDataInput{Claim: *subject.serviceClaim.Load(), SecurityEpoch: 1, SecurityDigest: security, Targets: []queue.ServiceTarget{target}, Nonce: [16]byte{71}})
	if err != nil {
		t.Fatal(err)
	}
	granted, err := subject.requestServiceDataGrant(ctx, admin, input)
	if err != nil || granted.Grant == nil {
		t.Fatal("真实grant提交失败", err)
	}
	// 目标尚未安装capability时，也能只读探测leader；探测不得替代资格观察。
	for _, candidate := range []*Runtime{owner, coordinator} {
		response, err := coordinator.callTargetCapabilityControl(ctx, candidate.options.NodeUID, *granted.Grant, target, meta.ServiceTargetProbeKind)
		if err != nil || response.TargetProbe == nil || meta.VerifyServiceTargetProbe(*response.TargetProbe) != nil || response.TargetProbe.Reporter.Instance.NodeUID != candidate.options.NodeUID || response.TargetProbe.Leader != (candidate == owner) || response.TargetObservation != nil || response.CapabilityInstalled != nil {
			t.Fatal("真实目标路由探测身份或leader事实不符", err)
		}
	}
	if _, err := coordinator.observeServiceCapabilityOn(ctx, owner.options.NodeUID, *granted.Grant, target); err == nil {
		t.Fatal("仅路由探测便形成资格观察")
	}
	var traceMu sync.Mutex
	var traceEvents []string
	traceStarted := time.Now()
	trace := func(event string) {
		traceMu.Lock()
		defer traceMu.Unlock()
		if len(traceEvents) < 256 {
			traceEvents = append(traceEvents, fmt.Sprintf("%s %s", time.Since(traceStarted), event))
		}
	}
	traced := httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
		GetConn: func(address string) { trace("get-connection " + address) },
		GotConn: func(info httptrace.GotConnInfo) {
			trace(fmt.Sprintf("got-connection reused=%v idle=%v", info.Reused, info.WasIdle))
		},
		WroteRequest:         func(info httptrace.WroteRequestInfo) { trace(fmt.Sprintf("wrote-request err=%v", info.Err)) },
		GotFirstResponseByte: func() { trace("response-first-byte") },
	})
	applied, err := coordinator.installServiceCapabilityOn(traced, owner.options.NodeUID, *granted.Grant, target)
	if err != nil || applied.Code != queue.ServiceFenceApplied {
		traceMu.Lock()
		t.Log("安装失败HTTP分段", append([]string(nil), traceEvents...))
		traceMu.Unlock()
		var stacks bytes.Buffer
		_ = pprof.Lookup("goroutine").WriteTo(&stacks, 2)
		t.Log("安装失败当时goroutine事实", stacks.String())
		current := coordinator.serviceClaim.Load()
		t.Log("安装前置当前协调者校验", coordinator.validateTargetControlClaim(ctx, *current, nil, meta.NodeRoleController))
		replica, configuration, ownerErr := coordinator.targetControlOwner(ctx, target, owner.options.NodeUID)
		t.Log("安装前置owner配置校验", replica, configuration, ownerErr)
		head, headErr := coordinator.readServiceCapabilityMeta(ctx, metastore.Query{Kind: metastore.QueryServiceSession, NodeUID: current.Instance.NodeUID})
		record, recordErr := coordinator.readServiceCapabilityMeta(ctx, metastore.Query{Kind: metastore.QueryService, Instance: current.Instance})
		t.Logf("安装前置expected=%+v head=%+v err=%v record=%+v err=%v", *current, head.Value.ServiceSession, headErr, record.Value.Service, recordErr)
		t.Fatal("跨节点安装失败", applied.Code, err)
	}
	observedInput, err := coordinator.observeServiceTargetForMeta(ctx, owner.options.NodeUID, *granted.Grant, target)
	first := observedInput.Observation
	if err != nil {
		t.Fatal("跨节点观察失败", err)
	}
	second, err := coordinator.observeServiceCapabilityOn(ctx, owner.options.NodeUID, *granted.Grant, target)
	if err != nil {
		t.Fatal("第二次观察失败", err)
	}
	if meta.VerifyServiceTargetObservation(first) != nil || first.Reporter.Instance.NodeUID != owner.options.NodeUID || first.Subject.Instance.NodeUID != subject.options.NodeUID || first.ReplicaID != ownerReplica || first.Capability.InstalledPosition != applied.Record.InstalledPosition || first.ReadIndex < applied.AppliedPosition.Index || first.RequestID == second.RequestID || first.Nonce == second.Nonce {
		t.Fatal("三方身份、持久位置或独立新鲜读取不符")
	}
	dataQuery := metastore.Query{Kind: metastore.QueryAuthSnapshot, Authority: &metastore.AuthorityQuery{Claim: input.Claim, Use: meta.AuthorityData, Instance: input.Claim.Instance, PublicKey: input.Claim.PublicKey, QueueUIDs: []queue.QueueUID{target.QueueUID}}}
	pending, err := leader.ReadMeta(ctx, dataQuery)
	if err != nil || pending.Value.Found || pending.Value.AuthSnapshot != nil {
		t.Fatal("未记录的单次观察提前取得DATA投影", err)
	}
	record := meta.Command{Kind: meta.CmdRecordServiceTarget, ClusterUID: leader.options.ClusterUID, MetaGroupUID: leader.options.MetaGroupUID, Admin: &meta.AdminContext{ActionID: "remote-record-target", Principal: "node", Reason: "保存三方签名和实际fresh观察"}, RecordServiceTarget: &observedInput}
	proposal, err = leader.ProposeMeta(ctx, record)
	if err != nil {
		t.Fatal("Meta目标记录提交失败", err)
	}
	result := waitMetaOutcome(t, ctx, proposal.Done)
	if result.Err != nil || result.Result.Code != meta.CodeApplied {
		t.Fatal("Meta未接收真实目标观察", result)
	}
	audit, err := leader.ReadMeta(ctx, metastore.Query{Kind: metastore.QueryAudit, AuditSequence: result.Result.AuditSequence})
	if err != nil || audit.Value.Audit == nil || audit.Value.Audit.TargetRequest == nil || !reflect.DeepEqual(*audit.Value.Audit.TargetRequest, observedInput) {
		t.Fatal("Meta目标审计未保存完整签名来源", err)
	}
	proposal, err = leader.ProposeMeta(ctx, record)
	if err != nil {
		t.Fatal(err)
	}
	if replay := waitMetaOutcome(t, ctx, proposal.Done); replay.Err != nil || replay.Result.Code != meta.CodeAlreadyApplied || replay.Result.AppliedPosition != result.Result.AppliedPosition {
		t.Fatal("原目标Action未返回精确历史结果", replay)
	}
	eligible, err := leader.ReadMeta(ctx, dataQuery)
	if err != nil || !eligible.Value.Found || eligible.Value.AuthSnapshot == nil || eligible.Value.AuthSnapshot.Use != meta.AuthorityData || eligible.Value.AuthSnapshot.DataGrant == nil || !reflect.DeepEqual(*eligible.Value.AuthSnapshot.DataGrant, *granted.Grant) {
		t.Fatal("完整已记录目标仍无法取得DATA用途投影", err)
	}

	projected, err := convertAuthSnapshot(eligible.Value.AuthSnapshot)
	if err != nil || projected.DataGrant == eligible.Value.AuthSnapshot.DataGrant || projected.Use != meta.AuthorityData || projected.ValidateWithLimits(auth.InstanceIdentity{Claim: input.Claim, Use: meta.AuthorityData, ClusterUID: input.Claim.ClusterUID, MetaGroupUID: input.Claim.MetaGroupUID, Instance: input.Claim.Instance, PublicKey: input.Claim.PublicKey}, []queue.QueueUID{target.QueueUID}, auth.DefaultLimits()) != nil {
		t.Fatal("DATA完整来源未独立投影到门禁快照", err)
	}
	missing := dataQuery.Clone()
	missing.Authority.QueueUIDs = nil
	incomplete, err := leader.ReadMeta(ctx, missing)
	if err != nil || incomplete.Value.Found {
		t.Fatal("遗漏授权目标资源仍取得DATA投影", err)
	}
	management := dataQuery.Clone()
	management.Authority.Use = meta.AuthorityManagement
	independent, err := leader.ReadMeta(ctx, management)
	if err != nil || independent.Value.AuthSnapshot == nil || independent.Value.AuthSnapshot.DataGrant != nil || independent.Value.AuthSnapshot.Use != meta.AuthorityManagement {
		t.Fatal("DATA证据污染管理用途", err)
	}
	planJSON, err := json.Marshal(independent.Value.AuthSnapshot)
	if err != nil {
		t.Fatal(err)
	}
	var planProjection struct {
		DataPlan *struct {
			Ledger meta.ServiceDataLedger
			Grant  *meta.ServiceDataGrant
		}
		Resources []struct{ Targets []queue.ServiceTarget }
	}
	if err := json.Unmarshal(planJSON, &planProjection); err != nil {
		t.Fatal(err)
	}
	if planProjection.DataPlan == nil || planProjection.DataPlan.Grant == nil || !reflect.DeepEqual(*planProjection.DataPlan.Grant, *granted.Grant) || !meta.ServiceDataTargetsObserved(planProjection.DataPlan.Ledger, *granted.Grant) || len(planProjection.Resources) != 1 || len(planProjection.Resources[0].Targets) != 1 || planProjection.Resources[0].Targets[0] != target {
		t.Fatal("缺少同事务的当前账本、授权与完整目标规划投影")
	}

	dataGate := subject.dataGate.Load()
	if dataGate == nil || !errors.Is(dataGate.CheckSession(auth.Session{}), auth.ErrAuthorityUnavailable) {
		t.Fatal("控制观察擅自使DATA Gate取得有效proof")
	}
	service, err := coordinator.readServiceCapabilityMeta(ctx, metastore.Query{Kind: metastore.QueryService, Instance: input.Claim.Instance})
	if err != nil || service.Value.Service == nil || service.Value.Service.DataInstall != nil {
		t.Fatal("控制观察擅自形成Meta DATA安装事实", err)
	}
	wrong := target
	wrong.OwnerGroupUID = "foreign"
	if _, err := coordinator.installServiceCapabilityOn(ctx, owner.options.NodeUID, *granted.Grant, wrong); err == nil {
		t.Fatal("授权外target被发送安装")
	}
	// 实际TLS身份与当前签名协调者不同，服务端必须拒绝，不能把subject当作requester。
	bad, err := coordinator.sessionSigner.SignServiceTargetControl(meta.ServiceTargetControl{Kind: meta.ServiceTargetObserve, Coordinator: *coordinator.serviceClaim.Load(), Grant: *granted.Grant, Target: target, Owner: owner.options.NodeUID, OwnerReplicaID: ownerReplica, BootstrapDigest: owner.options.metaBootstrapDigest(), Nonce: [16]byte{72}})
	if err != nil {
		t.Fatal(err)
	}
	request := raftplane.ServiceLifecycleRequest{Kind: bad.Kind, Control: &bad, Bootstrap: raftplane.BootstrapRequest{ClusterUID: string(owner.options.ClusterUID), MetaGroupUID: string(owner.options.MetaGroupUID), FromNodeUID: string(coordinator.options.NodeUID), ToNodeUID: string(owner.options.NodeUID), ControllerReplicaID: localMetaReplica(owner.options), FromBootID: coordinator.bootID, Nonce: bad.Nonce, MetaBootstrapDigest: bad.BootstrapDigest}}
	peer, _ := owner.trustedPeer(string(subject.options.NodeUID))
	if _, err := owner.HandleServiceLifecycle(ctx, peer, request); err == nil {
		t.Fatal("错误TLS调用主体被接受")
	}
	peer, _ = owner.trustedPeer(string(coordinator.options.NodeUID))
	peer.Fingerprint[0]++
	if _, err := owner.HandleServiceLifecycle(ctx, peer, request); err == nil {
		t.Fatal("错误TLS pin被接受")
	}
	forged := granted.Grant.Clone()
	forged.SecurityEpoch++
	forged.Digest, err = meta.ServiceDataGrantDigest(forged)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := coordinator.installServiceCapabilityOn(ctx, owner.options.NodeUID, forged, target); !errors.Is(err, partition.ErrUnknown) {
		t.Fatal("未核原Meta审计或吞掉安装未知结果", err)
	}
	dataInstaller, ok := any(subject).(interface {
		refreshDataAuthority(context.Context, []queue.QueueUID) error
	})
	if !ok {
		t.Fatal("Meta资格已具备但缺少独立DATA proof安装入口")
	}
	if err := dataInstaller.refreshDataAuthority(ctx, []queue.QueueUID{target.QueueUID}); err != nil {
		t.Fatal("完整目标资格未安装独立DATA proof", err)
	}
	if errors.Is(subject.dataGate.Load().CheckSession(auth.Session{}), auth.ErrAuthorityUnavailable) {
		t.Fatal("DATA安装后仍未取得有效proof")
	}
	installed, err := leader.ReadMeta(ctx, metastore.Query{Kind: metastore.QueryService, Instance: input.Claim.Instance})
	if err != nil || installed.Value.Service == nil || installed.Value.Service.DataInstall == nil || installed.Value.Service.DataInstall.Use != meta.AuthorityData || installed.Value.Service.DataInstall.Claim != input.Claim {
		t.Fatal("DATA proof未形成自身独立持久确认", err)
	}
	dataReceipt := installed.Value.Service.DataInstall.Clone()
	control := raftplane.ControlRequest{Kind: raftplane.ControlRecordServiceInstall, Nonce: dataReceipt.Nonce, Install: &meta.RecordServiceInstallInput{Receipt: dataReceipt}}
	originalInstall, err := subject.securityControlCommand(control)
	if err != nil {
		t.Fatal(err)
	}
	mgmtReceipt := dataReceipt.Clone()
	mgmtReceipt.Use = meta.AuthorityManagement
	mgmtReceipt, err = subject.sessionSigner.SignInstall(mgmtReceipt)
	if err != nil {
		t.Fatal(err)
	}
	managementInstall, err := subject.securityControlCommand(raftplane.ControlRequest{Kind: raftplane.ControlRecordServiceInstall, Nonce: mgmtReceipt.Nonce, Install: &meta.RecordServiceInstallInput{Receipt: mgmtReceipt}})
	if err != nil || managementInstall.Admin.ActionID == originalInstall.Admin.ActionID {
		t.Fatal("同位置双用途安装动作冲突", err)
	}
	absentInstall := originalInstall.Clone()
	absentInstall.Admin.ActionID = "never-submitted-data-install"
	subject.pendingDataAuthorityInstall = &absentInstall
	subject.dataAuthorityInstalled.Store(false)
	for i := 0; i < 2; i++ {
		if err := dataInstaller.refreshDataAuthority(ctx, []queue.QueueUID{target.QueueUID}); !errors.Is(err, metaraft.ErrUnknown) {
			t.Fatal("原安装查无被当成已确认或重发", err)
		}
		if subject.dataAuthorityInstalled.Load() || subject.pendingDataAuthorityInstall == nil {
			t.Fatal("查无恢复DATA就绪或丢弃未确认原请求")
		}
	}
	absentProof, err := leader.ReadMeta(ctx, metastore.Query{Kind: metastore.QueryAction, ActionID: absentInstall.Admin.ActionID})
	if err != nil || absentProof.Value.Found {
		t.Fatal("DATA原Action查询暗中提交了写入", err)
	}
	subject.pendingDataAuthorityInstall = &originalInstall
	if err := dataInstaller.refreshDataAuthority(ctx, []queue.QueueUID{target.QueueUID}); err != nil || !subject.dataAuthorityInstalled.Load() || subject.pendingDataAuthorityInstall != nil {
		t.Fatal("已提交DATA原Action不能只读确认", err)
	}

}
