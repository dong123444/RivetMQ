package metaraft

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/queue"
)

func enrollmentActivateNode(t *testing.T, ctx context.Context, runner *Runner, uid meta.NodeUID, port int) meta.NodeRecord {
	t.Helper()
	register := m2bRegisterNodeCommand(uid, port)
	register.ClusterUID, register.MetaGroupUID = runner.identity.ClusterUID, runner.identity.MetaGroupUID
	if got := catalogCommitRF1(t, ctx, runner, register); got.Code != meta.CodeApplied {
		t.Fatalf("登记恢复夹具节点失败：%+v", got)
	}
	node := register.RegisterNode.Node
	activate := meta.Command{Kind: meta.CmdActivateNode, ClusterUID: runner.identity.ClusterUID, MetaGroupUID: runner.identity.MetaGroupUID,
		Admin: &meta.AdminContext{ActionID: meta.ActionID("enrollment-activate-" + string(uid)), Principal: "test-admin", Reason: "准备登记恢复节点"},
		ActivateNode: &meta.ActivateNodeInput{NodeUID: uid, ExpectedRevision: node.Revision,
			Receipt: meta.InitReceipt{NodeUID: uid, Revision: node.Revision, Endpoints: node.Endpoints, Binding: node.Binding,
				BootID: [16]byte{byte(port)}, Nonce: [16]byte{byte(port >> 8)}, Capacity: 1}}}
	if got := catalogCommitRF1(t, ctx, runner, activate); got.Code != meta.CodeApplied {
		t.Fatalf("激活恢复夹具节点失败：%+v", got)
	}

	read, err := runner.ReadLocal(ctx, metastore.Query{Kind: metastore.QueryNode, NodeUID: uid})
	if err != nil || !read.Value.Found || read.Value.Node == nil || read.Value.Node.State != meta.NodeActive {
		t.Fatalf("恢复夹具节点未激活：value=%+v err=%v", read.Value, err)
	}
	return *read.Value.Node
}

func enrollmentEnableCommand(t *testing.T, ctx context.Context, runner *Runner) meta.Command {
	t.Helper()
	read, err := runner.ReadLocal(ctx, metastore.Query{Kind: metastore.QueryClusterNodes})
	if err != nil || !read.Value.Found {
		t.Fatalf("读取目录启用节点失败：value=%+v err=%v", read.Value, err)
	}
	attributes := make([]meta.NodeAttributes, 0, len(read.Value.Nodes))
	voters := make(map[meta.NodeUID]bool, len(runner.identity.InitialPeers))
	for _, peer := range runner.identity.InitialPeers {
		voters[peer.NodeUID] = true
	}
	controllerOnly := runner.identity.InitialPeers[0].NodeUID
	for _, node := range read.Value.Nodes {
		if node.State != meta.NodeActive {
			t.Fatalf("目录启用夹具含非 ACTIVE 节点：%+v", node)
		}
		roles := meta.NodeRoleData
		if node.UID == controllerOnly {
			roles = meta.NodeRoleController
		} else if voters[node.UID] {
			roles |= meta.NodeRoleController
		}
		attributes = append(attributes, meta.NodeAttributes{NodeUID: node.UID, NodeRevision: node.Revision, Roles: roles, FaultDomain: "zone-a"})
	}
	command := meta.Command{Kind: meta.CmdEnableControlCatalog, ClusterUID: runner.identity.ClusterUID, MetaGroupUID: runner.identity.MetaGroupUID,
		Admin:                &meta.AdminContext{ActionID: "enrollment-catalog-enable", Principal: "test-admin", Reason: "验证登记 WAL 恢复"},
		EnableControlCatalog: &meta.EnableControlCatalogInput{ExpectedFeatureRevision: 0, Attributes: attributes}}
	if err := command.Validate(); err != nil {
		t.Fatalf("目录启用恢复命令无效：%v", err)
	}
	return command
}

func enrollmentCommand(runner *Runner, action meta.ActionID, uid meta.NodeUID, port int) meta.Command {
	return meta.Command{Kind: meta.CmdEnrollDataNode, ClusterUID: runner.identity.ClusterUID, MetaGroupUID: runner.identity.MetaGroupUID,
		Admin: &meta.AdminContext{ActionID: action, Principal: "test-admin", Reason: "登记恢复测试节点"},
		EnrollDataNode: &meta.EnrollDataNodeInput{NodeUID: uid,
			Endpoints: meta.EndpointSet{Client: fmt.Sprintf("127.0.0.1:%d", port), Admin: fmt.Sprintf("127.0.0.1:%d", port+1), Raft: fmt.Sprintf("127.0.0.1:%d", port+2)},
			Binding:   meta.CertificateBinding{SAN: string(uid) + ".test", Fingerprint: [32]byte{byte(port), 0xA7}}, FaultDomain: "zone-enroll"}}
}

func TestControlCatalogEnableRemainsInternalAfterPublicEnrollmentOpens(t *testing.T) {
	gate, session := metaAuthorizationFixture(t, meta.PermissionClusterMembership)
	runner := &Runner{options: Options{ManagementAuthority: boundMetaAuthority(t, gate)}, identity: m2bIdentity(1)}
	// R2已开放受membership权限约束的登记；目录功能协商仍只能从内部入口接纳。
	command := meta.Command{Kind: meta.CmdEnableControlCatalog, ClusterUID: runner.identity.ClusterUID, MetaGroupUID: runner.identity.MetaGroupUID, Admin: &meta.AdminContext{ActionID: "catalog-authorized-denied", Principal: "test", Reason: "目录启用保持内部"}, EnableControlCatalog: &meta.EnableControlCatalogInput{Attributes: []meta.NodeAttributes{{NodeUID: runner.identity.NodeUID, NodeRevision: 1, Roles: meta.NodeRoleController | meta.NodeRoleData, FaultDomain: "test-zone"}}}}
	if err := command.Validate(); err != nil {
		t.Fatal("目录协商拒绝夹具必须先是合法命令", err)
	}
	proposal, err := runner.ProposeAuthorized(context.Background(), session, command)
	if !errors.Is(err, auth.ErrPermissionDenied) || proposal.Done != nil {
		t.Fatalf("公开授权入口必须在提议前拒绝内部目录协商：proposal=%+v err=%v", proposal, err)
	}
}

func enrollmentResultRF1(t *testing.T, ctx context.Context, runner *Runner, command meta.Command) meta.Result {
	t.Helper()
	proposal, err := runner.Propose(ctx, command)
	if err != nil {
		t.Fatalf("提议 %s 失败：%v", command.Kind, err)
	}
	outcome := awaitReplicaReplacementRF1(t, ctx, runner, proposal)
	if outcome.Err != nil {
		t.Fatalf("应用 %s 失败：%v", command.Kind, outcome.Err)
	}
	return outcome.Result
}

type concurrentEnrollmentProposal struct {
	command  meta.Command
	proposal Proposal
}

func proposeEnrollmentsConcurrently(t *testing.T, ctx context.Context, runner *Runner, commands []meta.Command) []concurrentEnrollmentProposal {
	t.Helper()
	type proposalResult struct {
		index    int
		proposal Proposal
		err      error
	}
	results := make(chan proposalResult, len(commands))
	start := make(chan struct{})
	for i, command := range commands {
		go func(index int, command meta.Command) {
			<-start
			proposal, err := runner.Propose(ctx, command)
			results <- proposalResult{index: index, proposal: proposal, err: err}
		}(i, command)
	}
	close(start)
	out := make([]concurrentEnrollmentProposal, len(commands))
	for range commands {
		select {
		case result := <-results:
			if result.err != nil {
				t.Fatalf("并发提议 %s 失败：%v", commands[result.index].Admin.ActionID, result.err)
			}
			out[result.index] = concurrentEnrollmentProposal{command: commands[result.index], proposal: result.proposal}
		case <-ctx.Done():
			t.Fatalf("并发提议未全部进入同一 Runner：%v", ctx.Err())
		}
	}
	return out
}

func awaitConcurrentEnrollmentsRF1(t *testing.T, ctx context.Context, runner *Runner, proposals []concurrentEnrollmentProposal) map[meta.ActionID]meta.Result {
	t.Helper()
	results := make(map[meta.ActionID]meta.Result, len(proposals))
	for len(results) < len(proposals) {
		for _, item := range proposals {
			if _, received := results[item.command.Admin.ActionID]; received {
				continue
			}
			select {
			case outcome, ok := <-item.proposal.Done:
				if !ok {
					t.Fatalf("并发登记 %s 的结果通道意外关闭", item.command.Admin.ActionID)
				}
				if outcome.Err != nil {
					t.Fatalf("并发登记 %s 的 Raft 应用失败：%v", item.command.Admin.ActionID, outcome.Err)
				}
				results[item.command.Admin.ActionID] = outcome.Result
			default:
			}
		}
		if len(results) == len(proposals) {
			break
		}
		if err := runner.Tick(ctx); err != nil {
			t.Fatalf("推进并发登记提交失败：%v", err)
		}
		select {
		case <-ctx.Done():
			t.Fatalf("等待并发登记提交超时：%v", ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}
	return results
}

func TestEnrollmentConcurrentRunnerProposals(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	options := Options{DataDir: filepath.Join(t.TempDir(), "enrollment-concurrent-rf1"), Identity: m2bIdentity(1), ManualTicks: true}
	runner, err := Open(options)
	if err != nil {
		t.Fatal(err)
	}
	registerRunnerCloseDiagnostics(t, runner)
	if err := m2bElectUntilReady(ctx, runner, 1); err != nil {
		t.Fatal(err)
	}
	enrollmentActivateNode(t, ctx, runner, runner.identity.NodeUID, 27700)
	enable := enrollmentEnableCommand(t, ctx, runner)
	if got := enrollmentResultRF1(t, ctx, runner, enable); got.Code != meta.CodeApplied {
		t.Fatalf("并发登记测试的目录启用失败：%+v", got)
	}

	distinct := []meta.Command{
		enrollmentCommand(runner, "enrollment-concurrent-a", "enrollment-concurrent-node-a", 27710),
		enrollmentCommand(runner, "enrollment-concurrent-b", "enrollment-concurrent-node-b", 27720),
	}
	distinctProposals := proposeEnrollmentsConcurrently(t, ctx, runner, distinct)
	distinctResults := awaitConcurrentEnrollmentsRF1(t, ctx, runner, distinctProposals)
	var firstPosition, secondPosition queue.Position
	for i, command := range distinct {
		result := distinctResults[command.Admin.ActionID]
		if result.Code != meta.CodeApplied || result.ActionID != command.Admin.ActionID || result.NodeUID != command.EnrollDataNode.NodeUID {
			t.Fatalf("两个不同 UID 的并发提议都应独立成功：%s -> %+v", command.Admin.ActionID, result)
		}
		if i == 0 {
			firstPosition = result.AppliedPosition
		} else {
			secondPosition = result.AppliedPosition
		}
		if result.AppliedPosition.Index == 0 || result.AppliedPosition.Ordinal != 0 || result.AuditSequence == 0 {
			t.Fatalf("并发登记缺少唯一 Raft 提交位置或首次审计：%+v", result)
		}
	}
	if firstPosition == secondPosition {
		t.Fatalf("不同 UID 的并发登记必须有不同提交位置：%+v", []queue.Position{firstPosition, secondPosition})
	}
	catalog, err := runner.ReadLocal(ctx, metastore.Query{Kind: metastore.QueryControlCatalog})
	if err != nil || catalog.Value.Catalog == nil || catalog.Value.Catalog.State.Revision != 3 || catalog.Value.Catalog.State.NodeCount != 3 {
		t.Fatalf("两项不同 UID 并发登记必须将目录推进到 revision 3 / 3 个节点：value=%+v err=%v", catalog.Value, err)
	}
	for _, command := range distinct {
		_, _, operation, node := enrollmentSnapshot(t, ctx, runner, command.Admin.ActionID, command.EnrollDataNode.NodeUID)
		if operation.FirstResult.Code != meta.CodeApplied || operation.Execution == nil || operation.Execution.Phase != meta.EnrollmentPhaseEnrolled || node.State != meta.NodeJoining {
			t.Fatalf("不同 UID 并发成功缺少首次回执、ENROLLED 或 JOINING 状态：operation=%+v node=%+v", operation, node)
		}
	}

	contestedUID := meta.NodeUID("enrollment-concurrent-contested-node")
	contested := []meta.Command{
		enrollmentCommand(runner, "enrollment-concurrent-contest-a", contestedUID, 27730),
		enrollmentCommand(runner, "enrollment-concurrent-contest-b", contestedUID, 27740),
	}
	contestedProposals := proposeEnrollmentsConcurrently(t, ctx, runner, contested)
	contestedResults := awaitConcurrentEnrollmentsRF1(t, ctx, runner, contestedProposals)
	var winner, loser meta.ActionID
	var applied, conflict meta.Result
	for _, command := range contested {
		result := contestedResults[command.Admin.ActionID]
		switch result.Code {
		case meta.CodeApplied:
			winner, applied = command.Admin.ActionID, result
		case meta.CodeConflict:
			loser, conflict = command.Admin.ActionID, result
		default:
			t.Fatalf("同 UID 并发登记仅允许一个成功和一个 CONFLICT：%s -> %+v", command.Admin.ActionID, result)
		}
	}
	if winner == "" || loser == "" || applied.AppliedPosition == conflict.AppliedPosition || applied.AuditSequence == conflict.AuditSequence {
		t.Fatalf("同 UID 并发竞争结果或提交位置不唯一：winner=%s/%+v loser=%s/%+v", winner, applied, loser, conflict)
	}
	finalCatalog, err := runner.ReadLocal(ctx, metastore.Query{Kind: metastore.QueryControlCatalog})
	if err != nil || finalCatalog.Value.Catalog == nil || finalCatalog.Value.Catalog.State.Revision != 4 || finalCatalog.Value.Catalog.State.NodeCount != 4 {
		t.Fatalf("同 UID 并发竞争只能增加一次目录版本：catalog=%+v err=%v", finalCatalog.Value.Catalog, err)
	}
	winnerQuery, err := runner.ReadLocal(ctx, metastore.Query{Kind: metastore.QueryOperation, ActionID: winner})
	if err != nil || !winnerQuery.Value.Found || winnerQuery.Value.Operation == nil || winnerQuery.Value.Operation.Execution == nil || winnerQuery.Value.Operation.Execution.Phase != meta.EnrollmentPhaseEnrolled {
		t.Fatalf("获胜 ActionID 没有登记操作/执行状态：value=%+v err=%v", winnerQuery.Value, err)
	}
	loserQuery, err := runner.ReadLocal(ctx, metastore.Query{Kind: metastore.QueryOperation, ActionID: loser})
	if err != nil || !loserQuery.Value.Found || loserQuery.Value.Operation == nil || loserQuery.Value.Operation.FirstResult.Code != meta.CodeConflict || loserQuery.Value.Operation.Execution != nil {
		t.Fatalf("UID 冲突必须保留首次 CONFLICT 回执且不得产生 execution：value=%+v err=%v", loserQuery.Value, err)
	}
	contestedNode, err := runner.ReadLocal(ctx, metastore.Query{Kind: metastore.QueryNode, NodeUID: contestedUID})
	if err != nil || !contestedNode.Value.Found || contestedNode.Value.Node == nil || contestedNode.Value.Node.State != meta.NodeJoining {
		t.Fatalf("UID 竞争最终必须只创建一条 JOINING NodeRecord：value=%+v err=%v", contestedNode.Value, err)
	}
}

func enrollmentResultRF3(t *testing.T, ctx context.Context, mesh *m2bMesh, runner *Runner, command meta.Command) meta.Result {
	t.Helper()
	proposal, err := runner.Propose(ctx, command)
	if err != nil {
		t.Fatalf("提议 %s 失败：%v", command.Kind, err)
	}
	for {
		select {
		case outcome := <-proposal.Done:
			if outcome.Err != nil {
				t.Fatalf("应用 %s 失败：%v", command.Kind, outcome.Err)
			}
			return outcome.Result
		default:
		}
		if err := mesh.tickAndDeliver(ctx); err != nil {
			t.Fatalf("推进 %s 失败：%v", command.Kind, err)
		}
		select {
		case <-ctx.Done():
			t.Fatalf("等待 %s 超时：%v", command.Kind, ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}
}

func enrollmentSnapshot(t *testing.T, ctx context.Context, runner *Runner, action meta.ActionID, uid meta.NodeUID) (meta.CatalogSnapshot, meta.ActionReceipt, meta.OperationView, meta.NodeRecord) {
	t.Helper()
	catalog, err := runner.ReadLocal(ctx, metastore.Query{Kind: metastore.QueryControlCatalog})
	if err != nil || !catalog.Value.Found || catalog.Value.Catalog == nil {
		t.Fatalf("读取当前目录失败：value=%+v err=%v", catalog.Value, err)
	}
	receipt, err := runner.ReadLocal(ctx, metastore.Query{Kind: metastore.QueryAction, ActionID: action})
	if err != nil || !receipt.Value.Found || receipt.Value.Action == nil {
		t.Fatalf("读取首次登记回执失败：value=%+v err=%v", receipt.Value, err)
	}
	operation, err := runner.ReadLocal(ctx, metastore.Query{Kind: metastore.QueryOperation, ActionID: action})
	if err != nil || !operation.Value.Found || operation.Value.Operation == nil {
		t.Fatalf("读取登记操作失败：value=%+v err=%v", operation.Value, err)
	}
	node, err := runner.ReadLocal(ctx, metastore.Query{Kind: metastore.QueryNode, NodeUID: uid})
	if err != nil || !node.Value.Found || node.Value.Node == nil {
		t.Fatalf("读取登记节点失败：value=%+v err=%v", node.Value, err)
	}
	return catalog.Value.Catalog.Clone(), *receipt.Value.Action, operation.Value.Operation.Clone(), *node.Value.Node
}

func assertEnrollmentSnapshot(t *testing.T, catalog meta.CatalogSnapshot, receipt meta.ActionReceipt, operation meta.OperationView, node meta.NodeRecord, action meta.ActionID, uid meta.NodeUID) {
	t.Helper()
	if node.UID != uid || node.State != meta.NodeJoining || node.Revision != 1 {
		t.Fatalf("登记节点状态不正确：%+v", node)
	}
	if receipt.ActionID != action || receipt.FirstResult.Code != meta.CodeApplied || receipt.FirstResult.NodeUID != uid || receipt.FirstResult.Revision != 1 ||
		operation.OperationID != action || operation.Kind != meta.CmdEnrollDataNode || operation.Source != meta.OperationSourceControlOperation ||
		operation.FirstResult != receipt.FirstResult || operation.Execution == nil || operation.Execution.Revision != 1 || operation.Execution.Phase != meta.EnrollmentPhaseEnrolled || operation.Execution.Completed {
		t.Fatalf("登记首次回执或 ENROLLED 操作不正确：receipt=%+v operation=%+v", receipt, operation)
	}
	if catalog.Feature.Revision != 1 || len(catalog.Nodes) == 0 {
		t.Fatalf("目录启用事实或当前节点视图无效：%+v", catalog)
	}
	if catalog.State.Revision == 0 || catalog.State.NodeCount != uint32(len(catalog.Nodes)) || catalog.State.ContentDigest == ([32]byte{}) {
		t.Fatalf("当前 CatalogState 版本、数量或摘要未随登记更新：state=%+v nodes=%d", catalog.State, len(catalog.Nodes))
	}
	found := false
	for _, entry := range catalog.Nodes {
		if entry.Node.UID == uid {
			found = entry.Node.State == meta.NodeJoining && entry.Node.Revision == 1 && entry.Attributes.Roles == meta.NodeRoleData
		}
	}
	if !found {
		t.Fatalf("当前目录缺少登记 JOINING/data 节点：%+v", catalog.Nodes)
	}
}

func TestEnrollmentRF1Recovery(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	options := Options{DataDir: filepath.Join(t.TempDir(), "enrollment-rf1"), Identity: m2bIdentity(1), ManualTicks: true}
	runner, err := Open(options)
	if err != nil {
		t.Fatal(err)
	}
	registerRunnerCloseDiagnostics(t, runner)
	if err := m2bElectUntilReady(ctx, runner, 1); err != nil {
		t.Fatal(err)
	}
	controller := enrollmentActivateNode(t, ctx, runner, runner.identity.NodeUID, 27000)
	enable := enrollmentEnableCommand(t, ctx, runner)
	if got := enrollmentResultRF1(t, ctx, runner, enable); got.Code != meta.CodeApplied {
		t.Fatalf("启用 v5 目录失败：%+v", got)
	}
	oldActivation := meta.Command{Kind: meta.CmdActivateNode, ClusterUID: runner.identity.ClusterUID, MetaGroupUID: runner.identity.MetaGroupUID,
		Admin: &meta.AdminContext{ActionID: "enrollment-old-activation", Principal: "test-admin", Reason: "验证目录启用后旧激活拒绝"},
		ActivateNode: &meta.ActivateNodeInput{NodeUID: controller.UID, ExpectedRevision: controller.Revision,
			Receipt: meta.InitReceipt{NodeUID: controller.UID, Revision: controller.Revision, Endpoints: controller.Endpoints, Binding: controller.Binding, BootID: [16]byte{7}, Nonce: [16]byte{8}, Capacity: 1}}}
	firstReject := enrollmentResultRF1(t, ctx, runner, oldActivation)
	if firstReject.Code != meta.CodeInvalidState {
		t.Fatalf("v5 启用后旧节点激活必须返回 INVALID_STATE：%+v", firstReject)
	}
	if replay := enrollmentResultRF1(t, ctx, runner, oldActivation); replay.Code != meta.CodeInvalidState || replay.AppliedPosition != firstReject.AppliedPosition {
		t.Fatalf("旧激活按同 ActionID 重放未保留首次拒绝：first=%+v replay=%+v", firstReject, replay)
	}

	// 当前目录一经建立，controller-only 节点不能承载数据分区。
	legacyQueue := meta.Command{Kind: meta.CmdCreateQueue, ClusterUID: runner.identity.ClusterUID, MetaGroupUID: runner.identity.MetaGroupUID,
		Admin: &meta.AdminContext{ActionID: "enrollment-legacy-controller-placement", Principal: "test-admin", Reason: "验证 v5-v6 历史语义"},
		CreateQueue: &meta.CreateQueueInput{Definition: meta.QueueDefinition{UID: "enrollment-legacy-q", Name: "enrollment-legacy-q", Revision: 1,
			Policy: queue.DefaultTaskPolicy(1), RF: 1, LifecycleEpoch: 1, Mode: queue.ModeCreating, DevelopmentSingleNode: true, Partitions: []queue.PartitionUID{"enrollment-legacy-p"}},
			Partitions: []meta.PartitionDefinition{{UID: "enrollment-legacy-p", QueueUID: "enrollment-legacy-q", OwnerGroupUID: "enrollment-legacy-owner", PlacementEpoch: 1, State: meta.PartitionCreating,
				Replicas: []meta.ReplicaPlacement{{NodeUID: controller.UID, ReplicaID: 27100}}}}}}
	if got := enrollmentResultRF1(t, ctx, runner, legacyQueue); got.Code != meta.CodeInvalidState {
		t.Fatalf("目录存在时controller-only placement必须拒绝：%+v", got)
	}
	if queueProof, err := runner.ReadLocal(ctx, metastore.Query{Kind: metastore.QueryQueueTopology, QueueUID: "enrollment-legacy-q"}); err != nil || queueProof.Value.Found {
		t.Fatalf("拒绝controller-only placement后仍存在队列：value=%+v err=%v", queueProof.Value, err)
	}

	enroll := enrollmentCommand(runner, "enrollment-rf1-action", "enrollment-rf1-node", 27110)
	if err := enroll.Validate(); err != nil {
		t.Fatalf("登记命令无效：%v", err)
	}
	first := enrollmentResultRF1(t, ctx, runner, enroll)
	if first.Code != meta.CodeApplied {
		t.Fatalf("RF1 登记未提交：%+v", first)
	}
	beforeCatalog, beforeReceipt, beforeOperation, beforeNode := enrollmentSnapshot(t, ctx, runner, enroll.Admin.ActionID, enroll.EnrollDataNode.NodeUID)
	assertEnrollmentSnapshot(t, beforeCatalog, beforeReceipt, beforeOperation, beforeNode, enroll.Admin.ActionID, enroll.EnrollDataNode.NodeUID)
	if beforeCatalog.State.Revision != 2 || beforeCatalog.State.NodeCount != 2 {
		t.Fatalf("RF1 首次登记必须把初始 CatalogState revision 1 推进到 2：%+v", beforeCatalog.State)
	}
	if beforeCatalog.Feature.EnableActionID != enable.Admin.ActionID {
		t.Fatalf("目录启用原始 action 被覆盖：%+v", beforeCatalog.Feature)
	}
	oldRun := runner.Status().RunID
	if err := runner.Close(ctx); err != nil {
		t.Fatal(err)
	}
	runner, err = Open(options)
	if err != nil {
		t.Fatalf("RF1 本地 WAL 重开失败：%v", err)
	}
	registerRunnerCloseDiagnostics(t, runner)
	if err := m2bElectUntilReady(ctx, runner, 1); err != nil {
		t.Fatal(err)
	}
	if runner.Status().RunID == oldRun {
		t.Fatal("RF1 WAL 重开必须生成新 RunID")
	}
	afterCatalog, afterReceipt, afterOperation, afterNode := enrollmentSnapshot(t, ctx, runner, enroll.Admin.ActionID, enroll.EnrollDataNode.NodeUID)
	assertEnrollmentSnapshot(t, afterCatalog, afterReceipt, afterOperation, afterNode, enroll.Admin.ActionID, enroll.EnrollDataNode.NodeUID)
	if !reflect.DeepEqual(beforeCatalog, afterCatalog) || beforeReceipt != afterReceipt || !reflect.DeepEqual(beforeOperation, afterOperation) || beforeNode != afterNode {
		t.Fatalf("RF1 WAL 恢复改变登记状态：catalog=%t receipt=%t operation=%t node=%t", reflect.DeepEqual(beforeCatalog, afterCatalog), beforeReceipt == afterReceipt, reflect.DeepEqual(beforeOperation, afterOperation), beforeNode == afterNode)
	}
	if replay := enrollmentResultRF1(t, ctx, runner, enable); replay.Code != meta.CodeAlreadyApplied {
		t.Fatalf("RF1 重开后原 v5 启用 action 未按原 ID 幂等重放：%+v", replay)
	}
	if replay := enrollmentResultRF1(t, ctx, runner, enroll); replay.Code != meta.CodeAlreadyApplied || replay.AppliedPosition != first.AppliedPosition {
		t.Fatalf("RF1 重开后原 v6 登记 action 未返回首次提交：first=%+v replay=%+v", first, replay)
	}
	if got := enrollmentResultRF1(t, ctx, runner, oldActivation); got.Code != meta.CodeInvalidState || got.AppliedPosition != firstReject.AppliedPosition {
		t.Fatalf("RF1 重开后旧激活同 ID 重放改变首次拒绝：%+v", got)
	}
}

func TestEnrollmentRF3FailoverRecovery(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Second)
	defer cancel()
	root := t.TempDir()
	mesh := &m2bMesh{runners: map[uint64]*Runner{}, queues: map[uint64][]meshMessage{}, offline: map[uint64]bool{}, partitioned: map[uint64]bool{}}
	dirs := make(map[uint64]string, 3)
	for id := uint64(1); id <= 3; id++ {
		dirs[id] = filepath.Join(root, fmt.Sprintf("enrollment-rf3-%d", id))
		runner, err := Open(Options{DataDir: dirs[id], Identity: m2bRF3Identity(id), Transport: mesh, ManualTicks: true})
		if err != nil {
			t.Fatal(err)
		}
		registerRunnerCloseDiagnostics(t, runner)
		mesh.runners[id] = runner
	}
	if err := m2bWait(ctx, mesh, func() bool { return m2bReadyLeader(mesh) != nil }); err != nil {
		t.Fatal(err)
	}
	leader := m2bReadyLeader(mesh)
	for id := uint64(1); id <= 3; id++ {
		peer := mesh.runners[id]
		node := m2bIdentity(id).NodeUID
		register := m2bRegisterNodeCommand(node, 27200+int(id)*10)
		register.ClusterUID, register.MetaGroupUID = peer.identity.ClusterUID, peer.identity.MetaGroupUID
		if got := enrollmentResultRF3(t, ctx, mesh, leader, register); got.Code != meta.CodeApplied {
			t.Fatalf("登记 RF3 voter 节点失败：%+v", got)
		}
		activate := meta.Command{Kind: meta.CmdActivateNode, ClusterUID: leader.identity.ClusterUID, MetaGroupUID: leader.identity.MetaGroupUID,
			Admin: &meta.AdminContext{ActionID: meta.ActionID("enrollment-rf3-activate-" + string(node)), Principal: "test-admin", Reason: "准备 RF3 voter"},
			ActivateNode: &meta.ActivateNodeInput{NodeUID: node, ExpectedRevision: 1,
				Receipt: meta.InitReceipt{NodeUID: node, Revision: 1, Endpoints: register.RegisterNode.Node.Endpoints, Binding: register.RegisterNode.Node.Binding, BootID: [16]byte{byte(id)}, Nonce: [16]byte{byte(id + 10)}, Capacity: 1}}}
		if got := enrollmentResultRF3(t, ctx, mesh, leader, activate); got.Code != meta.CodeApplied {
			t.Fatalf("激活 RF3 voter 节点失败：%+v", got)
		}
	}
	// RF3 运行时的选主/多数派恢复属于同一进程内 mesh 和独立磁盘 WAL 范围。
	if err := m2bWait(ctx, mesh, func() bool { return m2bReadyLeader(mesh) != nil }); err != nil {
		t.Fatal(err)
	}
	leader = m2bReadyLeader(mesh)
	enable := enrollmentEnableCommand(t, ctx, leader)
	enableResult := enrollmentResultRF3(t, ctx, mesh, leader, enable)
	if enableResult.Code != meta.CodeApplied {
		t.Fatalf("RF3 v5 目录启用失败：%+v", enableResult)
	}
	legacyQueue := meta.Command{Kind: meta.CmdCreateQueue, ClusterUID: leader.identity.ClusterUID, MetaGroupUID: leader.identity.MetaGroupUID,
		Admin: &meta.AdminContext{ActionID: "enrollment-rf3-legacy-controller-placement", Principal: "test-admin", Reason: "验证 v5-v6 历史语义"},
		CreateQueue: &meta.CreateQueueInput{Definition: meta.QueueDefinition{UID: "enrollment-rf3-legacy-q", Name: "enrollment-rf3-legacy-q", Revision: 1,
			Policy: queue.DefaultTaskPolicy(1), RF: 1, LifecycleEpoch: 1, Mode: queue.ModeCreating, DevelopmentSingleNode: true, Partitions: []queue.PartitionUID{"enrollment-rf3-legacy-p"}},
			Partitions: []meta.PartitionDefinition{{UID: "enrollment-rf3-legacy-p", QueueUID: "enrollment-rf3-legacy-q", OwnerGroupUID: "enrollment-rf3-legacy-owner", PlacementEpoch: 1, State: meta.PartitionCreating,
				Replicas: []meta.ReplicaPlacement{{NodeUID: m2bRF3Identity(1).NodeUID, ReplicaID: 27300}}}}}}
	if got := enrollmentResultRF3(t, ctx, mesh, leader, legacyQueue); got.Code != meta.CodeInvalidState {
		t.Fatalf("RF3目录存在时controller-only placement必须拒绝：%+v", got)
	}
	if queueProof, err := leader.ReadLocal(ctx, metastore.Query{Kind: metastore.QueryQueueTopology, QueueUID: "enrollment-rf3-legacy-q"}); err != nil || queueProof.Value.Found {
		t.Fatalf("RF3拒绝controller-only placement后仍存在队列：value=%+v err=%v", queueProof.Value, err)
	}
	enroll := enrollmentCommand(leader, "enrollment-rf3-action", "enrollment-rf3-node", 27310)
	first := enrollmentResultRF3(t, ctx, mesh, leader, enroll)
	if first.Code != meta.CodeApplied {
		t.Fatalf("RF3 登记未提交：%+v", first)
	}
	enrollSecond := enrollmentCommand(leader, "enrollment-rf3-action-second", "enrollment-rf3-node-second", 27320)
	second := enrollmentResultRF3(t, ctx, mesh, leader, enrollSecond)
	if second.Code != meta.CodeApplied || second.ActionID != enrollSecond.Admin.ActionID || second.AppliedPosition.Index <= first.AppliedPosition.Index {
		t.Fatalf("RF3 第二个不同 UID 登记未独立提交：first=%+v second=%+v", first, second)
	}
	if err := m2bWait(ctx, mesh, func() bool {
		for _, runner := range mesh.runners {
			if runner.Status().AppliedIndex < second.AppliedPosition.Index {
				return false
			}
		}
		return true
	}); err != nil {
		t.Fatalf("RF3 登记未应用到所有 voter：%v", err)
	}
	beforeCatalog, beforeReceipt, beforeOperation, beforeNode := enrollmentSnapshot(t, ctx, leader, enroll.Admin.ActionID, enroll.EnrollDataNode.NodeUID)
	assertEnrollmentSnapshot(t, beforeCatalog, beforeReceipt, beforeOperation, beforeNode, enroll.Admin.ActionID, enroll.EnrollDataNode.NodeUID)
	beforeSecondCatalog, beforeSecondReceipt, beforeSecondOperation, beforeSecondNode := enrollmentSnapshot(t, ctx, leader, enrollSecond.Admin.ActionID, enrollSecond.EnrollDataNode.NodeUID)
	assertEnrollmentSnapshot(t, beforeSecondCatalog, beforeSecondReceipt, beforeSecondOperation, beforeSecondNode, enrollSecond.Admin.ActionID, enrollSecond.EnrollDataNode.NodeUID)
	if !reflect.DeepEqual(beforeCatalog, beforeSecondCatalog) || beforeCatalog.State.Revision != 3 || beforeCatalog.State.NodeCount != 5 {
		t.Fatalf("两次不同 UID 登记必须把当前目录从 revision 1 推到 3：first=%+v second=%+v", beforeCatalog.State, beforeSecondCatalog.State)
	}
	beforeEnableCatalog, beforeEnableReceipt := readCatalogLocal(t, ctx, leader, enable.Admin.ActionID)
	oldLeader := leader.identity.ReplicaID
	mesh.mu.Lock()
	mesh.offline[oldLeader] = true
	mesh.mu.Unlock()
	newLeader, err := m2bWaitStableLeader(ctx, mesh, oldLeader)
	if err != nil {
		t.Fatalf("登记提交后 RF3 切主失败：%v", err)
	}
	proof, err := m2bReadLinearizable(ctx, mesh, newLeader, ReadRequest{RequestID: [16]byte{0x71}, Query: metastore.Query{Kind: metastore.QueryOperation, ActionID: enroll.Admin.ActionID}})
	if err != nil || !proof.Value.Found || proof.Value.Operation == nil || proof.ReadIndex == 0 || !reflect.DeepEqual(beforeOperation, *proof.Value.Operation) {
		t.Fatalf("新 leader 线性读取未恢复登记操作：proof=%+v err=%v", proof, err)
	}
	secondProof, err := m2bReadLinearizable(ctx, mesh, newLeader, ReadRequest{RequestID: [16]byte{0x75}, Query: metastore.Query{Kind: metastore.QueryOperation, ActionID: enrollSecond.Admin.ActionID}})
	if err != nil || !secondProof.Value.Found || secondProof.Value.Operation == nil || secondProof.ReadIndex == 0 || !reflect.DeepEqual(beforeSecondOperation, *secondProof.Value.Operation) {
		t.Fatalf("新 leader 线性读取未恢复第二个登记操作：proof=%+v err=%v", secondProof, err)
	}
	oldRuns := make(map[uint64][16]byte, 3)
	for id, runner := range mesh.runners {
		oldRuns[id] = runner.Status().RunID
		if err := runner.Close(ctx); err != nil {
			t.Fatalf("关闭 RF3 voter %d 失败：%v", id, err)
		}
	}
	mesh.runners, mesh.offline, mesh.queues = map[uint64]*Runner{}, map[uint64]bool{}, map[uint64][]meshMessage{}
	for id := uint64(1); id <= 3; id++ {
		runner, err := Open(Options{DataDir: dirs[id], Identity: m2bRF3Identity(id), Transport: mesh, ManualTicks: true})
		if err != nil {
			t.Fatalf("重开 RF3 voter %d 失败：%v", id, err)
		}
		registerRunnerCloseDiagnostics(t, runner)
		mesh.runners[id] = runner
	}
	if err := m2bWait(ctx, mesh, func() bool {
		if m2bReadyLeader(mesh) == nil {
			return false
		}
		for _, runner := range mesh.runners {
			if !runner.Status().Ready || runner.Status().AppliedIndex < second.AppliedPosition.Index {
				return false
			}
		}
		return true
	}); err != nil {
		t.Fatalf("RF3 独立 WAL 全停重开失败：%v", err)
	}
	for id, runner := range mesh.runners {
		if runner.Status().RunID == oldRuns[id] {
			t.Fatalf("RF3 voter %d 重开仍使用旧 RunID", id)
		}
		catalog, receipt, operation, node := enrollmentSnapshot(t, ctx, runner, enroll.Admin.ActionID, enroll.EnrollDataNode.NodeUID)
		assertEnrollmentSnapshot(t, catalog, receipt, operation, node, enroll.Admin.ActionID, enroll.EnrollDataNode.NodeUID)
		afterSecondCatalog, afterSecondReceipt, afterSecondOperation, afterSecondNode := enrollmentSnapshot(t, ctx, runner, enrollSecond.Admin.ActionID, enrollSecond.EnrollDataNode.NodeUID)
		assertEnrollmentSnapshot(t, afterSecondCatalog, afterSecondReceipt, afterSecondOperation, afterSecondNode, enrollSecond.Admin.ActionID, enrollSecond.EnrollDataNode.NodeUID)
		if !reflect.DeepEqual(beforeCatalog, catalog) || beforeReceipt != receipt || !reflect.DeepEqual(beforeOperation, operation) || beforeNode != node {
			t.Fatalf("RF3 voter %d 的登记恢复记录与提交前不一致", id)
		}
		if !reflect.DeepEqual(beforeSecondCatalog, afterSecondCatalog) || beforeSecondReceipt != afterSecondReceipt ||
			!reflect.DeepEqual(beforeSecondOperation, afterSecondOperation) || beforeSecondNode != afterSecondNode {
			t.Fatalf("RF3 voter %d 的第二条登记恢复记录不一致", id)
		}
	}
	recoveredLeader := m2bReadyLeader(mesh)
	if recoveredLeader == nil {
		t.Fatal("RF3 重开后没有可用 leader")
	}
	if replay := enrollmentResultRF3(t, ctx, mesh, recoveredLeader, enable); replay.Code != meta.CodeAlreadyApplied {
		t.Fatalf("RF3 恢复后原目录启用 action 重放不一致：%+v", replay)
	}
	if replay := enrollmentResultRF3(t, ctx, mesh, recoveredLeader, enroll); replay.Code != meta.CodeAlreadyApplied || replay.AppliedPosition != first.AppliedPosition {
		t.Fatalf("RF3 恢复后原登记 action 重放不一致：%+v", replay)
	}
	if replay := enrollmentResultRF3(t, ctx, mesh, recoveredLeader, enrollSecond); replay.Code != meta.CodeAlreadyApplied || replay.AppliedPosition != second.AppliedPosition {
		t.Fatalf("RF3 恢复后第二个登记 action 重放不一致：%+v", replay)
	}
	afterEnableCatalog, afterEnableReceipt := readCatalogLocal(t, ctx, recoveredLeader, enable.Admin.ActionID)
	if !reflect.DeepEqual(beforeEnableCatalog, afterEnableCatalog) || beforeEnableReceipt != afterEnableReceipt || beforeEnableCatalog.Feature != afterEnableCatalog.Feature {
		t.Fatalf("两次登记或全停重开改变原 v5 feature/首次回执：before=%+v/%+v after=%+v/%+v", beforeEnableCatalog.Feature, beforeEnableReceipt, afterEnableCatalog.Feature, afterEnableReceipt)
	}
}

func TestEnrollmentNoQuorum(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	mesh := &m2bMesh{runners: map[uint64]*Runner{}, queues: map[uint64][]meshMessage{}, offline: map[uint64]bool{}, partitioned: map[uint64]bool{}}
	for id := uint64(1); id <= 3; id++ {
		runner, err := Open(Options{DataDir: filepath.Join(t.TempDir(), fmt.Sprintf("enrollment-no-quorum-%d", id)), Identity: m2bRF3Identity(id), Transport: mesh, ManualTicks: true})
		if err != nil {
			t.Fatal(err)
		}
		registerRunnerCloseDiagnostics(t, runner)
		mesh.runners[id] = runner
	}
	if err := m2bWait(ctx, mesh, func() bool { return m2bReadyLeader(mesh) != nil }); err != nil {
		t.Fatal(err)
	}
	leader := m2bReadyLeader(mesh)
	for id := uint64(1); id <= 3; id++ {
		node := m2bRF3Identity(id).NodeUID
		register := m2bRegisterNodeCommand(node, 27400+int(id)*10)
		register.ClusterUID, register.MetaGroupUID = leader.identity.ClusterUID, leader.identity.MetaGroupUID
		if got := enrollmentResultRF3(t, ctx, mesh, leader, register); got.Code != meta.CodeApplied {
			t.Fatalf("准备 quorum voter 节点失败：%+v", got)
		}
		activate := meta.Command{Kind: meta.CmdActivateNode, ClusterUID: leader.identity.ClusterUID, MetaGroupUID: leader.identity.MetaGroupUID,
			Admin: &meta.AdminContext{ActionID: meta.ActionID("enrollment-no-quorum-activate-" + string(node)), Principal: "test-admin", Reason: "准备 quorum voter"},
			ActivateNode: &meta.ActivateNodeInput{NodeUID: node, ExpectedRevision: 1,
				Receipt: meta.InitReceipt{NodeUID: node, Revision: 1, Endpoints: register.RegisterNode.Node.Endpoints, Binding: register.RegisterNode.Node.Binding, BootID: [16]byte{byte(id)}, Nonce: [16]byte{byte(id + 20)}, Capacity: 1}}}
		if got := enrollmentResultRF3(t, ctx, mesh, leader, activate); got.Code != meta.CodeApplied {
			t.Fatalf("激活 quorum voter 节点失败：%+v", got)
		}
	}
	if got := enrollmentResultRF3(t, ctx, mesh, leader, enrollmentEnableCommand(t, ctx, leader)); got.Code != meta.CodeApplied {
		t.Fatalf("准备隔离测试目录失败：%+v", got)
	}
	if err := m2bWait(ctx, mesh, func() bool {
		for _, runner := range mesh.runners {
			if runner.Status().AppliedIndex < leader.Status().AppliedIndex {
				return false
			}
		}
		return true
	}); err != nil {
		t.Fatal(err)
	}

	beforeCatalogRead, err := leader.ReadLocal(ctx, metastore.Query{Kind: metastore.QueryControlCatalog})
	if err != nil || !beforeCatalogRead.Value.Found || beforeCatalogRead.Value.Catalog == nil {
		t.Fatalf("隔离前读取当前目录失败：value=%+v err=%v", beforeCatalogRead.Value, err)
	}
	beforeCatalog := beforeCatalogRead.Value.Catalog.Clone()
	mesh.mu.Lock()
	for id := range mesh.runners {
		mesh.partitioned[id] = true
	}
	mesh.mu.Unlock()
	command := enrollmentCommand(leader, "enrollment-no-quorum-action", "enrollment-no-quorum-node", 27510)
	proposal, err := leader.Propose(ctx, command)
	if err != nil {
		t.Fatalf("隔离后 Runtime 内部测试提议失败（应产生可观察待决结果）：%v", err)
	}
	committed := false
	for i := 0; i < 12; i++ {
		if err := leader.Tick(ctx); err != nil {
			t.Fatalf("隔离观察窗口推进 leader 失败：%v", err)
		}
		select {
		case outcome := <-proposal.Done:
			if outcome.Err == nil && outcome.Result.Code == meta.CodeApplied {
				committed = true
			}
		default:
		}
		if committed {
			break
		}
	}
	if committed {
		t.Fatal("确认全体 voter 隔离后仍观察到登记 committed success")
	}
	readCtx, readCancel := context.WithTimeout(ctx, 30*time.Millisecond)
	_, readErr := leader.ReadLinearizable(readCtx, ReadRequest{RequestID: [16]byte{0x72}, Query: metastore.Query{Kind: metastore.QueryOperation, ActionID: command.Admin.ActionID}})
	readCancel()
	if readErr == nil {
		t.Fatal("无 quorum 线性读取不得伪装为权威 NOT_FOUND")
	}
	local, err := leader.ReadLocal(ctx, metastore.Query{Kind: metastore.QueryOperation, ActionID: command.Admin.ActionID})
	if err != nil || local.Value.Found {
		t.Fatalf("隔离窗口不应有已应用的登记 operation：value=%+v err=%v", local.Value, err)
	}
	mesh.mu.Lock()
	mesh.partitioned = map[uint64]bool{}
	mesh.mu.Unlock()
	var recoveredProof ReadProof
	var nodeProof, actionProof, catalogProof ReadProof
	var lastReadErr error
	validRecoveredProof := func(proof ReadProof, requestID [16]byte) bool {
		return proof.RequestID == requestID && proof.ClusterUID == leader.identity.ClusterUID && proof.MetaGroupUID == leader.identity.MetaGroupUID && proof.ObservedTerm > 0 && proof.ReadIndex > 0 && proof.AppliedIndex >= proof.ReadIndex && proof.CommitIndex >= proof.ReadIndex
	}
	if err := m2bWait(ctx, mesh, func() bool {
		current := m2bReadyLeader(mesh)
		if current == nil {
			return false
		}
		operationRequest := ReadRequest{RequestID: [16]byte{0x73}, Query: metastore.Query{Kind: metastore.QueryOperation, ActionID: command.Admin.ActionID}}
		proof, err := m2bReadLinearizable(ctx, mesh, current, operationRequest)
		if err != nil || !validRecoveredProof(proof, operationRequest.RequestID) {
			lastReadErr = err
			if lastReadErr == nil {
				lastReadErr = fmt.Errorf("operation ReadProof无效: %+v", proof)
			}
			return false
		}
		recoveredProof = proof
		if proof.Value.Found {
			if proof.Value.Operation != nil && proof.Value.Operation.FirstResult.ActionID == command.Admin.ActionID && proof.Value.Operation.FirstResult.Code == meta.CodeApplied {
				return true
			}
			lastReadErr = fmt.Errorf("operation存在但首次结果不匹配: %+v", proof.Value.Operation)
			return false
		}
		if proof.Value.Operation != nil {
			lastReadErr = errors.New("operation NOT_FOUND 同时返回非空投影")
			return false
		}
		nodeRequest := ReadRequest{RequestID: [16]byte{0x74}, Query: metastore.Query{Kind: metastore.QueryNode, NodeUID: command.EnrollDataNode.NodeUID}}
		actionRequest := ReadRequest{RequestID: [16]byte{0x75}, Query: metastore.Query{Kind: metastore.QueryAction, ActionID: command.Admin.ActionID}}
		catalogRequest := ReadRequest{RequestID: [16]byte{0x76}, Query: metastore.Query{Kind: metastore.QueryControlCatalog}}
		nodeProof, err = m2bReadLinearizable(ctx, mesh, current, nodeRequest)
		if err != nil || !validRecoveredProof(nodeProof, nodeRequest.RequestID) {
			lastReadErr = err
			if lastReadErr == nil {
				lastReadErr = fmt.Errorf("node ReadProof无效: %+v", nodeProof)
			}
			return false
		}
		actionProof, err = m2bReadLinearizable(ctx, mesh, current, actionRequest)
		if err != nil || !validRecoveredProof(actionProof, actionRequest.RequestID) {
			lastReadErr = err
			if lastReadErr == nil {
				lastReadErr = fmt.Errorf("action ReadProof无效: %+v", actionProof)
			}
			return false
		}
		catalogProof, err = m2bReadLinearizable(ctx, mesh, current, catalogRequest)
		if err != nil || !validRecoveredProof(catalogProof, catalogRequest.RequestID) {
			lastReadErr = err
			if lastReadErr == nil {
				lastReadErr = fmt.Errorf("catalog ReadProof无效: %+v", catalogProof)
			}
			return false
		}
		if nodeProof.AppliedIndex != proof.AppliedIndex || actionProof.AppliedIndex != proof.AppliedIndex || catalogProof.AppliedIndex != proof.AppliedIndex {
			lastReadErr = fmt.Errorf("只读快照应用位置变化：operation=%d node=%d action=%d catalog=%d", proof.AppliedIndex, nodeProof.AppliedIndex, actionProof.AppliedIndex, catalogProof.AppliedIndex)
			return false
		}
		if nodeProof.Value.Found || nodeProof.Value.Node != nil || actionProof.Value.Found || actionProof.Value.Action != nil || !catalogProof.Value.Found || catalogProof.Value.Catalog == nil || !reflect.DeepEqual(*catalogProof.Value.Catalog, beforeCatalog) {
			lastReadErr = errors.New("NOT_FOUND同AppliedIndex快照的节点/回执/目录状态不一致")
			return false
		}
		return true
	}); err != nil {
		t.Fatalf("恢复quorum后无法完成线性快照读取：wait=%v lastReadErr=%v", err, lastReadErr)
	}
	t.Logf("恢复后原Action线性读取分支：found=%t term=%d readIndex=%d applied=%d commit=%d side-applied=[%d %d %d] lastReadErr=%v", recoveredProof.Value.Found, recoveredProof.ObservedTerm, recoveredProof.ReadIndex, recoveredProof.AppliedIndex, recoveredProof.CommitIndex, nodeProof.AppliedIndex, actionProof.AppliedIndex, catalogProof.AppliedIndex, lastReadErr)
	if retry := proposal.Done; retry == nil {
		t.Fatal("测试意外失去原提议结果通道")
	}
	if errors.Is(readErr, context.DeadlineExceeded) == false && !errors.Is(readErr, context.Canceled) {
		t.Logf("无 quorum 线性读因 raft/runner 错误返回：%v", readErr)
	}
}
