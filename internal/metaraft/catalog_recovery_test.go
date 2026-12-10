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
)

func TestCatalogAdmissionClosed(t *testing.T) {
	gate, session := metaAuthorizationFixture(t, meta.PermissionClusterMembership)
	runner := &Runner{options: Options{ManagementAuthority: boundMetaAuthority(t, gate)}, identity: m2bIdentity(1)}
	command := meta.Command{Kind: meta.CmdEnableControlCatalog, ClusterUID: "cluster-m2b", MetaGroupUID: "meta-m2b"}
	if _, err := runner.ProposeAuthorized(context.Background(), session, command); !errors.Is(err, auth.ErrPermissionDenied) {
		t.Fatalf("目录启用不应由授权入口接纳：%v", err)
	}
	reads := 0
	_, err := runner.ReadMetaAuthorizedWithReader(context.Background(), session, metastore.Query{Kind: metastore.QueryKind("CONTROL_CATALOG")},
		func(context.Context, ReadRequest) (ReadProof, error) {
			reads++
			return ReadProof{}, nil
		})
	if !errors.Is(err, auth.ErrPermissionDenied) || reads != 0 {
		t.Fatalf("内部目录不应由授权入口读取：err=%v reads=%d", err, reads)
	}
}

func catalogVoterFixtureCommands(id metastore.Identity) []meta.Command {
	commands := make([]meta.Command, 0, len(id.InitialPeers)*2)
	for i, peer := range id.InitialPeers {
		register := m2bRegisterNodeCommand(peer.NodeUID, 26000+i)
		register.ClusterUID, register.MetaGroupUID = id.ClusterUID, id.MetaGroupUID
		node := register.RegisterNode.Node
		commands = append(commands, register, meta.Command{
			Kind: meta.CmdActivateNode, ClusterUID: id.ClusterUID, MetaGroupUID: id.MetaGroupUID,
			Admin: &meta.AdminContext{ActionID: meta.ActionID("catalog-voter-activate-" + string(peer.NodeUID)), Principal: "test-admin", Reason: "准备目录恢复测试节点"},
			ActivateNode: &meta.ActivateNodeInput{NodeUID: peer.NodeUID, ExpectedRevision: node.Revision,
				Receipt: meta.InitReceipt{NodeUID: peer.NodeUID, Revision: node.Revision, Endpoints: node.Endpoints, Binding: node.Binding,
					BootID: [16]byte{byte(i + 1)}, Nonce: [16]byte{byte(i + 10)}, Capacity: 1}},
		})
	}
	return commands
}

func catalogEnableFixture(t *testing.T, ctx context.Context, runner *Runner) meta.Command {
	t.Helper()
	read, err := runner.ReadLocal(ctx, metastore.Query{Kind: metastore.QueryClusterNodes})
	if err != nil || !read.Value.Found || len(read.Value.Nodes) == 0 {
		t.Fatalf("读取完整节点清单失败：nodes=%+v err=%v", read.Value.Nodes, err)
	}
	voters := make(map[meta.NodeUID]bool, len(runner.identity.InitialPeers))
	for _, peer := range runner.identity.InitialPeers {
		voters[peer.NodeUID] = true
	}
	attributes := make([]meta.NodeAttributes, 0, len(read.Value.Nodes))
	for _, node := range read.Value.Nodes {
		if node.State != meta.NodeActive {
			t.Fatalf("目录恢复夹具节点未 ACTIVE：%+v", node)
		}
		roles := meta.NodeRoleData
		if voters[node.UID] {
			roles |= meta.NodeRoleController
		}
		attributes = append(attributes, meta.NodeAttributes{NodeUID: node.UID, NodeRevision: node.Revision, Roles: roles, FaultDomain: "zone-a"})
	}
	command := meta.Command{
		Kind: meta.CmdEnableControlCatalog, ClusterUID: runner.identity.ClusterUID, MetaGroupUID: runner.identity.MetaGroupUID,
		Admin:                &meta.AdminContext{ActionID: "catalog-enable-wal", Principal: "test-admin", Reason: "验证目录 WAL 恢复"},
		EnableControlCatalog: &meta.EnableControlCatalogInput{ExpectedFeatureRevision: 0, Attributes: attributes},
	}
	if err := command.Validate(); err != nil {
		t.Fatalf("目录恢复测试命令无效：%v", err)
	}
	return command
}

func catalogCommitRF1(t *testing.T, ctx context.Context, runner *Runner, command meta.Command) meta.Result {
	t.Helper()
	proposal, err := runner.Propose(ctx, command)
	if err != nil {
		t.Fatalf("提交 %s 失败：%v", command.Kind, err)
	}
	outcome := awaitReplicaReplacementRF1(t, ctx, runner, proposal)
	if outcome.Err != nil {
		t.Fatalf("应用 %s 失败：%v", command.Kind, outcome.Err)
	}
	return outcome.Result
}

func catalogCommitRF3(t *testing.T, ctx context.Context, mesh *m2bMesh, runner *Runner, command meta.Command) meta.Result {
	t.Helper()
	proposal, err := runner.Propose(ctx, command)
	if err != nil {
		t.Fatalf("RF3 提交 %s 失败：%v", command.Kind, err)
	}
	for {
		select {
		case outcome, ok := <-proposal.Done:
			if !ok || outcome.Err != nil {
				t.Fatalf("RF3 应用 %s 失败：outcome=%+v", command.Kind, outcome)
			}
			return outcome.Result
		default:
		}
		if err := mesh.tickAndDeliver(ctx); err != nil {
			t.Fatalf("RF3 推进 %s 失败：%v", command.Kind, err)
		}
		select {
		case <-ctx.Done():
			t.Fatalf("RF3 提交 %s 超时：%v", command.Kind, ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}
}

func readCatalogLocal(t *testing.T, ctx context.Context, runner *Runner, action meta.ActionID) (meta.CatalogSnapshot, meta.ActionReceipt) {
	t.Helper()
	read, err := runner.ReadLocal(ctx, metastore.Query{Kind: metastore.QueryKind("CONTROL_CATALOG")})
	if err != nil || !read.Value.Found || read.Value.Catalog == nil {
		t.Fatalf("读取目录失败：value=%+v err=%v", read.Value, err)
	}
	receipt, err := runner.ReadLocal(ctx, metastore.Query{Kind: metastore.QueryAction, ActionID: action})
	if err != nil || !receipt.Value.Found || receipt.Value.Action == nil {
		t.Fatalf("读取目录首次回执失败：value=%+v err=%v", receipt.Value, err)
	}
	operation, err := runner.ReadLocal(ctx, metastore.Query{Kind: metastore.QueryOperation, ActionID: action})
	if err != nil || !operation.Value.Found || operation.Value.Operation == nil ||
		operation.Value.Operation.Kind != meta.CmdEnableControlCatalog || operation.Value.Operation.Execution != nil ||
		operation.Value.Operation.FirstResult != receipt.Value.Action.FirstResult {
		t.Fatalf("目录首次回执未接入统一操作查询：value=%+v err=%v", operation.Value, err)
	}
	return read.Value.Catalog.Clone(), *receipt.Value.Action
}

func TestCatalogRF1WALRecovery(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	options := Options{DataDir: filepath.Join(t.TempDir(), "catalog-rf1"), Identity: m2bIdentity(1), ManualTicks: true}
	runner, err := Open(options)
	if err != nil {
		t.Fatal(err)
	}
	registerRunnerCloseDiagnostics(t, runner)
	if err := m2bElectUntilReady(ctx, runner, 1); err != nil {
		t.Fatal(err)
	}
	commands, replacement, _ := replicaReplacementPlanCommands(t, options.Identity.ClusterUID, options.Identity.MetaGroupUID)
	commands = append(catalogVoterFixtureCommands(options.Identity), commands...)
	for _, command := range append(commands, replacement) {
		if result := catalogCommitRF1(t, ctx, runner, command); result.Code != meta.CodeApplied {
			t.Fatalf("RF1 夹具命令 %s 未应用：%+v", command.Kind, result)
		}
	}
	enable := catalogEnableFixture(t, ctx, runner)
	result := catalogCommitRF1(t, ctx, runner, enable)
	if result.Code != meta.CodeApplied {
		t.Fatalf("RF1 目录未启用：%+v", result)
	}
	beforeCatalog, beforeReceipt := readCatalogLocal(t, ctx, runner, enable.Admin.ActionID)
	beforeReplacement := assertReplicaReplacementPersisted(t, ctx, runner, replacement)
	oldRun := runner.Status().RunID
	if err := runner.Close(ctx); err != nil {
		t.Fatal(err)
	}
	runner, err = Open(options)
	if err != nil {
		t.Fatalf("RF1 WAL 重开失败：%v", err)
	}
	registerRunnerCloseDiagnostics(t, runner)
	if err := m2bElectUntilReady(ctx, runner, 1); err != nil {
		t.Fatal(err)
	}
	if runner.Status().RunID == oldRun || runner.Status().RunID == ([16]byte{}) {
		t.Fatal("RF1 WAL 重开必须产生新的 RunID")
	}
	afterCatalog, afterReceipt := readCatalogLocal(t, ctx, runner, enable.Admin.ActionID)
	if !reflect.DeepEqual(beforeCatalog, afterCatalog) || beforeReceipt != afterReceipt {
		t.Fatalf("RF1 WAL 恢复改变目录或首次回执：before=%+v after=%+v", beforeCatalog, afterCatalog)
	}
	if got := assertReplicaReplacementPersisted(t, ctx, runner, replacement); !reflect.DeepEqual(beforeReplacement, got) {
		t.Fatalf("RF1 WAL 恢复改变旧 replacement：before=%+v after=%+v", beforeReplacement, got)
	}
	if replay := catalogCommitRF1(t, ctx, runner, enable); replay.Code != meta.CodeAlreadyApplied || replay.AppliedPosition != result.AppliedPosition {
		t.Fatalf("RF1 重开后同 ID 重放未保留首次结果：%+v", replay)
	}
}

func TestCatalogRF3FailoverRecovery(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	root := t.TempDir()
	mesh := &m2bMesh{runners: map[uint64]*Runner{}, queues: map[uint64][]meshMessage{}, offline: map[uint64]bool{}, partitioned: map[uint64]bool{}}
	dirs := make(map[uint64]string, 3)
	for id := uint64(1); id <= 3; id++ {
		dirs[id] = filepath.Join(root, fmt.Sprintf("catalog-%d", id))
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
	commands, replacement, _ := replicaReplacementPlanCommands(t, leader.identity.ClusterUID, leader.identity.MetaGroupUID)
	commands = append(catalogVoterFixtureCommands(leader.identity), commands...)
	for _, command := range append(commands, replacement) {
		if result := catalogCommitRF3(t, ctx, mesh, leader, command); result.Code != meta.CodeApplied {
			t.Fatalf("RF3 夹具命令 %s 未应用：%+v", command.Kind, result)
		}
	}
	enable := catalogEnableFixture(t, ctx, leader)
	result := catalogCommitRF3(t, ctx, mesh, leader, enable)
	if result.Code != meta.CodeApplied {
		t.Fatalf("RF3 目录未启用：%+v", result)
	}
	if err := m2bWait(ctx, mesh, func() bool {
		for _, runner := range mesh.runners {
			if runner.Status().AppliedIndex < result.AppliedPosition.Index {
				return false
			}
		}
		return true
	}); err != nil {
		t.Fatalf("RF3 目录未应用到全部 voter：%v", err)
	}
	beforeCatalog, beforeReceipt := readCatalogLocal(t, ctx, leader, enable.Admin.ActionID)
	beforeReplacement := assertReplicaReplacementPersisted(t, ctx, leader, replacement)
	oldLeader := leader.identity.ReplicaID
	mesh.mu.Lock()
	mesh.offline[oldLeader] = true
	mesh.mu.Unlock()
	newLeader, err := m2bWaitStableLeader(ctx, mesh, oldLeader)
	if err != nil {
		t.Fatalf("RF3 切主失败：%v", err)
	}
	proof, err := m2bReadLinearizable(ctx, mesh, newLeader, ReadRequest{RequestID: [16]byte{0x61}, Query: metastore.Query{Kind: metastore.QueryKind("CONTROL_CATALOG")}})
	if err != nil || !proof.Value.Found || proof.Value.Catalog == nil || proof.ReadIndex == 0 || !reflect.DeepEqual(beforeCatalog, *proof.Value.Catalog) {
		t.Fatalf("RF3 新 leader 未通过线性读恢复目录：proof=%+v err=%v", proof, err)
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
			if !runner.Status().Ready || runner.Status().AppliedIndex < result.AppliedPosition.Index {
				return false
			}
		}
		return true
	}); err != nil {
		t.Fatalf("RF3 WAL 全停重建失败：%v", err)
	}
	for id, runner := range mesh.runners {
		if runner.Status().RunID == ([16]byte{}) || runner.Status().RunID == oldRuns[id] {
			t.Fatalf("RF3 voter %d 重开未建立新 RunID", id)
		}
		gotCatalog, gotReceipt := readCatalogLocal(t, ctx, runner, enable.Admin.ActionID)
		if !reflect.DeepEqual(beforeCatalog, gotCatalog) || beforeReceipt != gotReceipt {
			t.Fatalf("RF3 voter %d 恢复目录或回执不一致", id)
		}
		if got := assertReplicaReplacementPersisted(t, ctx, runner, replacement); !reflect.DeepEqual(beforeReplacement, got) {
			t.Fatalf("RF3 voter %d 恢复旧 replacement 不一致", id)
		}
	}
}
