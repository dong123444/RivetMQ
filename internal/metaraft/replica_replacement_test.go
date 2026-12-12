package metaraft

import (
	"context"
	"errors"
	"path/filepath"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/queue"
	"go.etcd.io/raft/v3/raftpb"
)

func replicaReplacementPlanCommands(t *testing.T, cluster meta.ClusterUID, group meta.MetaGroupUID) ([]meta.Command, meta.Command, meta.Command) {
	t.Helper()
	commands := make([]meta.Command, 0, 19)
	nodes := []meta.NodeUID{"replacement-node-a", "replacement-node-b", "replacement-node-c", "replacement-node-d"}
	for i, uid := range nodes {
		register := m2bRegisterNodeCommand(uid, 24000+i)
		register.ClusterUID, register.MetaGroupUID = cluster, group
		commands = append(commands, register)
		node := register.RegisterNode.Node
		commands = append(commands, meta.Command{
			Kind: meta.CmdActivateNode, ClusterUID: cluster, MetaGroupUID: group,
			Admin: &meta.AdminContext{ActionID: meta.ActionID("replacement-activate-" + string(uid)), Principal: "operator", Reason: "replacement WAL fixture"},
			ActivateNode: &meta.ActivateNodeInput{
				NodeUID: uid, ExpectedRevision: node.Revision,
				Receipt: meta.InitReceipt{NodeUID: uid, Revision: node.Revision, Endpoints: node.Endpoints, Binding: node.Binding, BootID: [16]byte{byte(i + 1)}, Nonce: [16]byte{byte(i + 11)}, Capacity: 1},
			},
		})
	}

	partitions := []meta.PartitionDefinition{
		{UID: "replacement-partition-a", QueueUID: "replacement-queue", OwnerGroupUID: "replacement-owner-a", PlacementEpoch: 1, State: meta.PartitionCreating,
			Replicas: []meta.ReplicaPlacement{{NodeUID: nodes[0], ReplicaID: 11}, {NodeUID: nodes[1], ReplicaID: 12}, {NodeUID: nodes[2], ReplicaID: 13}}},
		{UID: "replacement-partition-b", QueueUID: "replacement-queue", OwnerGroupUID: "replacement-owner-b", PlacementEpoch: 1, State: meta.PartitionCreating,
			Replicas: []meta.ReplicaPlacement{{NodeUID: nodes[0], ReplicaID: 21}, {NodeUID: nodes[1], ReplicaID: 22}, {NodeUID: nodes[2], ReplicaID: 23}}},
	}
	definition := meta.QueueDefinition{
		UID: "replacement-queue", Name: "replacement-queue", Revision: 1,
		Policy: queue.DefaultTaskPolicy(1), RF: 3, LifecycleEpoch: 1,
		Mode: queue.ModeCreating, Partitions: []queue.PartitionUID{partitions[0].UID, partitions[1].UID},
	}
	commands = append(commands, meta.Command{
		Kind: meta.CmdCreateQueue, ClusterUID: cluster, MetaGroupUID: group,
		Admin:       &meta.AdminContext{ActionID: "replacement-create-queue", Principal: "operator", Reason: "replacement WAL fixture"},
		CreateQueue: &meta.CreateQueueInput{Definition: definition, Partitions: partitions},
	})
	attempt := meta.AttemptID{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}
	planDigest, err := meta.PlanDigest(definition, partitions)
	if err != nil {
		t.Fatalf("计算真实 Data 计划摘要失败: %v", err)
	}
	commands = append(commands, meta.Command{
		Kind: meta.CmdBeginQueueCreation, ClusterUID: cluster, MetaGroupUID: group,
		Admin:              &meta.AdminContext{ActionID: "replacement-begin-creation", Principal: "operator", Reason: "replacement WAL fixture"},
		BeginQueueCreation: &meta.BeginQueueCreationInput{QueueUID: definition.UID, ExpectedRevision: 1, AttemptID: attempt, PlanDigest: planDigest},
	})
	readiness := make([]meta.ReplicaReadiness, 0, 3)
	for p, partition := range partitions {
		peerIDs := make([]uint64, len(partition.Replicas))
		for i, replica := range partition.Replicas {
			peerIDs[i] = replica.ReplicaID
		}
		scope := logcodec.Scope{ClusterUID: string(cluster), QueueUID: definition.UID, OwnerGroupUID: partition.OwnerGroupUID, PartitionUID: partition.UID}
		genesisDigest, err := meta.GenesisDigest(scope, peerIDs)
		if err != nil {
			t.Fatalf("计算真实 Data Genesis 摘要失败: %v", err)
		}
		for i, replica := range partition.Replicas {
			n := p*len(partition.Replicas) + i
			receipt := meta.ReplicaReadiness{
				AttemptID: attempt, Scope: scope, NodeUID: replica.NodeUID, ReplicaID: replica.ReplicaID,
				PlacementEpoch: partition.PlacementEpoch, BootID: [16]byte{byte(n + 1)}, RunID: [16]byte{byte(n + 11)}, Nonce: [16]byte{byte(n + 21)},
				RuntimeEpoch: 1, CommitIndex: 4, AppliedIndex: 3, PersistedIndex: 3,
				GenesisPosition: queue.Position{Index: 2}, AppliedTerm: 1, GenesisDigest: genesisDigest,
				ConfState: raftpb.ConfState{Voters: append([]uint64(nil), peerIDs...)}, Enabled: true, RebuildComplete: true,
			}
			readiness = append(readiness, receipt)
			commands = append(commands, meta.Command{
				Kind: meta.CmdRecordReplicaReady, ClusterUID: cluster, MetaGroupUID: group,
				Admin:              &meta.AdminContext{ActionID: meta.ActionID("replacement-ready-" + string(rune('a'+n))), Principal: "operator", Reason: "replacement WAL fixture"},
				RecordReplicaReady: &meta.RecordReplicaReadyInput{Receipt: receipt},
			})
		}
	}
	readinessDigest, err := meta.ReadinessDigest(readiness)
	if err != nil {
		t.Fatalf("计算真实 Data readiness 摘要失败: %v", err)
	}
	commands = append(commands, meta.Command{
		Kind: meta.CmdActivateQueueCreation, ClusterUID: cluster, MetaGroupUID: group,
		Admin:                 &meta.AdminContext{ActionID: "replacement-activate-queue", Principal: "operator", Reason: "replacement WAL fixture"},
		ActivateQueueCreation: &meta.ActivateQueueCreationInput{QueueUID: definition.UID, AttemptID: attempt, ExpectedRevision: 1, ReceiptDigest: readinessDigest},
	})
	replacement := meta.Command{
		Kind: meta.CmdBeginReplicaReplacement, ClusterUID: cluster, MetaGroupUID: group,
		Admin: &meta.AdminContext{ActionID: "replacement-intent", Principal: "operator", Reason: "replace one RF3 replica", RequestID: "replacement-request", Source: "replica-replacement-test"},
		BeginReplicaReplacement: &meta.BeginReplicaReplacementInput{
			QueueUID: definition.UID, PartitionUID: partitions[0].UID, OwnerGroupUID: partitions[0].OwnerGroupUID,
			ExpectedQueueRevision: 2, ExpectedLifecycleEpoch: 1, ExpectedPlacementEpoch: 1,
			OldNodeUID: nodes[0], OldReplicaID: 11, TargetNodeUID: nodes[3], ExpectedTargetNodeRevision: 2,
			TargetReplicaID: 44, AttemptID: meta.AttemptID{31, 32, 33, 34, 35, 36, 37, 38, 39, 40, 41, 42, 43, 44, 45, 46},
		},
	}
	reuseReplicaID := meta.Command{
		Kind: meta.CmdBeginReplicaReplacement, ClusterUID: cluster, MetaGroupUID: group,
		Admin: &meta.AdminContext{ActionID: "replacement-intent-reuse-id", Principal: "operator", Reason: "reuse permanently reserved ReplicaID", RequestID: "replacement-request-reuse", Source: "replica-replacement-test"},
		BeginReplicaReplacement: &meta.BeginReplicaReplacementInput{
			QueueUID: definition.UID, PartitionUID: partitions[1].UID, OwnerGroupUID: partitions[1].OwnerGroupUID,
			ExpectedQueueRevision: 2, ExpectedLifecycleEpoch: 1, ExpectedPlacementEpoch: 1,
			OldNodeUID: nodes[0], OldReplicaID: 21, TargetNodeUID: nodes[3], ExpectedTargetNodeRevision: 2,
			TargetReplicaID: 44, AttemptID: meta.AttemptID{51, 52, 53, 54, 55, 56, 57, 58, 59, 60, 61, 62, 63, 64, 65, 66},
		},
	}
	return commands, replacement, reuseReplicaID
}

func commitReplicaReplacementPlanRF1(t *testing.T, ctx context.Context, runner *Runner, commands []meta.Command) {
	t.Helper()
	for _, command := range commands {
		result := m2deCommitOneRF1(t, ctx, runner, command)
		if result.Code != meta.CodeApplied {
			t.Fatalf("真实 Meta RF1 未应用 Data 计划命令 %s: %+v", command.Kind, result)
		}
	}
}

func awaitReplicaReplacementRF1(t *testing.T, ctx context.Context, runner *Runner, proposal Proposal) Outcome {
	t.Helper()
	for {
		select {
		case outcome := <-proposal.Done:
			return outcome
		default:
		}
		if err := runner.Tick(ctx); err != nil {
			t.Fatalf("推进真实 Meta RF1 提议失败: %v", err)
		}
	}
}

func proposeReplicaReplacementRF1(t *testing.T, ctx context.Context, runner *Runner, session auth.Session, command meta.Command) meta.Result {
	t.Helper()
	proposal, err := runner.ProposeAuthorized(ctx, session, command)
	if err != nil {
		t.Fatalf("RF1 授权替换提议失败: %v", err)
	}
	outcome := awaitReplicaReplacementRF1(t, ctx, runner, proposal)
	if outcome.Err != nil {
		t.Fatalf("RF1 授权替换提议未完成: %v", outcome.Err)
	}
	return outcome.Result
}

func assertReplicaReplacementIDReuseRejected(t *testing.T, ctx context.Context, runner *Runner, session auth.Session, command meta.Command) {
	t.Helper()
	lock, err := runner.ReadLocal(ctx, metastore.Query{Kind: metastore.QueryActiveReplicaReplacement, PartitionUID: command.BeginReplicaReplacement.PartitionUID})
	if err != nil || lock.Value.Found {
		t.Fatalf("ID 重用前目标分区必须无活动 replacement 锁: value=%+v err=%v", lock.Value, err)
	}
	result := proposeReplicaReplacementRF1(t, ctx, runner, session, command)
	if result.Code != meta.CodeConflict {
		t.Fatalf("WAL恢复后复用已预留 TargetReplicaID 应以冲突拒绝: %+v", result)
	}
	record, err := runner.ReadLocal(ctx, metastore.Query{Kind: metastore.QueryReplicaReplacement, ActionID: command.Admin.ActionID})
	if err != nil || record.Value.Found || record.Value.ReplicaReplacement != nil {
		t.Fatalf("ID 重用被拒后不得建立 replacement record: value=%+v err=%v", record.Value, err)
	}
}

func proposeReplicaReplacementRF3(t *testing.T, ctx context.Context, mesh *m2bMesh, leader *Runner, session auth.Session, command meta.Command) meta.Result {
	t.Helper()
	proposal, err := leader.ProposeAuthorized(ctx, session, command)
	if err != nil {
		t.Fatalf("真实 Meta RF3 授权提议失败: %v", err)
	}
	// 给异步传输留出投递时间，避免空转推进手动时钟导致多数派检查提前超时。
	for {
		select {
		case outcome, ok := <-proposal.Done:
			if !ok {
				t.Fatal("真实 Meta RF3 授权提议回执通道意外关闭")
			}
			if outcome.Err != nil {
				t.Fatalf("真实 Meta RF3 授权提议未完成: %v", outcome.Err)
			}
			return outcome.Result
		case <-ctx.Done():
			t.Fatalf("等待真实 Meta RF3 授权提议超时: %v", ctx.Err())
		case <-time.After(time.Millisecond):
			if err := mesh.tickAndDeliver(ctx); err != nil {
				t.Fatalf("推进真实 Meta RF3 授权提议失败: %v", err)
			}
		}
	}
}

func assertReplicaReplacementPersisted(t *testing.T, ctx context.Context, runner *Runner, command meta.Command) meta.ReplicaReplacementRecord {
	t.Helper()
	action := command.Admin.ActionID
	queries := []metastore.Query{
		{Kind: metastore.QueryReplicaReplacement, ActionID: action},
		{Kind: metastore.QueryActiveReplicaReplacement, PartitionUID: command.BeginReplicaReplacement.PartitionUID},
		{Kind: metastore.QueryPendingReplicaReplacements, Limit: 128},
	}
	values := make([]metastore.ReadValue, len(queries))
	for i, query := range queries {
		read, err := runner.ReadLocal(ctx, query)
		if err != nil {
			t.Fatalf("读取替换意图查询 %+v 失败: %v", query, err)
		}
		values[i] = read.Value
	}
	if !values[0].Found || values[0].ReplicaReplacement == nil || values[0].ReplicaReplacement.ActionID != action {
		t.Fatalf("缺少真实持久替换记录: %+v", values[0])
	}
	if !values[1].Found || values[1].ReplicaReplacement == nil || values[1].ReplicaReplacement.ActionID != action {
		t.Fatalf("缺少分区活动替换锁: %+v", values[1])
	}
	page := values[2].ReplicaReplacementPage
	if page == nil || page.AppliedIndex == 0 || len(page.Records) != 1 || page.Records[0].ActionID != action {
		t.Fatalf("pending 查询未返回唯一实际意图: %+v", page)
	}
	record := values[0].ReplicaReplacement.Clone()
	if record.TargetReplicaID != command.BeginReplicaReplacement.TargetReplicaID || record.CommitPosition.Index == 0 || record.TargetPlacementEpoch != 2 {
		t.Fatalf("替换记录未保留永久目标ID或计划位置: %+v", record)
	}
	return record
}

// refreshReplicaReplacementRF3FixtureSession 在RF3 WAL新Run后延续测试专用授权。
// ReadIndex/RunID/term来自真实quorum read；credential、role和security内容与
// metaAuthorizationFixtureWithSecret相同，是内存测试fixture，不表示安全状态由WAL恢复。
func refreshReplicaReplacementRF3FixtureSession(t *testing.T, ctx context.Context, mesh *m2bMesh, leader *Runner, gate *auth.Gate, rawSecret string, previousRunID [16]byte) auth.Session {
	t.Helper()
	request, err := gate.BeginProof(nil)
	if err != nil {
		t.Fatalf("为RF3新Run授权刷新开始proof失败: %v", err)
	}
	quorumProof, err := m2bReadLinearizable(ctx, mesh, leader, ReadRequest{
		RequestID: [16]byte{0xA2}, Query: metastore.Query{Kind: metastore.QueryMeta},
	})
	if err != nil {
		t.Fatalf("从RF3新leader取得真实quorum read proof失败: %v", err)
	}
	status := leader.Status()
	if quorumProof.ClusterUID != leader.identity.ClusterUID || quorumProof.MetaGroupUID != leader.identity.MetaGroupUID ||
		quorumProof.ReplicaID != leader.identity.ReplicaID || quorumProof.RunID == ([16]byte{}) || quorumProof.RunID != status.RunID || quorumProof.RunID == previousRunID ||
		quorumProof.ReadIndex == 0 || quorumProof.ObservedTerm == 0 || quorumProof.CommitIndex < quorumProof.AppliedIndex || quorumProof.AppliedIndex < quorumProof.ReadIndex {
		t.Fatalf("RF3新leader quorum read proof不绑定当前新Run或索引边界无效: proof=%+v status=%+v previousRun=%x", quorumProof, status, previousRunID)
	}
	if !quorumProof.Value.Found || quorumProof.Value.Meta.ClusterUID != quorumProof.ClusterUID {
		t.Fatalf("RF3新leader quorum read未返回绑定的Meta状态: proof=%+v", quorumProof)
	}

	keyID, secretHash, err := auth.ParseAPIKey(rawSecret)
	if err != nil {
		t.Fatalf("解析RF3授权fixture key失败: %v", err)
	}
	identity := request.Instance()
	registered, err := leader.ReadLocal(ctx, metastore.Query{Kind: metastore.QueryService, Instance: identity.Instance})
	if err != nil || registered.Value.Service == nil || registered.Value.Service.Stop != nil {
		t.Fatal("新Run缺少原真实登记", err)
	}
	role := meta.RoleRecord{ID: "empty", Revision: 1, Grants: []meta.Grant{{
		Permission: meta.PermissionClusterMembership,
		Resource:   meta.Resource{Kind: meta.ResourceCluster, ClusterUID: identity.ClusterUID},
	}}}
	credential := meta.CredentialRecord{
		ID: meta.KeyID(keyID), SecretHash: secretHash, Principal: "writer", Roles: []meta.RoleID{"empty"},
		Status: meta.CredentialActive, Revision: 1, SecurityEpoch: 1,
	}
	digest, err := meta.SecurityContentDigest([]meta.CredentialRecord{credential}, []meta.RoleRecord{role})
	if err != nil {
		t.Fatalf("计算RF3授权fixture security digest失败: %v", err)
	}
	snapshot := auth.Snapshot{
		ClusterUID: identity.ClusterUID, Claim: identity.Claim, Use: identity.Use,
		Security:    meta.SecurityState{Initialized: true, Epoch: 1, Digest: digest},
		Credentials: []meta.CredentialRecord{credential},
		Roles:       []meta.RoleRecord{role},
		Instance: meta.ServiceInstanceRecord{
			ClusterUID: identity.ClusterUID, ID: identity.Instance, PublicKey: identity.PublicKey,
			RegisteredPosition: registered.Value.Service.RegisteredPosition,
		},
		ServiceSession: &meta.ServiceSessionRecord{ClusterUID: identity.ClusterUID, NodeUID: identity.Instance.NodeUID, Epoch: identity.Instance.ServiceEpoch, Instance: identity.Instance, PublicKey: identity.PublicKey, Phase: meta.ServiceSessionClaimed, ClaimActionID: identity.Claim.ActionID, ClaimPosition: identity.Claim.Position},
	}
	proof := auth.AuthorityProof{
		RequestID: request.ID(), ClusterUID: quorumProof.ClusterUID, MetaGroupUID: quorumProof.MetaGroupUID,
		ReplicaID: quorumProof.ReplicaID, RunID: quorumProof.RunID, ReadIndex: quorumProof.ReadIndex,
		ObservedTerm: quorumProof.ObservedTerm, CommitIndex: quorumProof.CommitIndex, AppliedIndex: quorumProof.AppliedIndex,
		Claim: identity.Claim, Use: identity.Use, Snapshot: snapshot,
	}
	if _, err := gate.Install(request, proof); err != nil {
		t.Fatalf("用真实新Run quorum read边界刷新测试fixture授权失败: %v", err)
	}
	session, err := gate.Authenticate(rawSecret)
	if err != nil {
		t.Fatalf("使用刷新后的测试fixture授权重新认证失败: %v", err)
	}
	return session
}

func revokeClusterInspectForReplacementTest(t *testing.T, gate *auth.Gate, raw string) auth.Session {
	t.Helper()
	request, err := gate.BeginProof(nil)
	if err != nil {
		t.Fatal(err)
	}
	keyID, secretHash, err := auth.ParseAPIKey(raw)
	if err != nil {
		t.Fatal(err)
	}
	credential := meta.CredentialRecord{ID: meta.KeyID(keyID), SecretHash: secretHash, Principal: "writer", Roles: []meta.RoleID{"empty"}, Status: meta.CredentialActive, Revision: 2, SecurityEpoch: 2}
	role := meta.RoleRecord{ID: "empty", Revision: 2}
	digest, err := meta.SecurityContentDigest([]meta.CredentialRecord{credential}, []meta.RoleRecord{role})
	if err != nil {
		t.Fatal(err)
	}
	identity := auth.InstanceIdentity{ClusterUID: "cluster-m2b", MetaGroupUID: "meta-m2b", Instance: meta.ServiceInstanceID{NodeUID: "node-1", BootID: [16]byte{1}, ServiceEpoch: 1}, Use: meta.AuthorityManagement}
	identity.PublicKey[0] = 1
	identity.Claim = meta.ServiceClaim{ClusterUID: identity.ClusterUID, MetaGroupUID: identity.MetaGroupUID, Instance: identity.Instance, PublicKey: identity.PublicKey, ActionID: "test-meta-claim", Position: queue.Position{Index: 1}}
	proof := auth.AuthorityProof{
		RequestID: request.ID(), ClusterUID: identity.ClusterUID, MetaGroupUID: identity.MetaGroupUID,
		ReplicaID: 1, RunID: [16]byte{2}, ReadIndex: 3, ObservedTerm: 2, CommitIndex: 3, AppliedIndex: 3,
		Claim: identity.Claim, Use: identity.Use, Snapshot: auth.Snapshot{
			ClusterUID: identity.ClusterUID, Claim: identity.Claim, Use: identity.Use, Security: meta.SecurityState{Initialized: true, Epoch: 2, Digest: digest},
			Credentials: []meta.CredentialRecord{credential}, Roles: []meta.RoleRecord{role},
			Instance:       meta.ServiceInstanceRecord{ClusterUID: identity.ClusterUID, ID: identity.Instance, PublicKey: identity.PublicKey, RegisteredPosition: queue.Position{Index: 2}},
			ServiceSession: &meta.ServiceSessionRecord{ClusterUID: identity.ClusterUID, NodeUID: identity.Instance.NodeUID, Epoch: identity.Instance.ServiceEpoch, Instance: identity.Instance, PublicKey: identity.PublicKey, Phase: meta.ServiceSessionClaimed, ClaimActionID: identity.Claim.ActionID, ClaimPosition: identity.Claim.Position},
		},
	}
	if _, err := gate.Install(request, proof); err != nil {
		t.Fatalf("安装撤销 cluster.inspect 的新 authority proof 失败: %v", err)
	}
	newSession, err := gate.Authenticate(raw)
	if err != nil {
		t.Fatalf("在新 authority epoch 重新认证失败: %v", err)
	}
	if err := gate.Admit(newSession, auth.Admission{Scope: auth.ScopeCluster, Permission: auth.Permission(meta.PermissionClusterInspect)}, func() error { return nil }); !errors.Is(err, auth.ErrPermissionDenied) {
		t.Fatalf("新 authority proof 已撤销 cluster.inspect，当前授权仍放行: %v", err)
	}
	return newSession
}

func TestReplicaReplacementRF1IntentAndReservationSurviveFreshWALRun(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	root := filepath.Join(t.TempDir(), "replacement-rf1")
	options := Options{DataDir: root, Identity: m2bIdentity(1), ManualTicks: true, ManagementAuthority: managementReadAuthority(t)}
	runner, err := Open(options)
	if err != nil {
		t.Fatal(err)
	}
	registerRunnerCloseDiagnostics(t, runner)
	if err := m2bElectUntilReady(ctx, runner, 1); err != nil {
		t.Fatal(err)
	}
	commands, replacement, reuseReplicaID := replicaReplacementPlanCommands(t, options.Identity.ClusterUID, options.Identity.MetaGroupUID)
	commitReplicaReplacementPlanRF1(t, ctx, runner, commands)
	_, session, _ := managementReadFixtureRF1(t, ctx, runner, meta.PermissionClusterMembership)
	replacement.Admin.Principal = session.Principal()
	reuseReplicaID.Admin.Principal = session.Principal()
	proposal, err := runner.ProposeAuthorized(ctx, session, replacement)
	if err != nil {
		t.Fatalf("RF1 授权成员替换提议失败: %v", err)
	}
	outcome := awaitReplicaReplacementRF1(t, ctx, runner, proposal)
	if outcome.Err != nil || outcome.Result.Code != meta.CodeApplied {
		t.Fatalf("RF1 替换意图未提交: %+v", outcome)
	}
	first := assertReplicaReplacementPersisted(t, ctx, runner, replacement)
	oldRun := runner.Status().RunID
	if err := runner.Close(ctx); err != nil {
		t.Fatal(err)
	}
	runner, err = Open(options)
	if err != nil {
		t.Fatalf("从真实 Meta RF1 WAL 新 Run 重开失败: %v", err)
	}
	registerRunnerCloseDiagnostics(t, runner)
	if err := m2bElectUntilReady(ctx, runner, 1); err != nil {
		t.Fatal(err)
	}
	if runner.Status().RunID == oldRun {
		t.Fatal("RF1 WAL 重开没有建立新 Run")
	}
	recovered := assertReplicaReplacementPersisted(t, ctx, runner, replacement)
	if !reflect.DeepEqual(first, recovered) {
		t.Fatalf("RF1 WAL 重建改变 replacement record: first=%+v recovered=%+v", first, recovered)
	}
	assertReplicaReplacementIDReuseRejected(t, ctx, runner, session, reuseReplicaID)
	action, err := runner.ReadLocal(ctx, metastore.Query{Kind: metastore.QueryAction, ActionID: replacement.Admin.ActionID})
	if err != nil || !action.Value.Found || action.Value.Action == nil || action.Value.Action.FirstResult.Code != meta.CodeApplied || action.Value.Action.FirstResult.AppliedPosition != outcome.Result.AppliedPosition {
		t.Fatalf("RF1 WAL 重建未保留原 action 首次回执: value=%+v err=%v", action.Value, err)
	}
	replay, err := runner.ProposeAuthorized(ctx, session, replacement)
	if err != nil {
		t.Fatal(err)
	}
	replayOutcome := awaitReplicaReplacementRF1(t, ctx, runner, replay)
	if replayOutcome.Err != nil || replayOutcome.Result.Code != meta.CodeAlreadyApplied || replayOutcome.Result.AppliedPosition != outcome.Result.AppliedPosition {
		t.Fatalf("RF1 恢复后原 action 重放改变首次结果: %+v", replayOutcome)
	}
}

func TestReplicaReplacementRF3FailoverAndFullStopRebuildFromWAL(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	root := t.TempDir()
	mesh := &m2bMesh{runners: map[uint64]*Runner{}, queues: map[uint64][]meshMessage{}, offline: map[uint64]bool{}, partitioned: map[uint64]bool{}}
	dirs := map[uint64]string{}
	authority := managementReadAuthority(t)
	for id := uint64(1); id <= 3; id++ {
		dirs[id] = filepath.Join(root, "replica-"+string(rune('0'+id)))
		runner, err := Open(Options{DataDir: dirs[id], Identity: m2bRF3Identity(id), Transport: mesh, ManualTicks: true, ManagementAuthority: authority})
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
	commands, replacement, reuseReplicaID := replicaReplacementPlanCommands(t, leader.identity.ClusterUID, leader.identity.MetaGroupUID)
	for _, command := range commands {
		if err := m2bProposeCommitted(ctx, mesh, leader, command); err != nil {
			t.Fatalf("RF3 Data计划命令 %s 未在真实Meta Raft提交: %v", command.Kind, err)
		}
	}
	gate, session, rawSecret := managementReadFixture(t, leader, func(c meta.Command) meta.Result {
		if err := m2bProposeCommitted(ctx, mesh, leader, c); err != nil {
			t.Fatal(err)
		}
		a, err := leader.ReadLocal(ctx, metastore.Query{Kind: metastore.QueryAction, ActionID: c.Admin.ActionID})
		if err != nil || a.Value.Action == nil {
			t.Fatal("缺少真实来源准备回执", err)
		}
		return a.Value.Action.FirstResult
	}, func(q metastore.Query) metastore.ReadValue {
		v, err := leader.ReadLocal(ctx, q)
		if err != nil {
			t.Fatal(err)
		}
		return v.Value
	}, meta.PermissionClusterMembership)
	reuseReplicaID.Admin.Principal = session.Principal()
	proposalResult := proposeReplicaReplacementRF3(t, ctx, mesh, leader, session, replacement)
	if proposalResult.Code != meta.CodeApplied {
		t.Fatalf("RF3 替换意图未应用: %+v", proposalResult)
	}
	if err := m2bWait(ctx, mesh, func() bool {
		for _, runner := range mesh.runners {
			if runner.Status().AppliedIndex < proposalResult.AppliedPosition.Index {
				return false
			}
		}
		return true
	}); err != nil {
		t.Fatalf("RF3 replacement 未在全部 Meta voter 应用: %v", err)
	}
	oldLeader := leader.identity.ReplicaID
	mesh.mu.Lock()
	mesh.offline[oldLeader] = true
	mesh.mu.Unlock()
	newLeader, err := m2bWaitStableLeader(ctx, mesh, oldLeader)
	if err != nil {
		t.Fatalf("替换提交后 RF3 切主失败: %v", err)
	}
	actionProof, err := m2bReadLinearizable(ctx, mesh, newLeader, ReadRequest{RequestID: [16]byte{71}, Query: metastore.Query{Kind: metastore.QueryAction, ActionID: replacement.Admin.ActionID}})
	if err != nil || !actionProof.Value.Found || actionProof.Value.Action == nil || actionProof.Value.Action.FirstResult.Code != meta.CodeApplied || actionProof.ReadIndex == 0 {
		t.Fatalf("RF3 新leader未通过 quorum read 证明原 replacement action: proof=%+v err=%v", actionProof, err)
	}
	first := assertReplicaReplacementPersisted(t, ctx, newLeader, replacement)
	oldRunIDs := make(map[uint64][16]byte, len(mesh.runners))
	for _, runner := range mesh.runners {
		oldRunIDs[runner.identity.ReplicaID] = runner.Status().RunID
		if err := runner.Close(ctx); err != nil {
			t.Fatalf("全停前关闭 RF3 副本%d失败: %v", runner.identity.ReplicaID, err)
		}
	}
	mesh.runners = map[uint64]*Runner{}
	mesh.offline = map[uint64]bool{}
	mesh.queues = map[uint64][]meshMessage{}
	for id := uint64(1); id <= 3; id++ {
		runner, err := Open(Options{DataDir: dirs[id], Identity: m2bRF3Identity(id), Transport: mesh, ManualTicks: true, ManagementAuthority: authority})
		if err != nil {
			t.Fatalf("从副本%d完整WAL新Run重开失败: %v", id, err)
		}
		registerRunnerCloseDiagnostics(t, runner)
		mesh.runners[id] = runner
	}
	if err := m2bWait(ctx, mesh, func() bool {
		if m2bReadyLeader(mesh) == nil {
			return false
		}
		for _, runner := range mesh.runners {
			if !runner.Status().Ready || runner.Status().AppliedIndex < proposalResult.AppliedPosition.Index {
				return false
			}
		}
		return true
	}); err != nil {
		t.Fatalf("RF3 WAL 全停重建未恢复三 voter: %v", err)
	}
	for _, runner := range mesh.runners {
		oldRunID := oldRunIDs[runner.identity.ReplicaID]
		if oldRunID == ([16]byte{}) || runner.Status().RunID == ([16]byte{}) || runner.Status().RunID == oldRunID {
			t.Fatalf("RF3 voter %d 重开未建立非零新 RunID: old=%x new=%x", runner.identity.ReplicaID, oldRunID, runner.Status().RunID)
		}
		recovered := assertReplicaReplacementPersisted(t, ctx, runner, replacement)
		if !reflect.DeepEqual(first, recovered) {
			t.Fatalf("RF3 voter %d 重建 replacement 记录不一致: first=%+v recovered=%+v", runner.identity.ReplicaID, first, recovered)
		}
	}
	leader = m2bReadyLeader(mesh)
	lock, err := leader.ReadLocal(ctx, metastore.Query{Kind: metastore.QueryActiveReplicaReplacement, PartitionUID: reuseReplicaID.BeginReplicaReplacement.PartitionUID})
	if err != nil || lock.Value.Found {
		t.Fatalf("RF3 ID 重用前目标分区必须无活动 replacement 锁: value=%+v err=%v", lock.Value, err)
	}
	refreshedSession := refreshReplicaReplacementRF3FixtureSession(t, ctx, mesh, leader, gate, rawSecret, oldRunIDs[leader.identity.ReplicaID])
	reuseResult := proposeReplicaReplacementRF3(t, ctx, mesh, leader, refreshedSession, reuseReplicaID)
	if reuseResult.Code != meta.CodeConflict {
		t.Fatalf("RF3 WAL 恢复后复用已预留 TargetReplicaID 应被拒绝: %+v", reuseResult)
	}
	if err := m2bWait(ctx, mesh, func() bool {
		for _, runner := range mesh.runners {
			if runner.Status().AppliedIndex < reuseResult.AppliedPosition.Index {
				return false
			}
		}
		return true
	}); err != nil {
		t.Fatalf("RF3 ID 重用拒绝未在所有副本应用: %v", err)
	}
	for _, runner := range mesh.runners {
		record, err := runner.ReadLocal(ctx, metastore.Query{Kind: metastore.QueryReplicaReplacement, ActionID: reuseReplicaID.Admin.ActionID})
		if err != nil || record.Value.Found || record.Value.ReplicaReplacement != nil {
			t.Fatalf("RF3 voter %d ID 重用被拒后不得有新 record: value=%+v err=%v", runner.identity.ReplicaID, record.Value, err)
		}
	}
	leader = m2bReadyLeader(mesh)
	replay := proposeReplicaReplacementRF3(t, ctx, mesh, leader, refreshedSession, replacement)
	if replay.Code != meta.CodeAlreadyApplied || replay.AppliedPosition != proposalResult.AppliedPosition {
		t.Fatalf("RF3 WAL 重建后原 action 重放改变首次结果: %+v", replay)
	}
}

func TestReplicaReplacementReadAuthorizationReleaseRechecksCurrentGate(t *testing.T) {
	for _, mode := range []string{"cancel", "revoke", "close"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			gate, session, secret := metaAuthorizationFixtureWithSecret(t, meta.PermissionClusterInspect)
			runner, err := Open(Options{DataDir: t.TempDir(), Identity: m2bIdentity(1), ManualTicks: true, ManagementAuthority: boundMetaAuthority(t, gate)})
			if err != nil {
				t.Fatal(err)
			}
			registerRunnerCloseDiagnostics(t, runner)
			if err := m2bElectUntilReady(ctx, runner, 1); err != nil {
				t.Fatal(err)
			}
			query := metastore.Query{Kind: metastore.QueryReplicaReplacement, ActionID: "missing-replacement"}
			readStarted, releaseReader := make(chan struct{}), make(chan struct{})
			var releaseReaderOnce sync.Once
			release := func() { releaseReaderOnce.Do(func() { close(releaseReader) }) }
			t.Cleanup(release)
			readCtx, cancelRead := context.WithCancel(ctx)
			defer cancelRead()
			result := make(chan error, 1)
			go func() {
				_, readErr := runner.ReadMetaAuthorizedWithReader(readCtx, session, query, func(_ context.Context, request ReadRequest) (ReadProof, error) {
					close(readStarted)
					<-releaseReader
					return ReadProof{RequestID: request.RequestID, ClusterUID: runner.identity.ClusterUID, MetaGroupUID: runner.identity.MetaGroupUID,
						ManagementClaim: request.Query.ManagementClaim,
						ReplicaID:       1, RunID: [16]byte{1}, ReadIndex: 2, ObservedTerm: 1, CommitIndex: 2, AppliedIndex: 2}, nil
				})
				result <- readErr
			}()
			select {
			case <-readStarted:
			case <-ctx.Done():
				t.Fatal("授权读取未进入 Reader")
			}
			var closeDone chan error
			switch mode {
			case "cancel":
				cancelRead()
			case "revoke":
				revokeClusterInspectForReplacementTest(t, gate, secret)
			case "close":
				closeDone = make(chan error, 1)
				go func() { closeDone <- runner.Close(ctx) }()
				deadline := time.Now().Add(time.Second)
				for !runner.closingRequested() && time.Now().Before(deadline) {
					time.Sleep(time.Millisecond)
				}
				if !runner.closingRequested() {
					t.Fatal("Close 请求未在授权 Reader 释放前到达")
				}
			}
			release()
			if closeDone != nil {
				if err := <-closeDone; err != nil {
					t.Fatalf("结果释放门控期间关闭 Runner 失败: %v", err)
				}
			}
			select {
			case readErr := <-result:
				if readErr == nil {
					t.Fatal("取消、撤权或关闭之后仍发布了授权读取结果")
				}
			case <-ctx.Done():
				t.Fatal("授权结果发布复检没有结束")
			}
			_ = runner.Close(context.Background())
		})
	}
}

func TestReplicaReplacementUnknownAfterCompletionHookRecoversByOriginalAction(t *testing.T) {
	for _, mode := range []string{"cancel", "close"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
			defer cancel()
			root := filepath.Join(t.TempDir(), "replacement-unknown-"+mode)
			entered, release := make(chan struct{}), make(chan struct{})
			var releaseOnce sync.Once
			unblock := func() { releaseOnce.Do(func() { close(release) }) }
			t.Cleanup(unblock)
			var armedFlag atomic.Bool
			hook := func(point metastore.Point) error {
				if point == metastore.BeforeCompletion && armedFlag.CompareAndSwap(true, false) {
					close(entered)
					<-release
				}
				return nil
			}
			options := Options{DataDir: root, Identity: m2bIdentity(1), ManualTicks: true, ManagementAuthority: managementReadAuthority(t), Hook: hook}
			runner, err := Open(options)
			if err != nil {
				t.Fatal(err)
			}
			registerRunnerCloseDiagnostics(t, runner)
			t.Cleanup(unblock)
			if err := m2bElectUntilReady(ctx, runner, 1); err != nil {
				t.Fatal(err)
			}
			commands, replacement, reuseReplicaID := replicaReplacementPlanCommands(t, options.Identity.ClusterUID, options.Identity.MetaGroupUID)
			commitReplicaReplacementPlanRF1(t, ctx, runner, commands)
			_, session, _ := managementReadFixtureRF1(t, ctx, runner, meta.PermissionClusterMembership)
			replacement.Admin.Principal = session.Principal()
			reuseReplicaID.Admin.Principal = session.Principal()
			proposalCtx, cancelProposal := context.WithCancel(ctx)
			defer cancelProposal()
			armedFlag.Store(true)
			proposal, err := runner.ProposeAuthorized(proposalCtx, session, replacement)
			if err != nil {
				t.Fatalf("接纳替换意图失败: %v", err)
			}
			tickDone := make(chan error, 1)
			go func() { tickDone <- runner.Tick(ctx) }()
			select {
			case <-entered:
			case <-ctx.Done():
				t.Fatal("替换已提交但未进入 BeforeCompletion hook")
			}
			var closeDone chan error
			if mode == "cancel" {
				cancelProposal()
			} else {
				closeDone = make(chan error, 1)
				go func() { closeDone <- runner.Close(ctx) }()
				deadline := time.Now().Add(time.Second)
				for !runner.closingRequested() && time.Now().Before(deadline) {
					time.Sleep(time.Millisecond)
				}
				if !runner.closingRequested() {
					t.Fatal("Close 请求未在 completion hook 释放前到达")
				}
			}
			unblock()
			if err := <-tickDone; err != nil && !errors.Is(err, errClosed) {
				t.Fatalf("释放 completion hook 后 Tick 失败: %v", err)
			}
			if closeDone != nil {
				if err := <-closeDone; err != nil {
					t.Fatalf("关闭未知结果 Runner 失败: %v", err)
				}
			}
			select {
			case outcome := <-proposal.Done:
				if !errors.Is(outcome.Err, errUnknown) {
					t.Fatalf("接纳后取消/关闭应返回UNKNOWN: %+v", outcome)
				}
			case <-ctx.Done():
				t.Fatal("未知结果提议没有结束")
			}
			if mode == "cancel" {
				if err := runner.Close(ctx); err != nil {
					t.Fatal(err)
				}
			}
			runner, err = Open(options)
			if err != nil {
				t.Fatalf("未知结果后从真实 WAL 新 Run 重开失败: %v", err)
			}
			registerRunnerCloseDiagnostics(t, runner)
			if err := m2bElectUntilReady(ctx, runner, 1); err != nil {
				t.Fatal(err)
			}
			assertReplicaReplacementPersisted(t, ctx, runner, replacement)
			action, err := runner.ReadLocal(ctx, metastore.Query{Kind: metastore.QueryAction, ActionID: replacement.Admin.ActionID})
			if err != nil || !action.Value.Found || action.Value.Action == nil || action.Value.Action.FirstResult.Code != meta.CodeApplied {
				t.Fatalf("原 action 查询未恢复未知提议首次结果: value=%+v err=%v", action.Value, err)
			}
			assertReplicaReplacementIDReuseRejected(t, ctx, runner, session, reuseReplicaID)
		})
	}
}
