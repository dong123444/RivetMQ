package metaraft

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"sort"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/queue"
)

type m2deCommitFunc func(meta.Command) meta.Result
type m2deReadFunc func(metastore.Query) metastore.ReadValue

func TestServiceV9LiveRF1GrantTakeoverStopAndWALReopen(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	options := Options{DataDir: filepath.Join(t.TempDir(), "service-v9-live"), Identity: m2bIdentity(1), ManualTicks: true, BootstrapDigest: [32]byte{9}}
	r, err := Open(options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = r.Close(context.Background()) })
	registerRunnerCloseDiagnostics(t, r)
	if err = m2bElectUntilReady(ctx, r, 1); err != nil {
		t.Fatal(err)
	}
	node := enrollmentActivateNode(t, ctx, r, r.identity.NodeUID, 28900)
	catalog := enrollmentEnableCommand(t, ctx, r)
	for i := range catalog.EnableControlCatalog.Attributes {
		catalog.EnableControlCatalog.Attributes[i].Roles = meta.NodeRoleController | meta.NodeRoleData
	}
	if result := enrollmentResultRF1(t, ctx, r, catalog); result.Code != meta.CodeApplied {
		t.Fatal("目录属性初始化失败", result)
	}
	commit := func(c meta.Command) meta.Result { return m2deCommitOneRF1(t, ctx, r, c) }
	applied := func(c meta.Command) meta.Result { return m2deCommitApplied(t, commit, c) }
	read := func(q metastore.Query) metastore.ReadValue {
		v, e := r.ReadLocal(ctx, q)
		if e != nil {
			t.Fatal(e)
		}
		return v.Value
	}
	cluster, group := r.identity.ClusterUID, r.identity.MetaGroupUID
	applied(m2deBootstrap(t, cluster, group))
	start := func(action string, epoch uint64, old, boot byte) (meta.Command, ed25519.PrivateKey) {
		seed := make([]byte, ed25519.SeedSize)
		seed[0] = boot
		key := ed25519.NewKeyFromSeed(seed)
		var public [32]byte
		copy(public[:], key.Public().(ed25519.PublicKey))
		in := meta.BeginServiceTakeoverInput{NodeUID: node.UID, ExpectedEpoch: epoch, Start: meta.ServiceStartProof{Identity: meta.ServiceBootIdentity{NodeUID: node.UID, BootID: [16]byte{boot}}, PublicKey: public, Nonce: [16]byte{boot, 1}}, Receipt: meta.InitReceipt{NodeUID: node.UID, Revision: node.Revision, Endpoints: node.Endpoints, Binding: node.Binding, BootID: [16]byte{boot}, Nonce: [16]byte{boot, 2}, Capacity: 1}}
		if epoch != 0 {
			in.ExpectedBootID = [16]byte{old}
		}
		admin := m2deAdmin(action)
		in.Start.Signature = ed25519.Sign(key, meta.ServiceStartSigningBytes(cluster, group, *admin, in))
		return meta.Command{Kind: meta.CmdBeginServiceTakeover, ClusterUID: cluster, MetaGroupUID: group, Admin: admin, BeginServiceTakeover: &in}, key
	}
	first, key := start("v9-claim", 0, 0, 91)
	claimed := applied(first)
	claim := meta.ServiceClaim{ClusterUID: cluster, MetaGroupUID: group, Instance: meta.ServiceInstanceID{NodeUID: node.UID, ServiceEpoch: 1, BootID: [16]byte{91}}, PublicKey: first.BeginServiceTakeover.Start.PublicKey, ActionID: first.Admin.ActionID, Position: claimed.AppliedPosition}
	register := meta.RegisterServiceInput{Claim: claim, Instance: claim.Instance, PublicKey: claim.PublicKey, ProofNonce: [16]byte{92}}
	register.ProofSignature = ed25519.Sign(key, meta.ServiceRegistrationSigningBytes(cluster, register))
	registration := meta.Command{Kind: meta.CmdRegisterService, ClusterUID: cluster, MetaGroupUID: group, Admin: m2deAdmin("v9-register"), RegisterService: &register}
	registered := applied(registration)
	create := meta.Command{Kind: meta.CmdCreateQueue, ClusterUID: cluster, MetaGroupUID: group, Admin: m2deAdmin("v9-create"), CreateQueue: &meta.CreateQueueInput{Definition: meta.QueueDefinition{UID: "v9-q", Name: "v9-q", Revision: 1, Policy: queue.DefaultTaskPolicy(1), RF: 1, DevelopmentSingleNode: true, LifecycleEpoch: 1, Mode: queue.ModeCreating, Partitions: []queue.PartitionUID{"v9-p"}}, Partitions: []meta.PartitionDefinition{{UID: "v9-p", QueueUID: "v9-q", OwnerGroupUID: "v9-owner", PlacementEpoch: 1, State: meta.PartitionCreating, Replicas: []meta.ReplicaPlacement{{NodeUID: node.UID, ReplicaID: 11}}}}}}
	applied(create)
	plan, e := meta.PlanDigest(create.CreateQueue.Definition, create.CreateQueue.Partitions)
	if e != nil {
		t.Fatal(e)
	}
	attempt := meta.AttemptID{93}
	begin := meta.Command{Kind: meta.CmdBeginQueueCreation, ClusterUID: cluster, MetaGroupUID: group, Admin: m2deAdmin("v9-begin"), BeginQueueCreation: &meta.BeginQueueCreationInput{QueueUID: "v9-q", ExpectedRevision: 1, AttemptID: attempt, PlanDigest: plan}}
	begun := applied(begin)
	scope := logcodec.Scope{ClusterUID: string(cluster), QueueUID: "v9-q", OwnerGroupUID: "v9-owner", PartitionUID: "v9-p"}
	genesis, e := meta.GenesisDigest(scope, []uint64{11})
	if e != nil {
		t.Fatal(e)
	}
	// 这里是Meta协议的受信ready夹具，不冒充真实Data Raft quorum或消息服务验收。
	ready := meta.ReplicaReadiness{AttemptID: attempt, Scope: scope, NodeUID: node.UID, ReplicaID: 11, PlacementEpoch: 1, BootID: [16]byte{94}, RunID: [16]byte{95}, Nonce: [16]byte{96}, RuntimeEpoch: 1, CommitIndex: begun.AppliedPosition.Index, AppliedIndex: begun.AppliedPosition.Index, PersistedIndex: begun.AppliedPosition.Index, GenesisPosition: queue.Position{Index: 2}, AppliedTerm: 1, GenesisDigest: genesis, Enabled: true, RebuildComplete: true}
	ready.ConfState.Voters = []uint64{11}
	applied(meta.Command{Kind: meta.CmdRecordReplicaReady, ClusterUID: cluster, MetaGroupUID: group, Admin: m2deAdmin("v9-ready"), RecordReplicaReady: &meta.RecordReplicaReadyInput{Receipt: ready}})
	digest, e := meta.ReadinessDigest([]meta.ReplicaReadiness{ready})
	if e != nil {
		t.Fatal(e)
	}
	applied(meta.Command{Kind: meta.CmdActivateQueueCreation, ClusterUID: cluster, MetaGroupUID: group, Admin: m2deAdmin("v9-activate"), ActivateQueueCreation: &meta.ActivateQueueCreationInput{QueueUID: "v9-q", AttemptID: attempt, ExpectedRevision: 1, ReceiptDigest: digest}})
	topology := read(metastore.Query{Kind: metastore.QueryQueueTopology, QueueUID: "v9-q"}).Topology
	if topology == nil {
		t.Fatal("缺少真实已激活拓扑")
	}
	part := topology.Partitions[0]
	placement, e := meta.ServiceTargetPlacementDigest(part)
	if e != nil {
		t.Fatal(e)
	}
	snapshot := read(metastore.Query{Kind: metastore.QueryAuthSnapshot, Authority: &metastore.AuthorityQuery{Claim: claim, Use: meta.AuthorityManagement, Instance: claim.Instance, PublicKey: claim.PublicKey}}).AuthSnapshot
	if snapshot == nil {
		t.Fatal("缺少真实安全快照")
	}
	in := meta.GrantServiceDataInput{Claim: claim, SecurityEpoch: snapshot.Security.Epoch, SecurityDigest: snapshot.Security.Digest, Nonce: [16]byte{97}, Targets: []queue.ServiceTarget{{ClusterUID: string(cluster), MetaGroupUID: string(group), QueueUID: "v9-q", PartitionUID: "v9-p", OwnerGroupUID: "v9-owner", LifecycleEpoch: topology.Definition.LifecycleEpoch, PlacementEpoch: part.PlacementEpoch, PlacementDigest: placement}}}
	admin := m2deAdmin("v9-grant")
	message, e := meta.ServiceDataGrantSigningBytes(*admin, in)
	if e != nil {
		t.Fatal(e)
	}
	in.Signature = ed25519.Sign(key, message)
	grant := meta.Command{Kind: meta.CmdGrantServiceData, ClusterUID: cluster, MetaGroupUID: group, Admin: admin, GrantServiceData: &in}
	granted := applied(grant)
	m2deRecordTargetProtocolFixture(t, grant, granted, key, "v9-observe", 101, commit)
	install := meta.ServiceInstallReceipt{Claim: claim, Use: meta.AuthorityManagement, ClusterUID: cluster, Instance: claim.Instance, PublicKey: claim.PublicKey, SecurityEpoch: snapshot.Security.Epoch, SecurityDigest: snapshot.Security.Digest, ReadIndex: granted.AppliedPosition.Index, AppliedIndex: granted.AppliedPosition.Index, CommitIndex: granted.AppliedPosition.Index, Nonce: [16]byte{98}}
	install.Signature = ed25519.Sign(key, meta.ServiceInstallSigningBytes(install))
	applied(meta.Command{Kind: meta.CmdRecordServiceInstall, ClusterUID: cluster, MetaGroupUID: group, Admin: m2deAdmin("v9-install"), RecordServiceInstall: &meta.RecordServiceInstallInput{Receipt: install}})

	dataInstall := install.Clone()
	dataInstall.Use = meta.AuthorityData
	dataInstall.ReadIndex = r.Status().AppliedIndex
	dataInstall.AppliedIndex = dataInstall.ReadIndex
	dataInstall.CommitIndex = dataInstall.ReadIndex
	dataInstall.Nonce = [16]byte{98, 2}
	dataInstall.Signature = ed25519.Sign(key, meta.ServiceInstallSigningBytes(dataInstall))
	applied(meta.Command{Kind: meta.CmdRecordServiceInstall, ClusterUID: cluster, MetaGroupUID: group, Admin: m2deAdmin("v9-install-data"), RecordServiceInstall: &meta.RecordServiceInstallInput{Receipt: dataInstall}})
	// 实际安全变更冻结DATA用途；只重装管理不能完成整个服务实例。
	rotated := applied(meta.Command{Kind: meta.CmdCreateCredential, ClusterUID: cluster, MetaGroupUID: group, Admin: m2deAdmin("v9-security-change"), CreateCredential: &meta.CreateCredentialInput{Credential: meta.CredentialRecord{ID: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", SecretHash: [32]byte{3}, Principal: "data-client", Roles: []meta.RoleID{"root"}, Status: meta.CredentialActive, Revision: 1, SecurityEpoch: 2}}})
	workflow := read(metastore.Query{Kind: metastore.QueryEnforcement, ActionID: "v9-security-change"}).Enforcement
	if workflow == nil || len(workflow.Targets) != 1 || workflow.Targets[0].RequiredUse != 3 || workflow.Status() != meta.WorkflowPending {
		t.Fatal("实际安全变更未冻结双用途", workflow)
	}
	beforeDigest := workflow.Targets[0].GrantSetDigest
	install.SecurityEpoch = workflow.SecurityEpoch
	install.SecurityDigest = workflow.SecurityDigest
	install.ReadIndex = rotated.AppliedPosition.Index
	install.AppliedIndex = install.ReadIndex
	install.CommitIndex = install.ReadIndex
	install.Nonce = [16]byte{98, 3}
	install.Signature = ed25519.Sign(key, meta.ServiceInstallSigningBytes(install))
	applied(meta.Command{Kind: meta.CmdRecordServiceInstall, ClusterUID: cluster, MetaGroupUID: group, Admin: m2deAdmin("v9-reinstall-management"), RecordServiceInstall: &meta.RecordServiceInstallInput{Receipt: install}})
	workflow = read(metastore.Query{Kind: metastore.QueryEnforcement, ActionID: "v9-security-change"}).Enforcement
	if workflow == nil || workflow.Status() != meta.WorkflowPending || len(workflow.MissingInstances()) != 1 || workflow.Targets[0].Installation(meta.AuthorityManagement) == nil || workflow.Targets[0].Installation(meta.AuthorityData) != nil || workflow.Targets[0].GrantSetDigest != beforeDigest {
		t.Fatal("管理回执错误完成了DATA用途", workflow)
	}
	dataInstall = install.Clone()
	dataInstall.Use = meta.AuthorityData
	// 新安全代次必须重新授予和观察目标，旧grant不能充当本轮DATA资格。
	in2 := in.Clone()
	in2.SecurityEpoch, in2.SecurityDigest, in2.Nonce = install.SecurityEpoch, install.SecurityDigest, [16]byte{102}
	admin2 := m2deAdmin("v9-grant-2")
	message2, err := meta.ServiceDataGrantSigningBytes(*admin2, in2)
	if err != nil {
		t.Fatal(err)
	}
	in2.Signature = ed25519.Sign(key, message2)
	grant2 := meta.Command{Kind: meta.CmdGrantServiceData, ClusterUID: cluster, MetaGroupUID: group, Admin: admin2, GrantServiceData: &in2}
	granted2 := applied(grant2)
	m2deRecordTargetProtocolFixture(t, grant2, granted2, key, "v9-observe-2", 103, commit)
	dataInstall.ReadIndex = r.Status().AppliedIndex
	dataInstall.AppliedIndex, dataInstall.CommitIndex = dataInstall.ReadIndex, dataInstall.ReadIndex
	dataInstall.Nonce = [16]byte{98, 4}
	dataInstall.Signature = ed25519.Sign(key, meta.ServiceInstallSigningBytes(dataInstall))
	applied(meta.Command{Kind: meta.CmdRecordServiceInstall, ClusterUID: cluster, MetaGroupUID: group, Admin: m2deAdmin("v9-reinstall-data"), RecordServiceInstall: &meta.RecordServiceInstallInput{Receipt: dataInstall}})
	workflow = read(metastore.Query{Kind: metastore.QueryEnforcement, ActionID: "v9-security-change"}).Enforcement
	if workflow == nil || workflow.Status() != meta.WorkflowEnforced || !workflow.Targets[0].InstallationComplete() {
		t.Fatal("实际双用途未完成", workflow)
	}
	next, _ := start("v9-successor", 1, 91, 99)
	applied(next)
	stop := meta.ServiceStopReceipt{Claim: claim, ClusterUID: cluster, Instance: claim.Instance, PublicKey: claim.PublicKey, ReadIndex: dataInstall.ReadIndex, Nonce: [16]byte{100}}
	stop.Signature = ed25519.Sign(key, meta.ServiceStopSigningBytes(stop))
	applied(meta.Command{Kind: meta.CmdRecordServiceStop, ClusterUID: cluster, MetaGroupUID: group, Admin: m2deAdmin("v9-stop-old"), RecordServiceStop: &meta.RecordServiceStopInput{Receipt: stop}})
	assert := func() {
		t.Helper()
		head := read(metastore.Query{Kind: metastore.QueryServiceSession, NodeUID: node.UID}).ServiceSession
		if head == nil || head.Epoch != 2 {
			t.Fatal("当前会话未保持代次2")
		}
		service := read(metastore.Query{Kind: metastore.QueryService, Instance: claim.Instance}).Service
		if service == nil || service.Stop == nil || service.ManagementInstall == nil || service.DataInstall == nil || service.RegisteredPosition != registered.AppliedPosition {
			t.Fatal("历史登记/安装/停服丢失")
		}
		if !reflect.DeepEqual(*service.ManagementInstall, install) || !reflect.DeepEqual(*service.DataInstall, dataInstall) {
			t.Fatal("恢复后独立用途安装丢失或互相覆盖")
		}
		if enf := read(metastore.Query{Kind: metastore.QueryEnforcement, ActionID: "v9-security-change"}).Enforcement; enf == nil || enf.Status() != meta.WorkflowEnforced || enf.Targets[0].GrantSetDigest != beforeDigest {
			t.Fatal("历史冻结矩阵在后续接管后改变")
		}
		audit := read(metastore.Query{Kind: metastore.QueryAudit, AuditSequence: granted.AuditSequence}).Audit
		if audit == nil || !reflect.DeepEqual(audit.GrantRequest, &in) {
			t.Fatal("真实授权原请求丢失")
		}
	}
	assert()
	if e = r.Close(ctx); e != nil {
		t.Fatal(e)
	}
	r, e = Open(options)
	if e != nil {
		t.Fatal(e)
	}
	if e = m2bElectUntilReady(ctx, r, 1); e != nil {
		t.Fatal(e)
	}
	assert()
	if result := commit(grant); result.Code != meta.CodeAlreadyApplied || result.AppliedPosition != granted.AppliedPosition {
		t.Fatal("WAL重开后原授权被重复授予", result)
	}
}

// 只为Meta协议/WAL测试建立受信签名目标证据；不宣称实际分区已提交或消息服务已通过。
func m2deRecordTargetProtocolFixture(t *testing.T, command meta.Command, result meta.Result, key ed25519.PrivateKey, action string, nonce byte, commit m2deCommitFunc) {
	t.Helper()
	g, err := meta.ServiceDataGrantFromRequest(*command.Admin, *command.GrantServiceData, result.AppliedPosition)
	if err != nil {
		t.Fatal(err)
	}
	c := meta.ServiceTargetControl{Kind: meta.ServiceTargetObserve, Coordinator: g.Claim, Grant: g, Target: g.Targets[0], Owner: g.Claim.Instance.NodeUID, OwnerReplicaID: 11, BootstrapDigest: [32]byte{9}, Nonce: [16]byte{nonce}}
	message, err := meta.ServiceTargetControlSigningBytes(c)
	if err != nil {
		t.Fatal(err)
	}
	c.Signature = ed25519.Sign(key, message)
	token := queue.ServiceToken{ClusterUID: string(g.Claim.ClusterUID), MetaGroupUID: string(g.Claim.MetaGroupUID), NodeUID: string(g.Claim.Instance.NodeUID), Epoch: g.Claim.Instance.ServiceEpoch, BootID: g.Claim.Instance.BootID, PublicKey: g.Claim.PublicKey}
	fence := queue.ServiceFenceRecord{Token: token, ClaimActionID: string(g.Claim.ActionID), ClaimPosition: g.Claim.Position, InstalledPosition: queue.Position{Index: 2}}
	capability := queue.ServiceCapabilityRecord{Input: queue.ServiceCapabilityInput{Fence: queue.ServiceFenceInput{Token: token, ClaimActionID: fence.ClaimActionID, ClaimPosition: fence.ClaimPosition}, GrantActionID: string(g.ActionID), GrantPosition: g.Position, Target: c.Target}, InstalledPosition: queue.Position{Index: 3}}
	configuration, err := meta.ServiceTargetConfigurationDigest([]uint64{11})
	if err != nil {
		t.Fatal(err)
	}
	o := meta.ServiceTargetObservation{Subject: g.Claim, GrantActionID: g.ActionID, GrantPosition: g.Position, GrantDigest: g.Digest, Target: c.Target, Reporter: g.Claim, Nonce: c.Nonce, ReplicaID: 11, RunID: [16]byte{nonce, 1}, RequestID: [16]byte{nonce, 2}, Term: 1, LeaderSession: 1, RuntimeEpoch: 1, ReadIndex: 3, AppliedIndex: 3, CommitIndex: 3, ConfigurationDigest: configuration, Fence: fence, Capability: capability}
	copy(o.RequestDigest[:], message)
	message, err = meta.ServiceTargetObservationSigningBytes(o)
	if err != nil {
		t.Fatal(err)
	}
	o.Signature = ed25519.Sign(key, message)
	m2deCommitApplied(t, commit, meta.Command{Kind: meta.CmdRecordServiceTarget, ClusterUID: g.Claim.ClusterUID, MetaGroupUID: g.Claim.MetaGroupUID, Admin: m2deAdmin(action), RecordServiceTarget: &meta.RecordServiceTargetInput{Coordinator: c.Coordinator, ControlSignature: c.Signature, Observation: o}})
}

type m2deExpectation struct {
	FinalIndex uint64
	Instance   meta.ServiceInstanceID
	PublicKey  [32]byte
	Claim      meta.ServiceClaim
}

func TestServiceSessionCASRF1Recovery(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	options := Options{DataDir: filepath.Join(t.TempDir(), "session-cas-rf1"), Identity: m2bIdentity(1), ManualTicks: true}
	runner, err := Open(options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = runner.Close(context.Background()) })
	if err := m2bElectUntilReady(ctx, runner, 1); err != nil {
		t.Fatal(err)
	}
	enrollmentActivateNode(t, ctx, runner, runner.identity.NodeUID, 28200)
	node := enrollmentActivateNode(t, ctx, runner, "session-data", 28210)
	if result := enrollmentResultRF1(t, ctx, runner, enrollmentEnableCommand(t, ctx, runner)); result.Code != meta.CodeApplied {
		t.Fatalf("准备会话目录失败: %+v", result)
	}
	claim := func(action string, expected uint64, oldBoot, newBoot byte) meta.Command {
		private := ed25519.NewKeyFromSeed(append([]byte{newBoot}, make([]byte, ed25519.SeedSize-1)...))
		public := private.Public().(ed25519.PublicKey)
		var publicKey [32]byte
		copy(publicKey[:], public)
		var previous [16]byte
		if expected != 0 {
			previous[0] = oldBoot
		}
		admin := m2deAdmin(action)
		identity := meta.ServiceBootIdentity{NodeUID: node.UID, BootID: [16]byte{newBoot}}
		input := meta.BeginServiceTakeoverInput{NodeUID: node.UID, ExpectedEpoch: expected, ExpectedBootID: previous,
			Start:   meta.ServiceStartProof{Identity: identity, PublicKey: publicKey, Nonce: [16]byte{newBoot, 10}},
			Receipt: meta.InitReceipt{NodeUID: node.UID, Revision: node.Revision, Endpoints: node.Endpoints, Binding: node.Binding, BootID: identity.BootID, Nonce: [16]byte{newBoot, 20}, Capacity: 1}}
		input.Start.Signature = ed25519.Sign(private, meta.ServiceStartSigningBytes(runner.identity.ClusterUID, runner.identity.MetaGroupUID, *admin, input))
		return meta.Command{Kind: meta.CmdBeginServiceTakeover, ClusterUID: runner.identity.ClusterUID, MetaGroupUID: runner.identity.MetaGroupUID,
			Admin: admin, BeginServiceTakeover: &input}
	}
	first := claim("session-first", 0, 0, 1)
	second := claim("session-second", 1, 1, 2)
	loser := claim("session-loser", 1, 1, 3)
	if result := enrollmentResultRF1(t, ctx, runner, first); result.Code != meta.CodeApplied || result.Revision != 1 {
		t.Fatalf("首次会话未取得代次1: %+v", result)
	}
	winner := enrollmentResultRF1(t, ctx, runner, second)
	if winner.Code != meta.CodeApplied || winner.Revision != 2 {
		t.Fatalf("接管未取得代次2: %+v", winner)
	}
	if result := enrollmentResultRF1(t, ctx, runner, loser); result.Code != meta.CodeConflict {
		t.Fatalf("同一旧预期代次的迟到请求必须冲突: %+v", result)
	}
	query := metastore.Query{Kind: metastore.QueryServiceSession, NodeUID: node.UID}
	before, err := runner.ReadLocal(ctx, query)
	if err != nil || before.Value.ServiceSession == nil || before.Value.ServiceSession.Epoch != 2 || before.Value.ServiceSession.Instance != (meta.ServiceInstanceID{NodeUID: second.BeginServiceTakeover.Start.Identity.NodeUID, ServiceEpoch: 2, BootID: second.BeginServiceTakeover.Start.Identity.BootID}) {
		t.Fatalf("当前会话不是唯一获胜者: value=%+v err=%v", before.Value.ServiceSession, err)
	}
	if err := runner.Close(ctx); err != nil {
		t.Fatal(err)
	}
	runner, err = Open(options)
	if err != nil {
		t.Fatal(err)
	}
	if err := m2bElectUntilReady(ctx, runner, 1); err != nil {
		t.Fatal(err)
	}
	after, err := runner.ReadLocal(ctx, query)
	if err != nil || !reflect.DeepEqual(before.Value.ServiceSession, after.Value.ServiceSession) {
		t.Fatalf("重启后会话/退休事实未保持: before=%+v after=%+v err=%v", before.Value.ServiceSession, after.Value.ServiceSession, err)
	}
	if replay := enrollmentResultRF1(t, ctx, runner, first); replay.Code != meta.CodeAlreadyApplied || replay.Revision != 1 {
		t.Fatalf("旧动作重放须返回首次代次而不能夺回当前会话: %+v", replay)
	}
	current, err := runner.ReadLocal(ctx, query)
	if err != nil || !reflect.DeepEqual(current.Value.ServiceSession, before.Value.ServiceSession) {
		t.Fatalf("旧动作重放改变了当前会话: value=%+v err=%v", current.Value.ServiceSession, err)
	}
	audit, err := runner.ReadLocal(ctx, metastore.Query{Kind: metastore.QueryAudit, AuditSequence: winner.AuditSequence})
	if err != nil || audit.Value.Audit == nil || audit.Value.Audit.BeforeServiceSession == nil || audit.Value.Audit.BeforeServiceSession.Epoch != 1 || audit.Value.Audit.AfterServiceSession == nil || audit.Value.Audit.AfterServiceSession.RetiredEpoch != 1 {
		t.Fatalf("原始接管审计/退休历史丢失: value=%+v err=%v", audit.Value.Audit, err)
	}
}

func m2deAdmin(action string) *meta.AdminContext {
	return &meta.AdminContext{ActionID: meta.ActionID(action), Principal: "root", Reason: "M2DE 持久化验证", RequestID: "request-" + action, Source: "test"}
}

func m2deCommitApplied(t *testing.T, commit m2deCommitFunc, cmd meta.Command) meta.Result {
	t.Helper()
	r := commit(cmd)
	if r.Code != meta.CodeApplied {
		t.Fatalf("命令 %s 未应用: %+v", cmd.Admin.ActionID, r)
	}
	return r
}

func m2deCommitOneRF1(t *testing.T, ctx context.Context, r *Runner, cmd meta.Command) meta.Result {
	t.Helper()
	p, err := r.Propose(ctx, cmd)
	if err != nil {
		t.Fatalf("propose %s: %v", cmd.Admin.ActionID, err)
	}
	for {
		select {
		case result := <-p.Done:
			if result.Err != nil {
				t.Fatalf("proposal %s: %v; cause=%s", cmd.Admin.ActionID, result.Err, m2deErrorChain(r.Status().Fault))
			}
			return result.Result
		default:
			if err := r.Tick(ctx); err != nil {
				t.Fatalf("tick %s: %v; cause=%s", cmd.Admin.ActionID, err, m2deErrorChain(r.Status().Fault))
			}
		}
	}
}

// 先实际激活完整目录，再建立受信角色；签名本身不代表Meta已授予服务身份。
func m2dePrepareServiceCatalog(t *testing.T, identity metastore.Identity, commit m2deCommitFunc, read m2deReadFunc) {
	t.Helper()
	for i, peer := range identity.InitialPeers {
		if !read(metastore.Query{Kind: metastore.QueryNode, NodeUID: peer.NodeUID}).Found {
			m2deCommitApplied(t, commit, m2bRegisterNodeCommand(peer.NodeUID, 28600+i))
		}
	}
	nodes := read(metastore.Query{Kind: metastore.QueryClusterNodes}).Nodes
	attrs := make([]meta.NodeAttributes, 0, len(nodes))
	for _, n := range nodes {
		if n.State == meta.NodeJoining {
			m2deCommitApplied(t, commit, meta.Command{Kind: meta.CmdActivateNode, ClusterUID: identity.ClusterUID, MetaGroupUID: identity.MetaGroupUID, Admin: m2deAdmin("activate-" + string(n.UID)), ActivateNode: &meta.ActivateNodeInput{NodeUID: n.UID, ExpectedRevision: n.Revision, Receipt: meta.InitReceipt{NodeUID: n.UID, Revision: n.Revision, Endpoints: n.Endpoints, Binding: n.Binding, BootID: [16]byte{1}, Nonce: [16]byte{1}, Capacity: 1}}})
			n = *read(metastore.Query{Kind: metastore.QueryNode, NodeUID: n.UID}).Node
		}
		roles := meta.NodeRoleData
		for _, p := range identity.InitialPeers {
			if p.NodeUID == n.UID {
				roles |= meta.NodeRoleController
			}
		}
		attrs = append(attrs, meta.NodeAttributes{NodeUID: n.UID, NodeRevision: n.Revision, Roles: roles, FaultDomain: "zone-" + string(n.UID)})
	}
	sort.Slice(attrs, func(i, j int) bool { return attrs[i].NodeUID < attrs[j].NodeUID })
	m2deCommitApplied(t, commit, meta.Command{Kind: meta.CmdEnableControlCatalog, ClusterUID: identity.ClusterUID, MetaGroupUID: identity.MetaGroupUID, Admin: m2deAdmin("service-catalog"), EnableControlCatalog: &meta.EnableControlCatalogInput{Attributes: attrs}})
}

func m2deClaimService(t *testing.T, cluster meta.ClusterUID, group meta.MetaGroupUID, node meta.NodeRecord, private ed25519.PrivateKey, boot byte, action string, commit m2deCommitFunc) meta.ServiceClaim {
	t.Helper()
	var public [32]byte
	copy(public[:], private.Public().(ed25519.PublicKey))
	in := meta.BeginServiceTakeoverInput{NodeUID: node.UID, Start: meta.ServiceStartProof{Identity: meta.ServiceBootIdentity{NodeUID: node.UID, BootID: [16]byte{boot}}, PublicKey: public, Nonce: [16]byte{boot, 1}}, Receipt: meta.InitReceipt{NodeUID: node.UID, Revision: node.Revision, Endpoints: node.Endpoints, Binding: node.Binding, BootID: [16]byte{boot}, Nonce: [16]byte{boot, 2}, Capacity: 1}}
	admin := m2deAdmin(action)
	in.Start.Signature = ed25519.Sign(private, meta.ServiceStartSigningBytes(cluster, group, *admin, in))
	r := m2deCommitApplied(t, commit, meta.Command{Kind: meta.CmdBeginServiceTakeover, ClusterUID: cluster, MetaGroupUID: group, Admin: admin, BeginServiceTakeover: &in})
	return meta.ServiceClaim{ClusterUID: cluster, MetaGroupUID: group, Instance: meta.ServiceInstanceID{NodeUID: node.UID, ServiceEpoch: 1, BootID: [16]byte{boot}}, PublicKey: public, ActionID: admin.ActionID, Position: r.AppliedPosition}
}

func m2deFullSecurityScenario(t *testing.T, identity metastore.Identity, commit m2deCommitFunc, read m2deReadFunc) m2deExpectation {
	t.Helper()
	cluster, group := identity.ClusterUID, identity.MetaGroupUID
	for i, uid := range []meta.NodeUID{"queue-node-a", "queue-node-b", "queue-node-c"} {
		cmd := m2bRegisterNodeCommand(uid, 23000+i)
		cmd.ClusterUID, cmd.MetaGroupUID = cluster, group
		m2deCommitApplied(t, commit, cmd)
	}
	m2dePrepareServiceCatalog(t, identity, commit, read)
	create := meta.Command{Kind: meta.CmdCreateQueue, ClusterUID: cluster, MetaGroupUID: group, Admin: m2deAdmin("queue-create"), CreateQueue: &meta.CreateQueueInput{
		Definition: meta.QueueDefinition{UID: "queue-m2de", Name: "queue-m2de", Revision: 1, Policy: queue.DefaultTaskPolicy(1), RF: 3, LifecycleEpoch: 1, Mode: queue.ModeCreating, Partitions: []queue.PartitionUID{"partition-m2de"}},
		Partitions: []meta.PartitionDefinition{{UID: "partition-m2de", QueueUID: "queue-m2de", OwnerGroupUID: "owner-m2de", PlacementEpoch: 1, State: meta.PartitionCreating, Replicas: []meta.ReplicaPlacement{{NodeUID: "queue-node-a", ReplicaID: 11}, {NodeUID: "queue-node-b", ReplicaID: 12}, {NodeUID: "queue-node-c", ReplicaID: 13}}}},
	}}
	m2deCommitApplied(t, commit, create)
	pub, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	claim := m2deClaimService(t, cluster, group, *read(metastore.Query{Kind: metastore.QueryNode, NodeUID: "queue-node-a"}).Node, private, 0xa1, "service-claim", commit)
	instance := claim.Instance
	register := meta.RegisterServiceInput{Claim: claim, Instance: instance, ProofNonce: [16]byte{0xb1}}
	copy(register.PublicKey[:], pub)
	register.ProofSignature = ed25519.Sign(private, meta.ServiceRegistrationSigningBytes(cluster, register))
	reg := meta.Command{Kind: meta.CmdRegisterService, ClusterUID: cluster, MetaGroupUID: group, Admin: m2deAdmin("service-register"), RegisterService: &register}
	m2deCommitApplied(t, commit, reg)
	rootGrant := meta.Grant{Permission: meta.PermissionCredentialManage, Resource: meta.Resource{Kind: meta.ResourceCluster, ClusterUID: cluster}}
	role2 := meta.RoleRecord{ID: "root", Revision: 2, Grants: []meta.Grant{rootGrant}}
	roleResult := m2deCommitApplied(t, commit, meta.Command{Kind: meta.CmdUpsertRole, ClusterUID: cluster, MetaGroupUID: group, Admin: m2deAdmin("root-role-v2"), UpsertRole: &meta.UpsertRoleInput{Role: role2, ExpectedRevision: 1}})
	rootCredential := meta.CredentialRecord{ID: "0123456789abcdef0123456789abcdef", SecretHash: [32]byte{1}, Principal: "root", Roles: []meta.RoleID{"root"}, Status: meta.CredentialActive, Revision: 1, SecurityEpoch: 1}
	newCredential := meta.CredentialRecord{ID: "abcdef0123456789abcdef0123456789", SecretHash: [32]byte{2}, Principal: "secondary", Roles: []meta.RoleID{"root"}, Status: meta.CredentialActive, Revision: 1, SecurityEpoch: 3}
	digest, err := meta.SecurityContentDigest([]meta.CredentialRecord{rootCredential, newCredential}, []meta.RoleRecord{role2})
	if err != nil {
		t.Fatal(err)
	}
	credentialResult := m2deCommitApplied(t, commit, meta.Command{Kind: meta.CmdCreateCredential, ClusterUID: cluster, MetaGroupUID: group, Admin: m2deAdmin("credential-add"), CreateCredential: &meta.CreateCredentialInput{Credential: newCredential}})
	install := meta.ServiceInstallReceipt{Claim: claim, Use: meta.AuthorityManagement, ClusterUID: cluster, Instance: instance, SecurityEpoch: 3, SecurityDigest: digest, ReadIndex: credentialResult.AppliedPosition.Index, AppliedIndex: credentialResult.AppliedPosition.Index, CommitIndex: credentialResult.AppliedPosition.Index, Nonce: [16]byte{0xc1}}
	copy(install.PublicKey[:], pub)
	install.Signature = ed25519.Sign(private, meta.ServiceInstallSigningBytes(install))
	m2deCommitApplied(t, commit, meta.Command{Kind: meta.CmdRecordServiceInstall, ClusterUID: cluster, MetaGroupUID: group, Admin: m2deAdmin("service-install"), RecordServiceInstall: &meta.RecordServiceInstallInput{Receipt: install}})
	policy := meta.Command{Kind: meta.CmdUpdateQueuePolicyRollout, ClusterUID: cluster, MetaGroupUID: group, Admin: m2deAdmin("queue-policy-rollout"), UpdateQueuePolicyRollout: &meta.UpdateQueuePolicyRolloutInput{QueueUID: "queue-m2de", ExpectedRevision: 1, Policy: queue.DefaultTaskPolicy(2)}}
	rolloutResult := m2deCommitApplied(t, commit, policy)
	rolloutValue := read(metastore.Query{Kind: metastore.QueryPolicyRollout, ActionID: "queue-policy-rollout"})
	if !rolloutValue.Found || rolloutValue.PolicyRollout == nil {
		t.Fatal("成功策略更新未持久化 PolicyRollout")
	}
	rollout := rolloutValue.PolicyRollout.Clone()
	observation := meta.PolicyObservation{Claim: claim, Use: meta.AuthorityData, ClusterUID: cluster, QueueUID: rollout.QueueUID, PartitionUID: "partition-m2de", OwnerGroupUID: "owner-m2de", NodeUID: instance.NodeUID, BootID: instance.BootID, ReplicaID: 11, RunID: [16]byte{0xd1}, Term: 1, LeaderSession: 1, MetaReadIndex: rollout.CommitPosition.Index, DefinitionRevision: rollout.DefinitionRevision, PolicyDigest: rollout.PolicyDigest}
	copy(observation.PublicKey[:], pub)
	observation.Signature = ed25519.Sign(private, meta.PolicyObservationSigningBytes(observation))
	m2deCommitApplied(t, commit, meta.Command{Kind: meta.CmdRecordPolicyObservation, ClusterUID: cluster, MetaGroupUID: group, Admin: m2deAdmin("queue-policy-ack"), RecordPolicyObservation: &meta.RecordPolicyObservationInput{ActionID: rollout.ActionID, Observation: observation}})
	role3 := role2.Clone()
	role3.Revision = 3
	role3Result := m2deCommitApplied(t, commit, meta.Command{Kind: meta.CmdUpsertRole, ClusterUID: cluster, MetaGroupUID: group, Admin: m2deAdmin("root-role-v3"), UpsertRole: &meta.UpsertRoleInput{Role: role3, ExpectedRevision: 2}})
	stop := meta.ServiceStopReceipt{Claim: claim, ClusterUID: cluster, Instance: instance, ReadIndex: role3Result.AppliedPosition.Index, Nonce: [16]byte{0xe1}}
	copy(stop.PublicKey[:], pub)
	stop.Signature = ed25519.Sign(private, meta.ServiceStopSigningBytes(stop))
	stopResult := m2deCommitApplied(t, commit, meta.Command{Kind: meta.CmdRecordServiceStop, ClusterUID: cluster, MetaGroupUID: group, Admin: m2deAdmin("service-stop"), RecordServiceStop: &meta.RecordServiceStopInput{Receipt: stop}})
	if roleResult.AppliedPosition.Index >= credentialResult.AppliedPosition.Index || role3Result.AppliedPosition.Index <= rolloutResult.AppliedPosition.Index {
		t.Fatal("security/policy workflow 顺序异常")
	}
	var publicKey [32]byte
	copy(publicKey[:], pub)
	return m2deExpectation{FinalIndex: stopResult.AppliedPosition.Index, Instance: instance, PublicKey: publicKey, Claim: claim}
}

func m2deAssertExtendedSecurity(t *testing.T, ctx context.Context, read m2deReadFunc, expected m2deExpectation) {
	t.Helper()
	for _, actionID := range []meta.ActionID{"root-role-v2", "credential-add", "service-install", "queue-policy-rollout", "queue-policy-ack", "root-role-v3", "service-stop"} {
		action := read(metastore.Query{Kind: metastore.QueryAction, ActionID: actionID})
		if !action.Found || action.Action == nil {
			t.Fatalf("缺少Action receipt %s", actionID)
		}
		audit := read(metastore.Query{Kind: metastore.QueryAudit, AuditSequence: action.Action.AuditSequence})
		if !audit.Found || audit.Audit == nil || audit.Audit.Context.ActionID != actionID {
			t.Fatalf("Action %s 首审计缺失/不匹配", actionID)
		}
	}
	role := read(metastore.Query{Kind: metastore.QueryRole, RoleID: "root"})
	credential := read(metastore.Query{Kind: metastore.QueryCredential, KeyID: "abcdef0123456789abcdef0123456789"})
	service := read(metastore.Query{Kind: metastore.QueryService, Instance: expected.Instance})
	if !role.Found || role.Role == nil || role.Role.Revision != 3 || !credential.Found || credential.Credential == nil || credential.Credential.SecurityEpoch != 3 || !service.Found || service.Service == nil || service.Service.ManagementInstall == nil || service.Service.Stop == nil {
		t.Fatalf("Security/credential/service 持久态不完整 role=%+v credential=%+v service=%+v", role, credential, service)
	}
	for _, actionID := range []meta.ActionID{"root-role-v2", "credential-add", "root-role-v3"} {
		enf := read(metastore.Query{Kind: metastore.QueryEnforcement, ActionID: actionID})
		if !enf.Found || enf.Enforcement == nil || enf.Enforcement.Status() != meta.WorkflowEnforced || len(enf.Enforcement.Targets) != 1 || enf.Enforcement.Targets[0].Instance != expected.Instance || (!enf.Enforcement.Targets[0].InstallationComplete() && enf.Enforcement.Targets[0].Stopped == nil) {
			t.Fatalf("Enforcement %s 固定目标或回执缺失: %+v", actionID, enf)
		}
	}
	rollout := read(metastore.Query{Kind: metastore.QueryPolicyRollout, ActionID: "queue-policy-rollout"})
	if !rollout.Found || rollout.PolicyRollout == nil || rollout.PolicyRollout.Status() != meta.WorkflowConverged || len(rollout.PolicyRollout.Targets) != 1 || rollout.PolicyRollout.Targets[0].Observation == nil {
		t.Fatalf("策略workflow未完整观察并持久化: %+v", rollout)
	}
	auth := read(metastore.Query{Kind: metastore.QueryAuthSnapshot, Authority: &metastore.AuthorityQuery{Claim: expected.Claim, Use: meta.AuthorityManagement, Instance: expected.Instance, PublicKey: expected.PublicKey, QueueUIDs: []queue.QueueUID{"queue-m2de"}}})
	if auth.Found || auth.AuthSnapshot != nil {
		t.Fatalf("已停服实例仍得到权限: %+v", auth)
	}
	topology := read(metastore.Query{Kind: metastore.QueryQueueTopology, QueueUID: "queue-m2de"}).Topology
	if topology == nil || len(topology.Partitions) != 1 || topology.Partitions[0].OwnerGroupUID != "owner-m2de" {
		t.Fatal("WAL恢复后拓扑绑定丢失", topology)
	}
	a := read(metastore.Query{Kind: metastore.QueryAction, ActionID: "root-role-v3"}).Action
	audit := read(metastore.Query{Kind: metastore.QueryAudit, AuditSequence: a.AuditSequence}).Audit
	if audit == nil || audit.AfterSecurity == nil || audit.AfterSecurity.Epoch != 4 {
		t.Fatal("最后安全代次丢失", audit)
	}
	_ = ctx
}

func m2deErrorChain(err error) string {
	var out string
	for err != nil {
		if out != "" {
			out += " <- "
		}
		out += fmt.Sprintf("%T: %v", err, err)
		err = errors.Unwrap(err)
	}
	return out
}

func m2deBootstrap(t *testing.T, cluster meta.ClusterUID, group meta.MetaGroupUID) meta.Command {
	t.Helper()
	role := meta.RoleRecord{ID: "root", Revision: 1, Grants: []meta.Grant{{Permission: meta.PermissionCredentialManage, Resource: meta.Resource{Kind: meta.ResourceCluster, ClusterUID: cluster}}}}
	cred := meta.CredentialRecord{ID: "0123456789abcdef0123456789abcdef", SecretHash: [32]byte{1}, Principal: "root", Roles: []meta.RoleID{"root"}, Status: meta.CredentialActive, Revision: 1, SecurityEpoch: 1}
	return meta.Command{Kind: meta.CmdBootstrapSecurity, ClusterUID: cluster, MetaGroupUID: group, Admin: &meta.AdminContext{ActionID: "security-bootstrap", Principal: "bootstrap", Reason: "恢复验证", RequestID: "m2de-bootstrap", Source: "test"}, BootstrapSecurity: &meta.BootstrapSecurityInput{Credential: cred, Role: role}}
}

func m2deAssertSecurity(t *testing.T, ctx context.Context, r *Runner) {
	t.Helper()
	for _, q := range []metastore.Query{{Kind: metastore.QueryCredential, KeyID: "0123456789abcdef0123456789abcdef"}, {Kind: metastore.QueryRole, RoleID: "root"}, {Kind: metastore.QueryAction, ActionID: "security-bootstrap"}} {
		value, err := r.ReadLocal(ctx, q)
		if err != nil || !value.Value.Found {
			t.Fatalf("security WAL 重建缺少 %+v: found=%v err=%v", q, value.Value.Found, err)
		}
	}
	action, err := r.ReadLocal(ctx, metastore.Query{Kind: metastore.QueryAction, ActionID: "security-bootstrap"})
	if err != nil || action.Value.Action == nil {
		t.Fatalf("Security Action receipt 缺失: %v", err)
	}
	auditValue, err := r.ReadLocal(ctx, metastore.Query{Kind: metastore.QueryAudit, AuditSequence: action.Value.Action.AuditSequence})
	if err != nil || auditValue.Value.Audit == nil {
		t.Fatalf("Security typed audit 缺失: %v", err)
	}
	audit := auditValue.Value.Audit
	if audit.Context.ActionID != "security-bootstrap" || audit.Kind != meta.CmdBootstrapSecurity || audit.AfterSecurity == nil || audit.AfterCredential == nil || audit.AfterRole == nil || audit.AfterSecurity.Epoch != 1 || audit.AfterCredential.ID != "0123456789abcdef0123456789abcdef" || audit.AfterRole.ID != "root" {
		t.Fatalf("Security typed audit 内容不完整: %+v", audit)
	}
	state, err := r.store.Meta()
	if err != nil {
		t.Fatal(err)
	}
	if state.AppliedIndex < 3 || state.AppliedTerm == 0 {
		t.Fatalf("security bootstrap applied header 不完整: %+v", state)
	}
}

func TestMetaRaftRF1SecurityStateAndTypedAuditSurviveFreshRun(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	opts := Options{DataDir: filepath.Join(t.TempDir(), "security-rf1"), Identity: m2bIdentity(1), ManualTicks: true}
	r, err := Open(opts)
	if err != nil {
		var fault *metastore.Fault
		if errors.As(err, &fault) {
			t.Fatalf("open: %v cause=%v", err, fault.Cause)
		}
		t.Fatal(err)
	}
	registerRunnerCloseDiagnostics(t, r)
	if err = m2bElectUntilReady(ctx, r, 1); err != nil {
		t.Fatal(err)
	}
	proposal, err := r.Propose(ctx, m2deBootstrap(t, opts.Identity.ClusterUID, opts.Identity.MetaGroupUID))
	if err != nil {
		t.Fatal(err)
	}
	var result meta.Result
	for {
		select {
		case outcome := <-proposal.Done:
			if outcome.Err != nil {
				t.Fatalf("bootstrap proposal: %v status=%+v cause=%v", outcome.Err, r.Status(), r.Status().Fault)
			}
			result = outcome.Result
			goto committed
		default:
			if err := r.Tick(ctx); err != nil {
				t.Fatalf("bootstrap tick: %v status=%+v cause=%s", err, r.Status(), m2deErrorChain(r.Status().Fault))
			}
		}
	}
committed:
	if result.Code != meta.CodeApplied {
		t.Fatalf("bootstrap: %+v status=%+v", result, r.Status())
	}
	m2deAssertSecurity(t, ctx, r)
	read := func(q metastore.Query) metastore.ReadValue {
		x, e := r.ReadLocal(ctx, q)
		if e != nil {
			t.Fatalf("read %+v: %v", q, e)
		}
		return x.Value
	}
	expected := m2deFullSecurityScenario(t, opts.Identity, func(cmd meta.Command) meta.Result { return m2deCommitOneRF1(t, ctx, r, cmd) }, read)
	m2deAssertExtendedSecurity(t, ctx, read, expected)
	action, err := r.ReadLocal(ctx, metastore.Query{Kind: metastore.QueryAction, ActionID: "security-bootstrap"})
	if err != nil || action.Value.Action == nil {
		t.Fatalf("Security Action receipt: %v", err)
	}
	before, err := r.ReadLocal(ctx, metastore.Query{Kind: metastore.QueryAudit, AuditSequence: action.Value.Action.AuditSequence})
	if err != nil {
		t.Fatal(err)
	}
	audit := before.Value.Audit.Clone()
	if err = r.Close(ctx); err != nil {
		t.Fatal(err)
	}
	r, err = Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close(context.Background())
	registerRunnerCloseDiagnostics(t, r)
	if err = m2bElectUntilReady(ctx, r, 1); err != nil {
		t.Fatal(err)
	}
	m2deAssertSecurity(t, ctx, r)
	read = func(q metastore.Query) metastore.ReadValue {
		x, e := r.ReadLocal(ctx, q)
		if e != nil {
			t.Fatalf("reopen read %+v: %v", q, e)
		}
		return x.Value
	}
	m2deAssertExtendedSecurity(t, ctx, read, expected)
	after, err := r.ReadLocal(ctx, metastore.Query{Kind: metastore.QueryAudit, AuditSequence: action.Value.Action.AuditSequence})
	if err != nil || after.Value.Audit == nil || !reflect.DeepEqual(audit, *after.Value.Audit) {
		t.Fatalf("Security Audit 重开后不一致: %v before=%+v after=%+v", err, audit, after.Value.Audit)
	}
}

func TestMetaRaftRF3SecurityAndEpochReplicateAndReopen(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	root := t.TempDir()
	mesh := &m2bMesh{runners: map[uint64]*Runner{}, queues: map[uint64][]meshMessage{}, offline: map[uint64]bool{}, partitioned: map[uint64]bool{}}
	dirs := map[uint64]string{}
	for id := uint64(1); id <= 3; id++ {
		dirs[id] = filepath.Join(root, "replica-"+string(rune('0'+id)))
		r, err := Open(Options{DataDir: dirs[id], Identity: m2bRF3Identity(id), Transport: mesh, ManualTicks: true})
		if err != nil {
			t.Fatal(err)
		}
		registerRunnerCloseDiagnostics(t, r)
		mesh.runners[id] = r
	}
	if err := m2bWait(ctx, mesh, func() bool { return m2bReadyLeader(mesh) != nil }); err != nil {
		t.Fatal(err)
	}
	leader := m2bReadyLeader(mesh)
	if err := m2bProposeCommitted(ctx, mesh, leader, m2deBootstrap(t, leader.identity.ClusterUID, leader.identity.MetaGroupUID)); err != nil {
		t.Fatal(err)
	}
	read := func(q metastore.Query) metastore.ReadValue {
		x, e := leader.ReadLocal(ctx, q)
		if e != nil {
			t.Fatalf("RF3 read %+v: %v", q, e)
		}
		return x.Value
	}
	expected := m2deFullSecurityScenario(t, leader.identity, func(cmd meta.Command) meta.Result {
		if e := m2bProposeCommitted(ctx, mesh, leader, cmd); e != nil {
			t.Fatalf("RF3 commit %s: %v", cmd.Admin.ActionID, e)
		}
		action := read(metastore.Query{Kind: metastore.QueryAction, ActionID: cmd.Admin.ActionID})
		if action.Action == nil {
			return meta.Result{Code: meta.CodeConflict}
		}
		return action.Action.FirstResult
	}, read)
	if err := m2bWait(ctx, mesh, func() bool {
		for _, replica := range mesh.runners {
			if replica.Status().AppliedIndex < expected.FinalIndex {
				return false
			}
		}
		return true
	}); err != nil {
		t.Fatalf("RF3 三副本未完整应用 security/workflow: %v", err)
	}
	for _, r := range mesh.runners {
		m2deAssertSecurity(t, ctx, r)
		localRead := func(q metastore.Query) metastore.ReadValue {
			x, e := r.ReadLocal(ctx, q)
			if e != nil {
				t.Fatalf("RF3 replica read %+v: %v", q, e)
			}
			return x.Value
		}
		m2deAssertExtendedSecurity(t, ctx, localRead, expected)
		if err := r.Close(ctx); err != nil {
			t.Fatal(err)
		}
	}
	mesh.runners = map[uint64]*Runner{}
	for id := uint64(1); id <= 3; id++ {
		r, err := Open(Options{DataDir: dirs[id], Identity: m2bRF3Identity(id), Transport: mesh, ManualTicks: true})
		if err != nil {
			t.Fatal(err)
		}
		registerRunnerCloseDiagnostics(t, r)
		mesh.runners[id] = r
	}
	t.Cleanup(func() {
		for _, r := range mesh.runners {
			_ = r.Close(context.Background())
		}
	})
	if err := m2bWait(ctx, mesh, func() bool {
		if m2bReadyLeader(mesh) == nil {
			return false
		}
		for _, r := range mesh.runners {
			if !r.Status().Ready {
				return false
			}
		}
		return true
	}); err != nil {
		t.Fatal(err)
	}
	for _, r := range mesh.runners {
		m2deAssertSecurity(t, ctx, r)
		localRead := func(q metastore.Query) metastore.ReadValue {
			x, e := r.ReadLocal(ctx, q)
			if e != nil {
				t.Fatalf("RF3 reopened read %+v: %v", q, e)
			}
			return x.Value
		}
		m2deAssertExtendedSecurity(t, ctx, localRead, expected)
		state, err := r.store.Meta()
		if err != nil || !reflect.DeepEqual(state.ConfState.Voters, []uint64{1, 2, 3}) {
			t.Fatalf("security 恢复丢失真实 RF3 ConfState: %+v %v", state, err)
		}
	}
}

var _ = queue.Position{}
