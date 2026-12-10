package metaraft

import (
	"context"
	"crypto/ed25519"
	"errors"
	"fmt"
	"sort"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metastore"
)

func TestMetaUnboundManagementAuthorityStillReplicatesRF3(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	mesh := &m2bMesh{runners: map[uint64]*Runner{}, queues: map[uint64][]meshMessage{}, offline: map[uint64]bool{}, partitioned: map[uint64]bool{}}
	for id := uint64(1); id <= 3; id++ {
		identity := m2bRF3Identity(id)
		a, err := auth.NewManagementAuthority(auth.ManagementBootBinding{ClusterUID: identity.ClusterUID, MetaGroupUID: identity.MetaGroupUID, Boot: meta.ServiceBootIdentity{NodeUID: identity.NodeUID, BootID: [16]byte{byte(id)}}, PublicKey: [32]byte{byte(id)}})
		if err != nil {
			t.Fatal(err)
		}
		r, err := Open(Options{DataDir: t.TempDir(), Identity: identity, Transport: mesh, ManualTicks: true, ManagementAuthority: a})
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
	if err := m2bProposeCommitted(ctx, mesh, leader, m2bRegisterNodeCommand("unbound-replicated", 29100)); err != nil {
		t.Fatal("未绑定授权不应阻止核心复制", err)
	}
	if err := m2bWait(ctx, mesh, func() bool {
		for _, r := range mesh.runners {
			v, e := r.ReadLocal(ctx, metastore.Query{Kind: metastore.QueryNode, NodeUID: "unbound-replicated"})
			if e != nil || !v.Value.Found {
				return false
			}
		}
		return true
	}); err != nil {
		t.Fatal(err)
	}
	_, session := metaAuthorizationFixture(t, meta.PermissionClusterMembership, meta.PermissionClusterInspect)
	before, err := leader.memory.LastIndex()
	if err != nil {
		t.Fatal(err)
	}
	if p, e := leader.ProposeAuthorized(ctx, session, replicaReplacementAuthorizationCommand()); !errors.Is(e, auth.ErrAuthorityUnavailable) || p.Done != nil {
		t.Fatal("未绑定provider必须拒绝公开写入", e)
	}
	if proof, e := leader.ReadMetaAuthorized(ctx, session, metastore.Query{Kind: metastore.QueryMeta}); !errors.Is(e, auth.ErrAuthorityUnavailable) || proof.Value.Found {
		t.Fatal("未绑定provider必须拒绝公开读取", e)
	}
	after, err := leader.memory.LastIndex()
	if err != nil || after != before {
		t.Fatal("未授权公开入口追加了日志", before, after, err)
	}
}

func TestMetaManagementAuthorityBindAndSealActualOwner(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	a := managementReadAuthority(t)
	r, err := Open(Options{DataDir: t.TempDir(), Identity: m2bIdentity(1), ManualTicks: true, ManagementAuthority: a})
	if err != nil {
		t.Fatal(err)
	}
	registerRunnerCloseDiagnostics(t, r)
	if err = m2bElectUntilReady(ctx, r, 1); err != nil {
		t.Fatal(err)
	}
	_, session, _ := managementReadFixtureRF1(t, ctx, r, meta.PermissionClusterMembership, meta.PermissionClusterInspect)
	p, err := r.ProposeAuthorized(ctx, session, replicaReplacementAuthorizationCommand())
	if err != nil {
		t.Fatal("绑定后的真实owner未使用provider", err)
	}
	outcome := awaitReplicaReplacementRF1(t, ctx, r, p)
	if outcome.Err != nil || outcome.Result.Code != meta.CodeNotFound {
		t.Fatal("权限通过后应得到真实Meta业务结果", outcome)
	}
	if proof, e := r.ReadMetaAuthorized(ctx, session, metastore.Query{Kind: metastore.QueryMeta}); e != nil || !proof.Value.Found {
		t.Fatal("绑定后真实线性管理读失败", e)
	}
	if err = a.Close(ctx); err != nil {
		t.Fatal(err)
	}
	before, err := r.memory.LastIndex()
	if err != nil {
		t.Fatal(err)
	}
	command := replicaReplacementAuthorizationCommand()
	command.Admin.ActionID = meta.ActionID(fmt.Sprintf("sealed-%d", before))
	if _, e := r.ProposeAuthorized(ctx, session, command); !errors.Is(e, auth.ErrServiceSealed) {
		t.Fatal("已封口provider仍放行或丢失封口结果", e)
	}
	if _, e := r.ReadMetaAuthorized(ctx, session, metastore.Query{Kind: metastore.QueryMeta}); !errors.Is(e, auth.ErrServiceSealed) {
		t.Fatal("封口后公开读取未拒绝", e)
	}
	after, err := r.memory.LastIndex()
	if err != nil || after != before {
		t.Fatal("封口后新增公开日志", before, after, err)
	}
	if err = m2bElectUntilReady(ctx, r, 1); err != nil {
		t.Fatal("管理封口不能损坏Raft核心", err)
	}
}

// 未经Meta实际授予的本地权限夹具不能成为管理读取的来源。
func TestMetaManagementReadRejectsUnissuedClaim(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	gate, session := metaAuthorizationFixture(t, meta.PermissionClusterInspect)
	r, err := Open(Options{DataDir: t.TempDir(), Identity: m2bIdentity(1), ManualTicks: true, ManagementAuthority: boundMetaAuthority(t, gate)})
	if err != nil {
		t.Fatal(err)
	}
	registerRunnerCloseDiagnostics(t, r)
	if err = m2bElectUntilReady(ctx, r, 1); err != nil {
		t.Fatal(err)
	}
	if err = gate.CheckSession(session); err != nil {
		t.Fatal("测试前本地证明应有效", err)
	}
	proof, err := readOperationAuthorizedRF1(ctx, r, session, metastore.Query{Kind: metastore.QueryMeta})
	if err == nil || proof.Value.Found {
		t.Fatal("未授予Claim仍得到管理数据", err, proof)
	}
	if r.Status().Fault != nil || !r.Status().Ready {
		t.Fatal("来源拒绝损坏Raft", r.Status())
	}
}

// managementReadKey固定Boot/key；真实Claim的位置必须等待Meta提交，不能预填。
func managementReadKey(boot byte) ed25519.PrivateKey {
	seed := make([]byte, ed25519.SeedSize)
	seed[0] = boot
	return ed25519.NewKeyFromSeed(seed)
}
func managementReadAuthority(t *testing.T) *auth.ManagementAuthority {
	t.Helper()
	var public [32]byte
	copy(public[:], managementReadKey(1).Public().(ed25519.PublicKey))
	a, err := auth.NewManagementAuthority(auth.ManagementBootBinding{ClusterUID: "cluster-m2b", MetaGroupUID: "meta-m2b", Boot: meta.ServiceBootIdentity{NodeUID: "node-1", BootID: [16]byte{1}}, PublicKey: public})
	if err != nil {
		t.Fatal(err)
	}
	return a
}
func managementReadStart(node meta.NodeRecord, action meta.ActionID, epoch uint64, old, boot byte) meta.Command {
	key := managementReadKey(boot)
	var public [32]byte
	copy(public[:], key.Public().(ed25519.PublicKey))
	in := meta.BeginServiceTakeoverInput{NodeUID: node.UID, ExpectedEpoch: epoch, Start: meta.ServiceStartProof{Identity: meta.ServiceBootIdentity{NodeUID: node.UID, BootID: [16]byte{boot}}, PublicKey: public, Nonce: [16]byte{boot, 11}}, Receipt: meta.InitReceipt{NodeUID: node.UID, Revision: node.Revision, Endpoints: node.Endpoints, Binding: node.Binding, BootID: [16]byte{boot}, Nonce: [16]byte{boot, 12}, Capacity: 1}}
	if epoch != 0 {
		in.ExpectedBootID = [16]byte{old}
	}
	admin := m2deAdmin(string(action))
	in.Start.Signature = ed25519.Sign(key, meta.ServiceStartSigningBytes("cluster-m2b", "meta-m2b", *admin, in))
	return meta.Command{Kind: meta.CmdBeginServiceTakeover, ClusterUID: "cluster-m2b", MetaGroupUID: "meta-m2b", Admin: admin, BeginServiceTakeover: &in}
}

// 只替换来源夹具为实际Meta claim/register；权限快照仍是受信测试投影，不宣称Runtime已完成安装。
func managementReadFixture(t *testing.T, r *Runner, commit func(meta.Command) meta.Result, read func(metastore.Query) metastore.ReadValue, permissions ...meta.Permission) (*auth.Gate, auth.Session, string) {
	t.Helper()
	apply := func(c meta.Command) meta.Result {
		v := commit(c)
		if v.Code != meta.CodeApplied {
			t.Fatalf("准备真实读取来源 %s: %+v", c.Kind, v)
		}
		return v
	}
	for i, peer := range r.identity.InitialPeers {
		if read(metastore.Query{Kind: metastore.QueryNode, NodeUID: peer.NodeUID}).Found {
			continue
		}
		c := m2bRegisterNodeCommand(peer.NodeUID, 28500+i)
		apply(c)
		n := c.RegisterNode.Node
		apply(meta.Command{Kind: meta.CmdActivateNode, ClusterUID: r.identity.ClusterUID, MetaGroupUID: r.identity.MetaGroupUID, Admin: m2deAdmin("management-activate-" + string(n.UID)), ActivateNode: &meta.ActivateNodeInput{NodeUID: n.UID, ExpectedRevision: n.Revision, Receipt: meta.InitReceipt{NodeUID: n.UID, Revision: n.Revision, Endpoints: n.Endpoints, Binding: n.Binding, BootID: [16]byte{1}, Nonce: [16]byte{1}, Capacity: 1}}})
	}
	nodes := read(metastore.Query{Kind: metastore.QueryClusterNodes}).Nodes
	attrs := make([]meta.NodeAttributes, 0, len(nodes))
	for _, n := range nodes {
		roles := meta.NodeRoleData
		for _, peer := range r.identity.InitialPeers {
			if peer.NodeUID == n.UID {
				roles |= meta.NodeRoleController
			}
		}
		attrs = append(attrs, meta.NodeAttributes{NodeUID: n.UID, NodeRevision: n.Revision, Roles: roles, FaultDomain: "zone-management"})
	}
	sort.Slice(attrs, func(i, j int) bool { return attrs[i].NodeUID < attrs[j].NodeUID })
	apply(meta.Command{Kind: meta.CmdEnableControlCatalog, ClusterUID: r.identity.ClusterUID, MetaGroupUID: r.identity.MetaGroupUID, Admin: m2deAdmin("management-enable"), EnableControlCatalog: &meta.EnableControlCatalogInput{Attributes: attrs}})
	node := read(metastore.Query{Kind: metastore.QueryNode, NodeUID: "node-1"}).Node
	if node == nil {
		t.Fatal("缺读取来源node-1")
	}
	start := managementReadStart(*node, "management-real-claim", 0, 0, 1)
	v := apply(start)
	claim := meta.ServiceClaim{ClusterUID: r.identity.ClusterUID, MetaGroupUID: r.identity.MetaGroupUID, Instance: meta.ServiceInstanceID{NodeUID: node.UID, ServiceEpoch: 1, BootID: [16]byte{1}}, PublicKey: start.BeginServiceTakeover.Start.PublicKey, ActionID: start.Admin.ActionID, Position: v.AppliedPosition}
	in := meta.RegisterServiceInput{Claim: claim, Instance: claim.Instance, PublicKey: claim.PublicKey, ProofNonce: [16]byte{13}}
	in.ProofSignature = ed25519.Sign(managementReadKey(1), meta.ServiceRegistrationSigningBytes(claim.ClusterUID, in))
	registered := apply(meta.Command{Kind: meta.CmdRegisterService, ClusterUID: claim.ClusterUID, MetaGroupUID: claim.MetaGroupUID, Admin: m2deAdmin("management-real-register"), RegisterService: &in})
	gate, session, secret := metaAuthorizationFixtureForClaim(t, claim, registered.AppliedPosition, registered.AppliedPosition.Index, permissions...)
	if err := r.options.ManagementAuthority.Bind(gate); err != nil {
		t.Fatal(err)
	}
	return gate, session, secret
}
func managementReadFixtureRF1(t *testing.T, ctx context.Context, r *Runner, permissions ...meta.Permission) (*auth.Gate, auth.Session, string) {
	t.Helper()
	return managementReadFixture(t, r, func(c meta.Command) meta.Result { return enrollmentResultRF1(t, ctx, r, c) }, func(q metastore.Query) metastore.ReadValue {
		v, e := r.ReadLocal(ctx, q)
		if e != nil {
			t.Fatal(e)
		}
		return v.Value
	}, permissions...)
}

func TestMetaManagementReadFreshClaimFencesTakeoverAndStop(t *testing.T) {
	for _, mode := range []string{"takeover", "stop"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			r, err := Open(Options{DataDir: t.TempDir(), Identity: m2bIdentity(1), ManualTicks: true, ManagementAuthority: managementReadAuthority(t)})
			if err != nil {
				t.Fatal(err)
			}
			registerRunnerCloseDiagnostics(t, r)
			if err = m2bElectUntilReady(ctx, r, 1); err != nil {
				t.Fatal(err)
			}
			gate, session, _ := managementReadFixtureRF1(t, ctx, r, meta.PermissionClusterInspect)
			claim, err := gate.ExecutionClaim(session)
			if err != nil {
				t.Fatal(err)
			}
			proof, err := readOperationAuthorizedRF1(ctx, r, session, metastore.Query{Kind: metastore.QueryMeta})
			if err != nil || !proof.Value.Found || proof.ManagementClaim != claim {
				t.Fatal("真实来源未得到绑定证明", err, proof)
			}
			if forged, e := r.ReadMetaAuthorized(ctx, session, metastore.Query{Kind: metastore.QueryMeta, ManagementClaim: claim}); e == nil || forged.Value.Found {
				t.Fatal("调用者可自带来源", e)
			}
			if mode == "takeover" {
				node, e := r.ReadLocal(ctx, metastore.Query{Kind: metastore.QueryNode, NodeUID: claim.Instance.NodeUID})
				if e != nil {
					t.Fatal(e)
				}
				if result := enrollmentResultRF1(t, ctx, r, managementReadStart(*node.Value.Node, "read-successor", 1, 1, 2)); result.Code != meta.CodeApplied {
					t.Fatal(result)
				}
			} else {
				receipt := meta.ServiceStopReceipt{Claim: claim, ClusterUID: claim.ClusterUID, Instance: claim.Instance, PublicKey: claim.PublicKey, ReadIndex: proof.AppliedIndex, Nonce: [16]byte{19}}
				receipt.Signature = ed25519.Sign(managementReadKey(1), meta.ServiceStopSigningBytes(receipt))
				if result := enrollmentResultRF1(t, ctx, r, meta.Command{Kind: meta.CmdRecordServiceStop, ClusterUID: claim.ClusterUID, MetaGroupUID: claim.MetaGroupUID, Admin: m2deAdmin("read-stop"), RecordServiceStop: &meta.RecordServiceStopInput{Receipt: receipt}}); result.Code != meta.CodeApplied {
					t.Fatal(result)
				}
			}
			if err = gate.CheckSession(session); err != nil {
				t.Fatal("本地证明过期会掩盖真实fresh校验", err)
			}
			before, err := r.memory.LastIndex()
			if err != nil {
				t.Fatal(err)
			}
			denied, err := readOperationAuthorizedRF1(ctx, r, session, metastore.Query{Kind: metastore.QueryMeta})
			if !errors.Is(err, auth.ErrAuthorityUnavailable) || denied.Value.Found || denied.ManagementClaim != (meta.ServiceClaim{}) {
				t.Fatal("本地仍有效的旧来源被释放", err, denied)
			}
			if local, e := r.ReadLocal(ctx, metastore.Query{Kind: metastore.QueryMeta, ManagementClaim: claim}); !errors.Is(e, metastore.ErrManagementReadStale) || local.Value.Found {
				t.Fatal("显式来源本地检查失败", e)
			}
			after, e := r.memory.LastIndex()
			if e != nil || before != after || r.Status().Fault != nil || !r.Status().Ready {
				t.Fatal("只读拒绝追加或损坏Raft", e, r.Status())
			}
			if healthy, e := r.ReadLocal(ctx, metastore.Query{Kind: metastore.QueryMeta}); e != nil || !healthy.Value.Found {
				t.Fatal("来源拒绝污染内部读取", e)
			}
		})
	}
}

func TestMetaPublicOwnerFreezesActualExecutionOrigin(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	dir := t.TempDir()
	r, err := Open(Options{DataDir: dir, Identity: m2bIdentity(1), ManualTicks: true, ManagementAuthority: managementReadAuthority(t)})
	if err != nil {
		t.Fatal(err)
	}
	registerRunnerCloseDiagnostics(t, r)
	if err = m2bElectUntilReady(ctx, r, 1); err != nil {
		t.Fatal(err)
	}
	gate, session, _ := managementReadFixtureRF1(t, ctx, r, meta.PermissionClusterMembership)
	claim, err := gate.ExecutionClaim(session)
	if err != nil {
		t.Fatal(err)
	}
	command := replicaReplacementAuthorizationCommand()
	proposal, err := r.ProposeAuthorized(ctx, session, command)
	if err != nil {
		t.Fatal(err)
	}
	outcome := awaitReplicaReplacementRF1(t, ctx, r, proposal)
	if outcome.Err != nil || outcome.Result.Code != meta.CodeNotFound {
		t.Fatal(outcome)
	}
	audit, err := r.ReadLocal(ctx, metastore.Query{Kind: metastore.QueryAudit, AuditSequence: outcome.Result.AuditSequence})
	if err != nil || audit.Value.Audit == nil || audit.Value.Audit.ExecutionOrigin == nil || audit.Value.Audit.ExecutionOrigin.Class != meta.ExecutionPublic || audit.Value.Audit.ExecutionOrigin.Claim == nil || *audit.Value.Audit.ExecutionOrigin.Claim != claim {
		t.Fatal("真实owner未将最终Gate来源写入首次审计", err, audit.Value.Audit)
	}
	forged := command.Clone()
	forged.Admin.ActionID = "public-forged-source"
	forged.ExecutionOrigin = &meta.ExecutionOrigin{Class: meta.ExecutionPublic, Claim: &claim}
	before, err := r.memory.LastIndex()
	if err != nil {
		t.Fatal(err)
	}
	if p, e := r.ProposeAuthorized(ctx, session, forged); !errors.Is(e, auth.ErrPermissionDenied) || p.Done != nil {
		t.Fatal("公开调用者可携带来源", e)
	}
	after, err := r.memory.LastIndex()
	if err != nil || after != before {
		t.Fatal("拒绝自带来源后追加日志", before, after, err)
	}
	node, err := r.ReadLocal(ctx, metastore.Query{Kind: metastore.QueryNode, NodeUID: claim.Instance.NodeUID})
	if err != nil {
		t.Fatal(err)
	}
	if result := enrollmentResultRF1(t, ctx, r, managementReadStart(*node.Value.Node, "public-owner-successor", 1, 1, 2)); result.Code != meta.CodeApplied {
		t.Fatal(result)
	}
	if err := gate.CheckSession(session); err != nil {
		t.Fatal("旧Gate必须仍本地有效才能验证Meta围栏", err)
	}
	proposal, err = r.ProposeAuthorized(ctx, session, command)
	if err != nil {
		t.Fatal(err)
	}
	replayed := awaitReplicaReplacementRF1(t, ctx, r, proposal)
	if replayed.Err != nil || replayed.Result.Code != meta.CodeNotFound || replayed.Result.AppliedPosition != outcome.Result.AppliedPosition || replayed.Result.AuditSequence != outcome.Result.AuditSequence {
		t.Fatal("原Action没有先返回首次业务结果", replayed)
	}
	command.Admin.ActionID = "public-retired-new-action"
	proposal, err = r.ProposeAuthorized(ctx, session, command)
	if err != nil {
		t.Fatal(err)
	}
	stale := awaitReplicaReplacementRF1(t, ctx, r, proposal)
	if stale.Err != nil || stale.Result.Code != meta.CodeStaleFence || r.Status().Fault != nil {
		t.Fatal("旧来源的新动作未正常STALE_FENCE", stale, r.Status())
	}
	first, err := r.ReadLocal(ctx, metastore.Query{Kind: metastore.QueryAudit, AuditSequence: outcome.Result.AuditSequence})
	if err != nil || first.Value.Audit == nil || first.Value.Audit.ExecutionOrigin == nil || *first.Value.Audit.ExecutionOrigin.Claim != claim {
		t.Fatal("重放或后继接管改写首次来源", err)
	}
	if err := r.Close(ctx); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(Options{DataDir: dir, Identity: m2bIdentity(1), ManualTicks: true})
	if err != nil {
		t.Fatal("后继接管不能使合法历史来源在重开时失效", err)
	}
	registerRunnerCloseDiagnostics(t, reopened)
	if err := m2bElectUntilReady(ctx, reopened, 1); err != nil {
		t.Fatal("WAL重开后未完成真实Raft恢复", err)
	}
	restored, err := reopened.ReadLocal(ctx, metastore.Query{Kind: metastore.QueryAudit, AuditSequence: outcome.Result.AuditSequence})
	if err != nil || restored.Value.Audit == nil || restored.Value.Audit.ExecutionOrigin == nil || *restored.Value.Audit.ExecutionOrigin.Claim != claim {
		t.Fatal("真实WAL重开丢失首次来源", err, restored)
	}
}
