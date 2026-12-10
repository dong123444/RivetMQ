package auth

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/queue"
)

func TestDataTargetReadinessRequiresLiveExactGrant(t *testing.T) {
	gate, request, proof, raw, target := dataExecutionFixture(t, time.Unix(100, 0))
	dataExecutionSession(t, gate, request, proof, raw)
	reader, ok := any(gate).(interface {
		DataTargetReady(queue.ServiceTarget) bool
	})
	if !ok {
		t.Fatal("缺少不借用凭据或管理proof的DATA目标就绪查询")
	}
	if !reader.DataTargetReady(target) {
		t.Fatal("当前已授目标未就绪")
	}
	changed := target
	changed.PlacementEpoch++
	if reader.DataTargetReady(changed) {
		t.Fatal("不同完整目标被误报就绪")
	}
	gate.now = func() time.Time { return request.started.Add(gate.limits.TTL) }
	if reader.DataTargetReady(target) {
		t.Fatal("过期DATA仍报告就绪")
	}
	gate.now = func() time.Time { return request.started }
	if err := gate.CloseAdmission(context.Background()); err != nil {
		t.Fatal(err)
	}
	if reader.DataTargetReady(target) {
		t.Fatal("封口DATA仍报告就绪")
	}
}

func TestAuthorityUsesCannotExchangeProof(t *testing.T) {
	now := time.Unix(100, 0)
	mgmt, _, mr, mp, raw := authorityGateFixture(t, &now, meta.AuthorityManagement)
	data, _, dr, dp, _ := authorityGateFixture(t, &now, meta.AuthorityData)
	if mr.ID() != dr.ID() {
		t.Fatal("本例必须主动制造相同RequestID")
	}
	if _, err := data.Install(dr, mp); err == nil {
		t.Fatal("管理证明安装到数据用途")
	}
	// 被拒绝请求的预留已取消；数据证明较晚开始，独立计算自己的截止。
	now = now.Add(data.limits.TTL / 2)
	dr, err := data.BeginProof([]queue.QueueUID{"queue-a"})
	if err != nil {
		t.Fatal(err)
	}
	dp.RequestID = dr.ID()
	if _, err := data.Install(dr, dp); err != nil {
		t.Fatal("合法数据证明不可用", err)
	}
	receipt, err := mgmt.Install(mr, mp)
	if err != nil || receipt.Use != meta.AuthorityManagement || receipt.Claim != mp.Claim {
		t.Fatal("管理安装回执丢失用途或来源", receipt, err)
	}
	s, err := mgmt.Authenticate(raw)
	if err != nil {
		t.Fatal(err)
	}
	if err := data.CheckSession(s); err != nil {
		t.Fatal("同claim凭据应在DATA自己的证明上验证", err)
	}
	if err := data.Admit(s, Admission{Scope: ScopeData, QueueUID: "queue-a", PartitionUID: "part-a", OwnerGroupUID: "owner-a", LifecycleEpoch: 1, Operation: queue.CmdPublish}, func() error { return nil }); err != nil {
		t.Fatal(err)
	}
	calls := 0
	if err := mgmt.Admit(s, Admission{Scope: ScopeData, QueueUID: "queue-a", PartitionUID: "part-a", OwnerGroupUID: "owner-a", LifecycleEpoch: 1, Operation: queue.CmdPublish}, func() error { calls++; return nil }); !errors.Is(err, ErrPermissionDenied) || calls != 0 {
		t.Fatal("管理用途获数据权限", err)
	}
	if err := data.Admit(s, Admission{Scope: ScopeCluster, Permission: Permission(meta.PermissionClusterConfigure)}, func() error { calls++; return nil }); !errors.Is(err, ErrPermissionDenied) || calls != 0 {
		t.Fatal("数据用途获管理权限", err)
	}
	// MGMT过期不能剥夺另一份较晚开始的DATA证明；会话不携带用途授予位。
	now = mr.started.Add(mgmt.limits.TTL)
	if err := mgmt.CheckSession(s); !errors.Is(err, ErrAuthorityUnavailable) {
		t.Fatal(err)
	}
	if err := data.CheckSession(s); err != nil {
		t.Fatal("MGMT到期误伤DATA自己的有效证明", err)
	}
}

func TestAuthorityClaimAndUseMustMatchAtEveryProofLayer(t *testing.T) {
	for _, field := range []string{"proof-use", "proof-claim", "snapshot-use", "snapshot-claim", "head-action", "head-position"} {
		t.Run(field, func(t *testing.T) {
			now := time.Unix(100, 0)
			g, _, r, p, _ := authorityGateFixture(t, &now, meta.AuthorityManagement)
			switch field {
			case "proof-use":
				p.Use = meta.AuthorityData
			case "proof-claim":
				p.Claim.ActionID = "other"
			case "snapshot-use":
				p.Snapshot.Use = meta.AuthorityData
			case "snapshot-claim":
				p.Snapshot.Claim.ActionID = "other"
			case "head-action":
				p.Snapshot.ServiceSession.ClaimActionID = "other"
			case "head-position":
				p.Snapshot.ServiceSession.ClaimPosition.Index++
			}
			if _, err := g.Install(r, p); err == nil {
				t.Fatal("授权层绑定不一致仍被接受")
			}
		})
	}
}

func TestAuthorityOpaqueSessionBindsFullClaim(t *testing.T) {
	now := time.Unix(100, 0)
	g, _, r, p, raw := authorityGateFixture(t, &now, meta.AuthorityManagement)
	if _, err := g.Install(r, p); err != nil {
		t.Fatal(err)
	}
	s, err := g.Authenticate(raw)
	if err != nil {
		t.Fatal(err)
	}
	if claim, err := g.ExecutionClaim(s); err != nil || claim != p.Claim {
		t.Fatal(claim, err)
	}
	s.claim.ActionID = "other"
	if _, err := g.ExecutionClaim(s); !errors.Is(err, ErrUnauthenticated) {
		t.Fatal("同实例伪Claim票据被接受", err)
	}
	if err := g.Admit(s, Admission{Scope: ScopeCluster, Permission: Permission(meta.PermissionClusterConfigure)}, func() error { t.Error("伪来源进入owner"); return nil }); !errors.Is(err, ErrUnauthenticated) {
		t.Fatal(err)
	}
	managementDigest, err := p.Snapshot.ResourceDigest()
	if err != nil {
		t.Fatal(err)
	}
	p.Snapshot.Use = meta.AuthorityData
	dataDigest, err := p.Snapshot.ResourceDigest()
	if err != nil || managementDigest == dataDigest {
		t.Fatal("资源摘要未绑定用途", err)
	}
}

func TestAuthorityRejectsPreclaimAndPartialIdentity(t *testing.T) {
	now := time.Unix(100, 0)
	g, _, _, _, _ := authorityGateFixture(t, &now, meta.AuthorityData)
	for _, field := range []string{"claim", "use", "scope", "key", "epoch"} {
		t.Run(field, func(t *testing.T) {
			i := g.identity
			switch field {
			case "claim":
				i.Claim = meta.ServiceClaim{}
			case "use":
				i.Use = 0
			case "scope":
				i.Claim.MetaGroupUID = "foreign"
			case "key":
				i.Claim.PublicKey[0]++
			case "epoch":
				i.Instance.ServiceEpoch++
			}
			if _, err := NewGate(i, DefaultLimits(), nil); err == nil {
				t.Fatal("不完整或不一致身份获得Gate")
			}
		})
	}
}

func TestAuthorityManagementReleaseUsesMetaScope(t *testing.T) {
	now := time.Unix(100, 0)
	mgmt, b, r, proof, raw := authorityGateFixture(t, &now, meta.AuthorityManagement)
	if _, err := mgmt.Install(r, proof); err != nil {
		t.Fatal(err)
	}
	a, _ := NewManagementAuthority(b)
	if err := a.Bind(mgmt); err != nil {
		t.Fatal(err)
	}
	s, err := a.Authenticate(raw)
	if err != nil {
		t.Fatal(err)
	}
	request := ResourceRequest{Scope: ScopeMeta, QueueUIDs: []queue.QueueUID{"queue-a"}, Permission: Permission(meta.PermissionQueueInspect)}
	calls := 0
	if err := a.Release(s, request, func() error { calls++; return nil }); err != nil || calls != 1 {
		t.Fatal("管理读应按定义授权释放", err)
	}
	bad := request
	bad.OwnerGroupUID, bad.PartitionUID, bad.LifecycleEpoch = "owner-a", "part-a", 1
	if err := a.Release(s, bad, func() error { calls++; return nil }); !errors.Is(err, ErrPermissionDenied) || calls != 1 {
		t.Fatal("管理读混入数据owner", err)
	}
	bad.Scope = ScopeData
	if err := a.Release(s, bad, func() error { calls++; return nil }); !errors.Is(err, ErrPermissionDenied) || calls != 1 {
		t.Fatal("provider放行数据释放", err)
	}
	data, _, dr, dp, _ := authorityGateFixture(t, &now, meta.AuthorityData)
	if _, err := data.Install(dr, dp); err != nil {
		t.Fatal(err)
	}
	if err := data.Release(s, request, func() error { calls++; return nil }); !errors.Is(err, ErrPermissionDenied) || calls != 1 {
		t.Fatal("数据Gate放行Meta释放", err)
	}
}

func TestDataExecutionRequiresExplicitTargetGrant(t *testing.T) {
	now := time.Unix(100, 0)
	g, request, proof, raw := gateFixture(t, &now, false)
	if _, err := g.Install(request, proof); err != nil {
		t.Fatal(err)
	}
	session, err := g.Authenticate(raw)
	if err != nil {
		t.Fatal(err)
	}
	executionGate, ok := any(g).(interface {
		DataExecution(Session, queue.ServiceTarget) (queue.ServiceExecution, error)
	})
	if !ok {
		t.Fatal("Gate尚不能生成绑定完整DATA授权的执行来源")
	}
	target := queue.ServiceTarget{ClusterUID: "cluster-a", MetaGroupUID: "meta-a", QueueUID: "queue-a", PartitionUID: "part-a", OwnerGroupUID: "owner-a", LifecycleEpoch: 1, PlacementEpoch: 1, PlacementDigest: [32]byte{1}}
	if execution, err := executionGate.DataExecution(session, target); err == nil || execution != (queue.ServiceExecution{}) {
		t.Fatal("只有队列元数据却无DATA grant时生成了执行来源", execution, err)
	}
}

func dataExecutionFixture(t *testing.T, now time.Time) (*Gate, ProofRequest, AuthorityProof, string, queue.ServiceTarget) {
	t.Helper()
	clock := now
	gate, request, proof, raw := gateFixture(t, &clock, false)
	target := queue.ServiceTarget{
		ClusterUID: "cluster-a", MetaGroupUID: "meta-a", QueueUID: "queue-a",
		PartitionUID: "part-a", OwnerGroupUID: "owner-a", LifecycleEpoch: 1,
		PlacementEpoch: 1, PlacementDigest: [32]byte{1},
	}
	proof.Snapshot.Instance.RegisteredPosition = queue.Position{Index: 2}
	proof.ReadIndex, proof.AppliedIndex, proof.CommitIndex = 3, 3, 3
	grant := dataExecutionGrant(t, proof, target, "data-grant", queue.Position{Index: 3})
	proof.Snapshot.DataGrant = &grant
	return gate, request, proof, raw, target
}

func TestAdmitDataExecutionAtomicallyBindsGrantAndAdmission(t *testing.T) {
	gate, request, proof, raw, target := dataExecutionFixture(t, time.Unix(100, 0))
	session := dataExecutionSession(t, gate, request, proof, raw)
	execution, err := gate.DataExecution(session, target)
	if err != nil {
		t.Fatal(err)
	}
	owner, ok := any(gate).(interface {
		AdmitDataExecution(Session, Admission, queue.ServiceExecution, func() error) error
	})
	if !ok {
		t.Fatal("Gate尚不能在最终append锁内绑定捕获的DATA来源")
	}
	admission := Admission{Scope: ScopeData, QueueUID: target.QueueUID, PartitionUID: target.PartitionUID, OwnerGroupUID: target.OwnerGroupUID, LifecycleEpoch: target.LifecycleEpoch, Operation: queue.CmdPublish}
	calls := 0
	callback := func() error { calls++; return nil }
	if err := owner.AdmitDataExecution(session, admission, execution, callback); err != nil || calls != 1 {
		t.Fatal("合法来源不能进入同步owner", err, calls)
	}
	foreign := admission
	foreign.PartitionUID = "another-partition"
	if err := owner.AdmitDataExecution(session, foreign, execution, callback); err == nil || calls != 1 {
		t.Fatal("来源和入场分区不符仍调用append", err, calls)
	}
	forged := execution
	forged.GrantActionID = "caller-forged"
	if err := owner.AdmitDataExecution(session, admission, forged, callback); err == nil || calls != 1 {
		t.Fatal("调用者替换grant来源仍进入append", err, calls)
	}
	newGrant := dataExecutionGrant(t, proof, target, "new-grant", queue.Position{Index: 4})
	if _, _, err := installDataGrantAt(t, gate, proof, 4, &newGrant); err != nil {
		t.Fatal(err)
	}
	if err := owner.AdmitDataExecution(session, admission, execution, callback); err == nil || calls != 1 {
		t.Fatal("捕获与append之间替换grant后仍放行旧来源", err, calls)
	}
	current, err := gate.DataExecution(session, target)
	if err != nil {
		t.Fatal(err)
	}
	if err := owner.AdmitDataExecution(session, admission, current, callback); err != nil || calls != 2 {
		t.Fatal("同凭据的当前真实grant不可用", err, calls)
	}
}

func TestReleaseDataExecutionRejectsGrantChangeWithoutLosingRBAC(t *testing.T) {
	g, request, proof, raw, target := dataExecutionFixture(t, time.Unix(100, 0))
	session := dataExecutionSession(t, g, request, proof, raw)
	execution, err := g.DataExecution(session, target)
	if err != nil {
		t.Fatal(err)
	}
	releaser, ok := any(g).(interface {
		ReleaseDataExecution(Session, ResourceRequest, queue.ServiceExecution, func() error) error
	})
	if !ok {
		t.Fatal("Gate尚不能原子复核敏感释放的DATA来源")
	}
	resource := ResourceRequest{Scope: ScopeData, QueueUIDs: []queue.QueueUID{target.QueueUID}, PartitionUID: target.PartitionUID, OwnerGroupUID: target.OwnerGroupUID, LifecycleEpoch: target.LifecycleEpoch, Operation: queue.CmdPublish, Permission: Permission(meta.PermissionQueuePublish)}
	calls := 0
	callback := func() error {
		calls++
		if g.mu.TryLock() {
			g.mu.Unlock()
			return errors.New("释放回调未受同一权限锁保护")
		}
		return nil
	}
	if err := releaser.ReleaseDataExecution(session, resource, execution, callback); err != nil || calls != 1 {
		t.Fatal("合法敏感释放失败", err, calls)
	}
	wrong := resource
	wrong.QueueUIDs = []queue.QueueUID{"unrelated"}
	if err := releaser.ReleaseDataExecution(session, wrong, execution, callback); err == nil || calls != 1 {
		t.Fatal("不匹配的释放目标被接受", err, calls)
	}
	if _, _, err := installDataGrantAt(t, g, proof, 4, nil); err != nil {
		t.Fatal(err)
	}
	if err := g.CheckSession(session); err != nil {
		t.Fatal("夹具必须保留有效凭据以独立检验grant撤销", err)
	}
	if err := releaser.ReleaseDataExecution(session, resource, execution, callback); err == nil || calls != 1 {
		t.Fatal("grant已撤销但RBAC仍有效时释放了结果", err, calls)
	}
}

func dataExecutionGrant(t *testing.T, proof AuthorityProof, target queue.ServiceTarget, action meta.ActionID, position queue.Position) meta.ServiceDataGrant {
	t.Helper()
	grant := meta.ServiceDataGrant{
		Claim: proof.Claim, ActionID: action, Position: position,
		SecurityEpoch: proof.Snapshot.Security.Epoch, SecurityDigest: proof.Snapshot.Security.Digest,
		Targets: []queue.ServiceTarget{target},
	}
	var err error
	grant.Digest, err = meta.ServiceDataGrantDigest(grant)
	if err != nil {
		t.Fatal(err)
	}
	return grant
}

func installDataGrantAt(t *testing.T, gate *Gate, template AuthorityProof, readIndex uint64, grant *meta.ServiceDataGrant) (ProofRequest, AuthorityProof, error) {
	t.Helper()
	request, err := gate.BeginProof([]queue.QueueUID{"queue-a"})
	if err != nil {
		t.Fatal(err)
	}
	template.RequestID = request.ID()
	template.ReadIndex = readIndex
	template.AppliedIndex = readIndex
	template.CommitIndex = readIndex
	if grant == nil {
		template.Snapshot.DataGrant = nil
	} else {
		copy := grant.Clone()
		template.Snapshot.DataGrant = &copy
	}
	_, err = gate.Install(request, template)
	return request, template, err
}

func dataExecutionSession(t *testing.T, gate *Gate, request ProofRequest, proof AuthorityProof, raw string) Session {
	t.Helper()
	if _, err := gate.Install(request, proof); err != nil {
		t.Fatal(err)
	}
	session, err := gate.Authenticate(raw)
	if err != nil {
		t.Fatal(err)
	}
	return session
}

func TestDataExecutionReturnsCompleteGrantedSource(t *testing.T) {
	now := time.Unix(100, 0)
	gate, request, proof, raw, target := dataExecutionFixture(t, now)
	session := dataExecutionSession(t, gate, request, proof, raw)
	execution, err := gate.DataExecution(session, target)
	want := queue.ServiceExecution{
		Token:         queue.ServiceToken{ClusterUID: "cluster-a", MetaGroupUID: "meta-a", NodeUID: "node-a", Epoch: 1, BootID: [16]byte{1}, PublicKey: [32]byte{2}},
		ClaimActionID: "claim", ClaimPosition: queue.Position{Index: 1},
		GrantActionID: "data-grant", GrantPosition: queue.Position{Index: 3}, Target: target,
	}
	if err != nil || execution != want {
		t.Fatalf("DATA执行来源未完整绑定claim、grant和target: got=%+v want=%+v err=%v", execution, want, err)
	}
}

func TestDataExecutionRequiresExactCompleteTarget(t *testing.T) {
	mutations := map[string]func(*queue.ServiceTarget){
		"cluster":          func(v *queue.ServiceTarget) { v.ClusterUID = "other-cluster" },
		"meta group":       func(v *queue.ServiceTarget) { v.MetaGroupUID = "other-meta" },
		"queue":            func(v *queue.ServiceTarget) { v.QueueUID = "other-queue" },
		"partition":        func(v *queue.ServiceTarget) { v.PartitionUID = "other-part" },
		"owner":            func(v *queue.ServiceTarget) { v.OwnerGroupUID = "other-owner" },
		"lifecycle":        func(v *queue.ServiceTarget) { v.LifecycleEpoch++ },
		"placement epoch":  func(v *queue.ServiceTarget) { v.PlacementEpoch++ },
		"placement digest": func(v *queue.ServiceTarget) { v.PlacementDigest[0]++ },
	}
	for name, mutate := range mutations {
		t.Run(name, func(t *testing.T) {
			now := time.Unix(100, 0)
			gate, request, proof, raw, target := dataExecutionFixture(t, now)
			session := dataExecutionSession(t, gate, request, proof, raw)
			mutate(&target)
			if execution, err := gate.DataExecution(session, target); err == nil || execution != (queue.ServiceExecution{}) {
				t.Fatalf("目标字段不精确匹配时返回执行来源: execution=%+v err=%v", execution, err)
			}
		})
	}
}

func TestDataGrantRequiresDataUseAndValidOpaqueSession(t *testing.T) {
	t.Run("management use", func(t *testing.T) {
		now := time.Unix(100, 0)
		gate, _, request, proof, _ := authorityGateFixture(t, &now, meta.AuthorityManagement)
		target := queue.ServiceTarget{ClusterUID: "cluster-a", MetaGroupUID: "meta-a", QueueUID: "queue-a", PartitionUID: "part-a", OwnerGroupUID: "owner-a", LifecycleEpoch: 1, PlacementEpoch: 1, PlacementDigest: [32]byte{1}}
		grant := dataExecutionGrant(t, proof, target, "data-grant", queue.Position{Index: 3})
		proof.Snapshot.DataGrant = &grant
		proof.ReadIndex, proof.AppliedIndex, proof.CommitIndex = 3, 3, 3
		if receipt, err := gate.Install(request, proof); err == nil || !reflect.DeepEqual(receipt, meta.ServiceInstallReceipt{}) {
			t.Fatalf("MGMT用途接受了DATA grant: receipt=%+v err=%v", receipt, err)
		}
	})
	t.Run("session claim and credential revision", func(t *testing.T) {
		for _, field := range []string{"claim", "credential revision"} {
			t.Run(field, func(t *testing.T) {
				now := time.Unix(100, 0)
				gate, request, proof, raw, target := dataExecutionFixture(t, now)
				session := dataExecutionSession(t, gate, request, proof, raw)
				if field == "claim" {
					session.claim.ActionID = "forged-claim"
				} else {
					session.credentialRevision++
				}
				if execution, err := gate.DataExecution(session, target); err == nil || execution != (queue.ServiceExecution{}) {
					t.Fatalf("伪造session来源被接受: execution=%+v err=%v", execution, err)
				}
			})
		}
	})
}

func TestDataExecutionRequiresLiveUnsealedAuthorityAndResource(t *testing.T) {
	for _, mode := range []string{"expired", "sealed"} {
		t.Run(mode, func(t *testing.T) {
			now := time.Unix(100, 0)
			gate, request, proof, raw, target := dataExecutionFixture(t, now)
			session := dataExecutionSession(t, gate, request, proof, raw)
			if mode == "expired" {
				gate.mu.Lock()
				gate.installed.expires = now
				gate.mu.Unlock()
			}
			if mode == "sealed" {
				if err := closeAdmissionForTest(t, gate, context.Background()); err != nil {
					t.Fatal(err)
				}
			}
			if execution, err := gate.DataExecution(session, target); err == nil || execution != (queue.ServiceExecution{}) {
				t.Fatalf("失效或未就绪资源仍返回执行来源: execution=%+v err=%v", execution, err)
			}
		})
	}
	for _, mode := range []queue.QueueMode{queue.ModeCreating, queue.ModeDeleted} {
		t.Run(string(mode), func(t *testing.T) {
			now := time.Unix(100, 0)
			gate, request, proof, _, _ := dataExecutionFixture(t, now)
			proof.Snapshot.Resources[0].Mode = mode
			if mode == queue.ModeDeleted {
				proof.Snapshot.Resources[0].Tombstone = true
			}
			if receipt, err := gate.Install(request, proof); err == nil || !reflect.DeepEqual(receipt, meta.ServiceInstallReceipt{}) {
				t.Fatalf("不活跃资源仍允许安装DATA grant: receipt=%+v err=%v", receipt, err)
			}
		})
	}
}

func TestDataExecutionAndInstalledGrantDoNotAliasCallerMemory(t *testing.T) {
	now := time.Unix(100, 0)
	gate, request, proof, raw, target := dataExecutionFixture(t, now)
	session := dataExecutionSession(t, gate, request, proof, raw)
	proof.Snapshot.DataGrant.Targets[0].PlacementEpoch++
	first, err := gate.DataExecution(session, target)
	if err != nil || first.Target != target {
		t.Fatalf("修改安装调用者持有的grant切片影响Gate: execution=%+v err=%v", first, err)
	}
	first.Target.PlacementDigest[0]++
	second, err := gate.DataExecution(session, target)
	if err != nil || second.Target != target {
		t.Fatalf("修改返回执行来源影响Gate内部授权: execution=%+v err=%v", second, err)
	}
}

func TestDataGrantHighWaterCannotBeRewrittenOrResurrected(t *testing.T) {
	now := time.Unix(100, 0)
	gate, request, proof, raw, target := dataExecutionFixture(t, now)
	session := dataExecutionSession(t, gate, request, proof, raw)
	initial := proof.Snapshot.DataGrant.Clone()

	t.Run("same read position is immutable", func(t *testing.T) {
		if _, _, err := installDataGrantAt(t, gate, proof, proof.ReadIndex, &initial); err != nil {
			t.Fatalf("同一ReadIndex重装完全相同grant应幂等成功: %v", err)
		}
		changed := initial.Clone()
		changed.ActionID = "other-grant"
		digest, err := meta.ServiceDataGrantDigest(changed)
		if err != nil {
			t.Fatal(err)
		}
		changed.Digest = digest
		if _, _, err := installDataGrantAt(t, gate, proof, proof.ReadIndex, &changed); err == nil {
			t.Fatal("同一ReadIndex允许替换为不同grant")
		}
	})

	newer := dataExecutionGrant(t, proof, target, "grant-four", queue.Position{Index: 4})
	if _, _, err := installDataGrantAt(t, gate, proof, 4, &newer); err != nil {
		t.Fatalf("安装较新合法grant失败: %v", err)
	}
	if _, _, err := installDataGrantAt(t, gate, proof, 5, nil); err != nil {
		t.Fatalf("清空grant撤销DATA授权失败: %v", err)
	}
	if _, _, err := installDataGrantAt(t, gate, proof, 6, &initial); err == nil {
		t.Fatal("撤销后较低grant被重新安装")
	}
	changedAtFloor := newer.Clone()
	changedAtFloor.ActionID = "changed-at-three"
	digest, err := meta.ServiceDataGrantDigest(changedAtFloor)
	if err != nil {
		t.Fatal(err)
	}
	changedAtFloor.Digest = digest
	if _, _, err := installDataGrantAt(t, gate, proof, 6, &changedAtFloor); err == nil {
		t.Fatal("撤销后同grant位置的不同摘要被重新安装")
	}
	restored := dataExecutionGrant(t, proof, target, "grant-five", queue.Position{Index: 5})
	if _, _, err := installDataGrantAt(t, gate, proof, 7, &restored); err != nil {
		t.Fatalf("撤销后较新合法grant不能恢复授权: %v", err)
	}
	if execution, err := gate.DataExecution(session, target); err != nil || execution.GrantActionID != string(restored.ActionID) || execution.GrantPosition != restored.Position {
		t.Fatalf("较新合法grant未恢复数据执行: execution=%+v err=%v", execution, err)
	}
}

func TestDataGrantShrinkCannotReuseMetadataBinding(t *testing.T) {
	now := time.Unix(100, 0)
	gate, request, proof, raw, first := dataExecutionFixture(t, now)
	second := first
	second.PartitionUID = "part-b"
	proof.Snapshot.Resources[0].Bindings = append(proof.Snapshot.Resources[0].Bindings, OwnerBinding{PartitionUID: second.PartitionUID, OwnerGroupUID: second.OwnerGroupUID})
	proof.Snapshot.DataGrant.Targets = append(proof.Snapshot.DataGrant.Targets, second)
	var err error
	proof.Snapshot.DataGrant.Digest, err = meta.ServiceDataGrantDigest(*proof.Snapshot.DataGrant)
	if err != nil {
		t.Fatal(err)
	}
	session := dataExecutionSession(t, gate, request, proof, raw)
	if _, err = gate.DataExecution(session, first); err != nil {
		t.Fatal(err)
	}
	latest := dataExecutionGrant(t, proof, second, "grant-shrink", queue.Position{Index: 4})
	if _, _, err = installDataGrantAt(t, gate, proof, 4, &latest); err != nil {
		t.Fatal(err)
	}
	if out, err := gate.DataExecution(session, first); err == nil || out != (queue.ServiceExecution{}) {
		t.Fatal("旧目标仅凭仍在元数据中便恢复权限", out, err)
	}
	if out, err := gate.DataExecution(session, second); err != nil || out.Target != second || out.GrantActionID != "grant-shrink" {
		t.Fatal("保留目标不可用", out, err)
	}
}

func TestDataGrantRevocationRejectsExactHistoricalResurrection(t *testing.T) {
	gate, request, proof, raw, target := dataExecutionFixture(t, time.Unix(100, 0))
	session := dataExecutionSession(t, gate, request, proof, raw)
	original := proof.Snapshot.DataGrant.Clone()
	if _, _, err := installDataGrantAt(t, gate, proof, 4, nil); err != nil {
		t.Fatal(err)
	}
	if _, _, err := installDataGrantAt(t, gate, proof, 5, &original); err == nil {
		t.Fatal("明确撤销后原样旧grant仍能复活")
	}
	if execution, err := gate.DataExecution(session, target); err == nil || execution != (queue.ServiceExecution{}) {
		t.Fatal("被撤销来源恢复了执行能力", execution, err)
	}
}
