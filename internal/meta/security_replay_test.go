package meta

import (
	"crypto/ed25519"
	"errors"
	"fmt"
	"reflect"
	"testing"

	"github.com/dong123444/RivetMQ/internal/queue"
)

func seedReplayRoot(t *testing.T, v *securityReplayView) (CredentialRecord, RoleRecord) {
	t.Helper()
	cluster := v.meta.ClusterUID
	role := replayTestRole("root", cluster, true)
	cred := replayTestCredential("0123456789abcdef0123456789abcdef", "root", 1)
	cmd := Command{Kind: CmdBootstrapSecurity, ClusterUID: cluster, MetaGroupUID: v.meta.MetaGroupUID, Admin: replayTestAdmin("bootstrap-root"), BootstrapSecurity: &BootstrapSecurityInput{Credential: cred, Role: role}}
	ctx := ApplyContext{ClusterUID: cluster, MetaGroupUID: v.meta.MetaGroupUID, Position: queue.Position{Index: v.meta.AppliedPosition.Index + 1}}
	b, _, err := Reduce(v, cmd, ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := v.applySecurity(b); err != nil {
		t.Fatal(err)
	}
	return cred, role
}

func assertAuditedBusinessReject(t *testing.T, b MutationBatch, r Result, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("已提交业务拒绝不能停止 reducer: %v", err)
	}
	if r.Code == CodeApplied || len(b.AuditWrites) != 1 || len(b.ActionWrites) != 1 || b.AuditWrites[0].Outcome == nil || b.ActionWrites[0].AuditSequence != b.AuditWrites[0].Sequence {
		t.Fatalf("业务拒绝必须有 Outcome/Audit/首次 Action: result=%+v batch=%+v", r, b)
	}
	if len(b.CredentialWrites)+len(b.RoleWrites)+len(b.EpochWrites)+len(b.EnforcementWrites)+len(b.ServiceWrites)+len(b.PolicyRolloutWrites) > 0 || b.SecurityWrite != nil {
		t.Fatal("业务拒绝不能产生业务状态或 epoch 写")
	}
}

func syncReplaySecurityDigest(t *testing.T, v *securityReplayView) {
	t.Helper()
	digest, err := SecurityContentDigest(v.CredentialsMust(), v.RolesMust())
	if err != nil {
		t.Fatal(err)
	}
	v.security.Digest = digest
	v.epochs[v.security.Epoch] = EpochRecord{Epoch: v.security.Epoch, Digest: digest, Position: queue.Position{Index: 1}}
}

func replayQueueGrants(cluster ClusterUID, prefix string, count int) []Grant {
	grants := make([]Grant, 0, count)
	for i := 0; i < count; i++ {
		grants = append(grants, Grant{Permission: PermissionQueuePublish, Resource: Resource{Kind: ResourceQueue, ClusterUID: cluster, QueueUID: queue.QueueUID(fmt.Sprintf("%s-%03d", prefix, i))}})
	}
	return grants
}

func assertSecurityBusinessReject(t *testing.T, b MutationBatch, r Result, err error) {
	t.Helper()
	assertAuditedBusinessReject(t, b, r, err)
	if r.Code != CodeConflict && r.Code != CodeInvalidState && r.Code != CodeNotFound {
		t.Fatalf("前置条件拒绝应返回 typed business code，得到 %s", r.Code)
	}
}

func TestSecurityLastAdministratorRejectionsAreAudited(t *testing.T) {
	t.Run("revoke root", func(t *testing.T) {
		v := newSecurityReplayView(t)
		root, _ := seedReplayRoot(t, v)
		cmd := Command{Kind: CmdRevokeCredential, ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Admin: replayTestAdmin("revoke-root"), RevokeCredential: &RevokeCredentialInput{KeyID: root.ID, ExpectedRevision: 1}}
		ctx := ApplyContext{ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Position: queue.Position{Index: v.meta.AppliedPosition.Index + 1}}
		b, r, err := Reduce(v, cmd, ctx)
		assertAuditedBusinessReject(t, b, r, err)
	})
	t.Run("replace root credential roles", func(t *testing.T) {
		v := newSecurityReplayView(t)
		root, _ := seedReplayRoot(t, v)
		reader := replayTestRole("reader", v.meta.ClusterUID, false)
		replayTestReduce(t, v, Command{Kind: CmdUpsertRole, ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Admin: replayTestAdmin("add-reader"), UpsertRole: &UpsertRoleInput{Role: reader}})
		cmd := Command{Kind: CmdReplaceCredentialRoles, ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Admin: replayTestAdmin("replace-root-roles"), ReplaceCredentialRoles: &ReplaceCredentialRolesInput{KeyID: root.ID, ExpectedRevision: 1, Roles: []RoleID{"reader"}}}
		ctx := ApplyContext{ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Position: queue.Position{Index: v.meta.AppliedPosition.Index + 1}}
		b, r, err := Reduce(v, cmd, ctx)
		assertAuditedBusinessReject(t, b, r, err)
	})
	t.Run("replace root role grants", func(t *testing.T) {
		v := newSecurityReplayView(t)
		_, role := seedReplayRoot(t, v)
		role.Grants = nil
		role.Revision = 2
		cmd := Command{Kind: CmdUpsertRole, ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Admin: replayTestAdmin("remove-root-grant"), UpsertRole: &UpsertRoleInput{Role: role, ExpectedRevision: 1}}
		ctx := ApplyContext{ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Position: queue.Position{Index: v.meta.AppliedPosition.Index + 1}}
		b, r, err := Reduce(v, cmd, ctx)
		assertAuditedBusinessReject(t, b, r, err)
	})
}

func TestSecurityMissingReferencedRoleIsAudited(t *testing.T) {
	v := newSecurityReplayView(t)
	seedReplayRoot(t, v)
	c := replayTestCredential("abcdef0123456789abcdef0123456789", "missing", 2)
	cmd := Command{Kind: CmdCreateCredential, ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Admin: replayTestAdmin("create-missing-role"), CreateCredential: &CreateCredentialInput{Credential: c}}
	ctx := ApplyContext{ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Position: queue.Position{Index: v.meta.AppliedPosition.Index + 1}}
	b, r, err := Reduce(v, cmd, ctx)
	assertAuditedBusinessReject(t, b, r, err)
}

func TestSecurityRecordBudgetsRejectWithAudit(t *testing.T) {
	t.Run("credential 1025", func(t *testing.T) {
		v := newSecurityReplayView(t)
		root, rootRole := seedReplayRoot(t, v)
		for i := 1; i < maxSecurityCredentials; i++ {
			id := KeyID(fmt.Sprintf("%032x", i))
			v.credentials[id] = replayTestCredential(id, rootRole.ID, v.security.Epoch)
		}
		v.credentials[root.ID] = root
		syncReplaySecurityDigest(t, v)
		candidate := replayTestCredential("ffffffffffffffffffffffffffffffff", rootRole.ID, v.security.Epoch+1)
		cmd := Command{Kind: CmdCreateCredential, ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Admin: replayTestAdmin("credential-1025"), CreateCredential: &CreateCredentialInput{Credential: candidate}}
		ctx := ApplyContext{ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Position: queue.Position{Index: v.meta.AppliedPosition.Index + 1}}
		b, r, err := Reduce(v, cmd, ctx)
		assertSecurityBusinessReject(t, b, r, err)
		if r.Code != CodeConflict {
			t.Fatalf("credential 上限应返回 Conflict，得到 %s", r.Code)
		}
	})

	t.Run("role 129", func(t *testing.T) {
		v := newSecurityReplayView(t)
		seedReplayRoot(t, v)
		for i := 0; i < maxSecurityRoles-1; i++ {
			id := RoleID(fmt.Sprintf("role-%03d", i))
			v.roles[id] = replayTestRole(id, v.meta.ClusterUID, false)
		}
		syncReplaySecurityDigest(t, v)
		id := RoleID("role-over-budget")
		role := replayTestRole(id, v.meta.ClusterUID, false)
		cmd := Command{Kind: CmdUpsertRole, ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Admin: replayTestAdmin("role-129"), UpsertRole: &UpsertRoleInput{Role: role}}
		ctx := ApplyContext{ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Position: queue.Position{Index: v.meta.AppliedPosition.Index + 1}}
		b, r, err := Reduce(v, cmd, ctx)
		assertSecurityBusinessReject(t, b, r, err)
		if r.Code != CodeConflict {
			t.Fatalf("role 上限应返回 Conflict，得到 %s", r.Code)
		}
	})

	t.Run("global grants 4097", func(t *testing.T) {
		v := newSecurityReplayView(t)
		_, rootRole := seedReplayRoot(t, v)
		rootRole.Grants = append(rootRole.Grants, replayQueueGrants(v.meta.ClusterUID, "root-queue", maxSecurityGrants-1)...)
		v.roles[rootRole.ID] = rootRole
		for roleNo := 0; roleNo < 15; roleNo++ {
			id := RoleID(fmt.Sprintf("full-role-%02d", roleNo))
			v.roles[id] = RoleRecord{ID: id, Revision: 1, Grants: replayQueueGrants(v.meta.ClusterUID, fmt.Sprintf("role-%02d", roleNo), maxSecurityGrants)}
		}
		targetID := RoleID("underfull-role")
		v.roles[targetID] = replayTestRole(targetID, v.meta.ClusterUID, false)
		syncReplaySecurityDigest(t, v)
		candidate := RoleRecord{ID: targetID, Revision: 2, Grants: replayQueueGrants(v.meta.ClusterUID, "target-queue", 1)}
		cmd := Command{Kind: CmdUpsertRole, ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Admin: replayTestAdmin("grant-4097"), UpsertRole: &UpsertRoleInput{Role: candidate, ExpectedRevision: 1}}
		ctx := ApplyContext{ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Position: queue.Position{Index: v.meta.AppliedPosition.Index + 1}}
		b, r, err := Reduce(v, cmd, ctx)
		assertSecurityBusinessReject(t, b, r, err)
		if r.Code != CodeConflict {
			t.Fatalf("全局 grant 上限应返回 Conflict，得到 %s", r.Code)
		}
	})
}

func TestCrossClusterRoleGrantIsAuditedBusinessReject(t *testing.T) {
	t.Run("upsert role", func(t *testing.T) {
		v := newSecurityReplayView(t)
		seedReplayRoot(t, v)
		foreign := replayTestRole("foreign-role", "other-cluster", true)
		cmd := Command{Kind: CmdUpsertRole, ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Admin: replayTestAdmin("upsert-cross-cluster-role"), UpsertRole: &UpsertRoleInput{Role: foreign}}
		ctx := ApplyContext{ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Position: queue.Position{Index: v.meta.AppliedPosition.Index + 1}}
		b, r, err := Reduce(v, cmd, ctx)
		assertSecurityBusinessReject(t, b, r, err)
		if r.Code != CodeInvalidState {
			t.Fatalf("跨集群 Role grant 应返回 InvalidState，得到 %s", r.Code)
		}
	})

	t.Run("bootstrap root role", func(t *testing.T) {
		v := newSecurityReplayView(t)
		role := replayTestRole("foreign-root", "other-cluster", true)
		cred := replayTestCredential("11111111111111111111111111111111", role.ID, 1)
		cmd := Command{Kind: CmdBootstrapSecurity, ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Admin: replayTestAdmin("bootstrap-cross-cluster-root"), BootstrapSecurity: &BootstrapSecurityInput{Credential: cred, Role: role}}
		ctx := ApplyContext{ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Position: queue.Position{Index: v.meta.AppliedPosition.Index + 1}}
		b, r, err := Reduce(v, cmd, ctx)
		assertSecurityBusinessReject(t, b, r, err)
		if r.Code != CodeInvalidState {
			t.Fatalf("跨集群 bootstrap root 应返回 InvalidState，得到 %s", r.Code)
		}
	})
}

func TestSecurityCommandsBeforeBootstrapAreAuditedBusinessRejects(t *testing.T) {
	v := newSecurityReplayView(t)
	role := replayTestRole("prebootstrap", v.meta.ClusterUID, true)
	credential := replayTestCredential("22222222222222222222222222222222", role.ID, 1)
	commands := []Command{
		{Kind: CmdCreateCredential, CreateCredential: &CreateCredentialInput{Credential: credential}},
		{Kind: CmdRevokeCredential, RevokeCredential: &RevokeCredentialInput{KeyID: "33333333333333333333333333333333", ExpectedRevision: 1}},
		{Kind: CmdReplaceCredentialRoles, ReplaceCredentialRoles: &ReplaceCredentialRolesInput{KeyID: "33333333333333333333333333333333", ExpectedRevision: 1, Roles: []RoleID{"prebootstrap"}}},
		{Kind: CmdUpsertRole, UpsertRole: &UpsertRoleInput{Role: role}},
	}
	for i := range commands {
		i := i
		t.Run(string(commands[i].Kind), func(t *testing.T) {
			cmd := commands[i]
			cmd.ClusterUID = v.meta.ClusterUID
			cmd.MetaGroupUID = v.meta.MetaGroupUID
			cmd.Admin = replayTestAdmin(fmt.Sprintf("before-bootstrap-%d", i))
			ctx := ApplyContext{ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Position: queue.Position{Index: v.meta.AppliedPosition.Index + 1}}
			b, r, err := Reduce(v, cmd, ctx)
			assertSecurityBusinessReject(t, b, r, err)
			if r.Code != CodeInvalidState {
				t.Fatalf("未 bootstrap 的 %s 应返回 InvalidState，得到 %s", cmd.Kind, r.Code)
			}
		})
	}
}

func signRegistration(priv ed25519.PrivateKey, v *securityReplayView, in *RegisterServiceInput) {
	copy(in.PublicKey[:], priv.Public().(ed25519.PublicKey))
	position := v.meta.AppliedPosition
	in.Claim = metaTestServiceClaim(v.meta.ClusterUID, v.meta.MetaGroupUID, in.Instance, in.PublicKey, "test-service-claim", position.Index)
	metaTestInstallServiceClaim(v.metaTestView, in.Claim)
	in.ProofSignature = ed25519.Sign(priv, ServiceRegistrationSigningBytes(v.meta.ClusterUID, *in))
}

func TestServiceRegisterNodeAndCapacityRejectionsAreAudited(t *testing.T) {
	t.Run("unknown node", func(t *testing.T) {
		v := newSecurityReplayView(t)
		priv := ed25519.NewKeyFromSeed(make([]byte, ed25519.SeedSize))
		in := RegisterServiceInput{Instance: ServiceInstanceID{NodeUID: "node-absent", ServiceEpoch: 1, BootID: [16]byte{1}}, ProofNonce: [16]byte{2}}
		signRegistration(priv, v, &in)
		cmd := Command{Kind: CmdRegisterService, ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Admin: replayTestAdmin("unknown-node-register"), RegisterService: &in}
		ctx := ApplyContext{ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Position: queue.Position{Index: v.meta.AppliedPosition.Index + 1}}
		b, r, err := Reduce(v, cmd, ctx)
		assertAuditedBusinessReject(t, b, r, err)
	})
	t.Run("removed node", func(t *testing.T) {
		v := newSecurityReplayView(t)
		metaTestNodes(t, v.metaTestView)
		n := v.nodes["node-a"]
		n.State = NodeRemoved
		v.nodes["node-a"] = n
		priv := ed25519.NewKeyFromSeed(make([]byte, ed25519.SeedSize))
		in := RegisterServiceInput{Instance: ServiceInstanceID{NodeUID: "node-a", ServiceEpoch: 1, BootID: [16]byte{1}}, ProofNonce: [16]byte{2}}
		signRegistration(priv, v, &in)
		cmd := Command{Kind: CmdRegisterService, ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Admin: replayTestAdmin("removed-node-register"), RegisterService: &in}
		ctx := ApplyContext{ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Position: queue.Position{Index: v.meta.AppliedPosition.Index + 1}}
		b, r, err := Reduce(v, cmd, ctx)
		assertAuditedBusinessReject(t, b, r, err)
	})
	t.Run("capacity", func(t *testing.T) {
		v := newSecurityReplayView(t)
		metaTestNodes(t, v.metaTestView)
		for i := 0; i < maxServiceInstances; i++ {
			id := ServiceInstanceID{NodeUID: "node-a", ServiceEpoch: 1, BootID: [16]byte{byte(i >> 8), byte(i), 1}}
			v.instances[id] = ServiceInstanceRecord{ClusterUID: v.meta.ClusterUID, ID: id, PublicKey: [32]byte{1}, RegisteredPosition: queue.Position{Index: 1}}
		}
		priv := ed25519.NewKeyFromSeed(make([]byte, ed25519.SeedSize))
		in := RegisterServiceInput{Instance: ServiceInstanceID{NodeUID: "node-a", ServiceEpoch: 1, BootID: [16]byte{255, 255, 2}}, ProofNonce: [16]byte{2}}
		signRegistration(priv, v, &in)
		cmd := Command{Kind: CmdRegisterService, ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Admin: replayTestAdmin("full-service-capacity"), RegisterService: &in}
		ctx := ApplyContext{ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Position: queue.Position{Index: v.meta.AppliedPosition.Index + 1}}
		b, r, err := Reduce(v, cmd, ctx)
		assertAuditedBusinessReject(t, b, r, err)
	})
}

func TestInvalidServiceSignatureIsAuditedBusinessReject(t *testing.T) {
	v := newSecurityReplayView(t)
	metaTestNodes(t, v.metaTestView)
	pub, _, _ := ed25519.GenerateKey(nil)
	var key [32]byte
	copy(key[:], pub)
	in := RegisterServiceInput{Instance: ServiceInstanceID{NodeUID: "node-a", ServiceEpoch: 1, BootID: [16]byte{1}}, PublicKey: key, ProofNonce: [16]byte{2}, ProofSignature: make([]byte, 64)}
	in.Claim = metaTestServiceClaim(v.meta.ClusterUID, v.meta.MetaGroupUID, in.Instance, key, "invalid-signature-claim", v.meta.AppliedPosition.Index)
	cmd := Command{Kind: CmdRegisterService, ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Admin: replayTestAdmin("invalid-register-signature"), RegisterService: &in}
	ctx := ApplyContext{ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Position: queue.Position{Index: v.meta.AppliedPosition.Index + 1}}
	b, r, err := Reduce(v, cmd, ctx)
	assertAuditedBusinessReject(t, b, r, err)
}

func TestStopReceiptIsPermanentDespiteUnrelatedMetaAdvance(t *testing.T) {
	v := newSecurityReplayView(t)
	cluster := v.meta.ClusterUID
	priv := ed25519.NewKeyFromSeed(make([]byte, ed25519.SeedSize))
	var pub [32]byte
	copy(pub[:], priv.Public().(ed25519.PublicKey))
	id := ServiceInstanceID{NodeUID: "node-a", ServiceEpoch: 1, BootID: [16]byte{1}}
	v.instances[id] = ServiceInstanceRecord{ClusterUID: cluster, ID: id, PublicKey: pub, RegisteredPosition: queue.Position{Index: 2}}
	target := EnforcementRecord{ActionID: "target", Revision: 1, SecurityEpoch: 1, SecurityDigest: [32]byte{3}, CommitPosition: queue.Position{Index: 8}, Targets: []EnforcementTarget{{RequiredUse: 1, GrantSetDigest: [32]byte{1}, Instance: id}}}
	v.enforcements[target.ActionID] = target
	v.meta.AppliedPosition = queue.Position{Index: 10}
	claim := metaTestServiceClaim(cluster, v.meta.MetaGroupUID, id, pub, "claim-a", 1)
	root, err := NewServiceDataLedger(claim)
	if err != nil {
		t.Fatal(err)
	}
	v.ledgers[id] = root
	receipt := ServiceStopReceipt{Claim: claim, ClusterUID: cluster, Instance: id, PublicKey: pub, ReadIndex: 5, Nonce: [16]byte{9}}
	receipt.Signature = ed25519.Sign(priv, ServiceStopSigningBytes(receipt))
	cmd := Command{Kind: CmdRecordServiceStop, ClusterUID: cluster, MetaGroupUID: v.meta.MetaGroupUID, Admin: replayTestAdmin("late-stop"), RecordServiceStop: &RecordServiceStopInput{Receipt: receipt}}
	ctx := ApplyContext{ClusterUID: cluster, MetaGroupUID: v.meta.MetaGroupUID, Position: queue.Position{Index: 11}}
	b, r, err := Reduce(v, cmd, ctx)
	if err != nil {
		t.Fatalf("永久停服证据不应因无关提交或目标后续提交失效: %v", err)
	}
	if r.Code != CodeApplied || len(b.EnforcementWrites) != 1 || b.EnforcementWrites[0].Status() != WorkflowEnforced {
		t.Fatalf("停服证据应完成本 boot 的全部覆盖: result=%+v updates=%+v", r, b.EnforcementWrites)
	}
}

func TestOneStopReceiptAdvancesEveryPendingWorkflowAndBumpsEachRevision(t *testing.T) {
	v := newSecurityReplayView(t)
	cluster := v.meta.ClusterUID
	priv := ed25519.NewKeyFromSeed(make([]byte, ed25519.SeedSize))
	var pub [32]byte
	copy(pub[:], priv.Public().(ed25519.PublicKey))
	id := ServiceInstanceID{NodeUID: "node-a", ServiceEpoch: 1, BootID: [16]byte{3}}
	v.instances[id] = ServiceInstanceRecord{ClusterUID: cluster, ID: id, PublicKey: pub, RegisteredPosition: queue.Position{Index: 2}}
	for _, item := range []struct {
		action   ActionID
		revision uint64
		commit   uint64
	}{{"workflow-a", 4, 8}, {"workflow-b", 19, 9}} {
		v.enforcements[item.action] = EnforcementRecord{ActionID: item.action, Revision: item.revision, SecurityEpoch: 1, SecurityDigest: [32]byte{1}, CommitPosition: queue.Position{Index: item.commit}, Targets: []EnforcementTarget{{RequiredUse: 1, GrantSetDigest: [32]byte{1}, Instance: id}}}
	}
	claim := metaTestServiceClaim(cluster, v.meta.MetaGroupUID, id, pub, "claim-a", 1)
	stop := ServiceStopReceipt{Claim: claim, ClusterUID: cluster, Instance: id, PublicKey: pub, ReadIndex: 5, Nonce: [16]byte{7}}
	stop.Signature = ed25519.Sign(priv, ServiceStopSigningBytes(stop))
	updates, err := advanceEnforcements(v, id, nil, &stop)
	if err != nil {
		t.Fatalf("永久 stop seal 应完成所有匹配 pending workflow: %v", err)
	}
	if len(updates) != 2 {
		t.Fatalf("同一 seal 应推进两个 workflow，得到 %d", len(updates))
	}
	for _, updated := range updates {
		old := v.enforcements[updated.ActionID]
		if updated.Revision != old.Revision+1 || updated.Status() != WorkflowEnforced {
			t.Fatalf("workflow 必须恰好递增 revision 并完成: old=%+v updated=%+v", old, updated)
		}
	}
}

func TestSecurityChangeWithoutActiveTargetsIgnoresPendingLimit(t *testing.T) {
	v := newSecurityReplayView(t)
	root, _ := seedReplayRoot(t, v)
	cluster := v.meta.ClusterUID
	secondAdminRole := replayTestRole("second-admin", cluster, true)
	replayTestReduce(t, v, Command{Kind: CmdUpsertRole, ClusterUID: cluster, MetaGroupUID: v.meta.MetaGroupUID, Admin: replayTestAdmin("add-second-admin-role"), UpsertRole: &UpsertRoleInput{Role: secondAdminRole}})
	secondAdmin := replayTestCredential("abcdefabcdefabcdefabcdefabcdefab", "second-admin", v.security.Epoch+1)
	replayTestReduce(t, v, Command{Kind: CmdCreateCredential, ClusterUID: cluster, MetaGroupUID: v.meta.MetaGroupUID, Admin: replayTestAdmin("add-second-admin"), CreateCredential: &CreateCredentialInput{Credential: secondAdmin}})
	for i := 0; i < maxPendingEnforcements; i++ {
		id := ServiceInstanceID{NodeUID: "old-node", ServiceEpoch: 1, BootID: [16]byte{byte(i + 1)}}
		aid := ActionID(fmt.Sprintf("pending-%02d", i))
		v.enforcements[aid] = EnforcementRecord{ActionID: aid, Revision: 1, SecurityEpoch: v.security.Epoch, SecurityDigest: v.security.Digest, CommitPosition: queue.Position{Index: 2}, Targets: []EnforcementTarget{{RequiredUse: 1, GrantSetDigest: [32]byte{1}, Instance: id}}}
	}
	cmd := Command{Kind: CmdRevokeCredential, ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Admin: replayTestAdmin("revoke-with-no-active-targets"), RevokeCredential: &RevokeCredentialInput{KeyID: root.ID, ExpectedRevision: 1}}
	ctx := ApplyContext{ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Position: queue.Position{Index: v.meta.AppliedPosition.Index + 1}}
	b, r, err := Reduce(v, cmd, ctx)
	if err != nil || r.Code != CodeApplied {
		t.Fatalf("无活动实例的安全变更应直接完成: result=%+v err=%v", r, err)
	}
	if len(b.EnforcementWrites) != 1 || b.EnforcementWrites[0].Status() != WorkflowEnforced {
		t.Fatalf("零目标 enforcement 应立即 ENFORCED: %+v", b.EnforcementWrites)
	}
}

// securityReplayView 是独立的测试视图：先验证完整候选，再单次发布所有安全状态。
type securityReplayView struct {
	*metaTestView
	security     SecurityState
	securitySet  bool
	credentials  map[KeyID]CredentialRecord
	roles        map[RoleID]RoleRecord
	epochs       map[uint64]EpochRecord
	instances    map[ServiceInstanceID]ServiceInstanceRecord
	enforcements map[ActionID]EnforcementRecord
	rollouts     map[ActionID]PolicyRolloutRecord
}

func newSecurityReplayView(t *testing.T) *securityReplayView {
	t.Helper()
	base := metaTestGenesisView(t)
	return &securityReplayView{metaTestView: base, credentials: map[KeyID]CredentialRecord{}, roles: map[RoleID]RoleRecord{}, epochs: map[uint64]EpochRecord{}, instances: map[ServiceInstanceID]ServiceInstanceRecord{}, enforcements: map[ActionID]EnforcementRecord{}, rollouts: map[ActionID]PolicyRolloutRecord{}}
}
func (v *securityReplayView) Security() (SecurityState, bool) { return v.security, v.securitySet }
func (v *securityReplayView) Credential(id KeyID) (CredentialRecord, bool) {
	x, ok := v.credentials[id]
	return x.Clone(), ok
}
func (v *securityReplayView) Credentials() ([]CredentialRecord, error) {
	out := make([]CredentialRecord, 0, len(v.credentials))
	for _, x := range v.credentials {
		out = append(out, x.Clone())
	}
	return out, nil
}
func (v *securityReplayView) Role(id RoleID) (RoleRecord, bool) {
	x, ok := v.roles[id]
	return x.Clone(), ok
}
func (v *securityReplayView) Roles() ([]RoleRecord, error) {
	out := make([]RoleRecord, 0, len(v.roles))
	for _, x := range v.roles {
		out = append(out, x.Clone())
	}
	return out, nil
}
func (v *securityReplayView) Epoch(id uint64) (EpochRecord, bool) {
	x, ok := v.epochs[id]
	return x, ok
}
func (v *securityReplayView) ServiceInstance(id ServiceInstanceID) (ServiceInstanceRecord, bool) {
	x, ok := v.instances[id]
	return x.Clone(), ok
}
func (v *securityReplayView) ServiceInstances() ([]ServiceInstanceRecord, error) {
	out := make([]ServiceInstanceRecord, 0, len(v.instances))
	for _, x := range v.instances {
		out = append(out, x.Clone())
	}
	return out, nil
}
func (v *securityReplayView) Enforcement(id ActionID) (EnforcementRecord, bool) {
	x, ok := v.enforcements[id]
	return x.Clone(), ok
}
func (v *securityReplayView) PolicyRollout(id ActionID) (PolicyRolloutRecord, bool) {
	x, ok := v.rollouts[id]
	return x.Clone(), ok
}
func (v *securityReplayView) PendingEnforcements() ([]EnforcementRecord, error) {
	out := make([]EnforcementRecord, 0)
	for _, r := range v.enforcements {
		if r.Status() == WorkflowPending {
			out = append(out, r.Clone())
		}
	}
	return out, nil
}
func (v *securityReplayView) PendingPolicyRollouts() ([]PolicyRolloutRecord, error) {
	out := make([]PolicyRolloutRecord, 0)
	for _, r := range v.rollouts {
		if r.Status() == WorkflowPending {
			out = append(out, r.Clone())
		}
	}
	return out, nil
}
func (v *securityReplayView) applySecurity(batch MutationBatch) error {
	batch = batch.Clone()
	if err := batch.Validate(); err != nil {
		return err
	}
	if batch.MetaWrite == nil || batch.MetaWrite.AppliedPosition.Compare(v.meta.AppliedPosition) <= 0 {
		return errors.New("测试安全视图拒绝非递增位置")
	}
	n := &securityReplayView{metaTestView: v.metaTestView.clone(), security: v.security, securitySet: v.securitySet, credentials: map[KeyID]CredentialRecord{}, roles: map[RoleID]RoleRecord{}, epochs: map[uint64]EpochRecord{}, instances: map[ServiceInstanceID]ServiceInstanceRecord{}, enforcements: map[ActionID]EnforcementRecord{}, rollouts: map[ActionID]PolicyRolloutRecord{}}
	for k, x := range v.credentials {
		n.credentials[k] = x.Clone()
	}
	for k, x := range v.roles {
		n.roles[k] = x.Clone()
	}
	for k, x := range v.epochs {
		n.epochs[k] = x
	}
	for k, x := range v.instances {
		n.instances[k] = x.Clone()
	}
	for k, x := range v.enforcements {
		n.enforcements[k] = x.Clone()
	}
	for k, x := range v.rollouts {
		n.rollouts[k] = x.Clone()
	}
	for _, r := range batch.AuditWrites {
		if old, ok := n.audits[r.Sequence]; ok && !reflect.DeepEqual(old, r) {
			return errors.New("测试安全视图拒绝覆盖审计")
		}
	}
	if batch.SecurityWrite != nil {
		n.security = *batch.SecurityWrite
		n.securitySet = true
	}
	for _, x := range batch.CredentialWrites {
		n.credentials[x.ID] = x.Clone()
	}
	for _, x := range batch.RoleWrites {
		n.roles[x.ID] = x.Clone()
	}
	for _, x := range batch.EpochWrites {
		n.epochs[x.Epoch] = x
	}
	for _, x := range batch.ServiceWrites {
		n.instances[x.ID] = x.Clone()
	}
	for _, x := range batch.EnforcementWrites {
		n.enforcements[x.ActionID] = x.Clone()
	}
	for _, x := range batch.PolicyRolloutWrites {
		n.rollouts[x.ActionID] = x.Clone()
	}
	for _, a := range batch.AuditWrites {
		n.audits[a.Sequence] = a.Clone()
	}
	for _, a := range batch.ActionWrites {
		n.actions[a.ActionID] = a
	}
	for _, x := range batch.ServiceSessionWrites {
		n.sessions[x.NodeUID] = x
	}
	if batch.ServiceLifecycle != nil {
		for _, l := range batch.ServiceLifecycle.Ledgers {
			n.ledgers[l.Claim.Instance] = l.Clone()
		}
		if g := batch.ServiceLifecycle.Grant; g != nil {
			n.grants[g.ActionID] = g.Clone()
		}
		if r := batch.ServiceLifecycle.Retirement; r != nil {
			n.retirements[r.Subject.Instance] = r.Clone()
		}
	}
	n.meta = *batch.MetaWrite
	if len(batch.AuditWrites) > 0 {
		if n.meta.AuditSequence != v.meta.AuditSequence+uint64(len(batch.AuditWrites)) {
			return errors.New("测试视图 audit sequence 未连续")
		}
		for _, a := range batch.AuditWrites {
			stored, ok := n.audits[a.Sequence]
			if !ok || !reflect.DeepEqual(stored, a) {
				return errors.New("测试视图新 typed audit 未完整写入")
			}
			if a.Sequence <= v.meta.AuditSequence {
				return errors.New("测试视图覆盖旧审计")
			}
			if a.Result.ActionID != a.Context.ActionID || a.Result.AuditSequence != a.Sequence || a.Result.AppliedPosition != a.Position || a.Position != n.meta.AppliedPosition {
				return errors.New("测试视图 typed audit 链损坏")
			}
			if a.ActionConflict == nil {
				receipt, ok := n.actions[a.Context.ActionID]
				if !ok || receipt.AuditSequence != a.Sequence || receipt.Fingerprint != a.Fingerprint || receipt.FirstResult != a.Result {
					return errors.New("测试视图 ActionReceipt 与新审计不匹配")
				}
			} else if _, ok := n.actions[a.Context.ActionID]; ok {
				return errors.New("测试视图 action conflict 不得覆盖原始 receipt")
			}
		}
	}
	if err := n.validateSecurityState(); err != nil {
		return err
	}
	*v = *n
	return nil
}

func (v *securityReplayView) validateSecurityState() error {
	if len(v.credentials) > maxSecurityCredentials || len(v.roles) > maxSecurityRoles || len(v.instances) > maxServiceInstances || len(v.enforcements) > 4096 || len(v.rollouts) > 4096 {
		return errors.New("测试视图安全状态超出预算")
	}
	for id, r := range v.credentials {
		if id != r.ID || r.Validate() != nil {
			return errors.New("测试视图 credential 损坏")
		}
		for _, rid := range r.Roles {
			if _, ok := v.roles[rid]; !ok {
				return errors.New("测试视图 credential 引用缺失 role")
			}
		}
	}
	for id, r := range v.roles {
		if id != r.ID || r.Validate() != nil {
			return errors.New("测试视图 role 损坏")
		}
		for _, g := range r.Grants {
			if g.Resource.ClusterUID != v.meta.ClusterUID {
				return errors.New("测试视图 role 跨集群授权")
			}
		}
	}
	for id, r := range v.instances {
		if id != r.ID || r.Validate() != nil || r.ClusterUID != v.meta.ClusterUID {
			return errors.New("测试视图 service instance 损坏")
		}
	}
	for id, r := range v.enforcements {
		if id != r.ActionID || r.Validate() != nil {
			return errors.New("测试视图 enforcement 损坏")
		}
		for _, target := range r.Targets {
			if service, ok := v.instances[target.Instance]; !ok {
				return errors.New("测试视图 enforcement target 未登记")
			} else {
				for _, receipt := range target.InstalledByUse {
					if receipt.PublicKey != service.PublicKey {
						return errors.New("测试视图用途安装key与登记不匹配")
					}
				}
				if target.Stopped != nil && target.Stopped.PublicKey != service.PublicKey {
					return errors.New("测试视图 enforcement receipt key 与登记不匹配")
				}
			}
		}
	}
	for id, r := range v.rollouts {
		if id != r.ActionID || r.Validate() != nil {
			return errors.New("测试视图 policy rollout 损坏")
		}
	}
	if v.securitySet {
		if v.security.Epoch == 0 {
			return errors.New("测试视图 security epoch 无效")
		}
		if digest, err := SecurityContentDigest(v.CredentialsMust(), v.RolesMust()); err != nil || digest != v.security.Digest {
			return errors.New("测试视图 security digest 不匹配")
		}
		if activeAdminCount(v.credentials, v.roles, nil, v.meta.ClusterUID) < 1 {
			return errors.New("测试视图已无本集群活动管理员")
		}
		if uint64(len(v.epochs)) != v.security.Epoch {
			return errors.New("测试视图 epoch history 数量不连续")
		}
		for epoch, e := range v.epochs {
			if epoch == 0 || epoch > v.security.Epoch || e.Epoch != epoch || e.Validate() != nil {
				return errors.New("测试视图 epoch history 不连续")
			}
		}
		e, ok := v.epochs[v.security.Epoch]
		if !ok || e.Digest != v.security.Digest {
			return errors.New("测试视图 security epoch ledger 缺失")
		}
	}
	if lenPendingEnforcements(v.enforcements) > maxPendingEnforcements || lenPendingRollouts(v.rollouts) > maxPendingEnforcements {
		return errors.New("测试视图 pending workflow 超出预算")
	}
	return nil
}

func (v *securityReplayView) CredentialsMust() []CredentialRecord {
	out := make([]CredentialRecord, 0, len(v.credentials))
	for _, x := range v.credentials {
		out = append(out, x)
	}
	return out
}
func (v *securityReplayView) RolesMust() []RoleRecord {
	out := make([]RoleRecord, 0, len(v.roles))
	for _, x := range v.roles {
		out = append(out, x)
	}
	return out
}
func lenPendingEnforcements(m map[ActionID]EnforcementRecord) int {
	n := 0
	for _, r := range m {
		if r.Status() == WorkflowPending {
			n++
		}
	}
	return n
}
func lenPendingRollouts(m map[ActionID]PolicyRolloutRecord) int {
	n := 0
	for _, r := range m {
		if r.Status() == WorkflowPending {
			n++
		}
	}
	return n
}

func replayTestAdmin(action string) *AdminContext {
	return &AdminContext{ActionID: ActionID(action), Principal: "root", Reason: "security replay test"}
}
func replayTestRole(id RoleID, cluster ClusterUID, admin bool) RoleRecord {
	r := RoleRecord{ID: id, Revision: 1}
	if admin {
		r.Grants = []Grant{{Permission: PermissionCredentialManage, Resource: Resource{Kind: ResourceCluster, ClusterUID: cluster}}}
	}
	return r
}
func replayTestCredential(id KeyID, role RoleID, epoch uint64) CredentialRecord {
	return CredentialRecord{ID: id, SecretHash: [32]byte{byte(epoch + 1)}, Principal: string(id), Roles: []RoleID{role}, Status: CredentialActive, Revision: 1, SecurityEpoch: epoch}
}
func replayTestReduce(t *testing.T, v *securityReplayView, cmd Command) Result {
	t.Helper()
	ctx := ApplyContext{ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Position: queue.Position{Index: v.meta.AppliedPosition.Index + 1}}
	b, r, err := Reduce(v, cmd, ctx)
	if err != nil {
		t.Fatalf("Reduce %s: %v", cmd.Kind, err)
	}
	if err := v.applySecurity(b); err != nil {
		t.Fatalf("独立视图应用 %s: %v", cmd.Kind, err)
	}
	return r
}

func TestSecurityRevocationKeepsOldSessionTarget(t *testing.T) {
	v := newSecurityReplayView(t)
	cluster := v.meta.ClusterUID
	oldA := ServiceInstanceID{NodeUID: "node-a", ServiceEpoch: 1, BootID: [16]byte{1}}
	oldB := ServiceInstanceID{NodeUID: "node-a", ServiceEpoch: 1, BootID: [16]byte{2}}
	for _, id := range []ServiceInstanceID{oldA, oldB} {
		v.instances[id] = ServiceInstanceRecord{ClusterUID: cluster, ID: id, PublicKey: [32]byte{byte(id.BootID[0])}, RegisteredPosition: queue.Position{Index: 2}}

		claim := metaTestServiceClaim(cluster, v.meta.MetaGroupUID, id, v.instances[id].PublicKey, ActionID("old-claim-"+string(rune('0'+id.BootID[0]))), 1)
		ledger, err := NewServiceDataLedger(claim)
		if err != nil {
			t.Fatal(err)
		}
		v.ledgers[id] = ledger
	}
	v.meta.AppliedPosition = queue.Position{Index: 2}
	rootRole := replayTestRole("root", cluster, true)
	root := replayTestCredential("0123456789abcdef0123456789abcdef", "root", 1)
	replayTestReduce(t, v, Command{Kind: CmdBootstrapSecurity, ClusterUID: cluster, MetaGroupUID: v.meta.MetaGroupUID, Admin: replayTestAdmin("bootstrap"), BootstrapSecurity: &BootstrapSecurityInput{Credential: root, Role: rootRole}})
	role := replayTestRole("reader", cluster, false)
	replayTestReduce(t, v, Command{Kind: CmdUpsertRole, ClusterUID: cluster, MetaGroupUID: v.meta.MetaGroupUID, Admin: replayTestAdmin("reader-role"), UpsertRole: &UpsertRoleInput{Role: role}})
	low := replayTestCredential("abcdef0123456789abcdef0123456789", "reader", 3)
	replayTestReduce(t, v, Command{Kind: CmdCreateCredential, ClusterUID: cluster, MetaGroupUID: v.meta.MetaGroupUID, Admin: replayTestAdmin("create-low"), CreateCredential: &CreateCredentialInput{Credential: low}})
	res := replayTestReduce(t, v, Command{Kind: CmdRevokeCredential, ClusterUID: cluster, MetaGroupUID: v.meta.MetaGroupUID, Admin: replayTestAdmin("revoke-low"), RevokeCredential: &RevokeCredentialInput{KeyID: low.ID, ExpectedRevision: 1}})
	workflow, ok := v.Enforcement(res.ActionID)
	if !ok || len(workflow.Targets) != 2 || workflow.Targets[0].Instance != oldA || workflow.Targets[1].Instance != oldB {
		t.Fatalf("撤权必须覆盖两个旧 boot，workflow=%+v", workflow)
	}
	newID := ServiceInstanceID{NodeUID: "node-a", ServiceEpoch: 1, BootID: [16]byte{3}}
	v.instances[newID] = ServiceInstanceRecord{ClusterUID: cluster, ID: newID, PublicKey: [32]byte{3}, RegisteredPosition: queue.Position{Index: v.meta.AppliedPosition.Index + 1}}
	still, ok := v.Enforcement(res.ActionID)
	if !ok || len(still.Targets) != 2 || still.Targets[0].Instance != oldA || still.Targets[1].Instance != oldB {
		t.Fatalf("新 boot 登记不能替换既有 enforcement 目标，workflow=%+v", still)
	}
}

func TestSecurityReplayDoesNotAdvanceEpoch(t *testing.T) {
	v := newSecurityReplayView(t)
	cluster := v.meta.ClusterUID
	role := replayTestRole("root", cluster, true)
	credential := replayTestCredential("0123456789abcdef0123456789abcdef", "root", 1)
	cmd := Command{Kind: CmdBootstrapSecurity, ClusterUID: cluster, MetaGroupUID: v.meta.MetaGroupUID, Admin: replayTestAdmin("bootstrap-once"), BootstrapSecurity: &BootstrapSecurityInput{Credential: credential, Role: role}}
	replayTestReduce(t, v, cmd)
	epoch := v.security.Epoch
	digest := v.security.Digest
	ctx := ApplyContext{ClusterUID: cluster, MetaGroupUID: v.meta.MetaGroupUID, Position: queue.Position{Index: v.meta.AppliedPosition.Index + 1}}
	batch, result, err := Reduce(v, cmd, ctx)
	if err != nil {
		t.Fatalf("同 action 重放失败: %v", err)
	}
	if result.Code != CodeAlreadyApplied || batch.SecurityWrite != nil || len(batch.EpochWrites) != 0 || len(batch.EnforcementWrites) != 0 {
		t.Fatalf("重放必须只推进应用位置并返回首次结果: result=%+v batch=%+v", result, batch)
	}
	if v.security.Epoch != epoch || v.security.Digest != digest {
		t.Fatalf("重放改变安全 epoch/digest: before=%d after=%d", epoch, v.security.Epoch)
	}
}
