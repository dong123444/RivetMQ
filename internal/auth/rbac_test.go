package auth

import (
	"reflect"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/queue"
)

func TestSessionFieldsAreOpaque(t *testing.T) {
	var session Session
	if session.Principal() != "" || session.KeyID() != "" {
		t.Fatal("零值 session 不应携带身份")
	}
}

func TestQueueCommandPermissionsAreFixedAndFailClosed(t *testing.T) {
	got, err := PermissionsForQueueCommand(queue.CmdForceRedrive)
	want := []Permission{Permission(meta.PermissionQueueRedrive), Permission(meta.PermissionQueueRedriveForce)}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("ForceRedrive permissions=%v err=%v", got, err)
	}
	for _, kind := range []queue.CommandKind{queue.CmdQueueFence, queue.CmdExpire, "UNKNOWN"} {
		if _, err := PermissionsForQueueCommand(kind); err == nil {
			t.Errorf("内部/未知命令 %q 不应得到外部权限", kind)
		}
	}
}

func TestForceRedriveRequiresBothExactGrants(t *testing.T) {
	now := time.Unix(1, 0)
	_, _, proof, _ := gateFixture(t, &now, false)
	snapshot := proof.Snapshot.Clone()
	identity := snapshotIdentity()
	credential := snapshot.Credentials[0]
	snapshot.Roles[0].Grants = []meta.Grant{{Permission: meta.PermissionQueueRedrive, Resource: meta.Resource{Kind: meta.ResourceQueue, ClusterUID: identity.ClusterUID, QueueUID: "queue-a"}}}
	permissions, err := PermissionsForQueueCommand(queue.CmdForceRedrive)
	if err != nil {
		t.Fatal(err)
	}
	session := Session{keyID: credential.ID, principal: credential.Principal, securityEpoch: snapshot.Security.Epoch, credentialRevision: credential.Revision, claim: identity.Claim, instance: identity.Instance}
	admission := Admission{Scope: ScopeData, QueueUID: "queue-a", OwnerGroupUID: "owner-a", PartitionUID: "part-a", LifecycleEpoch: 1, Operation: queue.CmdForceRedrive, Permissions: permissions}
	if err := CheckAdmission(snapshot, session, admission, identity); err != ErrPermissionDenied {
		t.Fatalf("缺少 force grant 时应拒绝，got %v", err)
	}
	snapshot.Roles[0].Grants = append(snapshot.Roles[0].Grants, meta.Grant{Permission: meta.PermissionQueueRedriveForce, Resource: meta.Resource{Kind: meta.ResourceQueue, ClusterUID: identity.ClusterUID, QueueUID: "queue-a"}})
	if err := CheckAdmission(snapshot, session, admission, identity); err != nil {
		t.Fatalf("拥有两个精确 grant 应通过: %v", err)
	}
}

func TestQueueLifecycleModeGatesActualOperation(t *testing.T) {
	now := time.Unix(1, 0)
	_, _, proof, _ := gateFixture(t, &now, false)
	snapshot := proof.Snapshot.Clone()
	identity := snapshotIdentity()
	for _, permission := range []meta.Permission{meta.PermissionQueuePublish, meta.PermissionQueueConsume, meta.PermissionQueueRedrive, meta.PermissionQueueRedriveForce, meta.PermissionQueueDiscard} {
		snapshot.Roles[0].Grants = append(snapshot.Roles[0].Grants, meta.Grant{Permission: permission, Resource: meta.Resource{Kind: meta.ResourceQueue, ClusterUID: identity.ClusterUID, QueueUID: "queue-a"}})
	}
	session := Session{keyID: snapshot.Credentials[0].ID, principal: snapshot.Credentials[0].Principal, securityEpoch: snapshot.Security.Epoch, credentialRevision: snapshot.Credentials[0].Revision, claim: identity.Claim, instance: identity.Instance}
	cases := []struct {
		mode      queue.QueueMode
		operation queue.CommandKind
		wantDeny  bool
	}{
		{queue.ModePausedPublish, queue.CmdPublish, true},
		{queue.ModePausedPublish, queue.CmdClaim, false},
		{queue.ModePausedPublish, queue.CmdRenew, false},
		{queue.ModePausedPublish, queue.CmdRedrive, false},
		{queue.ModePausedClaim, queue.CmdPublish, false},
		{queue.ModePausedClaim, queue.CmdClaim, true},
		{queue.ModePausedClaim, queue.CmdACK, false},
		{queue.ModePausedClaim, queue.CmdRedrive, false},
		{queue.ModePausedAll, queue.CmdPublish, true},
		{queue.ModePausedAll, queue.CmdClaim, true},
		{queue.ModePausedAll, queue.CmdRenew, false},
		{queue.ModePausedAll, queue.CmdACK, false},
		{queue.ModePausedAll, queue.CmdExpire, true},
		{queue.ModePausedAll, queue.CmdRetryReady, true},
		{queue.ModePausedAll, queue.CmdPermanentNACK, false},
		{queue.ModePausedAll, queue.CmdRedrive, true},
		{queue.ModePausedAll, queue.CmdForceRedrive, true},
		{queue.ModePausedAll, queue.CmdDiscard, false},
		{queue.ModeDraining, queue.CmdPublish, true},
		{queue.ModeDraining, queue.CmdClaim, false},
		{queue.ModeDraining, queue.CmdRenew, false},
		{queue.ModeDraining, queue.CmdRetryableNACK, false},
		{queue.ModeDraining, queue.CmdRedrive, false},
		{queue.ModeDraining, queue.CmdDiscard, false},
		{queue.ModeCreating, queue.CmdDiscard, true},
		{queue.ModeDeleted, queue.CmdDiscard, true},
	}
	for _, tc := range cases {
		t.Run(string(tc.mode)+"/"+string(tc.operation), func(t *testing.T) {
			candidate := snapshot.Clone()
			candidate.Resources[0].Mode = tc.mode
			candidate.Resources[0].Tombstone = tc.mode == queue.ModeDeleted
			permissions, err := PermissionsForQueueCommand(tc.operation)
			if err == nil {
				err = CheckAdmission(candidate, session, Admission{Scope: ScopeData, QueueUID: "queue-a", OwnerGroupUID: "owner-a", PartitionUID: "part-a", LifecycleEpoch: 1, Operation: tc.operation, Permissions: permissions}, identity)
			}
			if tc.wantDeny && err == nil || !tc.wantDeny && err != nil {
				t.Fatalf("mode=%s operation=%s denied=%v err=%v", tc.mode, tc.operation, err != nil, err)
			}
		})
	}
}

func TestAdmissionScopesSeparateMetaObjectsFromDataOwners(t *testing.T) {
	now := time.Unix(1, 0)
	_, _, proof, _ := gateFixture(t, &now, false)
	snapshot := proof.Snapshot.Clone()
	identity := snapshotIdentity()
	identity.Use = meta.AuthorityManagement
	snapshot.Use = meta.AuthorityManagement
	snapshot.Roles[0].Grants = append(snapshot.Roles[0].Grants,
		meta.Grant{Permission: meta.PermissionQueueConfigure, Resource: meta.Resource{Kind: meta.ResourceQueue, ClusterUID: identity.ClusterUID, QueueUID: "queue-a"}},
		meta.Grant{Permission: meta.PermissionQueueInspect, Resource: meta.Resource{Kind: meta.ResourceQueue, ClusterUID: identity.ClusterUID, QueueUID: "queue-a"}},
	)
	session := Session{keyID: snapshot.Credentials[0].ID, principal: snapshot.Credentials[0].Principal, securityEpoch: snapshot.Security.Epoch, credentialRevision: snapshot.Credentials[0].Revision, claim: identity.Claim, instance: identity.Instance}
	if err := CheckAdmission(snapshot, session, Admission{Scope: ScopeMeta, QueueUID: "queue-a", Permission: Permission(meta.PermissionQueueConfigure)}, identity); err != nil {
		t.Fatalf("Meta queue configuration must not invent partition ownership: %v", err)
	}
	deletedDefinition := snapshot.Clone()
	deletedDefinition.Resources[0].Mode = queue.ModeDeleted
	deletedDefinition.Resources[0].Tombstone = true
	if err := CheckAdmission(deletedDefinition, session, Admission{Scope: ScopeMeta, QueueUID: "queue-a", Permission: Permission(meta.PermissionQueueConfigure)}, identity); err != nil {
		t.Fatalf("Meta lifecycle 管理不能被 Data tombstone 门禁误挡: %v", err)
	}
	unavailable := snapshot.Clone()
	unavailable.Resources = nil
	if err := CheckAdmission(unavailable, session, Admission{Scope: ScopeMeta, QueueUID: "queue-a", Permission: Permission(meta.PermissionQueueConfigure)}, identity); err != ErrAuthorityUnavailable {
		t.Fatalf("Meta scope 未被快照覆盖时应报告 authority 不完整，got %v", err)
	}
	explicitlyAbsent := snapshot.Clone()
	explicitlyAbsent.Resources[0] = AuthResource{QueueUID: "queue-a"}
	if err := CheckAdmission(explicitlyAbsent, session, Admission{Scope: ScopeMeta, QueueUID: "queue-a", Permission: Permission(meta.PermissionQueueConfigure)}, identity); err != nil {
		t.Fatalf("Meta scope 对显式 Found=false 定义仍应按权限判断，由 Meta reducer 处理是否存在: %v", err)
	}
	if err := CheckAdmission(snapshot, session, Admission{Scope: ScopeMeta, QueueUID: "queue-a", OwnerGroupUID: "owner-a", PartitionUID: "part-a", LifecycleEpoch: 1, Permission: Permission(meta.PermissionQueueConfigure)}, identity); err == nil {
		t.Fatal("Meta scope must reject caller-supplied Data owner binding")
	}
	identity.Use = meta.AuthorityData
	snapshot.Use = meta.AuthorityData
	read := Admission{Scope: ScopeData, QueueUID: "queue-a", OwnerGroupUID: "owner-a", PartitionUID: "part-a", LifecycleEpoch: 1, Permission: Permission(meta.PermissionQueueInspect)}
	if err := CheckAdmission(snapshot, session, read, identity); err != nil {
		t.Fatalf("Data read requires but accepts exact owner binding: %v", err)
	}
	read.PartitionUID = "caller-partition"
	if err := CheckAdmission(snapshot, session, read, identity); err == nil {
		t.Fatal("Data read must reject mismatched owner binding")
	}
	if err := CheckAdmission(snapshot, session, Admission{QueueUID: "queue-a", Permission: Permission(meta.PermissionQueueConfigure)}, identity); err == nil {
		t.Fatal("unspecified admission scope must fail closed")
	}
	if err := CheckAdmission(snapshot, session, Admission{Scope: ScopeData, QueueUID: "queue-a", OwnerGroupUID: "owner-a", PartitionUID: "part-a", LifecycleEpoch: 1, Operation: queue.CmdPublish, Permission: Permission(meta.PermissionQueueConsume)}, identity); err == nil {
		t.Fatal("Data permission 必须从实际 Operation 推导，拒绝 caller 冲突声明")
	}
	if err := CheckAdmission(snapshot, session, Admission{Scope: ScopeCluster, QueueUID: "queue-a", Permission: Permission(meta.PermissionClusterInspect)}, identity); err == nil {
		t.Fatal("Cluster scope 不得携带 queue UID")
	}
}
