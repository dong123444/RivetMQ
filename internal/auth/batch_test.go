package auth

import (
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/queue"
)

func TestBatchCommandPermissionsAndLifecycleModes(t *testing.T) {
	kinds := []struct {
		kind queue.CommandKind
		want Permission
	}{
		{queue.CmdPublishBatch, Permission(meta.PermissionQueuePublish)},
		{queue.CmdACKBatch, Permission(meta.PermissionQueueConsume)},
		{queue.CmdRenewBatch, Permission(meta.PermissionQueueConsume)},
		{queue.CmdNACKBatch, Permission(meta.PermissionQueueConsume)},
	}
	for _, tc := range kinds {
		got, err := PermissionsForQueueCommand(tc.kind)
		if err != nil || len(got) != 1 || got[0] != tc.want {
			t.Errorf("%s 权限映射=%v，错误=%v；期望 %v", tc.kind, got, err, tc.want)
		}
	}

	now := time.Unix(1, 0)
	_, _, proof, _ := gateFixture(t, &now, false)
	identity := snapshotIdentity()
	snapshot := proof.Snapshot.Clone()
	// gateFixture 已含 queue.publish，只补缺少的 queue.consume grant。
	consumeGrant := meta.Grant{Permission: meta.PermissionQueueConsume, Resource: meta.Resource{Kind: meta.ResourceQueue, ClusterUID: identity.ClusterUID, QueueUID: "queue-a"}}
	snapshot.Roles[0].Grants = []meta.Grant{consumeGrant, snapshot.Roles[0].Grants[0]}
	digest, err := meta.SecurityContentDigest(snapshot.Credentials, snapshot.Roles)
	if err != nil {
		t.Fatal(err)
	}
	snapshot.Security.Digest = digest
	if err := snapshot.Validate(identity, []queue.QueueUID{"queue-a"}, 1024); err != nil {
		t.Fatalf("含 publish/consume grant 的测试快照无效：%v", err)
	}
	session := Session{
		keyID:              snapshot.Credentials[0].ID,
		principal:          snapshot.Credentials[0].Principal,
		securityEpoch:      snapshot.Security.Epoch,
		credentialRevision: snapshot.Credentials[0].Revision,
		claim:              identity.Claim, instance: identity.Instance,
	}
	modeCases := []struct {
		mode queue.QueueMode
		want []bool // 与 kinds 对齐；true 表示允许。
	}{
		{queue.ModeActive, []bool{true, true, true, true}},
		{queue.ModePausedPublish, []bool{false, true, true, true}},
		{queue.ModePausedClaim, []bool{true, true, true, true}},
		{queue.ModePausedAll, []bool{false, true, true, true}},
		{queue.ModeDraining, []bool{false, true, true, true}},
		{queue.ModeCreating, []bool{false, false, false, false}},
		{queue.ModeDeleted, []bool{false, false, false, false}},
	}
	for _, modeCase := range modeCases {
		t.Run(string(modeCase.mode), func(t *testing.T) {
			candidate := snapshot.Clone()
			if modeCase.mode == queue.ModeDeleted {
				// Tombstone 是未找到资源的合法终态投影，独立于可用 owner binding。
				candidate.Resources[0] = AuthResource{
					QueueUID: "queue-a", LifecycleEpoch: 2,
					Mode: queue.ModeDeleted, Tombstone: true,
				}
			} else {
				candidate.Resources[0].Mode = modeCase.mode
			}
			if err := candidate.Validate(identity, []queue.QueueUID{"queue-a"}, 1024); err != nil {
				t.Fatalf("%s 模式候选快照无效：%v", modeCase.mode, err)
			}
			for i, kind := range kinds {
				t.Run(string(kind.kind), func(t *testing.T) {
					permissions, err := PermissionsForQueueCommand(kind.kind)
					if err == nil {
						err = CheckAdmission(candidate, session, Admission{
							Scope: ScopeData, QueueUID: "queue-a", OwnerGroupUID: "owner-a",
							PartitionUID: "part-a", LifecycleEpoch: 1, Operation: kind.kind,
							Permissions: permissions,
						}, identity)
					}
					if modeCase.want[i] && err != nil {
						t.Fatalf("%s 应获准：%v", kind.kind, err)
					}
					if !modeCase.want[i] && err == nil {
						t.Fatalf("%s 在 %s 模式下不应获准", kind.kind, modeCase.mode)
					}
				})
			}
		})
	}
}

func TestBatchPermissionsRejectInternalAndUnknownKinds(t *testing.T) {
	for _, kind := range []queue.CommandKind{queue.CmdQueueFence, queue.CmdExpire, "UNKNOWN"} {
		if _, err := PermissionsForQueueCommand(kind); err == nil {
			t.Errorf("内部或未知命令 %q 不应得到权限", kind)
		}
	}
}
