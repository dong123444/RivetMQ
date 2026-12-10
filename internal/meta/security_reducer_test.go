package meta

import (
	"github.com/dong123444/RivetMQ/internal/queue"
	"testing"
)

func TestSecurityViewRejectsCrossClusterGrant(t *testing.T) {
	v := newSecurityReplayView(t)
	cluster := v.meta.ClusterUID
	role := RoleRecord{ID: "root", Revision: 1, Grants: []Grant{{Permission: PermissionCredentialManage, Resource: Resource{Kind: ResourceCluster, ClusterUID: "other-cluster"}}}}
	cred := replayTestCredential("0123456789abcdef0123456789abcdef", "root", 1)
	cmd := Command{Kind: CmdBootstrapSecurity, ClusterUID: cluster, MetaGroupUID: v.meta.MetaGroupUID, Admin: replayTestAdmin("cross-cluster"), BootstrapSecurity: &BootstrapSecurityInput{Credential: cred, Role: role}}
	ctx := ApplyContext{ClusterUID: cluster, MetaGroupUID: v.meta.MetaGroupUID, Position: queue.Position{Index: v.meta.AppliedPosition.Index + 1}}
	b, r, err := Reduce(v, cmd, ctx)
	assertAuditedBusinessReject(t, b, r, err)
	if r.Code != CodeInvalidState {
		t.Fatalf("只授权其他集群的 root 必须以 InvalidState 审计拒绝，得到 %s", r.Code)
	}
}
