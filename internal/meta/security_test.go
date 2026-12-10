package meta

import (
	"fmt"
	"github.com/dong123444/RivetMQ/internal/queue"
	"testing"
)

func TestSecurityGrantResourceKindsAndClusterBinding(t *testing.T) {
	good := Grant{Permission: PermissionQueuePublish, Resource: Resource{Kind: ResourceQueue, ClusterUID: "cluster-a", QueueUID: "queue-a"}}
	if err := good.Validate(); err != nil {
		t.Fatal(err)
	}
	bad := good
	bad.Resource.Kind = ResourceCluster
	bad.Resource.QueueUID = ""
	if err := bad.Validate(); err == nil {
		t.Fatal("queue 权限不能绑定 cluster")
	}
	audit := Grant{Permission: PermissionAuditRead, Resource: Resource{Kind: ResourceQueue, ClusterUID: "cluster-a", QueueUID: "queue-a"}}
	if err := audit.Validate(); err != nil {
		t.Fatal(err)
	}
	cred := CredentialRecord{ID: "0123456789abcdef0123456789abcdef", SecretHash: [32]byte{1}, Principal: "a", Roles: []RoleID{"r"}, Status: CredentialActive, Revision: 1, SecurityEpoch: 1}
	role := RoleRecord{ID: "r", Revision: 1}
	if _, err := SecurityContentDigest([]CredentialRecord{cred}, []RoleRecord{role}); err != nil {
		t.Fatal(err)
	}
	grants := make([]Grant, 257)
	for i := range grants {
		grants[i] = Grant{Permission: PermissionAuditRead, Resource: Resource{Kind: ResourceQueue, ClusterUID: "cluster-a", QueueUID: queue.QueueUID(fmt.Sprintf("queue-%03d", i))}}
	}
	if err := (RoleRecord{ID: "many", Revision: 1, Grants: grants}).Validate(); err == nil {
		t.Fatal("角色 grant 上限未执行")
	}
}

func TestSecurityCloneDoesNotAliasSlices(t *testing.T) {
	c := CredentialRecord{Roles: []RoleID{"one"}}
	c2 := c.Clone()
	c2.Roles[0] = "two"
	if c.Roles[0] != "one" {
		t.Fatal("credential clone alias")
	}
	r := RoleRecord{Grants: []Grant{{Permission: PermissionAuditRead}}}
	r2 := r.Clone()
	r2.Grants[0].Permission = PermissionClusterInspect
	if r.Grants[0].Permission != PermissionAuditRead {
		t.Fatal("role clone alias")
	}
}
