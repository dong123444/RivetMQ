package node

import (
	"context"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/queue"
)

// serviceControlClusterForTest使用真实三Meta voter和独立目录/证书，供纵向控制验证复用。
func serviceControlClusterForTest(t *testing.T) (context.Context, []*Runtime, *Runtime, meta.CredentialRecord, meta.RoleRecord) {
	t.Helper()
	network := newProcessNetwork(t, 3)
	nodes := make([]*Runtime, 3)
	for i := range nodes {
		nodes[i] = openDataRuntimeFixture(t, dataRuntimeOptions(t, network, i, 3))
	}
	ctx, cancel := context.WithTimeout(context.Background(), 70*time.Second)
	t.Cleanup(cancel)
	var leader *Runtime
	for leader == nil && ctx.Err() == nil {
		for _, r := range nodes {
			if r.MetaStatus().Ready && r.MetaStatus().Leader {
				leader = r
				break
			}
		}
		if leader == nil {
			time.Sleep(20 * time.Millisecond)
		}
	}
	if leader == nil {
		t.Fatal("Meta未形成RF3 leader")
	}
	for _, r := range nodes {
		activateServiceControllerForTest(t, ctx, leader, r)
		waitServiceOwnedForTest(t, ctx, r)
	}
	role := meta.RoleRecord{ID: "root", Revision: 1, Grants: []meta.Grant{{Permission: meta.PermissionCredentialManage, Resource: meta.Resource{Kind: meta.ResourceCluster, ClusterUID: leader.options.ClusterUID}}}}
	credential := meta.CredentialRecord{ID: "00000000000000000000000000000001", SecretHash: [32]byte{1}, Principal: "test", Roles: []meta.RoleID{"root"}, Status: meta.CredentialActive, Revision: 1, SecurityEpoch: 1}
	proposal, err := leader.BootstrapSecurity(ctx, meta.BootstrapSecurityInput{Credential: credential, Role: role})
	if err != nil {
		t.Fatal(err)
	}
	if out := waitMetaOutcome(t, ctx, proposal.Done); out.Err != nil || out.Result.Code != meta.CodeApplied {
		t.Fatal(out)
	}
	for _, r := range nodes {
		if err := r.registerService(ctx); err != nil {
			t.Fatal(err)
		}
	}

	return ctx, nodes, leader, credential, role
}

func TestRemotePartitionCreationDoesNotRequireLeaderPlacement(t *testing.T) {
	ctx, nodes, leader, _, _ := serviceControlClusterForTest(t)
	owner := nodes[0]
	if owner == leader {
		owner = nodes[1]
	}
	definition := meta.QueueDefinition{UID: "nonlocal-q", Name: "nonlocal-q", Revision: 1, Policy: queue.DefaultTaskPolicy(1), RF: 1, DevelopmentSingleNode: true, LifecycleEpoch: 1, Mode: queue.ModeCreating, Partitions: []queue.PartitionUID{"nonlocal-p"}}
	part := meta.PartitionDefinition{UID: "nonlocal-p", QueueUID: definition.UID, OwnerGroupUID: "nonlocal-g", PlacementEpoch: 1, State: meta.PartitionCreating, Replicas: []meta.ReplicaPlacement{{NodeUID: owner.options.NodeUID, ReplicaID: 19}}}
	proposal, err := leader.ProposeMeta(ctx, meta.Command{Kind: meta.CmdCreateQueue, ClusterUID: leader.options.ClusterUID, MetaGroupUID: leader.options.MetaGroupUID, Admin: &meta.AdminContext{ActionID: "nonlocal-create", Principal: "test", Reason: "创建协调不能依赖leader本机承载"}, CreateQueue: &meta.CreateQueueInput{Definition: definition, Partitions: []meta.PartitionDefinition{part}}})
	if err != nil {
		t.Fatal(err)
	}
	if out := waitMetaOutcome(t, ctx, proposal.Done); out.Err != nil || out.Result.Code != meta.CodeApplied {
		t.Fatal(out)
	}
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		proof, err := leader.ReadMeta(ctx, metastore.Query{Kind: metastore.QueryQueueTopology, QueueUID: definition.UID})
		if err != nil {
			t.Fatal(err)
		}
		topology := proof.Value.Topology
		if topology != nil && topology.Definition.Mode == queue.ModeActive {
			if len(topology.Receipts) != 1 || topology.Receipts[0].NodeUID != owner.options.NodeUID || topology.Receipts[0].ReplicaID != 19 {
				t.Fatal("缺少实际远端副本readiness")
			}
			if leader.groupForQueuePart(definition.UID, part.UID) != nil {
				t.Fatal("创建协调伪造了本机placement")
			}
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("非leader承载的RF1队列仍停留CREATING")
}
