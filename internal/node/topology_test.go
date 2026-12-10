package node

import (
	"testing"

	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/queue"
)

func TestBuildPartitionPlanRequiresCompleteActiveAssignments(t *testing.T) {
	definition := meta.QueueDefinition{UID: "jobs", Name: "jobs", Revision: 2, Policy: queue.DefaultTaskPolicy(1), RF: 3, LifecycleEpoch: 1, Mode: queue.ModeActive, Partitions: []queue.PartitionUID{"p-1"}}
	part := meta.PartitionDefinition{UID: "p-1", QueueUID: "jobs", OwnerGroupUID: "owner-1", PlacementEpoch: 4, State: meta.PartitionActive, Replicas: []meta.ReplicaPlacement{{NodeUID: "a", ReplicaID: 1}, {NodeUID: "b", ReplicaID: 2}, {NodeUID: "c", ReplicaID: 3}}}
	fingerprint := [32]byte{1}
	nodes := []meta.NodeRecord{{UID: "a", Revision: 1, Endpoints: meta.EndpointSet{Raft: "127.0.0.1:1"}, Binding: meta.CertificateBinding{SAN: "127.0.0.1", Fingerprint: fingerprint}, State: meta.NodeActive}, {UID: "b", Revision: 1, Endpoints: meta.EndpointSet{Raft: "127.0.0.1:2"}, Binding: meta.CertificateBinding{SAN: "127.0.0.1", Fingerprint: fingerprint}, State: meta.NodeActive}, {UID: "c", Revision: 1, Endpoints: meta.EndpointSet{Raft: "127.0.0.1:3"}, Binding: meta.CertificateBinding{SAN: "127.0.0.1", Fingerprint: fingerprint}, State: meta.NodeActive}}
	plan, err := buildPartitionPlan("cluster", "a", definition, part, nodes)
	if err != nil {
		t.Fatal(err)
	}
	wantScope := logcodec.Scope{ClusterUID: "cluster", QueueUID: "jobs", PartitionUID: "p-1", OwnerGroupUID: "owner-1"}
	if plan.scope != wantScope || len(plan.identity.InitialPeers) != 3 || len(plan.bindings) != 3 || plan.identity.ReplicaID != 1 {
		t.Fatalf("unexpected plan: %+v", plan)
	}
	if plan.bindings[0].NodeUID != "a" || plan.bindings[1].NodeUID != "b" || plan.bindings[2].NodeUID != "c" {
		t.Fatalf("replica mapping changed: %+v", plan.bindings)
	}
	if _, err := buildPartitionPlan("cluster", "a", definition, part, nodes[:2]); err == nil {
		t.Fatal("missing placement node accepted")
	}
	nodes[1].State = meta.NodeDraining
	if _, err := buildPartitionPlan("cluster", "a", definition, part, nodes); err == nil {
		t.Fatal("inactive placement node accepted")
	}
	nodes[1].State = meta.NodeActive
	part.State = meta.PartitionCreating
	if _, err := buildPartitionPlan("cluster", "a", definition, part, nodes); err != nil {
		t.Fatalf("complete CREATING plan must be openable for Genesis: %v", err)
	}
}

func TestPartitionDirectoryUsesOpaqueDeterministicLocator(t *testing.T) {
	a := logcodec.Scope{ClusterUID: "cluster", QueueUID: "queue", PartitionUID: "p/../secret", OwnerGroupUID: "owner"}
	b := a
	b.PartitionUID = "secret"
	first := partitionDirectory("C:\\rivet\\node", a)
	if first != partitionDirectory("C:\\rivet\\node", a) || first == partitionDirectory("C:\\rivet\\node", b) {
		t.Fatalf("locator is not deterministic and scope-unique: %q", first)
	}
	if len(first) != len("C:\\rivet\\node\\data\\p-")+32 {
		t.Fatalf("locator exposed untrusted partition text: %q", first)
	}
}
