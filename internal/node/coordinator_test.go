package node

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metaraft"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/raftplane"
)

func TestInternalActionIDIsBoundedAndOperationSpecific(t *testing.T) {
	one := internalActionID("register-node", string(meta.NodeUID("n")), "boot-a")
	if len(one) == 0 || len(one) > 128 || one != internalActionID("register-node", "n", "boot-a") {
		t.Fatalf("unexpected action ID %q", one)
	}
	if one == internalActionID("activate-node", "n", "boot-a") || one == internalActionID("register-node", "n", "boot-b") {
		t.Fatal("different actions collided")
	}
}

func TestHasAuthoritativeWALRequiresNonemptySegment(t *testing.T) {
	root := t.TempDir()
	if exists, err := hasAuthoritativeWAL(root); err != nil || exists {
		t.Fatalf("新分区不能误认为已有WAL: %v %v", exists, err)
	}
	wal := filepath.Join(root, "wal")
	if err := os.MkdirAll(wal, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(wal, "0000000000000000-0000000000000000.wal"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	if exists, err := hasAuthoritativeWAL(root); err != nil || exists {
		t.Fatalf("空段不能视为权威WAL: %v %v", exists, err)
	}
	if err := os.WriteFile(filepath.Join(wal, "0000000000000000-0000000000000000.wal"), []byte("segment"), 0600); err != nil {
		t.Fatal(err)
	}
	if exists, err := hasAuthoritativeWAL(root); err != nil || !exists {
		t.Fatalf("非空WAL段未识别: %v %v", exists, err)
	}
}

func TestValidatePlacementFaultDomains(t *testing.T) {
	placements := []meta.ReplicaPlacement{{NodeUID: "a", ReplicaID: 1}, {NodeUID: "b", ReplicaID: 2}, {NodeUID: "c", ReplicaID: 3}}
	nodes := []meta.NodeRecord{
		{UID: "a", Revision: 1, Endpoints: meta.EndpointSet{Raft: "127.0.0.1:1"}, Binding: meta.CertificateBinding{SAN: "127.0.0.1", Fingerprint: [32]byte{1}}, State: meta.NodeActive},
		{UID: "b", Revision: 1, Endpoints: meta.EndpointSet{Raft: "127.0.0.1:2"}, Binding: meta.CertificateBinding{SAN: "127.0.0.1", Fingerprint: [32]byte{2}}, State: meta.NodeActive},
		{UID: "c", Revision: 1, Endpoints: meta.EndpointSet{Raft: "127.0.0.1:3"}, Binding: meta.CertificateBinding{SAN: "127.0.0.1", Fingerprint: [32]byte{3}}, State: meta.NodeActive},
	}
	peers := []raftplane.Peer{{NodeUID: "a", FaultDomain: "fd-1"}, {NodeUID: "b", FaultDomain: "fd-2"}, {NodeUID: "c", FaultDomain: "fd-3"}}
	if err := validatePlacementFaultDomains(placements[:1], nodes, []raftplane.Peer{{NodeUID: "a"}}, false); err != nil {
		t.Fatal("显式单副本不需要证明跨故障域", err)
	}
	if err := validatePlacementFaultDomains(placements, nodes, []raftplane.Peer{{NodeUID: "a"}, {NodeUID: "b"}, {NodeUID: "c"}}, true); err == nil {
		t.Fatal("RF3未知故障域不能借开发同机标志变成已知属性")
	}
	if err := validatePlacementFaultDomains(placements, nodes, peers, false); err != nil {
		t.Fatal(err)
	}
	peers[2].FaultDomain = "fd-1"
	if err := validatePlacementFaultDomains(placements, nodes, peers, false); err == nil {
		t.Fatal("RF3 duplicate fault domain accepted")
	}
	if err := validatePlacementFaultDomains(placements, nodes, peers, true); err != nil {
		t.Fatalf("explicit development single-host exemption rejected: %v", err)
	}
}

func TestValidateReadProofBindsManagementClaim(t *testing.T) {
	claim := meta.ServiceClaim{ClusterUID: "cluster", MetaGroupUID: "meta", Instance: meta.ServiceInstanceID{NodeUID: "node", ServiceEpoch: 1, BootID: [16]byte{1}}, PublicKey: [32]byte{1}, ActionID: "claim", Position: queue.Position{Index: 1}}
	query := metastore.Query{Kind: metastore.QueryMeta, ManagementClaim: claim}
	proof := metaraft.ReadProof{RequestID: [16]byte{2}, ClusterUID: claim.ClusterUID, MetaGroupUID: claim.MetaGroupUID, ReplicaID: 1, RunID: [16]byte{3}, ReadIndex: 3, ObservedTerm: 1, CommitIndex: 3, AppliedIndex: 3, ManagementClaim: claim}
	identity := metastore.Identity{ClusterUID: claim.ClusterUID, MetaGroupUID: claim.MetaGroupUID}
	if _, err := validateReadProof(proof, proof.RequestID, identity, query); err != nil {
		t.Fatal(err)
	}
	for _, origin := range []meta.ServiceClaim{{}, func() meta.ServiceClaim { c := claim; c.Position.Index++; return c }()} {
		p := proof
		p.ManagementClaim = origin
		if v, e := validateReadProof(p, p.RequestID, identity, query); e == nil || v.Value.Found {
			t.Fatal("运行时接受了缺失或替换的读取来源", e)
		}
	}
}
