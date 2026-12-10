package node

import (
	"path/filepath"
	"testing"

	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/storage"
)

func TestReplicaIdentityPathPreservesGenesisAndSeparatesBirth(t *testing.T) {
	root := filepath.Join(t.TempDir(), "node-data")
	scope := logcodec.Scope{ClusterUID: "cluster", QueueUID: "queue", PartitionUID: "partition", OwnerGroupUID: "group"}
	genesis := storage.Identity{Scope: scope, ReplicaID: 33}
	joined := storage.Identity{Scope: scope, ReplicaID: 99, Join: &storage.ReplicaJoinOrigin{OperationID: "replace", AttemptID: [16]byte{1}, PlanDigest: [32]byte{2}, NodeUID: "node-c", SourcePlacementEpoch: 1, GenesisIndex: 5}}
	legacyPath := partitionDirectory(root, scope)
	if got := partitionDirectoryForIdentity(root, scope, genesis); got != legacyPath {
		t.Fatalf("Genesis物理路径改变: got %q want %q", got, legacyPath)
	}
	newPath := partitionDirectoryForIdentity(root, scope, joined)
	if newPath == legacyPath || filepath.Dir(newPath) != filepath.Dir(legacyPath) || filepath.Base(newPath) != filepath.Base(legacyPath)+"-r-00000000000000000099" {
		t.Fatalf("新出生副本没有按ReplicaID隔离: legacy=%q new=%q", legacyPath, newPath)
	}
	if other := partitionDirectoryForReplicaID(root, scope, 100); other == newPath || other == legacyPath {
		t.Fatal("其他ReplicaID复用了物理目录")
	}
}

func TestReplicaRetirementEvidenceKeysExactPhysicalReplica(t *testing.T) {
	options := Options{DataDir: filepath.Join(t.TempDir(), "data"), ClusterUID: "cluster", NodeUID: "node-c"}
	scope := logcodec.Scope{ClusterUID: "cluster", QueueUID: "queue", PartitionUID: "partition", OwnerGroupUID: "group"}
	base := filepath.Base(partitionDirectory(options.DataDir, scope))
	legacy := replicaRetirement{Scope: scope, NodeUID: "node-c", ActionID: "retire-old", ReplicaID: 33, PlacementEpoch: 1, PlanDigest: [32]byte{1}, Cutover: queue.Position{Index: 10}}
	newer := legacy
	newer.ActionID, newer.ReplicaID, newer.Directory = "retire-new", 99, base+"-r-00000000000000000099"
	oldKey, err := legacy.key(options)
	if err != nil {
		t.Fatal(err)
	}
	newKey, err := newer.key(options)
	if err != nil {
		t.Fatal(err)
	}
	if oldKey == newKey || oldKey != base || newKey != newer.Directory {
		t.Fatalf("同scope不同物理副本的封口索引冲突: old=%q new=%q", oldKey, newKey)
	}
	if newer.NodeUID != meta.NodeUID(options.NodeUID) {
		t.Fatal("夹具NodeUID不一致")
	}
}

func TestReplicaRetirementDirectoryUsesOriginalGenesisIdentity(t *testing.T) {
	root := filepath.Join(t.TempDir(), "node-data")
	scope := logcodec.Scope{ClusterUID: "cluster", QueueUID: "queue", PartitionUID: "partition", OwnerGroupUID: "group"}
	genesis := meta.DataGenesisOrigin{Scope: scope, AttemptID: meta.AttemptID{1}, PlacementEpoch: 1,
		Position: queue.Position{Index: 3}, Replicas: []meta.ReplicaPlacement{{NodeUID: "node-a", ReplicaID: 31}, {NodeUID: "node-b", ReplicaID: 32}, {NodeUID: "node-c", ReplicaID: 33}}}
	digest, err := meta.GenesisDigest(scope, []uint64{31, 32, 33})
	if err != nil {
		t.Fatal(err)
	}
	genesis.Digest = digest
	base := partitionDirectory(root, scope)
	for _, test := range []struct {
		name string
		node meta.NodeUID
		id   uint64
		want string
	}{
		{name: "原始Genesis物理副本", node: "node-c", id: 33, want: base},
		{name: "不同节点的替换出生", node: "node-d", id: 34, want: partitionDirectoryForReplicaID(root, scope, 34)},
		{name: "Genesis节点的后续出生", node: "node-a", id: 99, want: partitionDirectoryForReplicaID(root, scope, 99)},
	} {
		t.Run(test.name, func(t *testing.T) {
			got, err := replicaRetirementDirectory(root, scope, test.node, test.id, genesis)
			if err != nil || got != test.want {
				t.Fatalf("退役目录没有按原Genesis物理身份推导：got=%q want=%q err=%v", got, test.want, err)
			}
		})
	}
	foreign := genesis.Clone()
	foreign.Scope.PartitionUID = "other-partition"
	if _, err := replicaRetirementDirectory(root, scope, "node-d", 34, foreign); err == nil {
		t.Fatal("接受了不匹配scope的原始Genesis证明")
	}
	if _, err := replicaRetirementDirectory(root, scope, "node-d", 0, genesis); err == nil {
		t.Fatal("接受了零physical ReplicaID")
	}
}

func TestRetiringInventoryUsesExactJoinedReplicaHint(t *testing.T) {
	root := filepath.Join(t.TempDir(), "node-data")
	runtime := &Runtime{options: Options{DataDir: root, ClusterUID: "cluster", NodeUID: "node-d"}}
	work := []metastore.ReplacementWork{{NodeUID: "node-d", QueueUID: "queue", PartitionUID: "partition", OwnerGroupUID: "group", Retiring: true, RetiringJoinedReplicaID: 34}}
	known := make(map[string]struct{})
	runtime.includeRetiringInventory(work, known)
	scope := logcodec.Scope{ClusterUID: "cluster", QueueUID: "queue", PartitionUID: "partition", OwnerGroupUID: "group"}
	joined := filepath.Base(partitionDirectoryForReplicaID(root, scope, 34))
	legacy := filepath.Base(partitionDirectory(root, scope))
	if _, ok := known[joined]; !ok {
		t.Fatalf("未登记确切joined ReplicaID目录 %q：%v", joined, known)
	}
	if _, ok := known[legacy]; ok || runtime.groupForQueuePart("queue", "partition") != nil {
		t.Fatalf(" joined retirement提示意外打开/登记Genesis路径：%v", known)
	}
}

func TestPhysicalReplicaDirectoryNameRequiresCanonicalReplicaID(t *testing.T) {
	for _, name := range []string{"p-0123456789abcdef0123456789abcdef", "p-0123456789abcdef0123456789abcdef-r-00000000000000000001", "p-0123456789abcdef0123456789abcdef-r-18446744073709551615"} {
		if !validPhysicalPartitionDirectoryName(name) {
			t.Fatalf("拒绝合法物理副本目录名 %q", name)
		}
	}
	for _, name := range []string{"p-0123456789ABCDEF0123456789abcdef", "p-0123456789abcdef0123456789abcdef-r-00000000000000000000", "p-0123456789abcdef0123456789abcdef-r-0000000000000000001", "p-0123456789abcdef0123456789abcdef-r-18446744073709551616", "p-0123456789abcdef0123456789abcdef-r-00000000000000000001x"} {
		if validPhysicalPartitionDirectoryName(name) {
			t.Fatalf("接受非法或非规范物理副本目录名 %q", name)
		}
	}
}
