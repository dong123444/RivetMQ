package meta

import (
	"fmt"
	"strings"
	"testing"

	"github.com/dong123444/RivetMQ/internal/queue"
)

func metaValidQueue() QueueDefinition {
	return QueueDefinition{
		UID: "queue-1", Name: "orders", Revision: 1,
		Policy: queue.DefaultTaskPolicy(1), RF: 3, LifecycleEpoch: 1,
		Mode: queue.ModeCreating, Partitions: []queue.PartitionUID{"partition-1", "partition-2"},
	}
}

func metaValidPartition() PartitionDefinition {
	return PartitionDefinition{
		UID: "partition-1", QueueUID: "queue-1", OwnerGroupUID: "owner-1",
		PlacementEpoch: 1, State: PartitionCreating,
		Replicas: []ReplicaPlacement{{NodeUID: "node-1", ReplicaID: 1}, {NodeUID: "node-2", ReplicaID: 2}, {NodeUID: "node-3", ReplicaID: 3}},
	}
}

func metaPartitionIDs(count int) []queue.PartitionUID {
	ids := make([]queue.PartitionUID, count)
	for i := range ids {
		ids[i] = queue.PartitionUID(fmt.Sprintf("partition-%04d", i+1))
	}
	return ids
}

func TestMetaDefinitionValidQueue(t *testing.T) {
	q := metaValidQueue()
	if err := q.Validate(); err != nil {
		t.Fatalf("合法RF3队列被拒绝: %v", err)
	}
	dev := q
	dev.RF = 1
	dev.DevelopmentSingleNode = true
	if err := dev.Validate(); err != nil {
		t.Fatalf("显式开发RF1队列被拒绝: %v", err)
	}
	if err := (QueueDefinition{UID: "q", Name: "界", Revision: 1, Policy: queue.DefaultTaskPolicy(1), RF: 3, LifecycleEpoch: 1, Mode: queue.ModeActive, Partitions: []queue.PartitionUID{"p"}}).Validate(); err != nil {
		t.Fatalf("合法UTF-8队列名称被拒绝: %v", err)
	}
}

func TestMetaDefinitionValidQueuePartitionBoundaries(t *testing.T) {
	q := metaValidQueue()
	q.Partitions = metaPartitionIDs(1)
	if err := q.Validate(); err != nil {
		t.Fatalf("单分区队列被拒绝: %v", err)
	}
	q.Partitions = metaPartitionIDs(1024)
	if err := q.Validate(); err != nil {
		t.Fatalf("1024分区队列被拒绝: %v", err)
	}
}

func TestMetaDefinitionInvalidQueue(t *testing.T) {
	base := metaValidQueue()
	cases := map[string]func(*QueueDefinition){
		"empty-uid":                    func(q *QueueDefinition) { q.UID = "" },
		"empty-name":                   func(q *QueueDefinition) { q.Name = "" },
		"name-over-128-bytes":          func(q *QueueDefinition) { q.Name = strings.Repeat("n", 129) },
		"name-invalid-utf8":            func(q *QueueDefinition) { q.Name = string([]byte{0xff}) },
		"name-control":                 func(q *QueueDefinition) { q.Name = "order\n" },
		"name-leading-space":           func(q *QueueDefinition) { q.Name = " orders" },
		"name-trailing-space":          func(q *QueueDefinition) { q.Name = "orders " },
		"zero-revision":                func(q *QueueDefinition) { q.Revision = 0 },
		"invalid-policy":               func(q *QueueDefinition) { q.Policy = queue.TaskPolicySnapshot{} },
		"zero-rf":                      func(q *QueueDefinition) { q.RF = 0 },
		"rf1-without-development-flag": func(q *QueueDefinition) { q.RF = 1 },
		"rf3-with-development-flag":    func(q *QueueDefinition) { q.DevelopmentSingleNode = true },
		"rf2":                          func(q *QueueDefinition) { q.RF = 2 },
		"rf4":                          func(q *QueueDefinition) { q.RF = 4 },
		"zero-lifecycle":               func(q *QueueDefinition) { q.LifecycleEpoch = 0 },
		"unknown-mode":                 func(q *QueueDefinition) { q.Mode = "UNKNOWN" },
		"no-partitions":                func(q *QueueDefinition) { q.Partitions = nil },
		"too-many-partitions":          func(q *QueueDefinition) { q.Partitions = metaPartitionIDs(1025) },
		"duplicate-partition":          func(q *QueueDefinition) { q.Partitions = []queue.PartitionUID{"p", "p"} },
		"unordered-partitions":         func(q *QueueDefinition) { q.Partitions = []queue.PartitionUID{"p-2", "p-1"} },
		"empty-partition-uid":          func(q *QueueDefinition) { q.Partitions = []queue.PartitionUID{""} },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			q := base
			q.Partitions = append([]queue.PartitionUID(nil), base.Partitions...)
			mutate(&q)
			expectMetaInvalid(t, q.Validate())
		})
	}
}

func TestMetaDefinitionValidPartition(t *testing.T) {
	for _, state := range []PartitionState{PartitionCreating, PartitionActive} {
		p := metaValidPartition()
		p.State = state
		if err := p.Validate(); err != nil {
			t.Fatalf("合法分区状态 %q 被拒绝: %v", state, err)
		}
	}
	p := metaValidPartition()
	p.Replicas = p.Replicas[:1]
	if err := p.Validate(); err != nil {
		t.Fatalf("合法单副本分区被拒绝: %v", err)
	}
}

func TestMetaDefinitionInvalidPartition(t *testing.T) {
	base := metaValidPartition()
	cases := map[string]func(*PartitionDefinition){
		"empty-uid":            func(p *PartitionDefinition) { p.UID = "" },
		"empty-queue-uid":      func(p *PartitionDefinition) { p.QueueUID = "" },
		"empty-owner-group":    func(p *PartitionDefinition) { p.OwnerGroupUID = "" },
		"zero-placement-epoch": func(p *PartitionDefinition) { p.PlacementEpoch = 0 },
		"unknown-state":        func(p *PartitionDefinition) { p.State = "UNKNOWN" },
		"no-replicas":          func(p *PartitionDefinition) { p.Replicas = nil },
		"two-replicas":         func(p *PartitionDefinition) { p.Replicas = p.Replicas[:2] },
		"four-replicas": func(p *PartitionDefinition) {
			p.Replicas = append(p.Replicas, ReplicaPlacement{NodeUID: "node-4", ReplicaID: 4})
		},
		"zero-replica-id":      func(p *PartitionDefinition) { p.Replicas[0].ReplicaID = 0 },
		"duplicate-replica-id": func(p *PartitionDefinition) { p.Replicas[1].ReplicaID = p.Replicas[0].ReplicaID },
		"unordered-replica-id": func(p *PartitionDefinition) { p.Replicas[0], p.Replicas[1] = p.Replicas[1], p.Replicas[0] },
		"empty-node-uid":       func(p *PartitionDefinition) { p.Replicas[0].NodeUID = "" },
		"duplicate-node-uid":   func(p *PartitionDefinition) { p.Replicas[1].NodeUID = p.Replicas[0].NodeUID },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			p := base
			p.Replicas = append([]ReplicaPlacement(nil), base.Replicas...)
			mutate(&p)
			expectMetaInvalid(t, p.Validate())
		})
	}
}

func TestMetaDefinitionValidPartitionForQueue(t *testing.T) {
	q := metaValidQueue()
	p := metaValidPartition()
	if err := p.ValidateFor(q); err != nil {
		t.Fatalf("归属和RF3匹配的分区被拒绝: %v", err)
	}
	q.RF = 1
	q.DevelopmentSingleNode = true
	q.Partitions = []queue.PartitionUID{p.UID}
	p.Replicas = p.Replicas[:1]
	if err := p.ValidateFor(q); err != nil {
		t.Fatalf("归属和RF1匹配的分区被拒绝: %v", err)
	}
}

func TestMetaDefinitionInvalidPartitionForQueue(t *testing.T) {
	q := metaValidQueue()
	base := metaValidPartition()
	cases := map[string]func(*PartitionDefinition, *QueueDefinition){
		"queue-uid-mismatch":     func(p *PartitionDefinition, _ *QueueDefinition) { p.QueueUID = "queue-other" },
		"partition-not-listed":   func(_ *PartitionDefinition, q *QueueDefinition) { q.Partitions = []queue.PartitionUID{"partition-2"} },
		"replica-count-mismatch": func(p *PartitionDefinition, _ *QueueDefinition) { p.Replicas = p.Replicas[:1] },
		"invalid-queue":          func(_ *PartitionDefinition, q *QueueDefinition) { q.RF = 2 },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			p := base
			p.Replicas = append([]ReplicaPlacement(nil), base.Replicas...)
			qq := q
			qq.Partitions = append([]queue.PartitionUID(nil), q.Partitions...)
			mutate(&p, &qq)
			expectMetaInvalid(t, p.ValidateFor(qq))
		})
	}
}

func TestMetaCloneQueueDefinition(t *testing.T) {
	want := metaValidQueue()
	got := want.Clone()
	if len(got.Partitions) != len(want.Partitions) {
		t.Fatalf("Clone 分区数 = %d, want %d", len(got.Partitions), len(want.Partitions))
	}
	got.Partitions[0] = "changed"
	if want.Partitions[0] != "partition-1" {
		t.Fatal("修改Clone切片影响了原队列")
	}
	want.Partitions[0] = "changed-source"
	if got.Partitions[0] != "changed" {
		t.Fatal("修改原队列切片影响了Clone")
	}
}

func TestMetaClonePartitionDefinition(t *testing.T) {
	want := metaValidPartition()
	got := want.Clone()
	if len(got.Replicas) != len(want.Replicas) {
		t.Fatalf("Clone 副本数 = %d, want %d", len(got.Replicas), len(want.Replicas))
	}
	got.Replicas[0].NodeUID = "changed"
	if want.Replicas[0].NodeUID != "node-1" {
		t.Fatal("修改Clone切片影响了原分区")
	}
	want.Replicas[0].ReplicaID = 99
	if got.Replicas[0].ReplicaID != 1 {
		t.Fatal("修改原分区切片影响了Clone")
	}
}
