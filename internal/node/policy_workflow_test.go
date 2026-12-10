package node

import (
	"testing"

	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/queue"
)

func TestPendingRolloutSelectionPrefersCurrentNewerDefinition(t *testing.T) {
	// 同一 queue/partition 同时存在旧版和当前新版待确认时，worker必须选择
	// topology 当前版本；任取 map 中一项会让新版分区被旧记录永久遮蔽。
	policy := queue.DefaultTaskPolicy(5)
	topology := metastore.QueueTopology{Definition: meta.QueueDefinition{UID: "queue-a", Revision: 5, Policy: policy},
		Partitions: []meta.PartitionDefinition{{UID: "part-a", QueueUID: "queue-a", OwnerGroupUID: "owner-a"}}}
	old := meta.PolicyRolloutRecord{
		ActionID: "policy-old", Revision: 1, QueueUID: "queue-a", DefinitionRevision: 4,
		PolicyDigest: [32]byte{4}, Targets: []meta.PolicyTarget{{PartitionUID: "part-a", OwnerGroupUID: "owner-a"}},
	}
	current := meta.PolicyRolloutRecord{
		ActionID: "policy-current", Revision: 1, QueueUID: "queue-a", DefinitionRevision: 5,
		PolicyDigest: policySnapshotDigest(policy), Targets: []meta.PolicyTarget{{PartitionUID: "part-a", OwnerGroupUID: "owner-a"}},
	}
	records := map[string]meta.PolicyRolloutRecord{"old": old, "current": current}

	for range 128 {
		got, ok := pendingRolloutFor(records, topology, queue.PartitionUID("part-a"), queue.OwnerGroupUID("owner-a"))
		if !ok {
			t.Fatal("当前分区存在 pending rollout，应选出记录")
		}
		if got.DefinitionRevision != current.DefinitionRevision || got.PolicyDigest != current.PolicyDigest {
			t.Fatalf("选择了过期 rollout revision=%d digest=%x，当前 revision=%d digest=%x", got.DefinitionRevision, got.PolicyDigest, current.DefinitionRevision, current.PolicyDigest)
		}
	}
}
