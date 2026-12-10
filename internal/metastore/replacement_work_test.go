package metastore

import (
	"testing"

	"github.com/dong123444/RivetMQ/internal/meta"
)

func TestNodeAssignmentsDiscoverOnlyOwnActiveReplacement(t *testing.T) {
	f := newMembershipFixture(t, nil)
	cmd := membershipReplacementCommand("discover-work", "partition-a", "owner-a", [2]uint64{11, 12}, "node-d", 14)
	if result, err := f.store.ApplyCommand(f.index+1, 1, cmd); err != nil || result.Code != meta.CodeApplied {
		t.Fatal(result, err)
	}
	for _, node := range []meta.NodeUID{"node-a", "node-c", "node-d", "node-e"} {
		_, v, err := f.store.Query(Query{Kind: QueryNodeAssignments, NodeUID: node, Limit: 1})
		if err != nil || v.Assignments == nil {
			t.Fatal(node, err)
		}
		work := v.Assignments.Replacements
		if node == "node-e" {
			if len(work) != 0 {
				t.Fatal("范围外节点收到替换任务", work)
			}
			continue
		}
		if len(work) != 1 || work[0].ActionID != cmd.Admin.ActionID || work[0].NodeUID != node || work[0].Joining != (node == "node-d") {
			t.Fatal(node, work)
		}
		copy := v.Clone()
		copy.Assignments.Replacements[0].NodeUID = "changed"
		if work[0].NodeUID != node {
			t.Fatal("替换提示与克隆共享内存")
		}
	}
}
