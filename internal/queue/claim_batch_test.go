package queue

import "testing"

func TestClaimBatchValidateAndClone(t *testing.T) {
	command := ClaimBatchCommand{
		QueueUID: "queue-a", PartitionUID: "partition-a", LifecycleEpoch: 7,
		Items: []ClaimBatchItem{{EntryID: EntryID{PartitionUID: "partition-a", Position: Position{Index: 3}}, Generation: 2,
			Input: ClaimInput{ExpectedReadySequence: Position{Index: 3}, TokenHash: TokenHash{1}, LeaseDuration: DefaultTaskPolicy(1).LeaseDuration}}},
	}
	if err := command.Validate(); err != nil {
		t.Fatalf("有效 ClaimBatch 被拒绝: %v", err)
	}
	clone := command.Clone()
	if len(clone.Items) != 1 || clone.Items[0] != command.Items[0] {
		t.Fatalf("Clone 未保留批次内容: %+v", clone)
	}
	clone.Items[0].Input.TokenHash[0] = 9
	if command.Items[0].Input.TokenHash[0] != 1 {
		t.Fatal("Clone 与原批次共享可变字段")
	}
}

func TestClaimBatchValidateBoundsAndRejectsRepeatedTarget(t *testing.T) {
	command := ClaimBatchCommand{QueueUID: "queue-a", PartitionUID: "partition-a", LifecycleEpoch: 7}
	item := ClaimBatchItem{EntryID: EntryID{PartitionUID: "partition-a", Position: Position{Index: 3}},
		Input: ClaimInput{ExpectedReadySequence: Position{Index: 3}, TokenHash: TokenHash{1}, LeaseDuration: DefaultTaskPolicy(1).LeaseDuration}}
	command.Items = make([]ClaimBatchItem, 33)
	for i := range command.Items {
		command.Items[i] = item
		command.Items[i].EntryID.Position.Index += uint64(i)
	}
	if err := command.Validate(); err == nil {
		t.Fatal("33 项 ClaimBatch 被接受")
	}
	command.Items = []ClaimBatchItem{item, item}
	if err := command.Validate(); err == nil {
		t.Fatal("重复 EntryID 被接受")
	}
}
