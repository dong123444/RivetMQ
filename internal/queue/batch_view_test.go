package queue

import "testing"

func TestBatchViewCanApplyOrderedRepeatedTaskCandidates(t *testing.T) {
	f := reduceFixtureNew(t, 11)
	var token TokenHash
	token[0] = 3
	f.claim(t, token)
	task, _ := f.view.Task(f.id)
	cmd := BatchCommand{Kind: CmdACKBatch, QueueUID: f.view.queue.QueueUID, PartitionUID: f.view.queue.PartitionUID,
		ACK: &ACKBatchInput{Items: []ACKBatchItem{{EntryID: f.id, Generation: task.Generation, TokenHash: token}, {EntryID: f.id, Generation: task.Generation, TokenHash: token}}}}
	_, result, _, err := ReduceBatch(f.view, cmd, ApplyContext{QueueUID: cmd.QueueUID, PartitionUID: cmd.PartitionUID, Position: Position{Index: 30}})
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Items) != 2 {
		t.Fatalf("重复 ACK 缺少逐项结果：%+v", result.Items)
	}
	if result.Items[1].Code != CodeAlreadyApplied {
		t.Fatalf("后项没有读取前项的回执候选：%+v", result.Items)
	}
}
