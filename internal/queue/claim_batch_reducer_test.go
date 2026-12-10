package queue

import (
	"fmt"
	"testing"
)

func TestClaimBatchReducerUsesOneIndexAndOrderedOrdinals(t *testing.T) {
	f := reduceFixtureNew(t, 3)
	task, ok := f.view.Task(f.id)
	if !ok {
		t.Fatal("真实 Publish 后缺少可领取任务")
	}
	command := ClaimBatchCommand{QueueUID: f.view.queue.QueueUID, PartitionUID: f.view.queue.PartitionUID, LifecycleEpoch: uint64(f.view.queue.Fence.Epoch),
		Items: []ClaimBatchItem{{EntryID: f.id, Generation: task.Generation, Input: ClaimInput{ExpectedReadySequence: task.ReadySequence, TokenHash: TokenHash{7}, LeaseDuration: task.Policy.LeaseDuration}}}}
	_, result, _, err := ReduceClaimBatch(f.view, command, ApplyContext{QueueUID: command.QueueUID, PartitionUID: command.PartitionUID, Position: Position{Index: 20}})
	if err != nil {
		t.Fatalf("有效 ClaimBatch reducer 失败: %v", err)
	}
	if len(result.Items) != 1 || result.Items[0].Code != CodeApplied || result.Items[0].AppliedPosition != (Position{Index: 20}) {
		t.Fatalf("ClaimBatch结果/位置不符: %+v", result.Items)
	}
}

func TestClaimBatchReducesThirtyTwoItemsAtOneIndex(t *testing.T) {
	view := newTestView(testQueueState())
	envelopes := make([]MessageEnvelope, 32)
	for i := range envelopes {
		envelopes[i].Metadata.MessageID = fmt.Sprintf("claim-%02d", i)
	}
	publish := BatchCommand{Kind: CmdPublishBatch, QueueUID: view.queue.QueueUID, PartitionUID: view.queue.PartitionUID,
		Publish: &PublishBatchInput{Envelopes: envelopes, Policy: DefaultTaskPolicy(1)}}
	published, result, _, err := ReduceBatch(view, publish, ApplyContext{QueueUID: publish.QueueUID, PartitionUID: publish.PartitionUID, Position: Position{Index: 2}})
	if err != nil || len(result.Items) != 32 {
		t.Fatalf("创建 32 个 ready task: result=%+v err=%v", result, err)
	}
	if err := view.apply(published); err != nil {
		t.Fatal(err)
	}
	command := ClaimBatchCommand{QueueUID: view.queue.QueueUID, PartitionUID: view.queue.PartitionUID, LifecycleEpoch: view.queue.Fence.Epoch,
		Items: make([]ClaimBatchItem, 32)}
	for i, publishedItem := range result.Items {
		task, ok := view.Task(publishedItem.EntryID)
		if !ok {
			t.Fatalf("第 %d 个 task 不存在", i)
		}
		command.Items[i] = ClaimBatchItem{EntryID: task.ID, Generation: task.Generation,
			Input: ClaimInput{ExpectedReadySequence: task.ReadySequence, TokenHash: TokenHash{byte(i + 1)}, LeaseDuration: task.Policy.LeaseDuration}}
	}

	mutations, got, _, err := ReduceClaimBatch(view, command, ApplyContext{QueueUID: command.QueueUID, PartitionUID: command.PartitionUID, Position: Position{Index: 40}})
	if err != nil {
		t.Fatalf("32 项 ClaimBatch: %v", err)
	}
	if len(got.Items) != 32 || len(mutations.TaskWrites) != 32 {
		t.Fatalf("ClaimBatch 未产生 32 个结果和 task mutation: results=%d writes=%d", len(got.Items), len(mutations.TaskWrites))
	}
	for i, item := range got.Items {
		want := Position{Index: 40, Ordinal: uint32(i)}
		if item.Code != CodeApplied || item.AppliedPosition != want || item.EntryID != command.Items[i].EntryID {
			t.Fatalf("第 %d 项的结果顺序或单索引位置错误: %+v", i, item)
		}
	}
	if len(view.tasks) != 32 {
		t.Fatal("纯 ClaimBatch reducer 修改了输入视图")
	}
}

func TestClaimBatchEpochMismatchHasNoMutationAndPausedClaimRejects(t *testing.T) {
	f := reduceFixtureNew(t, 3)
	task, _ := f.view.Task(f.id)
	command := ClaimBatchCommand{QueueUID: f.view.queue.QueueUID, PartitionUID: f.view.queue.PartitionUID, LifecycleEpoch: f.view.queue.Fence.Epoch,
		Items: []ClaimBatchItem{{EntryID: f.id, Generation: task.Generation, Input: ClaimInput{ExpectedReadySequence: task.ReadySequence, TokenHash: TokenHash{8}, LeaseDuration: task.Policy.LeaseDuration}}}}
	command.LifecycleEpoch++
	batch, result, effects, err := ReduceClaimBatch(f.view, command, ApplyContext{QueueUID: command.QueueUID, PartitionUID: command.PartitionUID, Position: Position{Index: 20}})
	if err != nil || len(result.Items) != 1 || result.Items[0].Code != CodeStaleFence || !batch.Empty() || !effects.Empty() {
		t.Fatalf("epoch 不匹配未以空 mutation 拒绝: batch=%+v result=%+v effects=%+v err=%v", batch, result, effects, err)
	}

	command.LifecycleEpoch = f.view.queue.Fence.Epoch
	f.view.queue.Fence.Mode = ModePausedClaim
	batch, result, effects, err = ReduceClaimBatch(f.view, command, ApplyContext{QueueUID: command.QueueUID, PartitionUID: command.PartitionUID, Position: Position{Index: 20}})
	if err != nil || len(result.Items) != 1 || result.Items[0].Code != CodeInvalidState || !batch.Empty() || !effects.Empty() {
		t.Fatalf("暂停 Claim 未按旧 reducer 拒绝: batch=%+v result=%+v effects=%+v err=%v", batch, result, effects, err)
	}
}

func TestClaimBatchPartialSuccessKeepsInputOrdinals(t *testing.T) {
	view := newTestView(testQueueState())
	publish := BatchCommand{Kind: CmdPublishBatch, QueueUID: view.queue.QueueUID, PartitionUID: view.queue.PartitionUID,
		Publish: &PublishBatchInput{Policy: DefaultTaskPolicy(1), Envelopes: []MessageEnvelope{
			{Metadata: EnvelopeMetadata{MessageID: "leased-first"}},
			{Metadata: EnvelopeMetadata{MessageID: "available-second"}},
		}}}
	published, publishedResults, _, err := ReduceBatch(view, publish, ApplyContext{QueueUID: publish.QueueUID, PartitionUID: publish.PartitionUID, Position: Position{Index: 2}})
	if err != nil || view.apply(published) != nil {
		t.Fatalf("准备 PublishBatch 状态失败: %v", err)
	}
	firstTask, _ := view.Task(publishedResults.Items[0].EntryID)
	claim := Command{Kind: CmdClaim, QueueUID: publish.QueueUID, PartitionUID: publish.PartitionUID, EntryID: firstTask.ID,
		Claim: &ClaimInput{ExpectedReadySequence: firstTask.ReadySequence, TokenHash: TokenHash{1}, LeaseDuration: firstTask.Policy.LeaseDuration}}
	firstClaim, firstResult, _, err := Reduce(view, claim, ApplyContext{QueueUID: publish.QueueUID, PartitionUID: publish.PartitionUID, Position: Position{Index: 3}})
	if err != nil || firstResult.Code != CodeApplied || view.apply(firstClaim) != nil {
		t.Fatalf("准备已租用队头失败: result=%+v err=%v", firstResult, err)
	}
	secondTask, _ := view.Task(publishedResults.Items[1].EntryID)
	command := ClaimBatchCommand{QueueUID: publish.QueueUID, PartitionUID: publish.PartitionUID, LifecycleEpoch: view.queue.Fence.Epoch,
		Items: []ClaimBatchItem{
			{EntryID: firstTask.ID, Generation: firstTask.Generation, Input: ClaimInput{ExpectedReadySequence: firstTask.ReadySequence, TokenHash: TokenHash{2}, LeaseDuration: firstTask.Policy.LeaseDuration}},
			{EntryID: secondTask.ID, Generation: secondTask.Generation, Input: ClaimInput{ExpectedReadySequence: secondTask.ReadySequence, TokenHash: TokenHash{3}, LeaseDuration: secondTask.Policy.LeaseDuration}},
		}}
	batch, results, _, err := ReduceClaimBatch(view, command, ApplyContext{QueueUID: command.QueueUID, PartitionUID: command.PartitionUID, Position: Position{Index: 4}})
	if err != nil || len(results.Items) != 2 || results.Items[0].Code != CodeInvalidState || results.Items[1].Code != CodeApplied || results.Items[1].AppliedPosition != (Position{Index: 4, Ordinal: 1}) {
		t.Fatalf("部分成功未保留输入 ordinal: results=%+v err=%v", results.Items, err)
	}
	if len(batch.TaskWrites) != 1 || batch.TaskWrites[0].ID != secondTask.ID {
		t.Fatalf("失败项的 task mutation 混入成功前缀: %+v", batch.TaskWrites)
	}
}

func TestClaimBatchPreservesRetryHistory(t *testing.T) {
	f := reduceFixtureNew(t, 3)
	firstToken := TokenHash{4}
	f.claim(t, firstToken)
	f.run(t, f.expire(firstToken, 1), CodeApplied)
	f.ready(t)
	task, _ := f.view.Task(f.id)
	command := ClaimBatchCommand{QueueUID: f.view.queue.QueueUID, PartitionUID: f.view.queue.PartitionUID, LifecycleEpoch: f.view.queue.Fence.Epoch,
		Items: []ClaimBatchItem{{EntryID: task.ID, Generation: task.Generation,
			Input: ClaimInput{ExpectedReadySequence: task.ReadySequence, TokenHash: TokenHash{5}, LeaseDuration: task.Policy.LeaseDuration}}}}
	_, result, _, err := ReduceClaimBatch(f.view, command, ApplyContext{QueueUID: command.QueueUID, PartitionUID: command.PartitionUID, Position: Position{Index: 20}})
	if err != nil || len(result.Items) != 1 || result.Items[0].Code != CodeApplied || result.Items[0].DeliveryCount != 2 {
		t.Fatalf("重试后的 Claim 结果未递增投递次数: result=%+v err=%v", result.Items, err)
	}
	if result.Items[0].RetryGeneration != 1 {
		t.Fatalf("Claim 清除了既有 retry 历史: %+v", result.Items[0])
	}
}
