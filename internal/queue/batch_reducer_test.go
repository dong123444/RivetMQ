package queue

import (
	"reflect"
	"testing"
	"time"
)

func TestBatchPublishOneIndexOrdinals(t *testing.T) {
	view := newTestView(testQueueState())
	cmd := BatchCommand{Kind: CmdPublishBatch, QueueUID: view.queue.QueueUID, PartitionUID: view.queue.PartitionUID,
		Publish: &PublishBatchInput{Policy: DefaultTaskPolicy(1), Envelopes: []MessageEnvelope{
			{Metadata: EnvelopeMetadata{MessageID: "a"}, Body: []byte("a")},
			{Metadata: EnvelopeMetadata{MessageID: "b"}, Body: []byte("b")},
		}}}
	b, got, _, err := ReduceBatch(view, cmd, ApplyContext{QueueUID: cmd.QueueUID, PartitionUID: cmd.PartitionUID, Position: Position{Index: 2}})
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Items) != 2 || len(b.TaskWrites) != 2 {
		t.Fatal("批次没有生成两个完整结果和任务")
	}
	for i, result := range got.Items {
		want := Position{Index: 2, Ordinal: uint32(i)}
		if result.Code != CodeApplied || result.EntryID.Position != want || result.AppliedPosition != want {
			t.Fatalf("第 %d 项位置或结果错误：%+v", i, result)
		}
	}
	if len(view.tasks) != 0 {
		t.Fatal("纯 reducer 修改了输入视图")
	}
}

func TestBatchDuplicateACKPreservesOrderedResults(t *testing.T) {
	f := reduceFixtureNew(t, 11)
	var token TokenHash
	token[0] = 7
	f.claim(t, token)
	task, _ := f.view.Task(f.id)
	cmd := BatchCommand{Kind: CmdACKBatch, QueueUID: f.view.queue.QueueUID, PartitionUID: f.view.queue.PartitionUID,
		ACK: &ACKBatchInput{Items: []ACKBatchItem{
			{EntryID: f.id, Generation: task.Generation, TokenHash: token},
			{EntryID: f.id, Generation: task.Generation, TokenHash: token},
		}}}
	_, got, _, err := ReduceBatch(f.view, cmd, ApplyContext{QueueUID: cmd.QueueUID, PartitionUID: cmd.PartitionUID, Position: Position{Index: 20}})
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Items) != 2 || got.Items[0].Code != CodeApplied || got.Items[1].Code != CodeAlreadyApplied {
		t.Fatalf("重复 ACK 顺序结果错误：%+v", got.Items)
	}
}

func TestBatchRenewSeesPriorCandidate(t *testing.T) {
	f := reduceFixtureNew(t, 11)
	var token TokenHash
	token[0] = 9
	f.claim(t, token)
	task, _ := f.view.Task(f.id)
	cmd := BatchCommand{Kind: CmdRenewBatch, QueueUID: f.view.queue.QueueUID, PartitionUID: f.view.queue.PartitionUID,
		Renew: &RenewBatchInput{Items: []RenewBatchItem{
			{EntryID: f.id, Generation: task.Generation, Input: RenewInput{TokenHash: token, ExpectedRevision: 1, LeaseDuration: 30 * time.Second}},
			{EntryID: f.id, Generation: task.Generation, Input: RenewInput{TokenHash: token, ExpectedRevision: 2, LeaseDuration: 30 * time.Second}},
		}}}
	batch, got, _, err := ReduceBatch(f.view, cmd, ApplyContext{QueueUID: cmd.QueueUID, PartitionUID: cmd.PartitionUID, Position: Position{Index: 21}})
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Items) != 2 || got.Items[0].LeaseRevision != 2 || got.Items[1].LeaseRevision != 3 {
		t.Fatalf("连续 Renew 没有推进 revision：%+v", got.Items)
	}
	if len(batch.TaskWrites) != 1 || batch.TaskWrites[0].LeaseRevision != 3 {
		t.Fatal("重复任务的最终写入未收敛到最后 revision")
	}
}

func TestBatchPublishRejectsWholeBatchOnLastOrdinalCollision(t *testing.T) {
	view := newTestView(testQueueState())
	collision := validTestTask()
	collision.ID.Position = Position{Index: 40, Ordinal: 1}
	collision.ReadySequence = collision.ID.Position
	view.tasks[collision.ID] = collision
	command := BatchCommand{Kind: CmdPublishBatch, QueueUID: view.queue.QueueUID, PartitionUID: view.queue.PartitionUID,
		Publish: &PublishBatchInput{Policy: DefaultTaskPolicy(1), Envelopes: []MessageEnvelope{
			{Metadata: EnvelopeMetadata{MessageID: "prefix"}},
			{Metadata: EnvelopeMetadata{MessageID: "collision"}},
		}}}
	mutations, results, effects, err := ReduceBatch(view, command, ApplyContext{QueueUID: command.QueueUID, PartitionUID: command.PartitionUID, Position: Position{Index: 40}})
	if err != nil {
		t.Fatal(err)
	}
	if len(results.Items) != 2 || results.Items[0].Code != CodeConflict || results.Items[1].Code != CodeConflict {
		t.Fatalf("最后 ordinal 冲突没有整批拒绝：%+v", results.Items)
	}
	if !mutations.Empty() || !effects.Empty() || len(view.tasks) != 1 {
		t.Fatal("PublishBatch 整批拒绝留下了前缀候选或修改输入视图")
	}
}

func TestBatchNACKConflictingRepeatReturnsConflict(t *testing.T) {
	f := reduceFixtureNew(t, 11)
	var token TokenHash
	token[0] = 11
	f.claim(t, token)
	task, _ := f.view.Task(f.id)
	first := NACKInput{TokenHash: token, ExpectedRevision: 1, RetryDelay: time.Second, NextRetryGeneration: 1, Reason: "first"}
	second := first
	second.Reason = "second"
	command := BatchCommand{Kind: CmdNACKBatch, QueueUID: f.view.queue.QueueUID, PartitionUID: f.view.queue.PartitionUID,
		NACK: &NACKBatchInput{Items: []NACKBatchItem{
			{EntryID: f.id, Generation: task.Generation, Input: first},
			{EntryID: f.id, Generation: task.Generation, Input: second},
		}}}
	batch, results, _, err := ReduceBatch(f.view, command, ApplyContext{QueueUID: command.QueueUID, PartitionUID: command.PartitionUID, Position: Position{Index: 25}})
	if err != nil {
		t.Fatal(err)
	}
	if len(results.Items) != 2 || results.Items[0].Code != CodeApplied || results.Items[1].Code != CodeConflict {
		t.Fatalf("重复但内容不同的 NACK 结果错误：%+v", results.Items)
	}
	if len(batch.TaskWrites) != 1 || batch.TaskWrites[0].State != StateRetryPending || batch.TaskWrites[0].RetryGeneration != 1 {
		t.Fatal("冲突的第二项覆盖了首项 NACK 候选")
	}
}

func TestBatchLateACKDuplicateUsesFirstTerminalReceipt(t *testing.T) {
	f := reduceFixtureNew(t, 11)
	var token TokenHash
	token[0] = 12
	f.claim(t, token)
	_, _, _ = f.run(t, f.expire(token, 1), CodeApplied)
	task, _ := f.view.Task(f.id)
	if task.State != StateRetryPending || !task.HasLateAckToken {
		t.Fatal("测试前置条件缺少迟到 ACK token")
	}
	command := BatchCommand{Kind: CmdACKBatch, QueueUID: f.view.queue.QueueUID, PartitionUID: f.view.queue.PartitionUID,
		ACK: &ACKBatchInput{Items: []ACKBatchItem{
			{EntryID: f.id, Generation: task.Generation, TokenHash: token},
			{EntryID: f.id, Generation: task.Generation, TokenHash: token},
		}}}
	batch, results, _, err := ReduceBatch(f.view, command, ApplyContext{QueueUID: command.QueueUID, PartitionUID: command.PartitionUID, Position: Position{Index: 30}})
	if err != nil {
		t.Fatal(err)
	}
	if len(results.Items) != 2 || results.Items[0].Code != CodeApplied || results.Items[1].Code != CodeAlreadyApplied || results.Items[1].AppliedPosition != (Position{Index: 30}) {
		t.Fatalf("迟到 ACK 或首次终态位置错误：%+v", results.Items)
	}
	if len(batch.TerminalWrites) != 1 || batch.TerminalWrites[0].SourcePosition != (Position{Index: 30}) {
		t.Fatal("重复迟到 ACK 分配了多份终态记录")
	}
}

func TestBatchACKMatchesSequentialSingleCommandModelAndDenseTerminal(t *testing.T) {
	initial := newTestView(testQueueState())
	ids := make([]EntryID, 2)
	tokens := []TokenHash{{1}, {2}}
	for i := range ids {
		publish := Command{Kind: CmdPublish, QueueUID: initial.queue.QueueUID, PartitionUID: initial.queue.PartitionUID,
			Publish: &PublishInput{Policy: DefaultTaskPolicy(1), Envelope: MessageEnvelope{Metadata: EnvelopeMetadata{MessageID: string(rune('a' + i))}}}}
		ctx := ApplyContext{QueueUID: publish.QueueUID, PartitionUID: publish.PartitionUID, Position: Position{Index: uint64(i + 2)}}
		candidate, result, _, err := Reduce(initial, publish, ctx)
		if err != nil || result.Code != CodeApplied {
			t.Fatalf("seed publish %d: result=%+v err=%v", i, result, err)
		}
		if err := initial.apply(candidate); err != nil {
			t.Fatal(err)
		}
		ids[i] = result.EntryID
		task, _ := initial.Task(ids[i])
		claim := Command{Kind: CmdClaim, QueueUID: publish.QueueUID, PartitionUID: publish.PartitionUID, EntryID: ids[i],
			Claim: &ClaimInput{ExpectedReadySequence: task.ReadySequence, TokenHash: tokens[i], LeaseDuration: task.Policy.LeaseDuration}}
		claimCtx := ApplyContext{QueueUID: publish.QueueUID, PartitionUID: publish.PartitionUID, Position: Position{Index: uint64(i + 4)}}
		candidate, result, _, err = Reduce(initial, claim, claimCtx)
		if err != nil || result.Code != CodeApplied {
			t.Fatalf("seed claim %d: result=%+v err=%v", i, result, err)
		}
		if err := initial.apply(candidate); err != nil {
			t.Fatal(err)
		}
	}
	command := BatchCommand{Kind: CmdACKBatch, QueueUID: initial.queue.QueueUID, PartitionUID: initial.queue.PartitionUID,
		ACK: &ACKBatchInput{Items: []ACKBatchItem{{EntryID: ids[0], TokenHash: tokens[0]}, {EntryID: ids[1], TokenHash: tokens[1]}}}}
	baseForBatch, sequential := initial.clone(), initial.clone()
	context := ApplyContext{QueueUID: command.QueueUID, PartitionUID: command.PartitionUID, Position: Position{Index: 50}}
	mutations, batchResults, batchEffects, err := ReduceBatch(baseForBatch, command, context)
	if err != nil {
		t.Fatal(err)
	}
	sequentialResults := make([]Result, 0, 2)
	sequentialEffects := Effects{}
	for i, item := range command.ACK.Items {
		old := Command{Kind: CmdACK, QueueUID: command.QueueUID, PartitionUID: command.PartitionUID, EntryID: item.EntryID,
			ACK: &ACKInput{TokenHash: item.TokenHash}}
		itemContext := context
		itemContext.Position.Ordinal = uint32(i)
		candidate, result, effects, err := Reduce(sequential, old, itemContext)
		if err != nil {
			t.Fatal(err)
		}
		if err := sequential.apply(candidate); err != nil {
			t.Fatal(err)
		}
		sequentialResults = append(sequentialResults, result)
		sequentialEffects.Timers = append(sequentialEffects.Timers, effects.Timers...)
		sequentialEffects.NotifyReady = append(sequentialEffects.NotifyReady, effects.NotifyReady...)
		sequentialEffects.Events = append(sequentialEffects.Events, effects.Events...)
	}
	if err := baseForBatch.apply(mutations); err != nil {
		t.Fatalf("原子应用批次结果：%v", err)
	}
	if !reflect.DeepEqual(batchResults.Items, sequentialResults) || !reflect.DeepEqual(batchEffects, sequentialEffects) {
		t.Fatal("批次结果/Effects 与按 ordinal 顺序应用的旧单条模型不一致")
	}
	if !reflect.DeepEqual(baseForBatch, sequential) {
		t.Fatal("批次 MutationBatch 与顺序应用的最终状态不同")
	}
	if baseForBatch.retention.Terminal.LastSequence != 2 || len(mutations.TerminalWrites) != 2 {
		t.Fatal("批次 ACK 未保留稠密终态序号")
	}
}

func TestBatchRejectsNonzeroInputOrdinalAndForeignApplyContext(t *testing.T) {
	view := newTestView(testQueueState())
	command := validPublishBatch()
	command.QueueUID, command.PartitionUID = view.queue.QueueUID, view.queue.PartitionUID
	_, _, _, err := ReduceBatch(view, command, ApplyContext{QueueUID: command.QueueUID, PartitionUID: command.PartitionUID, Position: Position{Index: 2, Ordinal: 1}})
	if err == nil {
		t.Fatal("输入 ordinal 非零的批次通过")
	}
	_, _, _, err = ReduceBatch(view, command, ApplyContext{QueueUID: "foreign-queue", PartitionUID: command.PartitionUID, Position: Position{Index: 2}})
	if err == nil {
		t.Fatal("与逻辑视图不匹配的 ApplyContext 通过")
	}
}
