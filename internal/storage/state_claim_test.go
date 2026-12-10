package storage

import (
	"errors"
	"fmt"
	"testing"

	"github.com/dong123444/RivetMQ/internal/queue"
	"go.etcd.io/raft/v3/raftpb"
)

func TestClaimApplyBatchCommandAtomicallyClaimsTask(t *testing.T) {
	state, body := stateFixture(t)
	published := stateApply(t, state, body, 2, statePublish())
	var task queue.TaskRecord
	if err := state.Read(func(view queue.ReadView) error {
		var ok bool
		task, ok = view.Task(published.EntryID)
		if !ok {
			return errors.New("Publish 后任务缺失")
		}
		return nil
	}); err != nil {
		t.Fatal("Publish 后任务缺失")
	}
	command := queue.ClaimBatchCommand{QueueUID: task.QueueUID, PartitionUID: task.ID.PartitionUID, LifecycleEpoch: 1,
		Items: []queue.ClaimBatchItem{{EntryID: task.ID, Generation: task.Generation, Input: queue.ClaimInput{ExpectedReadySequence: task.ReadySequence, TokenHash: queue.TokenHash{9}, LeaseDuration: task.Policy.LeaseDuration}}}}
	result, err := applyKernelClaimBatchCommand(state, raftpb.Entry{Type: raftpb.EntryNormal, Index: 3, Term: 1}, command, body)
	if err != nil {
		t.Fatalf("应用 ClaimBatch: %v", err)
	}
	if len(result.Result.Items) != 1 || result.Result.Items[0].Code != queue.CodeApplied {
		t.Fatalf("ClaimBatch结果不符: %+v", result.Result)
	}
	assertCommittedViewMatchesNative(t, state)
	var claimed queue.TaskRecord
	if err := state.Read(func(view queue.ReadView) error {
		var ok bool
		claimed, ok = view.Task(task.ID)
		if !ok {
			return errors.New("ClaimBatch 后任务缺失")
		}
		return nil
	}); err != nil || claimed.State != queue.StateLeased || claimed.ActiveTokenHash != (queue.TokenHash{9}) {
		t.Fatalf("ClaimBatch未原子更新任务: %+v", claimed)
	}
}

func TestClaimApplyThirtyTwoItemsUsesOneAppliedIndex(t *testing.T) {
	state, body := stateFixture(t)
	items := make([]queue.ClaimBatchItem, 32)
	for i := range items {
		command := statePublish()
		command.Publish.Envelope.Metadata.MessageID = fmt.Sprintf("claim-%02d", i)
		published := stateApply(t, state, body, uint64(i+2), command)
		var task queue.TaskRecord
		if err := state.Read(func(view queue.ReadView) error {
			var ok bool
			task, ok = view.Task(published.EntryID)
			if !ok {
				return errors.New("Publish 后任务缺失")
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		items[i] = queue.ClaimBatchItem{EntryID: task.ID, Generation: task.Generation,
			Input: queue.ClaimInput{ExpectedReadySequence: task.ReadySequence, TokenHash: queue.TokenHash{byte(i + 1)}, LeaseDuration: task.Policy.LeaseDuration}}
	}
	command := queue.ClaimBatchCommand{QueueUID: state.identity.Scope.QueueUID, PartitionUID: state.identity.Scope.PartitionUID, LifecycleEpoch: 1, Items: items}
	result, err := applyKernelClaimBatchCommand(state, raftpb.Entry{Type: raftpb.EntryNormal, Index: 34, Term: 1}, command, body)
	if err != nil {
		t.Fatalf("应用 32 项 ClaimBatch: %v", err)
	}
	if len(result.Result.Items) != 32 {
		t.Fatalf("结果项数=%d，期望32", len(result.Result.Items))
	}
	for i, item := range result.Result.Items {
		if item.Code != queue.CodeApplied || item.AppliedPosition != (queue.Position{Index: 34, Ordinal: uint32(i)}) {
			t.Fatalf("第 %d 项没有共享 index 并保留 ordinal: %+v", i, item)
		}
	}
	meta, err := state.Meta()
	if err != nil || meta.AppliedIndex != 34 {
		t.Fatalf("32 项 ClaimBatch 未以一个 applied index 提交: meta=%+v err=%v", meta, err)
	}
}

func TestClaimApplyBeforeCommitFailureLeavesNoPartialLease(t *testing.T) {
	state, body := stateFixture(t)
	published := stateApply(t, state, body, 2, statePublish())
	var task queue.TaskRecord
	if err := state.Read(func(view queue.ReadView) error {
		var ok bool
		task, ok = view.Task(published.EntryID)
		if !ok {
			return errors.New("Publish 后任务缺失")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	failed := errors.New("ClaimBatch 提交前故障")
	state.hook = func(point Point) error {
		if point == BeforeDBCommit {
			return failed
		}
		return nil
	}
	command := queue.ClaimBatchCommand{QueueUID: task.QueueUID, PartitionUID: task.ID.PartitionUID, LifecycleEpoch: 1,
		Items: []queue.ClaimBatchItem{{EntryID: task.ID, Generation: task.Generation, Input: queue.ClaimInput{ExpectedReadySequence: task.ReadySequence, TokenHash: queue.TokenHash{4}, LeaseDuration: task.Policy.LeaseDuration}}}}
	if _, err := applyKernelClaimBatchCommand(state, raftpb.Entry{Type: raftpb.EntryNormal, Index: 3, Term: 1}, command, body); !errors.Is(err, failed) {
		t.Fatalf("提交前故障未向上传递: %v", err)
	}
	state.hook = nil
	meta, err := state.Meta()
	if err != nil || meta.AppliedIndex != 2 {
		t.Fatalf("失败的 ClaimBatch 推进了 applied index: meta=%+v err=%v", meta, err)
	}
	if err := state.Read(func(view queue.ReadView) error {
		got, ok := view.Task(task.ID)
		if !ok || got.State != queue.StateAvailable || got.HasActiveToken {
			return errors.New("提交前故障留下了部分租约")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
