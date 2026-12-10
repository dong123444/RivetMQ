package meta

import (
	"errors"
	"reflect"
	"testing"

	"github.com/dong123444/RivetMQ/internal/queue"
)

func TestReplicaReplacementReplayUsesFirstRecordAfterTargetAndQueueChange(t *testing.T) {
	v := newMembershipTestView(t)
	command := membershipTestCommand(v, "replacement-replay")
	firstPosition := v.meta.AppliedPosition.Index + 1
	firstBatch, firstResult, err := Reduce(v, command, membershipTestContext(v, firstPosition))
	if err != nil || firstResult.Code != CodeApplied {
		t.Fatalf("首个替换意图未被接纳: result=%+v err=%v", firstResult, err)
	}
	if len(firstBatch.ReplicaReplacementWrites) != 1 {
		t.Fatalf("首个替换意图缺少记录写: %+v", firstBatch)
	}
	v.applyMembership(t, firstBatch)
	firstRecord := firstBatch.ReplicaReplacementWrites[0].Clone()
	firstReceipt, ok := v.Action(command.Admin.ActionID)
	if !ok {
		t.Fatal("首个意图缺少 Action 回执")
	}

	// 模拟意图接纳后，目标节点及 Queue 均发生独立合法更新。
	node := v.nodes["node-d"]
	node.Revision++
	node.Endpoints.Raft = "127.0.0.1:9199"
	v.nodes[node.UID] = node
	q := v.queues["queue-a"]
	q.Revision++
	v.queues[q.UID] = q
	v.meta.AppliedPosition = queue.Position{Index: firstPosition + 10}

	replay := command.Clone()
	replay.Admin.RequestID = "new-display-request"
	replay.Admin.Source = "new-display-source"
	replay.Admin.ObservedWallTime = "new-display-time"
	replayPosition := v.meta.AppliedPosition.Index + 1
	replayBatch, replayResult, err := Reduce(v, replay, membershipTestContext(v, replayPosition))
	if err != nil {
		t.Fatalf("原 action 重放不得重新校验当前 Queue/target 状态: %v", err)
	}
	if replayResult.Code != CodeAlreadyApplied || replayResult.AppliedPosition != firstResult.AppliedPosition || replayResult.AuditSequence != firstResult.AuditSequence {
		t.Fatalf("重放必须返回首次结果和原提交位置: first=%+v replay=%+v", firstResult, replayResult)
	}
	if len(replayBatch.ReplicaReplacementWrites)+len(replayBatch.UsedIDWrites)+len(replayBatch.AuditWrites)+len(replayBatch.ActionWrites) != 0 {
		t.Fatalf("相同语义重放不得再写业务记录、预留、审计或回执: %+v", replayBatch)
	}
	if replayBatch.MetaWrite == nil || replayBatch.MetaWrite.AppliedPosition.Index != replayPosition {
		t.Fatalf("重放仍须推进 Meta applied 位置: %+v", replayBatch.MetaWrite)
	}
	if got, ok := v.ReplicaReplacement(command.Admin.ActionID); !ok || !reflect.DeepEqual(got, firstRecord) {
		t.Fatalf("重放不得改写首次 replacement 记录: got=%+v ok=%t want=%+v", got, ok, firstRecord)
	}
	if got, ok := v.Action(command.Admin.ActionID); !ok || got != firstReceipt {
		t.Fatalf("重放不得改写首次 action 回执: got=%+v ok=%t want=%+v", got, ok, firstReceipt)
	}
}

func TestReplicaReplacementReplayRejectsMissingActiveIndexOrTargetReservation(t *testing.T) {
	tests := []struct {
		name    string
		corrupt func(*membershipTestView)
	}{
		{name: "active index missing", corrupt: func(v *membershipTestView) { delete(v.active, "part-a") }},
		{name: "target permanent ID missing", corrupt: func(v *membershipTestView) { delete(v.used, UsedID{Kind: IDReplica, Value: "44"}) }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			v := newMembershipTestView(t)
			command := membershipTestCommand(v, "replay-reservation-"+tt.name)
			batch, result, err := Reduce(v, command, membershipTestContext(v, v.meta.AppliedPosition.Index+1))
			if err != nil || result.Code != CodeApplied || len(batch.ReplicaReplacementWrites) != 1 {
				t.Fatalf("首个 replacement 意图未被正确接纳: result=%+v batch=%+v err=%v", result, batch, err)
			}
			v.applyMembership(t, batch)
			tt.corrupt(v)
			_, replayResult, err := Reduce(v, command, membershipTestContext(v, v.meta.AppliedPosition.Index+1))
			if !errors.Is(err, ErrInvalidView) {
				t.Fatalf("重放必须发现活动锁/target 永久预留损坏并拒绝 ALREADY_APPLIED: result=%+v err=%v", replayResult, err)
			}
		})
	}
}

func TestReplicaReplacementSameActionDifferentSemanticsPreservesOriginal(t *testing.T) {
	t.Run("reason changed", func(t *testing.T) {
		assertReplicaReplacementConflict(t, func(command *Command) { command.Admin.Reason = "different intent" })
	})
	t.Run("target replica changed", func(t *testing.T) {
		assertReplicaReplacementConflict(t, func(command *Command) { command.BeginReplicaReplacement.TargetReplicaID = 45 })
	})
}

func assertReplicaReplacementConflict(t *testing.T, mutate func(*Command)) {
	t.Helper()
	v := newMembershipTestView(t)
	command := membershipTestCommand(v, "replacement-conflict")
	firstPosition := v.meta.AppliedPosition.Index + 1
	firstBatch, firstResult, err := Reduce(v, command, membershipTestContext(v, firstPosition))
	if err != nil || firstResult.Code != CodeApplied {
		t.Fatalf("首个替换意图未被接纳: result=%+v err=%v", firstResult, err)
	}
	if len(firstBatch.ReplicaReplacementWrites) != 1 {
		t.Fatalf("首个替换意图缺少记录写: %+v", firstBatch)
	}
	v.applyMembership(t, firstBatch)
	firstRecord := firstBatch.ReplicaReplacementWrites[0].Clone()
	firstReceipt, _ := v.Action(command.Admin.ActionID)

	conflicting := command.Clone()
	mutate(&conflicting)
	position := v.meta.AppliedPosition.Index + 1
	conflictBatch, conflictResult, err := Reduce(v, conflicting, membershipTestContext(v, position))
	if err != nil {
		t.Fatalf("相同 action 的不同语义必须形成冲突结果，而非 reducer 错误: %v", err)
	}
	if conflictResult.Code != CodeConflict || conflictResult.AppliedPosition.Index != position || conflictResult.AuditSequence == firstResult.AuditSequence {
		t.Fatalf("冲突审计结果必须记录本次冲突位置，同时保留首次回执: first=%+v conflict=%+v position=%d", firstResult, conflictResult, position)
	}
	if len(conflictBatch.ReplicaReplacementWrites)+len(conflictBatch.UsedIDWrites)+len(conflictBatch.ActionWrites) != 0 || len(conflictBatch.AuditWrites) != 1 {
		t.Fatalf("语义冲突只可追加冲突 Audit，不得覆盖意图或首次回执: %+v", conflictBatch)
	}
	audit := conflictBatch.AuditWrites[0]
	if audit.ActionConflict == nil || audit.ActionConflict.ActionID != command.Admin.ActionID {
		t.Fatalf("冲突审计缺少 ActionConflict 摘要: %+v", audit)
	}
	if got, ok := v.ReplicaReplacement(command.Admin.ActionID); !ok || !reflect.DeepEqual(got, firstRecord) {
		t.Fatalf("冲突不得改写首次 replacement 记录: got=%+v ok=%t want=%+v", got, ok, firstRecord)
	}
	if got, ok := v.Action(command.Admin.ActionID); !ok || got != firstReceipt {
		t.Fatalf("冲突不得替换首次 Action 回执: got=%+v ok=%t want=%+v", got, ok, firstReceipt)
	}
}
