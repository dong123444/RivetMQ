package queue

import (
	"math"
	"reflect"
	"testing"
	"time"
)

func TestRetentionAllocationIsIndependentAndDoesNotWrap(t *testing.T) {
	initial := RetentionState{OwnerGroupUID: "owner-a"}
	state, sequence, err := allocateRetention(initial, RetentionAudit)
	if err != nil || sequence != 1 || state.Audit.LastSequence != 1 || state.Terminal != initial.Terminal || state.Action != initial.Action || initial.Audit.LastSequence != 0 {
		t.Fatal("分配没有只推进独立审计流，或改变了输入")
	}
	state.Audit.LastSequence = RetentionSequence(math.MaxUint64)
	before := state
	if after, _, err := allocateRetention(state, RetentionAudit); err == nil || after != before {
		t.Fatal("耗尽的序号绕回或产生部分修改")
	}
	if _, _, err := allocateRetention(initial, RetentionKind("unknown")); err == nil {
		t.Fatal("未知保留流被接受")
	}
}

func retentionFixture(t *testing.T) *testView {
	t.Helper()
	v := newTestView(testQueueState())
	task := validTestTask()
	task.State, task.ReadySequence, task.DeliveryCount, task.TerminalSequence = StateDiscarded, Position{}, 1, 1
	cmd := Command{Kind: CmdDiscard, QueueUID: task.QueueUID, PartitionUID: task.ID.PartitionUID, EntryID: task.ID,
		Admin: &AdminInput{ExpectedState: StateDLQ, Audit: AuditContext{OwnerGroupUID: v.queue.OwnerGroupUID, ActionID: "discard", Principal: "admin", Operation: CmdDiscard,
			Target: AdminTarget{QueueUID: task.QueueUID, PartitionUID: task.ID.PartitionUID, EntryID: task.ID, ExpectedState: StateDLQ}, Reason: "清理死信", Policy: DefaultAuditPolicy(1)}}}
	auditID := AuditID{OwnerGroupUID: v.queue.OwnerGroupUID, Position: Position{Index: 5}}
	result := Result{Code: CodeApplied, EntryID: task.ID, DeliveryCount: 1, AppliedPosition: auditID.Position, ActionID: "discard", AuditID: auditID}
	fingerprint, err := AdminFingerprint(cmd)
	if err != nil {
		t.Fatal(err)
	}
	v.tasks[task.ID] = task
	v.retention.Terminal.LastSequence, v.retention.Audit.LastSequence, v.retention.Action.LastSequence = 1, 1, 1
	v.terminal[1] = TerminalReceipt{OwnerGroupUID: v.queue.OwnerGroupUID, Sequence: 1, EntryID: task.ID, State: StateDiscarded, SourcePosition: auditID.Position, RetainFor: task.Policy.TerminalResultRetention, FirstResult: result}
	v.audit[1] = AuditRecord{ID: auditID, Sequence: 1, Context: cmd.Admin.Audit, BeforeState: StateDLQ, AfterState: StateDiscarded, TargetFound: true, Result: result}
	v.actions["discard"] = AdminActionReceipt{OwnerGroupUID: v.queue.OwnerGroupUID, ActionID: "discard", Sequence: 1, Fingerprint: fingerprint, AuditID: auditID, AuditSequence: 1, RetainFor: cmd.Admin.Audit.Policy.RetainFor, FirstResult: result}
	v.actionSequences[1] = "discard"
	if err := v.validateComplete(); err != nil {
		t.Fatal(err)
	}
	return v
}

func retentionPrune(t *testing.T, v *testView, kind CommandKind, watermark, through RetentionSequence, code ResultCode) Result {
	t.Helper()
	ctx := ApplyContext{QueueUID: v.queue.QueueUID, PartitionUID: v.queue.PartitionUID, Position: Position{Index: 20 + uint64(through)}}
	cmd := Command{Kind: kind, QueueUID: ctx.QueueUID, PartitionUID: ctx.PartitionUID, Prune: &PruneInput{ExpectedWatermark: watermark, Through: through}}
	before := v.clone()
	batch, result, effects, err := reducePrune(v, cmd, ctx)
	if err != nil || result.Code != code {
		t.Fatalf("Prune 结果 %s/%v，期待 %s", result.Code, err, code)
	}
	if !reflect.DeepEqual(v, before) || !effects.Empty() || len(batch.AuditWrites) != 0 {
		t.Fatal("Prune 修改只读视图或递归生成审计")
	}
	if code != CodeApplied && !batch.Empty() {
		t.Fatal("非首次 Prune 产生修改")
	}
	if !batch.Empty() {
		if err := v.apply(batch); err != nil {
			t.Fatal(err)
		}
	}
	return result
}

func TestRetentionDiscardPruneKeepsAction(t *testing.T) {
	v := retentionFixture(t)
	first := v.actions["discard"].FirstResult
	r := retentionPrune(t, v, CmdPruneTerminalReceipts, 0, 1, CodeApplied)
	if len(v.tasks) != 0 || len(v.terminal) != 0 || v.actions["discard"].FirstResult != first || v.retention.Audit.PrunedThrough != 0 {
		t.Fatal("终态清理影响独立 action/audit 流")
	}
	again := retentionPrune(t, v, CmdPruneTerminalReceipts, 99, 1, CodeAlreadyApplied)
	if again.AppliedPosition != r.AppliedPosition {
		t.Fatal("重复 Prune 丢失首次清理位置")
	}
	retentionPrune(t, v, CmdPruneAuditRecords, 0, 1, CodeApplied)
	if got, status, err := LookupAdminAction(v, "discard"); err != nil || status != LookupFound || got.FirstResult != first {
		t.Fatal("审计 GC 后 action 证明丢失")
	}
	for _, lookup := range []func() (LookupStatus, error){
		func() (LookupStatus, error) { _, s, e := LookupTerminal(v, 1); return s, e },
		func() (LookupStatus, error) { _, s, e := LookupAudit(v, 1); return s, e },
	} {
		if s, e := lookup(); e != nil || s != LookupNotRetained {
			t.Fatal("被 watermark 覆盖的流序号没有明确已清理状态")
		}
	}
}

func TestRetentionActiveActionPruneRejected(t *testing.T) {
	v := retentionFixture(t)
	retentionPrune(t, v, CmdPruneAdminActions, 0, 1, CodeInvalidState)
	v.queue.OwnerState = OwnerArchived
	retentionPrune(t, v, CmdPruneAdminActions, 0, 1, CodeApplied)
	if len(v.actions) != 0 || len(v.actionSequences) != 0 || len(v.audit) != 1 || len(v.terminal) != 1 {
		t.Fatal("action 清理越过独立流")
	}
	if _, s, e := LookupAdminActionSequence(v, 1); e != nil || s != LookupNotRetained {
		t.Fatal("action seq 清理证明缺失")
	}
	if _, s, e := LookupAdminAction(v, "discard"); e != nil || s != LookupNotFound {
		t.Fatal("任意 actionID 缺失被错误推断为已清理")
	}
}

func TestLookupDenseHoleAndProofFailClosed(t *testing.T) {
	v := retentionFixture(t)
	if _, s, e := LookupTerminal(v, 1); e != nil || s != LookupFound {
		t.Fatal("合法终态读取失败")
	}
	if _, s, e := LookupAudit(v, 0); e != nil || s != LookupNotFound {
		t.Fatal("序号零不能证明已清理")
	}
	if _, s, e := LookupAdminActionSequence(v, 2); e != nil || s != LookupNotFound {
		t.Fatal("未来序号被误判为已清理")
	}
	delete(v.audit, 1)
	if _, _, e := LookupAudit(v, 1); e == nil {
		t.Fatal("未清理审计缺口被当成正常缺失")
	}
	if _, _, e := LookupAdminAction(v, "discard"); e == nil {
		t.Fatal("action 忽略未清理审计缺失")
	}
	v.retention.Audit.PrunedThrough = 1
	v.retention.Audit.PrunedAt = Position{Index: 8}
	if _, s, e := LookupAdminAction(v, "discard"); e != nil || s != LookupFound {
		t.Fatal("watermark 覆盖后的合法审计缺失被拒绝")
	}
}

func TestRetentionPruneRejectsStaleBoundsAndDamagedTarget(t *testing.T) {
	v := retentionFixture(t)
	retentionPrune(t, v, CmdPruneTerminalReceipts, 1, 1, CodeStaleFence)
	retentionPrune(t, v, CmdPruneTerminalReceipts, 0, 2, CodeInvalidCommand)
	v.retention.Terminal.LastSequence = 1025
	retentionPrune(t, v, CmdPruneTerminalReceipts, 0, 1025, CodeInvalidCommand)
	v = retentionFixture(t)
	task := v.tasks[v.terminal[1].EntryID]
	task.State = StateDLQ
	task.TerminalSequence = 0
	task.DLQPosition = Position{Index: 4}
	v.tasks[task.ID] = task
	before := v.clone()
	b, _, e, err := reducePrune(v, Command{Kind: CmdPruneTerminalReceipts, QueueUID: v.queue.QueueUID, PartitionUID: v.queue.PartitionUID, Prune: &PruneInput{Through: 1}}, ApplyContext{Position: Position{Index: 9}})
	if err == nil || !b.Empty() || !e.Empty() || !reflect.DeepEqual(v, before) {
		t.Fatal("损坏目标被清理或产生部分批次")
	}
}

func TestRetentionNoWatermarkGuessForUnknownTarget(t *testing.T) {
	v := retentionFixture(t)
	older := validTestTask()
	older.ID.Position = Position{Index: 1}
	older.State = StateDLQ
	older.ReadySequence = Position{}
	older.DeliveryCount = 1
	older.DLQPosition = Position{Index: 3}
	v.tasks[older.ID] = older
	retentionPrune(t, v, CmdPruneTerminalReceipts, 0, 1, CodeApplied)
	if _, ok := v.tasks[older.ID]; !ok {
		t.Fatal("早期发布的 DLQ 被后来终态 watermark 清理")
	}
	if _, s, e := LookupAdminAction(v, "unknown"); e != nil || s != LookupNotFound {
		t.Fatal("未知对象的缺失被夸大为清理证明")
	}
}

func TestSelectPrunePrefixDoesNotSkipLongRetention(t *testing.T) {
	for _, kind := range []RetentionKind{RetentionTerminal, RetentionAudit, RetentionAction} {
		waitKind := WaitKind(kind)
		keys := []WaitKey{{Kind: waitKind, Sequence: 1, OriginPosition: Position{Index: 2}}, {Kind: waitKind, Sequence: 2, OriginPosition: Position{Index: 3}}}
		candidates := []RetentionCandidate{{Sequence: 1, Requirement: WaitRequirement{Key: keys[0], Duration: time.Hour}}, {Sequence: 2, Requirement: WaitRequirement{Key: keys[1], Duration: time.Minute}}}
		ready := WaitReadiness{OwnerGroupUID: "owner-a", SessionID: 2, Ready: keys[1:]}
		stream := StreamState{LastSequence: 2}
		if _, ok, e := SelectPrunePrefix("owner-a", 2, kind, stream, candidates, ready, 1024); e != nil || ok {
			t.Fatal("短保留记录跳过前缀阻塞项")
		}
		ready.Ready = keys
		if p, ok, e := SelectPrunePrefix("owner-a", 2, kind, stream, candidates, ready, 1024); e != nil || !ok || p.Through != 2 || p.ExpectedWatermark != 0 {
			t.Fatal("完整到期前缀没有被选择")
		}
		if p, ok, e := SelectPrunePrefix("owner-a", 2, kind, stream, candidates, ready, 1); e != nil || !ok || p.Through != 1 {
			t.Fatal("选择器忽略批次上限")
		}
		if _, _, e := SelectPrunePrefix("owner-a", 3, kind, stream, candidates, ready, 1); e == nil {
			t.Fatal("旧 session readiness 被接受")
		}
		bad := append([]RetentionCandidate(nil), candidates...)
		bad[1].Sequence = 3
		if _, _, e := SelectPrunePrefix("owner-a", 2, kind, stream, bad, ready, 2); e == nil {
			t.Fatal("稀疏候选被接受")
		}
		stream.PrunedThrough = 1
		stream.PrunedAt = Position{Index: 4}
		if p, ok, e := SelectPrunePrefix("owner-a", 2, kind, stream, candidates[1:], ready, 1); e != nil || !ok || p.Through != 2 || p.ExpectedWatermark != 1 {
			t.Fatal("清理后剩余前缀未选择")
		}
	}
}

func TestSelectRedriveEligibleUsesCurrentGenerationAndSession(t *testing.T) {
	q := testQueueState()
	task := validTestTask()
	task.State = StateDLQ
	task.ReadySequence = Position{}
	task.DeliveryCount = 1
	task.DLQPosition = Position{Index: 4}
	key := WaitKey{Kind: WaitRedriveCooldown, EntryID: task.ID, Generation: 0, OriginPosition: task.DLQPosition}
	ready := WaitReadiness{OwnerGroupUID: q.OwnerGroupUID, SessionID: 2, Ready: []WaitKey{key}}
	if cmd, ok, e := SelectRedriveEligible(q, task, ready, 2); e != nil || !ok || cmd.Kind != CmdMarkRedriveEligible || cmd.Generation != 0 || cmd.Eligible.ExpectedDLQPosition != task.DLQPosition {
		t.Fatal("首次 generation 冷却到期没有选择 Mark")
	}
	task.Generation = 1
	task.DLQPosition = Position{Index: 7}
	if _, ok, e := SelectRedriveEligible(q, task, ready, 2); e != nil || ok {
		t.Fatal("旧 DLQ readiness 作用到新 generation")
	}
	if _, _, e := SelectRedriveEligible(q, task, ready, 3); e == nil {
		t.Fatal("旧 session 被选择器接受")
	}
}

func TestRetentionPruneChecksCurrentIdentityBeforeMaintenance(t *testing.T) {
	for _, kind := range []CommandKind{CmdPruneTerminalReceipts, CmdPruneAuditRecords, CmdPruneAdminActions} {
		v := retentionFixture(t)
		v.queue.OwnerState = OwnerArchived
		ctx := ApplyContext{QueueUID: v.queue.QueueUID, PartitionUID: v.queue.PartitionUID, Position: Position{Index: 20}}
		cmd := Command{Kind: kind, QueueUID: "foreign-queue", PartitionUID: v.queue.PartitionUID, Prune: &PruneInput{Through: 1}}
		b, r, e, err := Reduce(v, cmd, ctx)
		if err != nil || r.Code != CodeQueueIDMismatch || !b.Empty() || !e.Empty() {
			t.Fatal("内部维护命令越过当前队列身份")
		}
	}
}

func TestRetentionActionCannotShortenFrozenAuditRetention(t *testing.T) {
	v := retentionFixture(t)
	r := v.actions["discard"]
	r.RetainFor = time.Nanosecond
	v.actions[r.ActionID] = r
	if _, _, err := LookupAdminActionSequence(v, 1); err == nil {
		t.Fatal("action 保留期与首次审计策略不一致仍可被清理")
	}
}

func TestRetentionDiscardRequiresManagementResultIdentity(t *testing.T) {
	v := retentionFixture(t)
	r := v.terminal[1]
	r.FirstResult.ActionID = ""
	r.FirstResult.AuditID = AuditID{}
	v.terminal[1] = r
	if _, _, err := LookupTerminal(v, 1); err == nil {
		t.Fatal("Discard 终态证明丢管理身份仍被接受")
	}
}

func TestRetentionStreamShapeValidation(t *testing.T) {
	for _, stream := range []StreamState{
		{PrunedThrough: 1},
		{LastSequence: 1, PrunedThrough: 1},
		{LastSequence: 1, PrunedAt: Position{Index: 2}},
	} {
		if stream.Validate() == nil {
			t.Fatal("损坏的保留计数器被接受")
		}
	}
	if (StreamState{LastSequence: 2, PrunedThrough: 1, PrunedAt: Position{Index: 3}}).Validate() != nil {
		t.Fatal("合法清理 watermark 被拒绝")
	}
}
