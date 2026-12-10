package queue

import (
	"math"
	"reflect"
	"testing"
	"time"
)

func adminTestCommand(f *reduceFixture, kind CommandKind, id ActionID) Command {
	task := f.view.tasks[f.id]
	cmd := Command{Kind: kind, QueueUID: f.view.queue.QueueUID, PartitionUID: f.id.PartitionUID, EntryID: f.id, Generation: task.Generation}
	input := AdminInput{ExpectedState: StateDLQ}
	if kind != CmdDiscard {
		input.NewPolicy = DefaultTaskPolicy(2)
	}
	input.Audit = AuditContext{OwnerGroupUID: f.view.queue.OwnerGroupUID, ActionID: id, Principal: "admin-test", Operation: kind, Target: AdminTarget{QueueUID: cmd.QueueUID, PartitionUID: cmd.PartitionUID, EntryID: cmd.EntryID, Generation: cmd.Generation, ExpectedState: StateDLQ}, Reason: "人工处理死信", Policy: DefaultAuditPolicy(1)}
	cmd.Admin = &input
	return cmd
}

func adminRun(t *testing.T, f *reduceFixture, cmd Command, want ResultCode) (Result, MutationBatch, Effects) {
	t.Helper()
	f.index++
	ctx := ApplyContext{QueueUID: f.view.queue.QueueUID, PartitionUID: f.view.queue.PartitionUID, Position: Position{Index: f.index}}
	before := f.view.clone()
	b, r, e, err := Reduce(f.view, cmd, ctx)
	if err != nil || r.Code != want {
		t.Fatalf("管理结果 got=%s want=%s err=%v", r.Code, want, err)
	}
	if !reflect.DeepEqual(before, f.view) {
		t.Fatal("管理 Reduce 修改只读视图")
	}
	if want != CodeApplied && (len(b.TaskWrites) != 0 || !e.Empty()) {
		t.Fatal("管理拒绝修改任务或产生意图")
	}
	if err := f.view.apply(b); err != nil {
		t.Fatalf("管理批原子应用失败：%v", err)
	}
	return r, b, e
}

func adminDLQ(t *testing.T) *reduceFixture {
	t.Helper()
	f := reduceFixtureNew(t, 11)
	token := TokenHash{1}
	f.claim(t, token)
	f.run(t, f.nack(CmdPermanentNACK, token, 1), CodeApplied)
	return f
}

func adminMark(t *testing.T, f *reduceFixture) (Result, MutationBatch, Effects) {
	t.Helper()
	cmd := f.command(CmdMarkRedriveEligible)
	cmd.Eligible = &MarkRedriveEligibleInput{ExpectedDLQPosition: f.view.tasks[f.id].DLQPosition}
	return f.run(t, cmd, CodeApplied)
}

func TestReduceDLQCooldown(t *testing.T) {
	for _, kind := range []CommandKind{CmdPermanentNACK, CmdExpire} {
		t.Run(string(kind), func(t *testing.T) {
			f := reduceFixtureNew(t, 1)
			token := TokenHash{1}
			f.claim(t, token)
			cmd := f.nack(kind, token, 1)
			if kind == CmdExpire {
				cmd = f.expire(token, 1)
			}
			r, _, e := f.run(t, cmd, CodeApplied)
			task := f.view.tasks[f.id]
			if task.DLQPosition != r.AppliedPosition || task.RedriveEligible || task.RedriveEligiblePosition != (Position{}) {
				t.Fatal("DLQ 来源或 eligibility 错误")
			}
			want := TimerEffect{Kind: TimerStartRedriveCooldown, EntryID: f.id, Generation: task.Generation, OriginPosition: r.AppliedPosition, Duration: task.Policy.RedriveCooldown}
			if len(e.Timers) != 2 || e.Timers[1] != want {
				t.Fatalf("DLQ 冷却完整意图错误：%+v", e.Timers)
			}
		})
	}
}

func TestAdminEligible(t *testing.T) {
	f := adminDLQ(t)
	task := f.view.tasks[f.id]
	r, _, e := adminMark(t, f)
	if !f.view.tasks[f.id].RedriveEligible || f.view.tasks[f.id].RedriveEligiblePosition != r.AppliedPosition || len(e.Timers) != 1 || e.Timers[0] != (TimerEffect{Kind: TimerCancelRedriveCooldown, EntryID: f.id, Generation: task.Generation, OriginPosition: task.DLQPosition}) {
		t.Fatal("Mark 没有绑定冷却来源")
	}
	cmd := f.command(CmdMarkRedriveEligible)
	cmd.Eligible = &MarkRedriveEligibleInput{ExpectedDLQPosition: task.DLQPosition}
	again, _, _ := f.run(t, cmd, CodeAlreadyApplied)
	if again.AppliedPosition != r.AppliedPosition {
		t.Fatal("Mark 重放丢首次位置")
	}
	cmd.Eligible.ExpectedDLQPosition.Index++
	f.run(t, cmd, CodeStaleFence)
}

func TestAdminRedriveHistoricalBeforeGeneration(t *testing.T) {
	f := adminDLQ(t)
	oldACK := f.ack(TokenHash{1})
	oldTask := f.view.tasks[f.id]
	adminMark(t, f)
	cmd := adminTestCommand(f, CmdRedrive, "a")
	cmd.Admin.NewPolicy.LeaseDuration = time.Minute
	first, b, e := adminRun(t, f, cmd, CodeApplied)
	task := f.view.tasks[f.id]
	if task.Generation != 1 || task.DeliveryCount != 0 || task.Policy != cmd.Admin.NewPolicy || task.Body != oldTask.Body || !reflect.DeepEqual(task.Metadata, oldTask.Metadata) || len(b.LeaseReceiptDeletes) != 1 || len(e.NotifyReady) != 1 || task.DLQPosition != (Position{}) || task.TerminalSequence != 0 || task.RetryGeneration != 0 {
		t.Fatal("Redrive 未完整重置 generation 或身份")
	}
	if _, ok := f.view.DispositionReceipt(f.id); ok {
		t.Fatal("Redrive 未删旧租约回执")
	}
	f.claim(t, TokenHash{2})
	before := f.view.clone()
	again, b, e := adminRun(t, f, cmd, CodeAlreadyApplied)
	first.Code = CodeAlreadyApplied
	if again != first || !b.Empty() || !e.Empty() || !reflect.DeepEqual(before, f.view) {
		t.Fatal("历史 action 被新 generation 阻断或改首次字段")
	}
	f.run(t, oldACK, CodeStaleFence)
}

func TestAdminConflictAndFirstRejection(t *testing.T) {
	f := adminDLQ(t)
	cmd := adminTestCommand(f, CmdRedrive, "a")
	first, b, _ := adminRun(t, f, cmd, CodeInvalidState)
	if len(b.AuditWrites) != 1 || len(b.AdminActionWrites) != 1 {
		t.Fatal("首次拒绝缺可靠审计和 action")
	}
	adminMark(t, f)
	again, b, _ := adminRun(t, f, cmd, CodeInvalidState)
	if again != first || !b.Empty() {
		t.Fatal("重试已拒绝 action 改写首次结论")
	}
	changed := cmd
	input := *cmd.Admin
	input.Audit.Reason = "另一个操作"
	changed.Admin = &input
	_, b, _ = adminRun(t, f, changed, CodeConflict)
	if len(b.AuditWrites) != 1 || len(b.AdminActionWrites) != 0 {
		t.Fatal("冲突覆盖首次 action")
	}
	adminRun(t, f, adminTestCommand(f, CmdRedrive, "b"), CodeApplied)
}

func TestAdminDiscardAtomicTerminal(t *testing.T) {
	f := adminDLQ(t)
	task := f.view.tasks[f.id]
	first, b, e := adminRun(t, f, adminTestCommand(f, CmdDiscard, "discard"), CodeApplied)
	if len(b.TerminalWrites) != 1 || len(b.AuditWrites) != 1 || len(b.AdminActionWrites) != 1 || b.RetentionWrite == nil || len(e.Timers) != 1 {
		t.Fatal("Discard 三流或冷却取消缺失")
	}
	terminal := b.TerminalWrites[0]
	next := f.view.tasks[f.id]
	if next.State != StateDiscarded || next.Generation != task.Generation || next.Policy != task.Policy || next.DeliveryCount != task.DeliveryCount || next.TerminalSequence != terminal.Sequence || terminal.FirstResult != first || terminal.SourcePosition != first.AppliedPosition || terminal.RetainFor != task.Policy.TerminalResultRetention {
		t.Fatal("Discard 终态证明错误")
	}
}

func TestAdminModesAndGenerationOverflow(t *testing.T) {
	for _, mode := range []QueueMode{ModeActive, ModePausedPublish, ModePausedClaim, ModePausedAll, ModeDraining, ModeCreating, ModeDeleted} {
		for _, kind := range []CommandKind{CmdRedrive, CmdForceRedrive, CmdDiscard} {
			t.Run(string(mode)+string(kind), func(t *testing.T) {
				f := adminDLQ(t)
				adminMark(t, f)
				f.view.queue.Fence.Mode = mode
				want := CodeApplied
				if mode == ModeCreating || mode == ModePausedAll && kind != CmdDiscard {
					want = CodeInvalidState
				}
				if mode == ModeDeleted {
					want = CodeQueueDeleted
				}
				_, b, _ := adminRun(t, f, adminTestCommand(f, kind, "a"), want)
				if len(b.AuditWrites) != 1 || len(b.AdminActionWrites) != 1 {
					t.Fatal("模式拒绝未保存可靠记录")
				}
			})
		}
	}
	f := adminDLQ(t)
	task := f.view.tasks[f.id]
	task.Generation = math.MaxUint64
	f.view.tasks[f.id] = task
	receipt := f.view.disposition[f.id]
	receipt.Generation = task.Generation
	receipt.FirstResult.Generation = task.Generation
	semantic := f.nack(CmdPermanentNACK, receipt.TokenHash, receipt.FromRevision)
	semantic.QueueUID = f.view.queue.QueueUID
	semantic.PartitionUID = f.view.queue.PartitionUID
	receipt.Fingerprint, _ = NackFingerprint(semantic)
	f.view.disposition[f.id] = receipt
	adminRun(t, f, adminTestCommand(f, CmdForceRedrive, "overflow"), CodeConflict)
}

func TestAdminReliableBoundaryRejections(t *testing.T) {
	for _, boundary := range []string{"queue", "partition", "missing", "stale", "archived", "owner"} {
		t.Run(boundary, func(t *testing.T) {
			f := adminDLQ(t)
			cmd := adminTestCommand(f, CmdForceRedrive, "boundary")
			want := CodeInvalidState
			switch boundary {
			case "queue":
				cmd.QueueUID = "other"
				cmd.Admin.Audit.Target.QueueUID = cmd.QueueUID
				want = CodeQueueIDMismatch
			case "partition":
				cmd.PartitionUID = "other"
				cmd.EntryID.PartitionUID = cmd.PartitionUID
				cmd.Admin.Audit.Target.PartitionUID = cmd.PartitionUID
				cmd.Admin.Audit.Target.EntryID = cmd.EntryID
				want = CodeQueueIDMismatch
			case "missing":
				cmd.EntryID.Position.Index = 100
				cmd.Admin.Audit.Target.EntryID = cmd.EntryID
				want = CodeNotFound
			case "stale":
				cmd.Generation++
				cmd.Admin.Audit.Target.Generation++
				want = CodeStaleFence
			case "archived":
				f.view.queue.OwnerState = OwnerArchived
				want = CodeQueueDeleted
			case "owner":
				cmd.Admin.Audit.OwnerGroupUID = "other-owner"
			}
			if boundary == "owner" {
				reduceAssertDamagedView(t, f, cmd)
				return
			}
			first, b, _ := adminRun(t, f, cmd, want)
			if len(b.AuditWrites) != 1 || len(b.AdminActionWrites) != 1 || first.AppliedPosition.Index == 0 || first.ActionID != cmd.Admin.Audit.ActionID {
				t.Fatal("边界拒绝缺首次可靠记录")
			}
			second, b, _ := adminRun(t, f, cmd, want)
			if !b.Empty() {
				t.Fatal("相同已拒绝管理 action 重复审计")
			}
			if boundary != "queue" && boundary != "partition" && boundary != "archived" && second != first {
				t.Fatal("允许作用域中的历史拒绝丢首次字段")
			}
		})
	}
}

func TestAdminZeroCooldownStillNeedsMark(t *testing.T) {
	f := adminDLQ(t)
	task := f.view.tasks[f.id]
	task.Policy.RedriveCooldown = 0
	f.view.tasks[f.id] = task
	adminRun(t, f, adminTestCommand(f, CmdRedrive, "before"), CodeInvalidState)
	adminMark(t, f)
	adminRun(t, f, adminTestCommand(f, CmdRedrive, "after"), CodeApplied)
}

func TestAdminACKCreatesTerminalProof(t *testing.T) {
	f := reduceFixtureNew(t, 11)
	token := TokenHash{8}
	f.claim(t, token)
	r, b, _ := f.run(t, f.ack(token), CodeApplied)
	if len(b.TerminalWrites) != 1 || b.RetentionWrite == nil || b.RetentionWrite.Terminal.LastSequence != 1 || b.RetentionWrite.Audit.LastSequence != 0 || b.RetentionWrite.Action.LastSequence != 0 {
		t.Fatal("ACK 没有独立终态流")
	}
	proof := b.TerminalWrites[0]
	if proof.FirstResult != r || proof.State != StateCompleted || proof.SourcePosition != r.AppliedPosition || f.view.tasks[f.id].TerminalSequence != proof.Sequence {
		t.Fatal("ACK 终态关联错误")
	}
}

func TestAdminHistoryPresentationPolicyAndBoundaries(t *testing.T) {
	for _, boundary := range []string{"paused", "deleted", "archived"} {
		t.Run(boundary, func(t *testing.T) {
			f := adminDLQ(t)
			cmd := adminTestCommand(f, CmdForceRedrive, "a")
			first, _, _ := adminRun(t, f, cmd, CodeApplied)
			input := *cmd.Admin
			input.NewPolicy = DefaultTaskPolicy(3)
			input.Audit.Policy = DefaultAuditPolicy(2)
			input.Audit.Policy.RetainFor = time.Hour
			input.Audit.RequestID, input.Audit.Source, input.Audit.ObservedWallTime = "retry", "cli", "展示时间"
			cmd.Admin = &input
			want := CodeAlreadyApplied
			if boundary == "paused" {
				f.view.queue.Fence.Mode = ModePausedAll
			} else if boundary == "deleted" {
				f.view.queue.Fence.Mode = ModeDeleted
				want = CodeQueueDeleted
			} else {
				f.view.queue.OwnerState = OwnerArchived
				want = CodeQueueDeleted
			}
			before := f.view.clone()
			again, b, _ := adminRun(t, f, cmd, want)
			if !b.Empty() || !reflect.DeepEqual(before, f.view) {
				t.Fatal("历史边界重试生成记录")
			}
			if boundary == "paused" {
				first.Code = CodeAlreadyApplied
				if again != first {
					t.Fatal("展示/服务器策略变化破坏历史字段")
				}
			}
		})
	}
}

func TestAdminHistorySurvivesIndependentTerminalAndAuditPrune(t *testing.T) {
	f := adminDLQ(t)
	cmd := adminTestCommand(f, CmdDiscard, "retain")
	first, _, _ := adminRun(t, f, cmd, CodeApplied)
	terminal := f.command(CmdPruneTerminalReceipts)
	terminal.EntryID, terminal.Generation = EntryID{}, 0
	terminal.Prune = &PruneInput{Through: 1}
	f.run(t, terminal, CodeApplied)
	first.Code = CodeAlreadyApplied
	for phase := 0; phase < 2; phase++ {
		again, b, e := adminRun(t, f, cmd, CodeAlreadyApplied)
		if again != first || !b.Empty() || !e.Empty() {
			t.Fatal("目标或审计独立清理破坏活动组首次 action")
		}
		if phase == 0 {
			audit := terminal
			audit.Kind = CmdPruneAuditRecords
			f.run(t, audit, CodeApplied)
		}
	}
	if _, ok := f.view.Task(f.id); ok {
		t.Fatal("终态 task 未删除")
	}
}

func TestAdminAuditAndEventsExcludeMessageAndLeaseSecrets(t *testing.T) {
	f := adminDLQ(t)
	cmd := adminTestCommand(f, CmdDiscard, "audit-safe")
	_, batch, effects := adminRun(t, f, cmd, CodeApplied)
	for _, recordType := range []reflect.Type{reflect.TypeOf(AuditRecord{}), reflect.TypeOf(AuditContext{}), reflect.TypeOf(AdminActionReceipt{}), reflect.TypeOf(Result{}), reflect.TypeOf(TransitionEvent{})} {
		for i := 0; i < recordType.NumField(); i++ {
			name := recordType.Field(i).Name
			if name == "Body" || name == "Headers" || name == "TokenHash" || name == "ActiveTokenHash" || name == "LateAckTokenHash" {
				t.Fatalf("权威证据结构暴露敏感字段 %s", name)
			}
		}
	}
	if len(batch.AuditWrites) != 1 || len(effects.Events) != 1 {
		t.Fatal("缺少实际转换审计和安全事件")
	}
}

func TestAdminAllOldGenerationCommandsStale(t *testing.T) {
	f := adminDLQ(t)
	old := []Command{f.ack(TokenHash{1}), f.nack(CmdRetryableNACK, TokenHash{1}, 1), f.nack(CmdPermanentNACK, TokenHash{1}, 1), f.expire(TokenHash{1}, 1)}
	mark := f.command(CmdMarkRedriveEligible)
	mark.Eligible = &MarkRedriveEligibleInput{ExpectedDLQPosition: f.view.tasks[f.id].DLQPosition}
	old = append(old, mark)
	adminRun(t, f, adminTestCommand(f, CmdForceRedrive, "a"), CodeApplied)
	f.claim(t, TokenHash{2})
	for _, cmd := range old {
		f.run(t, cmd, CodeStaleFence)
	}
}

func TestAdminProofDamageFailsAtomically(t *testing.T) {
	for _, damage := range []string{"missing-audit", "action-index", "action-position", "terminal", "orphan-task"} {
		t.Run(damage, func(t *testing.T) {
			f := adminDLQ(t)
			cmd := adminTestCommand(f, CmdDiscard, "a")
			adminRun(t, f, cmd, CodeApplied)
			if damage == "terminal" {
				delete(f.view.terminal, f.view.tasks[f.id].TerminalSequence)
				cmd = adminTestCommand(f, CmdDiscard, "new")
			} else if damage == "orphan-task" {
				delete(f.view.tasks, f.id)
				cmd = adminTestCommand(f, CmdDiscard, "new")
			} else {
				receipt := f.view.actions["a"]
				switch damage {
				case "missing-audit":
					delete(f.view.audit, receipt.AuditSequence)
				case "action-index":
					delete(f.view.actionSequences, receipt.Sequence)
				case "action-position":
					receipt.FirstResult.AppliedPosition.Index++
					f.view.actions["a"] = receipt
				}
			}
			reduceAssertDamagedView(t, f, cmd)
		})
	}
}

func TestAdminRetentionExhaustionReturnsZeroBatch(t *testing.T) {
	for _, kind := range []RetentionKind{RetentionTerminal, RetentionAudit, RetentionAction} {
		t.Run(string(kind), func(t *testing.T) {
			f := adminDLQ(t)
			switch kind {
			case RetentionTerminal:
				f.view.retention.Terminal.LastSequence = RetentionSequence(math.MaxUint64)
			case RetentionAudit:
				f.view.retention.Audit.LastSequence = RetentionSequence(math.MaxUint64)
			case RetentionAction:
				f.view.retention.Action.LastSequence = RetentionSequence(math.MaxUint64)
			}
			reduceAssertDamagedView(t, f, adminTestCommand(f, CmdDiscard, "a"))
		})
	}
	f := reduceFixtureNew(t, 11)
	f.claim(t, TokenHash{1})
	f.view.retention.Terminal.LastSequence = RetentionSequence(math.MaxUint64)
	reduceAssertDamagedView(t, f, f.ack(TokenHash{1}))
}

func TestAdminMarkModesAndSources(t *testing.T) {
	for _, mode := range []QueueMode{ModeActive, ModePausedPublish, ModePausedClaim, ModePausedAll, ModeDraining, ModeCreating, ModeDeleted} {
		t.Run(string(mode), func(t *testing.T) {
			f := adminDLQ(t)
			f.view.queue.Fence.Mode = mode
			cmd := f.command(CmdMarkRedriveEligible)
			cmd.Eligible = &MarkRedriveEligibleInput{ExpectedDLQPosition: f.view.tasks[f.id].DLQPosition}
			want := CodeApplied
			if mode == ModeCreating {
				want = CodeInvalidState
			}
			if mode == ModeDeleted {
				want = CodeQueueDeleted
			}
			f.run(t, cmd, want)
		})
	}
}

func TestAdminFingerprintConflictsNeverReplaceFirstAction(t *testing.T) {
	for _, change := range []string{"principal", "reason", "kind", "entry", "generation"} {
		t.Run(change, func(t *testing.T) {
			f := adminDLQ(t)
			cmd := adminTestCommand(f, CmdForceRedrive, "a")
			adminRun(t, f, cmd, CodeApplied)
			first := f.view.actions["a"]
			input := *cmd.Admin
			cmd.Admin = &input
			switch change {
			case "principal":
				input.Audit.Principal = "different-admin"
			case "reason":
				input.Audit.Reason = "新的理由"
			case "kind":
				cmd.Kind = CmdRedrive
				input.Audit.Operation = cmd.Kind
			case "entry":
				cmd.EntryID.Position.Index = 100
				input.Audit.Target.EntryID = cmd.EntryID
			case "generation":
				cmd.Generation++
				input.Audit.Target.Generation = cmd.Generation
			}
			_, b, _ := adminRun(t, f, cmd, CodeConflict)
			if len(b.AuditWrites) != 1 || len(b.AdminActionWrites) != 0 || f.view.actions["a"] != first {
				t.Fatal("语义冲突覆盖首次 action 或未生成审计")
			}
		})
	}
}

func TestAdminRedriveClearsAllPriorLeaseState(t *testing.T) {
	f := reduceFixtureNew(t, 11)
	f.claim(t, TokenHash{1})
	f.run(t, f.renew(TokenHash{1}, 1), CodeApplied)
	f.run(t, f.nack(CmdRetryableNACK, TokenHash{1}, 2), CodeApplied)
	f.ready(t)
	f.claim(t, TokenHash{2})
	f.run(t, f.nack(CmdPermanentNACK, TokenHash{2}, 1), CodeApplied)
	old := f.view.tasks[f.id]
	if old.RetryGeneration == 0 {
		t.Fatal("反例没有历史 retry generation")
	}
	cmd := adminTestCommand(f, CmdForceRedrive, "fresh")
	_, b, e := adminRun(t, f, cmd, CodeApplied)
	task := f.view.tasks[f.id]
	if task.HasActiveToken || task.ActiveTokenHash != (TokenHash{}) || task.HasLateAckToken || task.LateAckTokenHash != (TokenHash{}) || task.LeaseRevision != 0 || task.LeaseDuration != 0 || task.RetryGeneration != 0 || task.RetryDelay != 0 || task.DLQPosition != (Position{}) || task.RedriveEligible || task.RedriveEligiblePosition != (Position{}) || task.TerminalSequence != 0 {
		t.Fatal("Redrive 残留前一代字段")
	}
	if _, ok := f.view.RenewReceipt(f.id); ok {
		t.Fatal("Redrive 残留 Renew 回执")
	}
	if _, ok := f.view.CompletionReceipt(f.id); ok {
		t.Fatal("Redrive 残留 Completion 回执")
	}
	if _, ok := f.view.DispositionReceipt(f.id); ok {
		t.Fatal("Redrive 残留 Disposition 回执")
	}
	if len(b.LeaseReceiptDeletes) != 1 || len(e.Timers) != 1 || e.Timers[0] != (TimerEffect{Kind: TimerCancelRedriveCooldown, EntryID: f.id, Generation: old.Generation, OriginPosition: old.DLQPosition}) {
		t.Fatal("Redrive 清理和来源冷却取消没有原子生成")
	}
}

func TestAdminForceDoesNotBypassStateOrGeneration(t *testing.T) {
	for _, state := range []string{"available", "completed", "stale"} {
		t.Run(state, func(t *testing.T) {
			f := reduceFixtureNew(t, 11)
			if state == "completed" {
				f.claim(t, TokenHash{1})
				f.run(t, f.ack(TokenHash{1}), CodeApplied)
			}
			if state == "stale" {
				f.claim(t, TokenHash{1})
				f.run(t, f.nack(CmdPermanentNACK, TokenHash{1}, 1), CodeApplied)
			}
			cmd := adminTestCommand(f, CmdForceRedrive, "force")
			want := CodeInvalidState
			if state == "stale" {
				cmd.Generation++
				cmd.Admin.Audit.Target.Generation = cmd.Generation
				want = CodeStaleFence
			}
			_, b, _ := adminRun(t, f, cmd, want)
			if len(b.AuditWrites) != 1 || len(b.AdminActionWrites) != 1 {
				t.Fatal("强制管理前置条件拒绝缺审计")
			}
		})
	}
}
