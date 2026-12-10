package queue

import (
	"errors"
	"reflect"
	"testing"
	"time"
)

func TestTestViewReadAndClonePreventAliases(t *testing.T) {
	view := newTestView(testQueueState())
	task := validTestTask()
	view.tasks[task.ID] = task
	fromRead, ok := view.Task(task.ID)
	if !ok {
		t.Fatal("expected task")
	}
	fromRead.Metadata.Headers[0].Value = "changed"
	if view.tasks[task.ID].Metadata.Headers[0].Value != "value" {
		t.Fatal("Task getter exposed stored headers")
	}

	clone := view.clone()
	clone.tasks[task.ID].Metadata.Headers[0].Value = "clone"
	if view.tasks[task.ID].Metadata.Headers[0].Value != "value" {
		t.Fatal("clone shares task headers with source")
	}
	clone.queue.Fence.Epoch++
	if view.queue.Fence.Epoch == clone.queue.Fence.Epoch {
		t.Fatal("clone shares queue state")
	}
}

func TestTestViewApplyIsAtomicAndCopiesWrites(t *testing.T) {
	view := newTestView(testQueueState())
	first := validTestTask()
	foreign := validTestTask()
	foreign.ID.Position = Position{Index: 9}
	foreign.QueueUID = "queue-other"
	if err := view.apply(MutationBatch{TaskWrites: []TaskRecord{first, foreign}}); err == nil {
		t.Fatal("foreign queue task write accepted")
	}
	if len(view.tasks) != 0 {
		t.Fatal("failed batch partially changed the view")
	}

	if err := view.apply(MutationBatch{TaskWrites: []TaskRecord{first}}); err != nil {
		t.Fatalf("valid write: %v", err)
	}
	first.Metadata.Headers[0].Value = "caller changed"
	stored := view.tasks[first.ID]
	if stored.Metadata.Headers[0].Value != "value" {
		t.Fatal("apply retained caller-owned header slice")
	}
}

func TestTestViewApplyRejectsDuplicateTargetsWithoutMutation(t *testing.T) {
	view := newTestView(testQueueState())
	task := validTestTask()
	second := task.Clone()
	second.Metadata.MessageID = "other"
	if err := view.apply(MutationBatch{TaskWrites: []TaskRecord{task, second}}); err == nil {
		t.Fatal("duplicate task targets accepted")
	}
	if len(view.tasks) != 0 {
		t.Fatal("duplicate batch partially changed the view")
	}
}

func TestTestViewApplyReceiptMustMatchTaskAndFirstResult(t *testing.T) {
	view := newTestView(testQueueState())
	task := validTestTask()
	task.State, task.ReadySequence, task.DeliveryCount, task.TerminalSequence = StateCompleted, Position{}, 1, 1
	result := Result{Code: CodeApplied, EntryID: task.ID, Generation: task.Generation, DeliveryCount: 1, AppliedPosition: Position{Index: 10}}
	receipt := CompletionReceipt{EntryID: task.ID, Generation: task.Generation, TokenHash: TokenHash{1}, FirstResult: result}
	terminal := TerminalReceipt{OwnerGroupUID: view.queue.OwnerGroupUID, Sequence: 1, EntryID: task.ID, Generation: task.Generation, State: StateCompleted, SourcePosition: result.AppliedPosition, RetainFor: task.Policy.TerminalResultRetention, FirstResult: result}
	retention := view.retention
	retention.Terminal.LastSequence = 1
	if err := view.apply(MutationBatch{CompletionReceiptWrites: []CompletionReceipt{receipt}}); err == nil {
		t.Fatal("receipt without a task was accepted")
	}
	if len(view.completion) != 0 {
		t.Fatal("orphan receipt partially applied")
	}

	if err := view.apply(MutationBatch{TaskWrites: []TaskRecord{task}, CompletionReceiptWrites: []CompletionReceipt{receipt}, RetentionWrite: &retention, TerminalWrites: []TerminalReceipt{terminal}}); err != nil {
		t.Fatalf("matching atomic task and receipt: %v", err)
	}
	got, ok := view.CompletionReceipt(task.ID)
	if !ok || got.FirstResult != result {
		t.Fatal("completion receipt was not stored as supplied")
	}
	if len(view.renew) != 0 || len(view.disposition) != 0 {
		t.Fatal("normal apply manufactured absent receipts")
	}

	bad := receipt
	bad.FirstResult.Generation++
	if err := view.apply(MutationBatch{CompletionReceiptWrites: []CompletionReceipt{bad}}); err == nil {
		t.Fatal("inconsistent first result was accepted")
	}

	disposition := DispositionReceipt{EntryID: task.ID, Generation: task.Generation, TokenHash: TokenHash{1}, FromRevision: 1, Kind: CmdExpire, FirstResult: result}
	if err := view.apply(MutationBatch{DispositionReceiptWrites: []DispositionReceipt{disposition}}); err == nil {
		t.Fatal("Expire is not a valid DispositionReceipt kind")
	}
	if len(view.disposition) != 0 {
		t.Fatal("invalid DispositionReceipt partially changed the view")
	}
}

func TestTestViewApplyValidatesFenceBeforeCommit(t *testing.T) {
	view := newTestView(testQueueState())
	bad := QueueFence{Epoch: 0, Mode: ModeDeleted, Position: Position{Index: 2}}
	if err := view.apply(MutationBatch{FenceWrite: &bad}); err == nil {
		t.Fatal("invalid fence accepted")
	}
	if view.queue.Fence.Epoch != 1 || view.queue.Fence.Mode != ModeActive {
		t.Fatal("invalid fence changed queue state")
	}
	good := QueueFence{Epoch: 2, Mode: ModePausedAll, Position: Position{Index: 3}}
	if err := view.apply(MutationBatch{FenceWrite: &good}); err != nil {
		t.Fatalf("valid fence: %v", err)
	}
	if view.queue.Fence != good {
		t.Fatal("valid fence not applied")
	}
}

func TestTestViewRetentionReadsAreCopiedAndIndexesStayLinked(t *testing.T) {
	view := newTestView(testQueueState())
	ctx, id, result := testAuditFixture()
	audit := AuditRecord{ID: result.AuditID, Sequence: 1, Context: ctx, TargetFound: false, Result: result}
	action := AdminActionReceipt{OwnerGroupUID: ctx.OwnerGroupUID, ActionID: ctx.ActionID, Sequence: 1, Fingerprint: [32]byte{1}, AuditID: audit.ID, AuditSequence: 1, RetainFor: time.Hour, FirstResult: result}
	action.RetainFor = ctx.Policy.RetainFor
	action.Fingerprint, _ = AdminFingerprint(Command{Kind: ctx.Operation, QueueUID: ctx.Target.QueueUID, PartitionUID: ctx.Target.PartitionUID, EntryID: ctx.Target.EntryID, Generation: ctx.Target.Generation, Admin: &AdminInput{ExpectedState: StateDLQ, NewPolicy: DefaultTaskPolicy(1), Audit: ctx}})
	retention := view.retention
	retention.Audit.LastSequence = 1
	retention.Action.LastSequence = 1
	if err := view.apply(MutationBatch{RetentionWrite: &retention, AuditWrites: []AuditRecord{audit}, AdminActionWrites: []AdminActionReceipt{action}}); err != nil {
		t.Fatalf("合法的审计和 action 原子写入失败：%v", err)
	}
	gotAudit, ok := view.AuditRecord(1)
	if !ok || gotAudit.ID != audit.ID {
		t.Fatal("AuditRecord getter 未读取记录")
	}
	gotAction, ok := view.AdminActionBySequence(1)
	if !ok || gotAction.ActionID != ctx.ActionID {
		t.Fatal("AdminActionBySequence getter 未读取双索引记录")
	}
	gotAction, ok = view.AdminAction(ctx.ActionID)
	if !ok || gotAction.Sequence != 1 {
		t.Fatal("AdminAction getter 未读取记录")
	}
	cloned := view.clone()
	cloned.actionSequences[1] = "corrupted"
	if view.actionSequences[1] != ctx.ActionID {
		t.Fatal("clone 与 action 双索引共享 map")
	}
	if id.Position.Index == 0 {
		t.Fatal("测试目标必须有效")
	}
}

func TestTestViewRejectsWholeRetentionBatchWhenTerminalProofInvalid(t *testing.T) {
	view := newTestView(testQueueState())
	ctx, id, result := testAuditFixture()
	audit := AuditRecord{ID: result.AuditID, Sequence: 1, Context: ctx, TargetFound: false, Result: result}
	terminalResult := Result{Code: CodeApplied, EntryID: id, Generation: 1, DeliveryCount: 1, AppliedPosition: Position{Index: 12}}
	terminal := TerminalReceipt{OwnerGroupUID: "owner-a", Sequence: 1, EntryID: id, Generation: 1, State: StateCompleted, SourcePosition: Position{Index: 12}, RetainFor: time.Hour, FirstResult: terminalResult}
	retention := view.retention
	retention.Audit.LastSequence, retention.Terminal.LastSequence = 1, 1
	if err := view.apply(MutationBatch{RetentionWrite: &retention, AuditWrites: []AuditRecord{audit}, TerminalWrites: []TerminalReceipt{terminal}}); err == nil {
		t.Fatal("没有匹配 task proof 的 TerminalWrite 被接受")
	}
	if len(view.audit) != 0 || len(view.terminal) != 0 || view.retention != (RetentionState{OwnerGroupUID: "owner-a"}) {
		t.Fatal("候选批次失败后部分写入了 audit、terminal 或计数器")
	}
}

func TestTestViewRejectsDuplicateAndMissingDeleteTargets(t *testing.T) {
	view := newTestView(testQueueState())
	id := EntryID{PartitionUID: "partition-a", Position: Position{Index: 2}}
	if err := view.apply(MutationBatch{LeaseReceiptDeletes: []EntryID{id, id}}); err == nil {
		t.Fatal("重复租约回执删除目标通过校验")
	}
	if err := view.apply(MutationBatch{TaskDeletes: []EntryID{id}}); err == nil {
		t.Fatal("不存在的 TaskDeletes 目标通过校验")
	}
	if len(view.tasks) != 0 {
		t.Fatal("非法删除部分改变任务表")
	}
}

func TestTestViewRejectsOrphanTerminal(t *testing.T) {
	v := retentionFixture(t)
	before := v.clone()
	id := v.terminal[1].EntryID
	if err := v.apply(MutationBatch{TaskDeletes: []EntryID{id}}); err == nil {
		t.Fatal("终态回执变成孤儿却通过整批校验")
	}
	if !reflect.DeepEqual(v, before) {
		t.Fatal("非法删除改变视图")
	}
}
func TestTestViewRejectsCounterRegression(t *testing.T) {
	v := retentionFixture(t)
	v.actions = make(map[ActionID]AdminActionReceipt)
	v.actionSequences = make(map[RetentionSequence]ActionID)
	v.retention.Action = StreamState{}
	state := v.retention
	state.Audit.LastSequence = 0
	if err := v.apply(MutationBatch{RetentionWrite: &state, AuditDeletes: []RetentionSequence{1}}); err == nil {
		t.Fatal("计数器回退被接受")
	}
}
func TestTestViewDenseExhaustedEmptyStream(t *testing.T) {
	if err := validateDense(StreamState{LastSequence: ^RetentionSequence(0), PrunedThrough: ^RetentionSequence(0), PrunedAt: Position{Index: 9}}, 0, func(RetentionSequence) bool { return false }); err != nil {
		t.Fatal("最大值已全部清理的空流被误判损坏")
	}
}

func testAuditFixture() (AuditContext, EntryID, Result) {
	id := EntryID{PartitionUID: "partition-a", Position: Position{Index: 3}}
	ctx := AuditContext{OwnerGroupUID: "owner-a", ActionID: "action-a", Principal: "admin", Operation: CmdRedrive, Target: AdminTarget{QueueUID: "queue-a", PartitionUID: "partition-a", EntryID: id, ExpectedState: StateDLQ}, Reason: "处理死信", Policy: DefaultAuditPolicy(1)}
	auditID := AuditID{OwnerGroupUID: "owner-a", Position: Position{Index: 12}}
	result := Result{Code: CodeConflict, EntryID: id, AppliedPosition: auditID.Position, ActionID: ctx.ActionID, AuditID: auditID}
	return ctx, id, result
}

func TestEmptyAndApplyContextValidation(t *testing.T) {
	if !(MutationBatch{}).Empty() || (MutationBatch{TaskWrites: []TaskRecord{}}).Empty() == false {
		t.Fatal("empty MutationBatch detection is inconsistent")
	}
	if !(Effects{}).Empty() || (Effects{NotifyReady: []EntryID{}}).Empty() == false {
		t.Fatal("empty Effects detection is inconsistent")
	}
	valid := ApplyContext{QueueUID: "queue-a", PartitionUID: "partition-a", Position: Position{Index: 1}}
	if err := valid.Validate(); err != nil {
		t.Fatalf("valid apply context: %v", err)
	}
	invalid := valid
	invalid.Position = Position{}
	if err := invalid.Validate(); err == nil {
		t.Fatal("zero apply position accepted")
	}
}

func testQueueState() QueueState {
	return QueueState{QueueUID: "queue-a", PartitionUID: "partition-a", OwnerGroupUID: "owner-a", Fence: QueueFence{Epoch: 1, Mode: ModeActive, Position: Position{Index: 1}}, OwnerState: OwnerActive}
}

func validTestTask() TaskRecord {
	return TaskRecord{QueueUID: "queue-a", ID: EntryID{PartitionUID: "partition-a", Position: Position{Index: 2}}, Metadata: EnvelopeMetadata{MessageID: "message", Headers: []Header{{Key: "a", Value: "value"}}}, State: StateAvailable, Policy: DefaultTaskPolicy(1), ReadySequence: Position{Index: 2}}
}

type testView struct {
	queue           QueueState
	tasks           map[EntryID]TaskRecord
	renew           map[EntryID]RenewReceipt
	completion      map[EntryID]CompletionReceipt
	disposition     map[EntryID]DispositionReceipt
	retention       RetentionState
	terminal        map[RetentionSequence]TerminalReceipt
	audit           map[RetentionSequence]AuditRecord
	actions         map[ActionID]AdminActionReceipt
	actionSequences map[RetentionSequence]ActionID
}

func newTestView(state QueueState) *testView {
	return &testView{queue: state, tasks: make(map[EntryID]TaskRecord), renew: make(map[EntryID]RenewReceipt), completion: make(map[EntryID]CompletionReceipt), disposition: make(map[EntryID]DispositionReceipt), retention: RetentionState{OwnerGroupUID: state.OwnerGroupUID}, terminal: make(map[RetentionSequence]TerminalReceipt), audit: make(map[RetentionSequence]AuditRecord), actions: make(map[ActionID]AdminActionReceipt), actionSequences: make(map[RetentionSequence]ActionID)}
}
func (v *testView) Queue() QueueState { return v.queue }
func (v *testView) Task(id EntryID) (TaskRecord, bool) {
	task, ok := v.tasks[id]
	return task.Clone(), ok
}
func (v *testView) RenewReceipt(id EntryID) (RenewReceipt, bool) {
	receipt, ok := v.renew[id]
	return receipt, ok
}
func (v *testView) CompletionReceipt(id EntryID) (CompletionReceipt, bool) {
	receipt, ok := v.completion[id]
	return receipt, ok
}
func (v *testView) DispositionReceipt(id EntryID) (DispositionReceipt, bool) {
	receipt, ok := v.disposition[id]
	return receipt, ok
}
func (v *testView) Retention() RetentionState { return v.retention }
func (v *testView) TerminalReceipt(sequence RetentionSequence) (TerminalReceipt, bool) {
	receipt, ok := v.terminal[sequence]
	return receipt, ok
}
func (v *testView) AuditRecord(sequence RetentionSequence) (AuditRecord, bool) {
	record, ok := v.audit[sequence]
	return record, ok
}
func (v *testView) AdminAction(id ActionID) (AdminActionReceipt, bool) {
	receipt, ok := v.actions[id]
	return receipt, ok
}
func (v *testView) AdminActionBySequence(sequence RetentionSequence) (AdminActionReceipt, bool) {
	id, ok := v.actionSequences[sequence]
	if !ok {
		return AdminActionReceipt{}, false
	}
	receipt, ok := v.actions[id]
	return receipt, ok
}
func (v *testView) clone() *testView {
	cloned := newTestView(v.queue)
	for id, task := range v.tasks {
		cloned.tasks[id] = task.Clone()
	}
	for id, receipt := range v.renew {
		cloned.renew[id] = receipt
	}
	for id, receipt := range v.completion {
		cloned.completion[id] = receipt
	}
	for id, receipt := range v.disposition {
		cloned.disposition[id] = receipt
	}
	cloned.retention = v.retention
	for sequence, receipt := range v.terminal {
		cloned.terminal[sequence] = receipt
	}
	for sequence, record := range v.audit {
		cloned.audit[sequence] = record
	}
	for id, receipt := range v.actions {
		cloned.actions[id] = receipt
	}
	for sequence, id := range v.actionSequences {
		cloned.actionSequences[sequence] = id
	}
	return cloned
}

func (v *testView) apply(batch MutationBatch) error {
	if err := v.validateBatch(batch); err != nil {
		return err
	}
	cloned := v.clone()
	if batch.RetentionWrite != nil {
		cloned.retention = *batch.RetentionWrite
	}
	if batch.FenceWrite != nil {
		cloned.queue.Fence = *batch.FenceWrite
	}
	for _, task := range batch.TaskWrites {
		cloned.tasks[task.ID] = task.Clone()
	}
	for _, receipt := range batch.RenewReceiptWrites {
		cloned.renew[receipt.EntryID] = receipt
	}
	for _, receipt := range batch.CompletionReceiptWrites {
		cloned.completion[receipt.EntryID] = receipt
	}
	for _, receipt := range batch.DispositionReceiptWrites {
		cloned.disposition[receipt.EntryID] = receipt
	}
	for _, receipt := range batch.TerminalWrites {
		cloned.terminal[receipt.Sequence] = receipt
	}
	for _, record := range batch.AuditWrites {
		cloned.audit[record.Sequence] = record
	}
	for _, receipt := range batch.AdminActionWrites {
		cloned.actions[receipt.ActionID] = receipt
		cloned.actionSequences[receipt.Sequence] = receipt.ActionID
	}
	for _, id := range batch.TaskDeletes {
		delete(cloned.tasks, id)
	}
	for _, id := range batch.LeaseReceiptDeletes {
		delete(cloned.renew, id)
		delete(cloned.completion, id)
		delete(cloned.disposition, id)
	}
	for _, sequence := range batch.TerminalDeletes {
		delete(cloned.terminal, sequence)
	}
	for _, sequence := range batch.AuditDeletes {
		delete(cloned.audit, sequence)
	}
	for _, id := range batch.AdminActionDeletes {
		if receipt, ok := cloned.actions[id]; ok {
			delete(cloned.actionSequences, receipt.Sequence)
		}
		delete(cloned.actions, id)
	}
	for _, id := range batch.TaskDeletes {
		if _, ok := v.tasks[id]; !ok {
			return errors.New("TaskDeletes 目标不存在")
		}
	}
	for _, sequence := range batch.TerminalDeletes {
		if _, ok := v.terminal[sequence]; !ok {
			return errors.New("TerminalDeletes 目标不存在")
		}
	}
	for _, sequence := range batch.AuditDeletes {
		if _, ok := v.audit[sequence]; !ok {
			return errors.New("AuditDeletes 目标不存在")
		}
	}
	for _, id := range batch.AdminActionDeletes {
		if _, ok := v.actions[id]; !ok {
			return errors.New("AdminActionDeletes 目标不存在")
		}
	}
	if err := cloned.validateComplete(); err != nil {
		return err
	}
	*v = *cloned
	return nil
}

func (v *testView) validateBatch(batch MutationBatch) error {
	if err := v.queue.Validate(); err != nil {
		return err
	}
	if batch.RetentionWrite != nil {
		if err := batch.RetentionWrite.Validate(); err != nil {
			return err
		}
		if batch.RetentionWrite.OwnerGroupUID != v.queue.OwnerGroupUID {
			return errors.New("retention write 与 view OwnerGroup 不一致")
		}
		for _, pair := range []struct {
			before, after StreamState
			created       int
		}{
			{v.retention.Terminal, batch.RetentionWrite.Terminal, len(batch.TerminalWrites)},
			{v.retention.Audit, batch.RetentionWrite.Audit, len(batch.AuditWrites)},
			{v.retention.Action, batch.RetentionWrite.Action, len(batch.AdminActionWrites)},
		} {
			if uint64(pair.created) > uint64(^RetentionSequence(0)-pair.before.LastSequence) || pair.after.LastSequence != pair.before.LastSequence+RetentionSequence(pair.created) || pair.after.PrunedThrough < pair.before.PrunedThrough || pair.after.PrunedThrough == pair.before.PrunedThrough && pair.after.PrunedAt != pair.before.PrunedAt {
				return errors.New("保留流计数器或 watermark 未按创建/清理单调推进")
			}
		}
	}
	if hasRetentionMutation(batch) && batch.RetentionWrite == nil {
		return errors.New("保留流变更缺少 RetentionWrite")
	}
	if err := validateBatchKeys(batch); err != nil {
		return err
	}
	tasks := make(map[EntryID]TaskRecord, len(batch.TaskWrites))
	for _, task := range batch.TaskWrites {
		if err := task.Validate(); err != nil {
			return err
		}
		if task.QueueUID != v.queue.QueueUID || task.ID.PartitionUID != v.queue.PartitionUID {
			return errors.New("task write 与 view 身份不一致")
		}
		if _, duplicate := tasks[task.ID]; duplicate {
			return errors.New("batch 含重复 task target")
		}
		tasks[task.ID] = task
	}
	queueAfter := v.queue
	if batch.FenceWrite != nil {
		queueAfter.Fence = *batch.FenceWrite
		if err := queueAfter.Validate(); err != nil {
			return err
		}
	}
	lookup := func(id EntryID) (TaskRecord, bool) {
		if task, ok := tasks[id]; ok {
			return task, true
		}
		task, ok := v.tasks[id]
		return task, ok
	}
	checkReceiptTarget := func(seen map[EntryID]struct{}, id EntryID, generation uint64, result Result) error {
		if _, duplicate := seen[id]; duplicate {
			return errors.New("batch 含重复 receipt target")
		}
		seen[id] = struct{}{}
		if id.PartitionUID != v.queue.PartitionUID || result.EntryID != id || result.Generation != generation || result.Code != CodeApplied {
			return errors.New("receipt 的身份或首次结果不一致")
		}
		if err := id.Validate(); err != nil {
			return err
		}
		task, ok := lookup(id)
		if !ok || task.QueueUID != v.queue.QueueUID || task.Generation != generation {
			return errors.New("receipt 缺少匹配 task")
		}
		if err := result.AppliedPosition.Validate(); err != nil {
			return errors.New("receipt 首次结果缺少合法应用位置")
		}
		return nil
	}
	seenRenew := make(map[EntryID]struct{})
	for _, receipt := range batch.RenewReceiptWrites {
		if receipt.FromRevision == 0 || receipt.FromRevision == ^uint64(0) || receipt.ToRevision != receipt.FromRevision+1 || receipt.Duration <= 0 {
			return errors.New("Renew receipt 字段无效")
		}
		if err := checkReceiptTarget(seenRenew, receipt.EntryID, receipt.Generation, receipt.FirstResult); err != nil {
			return err
		}
		if receipt.FirstResult.LeaseRevision != receipt.ToRevision || receipt.FirstResult.LeaseDuration != receipt.Duration {
			return errors.New("Renew receipt 首次结果与 revision/duration 不一致")
		}
	}
	seenCompletion := make(map[EntryID]struct{})
	for _, receipt := range batch.CompletionReceiptWrites {
		if err := checkReceiptTarget(seenCompletion, receipt.EntryID, receipt.Generation, receipt.FirstResult); err != nil {
			return err
		}
		task, _ := lookup(receipt.EntryID)
		if task.State != StateCompleted {
			return errors.New("completion receipt 对应任务不是 COMPLETED")
		}
	}
	seenDisposition := make(map[EntryID]struct{})
	for _, receipt := range batch.DispositionReceiptWrites {
		if receipt.FromRevision == 0 || (receipt.Kind != CmdRetryableNACK && receipt.Kind != CmdPermanentNACK) {
			return errors.New("Disposition receipt 字段无效")
		}
		if err := checkReceiptTarget(seenDisposition, receipt.EntryID, receipt.Generation, receipt.FirstResult); err != nil {
			return err
		}
	}
	for _, receipt := range batch.TerminalWrites {
		if err := receipt.Validate(); err != nil {
			return err
		}
		if receipt.OwnerGroupUID != v.queue.OwnerGroupUID {
			return errors.New("terminal write 与 view OwnerGroup 不一致")
		}
		task, ok := lookup(receipt.EntryID)
		if !ok || task.Generation != receipt.Generation || task.State != receipt.State || task.TerminalSequence != receipt.Sequence || task.DeliveryCount != receipt.FirstResult.DeliveryCount || receipt.RetainFor != task.Policy.TerminalResultRetention {
			return errors.New("terminal receipt 缺少匹配 task proof")
		}
	}
	for _, record := range batch.AuditWrites {
		if err := record.Validate(); err != nil {
			return err
		}
		if record.ID.OwnerGroupUID != v.queue.OwnerGroupUID {
			return errors.New("audit write 与 view OwnerGroup 不一致")
		}
	}
	for _, receipt := range batch.AdminActionWrites {
		if err := receipt.Validate(); err != nil {
			return err
		}
		if receipt.OwnerGroupUID != v.queue.OwnerGroupUID {
			return errors.New("action write 与 view OwnerGroup 不一致")
		}
		record, ok := auditRecordAfter(batch, v, receipt.AuditSequence)
		if !ok || record.ID != receipt.AuditID || record.Context.ActionID != receipt.ActionID {
			return errors.New("action receipt 缺少匹配 audit proof")
		}
	}
	return nil
}

func hasRetentionMutation(batch MutationBatch) bool {
	return len(batch.TerminalWrites) > 0 || len(batch.AuditWrites) > 0 || len(batch.AdminActionWrites) > 0 || len(batch.TerminalDeletes) > 0 || len(batch.AuditDeletes) > 0 || len(batch.AdminActionDeletes) > 0
}

func auditRecordAfter(batch MutationBatch, view *testView, sequence RetentionSequence) (AuditRecord, bool) {
	for _, record := range batch.AuditWrites {
		if record.Sequence == sequence {
			return record, true
		}
	}
	record, ok := view.audit[sequence]
	return record, ok
}

func validateBatchKeys(batch MutationBatch) error {
	if err := uniqueIDs(batch.TaskDeletes, "TaskDeletes"); err != nil {
		return err
	}
	if err := uniqueIDs(batch.LeaseReceiptDeletes, "LeaseReceiptDeletes"); err != nil {
		return err
	}
	if err := uniqueIDs(batch.TerminalDeletes, "TerminalDeletes"); err != nil {
		return err
	}
	if err := uniqueIDs(batch.AuditDeletes, "AuditDeletes"); err != nil {
		return err
	}
	if err := uniqueIDs(batch.AdminActionDeletes, "AdminActionDeletes"); err != nil {
		return err
	}
	for _, id := range batch.TaskDeletes {
		for _, task := range batch.TaskWrites {
			if task.ID == id {
				return errors.New("task target 同批写入和删除")
			}
		}
	}
	for _, seq := range batch.TerminalDeletes {
		for _, r := range batch.TerminalWrites {
			if r.Sequence == seq {
				return errors.New("terminal target 同批写入和删除")
			}
		}
	}
	for _, seq := range batch.AuditDeletes {
		for _, r := range batch.AuditWrites {
			if r.Sequence == seq {
				return errors.New("audit target 同批写入和删除")
			}
		}
	}
	for _, id := range batch.AdminActionDeletes {
		for _, r := range batch.AdminActionWrites {
			if r.ActionID == id {
				return errors.New("action target 同批写入和删除")
			}
		}
	}
	return nil
}

func uniqueIDs[T comparable](values []T, field string) error {
	seen := make(map[T]struct{}, len(values))
	for _, value := range values {
		if _, ok := seen[value]; ok {
			return errors.New(field + " 含重复目标")
		}
		seen[value] = struct{}{}
	}
	return nil
}

func (v *testView) validateComplete() error {
	if err := v.queue.Validate(); err != nil {
		return err
	}
	if err := v.retention.Validate(); err != nil {
		return err
	}
	if v.retention.OwnerGroupUID != v.queue.OwnerGroupUID {
		return errors.New("retention owner 与 view 不一致")
	}
	for _, task := range v.tasks {
		if err := task.Validate(); err != nil {
			return err
		}
		if task.QueueUID != v.queue.QueueUID || task.ID.PartitionUID != v.queue.PartitionUID {
			return errors.New("存储 task 越过 view scope")
		}
		if err := reduceValidateReceipts(v, task); err != nil {
			return err
		}
		if task.State == StateCompleted || task.State == StateDiscarded {
			receipt, ok := v.terminal[task.TerminalSequence]
			if !ok || receipt.EntryID != task.ID || receipt.Generation != task.Generation || receipt.State != task.State || receipt.FirstResult.DeliveryCount != task.DeliveryCount || receipt.RetainFor != task.Policy.TerminalResultRetention {
				return errors.New("终态 task 缺少匹配的终态保留证明")
			}
		}
	}
	if err := validateDense(v.retention.Terminal, len(v.terminal), func(seq RetentionSequence) bool { _, ok := v.terminal[seq]; return ok }); err != nil {
		return err
	}
	if err := validateDense(v.retention.Audit, len(v.audit), func(seq RetentionSequence) bool { _, ok := v.audit[seq]; return ok }); err != nil {
		return err
	}
	if err := validateDense(v.retention.Action, len(v.actions), func(seq RetentionSequence) bool { _, ok := v.actionSequences[seq]; return ok }); err != nil {
		return err
	}
	if len(v.actionSequences) != len(v.actions) {
		return errors.New("action 双索引数量不一致")
	}
	for seq, receipt := range v.terminal {
		if seq != receipt.Sequence {
			return errors.New("terminal sequence key 不匹配")
		}
		if err := receipt.Validate(); err != nil {
			return err
		}
		if receipt.OwnerGroupUID != v.queue.OwnerGroupUID {
			return errors.New("terminal owner 越界")
		}
		if _, _, err := LookupTerminal(v, seq); err != nil {
			return err
		}
	}
	for seq, record := range v.audit {
		if seq != record.Sequence {
			return errors.New("audit sequence key 不匹配")
		}
		if err := record.Validate(); err != nil {
			return err
		}
		if record.ID.OwnerGroupUID != v.queue.OwnerGroupUID {
			return errors.New("audit owner 越界")
		}
	}
	for id, receipt := range v.actions {
		if id != receipt.ActionID || v.actionSequences[receipt.Sequence] != id {
			return errors.New("action 双索引不一致")
		}
		if err := receipt.Validate(); err != nil {
			return err
		}
		if receipt.OwnerGroupUID != v.queue.OwnerGroupUID {
			return errors.New("action owner 越界")
		}
		if err := reduceValidateAction(v, v.retention, receipt); err != nil {
			return err
		}
		if receipt.AuditSequence > v.retention.Audit.PrunedThrough {
			record, ok := v.audit[receipt.AuditSequence]
			if !ok || record.ID != receipt.AuditID || record.Context.ActionID != receipt.ActionID || record.Result != receipt.FirstResult {
				return errors.New("action 缺少保留中的 audit proof")
			}
		}
	}
	for seq, id := range v.actionSequences {
		receipt, ok := v.actions[id]
		if !ok || receipt.Sequence != seq {
			return errors.New("action 序号索引不一致")
		}
	}
	return nil
}

func validateDense(stream StreamState, count int, has func(RetentionSequence) bool) error {
	expected := stream.LastSequence - stream.PrunedThrough
	if uint64(count) != uint64(expected) {
		return errors.New("保留流记录数与 watermark/counter 不一致")
	}
	for offset := RetentionSequence(0); offset < expected; offset++ {
		seq := stream.PrunedThrough + offset + 1
		if !has(seq) {
			return errors.New("保留流存在序号缺口")
		}
	}
	return nil
}
