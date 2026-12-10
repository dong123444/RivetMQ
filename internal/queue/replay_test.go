package queue

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"
)

// 固定序列为随机重放提供业务判据，而不是仅比较两个相同实现。
func TestReplayDeterminismFixedTraces(t *testing.T) {
	traces := []struct {
		name  string
		steps []byte
	}{
		{"完成", []byte{0, 1, 2, 3, 3}},
		{"续租历史与晚ACK", []byte{0, 1, 2, 4, 11, 7, 3}},
		{"新领取使旧token失效", []byte{0, 1, 4, 7, 1, 9}},
		{"NACK历史不再重试", []byte{0, 1, 5, 7, 12, 1}},
		{"永久NACK", []byte{0, 1, 6, 3, 7}},
		{"暂停不冻结内部转换", []byte{0, 1, 56, 2, 4, 7, 1}},
		{"单次机会", []byte{16, 1, 4, 3, 7}},
		{"重复发布", []byte{0, 0, 1, 3}},
	}
	finalAttempt := []byte{0}
	for attempt := 0; attempt < 11; attempt++ {
		finalAttempt = append(finalAttempt, 1, 4)
		if attempt < 10 {
			finalAttempt = append(finalAttempt, 7)
		}
	}
	finalAttempt = append(finalAttempt, 3, 7)
	traces = append(traces, struct {
		name  string
		steps []byte
	}{"十一轮领取", finalAttempt})
	for _, trace := range traces {
		t.Run(trace.name, func(t *testing.T) { replayCheckTrace(t, trace.steps) })
	}
}

func FuzzReplayDeterminism(f *testing.F) {
	for _, seed := range [][]byte{
		{0, 1, 2, 3, 3},
		{0, 1, 2, 4, 11, 7, 3},
		{0, 1, 5, 7, 12, 1},
		{16, 1, 4, 7, 3},
		{0, 1, 56, 2, 4, 7, 1},
		{0, 0, 17, 2, 3, 13, 14, 15},
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 128 {
			data = data[:128]
		}
		replayCheckTrace(t, data)
	})
}

func replayCheckTrace(t *testing.T, steps []byte) {
	t.Helper()
	left := newTestView(testQueueState())
	right := newTestView(testQueueState())
	for i, step := range steps {
		ctx := ApplyContext{QueueUID: left.queue.QueueUID, PartitionUID: left.queue.PartitionUID,
			Position: Position{Index: uint64(i + 2), Ordinal: uint32(step >> 6)}}
		cmd := replayCommand(left, step, ctx.Position.Index)
		before := left.clone()
		leftBatch, leftResult, leftEffects, leftErr := Reduce(left, cmd, ctx)
		rightBatch, rightResult, rightEffects, rightErr := Reduce(right, cmd, ctx)
		if leftErr != nil || rightErr != nil {
			t.Fatalf("合法重放视图出现内部错误，步骤=%d kind=%s：%v / %v", i, cmd.Kind, leftErr, rightErr)
		}
		if !reflect.DeepEqual(leftBatch, rightBatch) || leftResult != rightResult || !reflect.DeepEqual(leftEffects, rightEffects) {
			t.Fatalf("独立视图的逻辑输出不同，步骤=%d kind=%s", i, cmd.Kind)
		}
		if !reflect.DeepEqual(left.clone(), before) || !reflect.DeepEqual(right.clone(), before) {
			t.Fatalf("reducer 修改了只读视图，步骤=%d", i)
		}
		if !replayKnownCode(leftResult.Code) {
			t.Fatalf("未知结果码 %q，步骤=%d", leftResult.Code, i)
		}
		if leftResult.Code != CodeApplied && (!replayBatchEmpty(leftBatch) || !replayEffectsEmpty(leftEffects)) {
			t.Fatalf("拒绝或历史回执产生了 mutation/Effect，步骤=%d kind=%s", i, cmd.Kind)
		}
		if err := left.apply(leftBatch); err != nil {
			t.Fatalf("左侧应用失败，步骤=%d：%v", i, err)
		}
		if err := right.apply(rightBatch); err != nil {
			t.Fatalf("右侧应用失败，步骤=%d：%v", i, err)
		}
		if !reflect.DeepEqual(left.clone(), right.clone()) {
			t.Fatalf("重放后逻辑状态不同，步骤=%d", i)
		}
		replayAssertState(t, left)
		replayAssertTransition(t, before, left, cmd, ctx, leftResult, leftBatch, leftEffects)
	}
}

func replayKnownCode(code ResultCode) bool {
	switch code {
	case CodeApplied, CodeAlreadyApplied, CodeStaleFence, CodeConflict, CodeInvalidState,
		CodeNotFound, CodeQueueIDMismatch, CodeQueueDeleted, CodeInvalidCommand:
		return true
	default:
		return false
	}
}

// 独立检查字段，避免被测 Empty 方法本身的错误掩盖副作用。
func replayBatchEmpty(batch MutationBatch) bool {
	return len(batch.TaskWrites) == 0 && batch.FenceWrite == nil && len(batch.RenewReceiptWrites) == 0 &&
		len(batch.CompletionReceiptWrites) == 0 && len(batch.DispositionReceiptWrites) == 0 && batch.RetentionWrite == nil &&
		len(batch.TerminalWrites) == 0 && len(batch.AuditWrites) == 0 && len(batch.AdminActionWrites) == 0 &&
		len(batch.TaskDeletes) == 0 && len(batch.LeaseReceiptDeletes) == 0 && len(batch.TerminalDeletes) == 0 &&
		len(batch.AuditDeletes) == 0 && len(batch.AdminActionDeletes) == 0
}

func replayEffectsEmpty(effects Effects) bool {
	return len(effects.Timers) == 0 && len(effects.NotifyReady) == 0 && len(effects.Events) == 0
}

func replayAssertState(t *testing.T, view *testView) {
	t.Helper()
	for id, task := range view.tasks {
		if task.ID != id || task.QueueUID != view.queue.QueueUID || id.PartitionUID != view.queue.PartitionUID {
			t.Fatal("任务身份与所属视图不一致")
		}
		if task.DeliveryCount > task.Policy.MaxDeliveryAttempts {
			t.Fatal("投递次数超过冻结策略")
		}
		if task.HasActiveToken != (task.State == StateLeased) {
			t.Fatal("活动 token 与 LEASED 状态不一致")
		}
		if task.State == StateLeased {
			if task.LeaseRevision == 0 || task.DeliveryCount == 0 || task.LeaseDuration != task.Policy.LeaseDuration || task.HasLateAckToken {
				t.Fatal("活动租约字段不成立")
			}
		} else if task.LeaseRevision != 0 || task.LeaseDuration != 0 || task.ActiveTokenHash != (TokenHash{}) {
			t.Fatal("非租约状态残留活动租约字段")
		}
		if task.HasLateAckToken && (task.DeliveryCount == 0 || (task.State != StateAvailable && task.State != StateRetryPending)) {
			t.Fatal("晚 ACK 权利出现在不允许的状态")
		}
		if !task.HasLateAckToken && task.LateAckTokenHash != (TokenHash{}) {
			t.Fatal("晚 ACK hash 未按显式标志清理")
		}
		if task.State == StateAvailable {
			if task.ReadySequence.Index == 0 {
				t.Fatal("AVAILABLE 没有 ready 位置")
			}
		} else if task.ReadySequence != (Position{}) {
			t.Fatal("非 AVAILABLE 残留 ready 位置")
		}
		if task.State == StateRetryPending {
			if task.RetryGeneration == 0 || task.RetryDelay < 0 || task.RetryDelay > task.Policy.RetryMaxDelay {
				t.Fatal("重试 generation 或等待值非法")
			}
		} else if task.RetryDelay != 0 {
			t.Fatal("非待重试状态残留等待值")
		}
		if task.State == StateCompleted {
			if receipt, ok := view.completion[id]; !ok || receipt.Generation != task.Generation {
				t.Fatal("已完成任务缺少完成证明")
			}
		}
		if task.State == StateCompleted || task.State == StateDiscarded {
			receipt, exists := view.terminal[task.TerminalSequence]
			if !exists || task.TerminalSequence == 0 || receipt.EntryID != id || receipt.Generation != task.Generation || receipt.State != task.State || receipt.FirstResult.DeliveryCount != task.DeliveryCount || receipt.RetainFor != task.Policy.TerminalResultRetention {
				t.Fatal("终态没有独立保留流证明")
			}
		} else if task.TerminalSequence != 0 {
			t.Fatal("非终态残留终态序号")
		}
		if task.State == StateDLQ {
			if task.DLQPosition.Index == 0 || task.RedriveEligible != (task.RedriveEligiblePosition.Index != 0) {
				t.Fatal("DLQ 来源或提交 eligibility 不完整")
			}
		} else if task.DLQPosition != (Position{}) || task.RedriveEligible || task.RedriveEligiblePosition != (Position{}) {
			t.Fatal("非 DLQ 残留冷却字段")
		}
	}
}

func replayAssertTransition(t *testing.T, before, after *testView, cmd Command, ctx ApplyContext, result Result, batch MutationBatch, effects Effects) {
	t.Helper()
	wantCode, historical := replayExpectedOutcome(before, cmd, ctx)
	if result.Code != wantCode {
		t.Fatalf("业务判据不符：kind=%s want=%s got=%s", cmd.Kind, wantCode, result.Code)
	}
	if historical != nil && result != *historical {
		t.Fatal("历史结果没有完整保留首次结果的字段")
	}
	if result.Code != CodeApplied {
		if !reflect.DeepEqual(before, after) {
			t.Fatal("拒绝或历史重放改变了逻辑状态")
		}
		return
	}
	if result.AppliedPosition != ctx.Position {
		t.Fatal("首次结果没有绑定实际应用位置")
	}
	if cmd.Kind == CmdQueueFence {
		if after.queue.Fence.Epoch != cmd.Fence.Epoch || after.queue.Fence.Mode != cmd.Fence.Mode || after.queue.Fence.Position != ctx.Position {
			t.Fatal("Fence 没有原子安装提交位置与模式")
		}
		if batch.FenceWrite == nil || len(batch.TaskWrites) != 0 || len(batch.RenewReceiptWrites)+len(batch.CompletionReceiptWrites)+len(batch.DispositionReceiptWrites) != 0 || !replayEffectsEmpty(effects) {
			t.Fatal("Fence 产生了无关写入或副作用")
		}
		return
	}
	var id EntryID
	if cmd.Kind == CmdPublish {
		id = EntryID{PartitionUID: cmd.PartitionUID, Position: ctx.Position}
	} else {
		id = cmd.EntryID
	}
	next, found := after.tasks[id]
	if !found || len(batch.TaskWrites) != 1 || result.EntryID != id {
		t.Fatal("成功命令没有产生唯一正确目标")
	}
	old, existed := before.tasks[id]
	if existed {
		if old.State == StateCompleted || old.State == StateDiscarded || old.State == StateDLQ {
			t.Fatal("终态或 DLQ 被普通命令改变")
		}
		if next.Generation != old.Generation || next.Policy != old.Policy || !reflect.DeepEqual(next.Metadata, old.Metadata) || next.Body != old.Body {
			t.Fatal("任务 generation 内的不可变信息改变")
		}
		if cmd.Kind != CmdClaim && next.DeliveryCount != old.DeliveryCount {
			t.Fatal("非 Claim 改变投递次数")
		}
	}
	switch cmd.Kind {
	case CmdPublish:
		if existed || next.State != StateAvailable || next.Generation != 0 || next.DeliveryCount != 0 || next.ReadySequence != ctx.Position || next.Policy != cmd.Publish.Policy {
			t.Fatal("Publish 身份、初态或冻结策略不成立")
		}
		if next.Body.Checksum != sha256.Sum256(cmd.Publish.Envelope.Body) || next.Body.SizeBytes != uint64(len(cmd.Publish.Envelope.Body)) {
			t.Fatal("正文身份不是原始不可变 bytes 的校验")
		}
	case CmdClaim:
		if old.State != StateAvailable || next.State != StateLeased || old.ReadySequence != cmd.Claim.ExpectedReadySequence || next.DeliveryCount != old.DeliveryCount+1 || next.LeaseRevision != 1 || next.HasLateAckToken || next.ActiveTokenHash != cmd.Claim.TokenHash {
			t.Fatal("Claim 没有按候选位置及次数创建全新租约")
		}
	case CmdRenew:
		if old.State != StateLeased || next.State != StateLeased || next.LeaseRevision != old.LeaseRevision+1 || next.ActiveTokenHash != old.ActiveTokenHash {
			t.Fatal("Renew 没有延长同一次领取")
		}
	case CmdACK:
		if next.State != StateCompleted || next.HasLateAckToken || next.HasActiveToken {
			t.Fatal("ACK 没有完成并清理领取权利")
		}
	case CmdExpire, CmdRetryableNACK, CmdPermanentNACK:
		wantRetry := cmd.Kind != CmdPermanentNACK && old.DeliveryCount < old.Policy.MaxDeliveryAttempts
		if wantRetry {
			wantDelay := time.Duration(0)
			if cmd.Kind == CmdExpire {
				wantDelay = cmd.Expire.RetryDelay
			} else {
				wantDelay = cmd.NACK.RetryDelay
			}
			if next.State != StateRetryPending || next.RetryGeneration != old.RetryGeneration+1 || next.RetryDelay != wantDelay || next.HasLateAckToken != (cmd.Kind == CmdExpire) {
				t.Fatal("失败转换的重试或晚 ACK 语义不成立")
			}
			if cmd.Kind == CmdExpire && next.LateAckTokenHash != old.ActiveTokenHash {
				t.Fatal("被动 Expire 未保留正确旧 token")
			}
		} else if next.State != StateDLQ || next.HasLateAckToken || next.RetryGeneration != old.RetryGeneration {
			t.Fatal("最后机会或永久失败未稳定进入 DLQ")
		}
	case CmdRetryReady:
		if old.State != StateRetryPending || next.State != StateAvailable || next.ReadySequence != ctx.Position || next.HasLateAckToken != old.HasLateAckToken || next.LateAckTokenHash != old.LateAckTokenHash {
			t.Fatal("RetryReady 没有进入当前 ready tail 或损坏晚 ACK 权利")
		}
	}
	wantResult := Result{Code: CodeApplied, EntryID: id, Generation: next.Generation, DeliveryCount: next.DeliveryCount,
		LeaseRevision: next.LeaseRevision, LeaseDuration: next.LeaseDuration, RetryGeneration: next.RetryGeneration,
		RetryDelay: next.RetryDelay, AppliedPosition: ctx.Position}
	if result != wantResult {
		t.Fatal("首次结果字段与实际逻辑转换不一致")
	}
	replayAssertEffectsAndReceipts(t, old, next, cmd, ctx, result, batch, effects)
}

// 只解释本生成器的请求集合，用当前状态和请求参数判断结果；不调用生产校验器或 fingerprint。
func replayExpectedOutcome(view *testView, cmd Command, ctx ApplyContext) (ResultCode, *Result) {
	history := func(first Result) (ResultCode, *Result) {
		first.Code = CodeAlreadyApplied
		return CodeAlreadyApplied, &first
	}
	if cmd.Kind == CmdACK && cmd.NACK != nil {
		return CodeInvalidCommand, nil
	}
	if cmd.QueueUID != view.queue.QueueUID || cmd.PartitionUID != view.queue.PartitionUID {
		return CodeQueueIDMismatch, nil
	}
	mode := view.queue.Fence.Mode
	if cmd.Kind == CmdPublish {
		if mode == ModePausedPublish || mode == ModePausedAll || mode == ModeDraining {
			return CodeInvalidState, nil
		}
		if _, exists := view.tasks[EntryID{PartitionUID: cmd.PartitionUID, Position: ctx.Position}]; exists {
			return CodeConflict, nil
		}
		return CodeApplied, nil
	}
	if cmd.Kind == CmdQueueFence {
		return CodeApplied, nil // 生成器只提出当前 epoch+1 的合法模式。
	}
	if cmd.Kind == CmdClaim && (mode == ModePausedClaim || mode == ModePausedAll) {
		return CodeInvalidState, nil
	}
	task, exists := view.tasks[cmd.EntryID]
	if !exists {
		return CodeNotFound, nil
	}
	switch cmd.Kind {
	case CmdClaim:
		if task.State != StateAvailable || task.DeliveryCount >= task.Policy.MaxDeliveryAttempts {
			return CodeInvalidState, nil
		}
		if cmd.Claim.ExpectedReadySequence != task.ReadySequence {
			return CodeStaleFence, nil
		}
	case CmdRenew:
		if receipt, ok := view.renew[cmd.EntryID]; ok && receipt.TokenHash == cmd.Renew.TokenHash && receipt.FromRevision == cmd.Renew.ExpectedRevision {
			if receipt.Duration != cmd.Renew.LeaseDuration {
				return CodeConflict, nil
			}
			return history(receipt.FirstResult)
		}
		if task.State != StateLeased {
			return CodeInvalidState, nil
		}
		if cmd.Renew.TokenHash != task.ActiveTokenHash || cmd.Renew.ExpectedRevision != task.LeaseRevision {
			return CodeStaleFence, nil
		}
	case CmdACK:
		if receipt, ok := view.completion[cmd.EntryID]; ok {
			if receipt.TokenHash != cmd.ACK.TokenHash {
				return CodeConflict, nil
			}
			return history(receipt.FirstResult)
		}
		switch task.State {
		case StateLeased:
			if cmd.ACK.TokenHash != task.ActiveTokenHash {
				return CodeStaleFence, nil
			}
		case StateAvailable, StateRetryPending:
			if !task.HasLateAckToken || cmd.ACK.TokenHash != task.LateAckTokenHash {
				return CodeStaleFence, nil
			}
		default:
			return CodeInvalidState, nil
		}
	case CmdExpire:
		if task.State != StateLeased {
			return CodeInvalidState, nil
		}
		if cmd.Expire.TokenHash != task.ActiveTokenHash || cmd.Expire.ExpectedRevision != task.LeaseRevision {
			return CodeStaleFence, nil
		}
	case CmdRetryableNACK, CmdPermanentNACK:
		if receipt, ok := view.disposition[cmd.EntryID]; ok && receipt.TokenHash == cmd.NACK.TokenHash && receipt.FromRevision == cmd.NACK.ExpectedRevision {
			// 生成器每种 NACK 仅使用一个固定 reason；不同种类仍是语义冲突。
			if receipt.Kind != cmd.Kind {
				return CodeConflict, nil
			}
			return history(receipt.FirstResult)
		}
		if task.State != StateLeased {
			return CodeInvalidState, nil
		}
		if cmd.NACK.TokenHash != task.ActiveTokenHash || cmd.NACK.ExpectedRevision != task.LeaseRevision {
			return CodeStaleFence, nil
		}
	case CmdRetryReady:
		if task.State != StateRetryPending || cmd.RetryReady.ExpectedRetryGeneration != task.RetryGeneration {
			return CodeStaleFence, nil
		}
	}
	return CodeApplied, nil
}

// 按命令约定列出副作用，独立检查完整目标、围栏、数量以及首次回执。
func replayAssertEffectsAndReceipts(t *testing.T, old, next TaskRecord, cmd Command, ctx ApplyContext, result Result, batch MutationBatch, effects Effects) {
	t.Helper()
	startLease := TimerEffect{Kind: TimerStartLease, EntryID: next.ID, Generation: next.Generation,
		TokenHash: next.ActiveTokenHash, LeaseRevision: next.LeaseRevision, Duration: next.LeaseDuration}
	cancelLease := TimerEffect{Kind: TimerCancelLease, EntryID: old.ID, Generation: old.Generation,
		TokenHash: old.ActiveTokenHash, LeaseRevision: old.LeaseRevision}
	cancelRetry := TimerEffect{Kind: TimerCancelRetry, EntryID: old.ID, Generation: old.Generation, RetryGeneration: old.RetryGeneration}
	var timers []TimerEffect
	var notify []EntryID
	wantRenew, wantCompletion, wantDisposition := 0, 0, 0
	switch cmd.Kind {
	case CmdPublish:
		notify = []EntryID{next.ID}
	case CmdClaim:
		timers = []TimerEffect{startLease}
	case CmdRenew:
		timers, wantRenew = []TimerEffect{cancelLease, startLease}, 1
	case CmdACK:
		wantCompletion = 1
		if old.State == StateLeased {
			timers = []TimerEffect{cancelLease}
		} else if old.State == StateRetryPending {
			timers = []TimerEffect{cancelRetry}
		}
	case CmdExpire, CmdRetryableNACK, CmdPermanentNACK:
		timers = []TimerEffect{cancelLease}
		if cmd.Kind != CmdExpire {
			wantDisposition = 1
		}
		if next.State == StateRetryPending {
			timers = append(timers, TimerEffect{Kind: TimerStartRetry, EntryID: next.ID, Generation: next.Generation,
				RetryGeneration: next.RetryGeneration, Duration: next.RetryDelay})
		} else {
			timers = append(timers, TimerEffect{Kind: TimerStartRedriveCooldown, EntryID: next.ID, Generation: next.Generation, OriginPosition: ctx.Position, Duration: next.Policy.RedriveCooldown})
		}
	case CmdRetryReady:
		timers, notify = []TimerEffect{cancelRetry}, []EntryID{next.ID}
	}
	if !reflect.DeepEqual(effects.Timers, timers) || !reflect.DeepEqual(effects.NotifyReady, notify) {
		t.Fatalf("计时或 ready 意图的完整目标、围栏或数量错误：kind=%s", cmd.Kind)
	}
	wantEvent := TransitionEvent{QueueUID: next.QueueUID, PartitionUID: next.ID.PartitionUID, EntryID: next.ID,
		Generation: next.Generation, Position: ctx.Position, Command: cmd.Kind, FromState: old.State, ToState: next.State,
		DeliveryCount: next.DeliveryCount, LeaseRevision: next.LeaseRevision, Code: CodeApplied}
	if !reflect.DeepEqual(effects.Events, []TransitionEvent{wantEvent}) {
		t.Fatal("状态转换事件字段或数量错误")
	}
	if batch.FenceWrite != nil || len(batch.RenewReceiptWrites) != wantRenew || len(batch.CompletionReceiptWrites) != wantCompletion || len(batch.DispositionReceiptWrites) != wantDisposition {
		t.Fatal("任务命令产生无关写入或回执数量错误")
	}
	if wantRenew == 1 && batch.RenewReceiptWrites[0].FirstResult != result ||
		wantCompletion == 1 && batch.CompletionReceiptWrites[0].FirstResult != result ||
		wantDisposition == 1 && batch.DispositionReceiptWrites[0].FirstResult != result {
		t.Fatal("持久化意图中的首次回执结果与首次响应不一致")
	}
}

func replayCommand(view *testView, step byte, index uint64) Command {
	cmd := Command{QueueUID: view.queue.QueueUID, PartitionUID: view.queue.PartitionUID}
	if step&15 == 0 {
		policy := DefaultTaskPolicy(1)
		if selector := step >> 4; selector != 0 {
			policy.MaxDeliveryAttempts = uint32(selector)
		}
		cmd.Kind = CmdPublish
		cmd.Publish = &PublishInput{Policy: policy, Envelope: MessageEnvelope{
			Metadata: EnvelopeMetadata{MessageID: "replay-message", Headers: []Header{{Key: "task", Value: "immutable"}}},
			Body:     []byte("immutable-payload"),
		}}
		return cmd
	}
	if step&15 == 8 {
		modes := []QueueMode{ModeActive, ModePausedPublish, ModePausedClaim, ModePausedAll, ModeDraining}
		cmd.Kind = CmdQueueFence
		cmd.Fence = &QueueFenceInput{Epoch: view.queue.Fence.Epoch + 1, Mode: modes[int(step>>4)%len(modes)]}
		return cmd
	}
	ids := make([]EntryID, 0, len(view.tasks))
	for id := range view.tasks {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i].Position.Compare(ids[j].Position) < 0 })
	task := TaskRecord{Policy: DefaultTaskPolicy(1)}
	cmd.EntryID = EntryID{PartitionUID: cmd.PartitionUID, Position: Position{Index: 2}}
	if len(ids) > 0 {
		cmd.EntryID = ids[int(step>>4)%len(ids)]
		task = view.tasks[cmd.EntryID]
	}
	cmd.Generation = task.Generation
	token := task.ActiveTokenHash
	if !task.HasActiveToken {
		token = replayToken(index, step)
	}
	revision := task.LeaseRevision
	if revision == 0 {
		revision = 1
	}
	delay := time.Duration(int(step>>4)+1) * time.Millisecond
	switch step & 15 {
	case 1:
		cmd.Kind = CmdClaim
		ready := task.ReadySequence
		if ready.Index == 0 {
			ready.Index = 2
		}
		cmd.Claim = &ClaimInput{ExpectedReadySequence: ready, TokenHash: replayToken(index, step), LeaseDuration: task.Policy.LeaseDuration}
	case 2, 11:
		cmd.Kind = CmdRenew
		cmd.Renew = &RenewInput{TokenHash: token, ExpectedRevision: revision, LeaseDuration: task.Policy.LeaseDuration}
		if receipt, ok := view.renew[cmd.EntryID]; step&15 == 11 && ok {
			cmd.Renew.TokenHash, cmd.Renew.ExpectedRevision, cmd.Renew.LeaseDuration = receipt.TokenHash, receipt.FromRevision, receipt.Duration
		}
	case 3, 9:
		cmd.Kind = CmdACK
		if step&15 == 9 {
			token = replayToken(index, step)
		} else if task.HasLateAckToken {
			token = task.LateAckTokenHash
		} else if receipt, ok := view.completion[cmd.EntryID]; ok {
			token = receipt.TokenHash
		}
		cmd.ACK = &ACKInput{TokenHash: token}
	case 4, 10:
		cmd.Kind = CmdExpire
		if step&15 == 10 && revision > 1 {
			revision--
		}
		cmd.Expire = &ExpireInput{TokenHash: token, ExpectedRevision: revision, RetryDelay: delay, NextRetryGeneration: task.RetryGeneration + 1}
	case 5, 6, 12:
		cmd.Kind = CmdRetryableNACK
		reason := "retry"
		if step&15 == 6 {
			cmd.Kind, reason = CmdPermanentNACK, "permanent"
		}
		cmd.NACK = &NACKInput{TokenHash: token, ExpectedRevision: revision, Reason: reason, RetryDelay: delay, NextRetryGeneration: task.RetryGeneration + 1}
		if receipt, ok := view.disposition[cmd.EntryID]; step&15 == 12 && ok {
			cmd.Kind = receipt.Kind
			cmd.NACK.TokenHash, cmd.NACK.ExpectedRevision = receipt.TokenHash, receipt.FromRevision
			if receipt.Kind == CmdPermanentNACK {
				cmd.NACK.Reason = "permanent"
			}
			// 已选择的新 delay 不属于同一客户端语义重试，历史回执必须优先。
			cmd.NACK.RetryDelay = task.Policy.RetryMaxDelay + time.Second
			cmd.NACK.NextRetryGeneration = ^uint64(0)
		}
	case 7:
		cmd.Kind = CmdRetryReady
		retryGeneration := task.RetryGeneration
		if retryGeneration == 0 {
			retryGeneration = 1
		}
		cmd.RetryReady = &RetryReadyInput{ExpectedRetryGeneration: retryGeneration}
	case 13:
		cmd.Kind = CmdACK
		cmd.ACK, cmd.NACK = &ACKInput{TokenHash: token}, &NACKInput{ExpectedRevision: revision}
	case 14:
		cmd.Kind, cmd.QueueUID, cmd.ACK = CmdACK, "another-queue", &ACKInput{TokenHash: token}
	case 15:
		cmd.Kind, cmd.ACK = CmdACK, &ACKInput{TokenHash: token}
		cmd.EntryID.Position = Position{Index: index + 1024}
	}
	return cmd
}

func replayToken(index uint64, step byte) TokenHash {
	var token TokenHash
	binary.BigEndian.PutUint64(token[:8], index)
	token[8], token[31] = step, 7
	return token
}

func TestReplayPublishOrdinalsAndInputIsolation(t *testing.T) {
	view := newTestView(testQueueState())
	cmd := replayCommand(view, 0, 2)
	for ordinal := uint32(0); ordinal < 2; ordinal++ {
		ctx := ApplyContext{QueueUID: cmd.QueueUID, PartitionUID: cmd.PartitionUID, Position: Position{Index: 2, Ordinal: ordinal}}
		batch, result, _, err := Reduce(view, cmd, ctx)
		if err != nil || result.Code != CodeApplied {
			t.Fatalf("同 index 不同 ordinal 发布失败：%s %v", result.Code, err)
		}
		if err := view.apply(batch); err != nil {
			t.Fatal(err)
		}
	}
	if len(view.tasks) != 2 {
		t.Fatal("同 MessageID 或同 index 的不同 ordinal 被错误去重")
	}
	cmd.Publish.Envelope.Body[0] = 'X'
	cmd.Publish.Envelope.Metadata.Headers[0].Value = "changed"
	for _, record := range view.tasks {
		if record.Metadata.Headers[0].Value != "immutable" || record.Body.Checksum != sha256.Sum256([]byte("immutable-payload")) {
			t.Fatal("输入切片污染已发布逻辑状态")
		}
	}
	for ordinal := uint32(0); ordinal < 2; ordinal++ {
		id := EntryID{PartitionUID: cmd.PartitionUID, Position: Position{Index: 2, Ordinal: ordinal}}
		task := view.tasks[id]
		claim := Command{Kind: CmdClaim, QueueUID: cmd.QueueUID, PartitionUID: cmd.PartitionUID, EntryID: id,
			Claim: &ClaimInput{ExpectedReadySequence: task.ReadySequence, TokenHash: replayToken(3, byte(ordinal)), LeaseDuration: task.Policy.LeaseDuration}}
		ctx := ApplyContext{QueueUID: cmd.QueueUID, PartitionUID: cmd.PartitionUID, Position: Position{Index: 3, Ordinal: ordinal}}
		before := view.clone()
		batch, result, effects, err := Reduce(view, claim, ctx)
		if err != nil || result.Code != CodeApplied {
			t.Fatalf("含非零 ordinal 的候选 Claim 失败：ordinal=%d code=%s err=%v", ordinal, result.Code, err)
		}
		if err := view.apply(batch); err != nil {
			t.Fatal(err)
		}
		replayAssertTransition(t, before, view, claim, ctx, result, batch, effects)
	}
}

func TestReplayMutationBatchFailureIsAtomic(t *testing.T) {
	view := newTestView(testQueueState())
	before := view.clone()
	id := EntryID{PartitionUID: view.queue.PartitionUID, Position: Position{Index: 2}}
	task := TaskRecord{QueueUID: view.queue.QueueUID, ID: id,
		Metadata: EnvelopeMetadata{MessageID: "atomic"}, State: StateAvailable,
		Policy: DefaultTaskPolicy(1), ReadySequence: id.Position}
	missing := EntryID{PartitionUID: id.PartitionUID, Position: Position{Index: 3}}
	batch := MutationBatch{TaskWrites: []TaskRecord{task}, CompletionReceiptWrites: []CompletionReceipt{{
		EntryID: missing, FirstResult: Result{Code: CodeApplied, EntryID: missing, AppliedPosition: missing.Position},
	}}}
	if err := view.apply(batch); err == nil {
		t.Fatal("receipt 目标不存在却允许应用批次")
	}
	if !reflect.DeepEqual(before, view.clone()) {
		t.Fatal("非法 receipt 导致部分任务写入")
	}
}

func TestReplayConcurrentReduceKeepsViewImmutable(t *testing.T) {
	view := newTestView(testQueueState())
	publish := replayCommand(view, 0, 2)
	ctx := ApplyContext{QueueUID: publish.QueueUID, PartitionUID: publish.PartitionUID, Position: Position{Index: 2}}
	batch, result, _, err := Reduce(view, publish, ctx)
	if err != nil || result.Code != CodeApplied {
		t.Fatalf("准备发布失败：%s %v", result.Code, err)
	}
	if err := view.apply(batch); err != nil {
		t.Fatal(err)
	}
	before := view.clone()
	claim := replayCommand(view, 1, 3)
	ctx.Position = Position{Index: 3}
	const readers = 16
	completed := make(chan error, readers)
	for i := 0; i < readers; i++ {
		go func(i int) {
			writes, outcome, _, reduceErr := Reduce(view, claim, ctx)
			if reduceErr != nil || outcome.Code != CodeApplied || len(writes.TaskWrites) != 1 {
				completed <- fmt.Errorf("并行只读 Reduce 输出错误：%s %v", outcome.Code, reduceErr)
				return
			}
			writes.TaskWrites[0].Metadata.Headers[0].Value = fmt.Sprintf("reader-%d", i)
			completed <- nil
		}(i)
	}
	for i := 0; i < readers; i++ {
		if err := <-completed; err != nil {
			t.Fatal(err)
		}
	}
	if !reflect.DeepEqual(before, view.clone()) {
		t.Fatal("并行输出写入污染只读视图")
	}
}

func TestReplayEventsExcludeSensitiveInputs(t *testing.T) {
	view := newTestView(testQueueState())
	cmd := replayCommand(view, 0, 2)
	cmd.Publish.Envelope.Body = []byte("sensitive-body-marker")
	cmd.Publish.Envelope.Metadata.Headers[0].Value = "credential-marker"
	ctx := ApplyContext{QueueUID: cmd.QueueUID, PartitionUID: cmd.PartitionUID, Position: Position{Index: 2}}
	_, result, effects, err := Reduce(view, cmd, ctx)
	if err != nil || result.Code != CodeApplied || len(effects.Events) != 1 {
		t.Fatalf("发布事件失败：%s %v", result.Code, err)
	}
	encoded, err := json.Marshal(effects.Events)
	if err != nil {
		t.Fatal(err)
	}
	for _, forbidden := range []string{"sensitive-body-marker", "credential-marker", "TokenHash", "Body", "Headers"} {
		if strings.Contains(string(encoded), forbidden) {
			t.Fatalf("观测事件含敏感字段或值：%s", forbidden)
		}
	}
}

func TestAdminRetentionReplayFixedTraces(t *testing.T) {
	for _, trace := range [][]byte{
		{0, 1, 3, 6, 5, 9, 6, 1, 9},
		{0, 1, 3, 5, 6, 1, 9, 10, 2, 11, 12, 9},
		{0, 1, 3, 8, 11, 9, 12, 9, 13, 15, 13, 9},
		{0, 1, 3, 7, 1, 3, 5, 6, 10},
		{0, 1, 3, 5, 6, 30, 9, 8, 15, 9, 6, 12, 13},
		{0, 1, 3, 8, 0, 1, 2, 11, 12, 15, 13},
	} {
		adminReplayTrace(t, trace)
	}
}

func FuzzAdminRetentionReplay(f *testing.F) {
	for _, seed := range [][]byte{{0, 1, 3, 6, 5, 9, 6, 1, 9}, {0, 1, 3, 8, 11, 9, 12, 9, 15, 13}, {0, 1, 3, 7, 1, 3, 5, 6, 10}, {0, 1, 3, 5, 6, 30, 9, 8, 15, 9, 6, 12, 13}, {0, 1, 3, 8, 0, 1, 2, 11, 12, 15, 13}, {0, 1, 2, 11, 0, 1, 4, 5, 7}} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 128 {
			data = data[:128]
		}
		adminReplayTrace(t, data)
	})
}

// 独立记录客户端语义，不以被测 fingerprint、Validate 或 Reduce 作为结果判据。
func adminReplaySameRequest(a, b Command) bool {
	return a.Kind == b.Kind && a.QueueUID == b.QueueUID && a.PartitionUID == b.PartitionUID && a.EntryID == b.EntryID && a.Generation == b.Generation &&
		a.Admin.ExpectedState == b.Admin.ExpectedState && a.Admin.Audit.OwnerGroupUID == b.Admin.Audit.OwnerGroupUID && a.Admin.Audit.ActionID == b.Admin.Audit.ActionID &&
		a.Admin.Audit.Principal == b.Admin.Audit.Principal && a.Admin.Audit.Reason == b.Admin.Audit.Reason
}

func adminReplayTrace(t *testing.T, steps []byte) {
	t.Helper()
	left, right := newTestView(testQueueState()), newTestView(testQueueState())
	firstCommands := make(map[ActionID]Command)
	var history []Command
	for i, step := range steps {
		if step&15 == 15 {
			left.queue.OwnerState = OwnerArchived
			right.queue.OwnerState = OwnerArchived
		}
		ctx := ApplyContext{QueueUID: left.queue.QueueUID, PartitionUID: left.queue.PartitionUID, Position: Position{Index: uint64(i + 2), Ordinal: uint32(step >> 6)}}
		cmd := adminReplayCommand(left, step, ctx.Position.Index, history)
		before := left.clone()
		want, historical, audits, actions := adminReplayOutcome(before, cmd, ctx, firstCommands)
		lb, lr, le, lerr := Reduce(left, cmd, ctx)
		rb, rr, re, rerr := Reduce(right, cmd, ctx)
		if lerr != nil || rerr != nil {
			t.Fatalf("混合重放内部错误 step=%d kind=%s: %v/%v", i, cmd.Kind, lerr, rerr)
		}
		if lr.Code != want || historical != nil && lr != *historical {
			t.Fatalf("独立管理判据不符 step=%d kind=%s want=%s got=%+v", i, cmd.Kind, want, lr)
		}
		if !reflect.DeepEqual(lb, rb) || lr != rr || !reflect.DeepEqual(le, re) || !reflect.DeepEqual(before, left) || !reflect.DeepEqual(before, right) {
			t.Fatal("独立重放不同或 Reduce 写入只读视图")
		}
		if cmd.Admin != nil {
			if len(lb.AuditWrites) != audits || len(lb.AdminActionWrites) != actions {
				t.Fatalf("管理首次/冲突/历史审计数量错误 step=%d", i)
			}
			if want != CodeApplied && (len(lb.TaskWrites) != 0 || len(lb.TaskDeletes) != 0 || len(lb.TerminalWrites) != 0 || !replayEffectsEmpty(le)) {
				t.Fatal("管理拒绝影响目标或生成 timer/event")
			}
			if audits == 0 && !replayBatchEmpty(lb) {
				t.Fatal("历史管理响应生成修改")
			}
			if actions == 1 {
				firstCommands[cmd.Admin.Audit.ActionID] = cmd
			}
			history = append(history, cmd)
		} else if want != CodeApplied && (!replayBatchEmpty(lb) || !replayEffectsEmpty(le)) {
			t.Fatal("普通拒绝或维护重试产生修改")
		}
		if err := left.apply(lb); err != nil {
			t.Fatalf("混合应用失败 step=%d kind=%s: %v", i, cmd.Kind, err)
		}
		if err := right.apply(rb); err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(left, right) {
			t.Fatal("重放后存储不同")
		}
		adminReplayAssertStreams(t, before, left, cmd, ctx, lr, lb)
		replayAssertState(t, left)
		if cmd.Admin != nil && want == CodeApplied {
			old, next := before.tasks[cmd.EntryID], left.tasks[cmd.EntryID]
			if next.ID != old.ID || next.Body != old.Body || !reflect.DeepEqual(next.Metadata, old.Metadata) {
				t.Fatal("管理转换改变不可变消息身份")
			}
			if cmd.Kind == CmdDiscard {
				if next.State != StateDiscarded || next.Generation != old.Generation || next.DeliveryCount != old.DeliveryCount || next.Policy != old.Policy || len(lb.TerminalWrites) != 1 {
					t.Fatal("Discard 改变代际/次数/策略或缺终态")
				}
			} else if next.Generation != old.Generation+1 || next.DeliveryCount != 0 || next.State != StateAvailable || next.Policy != cmd.Admin.NewPolicy || next.ReadySequence != ctx.Position || next.RetryGeneration != 0 || len(lb.LeaseReceiptDeletes) != 1 {
				t.Fatal("Redrive 未完整重置新 generation")
			}
		} else if cmd.Admin != nil && len(lb.TaskWrites) == 0 {
			if !reflect.DeepEqual(before.tasks, left.tasks) || !reflect.DeepEqual(before.terminal, left.terminal) {
				t.Fatal("管理拒绝/历史改变目标")
			}
		}
	}
}

func adminReplayCommand(view *testView, step byte, index uint64, history []Command) Command {
	base := replayCommand(view, 1, index)
	task := view.tasks[base.EntryID]
	if task.ID == (EntryID{}) {
		task = validTestTask()
		task.ID = base.EntryID
	}
	cmd := Command{QueueUID: view.queue.QueueUID, PartitionUID: view.queue.PartitionUID, EntryID: task.ID, Generation: task.Generation}
	switch step & 15 {
	case 0:
		return replayCommand(view, 0, index)
	case 1:
		return base
	case 2:
		return replayCommand(view, 3, index)
	case 3:
		return replayCommand(view, 6, index)
	case 4:
		return replayCommand(view, 4, index)
	case 5:
		cmd.Kind = CmdMarkRedriveEligible
		pos := task.DLQPosition
		if pos.Index == 0 {
			pos = Position{Index: 2}
		}
		cmd.Eligible = &MarkRedriveEligibleInput{ExpectedDLQPosition: pos}
	case 6, 7, 8, 9, 10:
		if (step&15 == 9 || step&15 == 10) && len(history) > 0 {
			cmd = history[int(step>>4)%len(history)]
			input := *cmd.Admin
			cmd.Admin = &input
			cmd.Admin.Audit.RequestID = fmt.Sprintf("retry-%d", index)
			cmd.Admin.Audit.Policy = DefaultAuditPolicy(3)
			if cmd.Kind != CmdDiscard {
				cmd.Admin.NewPolicy = DefaultTaskPolicy(4)
			}
			if step&15 == 10 {
				cmd.Admin.Audit.Reason = "改变首次语义"
			}
			return cmd
		}
		cmd.Kind = CmdRedrive
		if step&15 == 7 {
			cmd.Kind = CmdForceRedrive
		}
		if step&15 == 8 {
			cmd.Kind = CmdDiscard
		}
		input := AdminInput{ExpectedState: StateDLQ}
		if cmd.Kind != CmdDiscard {
			input.NewPolicy = DefaultTaskPolicy(uint64(step>>4) + 2)
		}
		input.Audit = AuditContext{OwnerGroupUID: view.queue.OwnerGroupUID, ActionID: ActionID(fmt.Sprintf("a-%d", index)), Principal: "admin-fuzz", Operation: cmd.Kind, Target: AdminTarget{QueueUID: cmd.QueueUID, PartitionUID: cmd.PartitionUID, EntryID: cmd.EntryID, Generation: cmd.Generation, ExpectedState: StateDLQ}, Reason: "重放管理操作", Policy: DefaultAuditPolicy(1)}
		cmd.Admin = &input
	case 11, 12, 13, 15:
		stream := view.retention.Terminal
		cmd.Kind = CmdPruneTerminalReceipts
		if step&15 == 12 {
			stream = view.retention.Audit
			cmd.Kind = CmdPruneAuditRecords
		}
		if step&15 == 13 || step&15 == 15 {
			stream = view.retention.Action
			cmd.Kind = CmdPruneAdminActions
		}
		cmd.EntryID, cmd.Generation = EntryID{}, 0
		through := stream.LastSequence
		if through == 0 {
			through = 1
		}
		cmd.Prune = &PruneInput{ExpectedWatermark: stream.PrunedThrough, Through: through}
		if step>>4&1 != 0 {
			cmd.Prune.ExpectedWatermark++
		}
	case 14:
		modes := []QueueMode{ModeActive, ModePausedAll, ModeDraining, ModePausedClaim, ModePausedPublish}
		cmd.EntryID, cmd.Generation = EntryID{}, 0
		cmd.Kind = CmdQueueFence
		cmd.Fence = &QueueFenceInput{Epoch: view.queue.Fence.Epoch + 1, Mode: modes[int(step>>4)%len(modes)]}
	}
	return cmd
}

func adminReplayOutcome(v *testView, cmd Command, ctx ApplyContext, first map[ActionID]Command) (ResultCode, *Result, int, int) {
	boundary := ResultCode("")
	if cmd.QueueUID != v.queue.QueueUID || cmd.PartitionUID != v.queue.PartitionUID {
		boundary = CodeQueueIDMismatch
	} else if v.queue.OwnerState == OwnerArchived || v.queue.Fence.Mode == ModeDeleted {
		boundary = CodeQueueDeleted
	} else if v.queue.Fence.Mode == ModeCreating {
		boundary = CodeInvalidState
	}
	if cmd.Admin != nil {
		r, found := v.actions[cmd.Admin.Audit.ActionID]
		matched := found && adminReplaySameRequest(first[r.ActionID], cmd)
		if boundary != "" {
			if matched {
				return boundary, nil, 0, 0
			}
			n := 1
			if found {
				n = 0
			}
			return boundary, nil, 1, n
		}
		if matched {
			res := r.FirstResult
			if res.Code == CodeApplied {
				res.Code = CodeAlreadyApplied
			}
			return res.Code, &res, 0, 0
		}
		if found {
			return CodeConflict, nil, 1, 0
		}
		task, exists := v.tasks[cmd.EntryID]
		code := CodeApplied
		switch {
		case v.queue.Fence.Mode == ModePausedAll && cmd.Kind != CmdDiscard:
			code = CodeInvalidState
		case !exists:
			code = CodeNotFound
		case task.Generation != cmd.Generation:
			code = CodeStaleFence
		case task.State != StateDLQ:
			code = CodeInvalidState
		case cmd.Kind == CmdRedrive && !task.RedriveEligible:
			code = CodeInvalidState
		case cmd.Kind != CmdDiscard && task.Generation == ^uint64(0):
			code = CodeConflict
		}
		return code, nil, 1, 1
	}
	if cmd.Prune != nil {
		if boundary == CodeQueueIDMismatch {
			return boundary, nil, 0, 0
		}
		stream := v.retention.Terminal
		if cmd.Kind == CmdPruneAuditRecords {
			stream = v.retention.Audit
		}
		if cmd.Kind == CmdPruneAdminActions {
			if v.queue.OwnerState != OwnerArchived {
				return CodeInvalidState, nil, 0, 0
			}
			stream = v.retention.Action
		}
		if cmd.Prune.Through <= stream.PrunedThrough {
			r := Result{Code: CodeAlreadyApplied, AppliedPosition: stream.PrunedAt}
			return r.Code, &r, 0, 0
		}
		if cmd.Prune.ExpectedWatermark != stream.PrunedThrough {
			return CodeStaleFence, nil, 0, 0
		}
		if cmd.Prune.Through > stream.LastSequence || cmd.Prune.Through-stream.PrunedThrough > 1024 {
			return CodeInvalidCommand, nil, 0, 0
		}
		return CodeApplied, nil, 0, 0
	}
	if boundary != "" {
		return boundary, nil, 0, 0
	}
	if cmd.Eligible != nil {
		task, exists := v.tasks[cmd.EntryID]
		if !exists {
			return CodeNotFound, nil, 0, 0
		}
		if task.Generation != cmd.Generation || task.DLQPosition != cmd.Eligible.ExpectedDLQPosition {
			return CodeStaleFence, nil, 0, 0
		}
		if task.State != StateDLQ {
			return CodeInvalidState, nil, 0, 0
		}
		if task.RedriveEligible {
			r := Result{Code: CodeAlreadyApplied, EntryID: task.ID, Generation: task.Generation, DeliveryCount: task.DeliveryCount, RetryGeneration: task.RetryGeneration, AppliedPosition: task.RedriveEligiblePosition}
			return r.Code, &r, 0, 0
		}
		return CodeApplied, nil, 0, 0
	}
	code, res := replayExpectedOutcome(v, cmd, ctx)
	return code, res, 0, 0
}

func adminReplayAssertStreams(t *testing.T, before, after *testView, cmd Command, ctx ApplyContext, result Result, batch MutationBatch) {
	t.Helper()
	for _, s := range []struct {
		old, next        StreamState
		created, records int
		kind             CommandKind
	}{
		{before.retention.Terminal, after.retention.Terminal, len(batch.TerminalWrites), len(after.terminal), CmdPruneTerminalReceipts},
		{before.retention.Audit, after.retention.Audit, len(batch.AuditWrites), len(after.audit), CmdPruneAuditRecords},
		{before.retention.Action, after.retention.Action, len(batch.AdminActionWrites), len(after.actions), CmdPruneAdminActions},
	} {
		if s.next.LastSequence != s.old.LastSequence+RetentionSequence(s.created) || s.next.PrunedThrough > s.next.LastSequence || uint64(s.records) != uint64(s.next.LastSequence-s.next.PrunedThrough) {
			t.Fatal("流计数/清理水位与实际记录不一致")
		}
		if cmd.Kind == s.kind && result.Code == CodeApplied {
			if s.next.PrunedThrough != cmd.Prune.Through || s.next.PrunedAt != ctx.Position || s.next.LastSequence != s.old.LastSequence {
				t.Fatal("Prune 未精确推进所选流")
			}
		} else if s.next.PrunedThrough != s.old.PrunedThrough || s.next.PrunedAt != s.old.PrunedAt {
			t.Fatal("无关流的清理水位改变")
		}
	}
	if len(after.actions) != len(after.actionSequences) {
		t.Fatal("action 双索引数量不同")
	}
	for id, r := range after.actions {
		if after.actionSequences[r.Sequence] != id || r.ActionID != id || r.OwnerGroupUID != after.queue.OwnerGroupUID {
			t.Fatal("action 双索引身份不一致")
		}
		if r.AuditSequence > after.retention.Audit.PrunedThrough {
			a, ok := after.audit[r.AuditSequence]
			if !ok || a.Result != r.FirstResult || a.ID != r.AuditID {
				t.Fatal("action 缺失仍保留的首次审计证明")
			}
		}
	}
	for id, old := range before.tasks {
		next, exists := after.tasks[id]
		if !exists {
			if cmd.Kind != CmdPruneTerminalReceipts || result.Code != CodeApplied || (old.State != StateCompleted && old.State != StateDiscarded) || old.TerminalSequence <= before.retention.Terminal.PrunedThrough || old.TerminalSequence > cmd.Prune.Through {
				t.Fatal("Prune 删除未到期前缀之外或非终态任务")
			}
			continue
		}
		if next.Generation != old.Generation && (!(cmd.Kind == CmdRedrive || cmd.Kind == CmdForceRedrive) || result.Code != CodeApplied || id != cmd.EntryID) {
			t.Fatal("非成功 Redrive 改 generation")
		}
		if next.DeliveryCount > old.DeliveryCount && (cmd.Kind != CmdClaim || result.Code != CodeApplied || id != cmd.EntryID) {
			t.Fatal("非 Claim 增投递次数")
		}
	}
}
