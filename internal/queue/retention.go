package queue

import (
	"errors"
	"math"
	"time"
)

type RetentionSequence uint64
type RetentionKind string

const (
	RetentionTerminal RetentionKind = "TERMINAL"
	RetentionAudit    RetentionKind = "AUDIT"
	RetentionAction   RetentionKind = "ACTION"
)

type StreamState struct {
	LastSequence  RetentionSequence
	PrunedThrough RetentionSequence
	PrunedAt      Position
}

func (s StreamState) Validate() error {
	if s.PrunedThrough > s.LastSequence {
		return errors.New("清理 watermark 超出已创建序号")
	}
	if s.PrunedThrough == 0 {
		if s.PrunedAt != (Position{}) {
			return errors.New("未清理的流不能保留 Prune 位置")
		}
	} else if err := s.PrunedAt.Validate(); err != nil {
		return errors.New("已清理的流缺少合法 Prune 位置")
	}
	return nil
}

type RetentionState struct {
	OwnerGroupUID OwnerGroupUID
	Terminal      StreamState
	Audit         StreamState
	Action        StreamState
}

func (s RetentionState) Validate() error {
	if s.OwnerGroupUID == "" {
		return errors.New("保留流缺少 OwnerGroupUID")
	}
	for _, stream := range []StreamState{s.Terminal, s.Audit, s.Action} {
		if err := stream.Validate(); err != nil {
			return err
		}
	}
	return nil
}

type TerminalReceipt struct {
	OwnerGroupUID  OwnerGroupUID
	Sequence       RetentionSequence
	EntryID        EntryID
	Generation     uint64
	State          TaskState
	SourcePosition Position
	RetainFor      time.Duration
	FirstResult    Result
}

func (r TerminalReceipt) Validate() error {
	if r.OwnerGroupUID == "" || r.Sequence == 0 || r.RetainFor <= 0 {
		return errors.New("终态回执的作用域、序号或保留期非法")
	}
	if err := r.EntryID.Validate(); err != nil {
		return err
	}
	if err := r.SourcePosition.Validate(); err != nil {
		return err
	}
	if r.SourcePosition.Compare(r.EntryID.Position) < 0 || (r.State != StateCompleted && r.State != StateDiscarded) {
		return errors.New("终态回执的来源位置或状态非法")
	}
	result := r.FirstResult
	if result.Code != CodeApplied || result.EntryID != r.EntryID || result.Generation != r.Generation || result.AppliedPosition != r.SourcePosition || result.DeliveryCount == 0 || result.LeaseRevision != 0 || result.LeaseDuration != 0 || result.RetryDelay != 0 {
		return errors.New("终态回执与首次结果不一致")
	}
	if r.State == StateCompleted {
		if result.ActionID != "" || result.AuditID != (AuditID{}) {
			return errors.New("ACK 终态不能携带管理结果关联")
		}
	} else if !validSizedUTF8(string(result.ActionID), 1, 128) || result.AuditID.OwnerGroupUID != r.OwnerGroupUID || result.AuditID.Position != r.SourcePosition {
		return errors.New("Discard 终态缺少原始管理结果身份")
	}
	return nil
}

// 三个流在同一批中顺序分配；调用者只在所有转换成功后安装返回的新值。
func allocateRetention(state RetentionState, kind RetentionKind) (RetentionState, RetentionSequence, error) {
	if err := state.Validate(); err != nil {
		return state, 0, err
	}
	next := state
	stream, err := retentionStream(&next, kind)
	if err != nil {
		return state, 0, err
	}
	if stream.LastSequence == RetentionSequence(math.MaxUint64) {
		return state, 0, errors.New("保留流序号耗尽")
	}
	stream.LastSequence++
	return next, stream.LastSequence, nil
}

func retentionStream(state *RetentionState, kind RetentionKind) (*StreamState, error) {
	switch kind {
	case RetentionTerminal:
		return &state.Terminal, nil
	case RetentionAudit:
		return &state.Audit, nil
	case RetentionAction:
		return &state.Action, nil
	default:
		return nil, errors.New("未知保留流")
	}
}

func retentionSnapshot(view ReadView) (RetentionState, error) {
	if view == nil {
		return RetentionState{}, errors.New("保留视图缺失")
	}
	state := view.Retention()
	if err := state.Validate(); err != nil {
		return RetentionState{}, err
	}
	if state.OwnerGroupUID != view.Queue().OwnerGroupUID {
		return RetentionState{}, errors.New("保留流与当前 OwnerGroup 不一致")
	}
	return state, nil
}

type LookupStatus string

const (
	LookupFound       LookupStatus = "FOUND"
	LookupNotFound    LookupStatus = "NOT_FOUND"
	LookupNotRetained LookupStatus = "RESULT_NOT_RETAINED"
)

func sequenceStatus(sequence RetentionSequence, stream StreamState) LookupStatus {
	if sequence == 0 || sequence > stream.LastSequence {
		return LookupNotFound
	}
	if sequence <= stream.PrunedThrough {
		return LookupNotRetained
	}
	return LookupFound
}

func LookupTerminal(view ReadView, sequence RetentionSequence) (TerminalReceipt, LookupStatus, error) {
	state, err := retentionSnapshot(view)
	if err != nil {
		return TerminalReceipt{}, "", err
	}
	if status := sequenceStatus(sequence, state.Terminal); status != LookupFound {
		return TerminalReceipt{}, status, nil
	}
	r, exists := view.TerminalReceipt(sequence)
	if !exists || r.Sequence != sequence || r.OwnerGroupUID != state.OwnerGroupUID || r.Validate() != nil {
		return TerminalReceipt{}, "", errors.New("未清理终态流记录缺失或损坏")
	}
	task, exists := view.Task(r.EntryID)
	if !exists || task.Validate() != nil || task.ID != r.EntryID || task.QueueUID != view.Queue().QueueUID || task.ID.PartitionUID != view.Queue().PartitionUID || task.Generation != r.Generation || task.State != r.State || task.TerminalSequence != r.Sequence || task.DeliveryCount != r.FirstResult.DeliveryCount || task.RetryGeneration != r.FirstResult.RetryGeneration || task.Policy.TerminalResultRetention != r.RetainFor {
		return TerminalReceipt{}, "", errors.New("终态记录缺少匹配任务证明")
	}
	if err := reduceValidateReceipts(view, task); err != nil {
		return TerminalReceipt{}, "", err
	}
	return r, LookupFound, nil
}

func LookupAudit(view ReadView, sequence RetentionSequence) (AuditRecord, LookupStatus, error) {
	state, err := retentionSnapshot(view)
	if err != nil {
		return AuditRecord{}, "", err
	}
	if status := sequenceStatus(sequence, state.Audit); status != LookupFound {
		return AuditRecord{}, status, nil
	}
	r, exists := view.AuditRecord(sequence)
	if !exists || r.Sequence != sequence || r.ID.OwnerGroupUID != state.OwnerGroupUID || r.Validate() != nil {
		return AuditRecord{}, "", errors.New("未清理审计流记录缺失或损坏")
	}
	return r, LookupFound, nil
}

func LookupAdminAction(view ReadView, id ActionID) (AdminActionReceipt, LookupStatus, error) {
	state, err := retentionSnapshot(view)
	if err != nil {
		return AdminActionReceipt{}, "", err
	}
	r, exists := view.AdminAction(id)
	if !exists {
		return AdminActionReceipt{}, LookupNotFound, nil
	}
	if r.ActionID != id {
		return AdminActionReceipt{}, "", errors.New("action 查询键与记录不一致")
	}
	if err := reduceValidateAction(view, state, r); err != nil {
		return AdminActionReceipt{}, "", err
	}
	return r, LookupFound, nil
}

func LookupAdminActionSequence(view ReadView, sequence RetentionSequence) (AdminActionReceipt, LookupStatus, error) {
	state, err := retentionSnapshot(view)
	if err != nil {
		return AdminActionReceipt{}, "", err
	}
	if status := sequenceStatus(sequence, state.Action); status != LookupFound {
		return AdminActionReceipt{}, status, nil
	}
	r, exists := view.AdminActionBySequence(sequence)
	if !exists || r.Sequence != sequence {
		return AdminActionReceipt{}, "", errors.New("未清理 action 流缺少序号索引")
	}
	byID, exists := view.AdminAction(r.ActionID)
	if !exists || byID != r {
		return AdminActionReceipt{}, "", errors.New("action 双索引不一致")
	}
	if err := reduceValidateAction(view, state, r); err != nil {
		return AdminActionReceipt{}, "", err
	}
	return r, LookupFound, nil
}

func reducePrune(view ReadView, cmd Command, ctx ApplyContext) (MutationBatch, Result, Effects, error) {
	if view == nil {
		return reduceInternal("清理逻辑视图缺失", nil)
	}
	if cmd.QueueUID != view.Queue().QueueUID || cmd.PartitionUID != view.Queue().PartitionUID {
		return reduceReject(CodeQueueIDMismatch)
	}
	state, err := retentionSnapshot(view)
	if err != nil {
		return reduceInternal("清理保留视图损坏", err)
	}
	if cmd.Prune == nil || cmd.Prune.Through == 0 {
		return reduceReject(CodeInvalidCommand)
	}
	var kind RetentionKind
	switch cmd.Kind {
	case CmdPruneTerminalReceipts:
		kind = RetentionTerminal
	case CmdPruneAuditRecords:
		kind = RetentionAudit
	case CmdPruneAdminActions:
		if view.Queue().OwnerState != OwnerArchived {
			return reduceReject(CodeInvalidState)
		}
		kind = RetentionAction
	default:
		return reduceReject(CodeInvalidCommand)
	}
	stream, _ := retentionStream(&state, kind)
	input := cmd.Prune
	if input.Through <= stream.PrunedThrough {
		return MutationBatch{}, Result{Code: CodeAlreadyApplied, AppliedPosition: stream.PrunedAt}, Effects{}, nil
	}
	if input.ExpectedWatermark != stream.PrunedThrough {
		return reduceReject(CodeStaleFence)
	}
	if input.Through > stream.LastSequence || input.Through-stream.PrunedThrough > 1024 {
		return reduceReject(CodeInvalidCommand)
	}
	batch := MutationBatch{}
	// 按已创建的稠密序号逐项读取，任何损坏都丢弃局部候选批。
	for sequence := stream.PrunedThrough + 1; ; sequence++ {
		switch kind {
		case RetentionTerminal:
			r, status, lookupErr := LookupTerminal(view, sequence)
			if lookupErr != nil || status != LookupFound {
				return reduceInternal("清理终态前缀证明损坏", lookupErr)
			}
			batch.TaskDeletes = append(batch.TaskDeletes, r.EntryID)
			batch.LeaseReceiptDeletes = append(batch.LeaseReceiptDeletes, r.EntryID)
			batch.TerminalDeletes = append(batch.TerminalDeletes, sequence)
		case RetentionAudit:
			_, status, lookupErr := LookupAudit(view, sequence)
			if lookupErr != nil || status != LookupFound {
				return reduceInternal("清理审计前缀证明损坏", lookupErr)
			}
			batch.AuditDeletes = append(batch.AuditDeletes, sequence)
		case RetentionAction:
			r, status, lookupErr := LookupAdminActionSequence(view, sequence)
			if lookupErr != nil || status != LookupFound {
				return reduceInternal("清理 action 前缀证明损坏", lookupErr)
			}
			batch.AdminActionDeletes = append(batch.AdminActionDeletes, r.ActionID)
		}
		if sequence == input.Through {
			break
		}
	}
	stream.PrunedThrough, stream.PrunedAt = input.Through, ctx.Position
	batch.RetentionWrite = &state
	return batch, Result{Code: CodeApplied, AppliedPosition: ctx.Position}, Effects{}, nil
}

func readinessKeys(owner OwnerGroupUID, session uint64, ready WaitReadiness) (map[WaitKey]bool, error) {
	if owner == "" || session == 0 || ready.OwnerGroupUID != owner || ready.SessionID != session || len(ready.Ready) > 4096 {
		return nil, errors.New("readiness 作用域、session 或窗口非法")
	}
	keys := make(map[WaitKey]bool, len(ready.Ready))
	for _, key := range ready.Ready {
		if keys[key] {
			return nil, errors.New("readiness 存在重复 key")
		}
		if err := validateWaitRequirement(WaitRequirement{Key: key, Duration: time.Nanosecond}); err != nil {
			return nil, err
		}
		keys[key] = true
	}
	return keys, nil
}

func SelectPrunePrefix(owner OwnerGroupUID, session uint64, kind RetentionKind, stream StreamState, candidates []RetentionCandidate, ready WaitReadiness, limit uint32) (PruneInput, bool, error) {
	if err := stream.Validate(); err != nil {
		return PruneInput{}, false, err
	}
	if kind != RetentionTerminal && kind != RetentionAudit && kind != RetentionAction || limit < 1 || limit > 1024 || len(candidates) > 4096 {
		return PruneInput{}, false, errors.New("Prune 选择类型或窗口非法")
	}
	keys, err := readinessKeys(owner, session, ready)
	if err != nil {
		return PruneInput{}, false, err
	}
	for i, candidate := range candidates {
		// 用剩余数量界定序号，避免 MaxUint64 上的 +1 绕回。
		if uint64(i) >= uint64(stream.LastSequence-stream.PrunedThrough) || candidate.Sequence != stream.PrunedThrough+RetentionSequence(i)+1 || candidate.Requirement.Key.Sequence != candidate.Sequence || candidate.Requirement.Key.Kind != WaitKind(kind) {
			return PruneInput{}, false, errors.New("候选窗口不是当前流的连续前缀")
		}
		if err := validateWaitRequirement(candidate.Requirement); err != nil {
			return PruneInput{}, false, err
		}
	}
	input := PruneInput{ExpectedWatermark: stream.PrunedThrough}
	for i, candidate := range candidates {
		if uint32(i) == limit || !keys[candidate.Requirement.Key] {
			break
		}
		input.Through = candidate.Sequence
	}
	if input.Through == 0 {
		return PruneInput{}, false, nil
	}
	return input, true, nil
}

func SelectRedriveEligible(queue QueueState, task TaskRecord, ready WaitReadiness, session uint64) (Command, bool, error) {
	if err := queue.Validate(); err != nil {
		return Command{}, false, err
	}
	if err := task.Validate(); err != nil {
		return Command{}, false, err
	}
	if task.QueueUID != queue.QueueUID || task.ID.PartitionUID != queue.PartitionUID {
		return Command{}, false, errors.New("冷却任务越过队列作用域")
	}
	keys, err := readinessKeys(queue.OwnerGroupUID, session, ready)
	if err != nil {
		return Command{}, false, err
	}
	if queue.OwnerState != OwnerActive || queue.Fence.Mode == ModeDeleted || queue.Fence.Mode == ModeCreating || task.State != StateDLQ || task.RedriveEligible {
		return Command{}, false, nil
	}
	key := WaitKey{Kind: WaitRedriveCooldown, EntryID: task.ID, Generation: task.Generation, OriginPosition: task.DLQPosition}
	if !keys[key] {
		return Command{}, false, nil
	}
	return Command{Kind: CmdMarkRedriveEligible, QueueUID: queue.QueueUID, PartitionUID: queue.PartitionUID, EntryID: task.ID, Generation: task.Generation, Eligible: &MarkRedriveEligibleInput{ExpectedDLQPosition: task.DLQPosition}}, true, nil
}
