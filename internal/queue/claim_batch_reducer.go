package queue

import (
	"errors"
	"fmt"
)

// ReduceClaimBatch 在单个 apply index 内按输入顺序裁决领取项。
func ReduceClaimBatch(view ReadView, command ClaimBatchCommand, ctx ApplyContext) (MutationBatch, BatchResult, Effects, error) {
	if err := ctx.Validate(); err != nil || ctx.Position.Ordinal != 0 {
		if err == nil {
			err = errors.New("ClaimBatch apply context 的 ordinal 必须为零")
		}
		return MutationBatch{}, BatchResult{}, Effects{}, fmt.Errorf("ClaimBatch apply context 无效: %w", err)
	}
	if view == nil {
		return MutationBatch{}, BatchResult{}, Effects{}, errors.New("ClaimBatch 逻辑视图缺失")
	}
	if err := command.Validate(); err != nil {
		return MutationBatch{}, BatchResult{}, Effects{}, fmt.Errorf("ClaimBatch 命令无效: %w", err)
	}
	queueState := view.Queue()
	if err := queueState.Validate(); err != nil {
		return MutationBatch{}, BatchResult{}, Effects{}, fmt.Errorf("ClaimBatch 队列逻辑记录无效: %w", err)
	}
	if ctx.QueueUID != queueState.QueueUID || ctx.PartitionUID != queueState.PartitionUID {
		return MutationBatch{}, BatchResult{}, Effects{}, errors.New("ClaimBatch apply context 与逻辑视图身份不一致")
	}
	if command.QueueUID != queueState.QueueUID || command.PartitionUID != queueState.PartitionUID {
		result := BatchResult{Items: make([]Result, len(command.Items))}
		for i := range result.Items {
			result.Items[i].Code = CodeQueueIDMismatch
		}
		return MutationBatch{}, result, Effects{}, nil
	}

	result := BatchResult{Items: make([]Result, len(command.Items))}
	if command.LifecycleEpoch != queueState.Fence.Epoch {
		for i := range result.Items {
			result.Items[i].Code = CodeStaleFence
		}
		return MutationBatch{}, result, Effects{}, nil
	}

	overlay := newBatchOverlay(view)
	effects := Effects{}
	for i, item := range command.Items {
		itemCommand := Command{
			Kind:         CmdClaim,
			QueueUID:     command.QueueUID,
			PartitionUID: command.PartitionUID,
			EntryID:      item.EntryID,
			Generation:   item.Generation,
			Claim:        &item.Input,
		}
		position := ctx.Position
		position.Ordinal = uint32(i)
		itemCtx := ApplyContext{QueueUID: ctx.QueueUID, PartitionUID: ctx.PartitionUID, Position: position}
		candidate, itemResult, itemEffects, err := Reduce(overlay, itemCommand, itemCtx)
		if err != nil {
			return MutationBatch{}, BatchResult{}, Effects{}, fmt.Errorf("ClaimBatch 第 %d 项 reducer 内部错误: %w", i, err)
		}
		result.Items[i] = itemResult
		if itemResult.Code == CodeApplied {
			// 成功项立即进入 overlay，后续项读取的状态与单索引顺序一致。
			overlay.add(candidate)
			effects.Timers = append(effects.Timers, itemEffects.Timers...)
			effects.NotifyReady = append(effects.NotifyReady, itemEffects.NotifyReady...)
			effects.Events = append(effects.Events, itemEffects.Events...)
		}
	}
	return overlay.mutation(), result, effects, nil
}
