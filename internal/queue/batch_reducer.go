package queue

import (
	"errors"
	"fmt"
)

func ReduceBatch(view ReadView, command BatchCommand, ctx ApplyContext) (MutationBatch, BatchResult, Effects, error) {
	if err := ctx.Validate(); err != nil || ctx.Position.Ordinal != 0 {
		if err == nil {
			err = errors.New("批次 apply context 的 ordinal 必须为零")
		}
		return MutationBatch{}, BatchResult{}, Effects{}, fmt.Errorf("批次 apply context 无效: %w", err)
	}
	if view == nil {
		return MutationBatch{}, BatchResult{}, Effects{}, errors.New("批次逻辑视图缺失")
	}
	if err := command.Validate(); err != nil {
		return MutationBatch{}, BatchResult{}, Effects{}, fmt.Errorf("批次命令无效: %w", err)
	}
	queue := view.Queue()
	if err := queue.Validate(); err != nil {
		return MutationBatch{}, BatchResult{}, Effects{}, fmt.Errorf("批次队列逻辑记录无效: %w", err)
	}
	if ctx.QueueUID != queue.QueueUID || ctx.PartitionUID != queue.PartitionUID {
		return MutationBatch{}, BatchResult{}, Effects{}, errors.New("批次 apply context 与逻辑视图身份不一致")
	}
	count := batchInputCount(command)
	result := BatchResult{Items: make([]Result, 0, count)}
	overlay := newBatchOverlay(view)
	effects := Effects{}
	for i := 0; i < count; i++ {
		item, err := batchItemCommand(command, i)
		if err != nil {
			return MutationBatch{}, BatchResult{}, Effects{}, err
		}
		position := ctx.Position
		position.Ordinal = uint32(i)
		itemCtx := ApplyContext{QueueUID: ctx.QueueUID, PartitionUID: ctx.PartitionUID, Position: position}
		candidate, itemResult, itemEffects, err := Reduce(overlay, item, itemCtx)
		if err != nil {
			return MutationBatch{}, BatchResult{}, Effects{}, fmt.Errorf("批次第 %d 项 reducer 内部错误: %w", i, err)
		}
		if command.Kind == CmdPublishBatch && itemResult.Code != CodeApplied {
			whole := BatchResult{Items: make([]Result, count)}
			for j := range whole.Items {
				whole.Items[j].Code = itemResult.Code
			}
			return MutationBatch{}, whole, Effects{}, nil
		}
		result.Items = append(result.Items, itemResult)
		overlay.add(candidate)
		effects.Timers = append(effects.Timers, itemEffects.Timers...)
		effects.NotifyReady = append(effects.NotifyReady, itemEffects.NotifyReady...)
		effects.Events = append(effects.Events, itemEffects.Events...)
	}
	return overlay.mutation(), result, effects, nil
}

func batchInputCount(command BatchCommand) int {
	switch command.Kind {
	case CmdPublishBatch:
		return len(command.Publish.Envelopes)
	case CmdACKBatch:
		return len(command.ACK.Items)
	case CmdRenewBatch:
		return len(command.Renew.Items)
	case CmdNACKBatch:
		return len(command.NACK.Items)
	default:
		return 0
	}
}

func batchItemCommand(command BatchCommand, index int) (Command, error) {
	item := Command{QueueUID: command.QueueUID, PartitionUID: command.PartitionUID}
	switch command.Kind {
	case CmdPublishBatch:
		item.Kind = CmdPublish
		item.Publish = &PublishInput{Envelope: command.Publish.Envelopes[index].Clone(), Policy: command.Publish.Policy}
	case CmdACKBatch:
		value := command.ACK.Items[index]
		item.Kind, item.EntryID, item.Generation = CmdACK, value.EntryID, value.Generation
		item.ACK = &ACKInput{TokenHash: value.TokenHash}
	case CmdRenewBatch:
		value := command.Renew.Items[index]
		item.Kind, item.EntryID, item.Generation = CmdRenew, value.EntryID, value.Generation
		input := value.Input
		item.Renew = &input
	case CmdNACKBatch:
		value := command.NACK.Items[index]
		item.Kind = CmdRetryableNACK
		if value.Permanent {
			item.Kind = CmdPermanentNACK
		}
		item.EntryID, item.Generation = value.EntryID, value.Generation
		input := value.Input
		item.NACK = &input
	default:
		return Command{}, errors.New("未知批次 item 类型")
	}
	return item, nil
}
