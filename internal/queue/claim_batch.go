package queue

import (
	"errors"
	"fmt"
)

// ClaimBatchItem 是单个任务的确定性领取输入。
type ClaimBatchItem struct {
	EntryID    EntryID
	Generation uint64
	Input      ClaimInput
}

// ClaimBatchCommand 是一个分区中按输入顺序执行的领取批次。
type ClaimBatchCommand struct {
	QueueUID       QueueUID
	PartitionUID   PartitionUID
	LifecycleEpoch uint64
	Items          []ClaimBatchItem
}

func (c ClaimBatchCommand) Validate() error {
	if !validSizedUTF8(string(c.QueueUID), 1, 128) || !validSizedUTF8(string(c.PartitionUID), 1, 128) {
		return errors.New("ClaimBatch Queue UID 和 Partition UID 必须是 1 到 128 字节的合法 UTF-8")
	}
	if c.LifecycleEpoch == 0 {
		return errors.New("ClaimBatch lifecycle epoch 必须大于零")
	}
	if len(c.Items) == 0 || len(c.Items) > 32 {
		return errors.New("ClaimBatch 项数必须为 1 到 32")
	}
	seen := make(map[EntryID]struct{}, len(c.Items))
	for i, item := range c.Items {
		if err := item.EntryID.Validate(); err != nil {
			return fmt.Errorf("ClaimBatch 第 %d 项 EntryID 无效: %w", i, err)
		}
		if item.EntryID.PartitionUID != c.PartitionUID {
			return fmt.Errorf("ClaimBatch 第 %d 项属于其他分区", i)
		}
		if _, exists := seen[item.EntryID]; exists {
			return fmt.Errorf("ClaimBatch 第 %d 项重复选择了同一任务", i)
		}
		seen[item.EntryID] = struct{}{}
		command := Command{
			Kind:         CmdClaim,
			QueueUID:     c.QueueUID,
			PartitionUID: c.PartitionUID,
			EntryID:      item.EntryID,
			Generation:   item.Generation,
			Claim:        &item.Input,
		}
		if err := command.Validate(); err != nil {
			return fmt.Errorf("ClaimBatch 第 %d 项无效: %w", i, err)
		}
	}
	return nil
}

func (c ClaimBatchCommand) Clone() ClaimBatchCommand {
	c.Items = append([]ClaimBatchItem(nil), c.Items...)
	return c
}
