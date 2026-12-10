package queue

import (
	"errors"
	"fmt"
)

func (c BatchCommand) Validate() error {
	if c.QueueUID == "" || c.PartitionUID == "" {
		return errors.New("批次 Queue UID 和 Partition UID 不能为空")
	}
	count := 0
	for _, present := range []bool{c.Publish != nil, c.ACK != nil, c.Renew != nil, c.NACK != nil} {
		if present {
			count++
		}
	}
	if count != 1 {
		return errors.New("批次必须且只能携带一个 payload")
	}

	batchCount := func(count int) error {
		if count < 1 || count > 32 {
			return errors.New("批次条数必须为 1 到 32")
		}
		return nil
	}
	noTaskPayload := func() error {
		if c.ACK != nil || c.Renew != nil || c.NACK != nil {
			return errors.New("PublishBatch payload 与命令类型不匹配")
		}
		return nil
	}
	switch c.Kind {
	case CmdPublishBatch:
		if c.Publish == nil || noTaskPayload() != nil {
			return errors.New("PUBLISH_BATCH 必须且只能携带 Publish payload")
		}
		if err := batchCount(len(c.Publish.Envelopes)); err != nil {
			return err
		}
		if err := c.Publish.Policy.Validate(); err != nil {
			return fmt.Errorf("批次冻结策略无效: %w", err)
		}
		for i, envelope := range c.Publish.Envelopes {
			projected := Command{Kind: CmdPublish, QueueUID: c.QueueUID, PartitionUID: c.PartitionUID,
				Publish: &PublishInput{Envelope: envelope, Policy: c.Publish.Policy}}
			if err := projected.Validate(); err != nil {
				return fmt.Errorf("PublishBatch 第 %d 项无效: %w", i, err)
			}
			size, err := EnvelopeEncodedSize(envelope)
			if err != nil {
				return fmt.Errorf("PublishBatch 第 %d 项信封无效: %w", i, err)
			}
			if size > uint64(c.Publish.Policy.MaxMessageBytes) {
				return fmt.Errorf("PublishBatch 第 %d 项信封超过冻结策略上限", i)
			}
		}
	case CmdACKBatch:
		if c.ACK == nil || c.Publish != nil || c.Renew != nil || c.NACK != nil {
			return errors.New("ACK_BATCH 必须且只能携带 ACK payload")
		}
		if err := batchCount(len(c.ACK.Items)); err != nil {
			return err
		}
		for i, item := range c.ACK.Items {
			projected := Command{Kind: CmdACK, QueueUID: c.QueueUID, PartitionUID: c.PartitionUID,
				EntryID: item.EntryID, Generation: item.Generation, ACK: &ACKInput{TokenHash: item.TokenHash}}
			if err := projected.Validate(); err != nil {
				return fmt.Errorf("AckBatch 第 %d 项无效: %w", i, err)
			}
		}
	case CmdRenewBatch:
		if c.Renew == nil || c.Publish != nil || c.ACK != nil || c.NACK != nil {
			return errors.New("RENEW_BATCH 必须且只能携带 Renew payload")
		}
		if err := batchCount(len(c.Renew.Items)); err != nil {
			return err
		}
		for i, item := range c.Renew.Items {
			projected := Command{Kind: CmdRenew, QueueUID: c.QueueUID, PartitionUID: c.PartitionUID,
				EntryID: item.EntryID, Generation: item.Generation, Renew: &item.Input}
			if err := projected.Validate(); err != nil {
				return fmt.Errorf("RenewBatch 第 %d 项无效: %w", i, err)
			}
		}
	case CmdNACKBatch:
		if c.NACK == nil || c.Publish != nil || c.ACK != nil || c.Renew != nil {
			return errors.New("NACK_BATCH 必须且只能携带 NACK payload")
		}
		if err := batchCount(len(c.NACK.Items)); err != nil {
			return err
		}
		for i, item := range c.NACK.Items {
			kind := CmdRetryableNACK
			if item.Permanent {
				kind = CmdPermanentNACK
			}
			projected := Command{Kind: kind, QueueUID: c.QueueUID, PartitionUID: c.PartitionUID,
				EntryID: item.EntryID, Generation: item.Generation, NACK: &item.Input}
			if err := projected.Validate(); err != nil {
				return fmt.Errorf("NackBatch 第 %d 项无效: %w", i, err)
			}
		}
	default:
		return errors.New("未知批次命令类型")
	}
	return nil
}
