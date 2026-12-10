package queue

import (
	"errors"
	"fmt"
	"time"
)

type CommandKind string

const (
	CmdPublish               CommandKind = "PUBLISH"
	CmdClaim                 CommandKind = "CLAIM"
	CmdRenew                 CommandKind = "RENEW"
	CmdACK                   CommandKind = "ACK"
	CmdExpire                CommandKind = "EXPIRE"
	CmdRetryableNACK         CommandKind = "RETRYABLE_NACK"
	CmdPermanentNACK         CommandKind = "PERMANENT_NACK"
	CmdRetryReady            CommandKind = "RETRY_READY"
	CmdQueueFence            CommandKind = "QUEUE_FENCE"
	CmdRedrive               CommandKind = "REDRIVE"
	CmdForceRedrive          CommandKind = "FORCE_REDRIVE"
	CmdDiscard               CommandKind = "DISCARD"
	CmdMarkRedriveEligible   CommandKind = "MARK_REDRIVE_ELIGIBLE"
	CmdPruneTerminalReceipts CommandKind = "PRUNE_TERMINAL_RECEIPTS"
	CmdPruneAuditRecords     CommandKind = "PRUNE_AUDIT_RECORDS"
	CmdPruneAdminActions     CommandKind = "PRUNE_ADMIN_ACTIONS"
)

type Command struct {
	Kind         CommandKind
	QueueUID     QueueUID
	PartitionUID PartitionUID
	EntryID      EntryID
	Generation   uint64
	Publish      *PublishInput
	Claim        *ClaimInput
	Renew        *RenewInput
	ACK          *ACKInput
	Expire       *ExpireInput
	NACK         *NACKInput
	RetryReady   *RetryReadyInput
	Fence        *QueueFenceInput
	Admin        *AdminInput
	Eligible     *MarkRedriveEligibleInput
	Prune        *PruneInput
}

type PublishInput struct {
	Envelope MessageEnvelope
	Policy   TaskPolicySnapshot
}
type ClaimInput struct {
	ExpectedReadySequence Position
	TokenHash             TokenHash
	LeaseDuration         time.Duration
}
type RenewInput struct {
	TokenHash        TokenHash
	ExpectedRevision uint64
	LeaseDuration    time.Duration
}
type ACKInput struct{ TokenHash TokenHash }
type ExpireInput struct {
	TokenHash           TokenHash
	ExpectedRevision    uint64
	RetryDelay          time.Duration
	NextRetryGeneration uint64
}
type NACKInput struct {
	TokenHash           TokenHash
	ExpectedRevision    uint64
	RetryDelay          time.Duration
	NextRetryGeneration uint64
	Reason              string
}
type RetryReadyInput struct{ ExpectedRetryGeneration uint64 }
type QueueFenceInput struct {
	Epoch uint64
	Mode  QueueMode
}

func (c Command) Validate() error {
	if c.QueueUID == "" || c.PartitionUID == "" {
		return errors.New("Queue UID 和 Partition UID 不能为空")
	}
	payloadCount := 0
	for _, present := range []bool{c.Publish != nil, c.Claim != nil, c.Renew != nil, c.ACK != nil, c.Expire != nil, c.NACK != nil, c.RetryReady != nil, c.Fence != nil, c.Admin != nil, c.Eligible != nil, c.Prune != nil} {
		if present {
			payloadCount++
		}
	}
	if payloadCount != 1 {
		return errors.New("命令必须且只能携带一个 payload")
	}
	noTarget := func() error {
		if c.EntryID != (EntryID{}) || c.Generation != 0 {
			return errors.New("该命令不能携带任务 EntryID 或 generation")
		}
		return nil
	}
	taskTarget := func() error {
		if err := c.EntryID.Validate(); err != nil {
			return err
		}
		if c.EntryID.PartitionUID != c.PartitionUID {
			return errors.New("EntryID 的 Partition UID 与命令不一致")
		}
		return nil
	}
	switch c.Kind {
	case CmdPublish:
		if c.Publish == nil {
			return errors.New("PUBLISH payload 缺失")
		}
		if err := noTarget(); err != nil {
			return err
		}
		if err := ValidateMessageID(c.Publish.Envelope.Metadata.MessageID); err != nil {
			return err
		}
		if err := c.Publish.Policy.Validate(); err != nil {
			return err
		}
		return validateEnvelopeMetadata(c.Publish.Envelope.Metadata)
	case CmdClaim:
		if c.Claim == nil {
			return errors.New("CLAIM payload 缺失")
		}
		if err := taskTarget(); err != nil {
			return err
		}
		if err := c.Claim.ExpectedReadySequence.Validate(); err != nil {
			return fmt.Errorf("expected ready sequence: %w", err)
		}
		if c.Claim.LeaseDuration <= 0 {
			return errors.New("Claim 租约时长必须大于零")
		}
	case CmdRenew:
		if c.Renew == nil {
			return errors.New("RENEW payload 缺失")
		}
		if err := taskTarget(); err != nil {
			return err
		}
		if c.Renew.ExpectedRevision == 0 {
			return errors.New("Renew expected revision 必须大于零")
		}
		if c.Renew.LeaseDuration <= 0 {
			return errors.New("Renew 租约时长必须大于零")
		}
	case CmdACK:
		if c.ACK == nil {
			return errors.New("ACK payload 缺失")
		}
		if err := taskTarget(); err != nil {
			return err
		}
	case CmdExpire:
		if c.Expire == nil {
			return errors.New("EXPIRE payload 缺失")
		}
		if err := taskTarget(); err != nil {
			return err
		}
		if c.Expire.ExpectedRevision == 0 {
			return errors.New("Expire expected revision 必须大于零")
		}
		if c.Expire.RetryDelay < 0 {
			return errors.New("Expire retry delay 不能为负数")
		}
	case CmdRetryableNACK, CmdPermanentNACK:
		if c.NACK == nil {
			return errors.New("NACK payload 缺失")
		}
		if err := taskTarget(); err != nil {
			return err
		}
		if c.NACK.ExpectedRevision == 0 {
			return errors.New("NACK expected revision 必须大于零")
		}
		if c.NACK.RetryDelay < 0 {
			return errors.New("NACK retry delay 不能为负数")
		}
		if len(c.NACK.Reason) > 1024 {
			return errors.New("NACK reason 最多 1 KiB")
		}
	case CmdRetryReady:
		if c.RetryReady == nil {
			return errors.New("RETRY_READY payload 缺失")
		}
		if err := taskTarget(); err != nil {
			return err
		}
		if c.RetryReady.ExpectedRetryGeneration == 0 {
			return errors.New("expected retry generation 必须大于零")
		}
	case CmdQueueFence:
		if c.Fence == nil {
			return errors.New("QUEUE_FENCE payload 缺失")
		}
		if err := noTarget(); err != nil {
			return err
		}
		if err := validateFenceInput(*c.Fence); err != nil {
			return err
		}
	case CmdRedrive, CmdForceRedrive, CmdDiscard:
		if c.Admin == nil {
			return errors.New("管理命令缺少 Admin payload")
		}
		if err := taskTarget(); err != nil {
			return err
		}
		if c.Admin.ExpectedState != StateDLQ || c.Admin.Audit.Operation != c.Kind {
			return errors.New("管理命令 ExpectedState 或审计 Operation 不匹配")
		}
		if c.Admin.Audit.Target.QueueUID != c.QueueUID || c.Admin.Audit.Target.PartitionUID != c.PartitionUID || c.Admin.Audit.Target.EntryID != c.EntryID || c.Admin.Audit.Target.Generation != c.Generation || c.Admin.Audit.Target.ExpectedState != c.Admin.ExpectedState {
			return errors.New("管理命令审计目标与外层命令不匹配")
		}
		if err := c.Admin.Audit.Validate(); err != nil {
			return err
		}
		if c.Kind == CmdDiscard {
			if c.Admin.NewPolicy != (TaskPolicySnapshot{}) {
				return errors.New("Discard 不接受新任务策略")
			}
		} else if err := c.Admin.NewPolicy.Validate(); err != nil {
			return err
		}
	case CmdMarkRedriveEligible:
		if c.Eligible == nil {
			return errors.New("MarkRedriveEligible 缺少 Eligible payload")
		}
		if err := taskTarget(); err != nil {
			return err
		}
		if err := c.Eligible.ExpectedDLQPosition.Validate(); err != nil {
			return errors.New("ExpectedDLQPosition 无效")
		}
	case CmdPruneTerminalReceipts, CmdPruneAuditRecords, CmdPruneAdminActions:
		if c.Prune == nil {
			return errors.New("Prune 命令缺少 Prune payload")
		}
		if err := noTarget(); err != nil {
			return err
		}
		if c.Prune.Through == 0 {
			return errors.New("Prune Through 必须大于零")
		}
	default:
		return errors.New("未知命令类型")
	}
	return nil
}

func validateFenceInput(f QueueFenceInput) error {
	if f.Epoch == 0 {
		return errors.New("Queue fence epoch 必须大于零")
	}
	switch f.Mode {
	case ModeActive, ModePausedPublish, ModePausedClaim, ModePausedAll, ModeDraining:
		return nil
	default:
		return errors.New("不支持该 Queue fence mode")
	}
}

func validateEnvelopeMetadata(metadata EnvelopeMetadata) error {
	if len(metadata.RoutingKey) > 256 {
		return errors.New("routing key 最多 256 字节")
	}
	if len(metadata.ContentType) > 128 {
		return errors.New("content type 最多 128 字节")
	}
	if len(metadata.Headers) > 64 {
		return errors.New("headers 最多 64 项")
	}
	totalHeaderBytes := 0
	previous := ""
	for i, header := range metadata.Headers {
		if len(header.Key) < 1 || len(header.Key) > 64 {
			return fmt.Errorf("header %d key 长度必须为 1 到 64 字节", i)
		}
		if len(header.Key) >= len("rivetmq.") && header.Key[:len("rivetmq.")] == "rivetmq." {
			return fmt.Errorf("header %d 使用了保留前缀", i)
		}
		for _, ch := range []byte(header.Key) {
			if !((ch >= 'a' && ch <= 'z') || (ch >= '0' && ch <= '9') || ch == '-' || ch == '_' || ch == '.') {
				return fmt.Errorf("header %d key 含有非法字符", i)
			}
		}
		if i > 0 && header.Key <= previous {
			return errors.New("headers 必须按 key 严格升序且唯一")
		}
		previous = header.Key
		if len(header.Value) > 4*1024 {
			return fmt.Errorf("header %d value 超过 4 KiB", i)
		}
		totalHeaderBytes += len(header.Key) + len(header.Value)
	}
	if totalHeaderBytes > 16*1024 {
		return errors.New("header keys 和 values 总计超过 16 KiB")
	}
	return nil
}
