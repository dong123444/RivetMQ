package queue

import (
	"errors"
	"time"
	"unicode/utf8"
)

type ActionID string

type AuditID struct {
	OwnerGroupUID OwnerGroupUID
	Position      Position
}

type AuditPolicySnapshot struct {
	PolicyVersion uint64
	RetainFor     time.Duration
}

type AdminTarget struct {
	QueueUID      QueueUID
	PartitionUID  PartitionUID
	EntryID       EntryID
	Generation    uint64
	ExpectedState TaskState
}

type AuditContext struct {
	OwnerGroupUID    OwnerGroupUID
	ActionID         ActionID
	Principal        string
	Operation        CommandKind
	Target           AdminTarget
	Reason           string
	RequestID        string
	Source           string
	ObservedWallTime string
	Policy           AuditPolicySnapshot
}

type AdminInput struct {
	ExpectedState TaskState
	NewPolicy     TaskPolicySnapshot
	Audit         AuditContext
}

type MarkRedriveEligibleInput struct {
	ExpectedDLQPosition Position
}

type PruneInput struct {
	ExpectedWatermark RetentionSequence
	Through           RetentionSequence
}

type AuditRecord struct {
	ID          AuditID
	Sequence    RetentionSequence
	Context     AuditContext
	BeforeState TaskState
	AfterState  TaskState
	TargetFound bool
	Result      Result
}

type AdminActionReceipt struct {
	OwnerGroupUID OwnerGroupUID
	ActionID      ActionID
	Sequence      RetentionSequence
	Fingerprint   [32]byte
	AuditID       AuditID
	AuditSequence RetentionSequence
	RetainFor     time.Duration
	FirstResult   Result
}

func DefaultAuditPolicy(version uint64) AuditPolicySnapshot {
	return AuditPolicySnapshot{PolicyVersion: version, RetainFor: 30 * 24 * time.Hour}
}

func (p AuditPolicySnapshot) Validate() error {
	if p.PolicyVersion == 0 || p.RetainFor <= 0 {
		return errors.New("审计策略版本和保留期必须大于零")
	}
	return nil
}

func (a AuditContext) Validate() error {
	if a.OwnerGroupUID == "" {
		return errors.New("审计 OwnerGroupUID 不能为空")
	}
	if !validSizedUTF8(string(a.ActionID), 1, 128) {
		return errors.New("ActionID 必须是 1 到 128 字节的合法 UTF-8")
	}
	if !validSizedUTF8(a.Principal, 1, 256) {
		return errors.New("Principal 必须是 1 到 256 字节的合法 UTF-8")
	}
	if !validSizedUTF8(a.Reason, 1, 1024) {
		return errors.New("Reason 必须是 1 到 1024 字节的合法 UTF-8")
	}
	if a.Operation != CmdRedrive && a.Operation != CmdForceRedrive && a.Operation != CmdDiscard {
		return errors.New("审计 Operation 必须是管理业务命令")
	}
	if a.Target.QueueUID == "" || a.Target.PartitionUID == "" || a.Target.EntryID.PartitionUID != a.Target.PartitionUID {
		return errors.New("管理审计目标身份不完整或不一致")
	}
	if err := a.Target.EntryID.Validate(); err != nil {
		return err
	}
	if a.Target.ExpectedState != StateDLQ {
		return errors.New("管理审计目标状态必须为 DLQ")
	}
	for _, field := range []struct {
		name  string
		value string
	}{
		{"RequestID", a.RequestID}, {"Source", a.Source}, {"ObservedWallTime", a.ObservedWallTime},
	} {
		if !validSizedUTF8(field.value, 0, 256) {
			return errors.New(field.name + " 必须是最多 256 字节的合法 UTF-8")
		}
	}
	return a.Policy.Validate()
}

func (r AuditRecord) Validate() error {
	if r.ID.OwnerGroupUID == "" || r.Sequence == 0 {
		return errors.New("审计记录缺少作用域或稠密序号")
	}
	if err := r.ID.Position.Validate(); err != nil {
		return err
	}
	if err := r.Context.Validate(); err != nil {
		return err
	}
	if r.ID.OwnerGroupUID != r.Context.OwnerGroupUID {
		return errors.New("审计记录 ID 与上下文 OwnerGroup 不一致")
	}
	if r.TargetFound {
		if !knownTaskState(r.BeforeState) || !knownTaskState(r.AfterState) {
			return errors.New("命中目标的审计记录必须保存有效状态")
		}
	} else if r.BeforeState != "" || r.AfterState != "" {
		return errors.New("未命中目标的审计记录状态必须为零值")
	}
	if r.Result.ActionID != r.Context.ActionID || r.Result.AuditID != r.ID {
		return errors.New("审计记录与管理结果的 action/audit 关联不一致")
	}
	if !validAdminFirstCode(r.Result.Code) || r.Result.EntryID != r.Context.Target.EntryID || r.Result.AppliedPosition != r.ID.Position {
		return errors.New("审计记录首次结果不能是重试结果，且必须关联目标和审计位置")
	}
	if err := r.Result.AppliedPosition.Validate(); err != nil {
		return err
	}
	expectedGeneration := r.Context.Target.Generation
	if r.Result.Code == CodeApplied && r.Context.Operation != CmdDiscard {
		if expectedGeneration == ^uint64(0) {
			return errors.New("generation 溢出目标不能保存成功 Redrive 结果")
		}
		expectedGeneration++
	}
	if r.Result.Generation != expectedGeneration {
		return errors.New("首次管理结果 generation 与操作结果不一致")
	}
	return nil
}

func (r AdminActionReceipt) Validate() error {
	if r.OwnerGroupUID == "" || !validSizedUTF8(string(r.ActionID), 1, 128) || r.Sequence == 0 || r.AuditSequence == 0 || r.RetainFor <= 0 {
		return errors.New("管理 action 回执的作用域、标识、序号或保留期非法")
	}
	if r.AuditID.OwnerGroupUID != r.OwnerGroupUID || r.FirstResult.ActionID != r.ActionID || r.FirstResult.AuditID != r.AuditID {
		return errors.New("管理 action 回执与审计关联不一致")
	}
	if err := r.AuditID.Position.Validate(); err != nil {
		return err
	}
	if err := r.FirstResult.AppliedPosition.Validate(); err != nil {
		return err
	}
	if !validAdminFirstCode(r.FirstResult.Code) || r.FirstResult.AppliedPosition != r.AuditID.Position {
		return errors.New("首次管理结果位置非法或被误标为重试")
	}
	return nil
}

func validAdminFirstCode(code ResultCode) bool {
	switch code {
	case CodeApplied, CodeStaleFence, CodeConflict, CodeInvalidState, CodeNotFound, CodeQueueIDMismatch, CodeQueueDeleted:
		return true
	default:
		return false
	}
}

func validSizedUTF8(value string, min, max int) bool {
	return utf8.ValidString(value) && len(value) >= min && len(value) <= max
}

func knownTaskState(state TaskState) bool {
	switch state {
	case StateAvailable, StateLeased, StateRetryPending, StateDLQ, StateCompleted, StateDiscarded:
		return true
	default:
		return false
	}
}
