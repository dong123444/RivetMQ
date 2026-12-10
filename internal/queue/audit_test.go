package queue

import (
	"strings"
	"testing"
	"time"
)

func TestAuditPolicyAndContextValidation(t *testing.T) {
	policy := DefaultAuditPolicy(4)
	if policy.PolicyVersion != 4 || policy.RetainFor != 30*24*time.Hour {
		t.Fatalf("默认审计保留策略错误：%+v", policy)
	}
	if err := policy.Validate(); err != nil {
		t.Fatalf("默认策略应合法：%v", err)
	}
	valid := validAuditContext()
	if err := valid.Validate(); err != nil {
		t.Fatalf("有效审计上下文被拒绝：%v", err)
	}
	cases := []struct {
		name string
		edit func(*AuditContext)
	}{
		{"action 空值", func(a *AuditContext) { a.ActionID = "" }},
		{"action 超长", func(a *AuditContext) { a.ActionID = ActionID(strings.Repeat("a", 129)) }},
		{"principal 非法 UTF-8", func(a *AuditContext) { a.Principal = string([]byte{0xff}) }},
		{"reason 空值", func(a *AuditContext) { a.Reason = "" }},
		{"reason 超长", func(a *AuditContext) { a.Reason = strings.Repeat("界", 342) }},
		{"目标状态不是 DLQ", func(a *AuditContext) { a.Target.ExpectedState = StateAvailable }},
		{"审计策略版本为零", func(a *AuditContext) { a.Policy.PolicyVersion = 0 }},
		{"审计保留期为零", func(a *AuditContext) { a.Policy.RetainFor = 0 }},
		{"展示字段非法 UTF-8", func(a *AuditContext) { a.Source = string([]byte{0xff}) }},
		{"展示字段超长", func(a *AuditContext) { a.RequestID = strings.Repeat("x", 257) }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			value := valid
			tc.edit(&value)
			if err := value.Validate(); err == nil {
				t.Fatal("非法审计上下文通过校验")
			}
		})
	}
}

func TestAdminCommandUnionAndTargetContract(t *testing.T) {
	valid := validAdminTestCommand(CmdRedrive)
	if err := valid.Validate(); err != nil {
		t.Fatalf("有效 Redrive 命令被拒绝：%v", err)
	}
	invalid := []struct {
		name string
		edit func(*Command)
	}{
		{"缺少 Admin", func(c *Command) { c.Admin = nil }},
		{"多带 payload", func(c *Command) { c.Prune = &PruneInput{Through: 1} }},
		{"外层 generation 与目标不同", func(c *Command) { c.Admin.Audit.Target.Generation++ }},
		{"Operation 与 kind 不同", func(c *Command) { c.Admin.Audit.Operation = CmdDiscard }},
		{"Discard 带新策略", func(c *Command) { c.Kind = CmdDiscard; c.Admin.Audit.Operation = CmdDiscard }},
		{"Prune 目标不为空", func(c *Command) {
			*c = Command{Kind: CmdPruneAuditRecords, QueueUID: "queue-a", PartitionUID: "partition-a", EntryID: EntryID{PartitionUID: "partition-a", Position: Position{Index: 1}}, Prune: &PruneInput{Through: 1}}
		}},
		{"Prune through 为零", func(c *Command) {
			*c = Command{Kind: CmdPruneAuditRecords, QueueUID: "queue-a", PartitionUID: "partition-a", Prune: &PruneInput{}}
		}},
	}
	for _, tc := range invalid {
		t.Run(tc.name, func(t *testing.T) {
			cmd := cloneCommand(valid)
			admin := *cmd.Admin
			cmd.Admin = &admin
			tc.edit(&cmd)
			if err := cmd.Validate(); err == nil {
				t.Fatal("非法管理命令通过 union 校验")
			}
		})
	}
	mark := Command{Kind: CmdMarkRedriveEligible, QueueUID: "queue-a", PartitionUID: "partition-a", EntryID: valid.EntryID, Generation: 0, Eligible: &MarkRedriveEligibleInput{ExpectedDLQPosition: Position{Index: 7}}}
	if err := mark.Validate(); err != nil {
		t.Fatalf("合法 generation=0 的 Mark 命令被拒绝：%v", err)
	}
}

func TestAuditRecordAndActionReceiptRequireLinkedIdentity(t *testing.T) {
	ctx := validAuditContext()
	auditID := AuditID{OwnerGroupUID: ctx.OwnerGroupUID, Position: Position{Index: 12}}
	result := Result{Code: CodeApplied, EntryID: ctx.Target.EntryID, Generation: ctx.Target.Generation + 1, AppliedPosition: auditID.Position, ActionID: ctx.ActionID, AuditID: auditID}
	record := AuditRecord{ID: auditID, Sequence: 1, Context: ctx, BeforeState: StateDLQ, AfterState: StateAvailable, TargetFound: true, Result: result}
	if err := record.Validate(); err != nil {
		t.Fatalf("有效审计记录被拒绝：%v", err)
	}
	receipt := AdminActionReceipt{OwnerGroupUID: ctx.OwnerGroupUID, ActionID: ctx.ActionID, Sequence: 1, Fingerprint: [32]byte{1}, AuditID: auditID, AuditSequence: 1, RetainFor: time.Hour, FirstResult: result}
	if err := receipt.Validate(); err != nil {
		t.Fatalf("有效管理 action 回执被拒绝：%v", err)
	}
	record.Context.OwnerGroupUID = "owner-b"
	if err := record.Validate(); err == nil {
		t.Fatal("OwnerGroup 不一致的审计记录通过校验")
	}
	receipt.FirstResult.ActionID = "other"
	if err := receipt.Validate(); err == nil {
		t.Fatal("action ID 不一致的回执通过校验")
	}
}

func TestAuditRecordRejectsCorruptFirstResultEvidence(t *testing.T) {
	ctx := validAuditContext()
	auditID := AuditID{OwnerGroupUID: ctx.OwnerGroupUID, Position: Position{Index: 12}}
	valid := AuditRecord{ID: auditID, Sequence: 1, Context: ctx, BeforeState: StateDLQ, AfterState: StateAvailable, TargetFound: true, Result: Result{Code: CodeApplied, EntryID: ctx.Target.EntryID, Generation: 1, AppliedPosition: auditID.Position, ActionID: ctx.ActionID, AuditID: auditID}}
	for _, tc := range []struct {
		name string
		edit func(*AuditRecord)
	}{
		{"首次结果不能是重放", func(r *AuditRecord) { r.Result.Code = CodeAlreadyApplied }},
		{"首次结果位置必须等于审计位置", func(r *AuditRecord) { r.Result.AppliedPosition.Index++ }},
		{"首次结果必须指向审计目标", func(r *AuditRecord) { r.Result.EntryID.Position.Index++ }},
		{"Redrive 成功结果 generation 加一", func(r *AuditRecord) { r.Result.Generation = 0 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			record := valid
			tc.edit(&record)
			if err := record.Validate(); err == nil {
				t.Fatal("损坏的首次管理结果被接受")
			}
		})
	}
}

func validAuditContext() AuditContext {
	id := EntryID{PartitionUID: "partition-a", Position: Position{Index: 3}}
	target := AdminTarget{QueueUID: "queue-a", PartitionUID: "partition-a", EntryID: id, ExpectedState: StateDLQ}
	return AuditContext{OwnerGroupUID: "owner-a", ActionID: "action-a", Principal: "admin-test", Operation: CmdRedrive, Target: target, Reason: "人工处理死信", Policy: DefaultAuditPolicy(1)}
}

func TestAuditFirstResultsRejectUnknownCodes(t *testing.T) {
	ctx, id, result := testAuditFixture()
	result.Code = ResultCode("UNRECOGNIZED")
	r := AuditRecord{ID: result.AuditID, Sequence: 1, Context: ctx, Result: result}
	if r.Validate() == nil {
		t.Fatal("审计接受未知首次结果码")
	}
	a := AdminActionReceipt{OwnerGroupUID: ctx.OwnerGroupUID, ActionID: ctx.ActionID, Sequence: 1, AuditID: result.AuditID, AuditSequence: 1, RetainFor: time.Hour, FirstResult: result}
	if a.Validate() == nil {
		t.Fatal("action 接受未知首次结果码")
	}
	if id != (ctx.Target.EntryID) {
		t.Fatal("测试目标不一致")
	}
}

func validAdminTestCommand(kind CommandKind) Command {
	ctx := validAuditContext()
	ctx.Operation = kind
	ctx.Target.Generation = 0
	cmd := Command{Kind: kind, QueueUID: ctx.Target.QueueUID, PartitionUID: ctx.Target.PartitionUID, EntryID: ctx.Target.EntryID, Admin: &AdminInput{ExpectedState: StateDLQ, NewPolicy: DefaultTaskPolicy(2), Audit: ctx}}
	if kind == CmdDiscard {
		cmd.Admin.NewPolicy = TaskPolicySnapshot{}
	}
	return cmd
}
