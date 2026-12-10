package meta

import (
	"testing"

	"github.com/dong123444/RivetMQ/internal/queue"
)

func TestOperationProjectionKeepsFirstReceiptAndPlanned(t *testing.T) {
	audit := validReplicaReplacementAuditForTest(CodeApplied)
	record := audit.AfterReplicaReplacement.Clone()
	receipt := ActionReceipt{ActionID: audit.Context.ActionID, Fingerprint: audit.Fingerprint, AuditSequence: audit.Sequence, FirstResult: audit.Result}
	got, err := ProjectLegacyOperation(record.ClusterUID, record.MetaGroupUID, receipt, audit, &record)
	if err != nil {
		t.Fatal(err)
	}
	if got.FirstResult != receipt.FirstResult || got.Execution == nil || got.Execution.Phase != "PLANNED" || got.Execution.Revision != 1 || got.Execution.Completed {
		t.Fatalf("首次回执或执行视图错误: %#v", got)
	}
	clone := got.Clone()
	clone.Execution.Phase = "changed"
	if got.Execution.Phase != "PLANNED" {
		t.Fatal("执行视图别名泄漏")
	}
}

func TestOperationProjectionRejectsBrokenBindings(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*ActionReceipt, *AuditRecord, *ReplicaReplacementRecord)
	}{
		{"action", func(r *ActionReceipt, _ *AuditRecord, _ *ReplicaReplacementRecord) { r.ActionID = "other" }},
		{"fingerprint", func(r *ActionReceipt, _ *AuditRecord, _ *ReplicaReplacementRecord) { r.Fingerprint[0]++ }},
		{"audit sequence", func(r *ActionReceipt, _ *AuditRecord, _ *ReplicaReplacementRecord) { r.AuditSequence++ }},
		{"first result", func(r *ActionReceipt, _ *AuditRecord, _ *ReplicaReplacementRecord) { r.FirstResult.Code = CodeConflict }},
		{"first result position", func(r *ActionReceipt, _ *AuditRecord, _ *ReplicaReplacementRecord) {
			r.FirstResult.AppliedPosition.Index++
		}},
		{"audit position", func(_ *ActionReceipt, a *AuditRecord, _ *ReplicaReplacementRecord) { a.Position.Index++ }},
		{"audit scope", func(_ *ActionReceipt, a *AuditRecord, _ *ReplicaReplacementRecord) { a.Context.ActionID = "other" }},
		{"replacement scope", func(_ *ActionReceipt, _ *AuditRecord, rr *ReplicaReplacementRecord) { rr.ClusterUID = "other" }},
		{"replacement meta scope", func(_ *ActionReceipt, _ *AuditRecord, rr *ReplicaReplacementRecord) { rr.MetaGroupUID = "other" }},
		{"replacement content", func(_ *ActionReceipt, _ *AuditRecord, rr *ReplicaReplacementRecord) { rr.TargetNodeUID = "other" }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			audit := validReplicaReplacementAuditForTest(CodeApplied)
			record := audit.AfterReplicaReplacement.Clone()
			receipt := ActionReceipt{ActionID: audit.Context.ActionID, Fingerprint: audit.Fingerprint, AuditSequence: audit.Sequence, FirstResult: audit.Result}
			tt.mutate(&receipt, &audit, &record)
			if _, err := ProjectLegacyOperation("cluster-a", "meta-group-a", receipt, audit, &record); err == nil {
				t.Fatal("不匹配的操作绑定必须拒绝")
			}
		})
	}
}

func TestOperationProjectionRequiresOnlySuccessfulReplacementRecord(t *testing.T) {
	audit := validReplicaReplacementAuditForTest(CodeApplied)
	receipt := ActionReceipt{ActionID: audit.Context.ActionID, Fingerprint: audit.Fingerprint, AuditSequence: audit.Sequence, FirstResult: audit.Result}
	if _, err := ProjectLegacyOperation("cluster-a", "meta-group-a", receipt, audit, nil); err == nil {
		t.Fatal("成功 replacement 缺记录时必须拒绝")
	}

	audit = validReplicaReplacementAuditForTest(CodeInvalidState)
	record := validMembershipRecordForAuditTest()
	receipt = ActionReceipt{ActionID: audit.Context.ActionID, Fingerprint: audit.Fingerprint, AuditSequence: audit.Sequence, FirstResult: audit.Result}
	if _, err := ProjectLegacyOperation("cluster-a", "meta-group-a", receipt, audit, &record); err == nil {
		t.Fatal("失败 replacement 不能投影出执行意图")
	}
}

func TestCatalogOperationProjectionHasNoExecution(t *testing.T) {
	admin := *metaTestAdmin("catalog-operation")
	position := queue.Position{Index: 9}
	result := Result{Code: CodeApplied, ActionID: admin.ActionID, AuditSequence: 1, AppliedPosition: position, Revision: 1}
	fingerprint := [32]byte{1, 2, 3}
	summary := &CatalogAuditSummary{Revision: 1, NodeCount: 1, AttributesHash: [32]byte{4}}
	state := &CatalogState{Revision: 1, NodeCount: 1, ContentDigest: [32]byte{5}, LastActionID: admin.ActionID, CommitPosition: position}
	audit := AuditRecord{Sequence: 1, Position: position, Context: admin, Kind: CmdEnableControlCatalog, Fingerprint: fingerprint, AfterCatalog: summary, AfterCatalogState: state, Result: result}
	receipt := ActionReceipt{ActionID: admin.ActionID, Fingerprint: fingerprint, AuditSequence: 1, FirstResult: result}
	view, err := ProjectLegacyOperation("cluster-a", "meta-group-a", receipt, audit, nil)
	if err != nil {
		t.Fatal(err)
	}
	if view.Kind != CmdEnableControlCatalog || view.FirstResult != result || view.Execution != nil {
		t.Fatalf("目录操作必须保留首次结果且不伪造 execution: %#v", view)
	}
}

func TestEnrollmentOperationRejectsAlreadyAppliedAsFirstReceipt(t *testing.T) {
	admin := *metaTestAdmin("enrollment-fake-first-result")
	position := queue.Position{Index: 9}
	fingerprint := [32]byte{1}
	summary := &EnrollmentAuditSummary{NodeUID: "node-a", NodeRevision: 1, RequestFingerprint: fingerprint, BindingDigest: [32]byte{2}}
	result := Result{Code: CodeAlreadyApplied, ActionID: admin.ActionID, AuditSequence: 1, AppliedPosition: position, NodeUID: "node-a", Revision: 1}
	audit := AuditRecord{Sequence: 1, Position: position, Context: admin, Kind: CmdEnrollDataNode, Fingerprint: fingerprint, AfterEnrollment: summary, Result: result}
	if err := audit.Validate(); err == nil {
		t.Fatal("ALREADY_APPLIED 不能成为新的 enrollment 首次审计结果")
	}
	view := OperationView{ClusterUID: "cluster-a", MetaGroupUID: "meta-group-a", OperationID: admin.ActionID, Kind: CmdEnrollDataNode, Source: OperationSourceControlOperation, FirstResult: result}
	if err := view.Validate(); err == nil {
		t.Fatal("ALREADY_APPLIED 不能成为 CONTROL_OPERATION 首次结果")
	}
}

func TestReplacementExecutionPhasePairs(t *testing.T) {
	a := validReplicaReplacementAuditForTest(CodeApplied)
	v := OperationView{ClusterUID: "cluster", MetaGroupUID: "meta", OperationID: a.Context.ActionID, Kind: a.Kind, Source: OperationSourceLegacyMeta, FirstResult: a.Result}
	for i, phase := range []string{"PLANNED", "LEARNER_CAUGHT_UP", "JOINT_COMMITTED", "CLEANUP_PENDING"} {
		v.Execution = &OperationExecutionView{Revision: uint64(i + 1), Phase: phase}
		if err := v.Validate(); err != nil {
			t.Fatalf("%s: %v", phase, err)
		}
		v.Execution.Completed = true
		if v.Validate() == nil {
			t.Fatal("待收敛阶段不能报告完成", phase)
		}
	}
}
