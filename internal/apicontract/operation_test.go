package apicontract

import (
	"testing"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

func TestOperationEnumsAppendControlOperationAndEnrolled(t *testing.T) {
	file := apiv1.File_api_rivetmq_api_v1_admin_proto
	for _, want := range []struct {
		enum protoreflect.Name
		name protoreflect.Name
		num  protoreflect.EnumNumber
	}{
		{enum: "OperationSource", name: "OPERATION_SOURCE_CONTROL_OPERATION", num: 2},
		{enum: "OperationPhase", name: "OPERATION_PHASE_ENROLLED", num: 2},
	} {
		descriptor := file.Enums().ByName(want.enum)
		if descriptor == nil || descriptor.Values().ByName(want.name) == nil || descriptor.Values().ByName(want.name).Number() != want.num {
			t.Errorf("%s 缺少 %s=%d", want.enum, want.name, want.num)
		}
	}
}

func validGetOperationResponse() *apiv1.GetOperationResponse {
	return &apiv1.GetOperationResponse{
		ClusterUid: "cluster", MetaGroupUid: "meta", OperationId: "action-1",
		Observation: &apiv1.Observation{MetaGroupUid: "meta", SourceNodeUid: "node-1", ObservedTerm: 2, CommitIndex: 9, AppliedIndex: 8, ReadIndex: 7, Consistency: apiv1.Consistency_CONSISTENCY_LINEARIZABLE},
		Outcome:     apiv1.QueryOutcome_QUERY_OUTCOME_OK,
		Operation: &apiv1.OperationView{
			ClusterUid: "cluster", MetaGroupUid: "meta", OperationId: "action-1", Kind: "UPSERT_ROLE",
			Source:                apiv1.OperationSource_OPERATION_SOURCE_LEGACY_META_ACTION,
			FirstResult:           &apiv1.AdminOperationResult{Code: apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_APPLIED, ActionId: "action-1", AuditSequence: 4, AppliedPosition: &apiv1.Position{Index: 5}, ClusterUid: "cluster", OwnerGroupUid: "meta"},
			ExecutionAvailability: apiv1.OperationExecutionAvailability_OPERATION_EXECUTION_AVAILABILITY_NOT_PROVIDED,
		},
	}
}

func TestValidateGetOperationResponseAcceptsFirstResultAndLegacyPlanned(t *testing.T) {
	response := validGetOperationResponse()
	if err := ValidateGetOperationResponse(response, "cluster", "meta", "action-1"); err != nil {
		t.Fatalf("合法的历史首次结果被拒绝：%v", err)
	}
	response.Operation.Kind = "BEGIN_REPLICA_REPLACEMENT"
	response.Operation.ExecutionAvailability = apiv1.OperationExecutionAvailability_OPERATION_EXECUTION_AVAILABILITY_AVAILABLE
	response.Operation.Execution = &apiv1.OperationExecution{Revision: 1, Phase: apiv1.OperationPhase_OPERATION_PHASE_PLANNED}
	if err := ValidateGetOperationResponse(response, "cluster", "meta", "action-1"); err != nil {
		t.Fatalf("合法的 PLANNED 执行视图被拒绝：%v", err)
	}
}

func TestValidateGetOperationResponseAcceptsBusinessRejectionWithoutExecution(t *testing.T) {
	response := validGetOperationResponse()
	response.Operation.FirstResult = &apiv1.AdminOperationResult{Code: apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_REJECTED, ActionId: "action-1", AuditSequence: 4, AppliedPosition: &apiv1.Position{Index: 5}, ClusterUid: "cluster", OwnerGroupUid: "meta"}
	if err := ValidateGetOperationResponse(response, "cluster", "meta", "action-1"); err != nil {
		t.Fatalf("合法的业务拒绝首次结果被拒绝：%v", err)
	}
}

func TestCatalogOperationContract(t *testing.T) {
	response := validGetOperationResponse()
	response.Operation.Kind = "ENABLE_CONTROL_CATALOG"
	if err := ValidateGetOperationResponse(response, "cluster", "meta", "action-1"); err != nil {
		t.Fatalf("目录启用的首次回执不应被拒绝：%v", err)
	}
	response.Operation.ExecutionAvailability = apiv1.OperationExecutionAvailability_OPERATION_EXECUTION_AVAILABILITY_AVAILABLE
	response.Operation.Execution = &apiv1.OperationExecution{Revision: 1, Phase: apiv1.OperationPhase_OPERATION_PHASE_PLANNED}
	if err := ValidateGetOperationResponse(response, "cluster", "meta", "action-1"); err == nil {
		t.Fatal("目录启用不能伪造 replacement 的执行状态")
	}
}

func TestValidateGetOperationResponseAcceptsEnrollmentAndRejectsIllegalCombinations(t *testing.T) {
	response := validGetOperationResponse()
	response.Operation.Kind = "ENROLL_DATA_NODE"
	response.Operation.Source = apiv1.OperationSource_OPERATION_SOURCE_CONTROL_OPERATION
	response.Operation.FirstResult.NodeUid = "node-d"
	response.Operation.FirstResult.Revision = 1
	response.Operation.ExecutionAvailability = apiv1.OperationExecutionAvailability_OPERATION_EXECUTION_AVAILABILITY_AVAILABLE
	response.Operation.Execution = &apiv1.OperationExecution{Revision: 1, Phase: apiv1.OperationPhase_OPERATION_PHASE_ENROLLED}
	if err := ValidateGetOperationResponse(response, "cluster", "meta", "action-1"); err != nil {
		t.Fatalf("合法的登记 ENROLLED 视图被拒绝：%v", err)
	}
	for _, execution := range []*apiv1.OperationExecution{{Revision: 2, Phase: apiv1.OperationPhase_OPERATION_PHASE_ACTIVATED}, {Revision: 3, Phase: apiv1.OperationPhase_OPERATION_PHASE_MANAGEMENT_ACTIVE, Completed: true}} {
		response.Operation.Execution = execution
		if err := ValidateGetOperationResponse(response, "cluster", "meta", "action-1"); err != nil {
			t.Fatal("合法后续登记进度被拒绝", err)
		}
		bad := proto.Clone(response).(*apiv1.GetOperationResponse)
		bad.Operation.Execution.Completed = !bad.Operation.Execution.Completed
		if err := ValidateGetOperationResponse(bad, "cluster", "meta", "action-1"); err == nil {
			t.Fatal("公开进度接受错误完成标志")
		}
	}

	rejected := validGetOperationResponse()
	rejected.Operation.Kind = "ENROLL_DATA_NODE"
	rejected.Operation.Source = apiv1.OperationSource_OPERATION_SOURCE_CONTROL_OPERATION
	rejected.Operation.FirstResult.Code = apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_REJECTED
	if err := ValidateGetOperationResponse(rejected, "cluster", "meta", "action-1"); err != nil {
		t.Fatalf("没有 execution 的登记业务拒绝应合法：%v", err)
	}

	for name, mutate := range map[string]func(*apiv1.GetOperationResponse){
		"legacy enrollment": func(w *apiv1.GetOperationResponse) {
			w.Operation.Kind = "ENROLL_DATA_NODE"
			w.Operation.ExecutionAvailability = apiv1.OperationExecutionAvailability_OPERATION_EXECUTION_AVAILABILITY_AVAILABLE
			w.Operation.Execution = &apiv1.OperationExecution{Revision: 1, Phase: apiv1.OperationPhase_OPERATION_PHASE_ENROLLED}
		},
		"control operation with planned phase": func(w *apiv1.GetOperationResponse) {
			w.Operation.Kind = "ENROLL_DATA_NODE"
			w.Operation.Source = apiv1.OperationSource_OPERATION_SOURCE_CONTROL_OPERATION
			w.Operation.ExecutionAvailability = apiv1.OperationExecutionAvailability_OPERATION_EXECUTION_AVAILABILITY_AVAILABLE
			w.Operation.Execution = &apiv1.OperationExecution{Revision: 1, Phase: apiv1.OperationPhase_OPERATION_PHASE_PLANNED}
		},
		"rejected enrollment with execution": func(w *apiv1.GetOperationResponse) {
			w.Operation.Kind = "ENROLL_DATA_NODE"
			w.Operation.Source = apiv1.OperationSource_OPERATION_SOURCE_CONTROL_OPERATION
			w.Operation.FirstResult.Code = apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_REJECTED
			w.Operation.ExecutionAvailability = apiv1.OperationExecutionAvailability_OPERATION_EXECUTION_AVAILABILITY_AVAILABLE
			w.Operation.Execution = &apiv1.OperationExecution{Revision: 1, Phase: apiv1.OperationPhase_OPERATION_PHASE_ENROLLED}
		},
		"enrollment first result already applied": func(w *apiv1.GetOperationResponse) {
			w.Operation.Kind = "ENROLL_DATA_NODE"
			w.Operation.Source = apiv1.OperationSource_OPERATION_SOURCE_CONTROL_OPERATION
			w.Operation.FirstResult.Code = apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_ALREADY_APPLIED
		},
		"enrollment success missing node UID": func(w *apiv1.GetOperationResponse) {
			w.Operation.Kind = "ENROLL_DATA_NODE"
			w.Operation.Source = apiv1.OperationSource_OPERATION_SOURCE_CONTROL_OPERATION
			w.Operation.ExecutionAvailability = apiv1.OperationExecutionAvailability_OPERATION_EXECUTION_AVAILABILITY_AVAILABLE
			w.Operation.Execution = &apiv1.OperationExecution{Revision: 1, Phase: apiv1.OperationPhase_OPERATION_PHASE_ENROLLED}
		},
		"enrollment success invalid node UID": func(w *apiv1.GetOperationResponse) {
			w.Operation.Kind = "ENROLL_DATA_NODE"
			w.Operation.Source = apiv1.OperationSource_OPERATION_SOURCE_CONTROL_OPERATION
			w.Operation.FirstResult.NodeUid = " node-d"
			w.Operation.FirstResult.Revision = 1
			w.Operation.ExecutionAvailability = apiv1.OperationExecutionAvailability_OPERATION_EXECUTION_AVAILABILITY_AVAILABLE
			w.Operation.Execution = &apiv1.OperationExecution{Revision: 1, Phase: apiv1.OperationPhase_OPERATION_PHASE_ENROLLED}
		},
		"enrollment success wrong node revision": func(w *apiv1.GetOperationResponse) {
			w.Operation.Kind = "ENROLL_DATA_NODE"
			w.Operation.Source = apiv1.OperationSource_OPERATION_SOURCE_CONTROL_OPERATION
			w.Operation.FirstResult.NodeUid = "node-d"
			w.Operation.FirstResult.Revision = 2
			w.Operation.ExecutionAvailability = apiv1.OperationExecutionAvailability_OPERATION_EXECUTION_AVAILABILITY_AVAILABLE
			w.Operation.Execution = &apiv1.OperationExecution{Revision: 1, Phase: apiv1.OperationPhase_OPERATION_PHASE_ENROLLED}
		},
		"control operation on wrong kind": func(w *apiv1.GetOperationResponse) {
			w.Operation.Source = apiv1.OperationSource_OPERATION_SOURCE_CONTROL_OPERATION
		},
	} {
		t.Run(name, func(t *testing.T) {
			invalid := validGetOperationResponse()
			mutate(invalid)
			if err := ValidateGetOperationResponse(invalid, "cluster", "meta", "action-1"); err == nil {
				t.Fatal("非法 source/kind/phase/result 组合未被拒绝")
			}
		})
	}
}

func TestValidateGetOperationResponseBindsExecutionToSuccessfulReplacement(t *testing.T) {
	otherKind := validGetOperationResponse()
	otherKind.Operation.ExecutionAvailability = apiv1.OperationExecutionAvailability_OPERATION_EXECUTION_AVAILABILITY_AVAILABLE
	otherKind.Operation.Execution = &apiv1.OperationExecution{Revision: 1, Phase: apiv1.OperationPhase_OPERATION_PHASE_PLANNED}
	if err := ValidateGetOperationResponse(otherKind, "cluster", "meta", "action-1"); err == nil {
		t.Fatal("普通成功 action 不得伪造 replacement 执行视图")
	}
	successfulReplacement := validGetOperationResponse()
	successfulReplacement.Operation.Kind = "BEGIN_REPLICA_REPLACEMENT"
	if err := ValidateGetOperationResponse(successfulReplacement, "cluster", "meta", "action-1"); err == nil {
		t.Fatal("成功的 replacement 必须带 PLANNED 执行视图")
	}
	failedReplacement := validGetOperationResponse()
	failedReplacement.Operation.Kind = "BEGIN_REPLICA_REPLACEMENT"
	failedReplacement.Operation.FirstResult.Code = apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_REJECTED
	if err := ValidateGetOperationResponse(failedReplacement, "cluster", "meta", "action-1"); err != nil {
		t.Fatalf("业务拒绝的 replacement 不应创建执行视图：%v", err)
	}
}

func TestValidateGetOperationResponseRejectsMalformedViews(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*apiv1.GetOperationResponse)
	}{
		{"missing proof", func(w *apiv1.GetOperationResponse) { w.Observation = nil }},
		{"wrong proof owner", func(w *apiv1.GetOperationResponse) { w.Observation.MetaGroupUid = "other" }},
		{"missing proof source", func(w *apiv1.GetOperationResponse) { w.Observation.SourceNodeUid = "" }},
		{"not linearizable", func(w *apiv1.GetOperationResponse) {
			w.Observation.Consistency = apiv1.Consistency_CONSISTENCY_EVENTUAL
		}},
		{"read beyond applied", func(w *apiv1.GetOperationResponse) { w.Observation.ReadIndex = 9 }},
		{"commit before applied", func(w *apiv1.GetOperationResponse) { w.Observation.CommitIndex = 7 }},
		{"unknown outcome", func(w *apiv1.GetOperationResponse) { w.Outcome = apiv1.QueryOutcome(77) }},
		{"unknown first result code", func(w *apiv1.GetOperationResponse) {
			w.Operation.FirstResult.Code = apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_UNKNOWN
		}},
		{"unauthenticated first result code", func(w *apiv1.GetOperationResponse) {
			w.Operation.FirstResult.Code = apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_UNAUTHENTICATED
		}},
		{"OK missing object", func(w *apiv1.GetOperationResponse) { w.Operation = nil }},
		{"NOT_FOUND with object", func(w *apiv1.GetOperationResponse) { w.Outcome = apiv1.QueryOutcome_QUERY_OUTCOME_NOT_FOUND }},
		{"wrong operation scope", func(w *apiv1.GetOperationResponse) { w.Operation.ClusterUid = "other" }},
		{"wrong operation ID", func(w *apiv1.GetOperationResponse) { w.Operation.OperationId = "other" }},
		{"unknown kind", func(w *apiv1.GetOperationResponse) { w.Operation.Kind = "FUTURE_COMMAND" }},
		{"unknown source", func(w *apiv1.GetOperationResponse) { w.Operation.Source = apiv1.OperationSource(77) }},
		{"missing result", func(w *apiv1.GetOperationResponse) { w.Operation.FirstResult = nil }},
		{"result wrong action", func(w *apiv1.GetOperationResponse) { w.Operation.FirstResult.ActionId = "other" }},
		{"result wrong scope", func(w *apiv1.GetOperationResponse) { w.Operation.FirstResult.OwnerGroupUid = "other" }},
		{"position after applied", func(w *apiv1.GetOperationResponse) { w.Operation.FirstResult.AppliedPosition.Index = 9 }},
		{"unknown execution availability", func(w *apiv1.GetOperationResponse) {
			w.Operation.ExecutionAvailability = apiv1.OperationExecutionAvailability(77)
		}},
		{"not provided with execution", func(w *apiv1.GetOperationResponse) {
			w.Operation.Execution = &apiv1.OperationExecution{Revision: 1, Phase: apiv1.OperationPhase_OPERATION_PHASE_PLANNED}
		}},
		{"available without execution", func(w *apiv1.GetOperationResponse) {
			w.Operation.ExecutionAvailability = apiv1.OperationExecutionAvailability_OPERATION_EXECUTION_AVAILABILITY_AVAILABLE
		}},
		{"unknown phase", func(w *apiv1.GetOperationResponse) {
			w.Operation.ExecutionAvailability = apiv1.OperationExecutionAvailability_OPERATION_EXECUTION_AVAILABILITY_AVAILABLE
			w.Operation.Execution = &apiv1.OperationExecution{Revision: 1, Phase: apiv1.OperationPhase(77)}
		}},
		{"completed planned", func(w *apiv1.GetOperationResponse) {
			w.Operation.ExecutionAvailability = apiv1.OperationExecutionAvailability_OPERATION_EXECUTION_AVAILABILITY_AVAILABLE
			w.Operation.Execution = &apiv1.OperationExecution{Revision: 1, Phase: apiv1.OperationPhase_OPERATION_PHASE_PLANNED, Completed: true}
		}},
		{"nested unknown field", func(w *apiv1.GetOperationResponse) {
			w.Operation.FirstResult.ProtoReflect().SetUnknown([]byte{0x98, 0x06, 0x01})
		}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			response := validGetOperationResponse()
			test.mutate(response)
			if err := ValidateGetOperationResponse(response, "cluster", "meta", "action-1"); err == nil {
				t.Fatal("格式错误的响应未被拒绝")
			}
		})
	}
}

func TestValidateAdminRequestGetOperationWhitelist(t *testing.T) {
	request := &apiv1.GetOperationRequest{ClusterUid: "cluster", OperationId: "action-1"}
	if err := ValidateAdminRequest(request); err != nil {
		t.Fatalf("合法请求被拒绝：%v", err)
	}
	request.ProtoReflect().SetUnknown([]byte{0x98, 0x06, 0x01})
	if err := ValidateAdminRequest(request); err == nil {
		t.Fatal("GetOperation 请求未拒绝顶层 unknown field")
	}
}
