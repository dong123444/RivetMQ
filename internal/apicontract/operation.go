package apicontract

import (
	"errors"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
)

// ValidateGetOperationResponse 校验操作查询的作用域、首次结果和线性读取证明。
func ValidateGetOperationResponse(wire *apiv1.GetOperationResponse, clusterUID, metaGroupUID, operationID string) error {
	if wire == nil || !validIdentity(clusterUID) || !validIdentity(metaGroupUID) || !validIdentity(operationID) {
		return errors.New("GetOperation 响应或预期标识无效")
	}
	if err := rejectUnknown(wire); err != nil {
		return err
	}
	if wire.GetClusterUid() != clusterUID || wire.GetMetaGroupUid() != metaGroupUID || wire.GetOperationId() != operationID {
		return errors.New("GetOperation 响应作用域或操作 ID 不匹配")
	}
	if wire.GetOutcome() != apiv1.QueryOutcome_QUERY_OUTCOME_OK && wire.GetOutcome() != apiv1.QueryOutcome_QUERY_OUTCOME_NOT_FOUND {
		return errors.New("GetOperation 响应包含不支持的查询结果")
	}
	if wire.GetObservation() == nil {
		return errors.New("GetOperation 响应缺少线性读取证明")
	}
	proof := wire.GetObservation()
	if !validIdentity(proof.GetMetaGroupUid()) || !validIdentity(proof.GetSourceNodeUid()) || proof.GetMetaGroupUid() != metaGroupUID ||
		proof.GetConsistency() != apiv1.Consistency_CONSISTENCY_LINEARIZABLE || proof.GetReadIndex() == 0 || proof.GetObservedTerm() == 0 ||
		proof.GetAppliedIndex() < proof.GetReadIndex() || proof.GetCommitIndex() < proof.GetAppliedIndex() {
		return errors.New("GetOperation 线性读取证明无效")
	}
	if wire.GetOutcome() == apiv1.QueryOutcome_QUERY_OUTCOME_NOT_FOUND {
		if wire.GetOperation() != nil {
			return errors.New("NOT_FOUND 响应不得携带操作")
		}
		return nil
	}
	operation := wire.GetOperation()
	if operation == nil {
		return errors.New("OK 响应缺少操作")
	}
	if operation.GetClusterUid() != clusterUID || operation.GetMetaGroupUid() != metaGroupUID || operation.GetOperationId() != operationID ||
		!validIdentity(operation.GetClusterUid()) || !validIdentity(operation.GetMetaGroupUid()) || !validIdentity(operation.GetOperationId()) || !validOperationKind(operation.GetKind()) {
		return errors.New("操作摘要的身份、类型或来源无效")
	}
	enrollment := operation.GetKind() == "ENROLL_DATA_NODE"
	if enrollment != (operation.GetSource() == apiv1.OperationSource_OPERATION_SOURCE_CONTROL_OPERATION) ||
		!enrollment && operation.GetSource() != apiv1.OperationSource_OPERATION_SOURCE_LEGACY_META_ACTION {
		return errors.New("操作摘要的类型与来源组合无效")
	}
	result := operation.GetFirstResult()
	if result == nil || !validFirstMetaResultCode(result.GetCode()) || result.GetActionId() != operationID ||
		result.GetAuditSequence() == 0 || result.GetClusterUid() != clusterUID || result.GetOwnerGroupUid() != metaGroupUID ||
		result.GetAppliedPosition() == nil || result.GetAppliedPosition().GetIndex() == 0 || result.GetAppliedPosition().GetOrdinal() != 0 ||
		result.GetAppliedPosition().GetIndex() > proof.GetAppliedIndex() {
		return errors.New("操作首次结果缺少有效的回执身份或应用位置")
	}
	if enrollment && result.GetCode() == apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_ALREADY_APPLIED {
		return errors.New("登记首次回执不能是重放结果")
	}
	if enrollment && result.GetCode() == apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_APPLIED &&
		(!validIdentity(result.GetNodeUid()) || result.GetRevision() != 1) {
		return errors.New("登记成功首次回执必须包含有效 NodeUID 和 revision=1")
	}
	switch operation.GetExecutionAvailability() {
	case apiv1.OperationExecutionAvailability_OPERATION_EXECUTION_AVAILABILITY_NOT_PROVIDED:
		if operation.GetExecution() != nil ||
			operation.GetKind() == "BEGIN_REPLICA_REPLACEMENT" && result.GetCode() == apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_APPLIED ||
			enrollment && result.GetCode() == apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_APPLIED {
			return errors.New("未提供执行视图时不得携带执行对象")
		}
	case apiv1.OperationExecutionAvailability_OPERATION_EXECUTION_AVAILABILITY_AVAILABLE:
		execution := operation.GetExecution()
		if result.GetCode() != apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_APPLIED || execution == nil {
			return errors.New("执行视图必须绑定首次成功结果")
		}
		if enrollment {
			if !(execution.GetRevision() == 1 && execution.GetPhase() == apiv1.OperationPhase_OPERATION_PHASE_ENROLLED && !execution.GetCompleted() || execution.GetRevision() == 2 && execution.GetPhase() == apiv1.OperationPhase_OPERATION_PHASE_ACTIVATED && !execution.GetCompleted() || execution.GetRevision() == 3 && execution.GetPhase() == apiv1.OperationPhase_OPERATION_PHASE_MANAGEMENT_ACTIVE && execution.GetCompleted()) {
				return errors.New("登记执行视图阶段组合无效")
			}
		} else if operation.GetKind() != "BEGIN_REPLICA_REPLACEMENT" || !validReplacementExecution(execution) {
			return errors.New("副本替换执行阶段与位置不匹配")
		}
	default:
		return errors.New("操作执行可用性枚举无效")
	}
	return nil
}

func validReplacementExecution(e *apiv1.OperationExecution) bool {
	phases := [...]apiv1.OperationPhase{apiv1.OperationPhase_OPERATION_PHASE_PLANNED, apiv1.OperationPhase_OPERATION_PHASE_LEARNER_CAUGHT_UP, apiv1.OperationPhase_OPERATION_PHASE_JOINT_COMMITTED, apiv1.OperationPhase_OPERATION_PHASE_CLEANUP_PENDING, apiv1.OperationPhase_OPERATION_PHASE_COMPLETED}
	r := e.GetRevision()
	return r > 0 && r <= uint64(len(phases)) && e.GetPhase() == phases[r-1] && e.GetCompleted() == (r == uint64(len(phases)))
}

func validOperationKind(kind string) bool {
	switch kind {
	case "REGISTER_NODE", "UPDATE_NODE_ENDPOINTS", "CREATE_QUEUE", "UPDATE_QUEUE_POLICY", "ACTIVATE_NODE",
		"BEGIN_QUEUE_CREATION", "RECORD_REPLICA_READY", "ACTIVATE_QUEUE_CREATION", "BOOTSTRAP_SECURITY", "CREATE_CREDENTIAL",
		"REVOKE_CREDENTIAL", "REPLACE_CREDENTIAL_ROLES", "UPSERT_ROLE", "REGISTER_SERVICE", "RECORD_SERVICE_INSTALL",
		"RECORD_SERVICE_STOP", "UPDATE_QUEUE_POLICY_ROLLOUT", "RECORD_POLICY_OBSERVATION", "BEGIN_REPLICA_REPLACEMENT", "ENABLE_CONTROL_CATALOG", "ENROLL_DATA_NODE":
		return true
	default:
		return false
	}
}

func validFirstMetaResultCode(code apiv1.AdminOperationCode) bool {
	switch code {
	case apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_APPLIED,
		apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_ALREADY_APPLIED,
		apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_CONFLICT,
		apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_REJECTED:
		return true
	default:
		return false
	}
}
