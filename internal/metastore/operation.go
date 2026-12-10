package metastore

import (
	"errors"

	"github.com/dong123444/RivetMQ/internal/meta"
)

// readOperation 在当前只读事务中组合首次回执、审计和可选 replacement 意图。
func readOperation(view *boltReadView, action meta.ActionID) (meta.OperationView, bool, error) {
	replacement, hasReplacement, err := readReplicaReplacement(view.tx, view.meta, action)
	if err != nil {
		return meta.OperationView{}, false, err
	}
	intent, hasEnrollmentIntent := view.EnrollmentIntent(action)
	execution, hasEnrollmentExecution := view.EnrollmentExecution(action)
	if view.Error() != nil {
		return meta.OperationView{}, false, view.Error()
	}
	receipt, hasReceipt := view.Action(action)
	if view.Error() != nil {
		return meta.OperationView{}, false, view.Error()
	}
	if !hasReceipt {
		if hasReplacement || hasEnrollmentIntent || hasEnrollmentExecution {
			return meta.OperationView{}, false, errors.New("operation 记录存在但对应 ActionReceipt 缺失")
		}
		return meta.OperationView{}, false, nil
	}
	if err := validateStoredAction(view.tx, view.meta, action, receipt); err != nil {
		return meta.OperationView{}, false, err
	}
	audit, hasAudit := view.Audit(receipt.AuditSequence)
	if view.Error() != nil {
		return meta.OperationView{}, false, view.Error()
	}
	if !hasAudit {
		return meta.OperationView{}, false, errors.New("ActionReceipt 对应 Audit 缺失")
	}
	if err := validateAuditRecord(audit, view.meta); err != nil {
		return meta.OperationView{}, false, err
	}
	if audit.Kind == meta.CmdEnrollDataNode {
		var intentPtr *meta.EnrollmentIntent
		var executionPtr *meta.EnrollmentExecution
		if hasEnrollmentIntent {
			operation, found := view.EnrollmentOperationForNode(intent.NodeUID)
			if view.Error() != nil || !found || operation != action {
				return meta.OperationView{}, false, errors.Join(view.Error(), errors.New("登记 UID 活动索引缺失或指向其他操作"))
			}
			intentValue := intent
			intentPtr = &intentValue
		}
		if hasEnrollmentExecution {
			executionValue := execution
			executionPtr = &executionValue
		}
		operation, err := meta.ProjectEnrollmentOperation(view.meta.ClusterUID, view.meta.MetaGroupUID, receipt, audit, intentPtr, executionPtr)
		if err != nil {
			return meta.OperationView{}, false, err
		}
		return operation, true, nil
	}
	if hasEnrollmentIntent || hasEnrollmentExecution {
		return meta.OperationView{}, false, errors.New("非登记 operation 存在登记状态记录")
	}
	operation, err := meta.ProjectLegacyOperation(view.meta.ClusterUID, view.meta.MetaGroupUID, receipt, audit, replacementPtr(replacement, hasReplacement))
	if err != nil {
		return meta.OperationView{}, false, err
	}
	if hasReplacement {
		e, ok := view.ReplacementExecution(action)
		if final, closed := view.ReplacementFenced(action); closed {
			e, ok = final, true
		}
		if err := view.Error(); err != nil {
			return meta.OperationView{}, false, err
		}
		if ok {
			execution := e.OperationView()
			operation.Execution = &execution
			if err := operation.Validate(); err != nil {
				return meta.OperationView{}, false, err
			}
		}
	}
	return operation, true, nil
}

func replacementPtr(record meta.ReplicaReplacementRecord, found bool) *meta.ReplicaReplacementRecord {
	if !found {
		return nil
	}
	copy := record.Clone()
	return &copy
}
