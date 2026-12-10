package metastore

import (
	"encoding/json"
	"errors"

	"github.com/dong123444/RivetMQ/internal/meta"
	bolt "go.etcd.io/bbolt"
)

// validateEnrollmentProgressCandidate从事务前状态和原事件独立确定唯一后继，遗漏也拒绝。
func validateEnrollmentProgressCandidate(tx *bolt.Tx, view *boltReadView, batch meta.MutationBatch, index uint64) error {
	if len(batch.EnrollmentIntentWrites)+len(batch.EnrollmentNodeIndexWrites) != 0 || len(batch.EnrollmentExecutionWrites) > 1 {
		return errors.New("进度事务不得重建登记意图或索引")
	}
	hasWrite := len(batch.EnrollmentExecutionWrites) != 0
	var audit *meta.AuditRecord
	var uid meta.NodeUID
	if len(batch.AuditWrites) == 1 && batch.AuditWrites[0].Result.Code == meta.CodeApplied {
		a := &batch.AuditWrites[0]
		if a.Kind == meta.CmdActivateNode {
			audit = a
			uid = a.Result.NodeUID
		}
		if a.Kind == meta.CmdRecordServiceInstall && a.ServiceRequest != nil && a.ServiceRequest.Install != nil && a.ServiceRequest.Install.Receipt.Use == meta.AuthorityManagement {
			audit = a
			uid = a.ServiceRequest.Install.Receipt.Instance.NodeUID
		}
	}
	if audit == nil {
		if hasWrite {
			return errors.New("登记进度缺少唯一成功激活或管理安装")
		}
		return nil
	}
	id, found := view.EnrollmentOperationForNode(uid)
	if err := view.Error(); err != nil {
		return err
	}
	if !found {
		if hasWrite {
			return errors.New("非动态登记节点混入登记进度")
		}
		return nil
	}
	intent, found := view.EnrollmentIntent(id)
	if !found {
		return errors.Join(view.Error(), errors.New("登记进度缺少原意图"))
	}
	prior, found := view.EnrollmentExecution(id)
	if !found || meta.ValidateEnrollmentExecutionSources(view, intent, prior) != nil {
		return errors.New("登记进度事务前来源损坏")
	}
	expected := prior
	if audit.Kind == meta.CmdActivateNode {
		if prior.Revision != 1 || !hasWrite {
			return errors.New("真实激活缺少唯一登记后继")
		}
		expected.Revision = 2
		expected.Phase = meta.EnrollmentPhaseActivated
		expected.ActivationAction = audit.Context.ActionID
		expected.ActivationPosition = audit.Position
		expected.ActivationAudit = audit.Sequence
		expected.ActivationReceipt = batch.EnrollmentExecutionWrites[0].ActivationReceipt
	} else if prior.Revision == 2 {
		expected.Revision = 3
		expected.Phase = meta.EnrollmentPhaseManagementActive
		expected.Completed = true
		expected.ManagementAction = audit.Context.ActionID
		expected.ManagementPosition = audit.Position
		expected.ManagementAudit = audit.Sequence
		expected.ManagementClaim = audit.ServiceRequest.Install.Receipt.Claim
	} else if prior.Revision != 3 {
		return errors.New("管理安装不得跳过激活进度")
	}
	if expected == prior {
		if hasWrite {
			return errors.New("已完成登记的续期或重启不能重写历史来源")
		}
		return nil
	}
	if !hasWrite || batch.EnrollmentExecutionWrites[0] != expected || expected.Validate() != nil || audit.Position.Index != index || len(batch.ActionWrites) != 1 {
		return errors.New("登记后继与原进度、事件或位置不匹配")
	}
	var err error
	if expected.Revision == 2 {
		err = meta.ValidateEnrollmentActivationSource(intent.ClusterUID, intent.MetaGroupUID, expected, *audit, batch.ActionWrites[0])
	} else {
		err = meta.ValidateEnrollmentManagementSource(intent.ClusterUID, intent.MetaGroupUID, expected, *audit, batch.ActionWrites[0])
	}
	if err != nil {
		return err
	}
	raw, err := json.Marshal(expected)
	if err != nil || len(raw) > maxEnrollmentExecutionBytes {
		return errors.Join(err, errors.New("登记进度超过单条持久预算"))
	}
	return nil
}
