package meta

import (
	"errors"
	"github.com/dong123444/RivetMQ/internal/queue"
)

type BootstrapSecurityInput struct {
	Credential CredentialRecord
	Role       RoleRecord
}
type CreateCredentialInput struct{ Credential CredentialRecord }
type RevokeCredentialInput struct {
	KeyID            KeyID
	ExpectedRevision uint64
}
type ReplaceCredentialRolesInput struct {
	KeyID            KeyID
	ExpectedRevision uint64
	Roles            []RoleID
}
type UpsertRoleInput struct {
	Role             RoleRecord
	ExpectedRevision uint64
}
type RegisterServiceInput struct {
	Claim          ServiceClaim
	Instance       ServiceInstanceID
	PublicKey      [32]byte
	ProofNonce     [16]byte
	ProofSignature []byte
}
type RecordServiceInstallInput struct{ Receipt ServiceInstallReceipt }
type RecordServiceStopInput struct{ Receipt ServiceStopReceipt }
type UpdateQueuePolicyRolloutInput struct {
	QueueUID         queue.QueueUID
	ExpectedRevision uint64
	Policy           queue.TaskPolicySnapshot
}
type RecordPolicyObservationInput struct {
	ActionID    ActionID
	Observation PolicyObservation
}

func (c Command) validateAdminForNewCommand() error {
	if c.Admin == nil {
		return errors.New("管理命令缺少 AdminContext")
	}
	return c.Admin.Validate()
}
func (c Command) validateSecurityCommand() error {
	if err := c.validateAdminForNewCommand(); err != nil {
		return err
	}
	switch c.Kind {
	case CmdBootstrapSecurity:
		if c.BootstrapSecurity == nil || c.BootstrapSecurity.Credential.Validate() != nil || c.BootstrapSecurity.Role.Validate() != nil {
			return errors.New("BootstrapSecurity 输入无效")
		}
	case CmdCreateCredential:
		if c.CreateCredential == nil || c.CreateCredential.Credential.Validate() != nil {
			return errors.New("CreateCredential 输入无效")
		}
	case CmdRevokeCredential:
		if c.RevokeCredential == nil || c.RevokeCredential.ExpectedRevision == 0 || validateMetaText(string(c.RevokeCredential.KeyID), 1, 128) != nil {
			return errors.New("RevokeCredential 输入无效")
		}
	case CmdReplaceCredentialRoles:
		if c.ReplaceCredentialRoles == nil || c.ReplaceCredentialRoles.ExpectedRevision == 0 || validateMetaText(string(c.ReplaceCredentialRoles.KeyID), 1, 128) != nil {
			return errors.New("ReplaceCredentialRoles 输入无效")
		}
		roles, err := canonicalRoles(c.ReplaceCredentialRoles.Roles)
		if err != nil || len(roles) == 0 || len(roles) != len(c.ReplaceCredentialRoles.Roles) {
			return errors.New("ReplaceCredentialRoles roles 无效或未去重")
		}
		for i := range roles {
			if roles[i] != c.ReplaceCredentialRoles.Roles[i] {
				return errors.New("ReplaceCredentialRoles roles 必须排序")
			}
		}
	case CmdUpsertRole:
		in := c.UpsertRole
		if in == nil || in.Role.Validate() != nil {
			return errors.New("UpsertRole 输入无效")
		}
		if (in.ExpectedRevision == 0 && in.Role.Revision != 1) || (in.ExpectedRevision > 0 && (in.ExpectedRevision == ^uint64(0) || in.Role.Revision != in.ExpectedRevision+1)) {
			return errors.New("UpsertRole revision 不符合 CAS")
		}
	}
	return nil
}
func (c Command) validateServiceCommand() error {
	if err := c.validateAdminForNewCommand(); err != nil {
		return err
	}
	switch c.Kind {
	case CmdBeginServiceTakeover:
		if c.BeginServiceTakeover == nil {
			return errors.New("会话接管载荷缺失")
		}
		return c.BeginServiceTakeover.Validate(c.ClusterUID, c.MetaGroupUID, *c.Admin)
	case CmdRegisterService:
		if c.RegisterService == nil || c.RegisterService.Claim.Validate() != nil || c.RegisterService.Instance.Validate() != nil || c.RegisterService.PublicKey == ([32]byte{}) || c.RegisterService.ProofNonce == ([16]byte{}) || len(c.RegisterService.ProofSignature) != 64 {
			return errors.New("RegisterService 输入无效")
		}
	case CmdRecordServiceInstall:
		if c.RecordServiceInstall == nil {
			return errors.New("RecordServiceInstall 输入缺失")
		}
		if err := c.RecordServiceInstall.Receipt.Validate(); err != nil {
			return err
		}
	case CmdRecordServiceStop:
		if c.RecordServiceStop == nil {
			return errors.New("RecordServiceStop 输入缺失")
		}
		if err := c.RecordServiceStop.Receipt.Validate(); err != nil {
			return err
		}
	}
	return nil
}
func (c Command) validatePolicyWorkflowCommand() error {
	if err := c.validateAdminForNewCommand(); err != nil {
		return err
	}
	switch c.Kind {
	case CmdUpdateQueuePolicyRollout:
		in := c.UpdateQueuePolicyRollout
		if in == nil || validateMetaText(string(in.QueueUID), 1, 128) != nil || in.ExpectedRevision == 0 {
			return errors.New("UpdateQueuePolicyRollout 输入无效")
		}
		return in.Policy.Validate()
	case CmdRecordPolicyObservation:
		if c.RecordPolicyObservation == nil {
			return errors.New("RecordPolicyObservation 输入缺失")
		}
		return c.RecordPolicyObservation.Observation.Validate()
	}
	return nil
}

var _ = queue.TaskPolicySnapshot{}
