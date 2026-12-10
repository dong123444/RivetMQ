package meta

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
)

const securityFingerprintDomain = "rivetmq.meta.command.v3"

func isSecurityCommand(k CommandKind) bool {
	switch k {
	case CmdBootstrapSecurity, CmdCreateCredential, CmdRevokeCredential, CmdReplaceCredentialRoles, CmdUpsertRole:
		return true
	}
	return false
}
func isServiceCommand(k CommandKind) bool {
	switch k {
	case CmdBeginServiceTakeover, CmdRegisterService, CmdRecordServiceInstall, CmdRecordServiceStop:
		return true
	}
	return false
}
func isPolicyWorkflowCommand(k CommandKind) bool {
	switch k {
	case CmdUpdateQueuePolicyRollout, CmdRecordPolicyObservation:
		return true
	}
	return false
}

// SecurityFingerprint 为新增 v3 命令使用独立域，旧命令摘要算法保持原样。
func SecurityFingerprint(cmd Command) ([32]byte, error) {
	if err := cmd.Validate(); err != nil {
		return [32]byte{}, err
	}
	if !(isSecurityCommand(cmd.Kind) || isServiceCommand(cmd.Kind) || isPolicyWorkflowCommand(cmd.Kind)) {
		return [32]byte{}, errors.New("非 v3 Meta 命令")
	}
	if cmd.Admin == nil {
		return [32]byte{}, errors.New("v3 Meta 命令缺少审计上下文")
	}
	var payload any
	switch cmd.Kind {
	case CmdBootstrapSecurity:
		payload = cmd.BootstrapSecurity
	case CmdCreateCredential:
		payload = cmd.CreateCredential
	case CmdRevokeCredential:
		payload = cmd.RevokeCredential
	case CmdReplaceCredentialRoles:
		payload = cmd.ReplaceCredentialRoles
	case CmdUpsertRole:
		payload = cmd.UpsertRole
	case CmdBeginServiceTakeover:
		payload = cmd.BeginServiceTakeover
	case CmdRegisterService:
		payload = cmd.RegisterService
	case CmdRecordServiceInstall:
		payload = cmd.RecordServiceInstall
	case CmdRecordServiceStop:
		payload = cmd.RecordServiceStop
	case CmdUpdateQueuePolicyRollout:
		payload = cmd.UpdateQueuePolicyRollout
	case CmdRecordPolicyObservation:
		payload = cmd.RecordPolicyObservation
	}
	data, err := json.Marshal(struct {
		Domain            string
		Kind              CommandKind
		ClusterUID        ClusterUID
		MetaGroupUID      MetaGroupUID
		ActionID          ActionID
		Principal, Reason string
		Payload           any
	}{securityFingerprintDomain, cmd.Kind, cmd.ClusterUID, cmd.MetaGroupUID, cmd.Admin.ActionID, cmd.Admin.Principal, cmd.Admin.Reason, payload})
	if err != nil {
		return [32]byte{}, err
	}
	return sha256.Sum256(data), nil
}
