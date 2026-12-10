package metalog

import "github.com/dong123444/RivetMQ/internal/meta"

const frameVersionV3 = 3

// commandV3 冻结 v3 时的完整 meta.Command 字段集合与顺序。
type commandV3 struct {
	Kind                     meta.CommandKind
	ClusterUID               meta.ClusterUID
	MetaGroupUID             meta.MetaGroupUID
	Admin                    *meta.AdminContext
	Genesis                  *meta.GenesisInput
	RegisterNode             *meta.RegisterNodeInput
	UpdateNodeEndpoints      *meta.UpdateNodeEndpointsInput
	CreateQueue              *meta.CreateQueueInput
	UpdateQueuePolicy        *meta.UpdateQueuePolicyInput
	ActivateNode             *meta.ActivateNodeInput
	BeginQueueCreation       *meta.BeginQueueCreationInput
	RecordReplicaReady       *meta.RecordReplicaReadyInput
	ActivateQueueCreation    *meta.ActivateQueueCreationInput
	BootstrapSecurity        *meta.BootstrapSecurityInput
	CreateCredential         *meta.CreateCredentialInput
	RevokeCredential         *meta.RevokeCredentialInput
	ReplaceCredentialRoles   *meta.ReplaceCredentialRolesInput
	UpsertRole               *meta.UpsertRoleInput
	RegisterService          *meta.RegisterServiceInput
	RecordServiceInstall     *meta.RecordServiceInstallInput
	RecordServiceStop        *meta.RecordServiceStopInput
	UpdateQueuePolicyRollout *meta.UpdateQueuePolicyRolloutInput
	RecordPolicyObservation  *meta.RecordPolicyObservationInput
}

type wireFrameV3 struct {
	Scope        Scope     `json:"Scope"`
	Origin       Origin    `json:"Origin"`
	InitialPeers []uint64  `json:"InitialPeers"`
	Command      commandV3 `json:"Command"`
}

func freezeV3(c meta.Command) commandV3 {
	return commandV3{
		Kind: c.Kind, ClusterUID: c.ClusterUID, MetaGroupUID: c.MetaGroupUID, Admin: c.Admin,
		Genesis: c.Genesis, RegisterNode: c.RegisterNode, UpdateNodeEndpoints: c.UpdateNodeEndpoints,
		CreateQueue: c.CreateQueue, UpdateQueuePolicy: c.UpdateQueuePolicy,
		ActivateNode: c.ActivateNode, BeginQueueCreation: c.BeginQueueCreation,
		RecordReplicaReady: c.RecordReplicaReady, ActivateQueueCreation: c.ActivateQueueCreation,
		BootstrapSecurity: c.BootstrapSecurity, CreateCredential: c.CreateCredential,
		RevokeCredential: c.RevokeCredential, ReplaceCredentialRoles: c.ReplaceCredentialRoles,
		UpsertRole: c.UpsertRole, RegisterService: c.RegisterService,
		RecordServiceInstall: c.RecordServiceInstall, RecordServiceStop: c.RecordServiceStop,
		UpdateQueuePolicyRollout: c.UpdateQueuePolicyRollout,
		RecordPolicyObservation:  c.RecordPolicyObservation,
	}
}

func (c commandV3) command() meta.Command {
	return meta.Command{
		Kind: c.Kind, ClusterUID: c.ClusterUID, MetaGroupUID: c.MetaGroupUID, Admin: c.Admin,
		Genesis: c.Genesis, RegisterNode: c.RegisterNode, UpdateNodeEndpoints: c.UpdateNodeEndpoints,
		CreateQueue: c.CreateQueue, UpdateQueuePolicy: c.UpdateQueuePolicy,
		ActivateNode: c.ActivateNode, BeginQueueCreation: c.BeginQueueCreation,
		RecordReplicaReady: c.RecordReplicaReady, ActivateQueueCreation: c.ActivateQueueCreation,
		BootstrapSecurity: c.BootstrapSecurity, CreateCredential: c.CreateCredential,
		RevokeCredential: c.RevokeCredential, ReplaceCredentialRoles: c.ReplaceCredentialRoles,
		UpsertRole: c.UpsertRole, RegisterService: c.RegisterService,
		RecordServiceInstall: c.RecordServiceInstall, RecordServiceStop: c.RecordServiceStop,
		UpdateQueuePolicyRollout: c.UpdateQueuePolicyRollout,
		RecordPolicyObservation:  c.RecordPolicyObservation,
	}
}

func v3Command(kind meta.CommandKind) bool {
	switch kind {
	case meta.CmdBootstrapSecurity, meta.CmdCreateCredential, meta.CmdRevokeCredential, meta.CmdReplaceCredentialRoles, meta.CmdUpsertRole, meta.CmdRegisterService, meta.CmdRecordServiceInstall, meta.CmdRecordServiceStop, meta.CmdUpdateQueuePolicyRollout, meta.CmdRecordPolicyObservation:
		return true
	default:
		return false
	}
}
