package metalog

import "github.com/dong123444/RivetMQ/internal/meta"

// commandV2 保留 v2 readiness 命令的线协议字段。
type commandV2 struct {
	Kind                  meta.CommandKind
	ClusterUID            meta.ClusterUID
	MetaGroupUID          meta.MetaGroupUID
	Admin                 *meta.AdminContext
	Genesis               *meta.GenesisInput
	RegisterNode          *meta.RegisterNodeInput
	UpdateNodeEndpoints   *meta.UpdateNodeEndpointsInput
	CreateQueue           *meta.CreateQueueInput
	UpdateQueuePolicy     *meta.UpdateQueuePolicyInput
	ActivateNode          *meta.ActivateNodeInput
	BeginQueueCreation    *meta.BeginQueueCreationInput
	RecordReplicaReady    *meta.RecordReplicaReadyInput
	ActivateQueueCreation *meta.ActivateQueueCreationInput
}

type wireFrameV2 struct {
	Scope        Scope     `json:"Scope"`
	Origin       Origin    `json:"Origin"`
	InitialPeers []uint64  `json:"InitialPeers"`
	Command      commandV2 `json:"Command"`
}

func freezeV2(c meta.Command) commandV2 {
	return commandV2{c.Kind, c.ClusterUID, c.MetaGroupUID, c.Admin, c.Genesis, c.RegisterNode, c.UpdateNodeEndpoints, c.CreateQueue, c.UpdateQueuePolicy, c.ActivateNode, c.BeginQueueCreation, c.RecordReplicaReady, c.ActivateQueueCreation}
}
func (c commandV2) command() meta.Command {
	return meta.Command{Kind: c.Kind, ClusterUID: c.ClusterUID, MetaGroupUID: c.MetaGroupUID, Admin: c.Admin, Genesis: c.Genesis, RegisterNode: c.RegisterNode, UpdateNodeEndpoints: c.UpdateNodeEndpoints, CreateQueue: c.CreateQueue, UpdateQueuePolicy: c.UpdateQueuePolicy, ActivateNode: c.ActivateNode, BeginQueueCreation: c.BeginQueueCreation, RecordReplicaReady: c.RecordReplicaReady, ActivateQueueCreation: c.ActivateQueueCreation}
}
