package metalog

import "github.com/dong123444/RivetMQ/internal/meta"

// commandV1 是 五种 v1 命令的固定编码结构，字段及顺序保持旧 meta.Command 编码。
type commandV1 struct {
	Kind                meta.CommandKind
	ClusterUID          meta.ClusterUID
	MetaGroupUID        meta.MetaGroupUID
	Admin               *meta.AdminContext
	Genesis             *meta.GenesisInput
	RegisterNode        *meta.RegisterNodeInput
	UpdateNodeEndpoints *meta.UpdateNodeEndpointsInput
	CreateQueue         *meta.CreateQueueInput
	UpdateQueuePolicy   *meta.UpdateQueuePolicyInput
}

type wireFrameV1 struct {
	Scope        Scope     `json:"Scope"`
	Origin       Origin    `json:"Origin"`
	InitialPeers []uint64  `json:"InitialPeers"`
	Command      commandV1 `json:"Command"`
}

func freezeV1(command meta.Command) commandV1 {
	return commandV1{command.Kind, command.ClusterUID, command.MetaGroupUID, command.Admin, command.Genesis, command.RegisterNode, command.UpdateNodeEndpoints, command.CreateQueue, command.UpdateQueuePolicy}
}

func (c commandV1) command() meta.Command {
	return meta.Command{Kind: c.Kind, ClusterUID: c.ClusterUID, MetaGroupUID: c.MetaGroupUID, Admin: c.Admin, Genesis: c.Genesis, RegisterNode: c.RegisterNode, UpdateNodeEndpoints: c.UpdateNodeEndpoints, CreateQueue: c.CreateQueue, UpdateQueuePolicy: c.UpdateQueuePolicy}
}
