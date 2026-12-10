package metalog

import "github.com/dong123444/RivetMQ/internal/meta"

const frameVersionV4 = 4

// frozenCommandV4 编码 v4 副本替换命令的输入。
type frozenCommandV4 struct {
	Kind                    meta.CommandKind
	ClusterUID              meta.ClusterUID
	MetaGroupUID            meta.MetaGroupUID
	Admin                   *meta.AdminContext
	BeginReplicaReplacement *meta.BeginReplicaReplacementInput
}

type wireFrameV4 struct {
	Scope        Scope           `json:"Scope"`
	Origin       Origin          `json:"Origin"`
	InitialPeers []uint64        `json:"InitialPeers"`
	Command      frozenCommandV4 `json:"Command"`
}

func v4Command(kind meta.CommandKind) bool {
	return kind == meta.CmdBeginReplicaReplacement
}

func freezeV4(command meta.Command) frozenCommandV4 {
	return frozenCommandV4{
		Kind: command.Kind, ClusterUID: command.ClusterUID, MetaGroupUID: command.MetaGroupUID,
		Admin: command.Admin, BeginReplicaReplacement: command.BeginReplicaReplacement,
	}
}

func (c frozenCommandV4) command() meta.Command {
	return meta.Command{
		Kind: c.Kind, ClusterUID: c.ClusterUID, MetaGroupUID: c.MetaGroupUID,
		Admin: c.Admin, BeginReplicaReplacement: c.BeginReplicaReplacement,
	}
}
