package metalog

import "github.com/dong123444/RivetMQ/internal/meta"

const frameVersionV6 = 6

type frozenScopeV6 struct {
	ClusterUID   meta.ClusterUID
	MetaGroupUID meta.MetaGroupUID
}

type frozenOriginV6 struct {
	ReplicaID uint64
	RunID     [16]byte
	Sequence  uint64
}

type frozenAdminContextV6 struct {
	ActionID         meta.ActionID
	Principal        string
	Reason           string
	RequestID        string
	Source           string
	ObservedWallTime string
}

type frozenEndpointSetV6 struct {
	Client string
	Admin  string
	Raft   string
}

type frozenCertificateBindingV6 struct {
	SAN         string
	Fingerprint [32]byte
}

// frozenEnrollmentInputV6 固定 v6 登记输入的持久化字段集合。
type frozenEnrollmentInputV6 struct {
	NodeUID     meta.NodeUID
	Endpoints   frozenEndpointSetV6
	Binding     frozenCertificateBindingV6
	FaultDomain string
}

// frozenCommandV6 只编码 R1c 新增的数据节点登记命令。
type frozenCommandV6 struct {
	Kind           meta.CommandKind
	ClusterUID     meta.ClusterUID
	MetaGroupUID   meta.MetaGroupUID
	Admin          *frozenAdminContextV6
	EnrollDataNode *frozenEnrollmentInputV6
}

type wireFrameV6 struct {
	Scope        frozenScopeV6   `json:"Scope"`
	Origin       frozenOriginV6  `json:"Origin"`
	InitialPeers []uint64        `json:"InitialPeers"`
	Command      frozenCommandV6 `json:"Command"`
}

func v6Command(kind meta.CommandKind) bool {
	return kind == meta.CmdEnrollDataNode
}

func freezeV6(command meta.Command) frozenCommandV6 {
	var input *frozenEnrollmentInputV6
	if command.EnrollDataNode != nil {
		value := *command.EnrollDataNode
		input = &frozenEnrollmentInputV6{
			NodeUID:     value.NodeUID,
			Endpoints:   frozenEndpointSetV6{Client: value.Endpoints.Client, Admin: value.Endpoints.Admin, Raft: value.Endpoints.Raft},
			Binding:     frozenCertificateBindingV6{SAN: value.Binding.SAN, Fingerprint: value.Binding.Fingerprint},
			FaultDomain: value.FaultDomain,
		}
	}
	var admin *frozenAdminContextV6
	if command.Admin != nil {
		value := command.Admin
		admin = &frozenAdminContextV6{
			ActionID: value.ActionID, Principal: value.Principal, Reason: value.Reason,
			RequestID: value.RequestID, Source: value.Source, ObservedWallTime: value.ObservedWallTime,
		}
	}
	return frozenCommandV6{
		Kind: command.Kind, ClusterUID: command.ClusterUID, MetaGroupUID: command.MetaGroupUID,
		Admin: admin, EnrollDataNode: input,
	}
}

func (c frozenCommandV6) command() meta.Command {
	var input *meta.EnrollDataNodeInput
	if c.EnrollDataNode != nil {
		value := *c.EnrollDataNode
		input = &meta.EnrollDataNodeInput{
			NodeUID:     value.NodeUID,
			Endpoints:   meta.EndpointSet{Client: value.Endpoints.Client, Admin: value.Endpoints.Admin, Raft: value.Endpoints.Raft},
			Binding:     meta.CertificateBinding{SAN: value.Binding.SAN, Fingerprint: value.Binding.Fingerprint},
			FaultDomain: value.FaultDomain,
		}
	}
	var admin *meta.AdminContext
	if c.Admin != nil {
		value := *c.Admin
		admin = &meta.AdminContext{
			ActionID: value.ActionID, Principal: value.Principal, Reason: value.Reason,
			RequestID: value.RequestID, Source: value.Source, ObservedWallTime: value.ObservedWallTime,
		}
	}
	return meta.Command{
		Kind: c.Kind, ClusterUID: c.ClusterUID, MetaGroupUID: c.MetaGroupUID,
		Admin: admin, EnrollDataNode: input,
	}
}

func freezeScopeV6(scope Scope) frozenScopeV6 {
	return frozenScopeV6{ClusterUID: scope.ClusterUID, MetaGroupUID: scope.MetaGroupUID}
}

func freezeOriginV6(origin Origin) frozenOriginV6 {
	return frozenOriginV6{ReplicaID: origin.ReplicaID, RunID: origin.RunID, Sequence: origin.Sequence}
}

func (s frozenScopeV6) scope() Scope {
	return Scope{ClusterUID: s.ClusterUID, MetaGroupUID: s.MetaGroupUID}
}

func (o frozenOriginV6) origin() Origin {
	return Origin{ReplicaID: o.ReplicaID, RunID: o.RunID, Sequence: o.Sequence}
}
