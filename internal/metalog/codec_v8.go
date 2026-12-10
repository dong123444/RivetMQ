package metalog

import (
	"bytes"

	"github.com/dong123444/RivetMQ/internal/meta"
)

// v8 DTO 固定新接管命令的持久字段与顺序，不直接编码可演进的运行时类型。
type serviceBootIdentityV8 struct {
	NodeUID meta.NodeUID
	BootID  [16]byte
}

type serviceStartProofV8 struct {
	Identity  serviceBootIdentityV8
	PublicKey [32]byte
	Nonce     [16]byte
	Signature []byte
}

type serviceStartReceiptV8 struct {
	NodeUID   meta.NodeUID
	Revision  uint64
	Endpoints frozenEndpointSetV6
	Binding   frozenCertificateBindingV6
	BootID    [16]byte
	Nonce     [16]byte
	Capacity  uint32
}

type serviceStartInputV8 struct {
	NodeUID        meta.NodeUID
	ExpectedEpoch  uint64
	ExpectedBootID [16]byte
	Start          serviceStartProofV8
	Receipt        serviceStartReceiptV8
}

type serviceStartCommandV8 struct {
	Kind                 meta.CommandKind
	ClusterUID           meta.ClusterUID
	MetaGroupUID         meta.MetaGroupUID
	Admin                *frozenAdminContextV6
	BeginServiceTakeover *serviceStartInputV8
}

type serviceStartFrameV8 struct {
	Scope        frozenScopeV6
	Origin       frozenOriginV6
	InitialPeers []uint64
	Command      serviceStartCommandV8
}

func freezeServiceStartFrameV8(frame Frame) serviceStartFrameV8 {
	c := frame.Command
	f := serviceStartFrameV8{
		Scope: freezeScopeV6(frame.Scope), Origin: freezeOriginV6(frame.Origin), InitialPeers: frame.InitialPeers,
		Command: serviceStartCommandV8{Kind: c.Kind, ClusterUID: c.ClusterUID, MetaGroupUID: c.MetaGroupUID},
	}
	if a := c.Admin; a != nil {
		f.Command.Admin = &frozenAdminContextV6{ActionID: a.ActionID, Principal: a.Principal, Reason: a.Reason, RequestID: a.RequestID, Source: a.Source, ObservedWallTime: a.ObservedWallTime}
	}
	if in := c.BeginServiceTakeover; in != nil {
		r := in.Receipt
		f.Command.BeginServiceTakeover = &serviceStartInputV8{
			NodeUID: in.NodeUID, ExpectedEpoch: in.ExpectedEpoch, ExpectedBootID: in.ExpectedBootID,
			Start:   serviceStartProofV8{Identity: serviceBootIdentityV8{NodeUID: in.Start.Identity.NodeUID, BootID: in.Start.Identity.BootID}, PublicKey: in.Start.PublicKey, Nonce: in.Start.Nonce, Signature: bytes.Clone(in.Start.Signature)},
			Receipt: serviceStartReceiptV8{NodeUID: r.NodeUID, Revision: r.Revision, Endpoints: frozenEndpointSetV6{Client: r.Endpoints.Client, Admin: r.Endpoints.Admin, Raft: r.Endpoints.Raft}, Binding: frozenCertificateBindingV6{SAN: r.Binding.SAN, Fingerprint: r.Binding.Fingerprint}, BootID: r.BootID, Nonce: r.Nonce, Capacity: r.Capacity},
		}
	}
	return f
}

func (f serviceStartFrameV8) frame() Frame {
	c := f.Command
	frame := Frame{Scope: f.Scope.scope(), Origin: f.Origin.origin(), InitialPeers: f.InitialPeers, Command: meta.Command{Kind: c.Kind, ClusterUID: c.ClusterUID, MetaGroupUID: c.MetaGroupUID}}
	if a := c.Admin; a != nil {
		frame.Command.Admin = &meta.AdminContext{ActionID: a.ActionID, Principal: a.Principal, Reason: a.Reason, RequestID: a.RequestID, Source: a.Source, ObservedWallTime: a.ObservedWallTime}
	}
	if in := c.BeginServiceTakeover; in != nil {
		r := in.Receipt
		frame.Command.BeginServiceTakeover = &meta.BeginServiceTakeoverInput{
			NodeUID: in.NodeUID, ExpectedEpoch: in.ExpectedEpoch, ExpectedBootID: in.ExpectedBootID,
			Start:   meta.ServiceStartProof{Identity: meta.ServiceBootIdentity{NodeUID: in.Start.Identity.NodeUID, BootID: in.Start.Identity.BootID}, PublicKey: in.Start.PublicKey, Nonce: in.Start.Nonce, Signature: bytes.Clone(in.Start.Signature)},
			Receipt: meta.InitReceipt{NodeUID: r.NodeUID, Revision: r.Revision, Endpoints: meta.EndpointSet{Client: r.Endpoints.Client, Admin: r.Endpoints.Admin, Raft: r.Endpoints.Raft}, Binding: meta.CertificateBinding{SAN: r.Binding.SAN, Fingerprint: r.Binding.Fingerprint}, BootID: r.BootID, Nonce: r.Nonce, Capacity: r.Capacity},
		}
	}
	return frame
}
