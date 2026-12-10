package metalog

import (
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/queue"
)

// 固定WAL结构逐字段冻结，不嵌入会继续演化的领域对象。
type serviceTokenV9 struct {
	ClusterUID, MetaGroupUID, NodeUID string
	Epoch                             uint64
	BootID                            [16]byte
	PublicKey                         [32]byte
}
type serviceFenceV9 struct {
	Token                            serviceTokenV9
	ClaimActionID                    string
	ClaimPosition, InstalledPosition servicePositionV9
}
type serviceCapabilityV9 struct {
	Token             serviceTokenV9
	ClaimActionID     string
	ClaimPosition     servicePositionV9
	GrantActionID     string
	GrantPosition     servicePositionV9
	Target            serviceTargetV9
	InstalledPosition servicePositionV9
}
type serviceTargetObservationV9 struct {
	Subject                              serviceClaimV9
	GrantActionID                        string
	GrantPosition                        servicePositionV9
	GrantDigest                          [32]byte
	Target                               serviceTargetV9
	Reporter                             serviceClaimV9
	Nonce                                [16]byte
	RequestDigest                        [32]byte
	ReplicaID                            uint64
	RunID, RequestID                     [16]byte
	Term, LeaderSession, RuntimeEpoch    uint64
	ReadIndex, AppliedIndex, CommitIndex uint64
	ConfigurationDigest                  [32]byte
	Fence                                serviceFenceV9
	Capability                           serviceCapabilityV9
	Signature                            []byte
}
type serviceTargetRecordV9 struct {
	Coordinator      serviceClaimV9
	ControlSignature []byte
	Observation      serviceTargetObservationV9
}

func fixedTokenV9(t queue.ServiceToken) serviceTokenV9 {
	return serviceTokenV9{t.ClusterUID, t.MetaGroupUID, t.NodeUID, t.Epoch, t.BootID, t.PublicKey}
}
func (t serviceTokenV9) token() queue.ServiceToken {
	return queue.ServiceToken{ClusterUID: t.ClusterUID, MetaGroupUID: t.MetaGroupUID, NodeUID: t.NodeUID, Epoch: t.Epoch, BootID: t.BootID, PublicKey: t.PublicKey}
}
func fixedTargetRecordV9(in meta.RecordServiceTargetInput) *serviceTargetRecordV9 {
	o := in.Observation
	f := o.Fence
	c := o.Capability
	return &serviceTargetRecordV9{Coordinator: fixedClaimV9(in.Coordinator), ControlSignature: append([]byte(nil), in.ControlSignature...), Observation: serviceTargetObservationV9{
		Subject: fixedClaimV9(o.Subject), GrantActionID: string(o.GrantActionID), GrantPosition: fixedPositionV9(o.GrantPosition), GrantDigest: o.GrantDigest, Target: fixedTargetV9(o.Target), Reporter: fixedClaimV9(o.Reporter), Nonce: o.Nonce, RequestDigest: o.RequestDigest, ReplicaID: o.ReplicaID, RunID: o.RunID, RequestID: o.RequestID, Term: o.Term, LeaderSession: o.LeaderSession, RuntimeEpoch: o.RuntimeEpoch, ReadIndex: o.ReadIndex, AppliedIndex: o.AppliedIndex, CommitIndex: o.CommitIndex, ConfigurationDigest: o.ConfigurationDigest, Signature: append([]byte(nil), o.Signature...),
		Fence:      serviceFenceV9{Token: fixedTokenV9(f.Token), ClaimActionID: f.ClaimActionID, ClaimPosition: fixedPositionV9(f.ClaimPosition), InstalledPosition: fixedPositionV9(f.InstalledPosition)},
		Capability: serviceCapabilityV9{Token: fixedTokenV9(c.Input.Fence.Token), ClaimActionID: c.Input.Fence.ClaimActionID, ClaimPosition: fixedPositionV9(c.Input.Fence.ClaimPosition), GrantActionID: c.Input.GrantActionID, GrantPosition: fixedPositionV9(c.Input.GrantPosition), Target: fixedTargetV9(c.Input.Target), InstalledPosition: fixedPositionV9(c.InstalledPosition)},
	}}
}
func (in serviceTargetRecordV9) input() *meta.RecordServiceTargetInput {
	o := in.Observation
	f := o.Fence
	c := o.Capability
	return &meta.RecordServiceTargetInput{Coordinator: in.Coordinator.claim(), ControlSignature: append([]byte(nil), in.ControlSignature...), Observation: meta.ServiceTargetObservation{
		Subject: o.Subject.claim(), GrantActionID: meta.ActionID(o.GrantActionID), GrantPosition: o.GrantPosition.position(), GrantDigest: o.GrantDigest, Target: o.Target.target(), Reporter: o.Reporter.claim(), Nonce: o.Nonce, RequestDigest: o.RequestDigest, ReplicaID: o.ReplicaID, RunID: o.RunID, RequestID: o.RequestID, Term: o.Term, LeaderSession: o.LeaderSession, RuntimeEpoch: o.RuntimeEpoch, ReadIndex: o.ReadIndex, AppliedIndex: o.AppliedIndex, CommitIndex: o.CommitIndex, ConfigurationDigest: o.ConfigurationDigest, Signature: append([]byte(nil), o.Signature...),
		Fence:      queue.ServiceFenceRecord{Token: f.Token.token(), ClaimActionID: f.ClaimActionID, ClaimPosition: f.ClaimPosition.position(), InstalledPosition: f.InstalledPosition.position()},
		Capability: queue.ServiceCapabilityRecord{Input: queue.ServiceCapabilityInput{Fence: queue.ServiceFenceInput{Token: c.Token.token(), ClaimActionID: c.ClaimActionID, ClaimPosition: c.ClaimPosition.position()}, GrantActionID: c.GrantActionID, GrantPosition: c.GrantPosition.position(), Target: c.Target.target()}, InstalledPosition: c.InstalledPosition.position()},
	}}
}
