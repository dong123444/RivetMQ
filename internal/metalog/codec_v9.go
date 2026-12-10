package metalog

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/queue"
)

const frameVersionV9 = 9

type servicePositionV9 struct {
	Index   uint64
	Ordinal uint32
}
type serviceIdentityV9 struct {
	NodeUID      string
	ServiceEpoch uint64
	BootID       [16]byte
}
type serviceClaimV9 struct {
	ClusterUID   string
	MetaGroupUID string
	Instance     serviceIdentityV9
	PublicKey    [32]byte
	ActionID     string
	Position     servicePositionV9
}
type serviceTargetV9 struct {
	ClusterUID      string
	MetaGroupUID    string
	QueueUID        string
	PartitionUID    string
	OwnerGroupUID   string
	LifecycleEpoch  uint64
	PlacementEpoch  uint64
	PlacementDigest [32]byte
}
type serviceRegisterV9 struct {
	Claim          serviceClaimV9
	Instance       serviceIdentityV9
	PublicKey      [32]byte
	ProofNonce     [16]byte
	ProofSignature []byte
}
type serviceInstallV9 struct {
	Claim          serviceClaimV9
	Use            uint8
	ClusterUID     string
	Instance       serviceIdentityV9
	PublicKey      [32]byte
	SecurityEpoch  uint64
	SecurityDigest [32]byte
	ReadIndex      uint64
	AppliedIndex   uint64
	CommitIndex    uint64
	Nonce          [16]byte
	Signature      []byte
}
type serviceStopV9 struct {
	Claim      serviceClaimV9
	ClusterUID string
	Instance   serviceIdentityV9
	PublicKey  [32]byte
	ReadIndex  uint64
	Nonce      [16]byte
	Signature  []byte
}
type serviceObservationV9 struct {
	Claim              serviceClaimV9
	Use                uint8
	ClusterUID         string
	QueueUID           string
	PartitionUID       string
	OwnerGroupUID      string
	NodeUID            string
	BootID             [16]byte
	PublicKey          [32]byte
	ReplicaID          uint64
	RunID              [16]byte
	Term               uint64
	LeaderSession      uint64
	MetaReadIndex      uint64
	DefinitionRevision uint64
	PolicyDigest       [32]byte
	Signature          []byte
}
type serviceGrantV9 struct {
	Claim          serviceClaimV9
	SecurityEpoch  uint64
	SecurityDigest [32]byte
	Targets        []serviceTargetV9
	Nonce          [16]byte
	Signature      []byte
}

type executionOriginV9 struct {
	Class           uint8
	Claim           *serviceClaimV9 `json:",omitempty"`
	SystemOperation string
}

type taskPolicyV9 struct {
	PolicyVersion           uint64
	MaxDeliveryAttempts     uint32
	LeaseDuration           int64
	RetryAlgorithm          string
	RetryBaseDelay          int64
	RetryMultiplier         uint32
	RetryMaxDelay           int64
	TerminalResultRetention int64
	RedriveCooldown         int64
	MaxMessageBytes         uint32
}
type queueDefinitionV9 struct {
	UID                   string
	Name                  string
	Revision              uint64
	Policy                taskPolicyV9
	RF                    uint8
	DevelopmentSingleNode bool
	LifecycleEpoch        uint64
	Mode                  string
	Partitions            []string
}
type replicaPlacementV9 struct {
	NodeUID   string
	ReplicaID uint64
}
type partitionDefinitionV9 struct {
	UID            string
	QueueUID       string
	OwnerGroupUID  string
	PlacementEpoch uint64
	State          string
	Replicas       []replicaPlacementV9
}
type endpointSetV9 struct{ Client, Admin, Raft string }
type certificateBindingV9 struct {
	SAN         string
	Fingerprint [32]byte
}
type securityResourceV9 struct{ Kind, ClusterUID, QueueUID string }
type securityGrantV9 struct {
	Permission string
	Resource   securityResourceV9
}
type roleRecordV9 struct {
	ID       string
	Revision uint64
	Grants   []securityGrantV9
}
type credentialRecordV9 struct {
	ID            string
	SecretHash    [32]byte
	Principal     string
	Roles         []string
	Status        string
	Revision      uint64
	SecurityEpoch uint64
}
type createQueueV9 struct {
	Definition queueDefinitionV9
	Partitions []partitionDefinitionV9
}
type policyUpdateV9 struct {
	QueueUID         string
	ExpectedRevision uint64
	Policy           taskPolicyV9
}
type revokeCredentialV9 struct {
	KeyID            string
	ExpectedRevision uint64
}
type replaceCredentialRolesV9 struct {
	KeyID            string
	ExpectedRevision uint64
	Roles            []string
}
type upsertRoleV9 struct {
	Role             roleRecordV9
	ExpectedRevision uint64
}
type replicaReplacementV9 struct {
	QueueUID, PartitionUID, OwnerGroupUID                                 string
	ExpectedQueueRevision, ExpectedLifecycleEpoch, ExpectedPlacementEpoch uint64
	OldNodeUID                                                            string
	OldReplicaID                                                          uint64
	TargetNodeUID                                                         string
	ExpectedTargetNodeRevision, TargetReplicaID                           uint64
	AttemptID                                                             [16]byte
}
type enrollDataNodeV9 struct {
	NodeUID     string
	Endpoints   endpointSetV9
	Binding     certificateBindingV9
	FaultDomain string
}
type publicCommandV9 struct {
	CreateQueue              *createQueueV9            `json:",omitempty"`
	UpdateQueuePolicy        *policyUpdateV9           `json:",omitempty"`
	UpdateQueuePolicyRollout *policyUpdateV9           `json:",omitempty"`
	CreateCredential         *credentialRecordV9       `json:",omitempty"`
	RevokeCredential         *revokeCredentialV9       `json:",omitempty"`
	ReplaceCredentialRoles   *replaceCredentialRolesV9 `json:",omitempty"`
	UpsertRole               *upsertRoleV9             `json:",omitempty"`
	BeginReplicaReplacement  *replicaReplacementV9     `json:",omitempty"`
	EnrollDataNode           *enrollDataNodeV9         `json:",omitempty"`
}

type serviceCommandV9 struct {
	Kind                    meta.CommandKind
	ClusterUID              meta.ClusterUID
	MetaGroupUID            meta.MetaGroupUID
	Admin                   *frozenAdminContextV6
	ExecutionOrigin         *executionOriginV9 `json:",omitempty"`
	Public                  *publicCommandV9   `json:",omitempty"`
	RegisterService         *serviceRegisterV9 `json:",omitempty"`
	RecordServiceInstall    *serviceInstallV9  `json:",omitempty"`
	RecordServiceStop       *serviceStopV9     `json:",omitempty"`
	RecordPolicyObservation *struct {
		ActionID    string
		Observation serviceObservationV9
	} `json:",omitempty"`
	GrantServiceData    *serviceGrantV9        `json:",omitempty"`
	RecordServiceTarget *serviceTargetRecordV9 `json:",omitempty"`
}
type wireFrameV9 struct {
	Scope        frozenScopeV6
	Origin       frozenOriginV6
	InitialPeers []uint64
	Command      serviceCommandV9
}

func fixedPositionV9(p queue.Position) servicePositionV9 {
	return servicePositionV9{p.Index, p.Ordinal}
}
func (p servicePositionV9) position() queue.Position {
	return queue.Position{Index: p.Index, Ordinal: p.Ordinal}
}
func fixedIdentityV9(i meta.ServiceInstanceID) serviceIdentityV9 {
	return serviceIdentityV9{string(i.NodeUID), i.ServiceEpoch, i.BootID}
}
func (i serviceIdentityV9) identity() meta.ServiceInstanceID {
	return meta.ServiceInstanceID{NodeUID: meta.NodeUID(i.NodeUID), ServiceEpoch: i.ServiceEpoch, BootID: i.BootID}
}
func fixedClaimV9(c meta.ServiceClaim) serviceClaimV9 {
	return serviceClaimV9{string(c.ClusterUID), string(c.MetaGroupUID), fixedIdentityV9(c.Instance), c.PublicKey, string(c.ActionID), fixedPositionV9(c.Position)}
}
func (c serviceClaimV9) claim() meta.ServiceClaim {
	return meta.ServiceClaim{ClusterUID: meta.ClusterUID(c.ClusterUID), MetaGroupUID: meta.MetaGroupUID(c.MetaGroupUID), Instance: c.Instance.identity(), PublicKey: c.PublicKey, ActionID: meta.ActionID(c.ActionID), Position: c.Position.position()}
}
func fixedTargetV9(t queue.ServiceTarget) serviceTargetV9 {
	return serviceTargetV9{t.ClusterUID, t.MetaGroupUID, string(t.QueueUID), string(t.PartitionUID), string(t.OwnerGroupUID), t.LifecycleEpoch, t.PlacementEpoch, t.PlacementDigest}
}
func (t serviceTargetV9) target() queue.ServiceTarget {
	return queue.ServiceTarget{ClusterUID: t.ClusterUID, MetaGroupUID: t.MetaGroupUID, QueueUID: queue.QueueUID(t.QueueUID), PartitionUID: queue.PartitionUID(t.PartitionUID), OwnerGroupUID: queue.OwnerGroupUID(t.OwnerGroupUID), LifecycleEpoch: t.LifecycleEpoch, PlacementEpoch: t.PlacementEpoch, PlacementDigest: t.PlacementDigest}
}
func serviceAdminV9(a *meta.AdminContext) *frozenAdminContextV6 {
	if a == nil {
		return nil
	}
	return &frozenAdminContextV6{ActionID: a.ActionID, Principal: a.Principal, Reason: a.Reason, RequestID: a.RequestID, Source: a.Source, ObservedWallTime: a.ObservedWallTime}
}

func fixedPolicyV9(p queue.TaskPolicySnapshot) taskPolicyV9 {
	return taskPolicyV9{p.PolicyVersion, p.MaxDeliveryAttempts, int64(p.LeaseDuration), p.RetryAlgorithm, int64(p.RetryBaseDelay), p.RetryMultiplier, int64(p.RetryMaxDelay), int64(p.TerminalResultRetention), int64(p.RedriveCooldown), p.MaxMessageBytes}
}
func (p taskPolicyV9) policy() queue.TaskPolicySnapshot {
	return queue.TaskPolicySnapshot{PolicyVersion: p.PolicyVersion, MaxDeliveryAttempts: p.MaxDeliveryAttempts, LeaseDuration: time.Duration(p.LeaseDuration), RetryAlgorithm: p.RetryAlgorithm, RetryBaseDelay: time.Duration(p.RetryBaseDelay), RetryMultiplier: p.RetryMultiplier, RetryMaxDelay: time.Duration(p.RetryMaxDelay), TerminalResultRetention: time.Duration(p.TerminalResultRetention), RedriveCooldown: time.Duration(p.RedriveCooldown), MaxMessageBytes: p.MaxMessageBytes}
}
func fixedQueueDefinitionV9(q meta.QueueDefinition) queueDefinitionV9 {
	parts := make([]string, len(q.Partitions))
	for i, v := range q.Partitions {
		parts[i] = string(v)
	}
	return queueDefinitionV9{string(q.UID), q.Name, q.Revision, fixedPolicyV9(q.Policy), q.RF, q.DevelopmentSingleNode, q.LifecycleEpoch, string(q.Mode), parts}
}
func (q queueDefinitionV9) definition() meta.QueueDefinition {
	parts := make([]queue.PartitionUID, len(q.Partitions))
	for i, v := range q.Partitions {
		parts[i] = queue.PartitionUID(v)
	}
	return meta.QueueDefinition{UID: queue.QueueUID(q.UID), Name: q.Name, Revision: q.Revision, Policy: q.Policy.policy(), RF: q.RF, DevelopmentSingleNode: q.DevelopmentSingleNode, LifecycleEpoch: q.LifecycleEpoch, Mode: queue.QueueMode(q.Mode), Partitions: parts}
}
func fixedPartitionV9(p meta.PartitionDefinition) partitionDefinitionV9 {
	replicas := make([]replicaPlacementV9, len(p.Replicas))
	for i, r := range p.Replicas {
		replicas[i] = replicaPlacementV9{string(r.NodeUID), r.ReplicaID}
	}
	return partitionDefinitionV9{string(p.UID), string(p.QueueUID), string(p.OwnerGroupUID), p.PlacementEpoch, string(p.State), replicas}
}
func (p partitionDefinitionV9) definition() meta.PartitionDefinition {
	replicas := make([]meta.ReplicaPlacement, len(p.Replicas))
	for i, r := range p.Replicas {
		replicas[i] = meta.ReplicaPlacement{NodeUID: meta.NodeUID(r.NodeUID), ReplicaID: r.ReplicaID}
	}
	return meta.PartitionDefinition{UID: queue.PartitionUID(p.UID), QueueUID: queue.QueueUID(p.QueueUID), OwnerGroupUID: queue.OwnerGroupUID(p.OwnerGroupUID), PlacementEpoch: p.PlacementEpoch, State: meta.PartitionState(p.State), Replicas: replicas}
}
func fixedCredentialV9(c meta.CredentialRecord) credentialRecordV9 {
	roles := make([]string, len(c.Roles))
	for i, v := range c.Roles {
		roles[i] = string(v)
	}
	return credentialRecordV9{string(c.ID), c.SecretHash, c.Principal, roles, string(c.Status), c.Revision, c.SecurityEpoch}
}
func (c credentialRecordV9) credential() meta.CredentialRecord {
	roles := make([]meta.RoleID, len(c.Roles))
	for i, v := range c.Roles {
		roles[i] = meta.RoleID(v)
	}
	return meta.CredentialRecord{ID: meta.KeyID(c.ID), SecretHash: c.SecretHash, Principal: c.Principal, Roles: roles, Status: meta.CredentialStatus(c.Status), Revision: c.Revision, SecurityEpoch: c.SecurityEpoch}
}
func fixedRoleV9(r meta.RoleRecord) roleRecordV9 {
	grants := make([]securityGrantV9, len(r.Grants))
	for i, g := range r.Grants {
		grants[i] = securityGrantV9{string(g.Permission), securityResourceV9{string(g.Resource.Kind), string(g.Resource.ClusterUID), string(g.Resource.QueueUID)}}
	}
	return roleRecordV9{string(r.ID), r.Revision, grants}
}
func (r roleRecordV9) role() meta.RoleRecord {
	grants := make([]meta.Grant, len(r.Grants))
	for i, g := range r.Grants {
		grants[i] = meta.Grant{Permission: meta.Permission(g.Permission), Resource: meta.Resource{Kind: meta.ResourceKind(g.Resource.Kind), ClusterUID: meta.ClusterUID(g.Resource.ClusterUID), QueueUID: queue.QueueUID(g.Resource.QueueUID)}}
	}
	return meta.RoleRecord{ID: meta.RoleID(r.ID), Revision: r.Revision, Grants: grants}
}

func fixedPublicCommandV9(c meta.Command) *publicCommandV9 {
	p := &publicCommandV9{}
	if x := c.CreateQueue; x != nil {
		parts := make([]partitionDefinitionV9, len(x.Partitions))
		for i, v := range x.Partitions {
			parts[i] = fixedPartitionV9(v)
		}
		p.CreateQueue = &createQueueV9{fixedQueueDefinitionV9(x.Definition), parts}
	}
	if x := c.UpdateQueuePolicy; x != nil {
		p.UpdateQueuePolicy = &policyUpdateV9{string(x.QueueUID), x.ExpectedRevision, fixedPolicyV9(x.Policy)}
	}
	if x := c.UpdateQueuePolicyRollout; x != nil {
		p.UpdateQueuePolicyRollout = &policyUpdateV9{string(x.QueueUID), x.ExpectedRevision, fixedPolicyV9(x.Policy)}
	}
	if x := c.CreateCredential; x != nil {
		v := fixedCredentialV9(x.Credential)
		p.CreateCredential = &v
	}
	if x := c.RevokeCredential; x != nil {
		p.RevokeCredential = &revokeCredentialV9{string(x.KeyID), x.ExpectedRevision}
	}
	if x := c.ReplaceCredentialRoles; x != nil {
		roles := make([]string, len(x.Roles))
		for i, v := range x.Roles {
			roles[i] = string(v)
		}
		p.ReplaceCredentialRoles = &replaceCredentialRolesV9{string(x.KeyID), x.ExpectedRevision, roles}
	}
	if x := c.UpsertRole; x != nil {
		p.UpsertRole = &upsertRoleV9{fixedRoleV9(x.Role), x.ExpectedRevision}
	}
	if x := c.BeginReplicaReplacement; x != nil {
		p.BeginReplicaReplacement = &replicaReplacementV9{string(x.QueueUID), string(x.PartitionUID), string(x.OwnerGroupUID), x.ExpectedQueueRevision, x.ExpectedLifecycleEpoch, x.ExpectedPlacementEpoch, string(x.OldNodeUID), x.OldReplicaID, string(x.TargetNodeUID), x.ExpectedTargetNodeRevision, x.TargetReplicaID, [16]byte(x.AttemptID)}
	}
	if x := c.EnrollDataNode; x != nil {
		p.EnrollDataNode = &enrollDataNodeV9{string(x.NodeUID), endpointSetV9{x.Endpoints.Client, x.Endpoints.Admin, x.Endpoints.Raft}, certificateBindingV9{x.Binding.SAN, x.Binding.Fingerprint}, x.FaultDomain}
	}
	return p
}

func (p *publicCommandV9) payloadCount() int {
	if p == nil {
		return 0
	}
	n := 0
	for _, present := range []bool{p.CreateQueue != nil, p.UpdateQueuePolicy != nil, p.UpdateQueuePolicyRollout != nil, p.CreateCredential != nil, p.RevokeCredential != nil, p.ReplaceCredentialRoles != nil, p.UpsertRole != nil, p.BeginReplicaReplacement != nil, p.EnrollDataNode != nil} {
		if present {
			n++
		}
	}
	return n
}
func (p *publicCommandV9) command(kind meta.CommandKind) (meta.Command, error) {
	if p == nil || p.payloadCount() != 1 {
		return meta.Command{}, errors.New("v9公开命令载荷缺失或混合")
	}
	c := meta.Command{Kind: kind}
	switch kind {
	case meta.CmdCreateQueue:
		if p.CreateQueue == nil {
			return c, errors.New("v9 CreateQueue载荷不匹配")
		}
		parts := make([]meta.PartitionDefinition, len(p.CreateQueue.Partitions))
		for i, v := range p.CreateQueue.Partitions {
			parts[i] = v.definition()
		}
		c.CreateQueue = &meta.CreateQueueInput{Definition: p.CreateQueue.Definition.definition(), Partitions: parts}
	case meta.CmdUpdateQueuePolicy:
		if p.UpdateQueuePolicy == nil {
			return c, errors.New("v9 UpdateQueuePolicy载荷不匹配")
		}
		x := p.UpdateQueuePolicy
		c.UpdateQueuePolicy = &meta.UpdateQueuePolicyInput{QueueUID: queue.QueueUID(x.QueueUID), ExpectedRevision: x.ExpectedRevision, Policy: x.Policy.policy()}
	case meta.CmdUpdateQueuePolicyRollout:
		if p.UpdateQueuePolicyRollout == nil {
			return c, errors.New("v9 UpdateQueuePolicyRollout载荷不匹配")
		}
		x := p.UpdateQueuePolicyRollout
		c.UpdateQueuePolicyRollout = &meta.UpdateQueuePolicyRolloutInput{QueueUID: queue.QueueUID(x.QueueUID), ExpectedRevision: x.ExpectedRevision, Policy: x.Policy.policy()}
	case meta.CmdCreateCredential:
		if p.CreateCredential == nil {
			return c, errors.New("v9 CreateCredential载荷不匹配")
		}
		x := p.CreateCredential.credential()
		c.CreateCredential = &meta.CreateCredentialInput{Credential: x}
	case meta.CmdRevokeCredential:
		if p.RevokeCredential == nil {
			return c, errors.New("v9 RevokeCredential载荷不匹配")
		}
		x := p.RevokeCredential
		c.RevokeCredential = &meta.RevokeCredentialInput{KeyID: meta.KeyID(x.KeyID), ExpectedRevision: x.ExpectedRevision}
	case meta.CmdReplaceCredentialRoles:
		if p.ReplaceCredentialRoles == nil {
			return c, errors.New("v9 ReplaceCredentialRoles载荷不匹配")
		}
		x := p.ReplaceCredentialRoles
		roles := make([]meta.RoleID, len(x.Roles))
		for i, v := range x.Roles {
			roles[i] = meta.RoleID(v)
		}
		c.ReplaceCredentialRoles = &meta.ReplaceCredentialRolesInput{KeyID: meta.KeyID(x.KeyID), ExpectedRevision: x.ExpectedRevision, Roles: roles}
	case meta.CmdUpsertRole:
		if p.UpsertRole == nil {
			return c, errors.New("v9 UpsertRole载荷不匹配")
		}
		x := p.UpsertRole
		c.UpsertRole = &meta.UpsertRoleInput{Role: x.Role.role(), ExpectedRevision: x.ExpectedRevision}
	case meta.CmdBeginReplicaReplacement:
		if p.BeginReplicaReplacement == nil {
			return c, errors.New("v9 BeginReplicaReplacement载荷不匹配")
		}
		x := p.BeginReplicaReplacement
		c.BeginReplicaReplacement = &meta.BeginReplicaReplacementInput{QueueUID: queue.QueueUID(x.QueueUID), PartitionUID: queue.PartitionUID(x.PartitionUID), OwnerGroupUID: queue.OwnerGroupUID(x.OwnerGroupUID), ExpectedQueueRevision: x.ExpectedQueueRevision, ExpectedLifecycleEpoch: x.ExpectedLifecycleEpoch, ExpectedPlacementEpoch: x.ExpectedPlacementEpoch, OldNodeUID: meta.NodeUID(x.OldNodeUID), OldReplicaID: x.OldReplicaID, TargetNodeUID: meta.NodeUID(x.TargetNodeUID), ExpectedTargetNodeRevision: x.ExpectedTargetNodeRevision, TargetReplicaID: x.TargetReplicaID, AttemptID: meta.AttemptID(x.AttemptID)}
	case meta.CmdEnrollDataNode:
		if p.EnrollDataNode == nil {
			return c, errors.New("v9 EnrollDataNode载荷不匹配")
		}
		x := p.EnrollDataNode
		c.EnrollDataNode = &meta.EnrollDataNodeInput{NodeUID: meta.NodeUID(x.NodeUID), Endpoints: meta.EndpointSet{Client: x.Endpoints.Client, Admin: x.Endpoints.Admin, Raft: x.Endpoints.Raft}, Binding: meta.CertificateBinding{SAN: x.Binding.SAN, Fingerprint: x.Binding.Fingerprint}, FaultDomain: x.FaultDomain}
	default:
		return c, errors.New("v9不支持公开命令")
	}
	return c, nil
}

func freezeServiceCommandV9(c meta.Command) serviceCommandV9 {
	f := serviceCommandV9{Kind: c.Kind, ClusterUID: c.ClusterUID, MetaGroupUID: c.MetaGroupUID, Admin: serviceAdminV9(c.Admin)}
	if c.ExecutionOrigin != nil {
		o := c.ExecutionOrigin
		var claim *serviceClaimV9
		if o.Claim != nil {
			fixed := fixedClaimV9(*o.Claim)
			claim = &fixed
		}
		f.ExecutionOrigin = &executionOriginV9{Class: uint8(o.Class), Claim: claim, SystemOperation: o.SystemOperation}
	}
	if publicOriginV9Command(c.Kind) {
		f.Public = fixedPublicCommandV9(c)
	}
	if x := c.RegisterService; x != nil {
		f.RegisterService = &serviceRegisterV9{fixedClaimV9(x.Claim), fixedIdentityV9(x.Instance), x.PublicKey, x.ProofNonce, append([]byte(nil), x.ProofSignature...)}
	}
	if x := c.RecordServiceInstall; x != nil {
		r := x.Receipt
		f.RecordServiceInstall = &serviceInstallV9{fixedClaimV9(r.Claim), uint8(r.Use), string(r.ClusterUID), fixedIdentityV9(r.Instance), r.PublicKey, r.SecurityEpoch, r.SecurityDigest, r.ReadIndex, r.AppliedIndex, r.CommitIndex, r.Nonce, append([]byte(nil), r.Signature...)}
	}
	if x := c.RecordServiceStop; x != nil {
		r := x.Receipt
		f.RecordServiceStop = &serviceStopV9{fixedClaimV9(r.Claim), string(r.ClusterUID), fixedIdentityV9(r.Instance), r.PublicKey, r.ReadIndex, r.Nonce, append([]byte(nil), r.Signature...)}
	}
	if x := c.RecordPolicyObservation; x != nil {
		o := x.Observation
		f.RecordPolicyObservation = &struct {
			ActionID    string
			Observation serviceObservationV9
		}{string(x.ActionID), serviceObservationV9{fixedClaimV9(o.Claim), uint8(o.Use), string(o.ClusterUID), string(o.QueueUID), string(o.PartitionUID), string(o.OwnerGroupUID), string(o.NodeUID), o.BootID, o.PublicKey, o.ReplicaID, o.RunID, o.Term, o.LeaderSession, o.MetaReadIndex, o.DefinitionRevision, o.PolicyDigest, append([]byte(nil), o.Signature...)}}
	}
	if c.RecordServiceTarget != nil {
		f.RecordServiceTarget = fixedTargetRecordV9(*c.RecordServiceTarget)
	}
	if x := c.GrantServiceData; x != nil {
		targets := make([]serviceTargetV9, len(x.Targets))
		for i, t := range x.Targets {
			targets[i] = fixedTargetV9(t)
		}
		f.GrantServiceData = &serviceGrantV9{fixedClaimV9(x.Claim), x.SecurityEpoch, x.SecurityDigest, targets, x.Nonce, append([]byte(nil), x.Signature...)}
	}
	return f
}

func (f serviceCommandV9) command() (meta.Command, error) {
	c := meta.Command{Kind: f.Kind, ClusterUID: f.ClusterUID, MetaGroupUID: f.MetaGroupUID}
	if f.Admin != nil {
		a := f.Admin
		c.Admin = &meta.AdminContext{ActionID: a.ActionID, Principal: a.Principal, Reason: a.Reason, RequestID: a.RequestID, Source: a.Source, ObservedWallTime: a.ObservedWallTime}
	}
	switch f.Kind {
	case meta.CmdRegisterService:
		if f.RegisterService == nil {
			return c, errors.New("v9 RegisterService载荷缺失")
		}
		x := f.RegisterService
		c.RegisterService = &meta.RegisterServiceInput{Claim: x.Claim.claim(), Instance: x.Instance.identity(), PublicKey: x.PublicKey, ProofNonce: x.ProofNonce, ProofSignature: append([]byte(nil), x.ProofSignature...)}
	case meta.CmdRecordServiceInstall:
		if f.RecordServiceInstall == nil {
			return c, errors.New("v9 Install载荷缺失")
		}
		x := f.RecordServiceInstall
		c.RecordServiceInstall = &meta.RecordServiceInstallInput{Receipt: meta.ServiceInstallReceipt{Claim: x.Claim.claim(), Use: meta.AuthorityUse(x.Use), ClusterUID: meta.ClusterUID(x.ClusterUID), Instance: x.Instance.identity(), PublicKey: x.PublicKey, SecurityEpoch: x.SecurityEpoch, SecurityDigest: x.SecurityDigest, ReadIndex: x.ReadIndex, AppliedIndex: x.AppliedIndex, CommitIndex: x.CommitIndex, Nonce: x.Nonce, Signature: append([]byte(nil), x.Signature...)}}
	case meta.CmdRecordServiceStop:
		if f.RecordServiceStop == nil {
			return c, errors.New("v9 Stop载荷缺失")
		}
		x := f.RecordServiceStop
		c.RecordServiceStop = &meta.RecordServiceStopInput{Receipt: meta.ServiceStopReceipt{Claim: x.Claim.claim(), ClusterUID: meta.ClusterUID(x.ClusterUID), Instance: x.Instance.identity(), PublicKey: x.PublicKey, ReadIndex: x.ReadIndex, Nonce: x.Nonce, Signature: append([]byte(nil), x.Signature...)}}
	case meta.CmdRecordPolicyObservation:
		if f.RecordPolicyObservation == nil {
			return c, errors.New("v9 Observation载荷缺失")
		}
		x := f.RecordPolicyObservation
		o := x.Observation
		c.RecordPolicyObservation = &meta.RecordPolicyObservationInput{ActionID: meta.ActionID(x.ActionID), Observation: meta.PolicyObservation{Claim: o.Claim.claim(), Use: meta.AuthorityUse(o.Use), ClusterUID: meta.ClusterUID(o.ClusterUID), QueueUID: queue.QueueUID(o.QueueUID), PartitionUID: queue.PartitionUID(o.PartitionUID), OwnerGroupUID: queue.OwnerGroupUID(o.OwnerGroupUID), NodeUID: meta.NodeUID(o.NodeUID), BootID: o.BootID, PublicKey: o.PublicKey, ReplicaID: o.ReplicaID, RunID: o.RunID, Term: o.Term, LeaderSession: o.LeaderSession, MetaReadIndex: o.MetaReadIndex, DefinitionRevision: o.DefinitionRevision, PolicyDigest: o.PolicyDigest, Signature: append([]byte(nil), o.Signature...)}}
	case meta.CmdRecordServiceTarget:
		if f.RecordServiceTarget == nil {
			return c, errors.New("v9 Target记录载荷缺失")
		}
		c.RecordServiceTarget = f.RecordServiceTarget.input()
	case meta.CmdGrantServiceData:
		if f.GrantServiceData == nil {
			return c, errors.New("v9 Grant载荷缺失")
		}
		x := f.GrantServiceData
		targets := make([]queue.ServiceTarget, len(x.Targets))
		for i, t := range x.Targets {
			targets[i] = t.target()
		}
		c.GrantServiceData = &meta.GrantServiceDataInput{Claim: x.Claim.claim(), SecurityEpoch: x.SecurityEpoch, SecurityDigest: x.SecurityDigest, Targets: targets, Nonce: x.Nonce, Signature: append([]byte(nil), x.Signature...)}
	default:
		if !publicOriginV9Command(f.Kind) {
			return c, fmt.Errorf("v9不支持命令 %s", f.Kind)
		}
		public, err := f.Public.command(f.Kind)
		if err != nil {
			return c, err
		}
		public.ClusterUID, public.MetaGroupUID, public.Admin = f.ClusterUID, f.MetaGroupUID, c.Admin
		c = public
	}
	if publicOriginV9Command(f.Kind) {
		if f.ExecutionOrigin == nil {
			return c, errors.New("v9公开命令缺少ExecutionOrigin")
		}
		o := f.ExecutionOrigin
		var claim *meta.ServiceClaim
		if o.Claim != nil {
			v := o.Claim.claim()
			claim = &v
		}
		c.ExecutionOrigin = &meta.ExecutionOrigin{Class: meta.ExecutionClass(o.Class), Claim: claim, SystemOperation: o.SystemOperation}
	} else if f.ExecutionOrigin != nil || f.Public != nil {
		return c, errors.New("v9服务命令混入公开ExecutionOrigin/载荷")
	}
	return c, nil
}

func v9Command(kind meta.CommandKind) bool {
	return requiresServiceClaimV9(kind) || kind == meta.CmdGrantServiceData || kind == meta.CmdRecordServiceTarget
}

func publicOriginV9Command(kind meta.CommandKind) bool {
	switch kind {
	case meta.CmdCreateQueue, meta.CmdUpdateQueuePolicy, meta.CmdUpdateQueuePolicyRollout, meta.CmdCreateCredential, meta.CmdRevokeCredential, meta.CmdReplaceCredentialRoles, meta.CmdUpsertRole, meta.CmdBeginReplicaReplacement, meta.CmdEnrollDataNode:
		return true
	default:
		return false
	}
}
func v9FrameCommand(frame Frame) bool {
	return v9Command(frame.Command.Kind) || publicOriginV9Command(frame.Command.Kind) && frame.Command.ExecutionOrigin != nil
}

func validateServiceV9Binding(f Frame) error {
	if publicOriginV9Command(f.Command.Kind) {
		o := f.Command.ExecutionOrigin
		public := fixedPublicCommandV9(f.Command)
		if o == nil || o.Class != meta.ExecutionPublic || o.Claim == nil || o.SystemOperation != "" || f.Command.Admin == nil || public.payloadCount() != 1 {
			return errors.New("v9公开命令ExecutionOrigin或payload union无效")
		}
		if _, err := public.command(f.Command.Kind); err != nil {
			return err
		}
		claim := o.Claim
		if claim.Validate() != nil || claim.ClusterUID != f.Scope.ClusterUID || claim.MetaGroupUID != f.Scope.MetaGroupUID || claim.ClusterUID != f.Command.ClusterUID || claim.MetaGroupUID != f.Command.MetaGroupUID {
			return errors.New("v9公开ExecutionOrigin claim与帧作用域不匹配")
		}
		return nil
	}
	if f.Command.ExecutionOrigin != nil {
		return errors.New("v9服务命令不能携带ExecutionOrigin")
	}
	claim := meta.ServiceClaim{}
	switch f.Command.Kind {
	case meta.CmdRegisterService:
		x := f.Command.RegisterService
		claim = x.Claim
		if x.Instance != claim.Instance || x.PublicKey != claim.PublicKey {
			return errors.New("v9 RegisterService身份与claim不匹配")
		}
	case meta.CmdRecordServiceInstall:
		x := f.Command.RecordServiceInstall.Receipt
		claim = x.Claim
		if x.Instance != claim.Instance || x.PublicKey != claim.PublicKey || x.ClusterUID != claim.ClusterUID {
			return errors.New("v9 Install身份与claim不匹配")
		}
	case meta.CmdRecordServiceStop:
		x := f.Command.RecordServiceStop.Receipt
		claim = x.Claim
		if x.Instance != claim.Instance || x.PublicKey != claim.PublicKey || x.ClusterUID != claim.ClusterUID {
			return errors.New("v9 Stop身份与claim不匹配")
		}
	case meta.CmdRecordPolicyObservation:
		claim = f.Command.RecordPolicyObservation.Observation.Claim
	case meta.CmdRecordServiceTarget:
		claim = f.Command.RecordServiceTarget.Coordinator
	case meta.CmdGrantServiceData:
		claim = f.Command.GrantServiceData.Claim
	default:
		return errors.New("v9命令kind无效")
	}
	if claim.ClusterUID != f.Scope.ClusterUID || claim.MetaGroupUID != f.Scope.MetaGroupUID || claim.ClusterUID != f.Command.ClusterUID || claim.MetaGroupUID != f.Command.MetaGroupUID {
		return errors.New("v9 ServiceClaim与帧作用域不匹配")
	}
	return nil
}

// preflightV9Targets先用Token计数，避免encoding/json按攻击者提供的超大数组分配切片。
func preflightV9Targets(payload []byte) error {
	d := json.NewDecoder(bytes.NewReader(payload))
	var walk func(int, int) error
	walk = func(arrayLimit int, depth int) error {
		if depth > 32 {
			return errors.New("v9 JSON嵌套深度超过32")
		}
		tok, err := d.Token()
		if err != nil {
			return err
		}
		delim, ok := tok.(json.Delim)
		if !ok {
			return nil
		}
		switch delim {
		case '{':
			for d.More() {
				k, err := d.Token()
				if err != nil {
					return err
				}
				key, ok := k.(string)
				if !ok {
					return errors.New("v9 JSON对象键无效")
				}
				if err := walk(v9ArrayLimit(key), depth+1); err != nil {
					return err
				}
			}
			_, err = d.Token()
			return err
		case '[':
			count := 0
			for d.More() {
				if arrayLimit > 0 {
					count++
					if count > arrayLimit {
						return fmt.Errorf("v9 数组元素超过上限%d", arrayLimit)
					}
				}
				if err := walk(0, depth+1); err != nil {
					return err
				}
			}
			_, err = d.Token()
			return err
		default:
			return errors.New("v9 JSON容器无效")
		}
	}
	if err := walk(0, 0); err != nil {
		return fmt.Errorf("v9 JSON预检失败: %w", err)
	}
	return nil
}

func v9ArrayLimit(field string) int {
	switch field {
	case "Targets", "Partitions":
		return 1024
	case "Grants":
		return 256
	case "Roles":
		return 32
	case "Replicas", "SourceReplicas", "TargetReplicas", "InitialPeers":
		return 3
	default:
		return 0
	}
}
