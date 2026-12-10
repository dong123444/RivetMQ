package node

import (
	"context"
	"crypto/rand"
	"errors"
	"reflect"
	"slices"

	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metaraft"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/partition"
	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/raftplane"
	"github.com/dong123444/RivetMQ/internal/storage"
)

type serviceDataGrantResult struct {
	Found     bool
	Grant     *meta.ServiceDataGrant
	Result    meta.Result
	ReadIndex uint64
}

type localServiceCapabilityBinding struct {
	group *managedGroup
	input queue.ServiceCapabilityInput
	peers []uint64
}

// readServiceCapabilityMeta沿既有固定白名单转发到Meta leader，每次使用新nonce。
func (r *Runtime) readServiceCapabilityMeta(ctx context.Context, query metastore.Query) (metaraft.ReadProof, error) {
	var nonce [16]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return metaraft.ReadProof{}, err
	}
	return r.readMetaWithID(ctx, query, nonce)
}

// validateTargetControlClaim核当前Meta身份及目录pin；签名结构正确不等于当前有权。
func (r *Runtime) validateTargetControlClaim(ctx context.Context, claim meta.ServiceClaim, actual *raftplane.Peer, role meta.NodeRole) error {
	if claim.Validate() != nil || claim.ClusterUID != r.options.ClusterUID || claim.MetaGroupUID != r.options.MetaGroupUID {
		return auth.ErrAuthorityUnavailable
	}
	directory, err := r.readServiceCapabilityMeta(ctx, metastore.Query{Kind: metastore.QueryClusterNodes})
	if err != nil {
		return err
	}
	if err := r.validateServiceStartDirectory(directory); err != nil {
		return err
	}
	i := directoryNodeIndex(directory.Value, claim.Instance.NodeUID)
	if i < 0 || directory.Value.Nodes[i].State != meta.NodeActive || directory.Value.NodeAttributes[i].Attributes.Roles&role != role {
		return auth.ErrAuthorityUnavailable
	}
	peer, err := r.trustedTopologyPeer(directory.Value.Nodes[i])
	if err != nil {
		return err
	}
	if actual != nil && (actual.NodeUID != peer.NodeUID || actual.Endpoint != peer.Endpoint || actual.SAN != peer.SAN || actual.Fingerprint != peer.Fingerprint) {
		return auth.ErrPermissionDenied
	}
	binding := directory.Value.Nodes[i].Binding
	if binding.SAN != peer.SAN || binding.Fingerprint != peer.Fingerprint {
		return auth.ErrAuthorityUnavailable
	}
	head, err := r.readServiceCapabilityMeta(ctx, metastore.Query{Kind: metastore.QueryServiceSession, NodeUID: claim.Instance.NodeUID})
	if err != nil {
		return err
	}
	session := head.Value.ServiceSession
	if !head.Value.Found || session == nil || session.Validate() != nil || session.ClusterUID != claim.ClusterUID || session.Instance != claim.Instance || session.PublicKey != claim.PublicKey || session.ClaimActionID != claim.ActionID || session.ClaimPosition != claim.Position {
		return auth.ErrAuthorityUnavailable
	}
	registered, err := r.readServiceCapabilityMeta(ctx, metastore.Query{Kind: metastore.QueryService, Instance: claim.Instance})
	if err != nil {
		return err
	}
	record := registered.Value.Service
	if !registered.Value.Found || record == nil || record.Validate() != nil || record.ClusterUID != claim.ClusterUID || record.ID != claim.Instance || record.PublicKey != claim.PublicKey || record.Stop != nil {
		return auth.ErrAuthorityUnavailable
	}
	return nil
}

func (r *Runtime) targetControlOwner(ctx context.Context, target queue.ServiceTarget, owner meta.NodeUID) (uint64, [32]byte, error) {
	proof, err := r.readServiceCapabilityMeta(ctx, metastore.Query{Kind: metastore.QueryQueueTopology, QueueUID: target.QueueUID})
	if err != nil {
		return 0, [32]byte{}, err
	}
	topology := proof.Value.Topology
	if !proof.Value.Found || topology == nil || topology.Definition.Mode == queue.ModeCreating || topology.Definition.Mode == queue.ModeDeleted || topology.Definition.LifecycleEpoch != target.LifecycleEpoch {
		return 0, [32]byte{}, auth.ErrAuthorityUnavailable
	}
	for _, part := range topology.Partitions {
		if part.UID != target.PartitionUID || part.OwnerGroupUID != target.OwnerGroupUID || part.PlacementEpoch != target.PlacementEpoch || part.State != meta.PartitionActive {
			continue
		}
		digest, err := meta.ServiceTargetPlacementDigest(part)
		if err != nil || digest != target.PlacementDigest {
			return 0, [32]byte{}, auth.ErrAuthorityUnavailable
		}
		var replica uint64
		voters := make([]uint64, 0, len(part.Replicas))
		for _, placement := range part.Replicas {
			voters = append(voters, placement.ReplicaID)
			if placement.NodeUID == owner {
				replica = placement.ReplicaID
			}
		}
		slices.Sort(voters)
		configuration, err := meta.ServiceTargetConfigurationDigest(voters)
		if err != nil || replica == 0 {
			return 0, [32]byte{}, auth.ErrAuthorityUnavailable
		}
		return replica, configuration, nil
	}
	return 0, [32]byte{}, auth.ErrAuthorityUnavailable
}

// handleTargetCapabilityControl分离协调者、subject和目标owner；不开放任意Meta写。
func (r *Runtime) handleTargetCapabilityControl(ctx context.Context, peer raftplane.Peer, request raftplane.ServiceLifecycleRequest) (raftplane.ServiceLifecycleResponse, error) {
	ctx, done, err := r.beginLocalCapabilityControl(ctx)
	if err != nil {
		return raftplane.ServiceLifecycleResponse{}, err
	}
	defer done()
	c := request.Control
	if c == nil || c.Owner != r.options.NodeUID || r.metaReplica(c.Coordinator.Instance.NodeUID) == 0 {
		return raftplane.ServiceLifecycleResponse{}, auth.ErrPermissionDenied
	}
	reporter := r.serviceClaim.Load()
	if reporter == nil || reporter.Instance.BootID != r.bootID || r.sessionSigner == nil || reporter.PublicKey != r.sessionSigner.PublicKey() {
		return raftplane.ServiceLifecycleResponse{}, auth.ErrAuthorityUnavailable
	}
	var binding localServiceCapabilityBinding
	if localMetaReplica(r.options) == 0 {
		binding, err = r.resolveDataOwnerTargetControl(ctx, peer, *c, c.Kind != meta.ServiceTargetProbeKind)
	} else {
		if err := r.validateTargetControlClaim(ctx, c.Coordinator, &peer, meta.NodeRoleController); err != nil {
			return raftplane.ServiceLifecycleResponse{}, err
		}
		if err := r.validateTargetControlClaim(ctx, *reporter, nil, meta.NodeRoleData); err != nil {
			return raftplane.ServiceLifecycleResponse{}, err
		}
		binding, err = r.resolveLocalServiceCapability(ctx, c.Grant, c.Target, c.Kind != meta.ServiceTargetProbeKind)
	}
	if err != nil {
		return raftplane.ServiceLifecycleResponse{}, err
	}
	if binding.group.plan.identity.ReplicaID != c.OwnerReplicaID {
		return raftplane.ServiceLifecycleResponse{}, auth.ErrPermissionDenied
	}
	response := raftplane.ServiceLifecycleResponse{Bootstrap: request.Bootstrap, Kind: request.Kind}
	if c.Kind == meta.ServiceTargetProbeKind {
		// 路由提示只读owner已发布快照，不发owner请求，不执行原生I/O或更新target。
		facts := binding.group.runner.Status()
		if binding.group.plan.identity.ReplicaID != c.OwnerReplicaID || !groupConfigurationServes(facts, binding.input.Target, binding.peers, c.OwnerReplicaID) {
			return raftplane.ServiceLifecycleResponse{}, auth.ErrAuthorityUnavailable
		}
		configuration, err := meta.ServiceTargetConfigurationDigest(binding.peers)
		if err != nil {
			return raftplane.ServiceLifecycleResponse{}, err
		}
		message, err := meta.ServiceTargetControlSigningBytes(*c)
		if err != nil {
			return raftplane.ServiceLifecycleResponse{}, err
		}
		var digest [32]byte
		copy(digest[:], message)
		probe, err := r.sessionSigner.SignServiceTargetProbe(meta.ServiceTargetProbe{Reporter: *reporter, RequestDigest: digest, ReplicaID: binding.group.plan.identity.ReplicaID, RunID: facts.RunID, RuntimeEpoch: facts.Epoch, Term: facts.Term, Leader: facts.Leader && facts.Ready, ConfigurationDigest: configuration})
		if err != nil {
			return raftplane.ServiceLifecycleResponse{}, err
		}
		response.TargetProbe = &probe
	} else if c.Kind == meta.ServiceTargetInstall {
		applied, err := binding.group.runner.InstallServiceCapability(ctx, binding.input)
		if err != nil {
			return raftplane.ServiceLifecycleResponse{}, err
		}
		response.CapabilityInstalled = &raftplane.ServiceCapabilityInstallResult{Code: applied.Code, Record: applied.Record, AppliedPosition: applied.AppliedPosition}
	} else {
		observed, err := binding.group.runner.ObserveServiceCapability(ctx, binding.input, c.Nonce)
		if err != nil {
			return raftplane.ServiceLifecycleResponse{}, err
		}
		conf := observed.State.Meta.ConfState
		if !observed.Current || observed.Fence == nil || observed.Capability == nil || !r.isGroupOpen(binding.group) || observed.Proof.ReplicaID != c.OwnerReplicaID || !configurationServes(conf, observed.State.Meta.Membership, binding.input.Target, binding.peers, c.OwnerReplicaID) {
			return raftplane.ServiceLifecycleResponse{}, auth.ErrAuthorityUnavailable
		}
		reporter = r.serviceClaim.Load()
		if reporter == nil || reporter.Instance.BootID != r.bootID || r.sessionSigner == nil || reporter.PublicKey != r.sessionSigner.PublicKey() {
			return raftplane.ServiceLifecycleResponse{}, auth.ErrAuthorityUnavailable
		}
		if localMetaReplica(r.options) == 0 {
			if _, err := r.resolveDataOwnerTargetControl(ctx, peer, *c, false); err != nil {
				return raftplane.ServiceLifecycleResponse{}, err
			}
		} else if err := r.validateTargetControlClaim(ctx, *reporter, nil, meta.NodeRoleData); err != nil {
			return raftplane.ServiceLifecycleResponse{}, err
		}
		configuration, err := meta.ServiceTargetConfigurationDigest(binding.peers)
		if err != nil {
			return raftplane.ServiceLifecycleResponse{}, err
		}
		message, err := meta.ServiceTargetControlSigningBytes(*c)
		if err != nil {
			return raftplane.ServiceLifecycleResponse{}, err
		}
		var digest [32]byte
		copy(digest[:], message)
		proof := observed.Proof
		o := meta.ServiceTargetObservation{Subject: c.Grant.Claim, GrantActionID: c.Grant.ActionID, GrantPosition: c.Grant.Position, GrantDigest: c.Grant.Digest, Target: c.Target, Reporter: *reporter, Nonce: c.Nonce, RequestDigest: digest, ReplicaID: proof.ReplicaID, RunID: proof.RunID, RequestID: proof.RequestID, Term: proof.ObservedTerm, LeaderSession: proof.LeaderSession, RuntimeEpoch: proof.RuntimeEpoch, ReadIndex: proof.ReadIndex, AppliedIndex: proof.AppliedIndex, CommitIndex: proof.CommitIndex, ConfigurationDigest: configuration, Fence: *observed.Fence, Capability: *observed.Capability}
		o, err = r.sessionSigner.SignServiceTargetObservation(o)
		if err != nil {
			return raftplane.ServiceLifecycleResponse{}, err
		}
		response.TargetObservation = &o
	}
	if err := request.ValidateResponse(response); err != nil {
		return raftplane.ServiceLifecycleResponse{}, err
	}
	return response, nil
}

func (r *Runtime) installServiceCapabilityOn(ctx context.Context, owner meta.NodeUID, grant meta.ServiceDataGrant, target queue.ServiceTarget) (storage.AppliedServiceCapability, error) {
	response, err := r.callTargetCapabilityControl(ctx, owner, grant, target, meta.ServiceTargetInstall)
	if err != nil {
		return storage.AppliedServiceCapability{}, err
	}
	out := response.CapabilityInstalled
	return storage.AppliedServiceCapability{Code: out.Code, Record: out.Record, AppliedPosition: out.AppliedPosition}, nil
}

func (r *Runtime) observeServiceCapabilityOn(ctx context.Context, owner meta.NodeUID, grant meta.ServiceDataGrant, target queue.ServiceTarget) (meta.ServiceTargetObservation, error) {
	response, err := r.callTargetCapabilityControl(ctx, owner, grant, target, meta.ServiceTargetObserve)
	if err != nil {
		return meta.ServiceTargetObservation{}, err
	}
	return response.TargetObservation.Clone(), nil
}

type targetCapabilityControlResult struct {
	raftplane.ServiceLifecycleResponse
	control meta.ServiceTargetControl
}

// observeServiceTargetForMeta保留实际发送的原控制签名，不能事后用另一个nonce重新拼装。
func (r *Runtime) observeServiceTargetForMeta(ctx context.Context, owner meta.NodeUID, grant meta.ServiceDataGrant, target queue.ServiceTarget) (meta.RecordServiceTargetInput, error) {
	response, err := r.callTargetCapabilityControl(ctx, owner, grant, target, meta.ServiceTargetObserve)
	if err != nil {
		return meta.RecordServiceTargetInput{}, err
	}
	return meta.RecordServiceTargetInput{Coordinator: response.control.Coordinator, ControlSignature: append([]byte(nil), response.control.Signature...), Observation: response.TargetObservation.Clone()}, nil
}

// callTargetCapabilityControl只有一次发送；只有观察结果通过新的Meta身份检查后才能交给资格协调。
func (r *Runtime) callTargetCapabilityControl(ctx context.Context, owner meta.NodeUID, grant meta.ServiceDataGrant, target queue.ServiceTarget, kind string) (targetCapabilityControlResult, error) {
	ctx, done, err := r.beginLocalCapabilityControl(ctx)
	if err != nil {
		return targetCapabilityControlResult{}, err
	}
	defer done()
	claim := r.serviceClaim.Load()
	if claim == nil || claim.Instance.BootID != r.bootID || r.sessionSigner == nil || claim.PublicKey != r.sessionSigner.PublicKey() || r.client == nil || localMetaReplica(r.options) == 0 {
		return targetCapabilityControlResult{}, auth.ErrAuthorityUnavailable
	}
	if err := r.validateTargetControlClaim(ctx, *claim, nil, meta.NodeRoleController); err != nil {
		return targetCapabilityControlResult{}, err
	}
	replica, configuration, err := r.targetControlOwner(ctx, target, owner)
	if err != nil {
		return targetCapabilityControlResult{}, err
	}
	var nonce [16]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return targetCapabilityControlResult{}, err
	}
	control, err := r.sessionSigner.SignServiceTargetControl(meta.ServiceTargetControl{Kind: kind, Coordinator: *claim, Grant: grant, Target: target, Owner: owner, OwnerReplicaID: replica, BootstrapDigest: r.options.metaBootstrapDigest(), Nonce: nonce})
	if err != nil {
		return targetCapabilityControlResult{}, err
	}
	request := raftplane.ServiceLifecycleRequest{Kind: kind, Control: &control, Bootstrap: raftplane.BootstrapRequest{ClusterUID: string(r.options.ClusterUID), MetaGroupUID: string(r.options.MetaGroupUID), FromNodeUID: string(r.options.NodeUID), ToNodeUID: string(owner), ControllerReplicaID: r.metaReplica(owner), FromBootID: r.bootID, Nonce: nonce, MetaBootstrapDigest: r.options.metaBootstrapDigest()}}
	if err := request.Validate(); err != nil {
		return targetCapabilityControlResult{}, err
	}
	var response raftplane.ServiceLifecycleResponse
	if owner == r.options.NodeUID {
		peer, ok := r.trustedPeer(string(r.options.NodeUID))
		if !ok {
			return targetCapabilityControlResult{}, auth.ErrAuthorityUnavailable
		}
		response, err = r.HandleServiceLifecycle(ctx, peer, request)
	} else {
		if r.metaReplica(owner) == 0 {
			nodeProof, readErr := r.readServiceCapabilityMeta(ctx, metastore.Query{Kind: metastore.QueryNode, NodeUID: owner})
			if readErr != nil {
				return targetCapabilityControlResult{}, readErr
			}
			if !nodeProof.Value.Found || nodeProof.Value.Node == nil {
				return targetCapabilityControlResult{}, auth.ErrAuthorityUnavailable
			}
			candidate, peerErr := r.trustedTopologyPeer(*nodeProof.Value.Node)
			if peerErr != nil {
				return targetCapabilityControlResult{}, peerErr
			}
			response, err = r.client.ServiceLifecycleTarget(ctx, candidate, request)
		} else {
			response, err = r.client.ServiceLifecycle(ctx, request)
		}
	}
	if err == nil {
		err = request.ValidateResponse(response)
	}
	if err != nil {
		if kind == meta.ServiceTargetInstall {
			err = errors.Join(partition.ErrUnknown, err)
		}
		return targetCapabilityControlResult{}, err
	}
	if kind == meta.ServiceTargetProbeKind {
		probe := response.TargetProbe
		if probe == nil || probe.ConfigurationDigest != configuration {
			return targetCapabilityControlResult{}, auth.ErrAuthorityUnavailable
		}
		if err := r.validateTargetControlClaim(ctx, probe.Reporter, nil, meta.NodeRoleData); err != nil {
			return targetCapabilityControlResult{}, err
		}
		currentReplica, currentConfig, err := r.targetControlOwner(ctx, target, owner)
		if err != nil {
			return targetCapabilityControlResult{}, err
		}
		if currentReplica != replica || currentConfig != configuration {
			return targetCapabilityControlResult{}, auth.ErrAuthorityUnavailable
		}
	}
	if kind == meta.ServiceTargetObserve {
		o := response.TargetObservation
		if err := r.validateTargetControlClaim(ctx, o.Reporter, nil, meta.NodeRoleData); err != nil {
			return targetCapabilityControlResult{}, err
		}
		currentReplica, currentConf, err := r.targetControlOwner(ctx, target, owner)
		if err != nil {
			return targetCapabilityControlResult{}, err
		}
		if currentReplica != replica || currentConf != configuration || o.ConfigurationDigest != currentConf {
			return targetCapabilityControlResult{}, auth.ErrAuthorityUnavailable
		}
	}
	return targetCapabilityControlResult{ServiceLifecycleResponse: response, control: control.Clone()}, nil
}

func (r *Runtime) beginLocalCapabilityControl(ctx context.Context) (context.Context, func(), error) {
	if r == nil || ctx == nil || r.serviceClaim.Load() == nil || r.externalSealed.Load() || r.closing.Load() {
		return nil, nil, auth.ErrAuthorityUnavailable
	}
	done, err := r.beginOperation(ctx)
	if err != nil {
		return nil, nil, err
	}
	derived, cancel := r.runtimeContext(ctx)
	budget := r.options.Limits.RequestTimeout
	if budget == 0 {
		budget = raftplane.DefaultLimits().RequestTimeout
	}
	derived, stop := context.WithTimeout(derived, budget)
	select {
	case r.metaCapabilitySlots <- struct{}{}:
		return derived, func() { <-r.metaCapabilitySlots; stop(); cancel(); done() }, nil
	default:
		stop()
		cancel()
		done()
		return nil, nil, auth.ErrResourceLimit
	}
}

// localServiceCapability验证不可变原grant和当前Meta绑定；不以客户端传来的结构作授权证明。
func (r *Runtime) localServiceCapability(ctx context.Context, grant meta.ServiceDataGrant, target queue.ServiceTarget) (localServiceCapabilityBinding, error) {
	return r.resolveLocalServiceCapability(ctx, grant, target, true)
}

func (r *Runtime) resolveLocalServiceCapability(ctx context.Context, grant meta.ServiceDataGrant, target queue.ServiceTarget, updateTarget bool) (localServiceCapabilityBinding, error) {
	deny := func() (localServiceCapabilityBinding, error) {
		return localServiceCapabilityBinding{}, auth.ErrAuthorityUnavailable
	}
	if grant.Validate() != nil || grant.Claim.ClusterUID != r.options.ClusterUID || grant.Claim.MetaGroupUID != r.options.MetaGroupUID || !slices.Contains(grant.Targets, target) {
		return deny()
	}
	action, err := r.readServiceCapabilityMeta(ctx, metastore.Query{Kind: metastore.QueryAction, ActionID: grant.ActionID})
	if err != nil {
		return localServiceCapabilityBinding{}, err
	}
	if !action.Value.Found || action.Value.Action == nil || action.Value.Action.FirstResult.Code != meta.CodeApplied || action.Value.Action.FirstResult.AppliedPosition != grant.Position {
		return deny()
	}
	audit, err := r.readServiceCapabilityMeta(ctx, metastore.Query{Kind: metastore.QueryAudit, AuditSequence: action.Value.Action.AuditSequence})
	if err != nil {
		return localServiceCapabilityBinding{}, err
	}
	a := audit.Value.Audit
	if !audit.Value.Found || a == nil || a.Validate() != nil || a.Kind != meta.CmdGrantServiceData || a.GrantRequest == nil || a.Fingerprint != action.Value.Action.Fingerprint || a.Result != action.Value.Action.FirstResult {
		return deny()
	}
	original, err := meta.ServiceDataGrantFromRequest(a.Context, *a.GrantRequest, a.Position)
	if err != nil || !reflect.DeepEqual(original, grant) {
		return deny()
	}
	head, err := r.readServiceCapabilityMeta(ctx, metastore.Query{Kind: metastore.QueryServiceSession, NodeUID: grant.Claim.Instance.NodeUID})
	if err != nil {
		return localServiceCapabilityBinding{}, err
	}
	session := head.Value.ServiceSession
	if !head.Value.Found || session == nil || session.Validate() != nil || session.Instance != grant.Claim.Instance || session.PublicKey != grant.Claim.PublicKey || session.ClaimActionID != grant.Claim.ActionID || session.ClaimPosition != grant.Claim.Position {
		return deny()
	}
	service, err := r.readServiceCapabilityMeta(ctx, metastore.Query{Kind: metastore.QueryService, Instance: grant.Claim.Instance})
	if err != nil {
		return localServiceCapabilityBinding{}, err
	}
	if !service.Value.Found || service.Value.Service == nil || service.Value.Service.Stop != nil || service.Value.Service.PublicKey != grant.Claim.PublicKey {
		return deny()
	}
	directory, err := r.readServiceCapabilityMeta(ctx, metastore.Query{Kind: metastore.QueryClusterNodes})
	if err != nil {
		return localServiceCapabilityBinding{}, err
	}
	if err := r.validateServiceStartDirectory(directory); err != nil {
		return localServiceCapabilityBinding{}, err
	}
	caller := directoryNodeIndex(directory.Value, r.options.NodeUID)
	subject := directoryNodeIndex(directory.Value, grant.Claim.Instance.NodeUID)
	if caller < 0 || subject < 0 || directory.Value.Nodes[caller].State != meta.NodeActive || directory.Value.Nodes[subject].State != meta.NodeActive || directory.Value.NodeAttributes[caller].Attributes.Roles&meta.NodeRoleController == 0 || directory.Value.NodeAttributes[subject].Attributes.Roles&meta.NodeRoleData == 0 {
		return deny()
	}
	topology, err := r.readServiceCapabilityMeta(ctx, metastore.Query{Kind: metastore.QueryQueueTopology, QueueUID: target.QueueUID})
	if err != nil {
		return localServiceCapabilityBinding{}, err
	}
	t := topology.Value.Topology
	if !topology.Value.Found || t == nil || t.Definition.LifecycleEpoch != target.LifecycleEpoch || t.Definition.Mode == queue.ModeCreating || t.Definition.Mode == queue.ModeDeleted {
		return deny()
	}
	var peers []uint64
	var replica uint64
	for _, part := range t.Partitions {
		if part.UID != target.PartitionUID || part.OwnerGroupUID != target.OwnerGroupUID || part.PlacementEpoch != target.PlacementEpoch || part.State != meta.PartitionActive {
			continue
		}
		digest, err := meta.ServiceTargetPlacementDigest(part)
		if err != nil || digest != target.PlacementDigest {
			return deny()
		}
		for _, placement := range part.Replicas {
			peers = append(peers, placement.ReplicaID)
			if placement.NodeUID == r.options.NodeUID {
				replica = placement.ReplicaID
			}
		}
	}
	if replica == 0 || len(peers) == 0 {
		return deny()
	}
	slices.Sort(peers)
	scope := logcodec.Scope{ClusterUID: string(grant.Claim.ClusterUID), QueueUID: target.QueueUID, PartitionUID: target.PartitionUID, OwnerGroupUID: target.OwnerGroupUID}
	r.groupsMu.RLock()
	group := r.groups[scope]
	valid := group != nil && !group.closed && group.runner != nil && group.plan.identity.ReplicaID == replica
	r.groupsMu.RUnlock()
	if !valid || !groupConfigurationServes(group.runner.Status(), target, peers, replica) {
		return deny()
	}
	if updateTarget {
		if err := r.syncGroupDataTarget(ctx, group, topology); err != nil {
			return localServiceCapabilityBinding{}, err
		}
	}
	claim := grant.Claim
	input := queue.ServiceCapabilityInput{Fence: queue.ServiceFenceInput{Token: queue.ServiceToken{ClusterUID: string(claim.ClusterUID), MetaGroupUID: string(claim.MetaGroupUID), NodeUID: string(claim.Instance.NodeUID), Epoch: claim.Instance.ServiceEpoch, BootID: claim.Instance.BootID, PublicKey: claim.PublicKey}, ClaimActionID: string(claim.ActionID), ClaimPosition: claim.Position}, GrantActionID: string(grant.ActionID), GrantPosition: grant.Position, Target: target}
	return localServiceCapabilityBinding{group: group, input: input, peers: peers}, nil
}

func (r *Runtime) installLocalServiceCapability(ctx context.Context, grant meta.ServiceDataGrant, target queue.ServiceTarget) (storage.AppliedServiceCapability, error) {
	ctx, done, err := r.beginLocalCapabilityControl(ctx)
	if err != nil {
		return storage.AppliedServiceCapability{}, err
	}
	defer done()
	binding, err := r.localServiceCapability(ctx, grant, target)
	if err != nil {
		return storage.AppliedServiceCapability{}, err
	}
	return binding.group.runner.InstallServiceCapability(ctx, binding.input)
}

func (r *Runtime) observeLocalServiceCapability(ctx context.Context, grant meta.ServiceDataGrant, target queue.ServiceTarget, nonce [16]byte) (partition.ServiceCapabilityObservation, error) {
	if nonce == ([16]byte{}) {
		return partition.ServiceCapabilityObservation{}, auth.ErrPermissionDenied
	}
	ctx, done, err := r.beginLocalCapabilityControl(ctx)
	if err != nil {
		return partition.ServiceCapabilityObservation{}, err
	}
	defer done()
	binding, err := r.localServiceCapability(ctx, grant, target)
	if err != nil {
		return partition.ServiceCapabilityObservation{}, err
	}
	observed, err := binding.group.runner.ObserveServiceCapability(ctx, binding.input, nonce)
	if err != nil {
		return partition.ServiceCapabilityObservation{}, err
	}
	conf := observed.State.Meta.ConfState
	if !r.isGroupOpen(binding.group) || observed.Proof.ReplicaID != binding.group.plan.identity.ReplicaID || !configurationServes(conf, observed.State.Meta.Membership, binding.input.Target, binding.peers, observed.Proof.ReplicaID) {
		return partition.ServiceCapabilityObservation{}, auth.ErrAuthorityUnavailable
	}
	return observed, nil
}

// requestServiceDataGrant只发送一次完整原申请；调用者保留输入并显式查询UNKNOWN。
func (r *Runtime) requestServiceDataGrant(ctx context.Context, admin meta.AdminContext, input meta.GrantServiceDataInput) (serviceDataGrantResult, error) {
	return r.callOwnServiceDataGrant(ctx, admin, input, true)
}

// readServiceDataGrantResult只读原动作，允许查询本节点旧Boot请求，不重放写入。
func (r *Runtime) readServiceDataGrantResult(ctx context.Context, admin meta.AdminContext, input meta.GrantServiceDataInput) (serviceDataGrantResult, error) {
	return r.callOwnServiceDataGrant(ctx, admin, input, false)
}

func (r *Runtime) callOwnServiceDataGrant(ctx context.Context, admin meta.AdminContext, input meta.GrantServiceDataInput, write bool) (serviceDataGrantResult, error) {
	if r == nil || ctx == nil || ctx.Err() != nil || r.client == nil {
		return serviceDataGrantResult{}, metaraft.ErrNotAdmitted
	}
	if input.Claim.ClusterUID != r.options.ClusterUID || input.Claim.MetaGroupUID != r.options.MetaGroupUID || input.Claim.Instance.NodeUID != r.options.NodeUID || meta.VerifyServiceDataGrantRequest(admin, input) != nil {
		return serviceDataGrantResult{}, auth.ErrPermissionDenied
	}
	if write {
		claim := r.serviceClaim.Load()
		if r.externalSealed.Load() || r.closing.Load() || claim == nil || *claim != input.Claim || claim.Instance.BootID != r.bootID || r.sessionSigner == nil || claim.PublicKey != r.sessionSigner.PublicKey() {
			return serviceDataGrantResult{}, auth.ErrAuthorityUnavailable
		}
	}
	done, err := r.beginOperation(ctx)
	if err != nil {
		return serviceDataGrantResult{}, err
	}
	defer done()
	ctx, cancel := r.runtimeContext(ctx)
	defer cancel()
	budget := r.options.Limits.RequestTimeout
	if budget == 0 {
		budget = raftplane.DefaultLimits().RequestTimeout
	}
	ctx, stop := context.WithTimeout(ctx, budget)
	defer stop()
	select {
	case r.dataServiceSlots <- struct{}{}:
		defer func() { <-r.dataServiceSlots }()
	default:
		return serviceDataGrantResult{}, auth.ErrResourceLimit
	}
	var replica uint64
	var leader string
	if runner := r.meta.Load(); runner != nil {
		status := runner.Status()
		if !status.Ready || status.Fault != nil {
			return serviceDataGrantResult{}, metaraft.ErrNotLeader
		}
		replica, leader = status.LeaderID, r.peerForReplica(status.LeaderID)
	} else {
		proof, err := r.ReadNodeBootstrap(ctx)
		if err != nil {
			return serviceDataGrantResult{}, err
		}
		if proof.Proof == nil {
			return serviceDataGrantResult{}, auth.ErrAuthorityUnavailable
		}
		replica, leader = proof.Proof.ReplicaID, proof.FromNodeUID
	}
	if replica == 0 || leader == "" || r.metaReplica(meta.NodeUID(leader)) != replica {
		return serviceDataGrantResult{}, metaraft.ErrNotLeader
	}
	input = input.Clone()
	nonce := input.Nonce
	kind := raftplane.ServiceLifecycleOwnGrant
	if !write {
		kind = raftplane.ServiceLifecycleOwnGrantResult
		if _, err := rand.Read(nonce[:]); err != nil {
			return serviceDataGrantResult{}, err
		}
	}
	fingerprint, err := meta.AdminFingerprint(meta.Command{Kind: meta.CmdGrantServiceData, ClusterUID: r.options.ClusterUID, MetaGroupUID: r.options.MetaGroupUID, Admin: &admin, GrantServiceData: &input})
	if err != nil {
		return serviceDataGrantResult{}, err
	}
	request := raftplane.ServiceLifecycleRequest{Kind: kind, Admin: admin, Grant: &input, ExpectedFingerprint: fingerprint, Bootstrap: raftplane.BootstrapRequest{ClusterUID: string(r.options.ClusterUID), MetaGroupUID: string(r.options.MetaGroupUID), FromNodeUID: string(r.options.NodeUID), ToNodeUID: leader, ControllerReplicaID: replica, FromBootID: r.bootID, Nonce: nonce, MetaBootstrapDigest: r.options.metaBootstrapDigest()}}
	var response raftplane.ServiceLifecycleResponse
	if leader == string(r.options.NodeUID) {
		peer, ok := r.trustedPeer(leader)
		if !ok {
			return serviceDataGrantResult{}, auth.ErrAuthorityUnavailable
		}
		response, err = r.HandleServiceLifecycle(ctx, peer, request)
	} else {
		response, err = r.client.ServiceLifecycle(ctx, request)
	}
	if err != nil {
		if write && !errors.Is(err, raftplane.ErrOwnGrantNotAdmitted) {
			err = errors.Join(metaraft.ErrUnknown, err)
		}
		return serviceDataGrantResult{}, err
	}
	if err := request.ValidateResponse(response); err != nil {
		if write {
			err = errors.Join(metaraft.ErrUnknown, err)
		}
		return serviceDataGrantResult{}, err
	}
	result := serviceDataGrantResult{Found: response.ActionProof.Value.Found, ReadIndex: response.ActionProof.ReadIndex}
	if !result.Found {
		return result, nil
	}
	result.Result = response.ActionProof.Value.Action.FirstResult
	if result.Result.Code == meta.CodeApplied {
		audit := response.GrantProof.Value.Audit
		grant, err := meta.ServiceDataGrantFromRequest(audit.Context, *audit.GrantRequest, audit.Position)
		if err != nil {
			return serviceDataGrantResult{}, err
		}
		result.Grant = &grant
	}
	return result, nil
}

// commitOwnServiceDataGrant位于已验证TLS与线性目录之后；历史确认不创建新授权。
func (r *Runtime) commitOwnServiceDataGrant(ctx context.Context, request raftplane.ServiceLifecycleRequest, directory metastore.ReadValue, index int) error {
	input := request.Grant
	if input == nil {
		return errors.Join(raftplane.ErrOwnGrantNotAdmitted, auth.ErrPermissionDenied)
	}
	command := meta.Command{Kind: meta.CmdGrantServiceData, ClusterUID: r.options.ClusterUID, MetaGroupUID: r.options.MetaGroupUID, Admin: &request.Admin, GrantServiceData: input}
	if index < 0 || index >= len(directory.Nodes) || index >= len(directory.NodeAttributes) || directory.Nodes[index].State != meta.NodeActive || directory.NodeAttributes[index].Attributes.Roles&meta.NodeRoleData == 0 {
		return errors.Join(raftplane.ErrOwnGrantNotAdmitted, auth.ErrAuthorityUnavailable)
	}
	proposal, err := r.ProposeMeta(ctx, command)
	if err != nil {
		// ProposeMeta 在返回 Proposal 前可明确拒绝。接纳后丢失结果只会返回 UNKNOWN。
		if !errors.Is(err, metaraft.ErrUnknown) && (errors.Is(err, metaraft.ErrNotAdmitted) || errors.Is(err, metaraft.ErrNotLeader) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)) {
			return errors.Join(raftplane.ErrOwnGrantNotAdmitted, err)
		}
		return err
	}
	select {
	case outcome, ok := <-proposal.Done:
		if !ok {
			return metaraft.ErrUnknown
		}
		return outcome.Err
	case <-ctx.Done():
		return errors.Join(metaraft.ErrUnknown, ctx.Err())
	}
}
