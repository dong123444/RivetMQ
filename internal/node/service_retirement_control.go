package node

import (
	"context"
	"errors"
	"reflect"

	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/partition"
	"github.com/dong123444/RivetMQ/internal/raftplane"
	"github.com/dong123444/RivetMQ/internal/storage"
)

func (r *Runtime) handleServiceRetirementTarget(ctx context.Context, peer raftplane.Peer, request raftplane.ServiceLifecycleRequest) (raftplane.ServiceLifecycleResponse, error) {
	control := request.Retirement
	if control == nil || control.Verify() != nil || control.Owner != r.options.NodeUID || peer.NodeUID != string(control.Coordinator.Instance.NodeUID) {
		return raftplane.ServiceLifecycleResponse{}, auth.ErrPermissionDenied
	}
	reporter := r.serviceClaim.Load()
	if reporter == nil || reporter.Instance.BootID != r.bootID || r.sessionSigner == nil || reporter.PublicKey != r.sessionSigner.PublicKey() {
		return raftplane.ServiceLifecycleResponse{}, auth.ErrAuthorityUnavailable
	}
	group, peers, err := r.resolveServiceRetirementOwner(ctx, peer, *control)
	if err != nil {
		return raftplane.ServiceLifecycleResponse{}, err
	}
	if group == nil || group.plan.identity.ReplicaID != control.ReplicaID || !groupConfigurationServes(group.runner.Status(), control.Target, peers, control.ReplicaID) {
		return raftplane.ServiceLifecycleResponse{}, auth.ErrAuthorityUnavailable
	}
	input := control.FenceInput()
	observed, err := group.runner.ObserveServiceRetirementFence(ctx, control.Target, string(control.Marker.Instance.NodeUID), control.Marker.Instance.ServiceEpoch, control.Nonce)
	if errors.Is(err, partition.ErrServiceRetirementFenceMissing) || errors.Is(err, partition.ErrServiceRetirementFenceBelowMinimum) {
		if _, installErr := group.runner.InstallServiceRetirementFence(ctx, control.Target, input); installErr != nil {
			return raftplane.ServiceLifecycleResponse{}, installErr
		}
		// 安装回执自身不构成证据；下一轮协调必须重新发起新的quorum观察。
		return raftplane.ServiceLifecycleResponse{}, auth.ErrAuthorityUnavailable
	}
	if err != nil {
		return raftplane.ServiceLifecycleResponse{}, err
	}
	if observed.Target != control.Target || observed.Nonce != control.Nonce || observed.Fence == nil || observed.Fence.Token != input.Token || observed.Fence.ClaimActionID != input.ClaimActionID || observed.Fence.ClaimPosition != input.ClaimPosition || observed.Fence.Token.Epoch <= control.Subject.Instance.ServiceEpoch || observed.Fence.InstalledPosition.Index > observed.Proof.ReadIndex {
		return raftplane.ServiceLifecycleResponse{}, auth.ErrAuthorityUnavailable
	}
	conf := observed.State.Meta.ConfState
	if storage.ValidateRaftConfState(conf) != nil || !groupConfigurationServes(group.runner.Status(), control.Target, peers, control.ReplicaID) || !r.isGroupOpen(group) {
		return raftplane.ServiceLifecycleResponse{}, auth.ErrAuthorityUnavailable
	}
	configuration, err := meta.ServiceTargetConfigurationDigest(peers)
	if err != nil {
		return raftplane.ServiceLifecycleResponse{}, err
	}
	if !reflect.DeepEqual(conf.Voters, peers) || conf.AutoLeave || len(conf.VotersOutgoing)+len(conf.Learners)+len(conf.LearnersNext) != 0 {
		return raftplane.ServiceLifecycleResponse{}, auth.ErrAuthorityUnavailable
	}
	membership := observed.State.Meta.Membership.LastPosition()
	if membership.Index > observed.Proof.ReadIndex || control.Target != control.OriginalTarget && membership.Index == 0 {
		return raftplane.ServiceLifecycleResponse{}, auth.ErrAuthorityUnavailable
	}
	// 再读一次权威placement，避免目标或配置在最终签名前已变化。
	currentGroup, currentPeers, err := r.resolveServiceRetirementOwner(ctx, peer, *control)
	if err != nil || currentGroup != group || !reflect.DeepEqual(currentPeers, peers) || !r.isGroupOpen(group) {
		if err != nil {
			return raftplane.ServiceLifecycleResponse{}, err
		}
		return raftplane.ServiceLifecycleResponse{}, auth.ErrAuthorityUnavailable
	}
	status := group.runner.Status()
	if !status.Leader || !status.Ready || status.Term != observed.Proof.ObservedTerm || status.LeaderSession != observed.Proof.LeaderSession || status.RunID != observed.Proof.RunID || status.Epoch != observed.Proof.RuntimeEpoch || !reflect.DeepEqual(status.ConfState.Voters, peers) {
		return raftplane.ServiceLifecycleResponse{}, auth.ErrAuthorityUnavailable
	}
	reporter = r.serviceClaim.Load()
	if reporter == nil || reporter.Instance.BootID != r.bootID || r.sessionSigner == nil || reporter.PublicKey != r.sessionSigner.PublicKey() {
		return raftplane.ServiceLifecycleResponse{}, auth.ErrAuthorityUnavailable
	}
	evidence := meta.ServiceRetirementEvidence{Control: control.Clone(), Reporter: *reporter, RunID: observed.Proof.RunID, RequestID: observed.Proof.RequestID, Term: observed.Proof.ObservedTerm, LeaderSession: observed.Proof.LeaderSession, RuntimeEpoch: observed.Proof.RuntimeEpoch, ReadIndex: observed.Proof.ReadIndex, AppliedIndex: observed.Proof.AppliedIndex, CommitIndex: observed.Proof.CommitIndex, ConfigurationDigest: configuration, FencePosition: observed.Fence.InstalledPosition, MembershipPosition: membership}
	evidence, err = r.sessionSigner.SignServiceRetirementEvidence(evidence)
	if err != nil {
		return raftplane.ServiceLifecycleResponse{}, err
	}
	response := raftplane.ServiceLifecycleResponse{Bootstrap: request.Bootstrap, Kind: request.Kind, RetirementEvidence: &evidence}
	if err := request.ValidateResponse(response); err != nil {
		return raftplane.ServiceLifecycleResponse{}, err
	}
	return response, nil
}

// callServiceRetirementTarget仅向已由真实topology固定的owner发送签名退休控制。
func (r *Runtime) callServiceRetirementTarget(ctx context.Context, owner raftplane.Peer, control meta.ServiceRetirementControl) (meta.ServiceRetirementEvidence, error) {
	if ctx == nil || owner.NodeUID != string(control.Owner) || control.Verify() != nil || r.sessionSigner == nil {
		return meta.ServiceRetirementEvidence{}, auth.ErrPermissionDenied
	}
	request := raftplane.ServiceLifecycleRequest{Kind: raftplane.ServiceLifecycleRetireTarget, Retirement: ptrServiceRetirementControl(control.Clone()), Bootstrap: raftplane.BootstrapRequest{ClusterUID: string(r.options.ClusterUID), MetaGroupUID: string(r.options.MetaGroupUID), FromNodeUID: string(r.options.NodeUID), ToNodeUID: string(control.Owner), ControllerReplicaID: control.ReplicaID, FromBootID: r.bootID, Nonce: control.Nonce, MetaBootstrapDigest: r.options.metaBootstrapDigest()}}
	var response raftplane.ServiceLifecycleResponse
	var err error
	if owner.NodeUID == string(r.options.NodeUID) {
		response, err = r.HandleServiceLifecycle(ctx, owner, request)
	} else {
		response, err = r.client.ServiceLifecycleTarget(ctx, owner, request)
	}
	if err != nil {
		return meta.ServiceRetirementEvidence{}, err
	}
	if err := request.ValidateResponse(response); err != nil {
		return meta.ServiceRetirementEvidence{}, err
	}
	return response.RetirementEvidence.Clone(), nil
}

func ptrServiceRetirementControl(c meta.ServiceRetirementControl) *meta.ServiceRetirementControl {
	return &c
}
