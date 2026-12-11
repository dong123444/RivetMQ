package node

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"

	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metaraft"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/raftplane"
)

// refreshDataAuthority只安装当前完整DATA投影；MANAGEMENT Gate及其续期事实保持独立。
// 有未确认安装时仅查询原Action，不重发原写入，也不因结果确认延长原proof的TTL。
func (r *Runtime) refreshDataAuthority(ctx context.Context, queues []queue.QueueUID) error {
	if r == nil || ctx == nil || !r.registered.Load() || r.externalSealed.Load() || r.closing.Load() || r.dataGate.Load() == nil || r.dataAuthoritySlot == nil {
		return auth.ErrAuthorityUnavailable
	}
	done, err := r.beginOperation(ctx)
	if err != nil {
		return err
	}
	defer done()
	ctx, cancel := r.runtimeContext(ctx)
	defer cancel()
	stopExternal := context.AfterFunc(r.externalCtx, cancel)
	defer stopExternal()
	budget := r.options.Limits.RequestTimeout
	if budget == 0 {
		budget = raftplane.DefaultLimits().RequestTimeout
	}
	ctx, stop := context.WithTimeout(ctx, budget)
	defer stop()
	select {
	case r.dataAuthoritySlot <- struct{}{}:
		defer func() { <-r.dataAuthoritySlot }()
	default:
		return auth.ErrResourceLimit
	}
	if pending := r.pendingDataAuthorityInstall; pending != nil {
		result, found, err := r.readOwnDataInstallResult(ctx, *pending)
		if err != nil {
			return err
		}
		if !found {
			return metaraft.ErrUnknown
		}
		return r.completeDataAuthorityInstall(*pending, result, nil)
	}
	claim := r.serviceClaim.Load()
	gate := r.dataGate.Load()
	if claim == nil || claim.Instance.BootID != r.bootID || claim.PublicKey != r.sessionSigner.PublicKey() {
		return auth.ErrAuthorityUnavailable
	}
	request, err := gate.BeginProof(queues)
	if err != nil {
		return err
	}
	defer gate.CancelProof(request)
	proof, err := r.readAuthority(ctx, request.ID(), raftplane.AuthorityRequest{Claim: *claim, Use: meta.AuthorityData, Instance: claim.Instance, PublicKey: claim.PublicKey, QueueUIDs: request.QueueUIDs()})
	if err != nil {
		return err
	}
	if !proof.Value.Found || proof.Value.AuthSnapshot == nil {
		return auth.ErrAuthorityUnavailable
	}
	snapshot, err := convertAuthSnapshot(proof.Value.AuthSnapshot)
	if err != nil {
		return err
	}
	if snapshot.DataGrant == nil || snapshot.Use != meta.AuthorityData {
		return auth.ErrAuthorityUnavailable
	}
	covered := r.dataInstallCoversAuthority(snapshot, proof.ReadIndex)
	if !covered {
		r.dataAuthorityInstalled.Store(false)
	}
	receipt, err := gate.Install(request, auth.AuthorityProof{Claim: *claim, Use: meta.AuthorityData, RequestID: request.ID(), ClusterUID: proof.ClusterUID, MetaGroupUID: proof.MetaGroupUID, ReplicaID: proof.ReplicaID, RunID: proof.RunID, ReadIndex: proof.ReadIndex, ObservedTerm: proof.ObservedTerm, CommitIndex: proof.CommitIndex, AppliedIndex: proof.AppliedIndex, Snapshot: snapshot})
	if err != nil {
		return err
	}
	r.rememberDataAuthorityProjection(snapshot, proof.ReadIndex)
	if covered {
		r.dataAuthorityInstalled.Store(true)
		return nil
	}
	receipt, err = r.sessionSigner.SignInstall(receipt)
	if err != nil {
		return err
	}
	control := raftplane.ControlRequest{Kind: raftplane.ControlRecordServiceInstall, Nonce: receipt.Nonce, Install: &meta.RecordServiceInstallInput{Receipt: receipt}}
	command, err := r.securityControlCommand(control)
	if err != nil {
		return err
	}
	if err := validateCachedSecurityCommand(command); err != nil {
		return err
	}
	original := command.Clone()
	r.pendingDataAuthorityInstall = &original
	result, err := r.proposeTypedControl(ctx, control.Kind, control)
	return r.completeDataAuthorityInstall(command, result, err)
}

func (r *Runtime) completeDataAuthorityInstall(command meta.Command, result meta.Result, submissionErr error) error {
	if submissionErr != nil {
		if !errors.Is(submissionErr, metaraft.ErrUnknown) && (errors.Is(submissionErr, metaraft.ErrNotAdmitted) ||
			errors.Is(submissionErr, metaraft.ErrNotLeader) || errors.Is(submissionErr, raftplane.ErrControlProposalNotAdmitted) ||
			errors.Is(submissionErr, raftplane.ErrHandlerCapacity)) {
			// 只有确认提议未被接纳，下一轮才可以取得新的安装证明。
			r.pendingDataAuthorityInstall = nil
			return submissionErr
		}
		return errors.Join(metaraft.ErrUnknown, submissionErr)
	}
	if err := validateDataServiceResult(command, result); err != nil {
		return err
	}
	if result.Code != meta.CodeApplied && result.Code != meta.CodeAlreadyApplied {
		r.pendingDataAuthorityInstall = nil
		r.dataAuthorityInstalled.Store(false)
		return fmt.Errorf("DATA安装确认被Meta拒绝: %s", result.Code)
	}
	if command.RecordServiceInstall == nil || command.RecordServiceInstall.Receipt.Use != meta.AuthorityData {
		return auth.ErrAuthorityUnavailable
	}
	r.rememberInstallReceipt(command.RecordServiceInstall.Receipt)
	r.pendingDataAuthorityInstall = nil
	r.dataAuthorityInstalled.Store(true)
	return nil
}

func (r *Runtime) readOwnDataInstallResult(ctx context.Context, command meta.Command) (meta.Result, bool, error) {
	var nonce [16]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return meta.Result{}, false, err
	}
	var proof metaraft.ReadProof
	if localMetaReplica(r.options) == 0 {
		response, err := r.dataSession(ctx, raftplane.ControlRequest{Kind: raftplane.ControlServiceAction, Nonce: nonce, ServiceAction: &command})
		if err != nil {
			return meta.Result{}, false, err
		}
		if response.Proof == nil {
			return meta.Result{}, false, auth.ErrAuthorityUnavailable
		}
		proof = *response.Proof
	} else {
		var err error
		proof, err = r.readMetaWithID(ctx, metastore.Query{Kind: metastore.QueryAction, ActionID: command.Admin.ActionID}, nonce)
		if err != nil {
			return meta.Result{}, false, err
		}
	}
	if !proof.Value.Found {
		return meta.Result{}, false, nil
	}
	receipt := proof.Value.Action
	fingerprint, err := meta.AdminFingerprint(command)
	if err != nil || receipt == nil || receipt.ActionID != command.Admin.ActionID || receipt.Fingerprint != fingerprint || validateDataServiceResult(command, receipt.FirstResult) != nil {
		return meta.Result{}, false, auth.ErrAuthorityUnavailable
	}
	if localMetaReplica(r.options) == 0 {
		if err := r.recordDataServiceResult(command, receipt.FirstResult); err != nil {
			return meta.Result{}, false, err
		}
	}
	return receipt.FirstResult, true, nil
}
