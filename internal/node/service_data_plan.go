package node

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"

	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metaraft"
	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/raftplane"
)

type pendingOwnDataGrant struct {
	Admin meta.AdminContext
	Input meta.GrantServiceDataInput
	Error error
}

// reconcileOwnDataGrant只为本进程完整claim协调当前完整目标集。
// 原申请结果未知时先只读确认；查无时保留原签名和动作标识补发。
func (r *Runtime) reconcileOwnDataGrant(ctx context.Context, queues []queue.QueueUID) (*meta.ServiceDataGrant, error) {
	if r == nil || ctx == nil || !r.registered.Load() || r.externalSealed.Load() || r.closing.Load() || r.ownDataGrantSlot == nil {
		return nil, auth.ErrAuthorityUnavailable
	}
	done, err := r.beginOperation(ctx)
	if err != nil {
		return nil, err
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
	select {
	case r.ownDataGrantSlot <- struct{}{}:
		defer func() { <-r.ownDataGrantSlot }()
	default:
		return nil, auth.ErrResourceLimit
	}
	if pending := r.pendingOwnDataGrant; pending != nil {
		result, err := r.readServiceDataGrantResult(ctx, pending.Admin, pending.Input)
		if err != nil {
			return nil, err
		}
		if !result.Found {
			// Meta 按原动作及请求指纹去重。补发失败时保留首次未决动作。
			result, err = r.requestServiceDataGrant(ctx, pending.Admin, pending.Input)
			if err != nil {
				return nil, err
			}
		}
		return r.completeOwnDataGrant(result)
	}
	claim := r.serviceClaim.Load()
	if claim == nil || claim.Instance.BootID != r.bootID || r.sessionSigner == nil || claim.PublicKey != r.sessionSigner.PublicKey() {
		return nil, auth.ErrAuthorityUnavailable
	}
	var nonce [16]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return nil, err
	}
	planCtx, stop := context.WithTimeout(ctx, budget)
	proof, err := r.readAuthority(planCtx, nonce, raftplane.AuthorityRequest{Claim: *claim, Use: meta.AuthorityManagement, Instance: claim.Instance, PublicKey: claim.PublicKey, QueueUIDs: slices.Clone(queues)})
	stop()
	if err != nil {
		return nil, err
	}
	snapshot := proof.Value.AuthSnapshot
	if !proof.Value.Found || snapshot == nil || snapshot.Validate() != nil || !snapshot.Security.Initialized || snapshot.DataPlan == nil || snapshot.DataPlan.Validate(*claim) != nil || snapshot.DataPlan.Ledger.Latest.Position.Index > proof.ReadIndex {
		return nil, auth.ErrAuthorityUnavailable
	}
	var targets []queue.ServiceTarget
	for _, resource := range snapshot.Resources {
		if !resource.Found || resource.Mode == queue.ModeCreating || resource.Mode == queue.ModeDeleted || resource.Tombstone {
			continue
		}
		if len(resource.Targets) == 0 || len(resource.Targets) != len(resource.Bindings) {
			return nil, auth.ErrAuthorityUnavailable
		}
		if len(targets)+len(resource.Targets) > 1024 {
			return nil, auth.ErrResourceLimit
		}
		targets = append(targets, resource.Targets...)
	}
	if len(targets) == 0 {
		return nil, auth.ErrAuthorityUnavailable
	}
	if grant := snapshot.DataPlan.Grant; grant != nil && grant.SecurityEpoch == snapshot.Security.Epoch && grant.SecurityDigest == snapshot.Security.Digest && slices.Equal(grant.Targets, targets) {
		copy := grant.Clone()
		return &copy, nil
	}
	if _, err := rand.Read(nonce[:]); err != nil {
		return nil, err
	}
	admin := meta.AdminContext{ActionID: securityAction("service-data-grant", claim.Instance, hex.EncodeToString(nonce[:])), Principal: "system:node/" + string(r.options.NodeUID), Reason: "协调当前完整DATA目标授权"}
	input, err := r.sessionSigner.SignServiceDataGrant(admin, meta.GrantServiceDataInput{Claim: *claim, SecurityEpoch: snapshot.Security.Epoch, SecurityDigest: snapshot.Security.Digest, Targets: targets, Nonce: nonce})
	if err != nil {
		return nil, err
	}
	r.pendingOwnDataGrant = &pendingOwnDataGrant{Admin: admin, Input: input.Clone()}
	result, err := r.requestServiceDataGrant(ctx, admin, input)
	if err != nil {
		// 该入口只在真正派发后把错误标为UNKNOWN；本机槽位等发送前拒绝没有原动作可查。
		// 已派发的未知请求继续保留，不能由下一轮新动作绕过。
		if !errors.Is(err, metaraft.ErrUnknown) {
			r.pendingOwnDataGrant = nil
		} else {
			r.pendingOwnDataGrant.Error = err
		}
		return nil, err
	}
	if !result.Found {
		return nil, metaraft.ErrUnknown
	}
	return r.completeOwnDataGrant(result)
}

func (r *Runtime) completeOwnDataGrant(result serviceDataGrantResult) (*meta.ServiceDataGrant, error) {
	if !result.Found {
		return nil, metaraft.ErrUnknown
	}
	r.pendingOwnDataGrant = nil
	if result.Result.Code != meta.CodeApplied || result.Grant == nil {
		return nil, fmt.Errorf("当前DATA目标授权被Meta拒绝: %s", result.Result.Code)
	}
	grant := result.Grant.Clone()
	return &grant, nil
}
