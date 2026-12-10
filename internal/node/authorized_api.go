package node

import (
	"context"

	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metaraft"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/partition"
	"github.com/dong123444/RivetMQ/internal/queue"
)

// AuthenticateAPIKey 返回当前boot门禁签发的opaque session。
func (r *Runtime) AuthenticateAPIKey(raw string) (auth.Session, error) {
	return r.AuthenticateAPIKeyForUse(raw, meta.AuthorityManagement)
}

// AuthenticateAPIKeyForUse只使用服务端选定用途的证明；Session本身不授予另一用途权限。
func (r *Runtime) AuthenticateAPIKeyForUse(raw string, use meta.AuthorityUse) (auth.Session, error) {
	done, _, err := r.beginExternalOperationForUse(context.Background(), use)
	if err != nil {
		return auth.Session{}, err
	}
	defer done()
	gate := r.authGate.Load()
	if use == meta.AuthorityData {
		gate = r.dataGate.Load()
	}
	if gate == nil {
		return auth.Session{}, auth.ErrAuthorityUnavailable
	}
	return gate.Authenticate(raw)
}

// ProposeAuthorized 将真实作用域内的命令交给分区owner同步裁权并追加。
func (r *Runtime) ProposeAuthorized(ctx context.Context, session auth.Session, scope logcodec.Scope, command queue.Command) (partition.Proposal, error) {
	if err := r.externalReadyForUse(meta.AuthorityData); err != nil {
		return partition.Proposal{}, err
	}
	done, opCtx, err := r.beginDataOperation(ctx)
	if err != nil {
		return partition.Proposal{}, err
	}
	group, err := r.dataGroup(scope)
	if err != nil {
		done()
		return partition.Proposal{}, err
	}
	// 仅当最近完整proof缺少该ACTIVE分区投影时同步补齐；普通热请求继续使用
	// Gate现有的5秒本地proof和独立续期worker，最终Admit始终由真实owner执行。
	if err = r.ensureDataGroupAuthority(opCtx, group); err != nil {
		done()
		return partition.Proposal{}, err
	}
	proposal, err := group.runner.ProposeAuthorized(opCtx, session, command)
	if err != nil {
		done()
		return partition.Proposal{}, err
	}
	result := make(chan partition.Outcome, 1)
	go func() {
		defer done()
		outcome, ok := <-proposal.Done
		if ok {
			result <- outcome
		}
		close(result)
	}()
	return partition.Proposal{Origin: proposal.Origin, Done: result}, nil
}

// ReadBodyAuthorized 完成真实owner读取后，门禁会在释放敏感数据前再次检查权限。
func (r *Runtime) ReadBodyAuthorized(ctx context.Context, session auth.Session, scope logcodec.Scope, id queue.EntryID) ([]byte, error) {
	done, opCtx, err := r.beginDataOperation(ctx)
	if err != nil {
		return nil, err
	}
	defer done()
	group, err := r.dataGroup(scope)
	if err != nil {
		return nil, err
	}
	if id.PartitionUID != scope.PartitionUID {
		return nil, auth.ErrPermissionDenied
	}
	if err = r.ensureDataGroupAuthority(opCtx, group); err != nil {
		return nil, err
	}
	return group.runner.ReadBodyAuthorized(opCtx, session, id)
}

// ProposeMetaAuthorized 使用Meta owner内的typed authority检查管理命令。
func (r *Runtime) ProposeMetaAuthorized(ctx context.Context, session auth.Session, command meta.Command) (metaraft.Proposal, error) {
	done, opCtx, err := r.beginExternalOperation(ctx)
	if err != nil {
		return metaraft.Proposal{}, err
	}
	runner := r.meta.Load()
	if runner == nil {
		done()
		return metaraft.Proposal{}, metaraft.ErrClosed
	}
	var resource queue.QueueUID
	if command.UpdateQueuePolicy != nil {
		resource = command.UpdateQueuePolicy.QueueUID
	}
	if command.UpdateQueuePolicyRollout != nil {
		resource = command.UpdateQueuePolicyRollout.QueueUID
	}
	var releaseResource func(bool)
	if resource != "" {
		releaseResource, err = r.reserveAuthorityResource(resource)
		if err != nil {
			done()
			return metaraft.Proposal{}, err
		}
		if err = r.refreshAuthorityWithSlot(opCtx); err != nil {
			releaseResource(false)
			done()
			return metaraft.Proposal{}, err
		}
		if !r.hasAuthorityResource(resource) {
			releaseResource(false)
			done()
			return metaraft.Proposal{}, auth.ErrResourceLimit
		}
	}
	proposal, err := runner.ProposeAuthorized(opCtx, session, command)
	if err != nil {
		if releaseResource != nil {
			releaseResource(false)
		}
		done()
		return metaraft.Proposal{}, err
	}
	result := make(chan metaraft.Outcome, 1)
	go func() {
		defer done()
		outcome, ok := <-proposal.Done
		if ok {
			if releaseResource != nil {
				releaseResource(outcome.Err == nil && (outcome.Result.Code == meta.CodeApplied || outcome.Result.Code == meta.CodeAlreadyApplied))
			}
			result <- outcome
		} else if releaseResource != nil {
			releaseResource(false)
		}
		close(result)
	}()
	return metaraft.Proposal{Origin: proposal.Origin, Done: result}, nil
}

// ReadMetaAuthorized 仅公开Meta runner的固定typed query和脱敏结果。
func (r *Runtime) ReadMetaAuthorized(ctx context.Context, session auth.Session, query metastore.Query) (metaraft.ReadProof, error) {
	done, opCtx, err := r.beginExternalOperation(ctx)
	if err != nil {
		return metaraft.ReadProof{}, err
	}
	defer done()
	runner := r.meta.Load()
	if runner == nil {
		return r.readServiceManagementDiscovery(opCtx, session, query)
	}
	query = query.Clone()
	if err := query.Validate(); err != nil {
		return metaraft.ReadProof{}, err
	}
	gate := r.authGate.Load()
	if gate == nil {
		return metaraft.ReadProof{}, auth.ErrAuthorityUnavailable
	}
	if err := gate.CheckSession(session); err != nil {
		return metaraft.ReadProof{}, err
	}
	if query.Kind == metastore.QueryAuthSnapshot || query.Kind == metastore.QueryPendingEnforcements || query.Kind == metastore.QueryPendingPolicyRollouts {
		return metaraft.ReadProof{}, auth.ErrPermissionDenied
	}
	var uid queue.QueueUID
	var needsResource bool
	uid, needsResource, err = discoverMetaQueryResource(opCtx, runner, query)
	if err != nil {
		return metaraft.ReadProof{}, err
	}
	if queryNeedsDiscoveredResource(query.Kind) {
		if !needsResource || uid == "" {
			discovery, readErr := r.readMetaWithID(opCtx, query, randomNonce())
			if readErr != nil {
				return metaraft.ReadProof{}, readErr
			}
			uid, needsResource = metaReadResourceUID(query, discovery.Value)
		}
	}
	var releaseResource func(bool)
	if needsResource {
		releaseResource, err = r.reserveAuthorityResource(uid)
		if err != nil {
			return metaraft.ReadProof{}, err
		}
		if err = r.refreshAuthorityWithSlot(opCtx); err != nil {
			releaseResource(false)
			return metaraft.ReadProof{}, err
		}
		if !r.hasAuthorityResource(uid) {
			releaseResource(false)
			return metaraft.ReadProof{}, auth.ErrResourceLimit
		}
	}
	proof, err := runner.ReadMetaAuthorizedWithReader(opCtx, session, query, func(readCtx context.Context, request metaraft.ReadRequest) (metaraft.ReadProof, error) {
		return r.readMetaWithID(readCtx, request.Query, request.RequestID)
	})
	if err != nil {
		if releaseResource != nil {
			releaseResource(false)
		}
		return metaraft.ReadProof{}, err
	}
	actualUID, found := metaReadResourceUID(query, proof.Value)
	if uid != "" && actualUID != "" && actualUID != uid {
		if releaseResource != nil {
			releaseResource(false)
		}
		return metaraft.ReadProof{}, auth.ErrAuthorityUnavailable
	}
	if releaseResource != nil {
		releaseResource(found && actualUID != "")
	}
	return sanitizeAuthorizedMetaReadProof(proof), nil
}

func queryNeedsDiscoveredResource(kind metastore.QueryKind) bool {
	switch kind {
	case metastore.QueryPartition, metastore.QueryQueueName, metastore.QueryAction, metastore.QueryAudit, metastore.QueryPolicyRollout:
		return true
	default:
		return false
	}
}

// discoverMetaQueryResource 只在本地状态机中发现实际作用域，不向调用方发布预读结果。
func discoverMetaQueryResource(ctx context.Context, runner *metaraft.Runner, query metastore.Query) (queue.QueueUID, bool, error) {
	switch query.Kind {
	case metastore.QueryQueue, metastore.QueryQueueTopology:
		return query.QueueUID, true, nil
	case metastore.QueryPartition, metastore.QueryQueueName, metastore.QueryAction, metastore.QueryAudit, metastore.QueryPolicyRollout:
		local, err := runner.ReadLocal(ctx, query)
		if err != nil {
			return "", false, err
		}
		uid, found := metaReadResourceUID(query, local.Value)
		return uid, uid != "" && found, nil
	default:
		return "", false, nil
	}
}

func metaReadResourceUID(query metastore.Query, value metastore.ReadValue) (queue.QueueUID, bool) {
	if !value.Found {
		return "", false
	}
	switch query.Kind {
	case metastore.QueryQueue:
		if value.Queue != nil {
			return value.Queue.UID, true
		}
	case metastore.QueryQueueTopology:
		if value.Topology != nil {
			return value.Topology.Definition.UID, true
		}
	case metastore.QueryQueueName:
		return value.QueueUID, value.QueueUID != ""
	case metastore.QueryPartition:
		if value.Partition != nil {
			return value.Partition.QueueUID, true
		}
	case metastore.QueryAction:
		if value.Action != nil {
			return value.Action.FirstResult.QueueUID, value.Action.FirstResult.QueueUID != ""
		}
	case metastore.QueryAudit:
		if value.Audit != nil {
			uid := value.Audit.Result.QueueUID
			for _, q := range []*meta.QueueDefinition{value.Audit.BeforeQueue, value.Audit.AfterQueue} {
				if q != nil {
					if uid != "" && uid != q.UID {
						return "", false
					}
					uid = q.UID
				}
			}
			return uid, uid != ""
		}
	case metastore.QueryPolicyRollout:
		if value.PolicyRolloutPage != nil {
			return value.PolicyRolloutPage.QueueUID, true
		}
		if value.PolicyRollout != nil {
			return value.PolicyRollout.QueueUID, true
		}
	}
	return "", false
}

// ReadEnforcementStatusAuthorized按 Meta 单事务生成的完整 target 裁决分页读取服务覆盖状态。
func (r *Runtime) ReadEnforcementStatusAuthorized(ctx context.Context, session auth.Session, actionID meta.ActionID, limit uint32, cursor *metastore.WorkflowCursor) (metaraft.ReadProof, error) {
	query := metastore.Query{Kind: metastore.QueryEnforcement, ActionID: actionID, Limit: limit, WorkflowCursor: cursor}
	proof, err := r.ReadMetaAuthorized(ctx, session, query)
	if err != nil {
		return metaraft.ReadProof{}, err
	}
	if limit != 0 && (proof.Value.EnforcementPage == nil || proof.Value.EnforcementPage.ActionID != actionID) {
		return metaraft.ReadProof{}, auth.ErrAuthorityUnavailable
	}
	if limit == 0 && (proof.Value.Enforcement == nil || proof.Value.Enforcement.ActionID != actionID) {
		return metaraft.ReadProof{}, auth.ErrAuthorityUnavailable
	}
	return proof, nil
}

// ReadPolicyRolloutStatusAuthorized按 Meta 实际 rollout queue 授权并分页读取完整覆盖状态。
func (r *Runtime) ReadPolicyRolloutStatusAuthorized(ctx context.Context, session auth.Session, queueUID queue.QueueUID, actionID meta.ActionID, limit uint32, cursor *metastore.WorkflowCursor) (metaraft.ReadProof, error) {
	query := metastore.Query{Kind: metastore.QueryPolicyRollout, ActionID: actionID, Limit: limit, WorkflowCursor: cursor}
	proof, err := r.ReadMetaAuthorized(ctx, session, query)
	if err != nil {
		return metaraft.ReadProof{}, err
	}
	if limit != 0 {
		if proof.Value.PolicyRolloutPage == nil || proof.Value.PolicyRolloutPage.ActionID != actionID || proof.Value.PolicyRolloutPage.QueueUID != queueUID {
			return metaraft.ReadProof{}, auth.ErrAuthorityUnavailable
		}
	} else if proof.Value.PolicyRollout == nil || proof.Value.PolicyRollout.ActionID != actionID || proof.Value.PolicyRollout.QueueUID != queueUID {
		return metaraft.ReadProof{}, auth.ErrAuthorityUnavailable
	}
	return proof, nil
}

// sanitizeAuthorizedMetaReadProof保留授权管理查询的字段，但绝不返回密钥摘要或整包快照。
func sanitizeAuthorizedMetaReadProof(proof metaraft.ReadProof) metaraft.ReadProof {
	proof.Value = proof.Value.Clone()
	if proof.Value.Credential != nil {
		proof.Value.Credential.SecretHash = [32]byte{}
	}
	if proof.Value.Audit != nil {
		audit := proof.Value.Audit.Clone()
		if audit.BeforeCredential != nil {
			audit.BeforeCredential.SecretHash = [32]byte{}
		}
		if audit.AfterCredential != nil {
			audit.AfterCredential.SecretHash = [32]byte{}
		}
		proof.Value.Audit = &audit
	}
	proof.Value.AuthSnapshot = nil
	proof.Value.PendingEnforcements = nil
	proof.Value.PendingPolicyRollouts = nil
	return proof
}

// sanitizeLegacyMetaQueryProof只向旧allowlist移除Audit中的新凭据材料。
func sanitizeLegacyMetaQueryProof(proof metaraft.ReadProof) metaraft.ReadProof {
	proof.Value = proof.Value.Clone()
	if proof.Value.Audit != nil {
		audit := proof.Value.Audit.Clone()
		audit.BeforeCredential = nil
		audit.AfterCredential = nil
		proof.Value.Audit = &audit
	}
	proof.Value.AuthSnapshot = nil
	proof.Value.Credential = nil
	proof.Value.Role = nil
	proof.Value.Service = nil
	proof.Value.Enforcement = nil
	proof.Value.PolicyRollout = nil
	proof.Value.PendingEnforcements = nil
	proof.Value.PendingPolicyRollouts = nil
	return proof
}

// BootstrapSecurity 是仅供可信本地初始化路径使用的一次性启动命令。
func (r *Runtime) BootstrapSecurity(ctx context.Context, input meta.BootstrapSecurityInput) (metaraft.Proposal, error) {
	if r == nil || r.meta.Load() == nil || ctx == nil {
		return metaraft.Proposal{}, auth.ErrAuthorityUnavailable
	}
	command := meta.Command{Kind: meta.CmdBootstrapSecurity, ClusterUID: r.options.ClusterUID, MetaGroupUID: r.options.MetaGroupUID,
		Admin: &meta.AdminContext{ActionID: "bootstrap-security-local", Principal: "system:bootstrap", Reason: "首次本地安全初始化", Source: "trusted-local"}, BootstrapSecurity: &input}
	return r.ProposeMeta(ctx, command)
}
