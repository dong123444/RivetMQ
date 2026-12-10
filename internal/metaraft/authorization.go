package metaraft

import (
	"context"
	"crypto/rand"
	"errors"

	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metalog"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/queue"
)

// ProposeAuthorized 将 opaque session 与 Meta 命令一并送入真实 owner。
func (r *Runner) ProposeAuthorized(ctx context.Context, session auth.Session, command meta.Command) (Proposal, error) {
	if r == nil || r.options.ManagementAuthority == nil || ctx == nil || ctx.Err() != nil {
		return Proposal{}, ErrNotAdmitted
	}
	if command.ClusterUID != r.identity.ClusterUID || command.MetaGroupUID != r.identity.MetaGroupUID {
		return Proposal{}, auth.ErrPermissionDenied
	}
	if command.ExecutionOrigin != nil {
		return Proposal{}, auth.ErrPermissionDenied
	}
	// 目录启用仍仅走固定内部能力协商；公开登记使用独立membership接纳。
	if command.Kind == meta.CmdEnableControlCatalog {
		return Proposal{}, auth.ErrPermissionDenied
	}
	if command.Kind == meta.CmdUpdateQueuePolicy {
		if command.UpdateQueuePolicy == nil {
			return Proposal{}, auth.ErrPermissionDenied
		}
		command.Kind = meta.CmdUpdateQueuePolicyRollout
		command.UpdateQueuePolicyRollout = &meta.UpdateQueuePolicyRolloutInput{QueueUID: command.UpdateQueuePolicy.QueueUID, ExpectedRevision: command.UpdateQueuePolicy.ExpectedRevision, Policy: command.UpdateQueuePolicy.Policy}
		command.UpdateQueuePolicy = nil
	}
	admission, ok := metaCommandAdmission(command)
	if !ok {
		return Proposal{}, auth.ErrPermissionDenied
	}
	if command.Admin != nil {
		admin := *command.Admin
		admin.Principal = session.Principal()
		command.Admin = &admin
	}
	if !boundedFrameCommand(command, metalog.MaxPayloadBytes) {
		return Proposal{}, errors.New("MetaRaft命令帧超过 8 MiB 上限")
	}
	if err := command.Validate(); err != nil {
		return Proposal{}, err
	}
	gate := &acceptanceGate{}
	reply := make(chan proposeReply, 1)
	if err := r.enqueue(proposeCommand{ctx: ctx, cmd: command.Clone(), gate: gate, reply: reply, security: true, session: session, admission: admission}); err != nil {
		return Proposal{}, errors.Join(ErrNotAdmitted, err)
	}
	select {
	case value := <-reply:
		return value.proposal, value.err
	case <-ctx.Done():
		gate.mu.Lock()
		if gate.state == 0 {
			gate.state = 2
		}
		accepted := gate.state == 1
		gate.mu.Unlock()
		if accepted {
			return Proposal{}, errUnknown
		}
		return Proposal{}, errors.Join(ErrNotAdmitted, ctx.Err())
	case <-r.ownerDone:
		return Proposal{}, errClosed
	}
}

func metaCommandAdmission(command meta.Command) (auth.Admission, bool) {
	switch command.Kind {
	case meta.CmdEnrollDataNode:
		if command.EnrollDataNode == nil {
			return auth.Admission{}, false
		}
		return auth.Admission{Scope: auth.ScopeCluster, Permission: auth.Permission(meta.PermissionClusterMembership)}, true
	case meta.CmdCreateQueue:
		if command.CreateQueue == nil {
			return auth.Admission{}, false
		}
		return auth.Admission{Scope: auth.ScopeCluster, Permission: auth.Permission(meta.PermissionClusterConfigure)}, true
	case meta.CmdUpdateQueuePolicy:
		if command.UpdateQueuePolicy == nil {
			return auth.Admission{}, false
		}
		return auth.Admission{Scope: auth.ScopeMeta, QueueUID: command.UpdateQueuePolicy.QueueUID, Permission: auth.Permission(meta.PermissionQueueConfigure)}, true
	case meta.CmdUpdateQueuePolicyRollout:
		if command.UpdateQueuePolicyRollout == nil {
			return auth.Admission{}, false
		}
		return auth.Admission{Scope: auth.ScopeMeta, QueueUID: command.UpdateQueuePolicyRollout.QueueUID, Permission: auth.Permission(meta.PermissionQueueConfigure)}, true
	case meta.CmdBeginReplicaReplacement:
		if command.BeginReplicaReplacement == nil {
			return auth.Admission{}, false
		}
		return auth.Admission{Scope: auth.ScopeCluster, Permission: auth.Permission(meta.PermissionClusterMembership)}, true
	case meta.CmdCreateCredential, meta.CmdRevokeCredential, meta.CmdReplaceCredentialRoles, meta.CmdUpsertRole:
		return auth.Admission{Scope: auth.ScopeCluster, Permission: auth.Permission(meta.PermissionCredentialManage)}, true
	default:
		return auth.Admission{}, false
	}
}

func sameMetaAdmission(a, b auth.Admission) bool {
	return a.Scope == b.Scope && a.QueueUID == b.QueueUID && a.Permission == b.Permission && len(a.Permissions) == 0 && len(b.Permissions) == 0
}

// ReadMetaAuthorized 在线性读取后复检权限，失败时清空读取结果。
func (r *Runner) ReadMetaAuthorized(ctx context.Context, session auth.Session, query metastore.Query) (ReadProof, error) {
	return r.ReadMetaAuthorizedWithReader(ctx, session, query, func(readCtx context.Context, request ReadRequest) (ReadProof, error) {
		return r.ReadLinearizable(readCtx, request)
	})
}

// ReadMetaAuthorizedWithReader 在线性读取后复检权限。reader 是受信任的内部读取器：本方法校验 ReadProof 的请求身份、集群身份和索引边界，但 Value 与 Query 的语义对应由 reader 保证。
func (r *Runner) ReadMetaAuthorizedWithReader(ctx context.Context, session auth.Session, query metastore.Query, reader func(context.Context, ReadRequest) (ReadProof, error)) (ReadProof, error) {
	if r == nil || r.options.ManagementAuthority == nil {
		return ReadProof{}, ErrNotAdmitted
	}
	if ctx == nil || reader == nil {
		return ReadProof{}, ErrNotAdmitted
	}
	if query.ManagementClaim != (meta.ServiceClaim{}) {
		return ReadProof{}, ErrNotAdmitted
	}
	query = query.Clone()
	if err := query.Validate(); err != nil {
		return ReadProof{}, err
	}
	if query.Kind == metastore.QueryAuthSnapshot || query.Kind == metastore.QueryPendingEnforcements || query.Kind == metastore.QueryPendingPolicyRollouts || query.Kind == metastore.QueryControlCatalog {
		return ReadProof{}, auth.ErrPermissionDenied
	}
	if err := r.options.ManagementAuthority.CheckSession(session); err != nil {
		return ReadProof{}, err
	}
	if isReplicaReplacementQuery(query.Kind) {
		admission := auth.Admission{Scope: auth.ScopeCluster, Permission: auth.Permission(meta.PermissionClusterInspect)}
		if err := r.options.ManagementAuthority.Admit(session, admission, func() error {
			if err := contextError(ctx); err != nil {
				return err
			}
			if r.closingRequested() || r.guardFault.Load() != nil || !r.Status().Enabled {
				return ErrNotAdmitted
			}
			return nil
		}); err != nil {
			return ReadProof{}, err
		}
	}
	claim, err := r.options.ManagementAuthority.ExecutionClaim(session)
	if err != nil {
		return ReadProof{}, err
	}
	read := func(readQuery metastore.Query) (ReadProof, error) {
		readQuery.ManagementClaim = claim
		readQuery = readQuery.Clone()
		var request ReadRequest
		request.Query = readQuery
		if _, err := rand.Read(request.RequestID[:]); err != nil {
			return ReadProof{}, err
		}
		proof, err := reader(ctx, request)
		if errors.Is(err, metastore.ErrManagementReadStale) {
			return ReadProof{}, auth.ErrAuthorityUnavailable
		}
		if err != nil {
			return ReadProof{}, err
		}
		if !validAuthorizedReadProof(proof, request, r.identity) {
			return ReadProof{}, ErrNotAdmitted
		}
		return proof, nil
	}
	proof, err := read(query)
	if err != nil {
		return ReadProof{}, err
	}
	authorizationQuery, authorizationValue := query, proof.Value
	if query.Kind == metastore.QueryAction && proof.Value.Found && proof.Value.Action != nil && proof.Value.Action.FirstResult.AuditSequence != 0 {
		auditProof, readErr := read(metastore.Query{Kind: metastore.QueryAudit, AuditSequence: proof.Value.Action.FirstResult.AuditSequence})
		if readErr != nil {
			return ReadProof{}, readErr
		}
		authorizationQuery, authorizationValue = metastore.Query{Kind: metastore.QueryAudit, AuditSequence: proof.Value.Action.FirstResult.AuditSequence}, auditProof.Value
	}
	request, err := metaReadRequest(authorizationQuery, authorizationValue)
	if err != nil {
		return ReadProof{}, err
	}
	released := sanitizeAuthorizedReadValue(proof.Value.Clone())
	var published metastore.ReadValue
	err = r.options.ManagementAuthority.Admit(session, request, func() error {
		if err := contextError(ctx); err != nil {
			return err
		}
		if r.closingRequested() || r.guardFault.Load() != nil || !r.Status().Enabled {
			return ErrNotAdmitted
		}
		published = released
		return nil
	})
	if err != nil {
		return ReadProof{}, err
	}
	proof.Value = published
	return proof, nil
}

func isReplicaReplacementQuery(kind metastore.QueryKind) bool {
	switch kind {
	case metastore.QueryReplicaReplacement, metastore.QueryActiveReplicaReplacement, metastore.QueryPendingReplicaReplacements, metastore.QueryOperation:
		return true
	default:
		return false
	}
}

func validAuthorizedReadProof(proof ReadProof, request ReadRequest, identity metastore.Identity) bool {
	return proof.ManagementClaim == request.Query.ManagementClaim && proof.RequestID == request.RequestID && proof.ClusterUID == identity.ClusterUID && proof.MetaGroupUID == identity.MetaGroupUID &&
		proof.ReplicaID != 0 && proof.RunID != ([16]byte{}) && proof.ReadIndex != 0 && proof.ObservedTerm != 0 &&
		proof.CommitIndex >= proof.ReadIndex && proof.AppliedIndex >= proof.ReadIndex && proof.AppliedIndex <= proof.CommitIndex
}

func sanitizeAuthorizedReadValue(value metastore.ReadValue) metastore.ReadValue {
	if value.Credential != nil {
		value.Credential.SecretHash = [32]byte{}
	}
	if value.Audit != nil {
		if value.Audit.BeforeCredential != nil {
			value.Audit.BeforeCredential.SecretHash = [32]byte{}
		}
		if value.Audit.AfterCredential != nil {
			value.Audit.AfterCredential.SecretHash = [32]byte{}
		}
	}
	value.AuthSnapshot = nil
	value.PendingEnforcements = nil
	value.PendingPolicyRollouts = nil
	return value
}

func metaReadRequest(query metastore.Query, value metastore.ReadValue) (auth.Admission, error) {
	cluster := func(permission meta.Permission) auth.Admission {
		return auth.Admission{Scope: auth.ScopeCluster, Permission: auth.Permission(permission)}
	}
	queueRequest := func(uid queue.QueueUID, permission meta.Permission) (auth.Admission, error) {
		if uid == "" {
			return auth.Admission{}, auth.ErrAuthorityUnavailable
		}
		return auth.Admission{Scope: auth.ScopeMeta, QueueUID: uid, Permission: auth.Permission(permission)}, nil
	}
	switch query.Kind {
	case metastore.QueryMeta, metastore.QueryNode, metastore.QueryClusterNodes, metastore.QueryNodeAssignments,
		metastore.QueryReplicaReplacement, metastore.QueryActiveReplicaReplacement, metastore.QueryPendingReplicaReplacements,
		metastore.QueryOperation:
		return cluster(meta.PermissionClusterInspect), nil
	case metastore.QueryQueue:
		uid := query.QueueUID
		if value.Found && value.Queue != nil {
			uid = value.Queue.UID
		}
		return queueRequest(uid, meta.PermissionQueueInspect)
	case metastore.QueryQueueName:
		if !value.Found || value.QueueUID == "" {
			return auth.Admission{}, auth.ErrAuthorityUnavailable
		}
		return queueRequest(value.QueueUID, meta.PermissionQueueInspect)
	case metastore.QueryPartition:
		if !value.Found || value.Partition == nil {
			return auth.Admission{}, auth.ErrAuthorityUnavailable
		}
		return queueRequest(value.Partition.QueueUID, meta.PermissionQueueInspect)
	case metastore.QueryQueueTopology:
		if !value.Found || value.Topology == nil {
			return auth.Admission{}, auth.ErrAuthorityUnavailable
		}
		return queueRequest(value.Topology.Definition.UID, meta.PermissionQueueInspect)
	case metastore.QueryAction:
		if !value.Found || value.Action == nil {
			return cluster(meta.PermissionAuditRead), nil
		}
		if value.Action.FirstResult.QueueUID == "" {
			return cluster(meta.PermissionAuditRead), nil
		}
		return queueRequest(value.Action.FirstResult.QueueUID, meta.PermissionAuditRead)
	case metastore.QueryAudit:
		if !value.Found || value.Audit == nil {
			return cluster(meta.PermissionAuditRead), nil
		}
		if err := value.Audit.Validate(); err != nil {
			return auth.Admission{}, auth.ErrAuthorityUnavailable
		}
		uid := value.Audit.Result.QueueUID
		for _, queue := range []*meta.QueueDefinition{value.Audit.BeforeQueue, value.Audit.AfterQueue} {
			if queue == nil {
				continue
			}
			if uid != "" && uid != queue.UID {
				return auth.Admission{}, auth.ErrAuthorityUnavailable
			}
			uid = queue.UID
		}
		if uid == "" {
			return cluster(meta.PermissionAuditRead), nil
		}
		return queueRequest(uid, meta.PermissionAuditRead)
	case metastore.QueryCredential, metastore.QueryRole, metastore.QueryService, metastore.QueryEnforcement, metastore.QueryPendingEnforcements:
		return cluster(meta.PermissionCredentialManage), nil
	case metastore.QueryPolicyRollout, metastore.QueryPendingPolicyRollouts:
		if value.PolicyRolloutPage != nil {
			return queueRequest(value.PolicyRolloutPage.QueueUID, meta.PermissionQueueInspect)
		}
		if value.PolicyRollout != nil {
			return queueRequest(value.PolicyRollout.QueueUID, meta.PermissionQueueInspect)
		}
		if len(value.PendingPolicyRollouts) == 0 {
			return auth.Admission{}, auth.ErrAuthorityUnavailable
		}
		// 批量结果需由调用方逐对象授权，当前 API 不返回部分可见集合。
		return auth.Admission{}, auth.ErrPermissionDenied
	default:
		return auth.Admission{}, auth.ErrPermissionDenied
	}
}
