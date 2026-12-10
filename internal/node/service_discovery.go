package node

import (
	"context"
	"errors"

	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metaraft"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/raftplane"
)

// readServiceManagementDiscovery仅映射固定公开发现，不为数据节点制造本机Meta或一般查询入口。
func (r *Runtime) readServiceManagementDiscovery(ctx context.Context, session auth.Session, query metastore.Query) (metaraft.ReadProof, error) {
	if r.managementAuthority == nil || query.ManagementClaim != (meta.ServiceClaim{}) || query.Authority != nil {
		return metaraft.ReadProof{}, auth.ErrPermissionDenied
	}
	if err := query.Validate(); err != nil {
		return metaraft.ReadProof{}, err
	}
	request := query.Clone()
	switch query.Kind {
	case metastore.QueryClusterNodes:
		request.Kind = metastore.QueryServiceDirectory
	case metastore.QueryQueueTopology:
		request.Kind = metastore.QueryServiceQueueTopology
	case metastore.QueryQueueName:
		request.Kind = metastore.QueryServiceQueueName
	default:
		return metaraft.ReadProof{}, auth.ErrPermissionDenied
	}
	claim, err := r.managementAuthority.ExecutionClaim(session)
	if err != nil {
		return metaraft.ReadProof{}, err
	}
	request.ManagementClaim = claim
	if query.Kind == metastore.QueryClusterNodes {
		if err := r.managementAuthority.Admit(session, auth.Admission{Scope: auth.ScopeCluster, Permission: auth.Permission(meta.PermissionClusterInspect)}, func() error { return ctx.Err() }); err != nil {
			return metaraft.ReadProof{}, err
		}
	}
	nonce := randomNonce()
	response, err := r.dataSession(ctx, raftplane.ControlRequest{Kind: raftplane.ControlServiceDiscovery, Nonce: nonce, Query: &request})
	if err != nil {
		return metaraft.ReadProof{}, err
	}
	if response.Proof == nil {
		return metaraft.ReadProof{}, auth.ErrAuthorityUnavailable
	}
	proof, err := validateReadProof(*response.Proof, nonce, r.options.MetaIdentity(), request)
	if err != nil {
		return metaraft.ReadProof{}, err
	}
	if !proof.Value.Found {
		return metaraft.ReadProof{}, auth.ErrAuthorityUnavailable
	}
	admission := auth.Admission{Scope: auth.ScopeCluster, Permission: auth.Permission(meta.PermissionClusterInspect)}
	var uid queue.QueueUID
	if query.Kind == metastore.QueryQueueName {
		uid = proof.Value.QueueUID
	}
	if query.Kind == metastore.QueryQueueTopology {
		if proof.Value.Topology == nil || proof.Value.Topology.Definition.UID != query.QueueUID {
			return metaraft.ReadProof{}, auth.ErrAuthorityUnavailable
		}
		uid = query.QueueUID
	}
	if query.Kind != metastore.QueryClusterNodes {
		if uid == "" {
			return metaraft.ReadProof{}, auth.ErrAuthorityUnavailable
		}
		release, err := r.reserveAuthorityResource(uid)
		if err != nil {
			return metaraft.ReadProof{}, err
		}
		accepted := false
		defer func() { release(accepted) }()
		if err := r.refreshAuthorityWithSlot(ctx); err != nil {
			return metaraft.ReadProof{}, err
		}
		admission = auth.Admission{Scope: auth.ScopeMeta, QueueUID: uid, Permission: auth.Permission(meta.PermissionQueueInspect)}
		if err := r.managementAuthority.Admit(session, admission, func() error {
			if err := ctx.Err(); err != nil {
				return err
			}
			if r.closing.Load() || r.externalSealed.Load() {
				return ErrExternalSealed
			}
			accepted = true
			return nil
		}); err != nil {
			return metaraft.ReadProof{}, err
		}
	} else if err := r.managementAuthority.Admit(session, admission, func() error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if r.closing.Load() || r.externalSealed.Load() {
			return ErrExternalSealed
		}
		return nil
	}); err != nil {
		return metaraft.ReadProof{}, err
	}
	if proof.ManagementClaim != claim {
		return metaraft.ReadProof{}, errors.New("管理发现来源被替换")
	}
	return sanitizeAuthorizedMetaReadProof(proof), nil
}
