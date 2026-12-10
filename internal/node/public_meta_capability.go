package node

import (
	"context"
	"errors"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/meta"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// publicGetMetaFormatSupport 在探测前授权，并在释放结果前于 Gate 锁内重验授权和 Runtime 生命周期。
func (r *Runtime) publicGetMetaFormatSupport(ctx context.Context, session auth.Session, request *apiv1.GetMetaFormatSupportRequest) (*apiv1.GetMetaFormatSupportResponse, error) {
	if ctx == nil || request == nil {
		return nil, adminInvalidRequest()
	}
	if request.GetClusterUid() != string(r.options.ClusterUID) {
		return nil, status.Error(codes.InvalidArgument, "invalid cluster")
	}
	done, opCtx, err := r.beginExternalOperation(ctx)
	if err != nil {
		return nil, publicOwnerStatus(err)
	}
	defer done()
	gate := r.authGate.Load()
	if gate == nil {
		return nil, auth.ErrAuthorityUnavailable
	}
	access := auth.ResourceRequest{Cluster: true, Scope: auth.ScopeCluster, Permission: auth.Permission(meta.PermissionClusterInspect)}
	if err := gate.Release(session, access, func() error { return opCtx.Err() }); err != nil {
		return nil, publicOwnerStatus(err)
	}
	response, err := r.observeMetaFormatSupport(opCtx)
	if err != nil {
		return nil, publicMetaCapabilityStatus(err)
	}
	if err := gate.Release(session, access, func() error {
		if err := opCtx.Err(); err != nil {
			return err
		}
		return r.externalReady()
	}); err != nil {
		return nil, publicOwnerStatus(err)
	}
	return response, nil
}

func publicMetaCapabilityStatus(err error) error {
	if errors.Is(err, errMetaCapabilityUnavailable) {
		return status.Error(codes.Unavailable, "service unavailable")
	}
	return publicOwnerStatus(err)
}
