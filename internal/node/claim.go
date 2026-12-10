package node

import (
	"context"

	"github.com/dong123444/RivetMQ/internal/apicontract"
	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/logcodec"
)

// ClaimAuthorized 将已认证领取请求绑定到真实 managed group，并等待 owner 的实际结果。
func (r *Runtime) ClaimAuthorized(ctx context.Context, session auth.Session, scope logcodec.Scope, request apicontract.ClaimRequest) (apicontract.ClaimOutcome, error) {
	done, opCtx, err := r.beginDataOperation(ctx)
	if err != nil {
		return apicontract.ClaimOutcome{}, err
	}
	defer done()

	group, err := r.dataGroup(scope)
	if err != nil {
		return apicontract.ClaimOutcome{}, err
	}
	target := request.Target()
	if string(target.ClusterUID) != scope.ClusterUID || target.QueueUID != scope.QueueUID || target.PartitionUID != scope.PartitionUID || group.queueUID != scope.QueueUID {
		return apicontract.ClaimOutcome{}, auth.ErrPermissionDenied
	}
	if err := r.ensureDataGroupAuthority(opCtx, group); err != nil {
		return apicontract.ClaimOutcome{}, err
	}
	gate := r.dataGate.Load()
	if gate == nil {
		return apicontract.ClaimOutcome{}, auth.ErrAuthorityUnavailable
	}
	if err := gate.CheckSession(session); err != nil {
		return apicontract.ClaimOutcome{}, err
	}
	outcome, err := group.runner.ClaimAuthorized(opCtx, session, request)
	if err != nil {
		return apicontract.ClaimOutcome{}, err
	}
	return outcome, nil
}
