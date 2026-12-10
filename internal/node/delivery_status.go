package node

import (
	"context"
	"errors"
	"sync/atomic"

	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/dataquery"
	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/partition"
)

type deliveryReadErrorObserver struct {
	observe func(error)
}

var deliveryReadObserver atomic.Pointer[deliveryReadErrorObserver]

func setDeliveryReadErrorObserver(observer func(error)) {
	if observer == nil {
		deliveryReadObserver.Store(nil)
		return
	}
	deliveryReadObserver.Store(&deliveryReadErrorObserver{observe: observer})
}

func observeDeliveryReadError(err error) {
	if err == nil {
		return
	}
	if observer := deliveryReadObserver.Load(); observer != nil && observer.observe != nil {
		observer.observe(err)
	}
}

// GetDeliveryStatusAuthorized 是唯一接收raw-token能力证明的节点入口。
func (r *Runtime) GetDeliveryStatusAuthorized(ctx context.Context, session auth.Session, scope logcodec.Scope, request dataquery.DeliveryRequest) (partition.DataReadProof, error) {
	if err := request.Validate(); err != nil {
		return partition.DataReadProof{}, err
	}
	q := request.Query()
	if err := q.Validate(); err != nil {
		return partition.DataReadProof{}, err
	}
	if err := validateNodeReadScope(scope, q.EntryID); err != nil {
		return partition.DataReadProof{}, err
	}
	proof, err := r.readDataAuthorized(ctx, session, scope, q)
	if err != nil {
		observeDeliveryReadError(err)
		if isNodeReadAuthorizationError(err) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return partition.DataReadProof{}, err
		}
		return partition.DataReadProof{}, dataquery.ErrQueryUnavailable
	}
	proof.Value = proof.Value.Clone()
	return proof, nil
}

func isNodeReadAuthorizationError(err error) bool {
	return errors.Is(err, auth.ErrUnauthenticated) || errors.Is(err, auth.ErrPermissionDenied) ||
		errors.Is(err, auth.ErrAuthorityUnavailable) || errors.Is(err, auth.ErrServiceSealed) || errors.Is(err, ErrExternalSealed)
}
