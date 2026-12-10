package node

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"

	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/dataquery"
	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/partition"
	"github.com/dong123444/RivetMQ/internal/queue"
)

var errNodeDataReadCapacity = errors.New("Data查询容量已满")

const (
	maxNodeDataReads      = uint64(64)
	maxNodeDataReadBytes  = uint64(64 << 20)
	maxNodeDataReadResult = uint64(1 << 20)
)

// ReadDataAuthorized 将有类型查询绑定到实际受管owner，并在owner返回后释放节点预算。
func (r *Runtime) ReadDataAuthorized(ctx context.Context, session auth.Session, scope logcodec.Scope, q dataquery.Query) (partition.DataReadProof, error) {
	if q.Kind == dataquery.KindDeliveryStatus {
		return partition.DataReadProof{}, auth.ErrPermissionDenied
	}
	if err := q.Validate(); err != nil {
		return partition.DataReadProof{}, err
	}
	if err := validateNodeReadScope(scope, q.EntryID); err != nil {
		return partition.DataReadProof{}, err
	}
	return r.readDataAuthorized(ctx, session, scope, q)
}

func (r *Runtime) readDataAuthorized(ctx context.Context, session auth.Session, scope logcodec.Scope, q dataquery.Query) (partition.DataReadProof, error) {
	done, opCtx, err := r.beginDataOperation(ctx)
	if err != nil {
		return partition.DataReadProof{}, err
	}
	defer done()
	release, err := r.reserveDataRead()
	if err != nil {
		return partition.DataReadProof{}, err
	}
	defer release()

	group, err := r.dataGroup(scope)
	if err != nil {
		return partition.DataReadProof{}, err
	}
	if err = r.ensureDataGroupAuthority(opCtx, group); err != nil {
		return partition.DataReadProof{}, err
	}
	proof, err := group.runner.ReadDataAuthorized(opCtx, session, q.Clone())
	if err != nil {
		return partition.DataReadProof{}, err
	}
	proof.Value = proof.Value.Clone()
	if proof.Scope != scope || proof.Consistency != q.Consistency {
		return partition.DataReadProof{}, auth.ErrAuthorityUnavailable
	}
	return proof, nil
}

func (r *Runtime) reserveDataRead() (func(), error) {
	if r == nil || r.dataReadSlots == nil {
		return nil, errNodeDataReadCapacity
	}
	select {
	case r.dataReadSlots <- struct{}{}:
	default:
		return nil, errNodeDataReadCapacity
	}
	if !reserveAtomicBudget(&r.dataReadBytes, maxNodeDataReadBytes, maxNodeDataReadResult) {
		<-r.dataReadSlots
		return nil, errNodeDataReadCapacity
	}
	var once sync.Once
	return func() {
		once.Do(func() {
			r.dataReadBytes.Add(^uint64(maxNodeDataReadResult - 1))
			<-r.dataReadSlots
		})
	}, nil
}

func reserveAtomicBudget(current *atomic.Uint64, maximum, amount uint64) bool {
	for {
		used := current.Load()
		if amount > maximum || used > maximum-amount {
			return false
		}
		if current.CompareAndSwap(used, used+amount) {
			return true
		}
	}
}

func validateNodeReadScope(scope logcodec.Scope, id queue.EntryID) error {
	if scope.ClusterUID == "" || scope.QueueUID == "" || scope.PartitionUID == "" || scope.OwnerGroupUID == "" {
		return auth.ErrPermissionDenied
	}
	if id.PartitionUID != "" && id.PartitionUID != scope.PartitionUID {
		return auth.ErrPermissionDenied
	}
	return nil
}
