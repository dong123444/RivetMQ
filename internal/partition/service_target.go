package partition

import (
	"context"

	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/queue"
)

// UpdateDataTarget只供受信节点协调器使用；业务载荷不能调用或更新此绑定。
// metaReadIndex属于Meta域，仅用于拒绝旧投影，不与Data日志索引比较。
func (r *Runner) UpdateDataTarget(ctx context.Context, target queue.ServiceTarget, metaReadIndex uint64) error {
	if r == nil || target.Validate() != nil || metaReadIndex == 0 {
		return ErrNotAdmitted
	}
	_, err := r.call(ownerRequest{kind: requestDataTargetUpdate, ctx: ctx, dataTarget: target, metaReadIndex: metaReadIndex})
	return err
}

func (r *Runner) updateDataTarget(request ownerRequest) error {
	next := request.dataTarget
	current := r.dataTarget
	if r.options.AuthGate == nil || current.Validate() != nil || next.Validate() != nil || next.ClusterUID != r.identity.Scope.ClusterUID || next.QueueUID != r.identity.Scope.QueueUID || next.PartitionUID != r.identity.Scope.PartitionUID || next.OwnerGroupUID != r.identity.Scope.OwnerGroupUID || next.MetaGroupUID != current.MetaGroupUID || next.LifecycleEpoch < current.LifecycleEpoch || next.PlacementEpoch < current.PlacementEpoch || request.metaReadIndex == 0 || request.metaReadIndex < r.dataTargetMetaReadIndex || request.metaReadIndex == r.dataTargetMetaReadIndex && next != current {
		return auth.ErrAuthorityUnavailable
	}
	return r.runtime.run(request.epoch, func() error {
		if err := request.ctx.Err(); err != nil {
			return err
		}
		if next != current {
			r.dataTarget = next
			// 正在原生IO中的旧观察保留真实join，但不得在变化后释放敏感结果。
			r.advanceServiceReadFenceVersion()
		}
		r.dataTargetMetaReadIndex = request.metaReadIndex
		return nil
	})
}
