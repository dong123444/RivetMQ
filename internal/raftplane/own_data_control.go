package raftplane

import (
	"errors"

	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/queue"
)

func validateOwnDataControlContext(q metastore.Query, v metastore.ReadValue) error {
	control, context := q.OwnDataControl, v.OwnDataControl
	if control == nil || context == nil || v.Topology == nil || q.Authority == nil {
		return errors.New("目标控制缺少固定上下文")
	}
	digest, err := metastore.OwnDataControlDigest(q.Authority.Claim, *control)
	if err != nil || digest != context.RequestDigest || context.CoordinatorNode.Validate() != nil || context.CoordinatorNode.State != meta.NodeActive || context.CoordinatorNode.UID != control.Coordinator.Instance.NodeUID {
		return errors.New("目标控制上下文摘要或协调者绑定不符")
	}
	t := v.Topology
	for _, part := range t.Partitions {
		if part.UID != control.PartitionUID {
			continue
		}
		var replica uint64
		for _, p := range part.Replicas {
			if p.NodeUID == q.Authority.Claim.Instance.NodeUID {
				replica = p.ReplicaID
			}
		}
		if replica == 0 {
			return errors.New("目标分区不是本机placement")
		}
		if c := control.Retirement; c != nil {
			placement, err := meta.ServiceTargetPlacementDigest(part)
			if err != nil || part.State != meta.PartitionActive || t.Definition.Mode == queue.ModeCreating || t.Definition.Mode == queue.ModeDeleted || t.Definition.LifecycleEpoch != c.Target.LifecycleEpoch || part.OwnerGroupUID != c.Target.OwnerGroupUID || part.PlacementEpoch != c.Target.PlacementEpoch || placement != c.Target.PlacementDigest || replica != c.ReplicaID {
				return errors.New("退休目标的正式配置不符")
			}
		} else if control.Target == nil {
			if t.Definition.Mode != queue.ModeCreating || t.Creation == nil || t.Creation.AttemptID != control.AttemptID || part.State != meta.PartitionCreating {
				return errors.New("目标创建attempt已变化")
			}
		} else {
			c := control.Target
			placement, err := meta.ServiceTargetPlacementDigest(part)
			if err != nil || part.State != meta.PartitionActive || t.Definition.Mode == queue.ModeCreating || t.Definition.Mode == queue.ModeDeleted || t.Definition.LifecycleEpoch != c.Target.LifecycleEpoch || part.OwnerGroupUID != c.Target.OwnerGroupUID || part.PlacementEpoch != c.Target.PlacementEpoch || placement != c.Target.PlacementDigest || replica != c.OwnerReplicaID {
				return errors.New("目标控制当前配置不符")
			}
		}
		return nil
	}
	return errors.New("目标控制缺少请求分区")
}
