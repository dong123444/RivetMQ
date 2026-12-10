package node

import (
	"context"
	"encoding/hex"
	"reflect"
	"slices"

	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metaraft"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/queue"
)

// reconcileServiceDataTarget只协调已提交的当前grant；hint不参与DATA资格裁决。
// 内部capability安装只允许相同完整输入的幂等收敛，业务UNKNOWN不经过此路径。
func (r *Runtime) reconcileServiceDataTarget(ctx context.Context, grant meta.ServiceDataGrant, target queue.ServiceTarget) error {
	if r == nil || ctx == nil || r.closing.Load() || r.externalSealed.Load() || grant.Validate() != nil || !slices.Contains(grant.Targets, target) {
		return auth.ErrAuthorityUnavailable
	}
	done, err := r.beginOperation(ctx)
	if err != nil {
		return err
	}
	defer done()
	ctx, cancel := r.runtimeContext(ctx)
	defer cancel()
	runner := r.meta.Load()
	if runner == nil {
		return metaraft.ErrClosed
	}
	status := runner.Status()
	if !status.Ready || !status.Leader {
		return metaraft.ErrNotLeader
	}
	proof, err := runner.ReadLinearizable(ctx, metaraft.ReadRequest{RequestID: randomNonce(), Query: metastore.Query{Kind: metastore.QueryServiceDataPlan, Instance: grant.Claim.Instance}})
	if err != nil {
		return err
	}
	plan := proof.Value.ServiceDataPlan
	if !proof.Value.Found || plan == nil || plan.Grant == nil || !reflect.DeepEqual(*plan.Grant, grant) {
		return auth.ErrAuthorityUnavailable
	}
	for i, t := range plan.Ledger.Targets {
		if t == target && len(plan.Ledger.ObservedPositions) == len(plan.Ledger.Targets) && plan.Ledger.ObservedPositions[i] != (queue.Position{}) {
			return nil
		}
	}
	topology, err := r.readServiceCapabilityMeta(ctx, metastore.Query{Kind: metastore.QueryQueueTopology, QueueUID: target.QueueUID})
	if err != nil {
		return err
	}
	if !topology.Value.Found || topology.Value.Topology == nil {
		return auth.ErrAuthorityUnavailable
	}
	part := findPartition(topology.Value.Topology.Partitions, target.PartitionUID)
	if part == nil {
		return auth.ErrAuthorityUnavailable
	}
	var owner meta.NodeUID
	for _, replica := range part.Replicas {
		if err := ctx.Err(); err != nil {
			return err
		}
		response, err := r.callTargetCapabilityControl(ctx, replica.NodeUID, grant, target, meta.ServiceTargetProbeKind)
		if err == nil && response.TargetProbe != nil && response.TargetProbe.Leader {
			owner = replica.NodeUID
			break
		}
	}
	if owner == "" {
		return auth.ErrAuthorityUnavailable
	}
	observed, err := r.observeServiceTargetForMeta(ctx, owner, grant, target)
	if err != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
		// 输入完全来自同一个持久grant。状态机对相同capability返回原head，
		// 新claim或更高grant阻止旧输入回退，超时后本轮不再发送第二次安装。
		installed, err := r.installServiceCapabilityOn(ctx, owner, grant, target)
		if err != nil {
			return err
		}
		if installed.Code != queue.ServiceFenceApplied && installed.Code != queue.ServiceFenceAlreadyApplied {
			return auth.ErrAuthorityUnavailable
		}
		observed, err = r.observeServiceTargetForMeta(ctx, owner, grant, target)
		if err != nil {
			return err
		}
	}
	admin := meta.AdminContext{ActionID: internalActionID("record-service-target", string(grant.ActionID), hex.EncodeToString(observed.Observation.RequestDigest[:])), Principal: "system:node/" + string(r.options.NodeUID), Reason: "保存当前授权目标的真实fresh观察"}
	return r.proposeAndWait(ctx, meta.Command{Kind: meta.CmdRecordServiceTarget, ClusterUID: r.options.ClusterUID, MetaGroupUID: r.options.MetaGroupUID, Admin: &admin, RecordServiceTarget: &observed})
}
