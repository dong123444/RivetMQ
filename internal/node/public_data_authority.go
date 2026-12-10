package node

import (
	"context"
	"reflect"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"github.com/dong123444/RivetMQ/internal/apicontract"
	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/dataquery"
	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/partition"
	"github.com/dong123444/RivetMQ/internal/queue"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (r *Runtime) dataTargetServing(part meta.PartitionDefinition, lifecycle uint64) bool {
	if r.externalReadyForUse(meta.AuthorityData) != nil {
		return false
	}
	digest, err := meta.ServiceTargetPlacementDigest(part)
	if err != nil {
		return false
	}
	return r.dataGate.Load().DataTargetReady(queue.ServiceTarget{ClusterUID: string(r.options.ClusterUID), MetaGroupUID: string(r.options.MetaGroupUID), QueueUID: part.QueueUID, PartitionUID: part.UID, OwnerGroupUID: part.OwnerGroupUID, LifecycleEpoch: lifecycle, PlacementEpoch: part.PlacementEpoch, PlacementDigest: digest})
}

// resolvePublicDataQueryTarget先用DATA证明检查具体读取权限，再查固定队列拓扑。
// 读取的是内部路由事实，不借管理Gate向调用者释放元数据。
func (r *Runtime) resolvePublicDataQueryTarget(ctx context.Context, session auth.Session, wire *apiv1.QueueTarget, permission auth.Permission) (apicontract.Target, meta.PartitionDefinition, error) {
	target, err := apicontract.NormalizeQueueTarget(wire)
	if err != nil {
		return apicontract.Target{}, meta.PartitionDefinition{}, contractStatus(err)
	}
	if target.ClusterUID != r.options.ClusterUID {
		return apicontract.Target{}, meta.PartitionDefinition{}, status.Error(codes.InvalidArgument, "invalid target")
	}
	owner, lifecycle, err := r.authorizePublicDataTarget(ctx, session, target, "", permission)
	if err != nil {
		return apicontract.Target{}, meta.PartitionDefinition{}, publicOwnerStatus(err)
	}
	proof, err := r.readMetaWithID(ctx, metastore.Query{Kind: metastore.QueryQueueTopology, QueueUID: target.QueueUID}, randomNonce())
	if err != nil {
		return apicontract.Target{}, meta.PartitionDefinition{}, publicOwnerStatus(err)
	}
	topology := proof.Value.Topology
	if !proof.Value.Found || topology == nil || topology.Definition.UID != target.QueueUID || topology.Definition.LifecycleEpoch != lifecycle {
		return apicontract.Target{}, meta.PartitionDefinition{}, status.Error(codes.Unavailable, "target unavailable")
	}
	part := findPartition(topology.Partitions, target.PartitionUID)
	if part == nil || part.OwnerGroupUID != owner || part.PlacementEpoch != target.PlacementEpoch || part.QueueUID != target.QueueUID {
		return apicontract.Target{}, meta.PartitionDefinition{}, status.Error(codes.InvalidArgument, "invalid target")
	}
	return target, part.Clone(), nil
}

// readManagementPartitionSummary只允许固定计数，不接收任意Data query，且最终释放重验管理权限。
func (r *Runtime) readManagementPartitionSummary(ctx context.Context, session auth.Session, scope logcodec.Scope, consistency dataquery.Consistency) (partition.DataReadProof, error) {
	done, opCtx, err := r.beginExternalOperation(ctx)
	if err != nil {
		return partition.DataReadProof{}, err
	}
	defer done()
	group, err := r.externalGroup(scope)
	if err != nil {
		return partition.DataReadProof{}, err
	}
	gate := r.authGate.Load()
	access := auth.ResourceRequest{Scope: auth.ScopeMeta, QueueUIDs: []queue.QueueUID{scope.QueueUID}, Permission: auth.Permission(meta.PermissionQueueInspect)}
	if err := gate.Release(session, access, func() error { return opCtx.Err() }); err != nil {
		return partition.DataReadProof{}, err
	}
	r.resourceMu.Lock()
	projection, found := r.authorityProjection[scope.QueueUID]
	r.resourceMu.Unlock()
	if !found || !projection.found || projection.tombstone || projection.lifecycleEpoch == 0 || projection.bindings[scope.PartitionUID] != scope.OwnerGroupUID {
		return partition.DataReadProof{}, auth.ErrAuthorityUnavailable
	}
	release, err := r.reserveDataRead()
	if err != nil {
		return partition.DataReadProof{}, err
	}
	defer release()
	proof, err := group.runner.ReadPartitionSummary(opCtx, consistency, projection.lifecycleEpoch)
	if err != nil {
		return partition.DataReadProof{}, err
	}
	if proof.Scope != scope || proof.Consistency != consistency || !reflect.DeepEqual(proof.Value, dataquery.Value{Outcome: proof.Value.Outcome, PartitionCounts: proof.Value.PartitionCounts}) {
		return partition.DataReadProof{}, auth.ErrAuthorityUnavailable
	}
	err = gate.Release(session, access, func() error {
		if err := opCtx.Err(); err != nil {
			return err
		}
		if !r.isGroupOpen(group) {
			return auth.ErrAuthorityUnavailable
		}
		return r.externalReady()
	})
	if err != nil {
		return partition.DataReadProof{}, err
	}
	return proof, nil
}
