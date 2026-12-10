package node

import (
	"context"
	"errors"
	"path/filepath"

	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metaraft"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/raftplane"
)

// readOwnDataProof仅返回当前进程自身布局，不提供一般Meta读取能力。
func (r *Runtime) readOwnDataProof(ctx context.Context, query metastore.Query, nonce [16]byte) (metaraft.ReadProof, error) {
	retirement := query.Kind == metastore.QueryOwnDataControl && query.OwnDataControl != nil && query.OwnDataControl.Retirement != nil
	if r == nil || nonce == ([16]byte{}) || query.ManagementClaim != (meta.ServiceClaim{}) || localMetaReplica(r.options) != 0 && query.Kind != metastore.QueryOwnReplicaReplacement && query.Kind != metastore.QueryOwnReplicaRetirement && !retirement {
		return metaraft.ReadProof{}, auth.ErrPermissionDenied
	}
	claim := r.serviceClaim.Load()
	if claim == nil || r.sessionSigner == nil || claim.Instance.BootID != r.bootID || claim.PublicKey != r.sessionSigner.PublicKey() {
		return metaraft.ReadProof{}, auth.ErrAuthorityUnavailable
	}
	if query.Kind != metastore.QueryOwnDataAssignments && query.Kind != metastore.QueryOwnDataTopology && query.Kind != metastore.QueryOwnDataControl && query.Kind != metastore.QueryOwnDataPolicy && query.Kind != metastore.QueryOwnReplicaReplacement && query.Kind != metastore.QueryOwnReplicaRetirement {
		return metaraft.ReadProof{}, auth.ErrPermissionDenied
	}
	query.Authority = &metastore.AuthorityQuery{Claim: *claim, Use: meta.AuthorityManagement, Instance: claim.Instance, PublicKey: claim.PublicKey}
	if err := query.Validate(); err != nil {
		return metaraft.ReadProof{}, err
	}
	if localMetaReplica(r.options) != 0 {
		// 固定Meta源使用真实Meta传输及同事务当前Claim核验，不调用纯DATA引导。
		return r.readMetaWithID(ctx, query, nonce)
	}
	response, err := r.dataSession(ctx, raftplane.ControlRequest{Kind: raftplane.ControlOwnDataLayout, Nonce: nonce, Query: &query})
	if err != nil {
		return metaraft.ReadProof{}, err
	}
	if response.Proof == nil || !response.Proof.Value.Found {
		return metaraft.ReadProof{}, auth.ErrAuthorityUnavailable
	}
	return validateReadProof(*response.Proof, nonce, r.options.MetaIdentity(), query)
}

// reconcileDataAssignments先完成布局及库存核验，再打开任何本机分区；没有删除或重置路径。
// 单协调器串行拥有本过程，网络等待不发生在Meta/Data owner回调内。
func (r *Runtime) reconcileDataAssignments(ctx context.Context) error {
	var cursor *metastore.AssignmentCursor
	var assignments []meta.PartitionDefinition
	var replacementWork []metastore.ReplacementWork
	complete := false
	for pages := 0; pages < maxManagedGroups/metastore.MaxOwnDataAssignmentPage+1; pages++ {
		proof, err := r.readOwnDataProof(ctx, metastore.Query{Kind: metastore.QueryOwnDataAssignments, Limit: metastore.MaxOwnDataAssignmentPage, Cursor: cursor}, randomNonce())
		if err != nil {
			return err
		}
		page := proof.Value.Assignments
		if page == nil || len(assignments)+len(page.Partitions) > maxManagedGroups {
			return auth.ErrResourceLimit
		}
		r.scheduleReplacementWork(page.Replacements)
		if cursor == nil {
			replacementWork = page.Replacements
		}
		assignments = append(assignments, page.Partitions...)
		if page.Next == nil {
			complete = true
			break
		}
		cursor = page.Next
	}
	if !complete {
		return auth.ErrResourceLimit
	}
	proofs := make(map[queue.QueueUID]metaraft.ReadProof)
	known := make(map[string]struct{}, len(assignments))
	r.includeRetiringInventory(replacementWork, known)
	current := make([]meta.PartitionDefinition, 0, len(assignments))
	for _, assignment := range assignments {
		proof, found := proofs[assignment.QueueUID]
		if !found {
			var err error
			proof, err = r.readOwnDataProof(ctx, metastore.Query{Kind: metastore.QueryOwnDataTopology, QueueUID: assignment.QueueUID}, randomNonce())
			if err != nil {
				return err
			}
			if proof.Value.Topology == nil || validateTopologyMembers(*proof.Value.Topology) != nil {
				return auth.ErrAuthorityUnavailable
			}
			proofs[assignment.QueueUID] = proof
		}
		part := findPartition(proof.Value.Topology.Partitions, assignment.UID)
		if part == nil || !hasPlacement(part.Replicas, r.options.NodeUID) {
			return errors.New("自身分配已改变，等待完整新布局")
		}
		current = append(current, part.Clone())
		scope := partitionScope(string(r.options.ClusterUID), *part)
		known[filepath.Base(partitionDirectoryForPlacement(r.options.DataDir, scope, *part, *proof.Value.Topology, r.options.NodeUID))] = struct{}{}
		for _, placement := range part.Replicas {
			if placement.NodeUID == r.options.NodeUID {
				known[filepath.Base(partitionDirectoryForReplicaID(r.options.DataDir, scope, placement.ReplicaID))] = struct{}{}
				break
			}
		}
	}
	if err := r.includeReplicaJoinInventory(ctx, known, replacementWork); err != nil {
		return err
	}
	if err := r.checkAssignedInventory(known); err != nil {
		return err
	}
	for _, part := range current {
		proof := proofs[part.QueueUID]
		path := partitionDirectory(r.options.DataDir, partitionScope(string(r.options.ClusterUID), part))
		path = partitionDirectoryForPlacement(r.options.DataDir, partitionScope(string(r.options.ClusterUID), part), part, *proofs[part.QueueUID].Value.Topology, r.options.NodeUID)
		hasWAL, err := hasAuthoritativeWAL(path)
		if err != nil {
			return err
		}
		openCtx := ctx
		// 权威WAL的同步恢复由Runtime生命周期控制；恢复后再取新proof刷新门禁。
		if hasWAL {
			openCtx = r.ctx
		}
		if _, err := r.openLocalPartition(openCtx, *proof.Value.Topology, part); err != nil {
			return err
		}
	}
	return nil
}
