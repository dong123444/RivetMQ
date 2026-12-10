package node

import (
	"context"
	"errors"
	"runtime"
	"time"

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
	"google.golang.org/protobuf/proto"
)

// publicAdminStatus 分派三个已登记的 typed status 查询。
func (r *Runtime) publicAdminStatus(ctx context.Context, session auth.Session, method string, request proto.Message) (proto.Message, error) {
	switch method {
	case apiv1.Admin_GetPartitionStatus_FullMethodName:
		wire, ok := request.(*apiv1.GetPartitionStatusRequest)
		if !ok {
			return nil, status.Error(codes.InvalidArgument, "invalid request")
		}
		return r.publicPartitionStatus(ctx, session, wire)
	case apiv1.Admin_GetQueueStatus_FullMethodName:
		wire, ok := request.(*apiv1.GetQueueStatusRequest)
		if !ok {
			return nil, status.Error(codes.InvalidArgument, "invalid request")
		}
		return r.publicQueueStatus(ctx, session, wire)
	case apiv1.Admin_GetNodeStatus_FullMethodName:
		wire, ok := request.(*apiv1.GetNodeStatusRequest)
		if !ok {
			return nil, status.Error(codes.InvalidArgument, "invalid request")
		}
		return r.publicNodeStatus(ctx, session, wire)
	default:
		return nil, status.Error(codes.Unimplemented, "operation unavailable")
	}
}

// publicPartitionStatus 读取单个一致 Data proof 中的真实六态计数。
func (r *Runtime) publicPartitionStatus(ctx context.Context, session auth.Session, wire *apiv1.GetPartitionStatusRequest) (proto.Message, error) {
	if wire == nil || wire.GetConsistency() != apiv1.Consistency_CONSISTENCY_EVENTUAL && wire.GetConsistency() != apiv1.Consistency_CONSISTENCY_LINEARIZABLE {
		return nil, status.Error(codes.InvalidArgument, "invalid request")
	}
	target, definition, err := r.resolvePublicQueueTarget(ctx, session, wire.GetTarget())
	if err != nil {
		return nil, err
	}
	response, err := r.readPublicPartitionStatus(ctx, session, target, definition, wire.GetConsistency())
	if err != nil {
		return nil, err
	}
	return response, nil
}

// publicQueueStatus 逐分区收集 Queue 状态，并明确标记缺失部分。
func (r *Runtime) publicQueueStatus(ctx context.Context, session auth.Session, wire *apiv1.GetQueueStatusRequest) (proto.Message, error) {
	if wire == nil || wire.GetClusterUid() != string(r.options.ClusterUID) || !validPublicStatusUID(wire.GetQueueUid()) || wire.GetConsistency() != apiv1.Consistency_CONSISTENCY_EVENTUAL && wire.GetConsistency() != apiv1.Consistency_CONSISTENCY_LINEARIZABLE {
		return nil, status.Error(codes.InvalidArgument, "invalid request")
	}
	proof, err := r.readPublicMeta(ctx, session, metastore.Query{Kind: metastore.QueryQueueTopology, QueueUID: queue.QueueUID(wire.GetQueueUid())})
	if err != nil {
		return nil, err
	}
	response := &apiv1.GetQueueStatusResponse{ClusterUid: string(r.options.ClusterUID), QueueUid: wire.GetQueueUid(), Outcome: apiv1.QueryOutcome_QUERY_OUTCOME_OK}
	if !proof.Value.Found || proof.Value.Topology == nil || proof.Value.Topology.Definition.UID != queue.QueueUID(wire.GetQueueUid()) {
		response.Outcome = apiv1.QueryOutcome_QUERY_OUTCOME_NOT_FOUND
		return response, nil
	}
	topology := proof.Value.Topology
	response.DefinitionRevision = topology.Definition.Revision
	response.Partitions = make([]*apiv1.PartitionStatus, 0, len(topology.Partitions))
	for _, definition := range topology.Partitions {
		target := apicontract.Target{ClusterUID: meta.ClusterUID(r.options.ClusterUID), QueueUID: definition.QueueUID, PartitionUID: definition.UID, PlacementEpoch: definition.PlacementEpoch}
		partitionResponse, readErr := r.readPublicPartitionStatus(ctx, session, target, definition, wire.GetConsistency())
		if readErr != nil {
			if errors.Is(readErr, auth.ErrUnauthenticated) || errors.Is(readErr, auth.ErrPermissionDenied) || status.Code(readErr) == codes.Unauthenticated || status.Code(readErr) == codes.PermissionDenied {
				return nil, readErr
			}
			response.MissingPartitionUids = append(response.MissingPartitionUids, string(definition.UID))
			response.Partial = true
			continue
		}
		response.Partitions = append(response.Partitions, partitionResponse.GetStatus())
		if partitionResponse.GetOutcome() == apiv1.QueryOutcome_QUERY_OUTCOME_BUDGET_EXCEEDED {
			response.Outcome = apiv1.QueryOutcome_QUERY_OUTCOME_BUDGET_EXCEEDED
			response.Partial = true
		}
	}
	if len(response.MissingPartitionUids) != 0 {
		response.Partial = true
	}
	return response, nil
}

// publicNodeStatus 返回仅属于本机的 EVENTUAL 状态。
func (r *Runtime) publicNodeStatus(ctx context.Context, session auth.Session, wire *apiv1.GetNodeStatusRequest) (proto.Message, error) {
	if wire == nil || wire.GetClusterUid() != string(r.options.ClusterUID) {
		return nil, status.Error(codes.InvalidArgument, "invalid request")
	}
	if err := r.AuthorizeMetrics(ctx, session); err != nil {
		return nil, publicOwnerStatus(err)
	}
	var memory runtime.MemStats
	runtime.ReadMemStats(&memory)
	var diskBytes uint64
	diskKnown := false
	if observer := r.observer; observer != nil {
		now := time.Now()
		observer.mu.Lock()
		if observer.diskFree.Known && observer.diskSource != "" && sameCleanPath(observer.diskSource, r.options.DataDir) && publicObservationFresh(now, observer.diskObservedAt, publicPhysicalUsageTTL) {
			diskBytes, diskKnown = observer.diskFree.Bytes, true
		}
		observer.mu.Unlock()
	}
	observedAt := time.Now().UTC().Format(time.RFC3339Nano)
	phase := "BOOTSTRAPPING"
	claim := r.serviceClaim.Load()
	serviceEpoch := uint64(0)
	if claim != nil && claim.Validate() == nil && claim.ClusterUID == r.options.ClusterUID && claim.MetaGroupUID == r.options.MetaGroupUID && claim.Instance.NodeUID == r.options.NodeUID && claim.Instance.BootID == r.bootID && r.sessionSigner != nil && claim.PublicKey == r.sessionSigner.PublicKey() {
		serviceEpoch = claim.Instance.ServiceEpoch
		phase = "CLAIMED"
		if r.registered.Load() {
			phase = "REGISTERED"
		}
	}
	if r.closing.Load() {
		phase = "STOPPING"
	} else if r.externalSealed.Load() {
		phase = "SEALED"
	}
	managementInstalled, managementProofCurrent, _ := r.authGate.Load().InstalledStatus()
	managementReady := phase == "REGISTERED" && managementProofCurrent && r.externalReadyForUse(meta.AuthorityManagement) == nil
	dataInstalled, dataProofCurrent, dataTargets := r.dataGate.Load().InstalledStatus()
	dataReady := phase == "REGISTERED" && dataProofCurrent && r.externalReadyForUse(meta.AuthorityData) == nil && r.hasServingDataTarget(dataTargets)
	return &apiv1.GetNodeStatusResponse{ClusterUid: string(r.options.ClusterUID), NodeUid: string(r.options.NodeUID),
		Observation: &apiv1.Observation{SourceNodeUid: string(r.options.NodeUID), Consistency: apiv1.Consistency_CONSISTENCY_EVENTUAL},
		Consistency: apiv1.Consistency_CONSISTENCY_EVENTUAL, ObservedAt: observedAt,
		ProcessHeapBytes: memory.HeapAlloc, ProcessHeapBytesKnown: true, GoroutineCount: uint64(runtime.NumGoroutine()), GoroutineCountKnown: true,
		DiskFreeBytes: diskBytes, DiskFreeBytesKnown: diskKnown, StorageBytesKnown: false,
		ServiceEpoch: serviceEpoch, RuntimePhase: phase, ManagementInstalled: managementInstalled, ManagementReady: managementReady,
		DataInstalled: dataInstalled, DataReady: dataReady}, nil
}

// hasServingDataTarget要求当前Gate授权目标仍由本机实际运行、已启用且策略就绪的组承载。
func (r *Runtime) hasServingDataTarget(targets []queue.ServiceTarget) bool {
	if len(targets) == 0 {
		return false
	}
	targetSet := make(map[queue.ServiceTarget]struct{}, len(targets))
	for _, target := range targets {
		targetSet[target] = struct{}{}
	}
	r.groupsMu.RLock()
	groups := make([]*managedGroup, 0, len(r.groups))
	for _, group := range r.groups {
		groups = append(groups, group)
	}
	r.groupsMu.RUnlock()
	for _, group := range groups {
		if group == nil || group.runner == nil || !r.isGroupOpen(group) {
			continue
		}
		state := group.runner.ResourceStatus()
		if !state.Enabled || !state.Ready || state.Fault != "" || !group.runner.PolicyReady() {
			continue
		}
		if _, matches := targetSet[state.DataTarget]; matches {
			return true
		}
	}
	return false
}

func (r *Runtime) readPublicPartitionStatus(ctx context.Context, session auth.Session, target apicontract.Target, definition meta.PartitionDefinition, consistency apiv1.Consistency) (*apiv1.GetPartitionStatusResponse, error) {
	if target.ClusterUID != meta.ClusterUID(r.options.ClusterUID) || target.QueueUID != definition.QueueUID || target.PartitionUID != definition.UID || target.PlacementEpoch != definition.PlacementEpoch {
		return nil, status.Error(codes.InvalidArgument, "invalid target")
	}
	scope := logcodec.Scope{ClusterUID: string(target.ClusterUID), QueueUID: target.QueueUID, PartitionUID: target.PartitionUID, OwnerGroupUID: definition.OwnerGroupUID}
	queryConsistency := dataquery.ConsistencyEventual
	if consistency == apiv1.Consistency_CONSISTENCY_LINEARIZABLE {
		queryConsistency = dataquery.ConsistencyLinearizable
	}
	proof, err := r.readManagementPartitionSummary(ctx, session, scope, queryConsistency)
	if err != nil {
		return nil, publicOwnerStatus(err)
	}
	if proof.Scope != scope || proof.Consistency != queryConsistency || proof.AppliedIndex < proof.ReadIndex || queryConsistency == dataquery.ConsistencyLinearizable && proof.ReadIndex == 0 {
		return nil, status.Error(codes.Unavailable, "service unavailable")
	}
	wireTarget := &apiv1.QueueTarget{ClusterUid: string(target.ClusterUID), QueueUid: string(target.QueueUID), PartitionUid: string(target.PartitionUID), PlacementEpoch: target.PlacementEpoch}
	partitionStatus := &apiv1.PartitionStatus{Target: wireTarget, Observation: publicPartitionObservation(r, proof)}
	response := &apiv1.GetPartitionStatusResponse{Outcome: apiv1.QueryOutcome_QUERY_OUTCOME_OK, Status: partitionStatus}
	switch proof.Value.Outcome {
	case dataquery.OutcomeOK:
		counts := proof.Value.PartitionCounts
		partitionStatus.AvailableCount, partitionStatus.AvailableCountKnown = counts.Available, true
		partitionStatus.LeasedCount, partitionStatus.LeasedCountKnown = counts.Leased, true
		partitionStatus.RetryPendingCount, partitionStatus.RetryPendingCountKnown = counts.RetryPending, true
		partitionStatus.DlqCount, partitionStatus.DlqCountKnown = counts.DLQ, true
		partitionStatus.CompletedCount, partitionStatus.CompletedCountKnown = counts.Completed, true
		partitionStatus.DiscardedCount, partitionStatus.DiscardedCountKnown = counts.Discarded, true
	case dataquery.OutcomeBudgetExceeded:
		response.Outcome = apiv1.QueryOutcome_QUERY_OUTCOME_BUDGET_EXCEEDED
	case dataquery.OutcomeNotFound:
		response.Outcome = apiv1.QueryOutcome_QUERY_OUTCOME_NOT_FOUND
	default:
		return nil, status.Error(codes.Unavailable, "service unavailable")
	}
	if group, groupErr := r.externalGroup(scope); groupErr == nil {
		state := group.runner.ResourceStatus()
		ready := state.Enabled && state.Ready && state.Fault == ""
		pending := state.P1PendingEntries + state.P2PendingEntries
		if pending < state.P1PendingEntries {
			pending = ^uint64(0)
		}
		waiters := state.Waiters
		if waiters > uint64(^uint32(0)) {
			waiters = uint64(^uint32(0))
		}
		metrics := &apiv1.LocalPartitionMetrics{Consistency: apiv1.Consistency_CONSISTENCY_EVENTUAL,
			ObservedAt: time.Now().UTC().Format(time.RFC3339Nano), SnapshotIndex: state.SnapshotIndex,
			PendingCount: pending, PendingCountKnown: ready, PendingBytes: state.P1PendingBytes + state.P2PendingBytes,
			PendingBytesKnown: ready, Waiters: uint32(waiters), WaitersKnown: ready,
			LagEntries: state.ApplyLagEntries, LagEntriesKnown: ready}
		partitionStatus.LocalMetrics = metrics
	}
	return response, nil
}

func publicPartitionObservation(r *Runtime, proof partition.DataReadProof) *apiv1.Observation {
	consistency := apiv1.Consistency_CONSISTENCY_EVENTUAL
	if proof.Consistency == dataquery.ConsistencyLinearizable {
		consistency = apiv1.Consistency_CONSISTENCY_LINEARIZABLE
	}
	return &apiv1.Observation{OwnerGroupUid: string(proof.Scope.OwnerGroupUID), SourceNodeUid: string(r.options.NodeUID),
		ObservedTerm: proof.ObservedTerm, CommitIndex: proof.CommitIndex, AppliedIndex: proof.AppliedIndex, ReadIndex: proof.ReadIndex,
		Consistency: consistency}
}

func validPublicStatusUID(value string) bool {
	if value == "" || len(value) > 128 {
		return false
	}
	for _, char := range value {
		if char < 0x21 || char > 0x7e {
			return false
		}
	}
	return true
}
