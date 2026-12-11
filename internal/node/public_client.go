package node

import (
	"context"
	"crypto/sha256"
	"errors"
	"math/rand/v2"
	"net/url"
	"reflect"
	"sync"
	"time"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"github.com/dong123444/RivetMQ/internal/apicontract"
	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metaraft"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/partition"
	"github.com/dong123444/RivetMQ/internal/publicapi"
	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/raftplane"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// ClientRPC 将固定 Client protobuf 方法绑定到真实 Meta target 和本地 owner。
func (r *Runtime) ClientRPC(ctx context.Context, session auth.Session, method string, request proto.Message) (proto.Message, error) {
	if ctx == nil || request == nil {
		return nil, status.Error(codes.InvalidArgument, "invalid request")
	}
	switch method {
	case apiv1.Client_Publish_FullMethodName:
		wire, ok := request.(*apiv1.PublishRequest)
		if !ok {
			return nil, status.Error(codes.InvalidArgument, "invalid request")
		}
		return r.publicPublish(ctx, session, wire)
	case apiv1.Client_PublishBatch_FullMethodName:
		wire, ok := request.(*apiv1.PublishBatchRequest)
		if !ok {
			return nil, status.Error(codes.InvalidArgument, "invalid request")
		}
		return r.publicPublishBatch(ctx, session, wire)
	case apiv1.Client_Claim_FullMethodName:
		wire, ok := request.(*apiv1.ClaimRequest)
		if !ok {
			return nil, status.Error(codes.InvalidArgument, "invalid request")
		}
		return r.publicClaim(ctx, session, wire)
	case apiv1.Client_ACK_FullMethodName:
		wire, ok := request.(*apiv1.ACKRequest)
		if !ok {
			return nil, status.Error(codes.InvalidArgument, "invalid request")
		}
		return r.publicSettlement(ctx, session, wire, queue.CmdACK)
	case apiv1.Client_Renew_FullMethodName:
		wire, ok := request.(*apiv1.RenewRequest)
		if !ok {
			return nil, status.Error(codes.InvalidArgument, "invalid request")
		}
		return r.publicSettlement(ctx, session, wire, queue.CmdRenew)
	case apiv1.Client_NACK_FullMethodName:
		wire, ok := request.(*apiv1.NACKRequest)
		if !ok {
			return nil, status.Error(codes.InvalidArgument, "invalid request")
		}
		return r.publicNACK(ctx, session, wire)
	case apiv1.Client_AckBatch_FullMethodName:
		wire, ok := request.(*apiv1.ACKBatchRequest)
		if !ok {
			return nil, status.Error(codes.InvalidArgument, "invalid request")
		}
		return r.publicSettlementBatch(ctx, session, wire, queue.CmdACKBatch)
	case apiv1.Client_RenewBatch_FullMethodName:
		wire, ok := request.(*apiv1.RenewBatchRequest)
		if !ok {
			return nil, status.Error(codes.InvalidArgument, "invalid request")
		}
		return r.publicSettlementBatch(ctx, session, wire, queue.CmdRenewBatch)
	case apiv1.Client_NackBatch_FullMethodName:
		wire, ok := request.(*apiv1.NACKBatchRequest)
		if !ok {
			return nil, status.Error(codes.InvalidArgument, "invalid request")
		}
		return r.publicNACKBatch(ctx, session, wire)
	case apiv1.Client_GetDeliveryStatus_FullMethodName:
		wire, ok := request.(*apiv1.GetDeliveryStatusRequest)
		if !ok {
			return nil, status.Error(codes.InvalidArgument, "invalid request")
		}
		return r.publicDeliveryStatus(ctx, session, wire)
	default:
		return nil, status.Error(codes.Unimplemented, "operation unavailable")
	}
}

func (r *Runtime) publicPublish(ctx context.Context, session auth.Session, wire *apiv1.PublishRequest) (proto.Message, error) {
	normalized, err := apicontract.NormalizePublish(wire, apicontract.DefaultMaxMessageBytes)
	if err != nil {
		return nil, contractStatus(err)
	}
	target := normalized.Target()
	definition, scope, err := r.resolvePublicTarget(ctx, session, target, queue.CmdPublish)
	if err != nil {
		return nil, err
	}
	if err := validatePublicPublishRoute(definition, target, normalized.Envelope().Envelope()); err != nil {
		return nil, contractStatus(err)
	}
	command := queue.Command{Kind: queue.CmdPublish, QueueUID: target.QueueUID, PartitionUID: target.PartitionUID,
		Publish: &queue.PublishInput{Envelope: normalized.Envelope().Envelope(), Policy: definition.Policy}}
	outcome, err := r.publicPropose(ctx, session, scope, target, command)
	if err != nil {
		return nil, err
	}
	return &apiv1.PublishResponse{Result: outcome}, nil
}

func (r *Runtime) publicPublishBatch(ctx context.Context, session auth.Session, wire *apiv1.PublishBatchRequest) (proto.Message, error) {
	items, err := apicontract.NormalizePublishBatch(wire, apicontract.DefaultMaxMessageBytes)
	if err != nil {
		return nil, contractStatus(err)
	}
	target := items[0].Target()
	definition, scope, err := r.resolvePublicTarget(ctx, session, target, queue.CmdPublishBatch)
	if err != nil {
		return nil, err
	}
	envelopes := make([]queue.MessageEnvelope, len(items))
	for i := range items {
		envelopes[i] = items[i].Envelope().Envelope()
		if err := validatePublicPublishRoute(definition, target, envelopes[i]); err != nil {
			return nil, contractStatus(err)
		}
	}
	command := queue.BatchCommand{Kind: queue.CmdPublishBatch, QueueUID: target.QueueUID, PartitionUID: target.PartitionUID,
		Publish: &queue.PublishBatchInput{Envelopes: envelopes, Policy: definition.Policy}}
	results, err := r.publicBatchPropose(ctx, session, scope, target, command)
	if err != nil {
		return nil, err
	}
	return &apiv1.PublishBatchResponse{Results: results}, nil
}

// validatePublicPublishRoute 以同一权威 QueueDefinition 有序分区表校验每条消息的哈希路由。
func validatePublicPublishRoute(definition meta.QueueDefinition, target apicontract.Target, envelope queue.MessageEnvelope) error {
	index, err := apicontract.PartitionIndex(envelope.Metadata.MessageID, envelope.Metadata.RoutingKey, uint32(len(definition.Partitions)))
	if err != nil {
		return err
	}
	if definition.Partitions[index] != target.PartitionUID {
		return apicontract.ErrInvalidArgument
	}
	return nil
}

func (r *Runtime) publicClaim(ctx context.Context, session auth.Session, wire *apiv1.ClaimRequest) (proto.Message, error) {
	request, err := apicontract.NormalizeClaim(wire)
	if err != nil {
		return nil, contractStatus(err)
	}
	target := request.Target()
	_, scope, err := r.resolvePublicTarget(ctx, session, target, queue.CmdClaim)
	if err != nil {
		return nil, err
	}
	outcome, err := r.ClaimAuthorized(ctx, session, publicScope(target, scope.OwnerGroupUID), request)
	if errors.Is(err, partition.ErrUnknown) {
		unknown, _ := apicontract.UnknownAfterCall(target, err)
		return &apiv1.ClaimResponse{Result: unknown}, nil
	}
	if errors.Is(err, partition.ErrNotLeader) {
		return &apiv1.ClaimResponse{Result: publicNotLeaderResult(target)}, nil
	}
	if err != nil {
		switch {
		case errors.Is(err, partition.ErrTooManyClaimWaiters):
			publicapi.SetClaimLimitReason(ctx, "waiters")
		case errors.Is(err, partition.ErrClaimReaderBudget):
			publicapi.SetClaimLimitReason(ctx, "readers")
		case errors.Is(err, partition.ErrClaimAuthorityBytes):
			publicapi.SetClaimLimitReason(ctx, "authority_bytes")
		case errors.Is(err, partition.ErrClaimCandidateBytes):
			publicapi.SetClaimLimitReason(ctx, "candidate_bytes")
		case errors.Is(err, partition.ErrClaimBodyBytes):
			publicapi.SetClaimLimitReason(ctx, "body_bytes")
		case errors.Is(err, partition.ErrClaimBytesBudget):
			publicapi.SetClaimLimitReason(ctx, "active_bytes")
		case errors.Is(err, partition.ErrClaimOverloaded), errors.Is(err, partition.ErrNotAdmitted):
			publicapi.SetClaimLimitReason(ctx, "owner_capacity")
		case errors.Is(err, auth.ErrResourceLimit):
			publicapi.SetClaimLimitReason(ctx, "authority")
		}
		// 字节预算拒绝附带拒绝时刻占用，供直方图还原抓取间隔内的真实占用。
		var reject *partition.ClaimBytesReject
		if errors.As(err, &reject) {
			publicapi.SetClaimRejectActiveBytes(ctx, reject.ActiveBytes)
		}
		return nil, publicOwnerStatus(err)
	}
	response, err := apicontract.MapClaimOutcome(target, outcome)
	if err != nil {
		return nil, status.Error(codes.Internal, "internal service error")
	}
	return response, nil
}

func (r *Runtime) publicSettlement(ctx context.Context, session auth.Session, request proto.Message, kind queue.CommandKind) (proto.Message, error) {
	var settlement apicontract.Settlement
	var err error
	switch wire := request.(type) {
	case *apiv1.ACKRequest:
		settlement, err = apicontract.NormalizeACK(wire)
	case *apiv1.RenewRequest:
		settlement, err = apicontract.NormalizeRenew(wire)
	default:
		return nil, status.Error(codes.InvalidArgument, "invalid request")
	}
	if err != nil {
		return nil, contractStatus(err)
	}
	target := settlement.Target()
	_, scope, err := r.resolvePublicTarget(ctx, session, target, kind)
	if err != nil {
		return nil, err
	}
	tokenHash := queue.TokenHash(sha256.Sum256(settlement.Token()))
	command := queue.Command{Kind: kind, QueueUID: target.QueueUID, PartitionUID: target.PartitionUID,
		EntryID: settlement.EntryID(), Generation: settlement.Generation()}
	switch kind {
	case queue.CmdACK:
		command.ACK = &queue.ACKInput{TokenHash: tokenHash}
	case queue.CmdRenew:
		proposal, proposeErr := r.ProposeRenewBatchAuthorized(ctx, session, scope, []apicontract.Settlement{settlement})
		results, waitErr := r.publicBatchProposalResults(ctx, proposal, proposeErr, target, 1)
		if waitErr != nil {
			return nil, waitErr
		}
		return &apiv1.RenewResponse{Result: results[0]}, nil
	default:
		return nil, status.Error(codes.Unimplemented, "operation unavailable")
	}
	result, err := r.publicPropose(ctx, session, scope, target, command)
	if err != nil {
		return nil, err
	}
	switch kind {
	case queue.CmdACK:
		return &apiv1.ACKResponse{Result: result}, nil
	default:
		return &apiv1.RenewResponse{Result: result}, nil
	}
}

func (r *Runtime) publicSettlementBatch(ctx context.Context, session auth.Session, request proto.Message, kind queue.CommandKind) (proto.Message, error) {
	var items []apicontract.Settlement
	var err error
	switch wire := request.(type) {
	case *apiv1.ACKBatchRequest:
		items, err = apicontract.NormalizeACKBatch(wire)
	case *apiv1.RenewBatchRequest:
		items, err = apicontract.NormalizeRenewBatch(wire)
	default:
		return nil, status.Error(codes.InvalidArgument, "invalid request")
	}
	if err != nil {
		return nil, contractStatus(err)
	}
	target := items[0].Target()
	_, scope, err := r.resolvePublicTarget(ctx, session, target, kind)
	if err != nil {
		return nil, err
	}
	var command queue.BatchCommand
	if kind == queue.CmdACKBatch {
		command = queue.BatchCommand{Kind: kind, QueueUID: target.QueueUID, PartitionUID: target.PartitionUID}
		input := &queue.ACKBatchInput{Items: make([]queue.ACKBatchItem, len(items))}
		for i, item := range items {
			input.Items[i] = queue.ACKBatchItem{EntryID: item.EntryID(), Generation: item.Generation(), TokenHash: queue.TokenHash(sha256.Sum256(item.Token()))}
		}
		command.ACK = input
	}
	var results []*apiv1.OperationResult
	if kind == queue.CmdRenewBatch {
		proposal, proposeErr := r.ProposeRenewBatchAuthorized(ctx, session, scope, items)
		results, err = r.publicBatchProposalResults(ctx, proposal, proposeErr, target, len(items))
	} else {
		results, err = r.publicBatchPropose(ctx, session, scope, target, command)
	}
	if err != nil {
		return nil, err
	}
	if kind == queue.CmdACKBatch {
		return &apiv1.ACKBatchResponse{Results: results}, nil
	}
	return &apiv1.RenewBatchResponse{Results: results}, nil
}

func (r *Runtime) publicNACK(ctx context.Context, session auth.Session, wire *apiv1.NACKRequest) (proto.Message, error) {
	results, err := r.publicNACKBatch(ctx, session, &apiv1.NACKBatchRequest{Items: []*apiv1.NACKRequest{wire}})
	if err != nil {
		return nil, err
	}
	response, ok := results.(*apiv1.NACKBatchResponse)
	if !ok || len(response.Results) != 1 {
		return nil, status.Error(codes.Internal, "internal service error")
	}
	return &apiv1.NACKResponse{Result: response.Results[0]}, nil
}

func (r *Runtime) publicNACKBatch(ctx context.Context, session auth.Session, wire *apiv1.NACKBatchRequest) (proto.Message, error) {
	items, err := apicontract.NormalizeNACKBatch(wire)
	if err != nil {
		return nil, contractStatus(err)
	}
	target := items[0].Target()
	_, scope, err := r.resolvePublicTarget(ctx, session, target, queue.CmdNACKBatch)
	if err != nil {
		return nil, err
	}
	proposal, err := r.ProposeNACKBatchAuthorized(ctx, session, scope, items)
	results, err := r.publicBatchProposalResults(ctx, proposal, err, target, len(items))
	if err != nil {
		return nil, err
	}
	return &apiv1.NACKBatchResponse{Results: results}, nil
}

func (r *Runtime) publicDeliveryStatus(ctx context.Context, session auth.Session, wire *apiv1.GetDeliveryStatusRequest) (proto.Message, error) {
	target, request, err := apicontract.NormalizeDeliveryStatusRequest(wire)
	if err != nil {
		return nil, contractStatus(err)
	}
	_, scope, err := r.resolvePublicTarget(ctx, session, target, queue.CmdClaim)
	if err != nil {
		return nil, err
	}
	proof, err := r.GetDeliveryStatusAuthorized(ctx, session, publicScope(target, scope.OwnerGroupUID), request)
	if err != nil {
		return nil, publicOwnerStatus(err)
	}
	if proof.Value.Delivery == nil {
		return nil, status.Error(codes.Internal, "internal service error")
	}
	response, err := apicontract.MapDeliveryStatusResponse(target, r.queryObservation(proof), *proof.Value.Delivery)
	if err != nil {
		return nil, status.Error(codes.Internal, "internal service error")
	}
	return response, nil
}

func (r *Runtime) resolvePublicTarget(ctx context.Context, session auth.Session, target apicontract.Target, operation queue.CommandKind) (meta.QueueDefinition, logcodec.Scope, error) {
	if target.ClusterUID != r.options.ClusterUID {
		return meta.QueueDefinition{}, logcodec.Scope{}, status.Error(codes.InvalidArgument, "invalid target")
	}
	owner, lifecycleEpoch, err := r.authorizePublicTargetOperation(ctx, session, target, operation)
	if err != nil {
		if operation == queue.CmdClaim && errors.Is(err, auth.ErrResourceLimit) {
			publicapi.SetClaimLimitReason(ctx, "authority")
		}
		return meta.QueueDefinition{}, logcodec.Scope{}, publicOwnerStatus(err)
	}
	collect := operation != queue.CmdPublish && operation != queue.CmdPublishBatch
	proof, err := r.readObservedPublicQueueDataRoute(ctx, target.QueueUID, collect)
	if err != nil {
		if operation == queue.CmdClaim && errors.Is(err, raftplane.ErrHandlerCapacity) {
			publicapi.SetClaimLimitReason(ctx, "meta")
		}
		return meta.QueueDefinition{}, logcodec.Scope{}, publicOwnerStatus(err)
	}
	if proof.ClusterUID != r.options.ClusterUID || proof.MetaGroupUID != r.options.MetaGroupUID || proof.ReadIndex == 0 || proof.AppliedIndex < proof.ReadIndex {
		return meta.QueueDefinition{}, logcodec.Scope{}, status.Error(codes.Unavailable, "service unavailable")
	}
	if !proof.Value.Found || proof.Value.Topology == nil || proof.Value.Topology.Definition.UID != target.QueueUID {
		return meta.QueueDefinition{}, logcodec.Scope{}, status.Error(codes.NotFound, "queue not found")
	}
	topology := proof.Value.Topology
	if topology.Definition.Mode != queue.ModeActive {
		return meta.QueueDefinition{}, logcodec.Scope{}, status.Error(codes.FailedPrecondition, "queue is not active")
	}
	var partitionDefinition *meta.PartitionDefinition
	for i := range topology.Partitions {
		if topology.Partitions[i].UID == target.PartitionUID {
			partitionDefinition = &topology.Partitions[i]
			break
		}
	}
	if partitionDefinition == nil || partitionDefinition.QueueUID != target.QueueUID || partitionDefinition.PlacementEpoch != target.PlacementEpoch || partitionDefinition.OwnerGroupUID != owner || topology.Definition.LifecycleEpoch != lifecycleEpoch {
		return meta.QueueDefinition{}, logcodec.Scope{}, status.Error(codes.InvalidArgument, "invalid target")
	}
	scope := logcodec.Scope{ClusterUID: string(target.ClusterUID), QueueUID: target.QueueUID, PartitionUID: target.PartitionUID, OwnerGroupUID: partitionDefinition.OwnerGroupUID}
	if _, err := r.dataGroup(scope); err != nil {
		return meta.QueueDefinition{}, logcodec.Scope{}, publicOwnerStatus(errors.Join(partition.ErrNotLeader, err))
	}
	return topology.Definition.Clone(), scope, nil
}

func (r *Runtime) readObservedPublicQueueDataRoute(ctx context.Context, uid queue.QueueUID, collect bool) (metaraft.ReadProof, error) {
	return r.publicTopologyReads.read(ctx, r.externalCtx, uid, collect, 200*time.Microsecond, func(readCtx context.Context) (metaraft.ReadProof, error) {
		if r.observer == nil || r.observer.recorder == nil {
			return readPublicQueueDataRoute(readCtx, uid, r.readMetaWithID)
		}
		started := time.Now()
		attempts := 0
		proof, err := readPublicQueueDataRoute(readCtx, uid, func(ctx context.Context, query metastore.Query, nonce [16]byte) (metaraft.ReadProof, error) {
			attempts++
			return r.readMetaWithID(ctx, query, nonce)
		})
		r.observer.recorder.RecordMetaTopologyRead(time.Since(started), max(0, attempts-1))
		return proof, err
	})
}

type publicTopologyReads struct {
	mu      sync.Mutex
	pending map[queue.QueueUID]*topologyReadBatch
}

type topologyReadBatch struct {
	done    chan struct{}
	cancel  context.CancelFunc
	waiters int
	proof   metaraft.ReadProof
	err     error
}

func (r *publicTopologyReads) read(ctx, lifetime context.Context, uid queue.QueueUID, collect bool, window time.Duration, read func(context.Context) (metaraft.ReadProof, error)) (metaraft.ReadProof, error) {
	if err := ctx.Err(); err != nil {
		return metaraft.ReadProof{}, err
	}
	r.mu.Lock()
	batch := r.pending[uid]
	if batch == nil {
		// 发布可以加入尚未发出的读，单独到达时不等待收集。
		if !collect || lifetime == nil {
			r.mu.Unlock()
			return read(ctx)
		}
		batchCtx, cancel := context.WithCancel(lifetime)
		batch = &topologyReadBatch{done: make(chan struct{}), cancel: cancel}
		if r.pending == nil {
			r.pending = make(map[queue.QueueUID]*topologyReadBatch)
		}
		r.pending[uid] = batch
		go r.run(batchCtx, uid, batch, window, read)
	}
	batch.waiters++
	r.mu.Unlock()
	select {
	case <-batch.done:
		if err := ctx.Err(); err != nil {
			return metaraft.ReadProof{}, err
		}
		proof := batch.proof
		proof.Value = proof.Value.Clone()
		return proof, batch.err
	case <-ctx.Done():
		r.mu.Lock()
		batch.waiters--
		if batch.waiters == 0 {
			if r.pending[uid] == batch {
				delete(r.pending, uid)
			}
			batch.cancel()
		}
		r.mu.Unlock()
		return metaraft.ReadProof{}, ctx.Err()
	}
}

func (r *publicTopologyReads) run(ctx context.Context, uid queue.QueueUID, batch *topologyReadBatch, window time.Duration, read func(context.Context) (metaraft.ReadProof, error)) {
	defer close(batch.done)
	defer batch.cancel()
	timer := time.NewTimer(window)
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-ctx.Done():
	}
	r.mu.Lock()
	if r.pending[uid] == batch {
		delete(r.pending, uid)
	}
	r.mu.Unlock()
	// 先停止接纳，再发独立ReadIndex。读开始之后到达的请求必须取得自己的更新证明。
	if err := ctx.Err(); err != nil {
		batch.err = err
		return
	}
	batch.proof, batch.err = read(ctx)
}

// readPublicQueueDataRoute 只对接纳前的线性一致路由读取退避，每次仍生成独立的读请求标识。
func readPublicQueueDataRoute(ctx context.Context, uid queue.QueueUID, read func(context.Context, metastore.Query, [16]byte) (metaraft.ReadProof, error)) (metaraft.ReadProof, error) {
	const maxRetries = 3
	query := metastore.Query{Kind: metastore.QueryQueueDataRoute, QueueUID: uid}
	for attempt := 0; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return metaraft.ReadProof{}, err
		}
		proof, err := read(ctx, query, randomNonce())
		localUnavailable := metaraft.IsTransientReadError(err)
		if !localUnavailable && !errors.Is(err, raftplane.ErrQueueRouteUnavailable) &&
			!errors.Is(err, raftplane.ErrHandlerCapacity) && !retryablePublicMetaConnectionError(err) {
			return proof, err
		}
		if attempt == maxRetries {
			if localUnavailable {
				err = errors.Join(raftplane.ErrQueueRouteUnavailable, err)
			}
			return proof, err
		}
		delay := 20 * time.Millisecond << attempt
		timer := time.NewTimer(delay + rand.N(delay))
		select {
		case <-ctx.Done():
			timer.Stop()
			return metaraft.ReadProof{}, ctx.Err()
		case <-timer.C:
		}
	}
}

// 远端请求封装的短暂连接错误可对只读 Meta 操作重试，本地存储读取错误保留原语义。
func retryablePublicMetaConnectionError(err error) bool {
	var request *url.Error
	return errors.As(err, &request) && retryableRaftPlaneRead(err)
}

// authorizePublicTargetOperation 先用当前已安装的Auth authority检查实际操作权限，再做内部target proof读取。
func (r *Runtime) authorizePublicTargetOperation(ctx context.Context, session auth.Session, target apicontract.Target, operation queue.CommandKind) (queue.OwnerGroupUID, uint64, error) {
	return r.authorizePublicDataTarget(ctx, session, target, operation, "")
}

func (r *Runtime) authorizePublicDataTarget(ctx context.Context, session auth.Session, target apicontract.Target, operation queue.CommandKind, permission auth.Permission) (queue.OwnerGroupUID, uint64, error) {
	if ctx == nil || r == nil {
		return "", 0, auth.ErrAuthorityUnavailable
	}
	if err := r.externalReadyForUse(meta.AuthorityData); err != nil {
		return "", 0, err
	}
	gate := r.dataGate.Load()
	if gate == nil {
		return "", 0, auth.ErrAuthorityUnavailable
	}
	if err := gate.CheckSession(session); err != nil {
		return "", 0, err
	}
	for attempt := 0; attempt < 2; attempt++ {
		r.resourceMu.Lock()
		projection, found := r.dataAuthorityProjection[target.QueueUID]
		owner, bound := projection.bindings[target.PartitionUID]
		lifecycle := projection.lifecycleEpoch
		r.resourceMu.Unlock()
		if !found || !projection.found || projection.tombstone || !bound || lifecycle == 0 {
			if attempt == 0 {
				queues, err := r.dataAuthorityQueueUIDs()
				if err != nil {
					return "", 0, err
				}
				if err := r.refreshDataAuthority(ctx, queues); err != nil {
					return "", 0, err
				}
				continue
			}
			return "", 0, auth.ErrPermissionDenied
		}
		request := auth.ResourceRequest{Scope: auth.ScopeData, QueueUIDs: []queue.QueueUID{target.QueueUID}, PartitionUID: target.PartitionUID,
			OwnerGroupUID: owner, LifecycleEpoch: lifecycle, Operation: operation, Permission: permission}
		if err := gate.Release(session, request, func() error { return ctx.Err() }); err != nil {
			return "", 0, err
		}
		return owner, lifecycle, nil
	}
	return "", 0, auth.ErrAuthorityUnavailable
}

// resolvePublicQueueTarget 验证线上 QueueTarget，并仅返回权威 Meta 中的分区放置。
func (r *Runtime) resolvePublicQueueTarget(ctx context.Context, session auth.Session, wire *apiv1.QueueTarget) (apicontract.Target, meta.PartitionDefinition, error) {
	target, err := apicontract.NormalizeQueueTarget(wire)
	if err != nil {
		return apicontract.Target{}, meta.PartitionDefinition{}, contractStatus(err)
	}
	if target.ClusterUID != r.options.ClusterUID {
		return apicontract.Target{}, meta.PartitionDefinition{}, status.Error(codes.InvalidArgument, "invalid target")
	}
	proof, err := r.readPublicMeta(ctx, session, metastore.Query{Kind: metastore.QueryQueueTopology, QueueUID: target.QueueUID})
	if err != nil {
		return apicontract.Target{}, meta.PartitionDefinition{}, err
	}
	if !proof.Value.Found || proof.Value.Topology == nil || proof.Value.Topology.Definition.Mode != queue.ModeActive {
		return apicontract.Target{}, meta.PartitionDefinition{}, status.Error(codes.NotFound, "queue not found")
	}
	for _, partitionDefinition := range proof.Value.Topology.Partitions {
		if partitionDefinition.UID == target.PartitionUID && partitionDefinition.QueueUID == target.QueueUID && partitionDefinition.PlacementEpoch == target.PlacementEpoch {
			return target, partitionDefinition.Clone(), nil
		}
	}
	return apicontract.Target{}, meta.PartitionDefinition{}, status.Error(codes.InvalidArgument, "invalid target")
}

// readPublicMeta 仅通过已登记的 Meta query allowlist读取并返回真实ReadIndex证明。
func (r *Runtime) readPublicMeta(ctx context.Context, session auth.Session, query metastore.Query) (metaraft.ReadProof, error) {
	proof, err := r.ReadMetaAuthorized(ctx, session, query)
	if err != nil {
		return metaraft.ReadProof{}, publicOwnerStatus(err)
	}
	if proof.ClusterUID != r.options.ClusterUID || proof.MetaGroupUID != r.options.MetaGroupUID || proof.ReadIndex == 0 || proof.AppliedIndex < proof.ReadIndex {
		return metaraft.ReadProof{}, status.Error(codes.Unavailable, "service unavailable")
	}
	if r.metaProofSourceNode(proof.ReplicaID) == "" {
		return metaraft.ReadProof{}, status.Error(codes.Unavailable, "service unavailable")
	}
	return proof, nil
}

func (r *Runtime) metaProofSourceNode(replicaID uint64) string {
	for _, peer := range r.options.MetaPeers {
		if peer.ReplicaID == replicaID {
			return string(peer.NodeUID)
		}
	}
	return ""
}

func (r *Runtime) publicMetaObservation(proof metaraft.ReadProof) apicontract.Observation {
	return apicontract.Observation{MetaGroupUID: proof.MetaGroupUID, SourceNodeUID: meta.NodeUID(r.metaProofSourceNode(proof.ReplicaID)), Term: proof.ObservedTerm,
		Commit: proof.CommitIndex, Applied: proof.AppliedIndex, ReadIndex: proof.ReadIndex,
		Consistency: apiv1.Consistency_CONSISTENCY_LINEARIZABLE}
}

func (r *Runtime) publicDescribeCluster(ctx context.Context, session auth.Session, wire *apiv1.DescribeClusterRequest) (*apiv1.DescribeClusterResponse, error) {
	cluster, err := apicontract.NormalizeDescribeClusterRequest(wire)
	if err != nil {
		return nil, contractStatus(err)
	}
	if cluster != r.options.ClusterUID {
		return nil, status.Error(codes.InvalidArgument, "invalid cluster")
	}
	proof, err := r.readPublicMeta(ctx, session, metastore.Query{Kind: metastore.QueryClusterNodes})
	if err != nil {
		return nil, err
	}
	if !proof.Value.Found {
		return nil, status.Error(codes.Unavailable, "service unavailable")
	}
	response, err := apicontract.DescribeClusterDirectory(cluster, r.options.MetaGroupUID, proof.Value.Nodes, proof.Value.NodeAttributes, r.publicMetaObservation(proof))
	if err != nil {
		return nil, status.Error(codes.Internal, "internal service error")
	}
	// 公开发现读取由实际Meta leader完成；DATA节点同样保留这次证明的来源与term。
	if proof.ReplicaID != 0 && proof.ObservedTerm != 0 {
		for _, peer := range r.options.MetaPeers {
			if peer.ReplicaID != proof.ReplicaID {
				continue
			}
			for _, node := range proof.Value.Nodes {
				if node.UID != peer.NodeUID || node.State != meta.NodeActive || node.Endpoints.Admin == "" {
					continue
				}
				response.MetaLeaderNodeUid = string(node.UID)
				response.MetaLeaderAdminEndpoint = node.Endpoints.Admin
				response.MetaLeaderTerm = proof.ObservedTerm
				break
			}
			break
		}
	}
	return response, nil
}

func (r *Runtime) publicDescribeQueue(ctx context.Context, session auth.Session, wire *apiv1.DescribeQueueRequest) (*apiv1.DescribeQueueResponse, error) {
	cluster, queueUID, name, err := apicontract.NormalizeDescribeQueueRequest(wire)
	if err != nil {
		return nil, contractStatus(err)
	}
	if cluster != r.options.ClusterUID {
		return nil, status.Error(codes.InvalidArgument, "invalid cluster")
	}
	if queueUID == "" {
		nameProof, readErr := r.readPublicMeta(ctx, session, metastore.Query{Kind: metastore.QueryQueueName, Name: name})
		if readErr != nil {
			return nil, readErr
		}
		if !nameProof.Value.Found || nameProof.Value.QueueUID == "" {
			return nil, status.Error(codes.NotFound, "queue not found")
		}
		queueUID = nameProof.Value.QueueUID
	}
	proof, err := r.readPublicMeta(ctx, session, metastore.Query{Kind: metastore.QueryQueueTopology, QueueUID: queueUID})
	if err != nil {
		return nil, err
	}
	if !proof.Value.Found || proof.Value.Topology == nil {
		return nil, status.Error(codes.NotFound, "queue not found")
	}
	topology := proof.Value.Topology
	// 目录观测来源可能不在队列副本集合中，必须保留实际Meta节点身份。
	nodes := append([]meta.NodeRecord(nil), topology.Nodes...)
	source := meta.NodeUID(r.metaProofSourceNode(proof.ReplicaID))
	observerPresent := false
	for _, node := range nodes {
		observerPresent = observerPresent || node.UID == source
	}
	if !observerPresent {
		observer := proof.Value.Node
		if observer == nil || observer.UID != source || observer.Validate() != nil || observer.State != meta.NodeActive {
			return nil, status.Error(codes.Unavailable, "discovery observer unavailable")
		}
		nodes = append(nodes, observer.Clone())
	}
	actual := make([]apicontract.PartitionObservation, 0, len(topology.Partitions))
	for _, definition := range topology.Partitions {
		observation, ok := r.publicPartitionObservation(ctx, definition, topology.Nodes, topology.Definition.LifecycleEpoch)
		if ok {
			actual = append(actual, observation)
		}
	}
	response, err := apicontract.DescribeQueue(cluster, topology.Definition, topology.Partitions, nodes,
		r.publicMetaObservation(proof), actual)
	if err != nil {
		return nil, status.Error(codes.Internal, "internal service error")
	}
	return response, nil
}

// publicPartitionObservation 仅发布本机runner的实际Raft快照，不将局部状态扩展为全局判断。
func (r *Runtime) publicPartitionObservation(ctx context.Context, definition meta.PartitionDefinition, nodes []meta.NodeRecord, lifecycle uint64) (apicontract.PartitionObservation, bool) {
	group := r.groupForQueuePart(definition.QueueUID, definition.UID)
	if group == nil || group.plan.scope.OwnerGroupUID != definition.OwnerGroupUID {
		return apicontract.PartitionObservation{}, false
	}
	state := group.runner.Status()
	if !state.Enabled || state.Fault != "" || state.Term == 0 || state.Applied == 0 || state.Commit < state.Applied || state.ResourceBlocked || len(state.ConfState.Voters) == 0 {
		return apicontract.PartitionObservation{}, false
	}
	routing := &replicaMembershipRouting{bindings: group.plan.bindings, peers: group.plan.peers}
	var membershipPlan queue.ReplicaMembershipPlan
	if prepared := group.membershipRouting.Load(); prepared != nil {
		if prepared.plan.Validate() == nil {
			routing = prepared
			membershipPlan = prepared.plan
		}
	}
	if routing == nil {
		return apicontract.PartitionObservation{}, false
	}
	bindings, _, err := routing.forConfiguration(state.ConfState)
	if err != nil {
		return apicontract.PartitionObservation{}, false
	}
	if membershipPlan.Validate() == nil {
		facts, record, observeErr := group.runner.ObserveReplicaMembership(ctx, membershipPlan)
		if observeErr == nil {
			if record.Validate() != nil || record.Plan != membershipPlan || !reflect.DeepEqual(facts.ConfState, state.ConfState) || !publicConfStateMatchesMembership(facts.ConfState, record) || !publicDefinitionAtMembershipFloor(definition, lifecycle, record.Floor, record) {
				return apicontract.PartitionObservation{}, false
			}
		} else if len(state.ConfState.VotersOutgoing) != 0 || len(state.ConfState.LearnersNext) != 0 || len(state.ConfState.Learners) != 0 || state.ConfState.AutoLeave {
			return apicontract.PartitionObservation{}, false
		}
	} else if len(state.ConfState.VotersOutgoing) != 0 || len(state.ConfState.LearnersNext) != 0 || len(state.ConfState.Learners) != 0 || state.ConfState.AutoLeave {
		return apicontract.PartitionObservation{}, false
	}
	actualVoters, okVoters := publicReplicasForIDs(state.ConfState.Voters, bindings)
	actualOutgoing, okOutgoing := publicReplicasForIDs(state.ConfState.VotersOutgoing, bindings)
	actualLearners, okLearners := publicReplicasForIDs(state.ConfState.Learners, bindings)
	if !okVoters || !okOutgoing || !okLearners {
		return apicontract.PartitionObservation{}, false
	}
	allActual := append(append(append([]meta.ReplicaPlacement(nil), actualVoters...), actualOutgoing...), actualLearners...)
	localInConfig := false
	for _, replica := range allActual {
		if replica.NodeUID == r.options.NodeUID {
			localInConfig = true
		}
		var directory *meta.NodeRecord
		for i := range nodes {
			if nodes[i].UID == replica.NodeUID {
				directory = &nodes[i]
				break
			}
		}
		peer := publicPeerForReplica(replica.ReplicaID, routing)
		if directory == nil || directory.State != meta.NodeActive || peer.NodeUID != string(directory.UID) || peer.Endpoint != directory.Endpoints.Raft || peer.SAN != directory.Binding.SAN || peer.Fingerprint != directory.Binding.Fingerprint {
			return apicontract.PartitionObservation{}, false
		}
	}
	if !localInConfig {
		return apicontract.PartitionObservation{}, false
	}
	var localNode *meta.NodeRecord
	for i := range nodes {
		if nodes[i].UID == r.options.NodeUID {
			localNode = &nodes[i]
			break
		}
	}
	if localNode == nil || localNode.State != meta.NodeActive {
		return apicontract.PartitionObservation{}, false
	}
	projected := apicontract.PartitionObservation{PartitionUID: definition.UID, OwnerGroupUID: definition.OwnerGroupUID, PlacementEpoch: definition.PlacementEpoch,
		ActualVoters: actualVoters, ActualOutgoingVoters: actualOutgoing, ActualLearners: actualLearners, Observation: apicontract.Observation{OwnerGroupUID: definition.OwnerGroupUID, SourceNodeUID: r.options.NodeUID,
			Term: state.Term, Commit: state.Commit, Applied: state.Applied, Consistency: apiv1.Consistency_CONSISTENCY_EVENTUAL}}
	currentVoter := publicHasReplicaNode(actualVoters, r.options.NodeUID)
	outgoingVoter := publicHasReplicaNode(actualOutgoing, r.options.NodeUID)
	formallyPlaced := publicHasReplicaNode(definition.Replicas, r.options.NodeUID)
	if state.Leader && state.Ready && state.Enabled && state.Fault == "" && (currentVoter || outgoingVoter) && formallyPlaced && localNode.Endpoints.Client != "" && group.runner.PolicyReady() && r.dataTargetServing(definition, lifecycle) {
		projected.LeaderHint = &apiv1.LeaderHint{NodeUid: string(r.options.NodeUID), ClientEndpoint: localNode.Endpoints.Client, ObservedTerm: state.Term}
	}
	return projected, true
}

func publicHasReplicaNode(replicas []meta.ReplicaPlacement, node meta.NodeUID) bool {
	for _, replica := range replicas {
		if replica.NodeUID == node {
			return true
		}
	}
	return false
}

func publicReplicasForIDs(ids []uint64, bindings map[uint64]string) ([]meta.ReplicaPlacement, bool) {
	result := make([]meta.ReplicaPlacement, 0, len(ids))
	seen := make(map[uint64]struct{}, len(ids))
	for _, id := range ids {
		node, ok := bindings[id]
		if id == 0 || !ok {
			return nil, false
		}
		if _, duplicate := seen[id]; duplicate {
			return nil, false
		}
		seen[id] = struct{}{}
		result = append(result, meta.ReplicaPlacement{NodeUID: meta.NodeUID(node), ReplicaID: id})
	}
	return result, true
}

func publicPeerForReplica(id uint64, routing *replicaMembershipRouting) raftplane.Peer {
	if routing != nil {
		for _, peer := range routing.peers {
			for _, binding := range routing.bindings {
				if binding.ReplicaID == id && binding.NodeUID == peer.NodeUID {
					return peer
				}
			}
		}
	}
	return raftplane.Peer{}
}

func publicDefinitionAtMembershipFloor(definition meta.PartitionDefinition, lifecycle uint64, floor queue.ServiceTarget, record queue.ReplicaMembershipRecord) bool {
	targetDigest, err := meta.ServiceTargetPlacementDigest(definition)
	if err != nil {
		return false
	}
	target := queue.ServiceTarget{ClusterUID: floor.ClusterUID, MetaGroupUID: floor.MetaGroupUID, QueueUID: definition.QueueUID, PartitionUID: definition.UID, OwnerGroupUID: definition.OwnerGroupUID, LifecycleEpoch: lifecycle, PlacementEpoch: definition.PlacementEpoch, PlacementDigest: targetDigest}
	if target != floor {
		return false
	}
	formal := record.Plan.Source[:]
	if record.Phase == queue.ReplicaMembershipSwitched {
		formal = record.Plan.Target[:]
	}
	if len(definition.Replicas) != len(formal) {
		return false
	}
	for i, replica := range definition.Replicas {
		if formal[i].NodeUID != string(replica.NodeUID) || formal[i].ReplicaID != replica.ReplicaID {
			return false
		}
	}
	return true
}

func publicConfStateMatchesMembership(conf raftpb.ConfState, record queue.ReplicaMembershipRecord) bool {
	if record.Validate() != nil {
		return false
	}
	wantVoters := record.Plan.Source[:]
	var wantOutgoing, wantLearners []queue.ReplicaMember
	switch record.Phase {
	case queue.ReplicaMembershipPrepared:
	case queue.ReplicaMembershipLearner:
		wantLearners = []queue.ReplicaMember{{NodeUID: "", ReplicaID: record.Plan.NewReplicaID}}
	case queue.ReplicaMembershipJoint:
		wantVoters = record.Plan.Target[:]
		wantOutgoing = record.Plan.Source[:]
	case queue.ReplicaMembershipSwitched:
		wantVoters = record.Plan.Target[:]
	default:
		return false
	}
	return conf.AutoLeave == false && publicSameReplicaIDs(conf.Voters, wantVoters) && publicSameReplicaIDs(conf.VotersOutgoing, wantOutgoing) && publicSameReplicaIDs(conf.Learners, wantLearners) && len(conf.LearnersNext) == 0
}

func publicSameReplicaIDs(actual []uint64, expected []queue.ReplicaMember) bool {
	if len(actual) != len(expected) {
		return false
	}
	want := make(map[uint64]struct{}, len(expected))
	for _, member := range expected {
		want[member.ReplicaID] = struct{}{}
	}
	for _, id := range actual {
		if _, ok := want[id]; !ok {
			return false
		}
		delete(want, id)
	}
	return len(want) == 0
}

func (r *Runtime) publicPropose(ctx context.Context, session auth.Session, scope logcodec.Scope, target apicontract.Target, command queue.Command) (*apiv1.OperationResult, error) {
	proposal, err := r.ProposeAuthorized(ctx, session, scope, command)
	return r.publicProposalResult(ctx, proposal, err, target)
}

func (r *Runtime) publicProposalResult(ctx context.Context, proposal partition.Proposal, proposeErr error, target apicontract.Target) (*apiv1.OperationResult, error) {
	if proposal.Done == nil {
		switch {
		case errors.Is(proposeErr, partition.ErrUnknown):
			return unknownPublicResult(target, proposeErr)
		case errors.Is(proposeErr, partition.ErrMetadataUnavailable), errors.Is(proposeErr, ErrCreationProof):
			return publicMetadataUnavailableResult(target), nil
		case errors.Is(proposeErr, partition.ErrNotLeader):
			return publicNotLeaderResult(target), nil
		case proposeErr != nil:
			return nil, publicOwnerStatus(proposeErr)
		default:
			return nil, status.Error(codes.Internal, "internal service error")
		}
	}
	outcome, ok := waitPublicOutcome(ctx, proposal.Done)
	if !ok {
		result, _ := apicontract.UnknownAfterCall(target, ctx.Err())
		return result, nil
	}
	if outcome.Err != nil {
		result, _ := apicontract.UnknownAfterCall(target, outcome.Err)
		return result, nil
	}
	result, err := apicontract.MapQueueResult(target, outcome.Result)
	if err != nil {
		return nil, status.Error(codes.Internal, "internal service error")
	}
	return result, nil
}

func (r *Runtime) publicBatchPropose(ctx context.Context, session auth.Session, scope logcodec.Scope, target apicontract.Target, command queue.BatchCommand) ([]*apiv1.OperationResult, error) {
	proposal, err := r.ProposeBatchAuthorized(ctx, session, scope, command)
	return r.publicBatchProposalResults(ctx, proposal, err, target, publicBatchCount(command))
}

// publicBatchProposalResults 只有没有真实 completion 通道时才将错误解释为接纳前拒绝。
func (r *Runtime) publicBatchProposalResults(ctx context.Context, proposal partition.BatchProposal, proposeErr error, target apicontract.Target, count int) ([]*apiv1.OperationResult, error) {
	if proposal.Done != nil {
		return r.waitPublicBatch(ctx, proposal, target, count)
	}
	if errors.Is(proposeErr, partition.ErrUnknown) {
		return unknownPublicResults(target, count, proposeErr), nil
	}
	if errors.Is(proposeErr, partition.ErrMetadataUnavailable) || errors.Is(proposeErr, ErrCreationProof) {
		return publicMetadataUnavailableResults(target, count), nil
	}
	if errors.Is(proposeErr, partition.ErrNotLeader) {
		return publicNotLeaderResults(target, count), nil
	}
	if proposeErr != nil {
		return nil, publicOwnerStatus(proposeErr)
	}
	return nil, status.Error(codes.Internal, "internal service error")
}

func unknownPublicResult(target apicontract.Target, cause error) (*apiv1.OperationResult, error) {
	return apicontract.UnknownAfterCall(target, cause)
}

func unknownPublicResults(target apicontract.Target, count int, cause error) []*apiv1.OperationResult {
	unknown, _ := unknownPublicResult(target, cause)
	results := make([]*apiv1.OperationResult, count)
	for i := range results {
		results[i] = proto.Clone(unknown).(*apiv1.OperationResult)
	}
	return results
}

func publicNotLeaderResult(target apicontract.Target) *apiv1.OperationResult {
	return &apiv1.OperationResult{Code: apiv1.ResultCode_RESULT_CODE_NOT_LEADER, Target: &apiv1.QueueTarget{ClusterUid: string(target.ClusterUID), QueueUid: string(target.QueueUID), PartitionUid: string(target.PartitionUID), PlacementEpoch: target.PlacementEpoch}}
}

func publicMetadataUnavailableResult(target apicontract.Target) *apiv1.OperationResult {
	return &apiv1.OperationResult{Code: apiv1.ResultCode_RESULT_CODE_METADATA_UNAVAILABLE, Target: &apiv1.QueueTarget{ClusterUid: string(target.ClusterUID), QueueUid: string(target.QueueUID), PartitionUid: string(target.PartitionUID), PlacementEpoch: target.PlacementEpoch}}
}

func publicMetadataUnavailableResults(target apicontract.Target, count int) []*apiv1.OperationResult {
	results := make([]*apiv1.OperationResult, count)
	for i := range results {
		results[i] = publicMetadataUnavailableResult(target)
	}
	return results
}

func publicNotLeaderResults(target apicontract.Target, count int) []*apiv1.OperationResult {
	results := make([]*apiv1.OperationResult, count)
	for i := range results {
		results[i] = publicNotLeaderResult(target)
	}
	return results
}

// ProposeNACKBatchAuthorized 将有界 NACK 批次交给真实 owner 按任务冻结策略接纳。
func (r *Runtime) ProposeNACKBatchAuthorized(ctx context.Context, session auth.Session, scope logcodec.Scope, settlements []apicontract.Settlement) (partition.BatchProposal, error) {
	if err := r.externalReadyForUse(meta.AuthorityData); err != nil {
		return partition.BatchProposal{}, err
	}
	if len(settlements) == 0 || len(settlements) > apicontract.MaxBatchMessages {
		return partition.BatchProposal{}, partition.ErrNotAdmitted
	}
	first := settlements[0].Target()
	if first.QueueUID != scope.QueueUID || first.PartitionUID != scope.PartitionUID || string(first.ClusterUID) != scope.ClusterUID {
		return partition.BatchProposal{}, partition.ErrNotAdmitted
	}
	for _, settlement := range settlements {
		if settlement.Target() != first || settlement.Kind() != apicontract.SettlementNACKRetryable && settlement.Kind() != apicontract.SettlementNACKPermanent {
			return partition.BatchProposal{}, partition.ErrNotAdmitted
		}
	}
	done, opCtx, err := r.beginDataOperation(ctx)
	if err != nil {
		return partition.BatchProposal{}, err
	}
	group, err := r.dataGroup(scope)
	if err != nil {
		done()
		return partition.BatchProposal{}, err
	}
	if err = r.ensureDataGroupAuthority(opCtx, group); err != nil {
		done()
		return partition.BatchProposal{}, err
	}
	proposal, proposeErr := group.runner.ProposeNACKBatchAuthorized(opCtx, session, settlements)
	if proposal.Done == nil {
		done()
		return partition.BatchProposal{}, proposeErr
	}
	return forwardBatchProposal(done, proposal), proposeErr
}

// ProposeRenewBatchAuthorized 将续租交给 owner 使用Task冻结的租约策略接纳。
func (r *Runtime) ProposeRenewBatchAuthorized(ctx context.Context, session auth.Session, scope logcodec.Scope, settlements []apicontract.Settlement) (partition.BatchProposal, error) {
	if err := r.externalReadyForUse(meta.AuthorityData); err != nil {
		return partition.BatchProposal{}, err
	}
	if len(settlements) == 0 || len(settlements) > apicontract.MaxBatchMessages {
		return partition.BatchProposal{}, partition.ErrNotAdmitted
	}
	first := settlements[0].Target()
	if first.QueueUID != scope.QueueUID || first.PartitionUID != scope.PartitionUID || string(first.ClusterUID) != scope.ClusterUID {
		return partition.BatchProposal{}, partition.ErrNotAdmitted
	}
	for _, settlement := range settlements {
		if settlement.Target() != first || settlement.Kind() != apicontract.SettlementRenew {
			return partition.BatchProposal{}, partition.ErrNotAdmitted
		}
	}
	done, opCtx, err := r.beginDataOperation(ctx)
	if err != nil {
		return partition.BatchProposal{}, err
	}
	group, err := r.dataGroup(scope)
	if err != nil {
		done()
		return partition.BatchProposal{}, err
	}
	if err = r.ensureDataGroupAuthority(opCtx, group); err != nil {
		done()
		return partition.BatchProposal{}, err
	}
	proposal, proposeErr := group.runner.ProposeRenewBatchAuthorized(opCtx, session, settlements)
	if proposal.Done == nil {
		done()
		return partition.BatchProposal{}, proposeErr
	}
	return forwardBatchProposal(done, proposal), proposeErr
}

func (r *Runtime) waitPublicBatch(ctx context.Context, proposal partition.BatchProposal, target apicontract.Target, expected int) ([]*apiv1.OperationResult, error) {
	select {
	case outcome, ok := <-proposal.Done:
		if !ok || outcome.Err != nil {
			unknown, _ := apicontract.UnknownAfterCall(target, outcome.Err)
			results := make([]*apiv1.OperationResult, expected)
			for i := range results {
				results[i] = proto.Clone(unknown).(*apiv1.OperationResult)
			}
			return results, nil
		}
		if len(outcome.Result.Items) != expected {
			return nil, status.Error(codes.Internal, "internal service error")
		}
		results := make([]*apiv1.OperationResult, len(outcome.Result.Items))
		for i, result := range outcome.Result.Items {
			mapped, mapErr := apicontract.MapQueueResult(target, result)
			if mapErr != nil {
				return nil, status.Error(codes.Internal, "internal service error")
			}
			results[i] = mapped
		}
		return results, nil
	case <-ctx.Done():
		unknown, _ := apicontract.UnknownAfterCall(target, ctx.Err())
		results := make([]*apiv1.OperationResult, expected)
		for i := range results {
			results[i] = proto.Clone(unknown).(*apiv1.OperationResult)
		}
		return results, nil
	}
}

func waitPublicOutcome(ctx context.Context, done <-chan partition.Outcome) (partition.Outcome, bool) {
	select {
	case outcome, ok := <-done:
		return outcome, ok
	case <-ctx.Done():
		return partition.Outcome{}, false
	}
}

func (r *Runtime) queryObservation(proof partition.DataReadProof) apicontract.QueryObservation {
	consistency := proof.Consistency
	return apicontract.QueryObservation{OwnerGroupUID: proof.Scope.OwnerGroupUID, SourceNodeUID: string(r.options.NodeUID), ObservedTerm: proof.ObservedTerm,
		CommitIndex: proof.CommitIndex, AppliedIndex: proof.AppliedIndex, ReadIndex: proof.ReadIndex, Consistency: consistency}
}

func publicBatchCount(command queue.BatchCommand) int {
	switch command.Kind {
	case queue.CmdPublishBatch:
		if command.Publish != nil {
			return len(command.Publish.Envelopes)
		}
	case queue.CmdACKBatch:
		if command.ACK != nil {
			return len(command.ACK.Items)
		}
	case queue.CmdRenewBatch:
		if command.Renew != nil {
			return len(command.Renew.Items)
		}
	case queue.CmdNACKBatch:
		if command.NACK != nil {
			return len(command.NACK.Items)
		}
	}
	return 0
}

func publicScope(target apicontract.Target, owner queue.OwnerGroupUID) logcodec.Scope {
	return logcodec.Scope{ClusterUID: string(target.ClusterUID), QueueUID: target.QueueUID, PartitionUID: target.PartitionUID, OwnerGroupUID: owner}
}

func contractStatus(err error) error {
	switch {
	case errors.Is(err, apicontract.ErrInvalidArgument):
		return status.Error(codes.InvalidArgument, "invalid request")
	case errors.Is(err, apicontract.ErrBudgetExceeded):
		return status.Error(codes.ResourceExhausted, "resource exhausted")
	default:
		return status.Error(codes.InvalidArgument, "invalid request")
	}
}

func publicOwnerStatus(err error) error {
	switch {
	case errors.Is(err, partition.ErrUnknown):
		return status.Error(codes.Unavailable, "service outcome unavailable")
	case errors.Is(err, auth.ErrUnauthenticated):
		return status.Error(codes.Unauthenticated, "unauthenticated")
	case errors.Is(err, auth.ErrPermissionDenied):
		return status.Error(codes.PermissionDenied, "permission denied")
	case errors.Is(err, context.Canceled):
		return status.Error(codes.Canceled, "request canceled")
	case errors.Is(err, context.DeadlineExceeded):
		return status.Error(codes.DeadlineExceeded, "request deadline exceeded")
	case errors.Is(err, partition.ErrNotAdmitted), errors.Is(err, auth.ErrResourceLimit),
		errors.Is(err, partition.ErrClaimOverloaded), errors.Is(err, partition.ErrTooManyClaimWaiters), errors.Is(err, raftplane.ErrHandlerCapacity):
		return status.Error(codes.ResourceExhausted, "resource exhausted")
	case errors.Is(err, partition.ErrStopped), errors.Is(err, auth.ErrServiceSealed), errors.Is(err, ErrExternalNotReady),
		errors.Is(err, partition.ErrNotLeader), errors.Is(err, metaraft.ErrNotLeader), errors.Is(err, metaraft.ErrClosed), errors.Is(err, metaraft.ErrNotAdmitted):
		return status.Error(codes.Unavailable, "service unavailable")
	case errors.Is(err, partition.ErrNotReady), errors.Is(err, auth.ErrAuthorityUnavailable),
		errors.Is(err, raftplane.ErrQueueRouteUnavailable), retryablePublicMetaConnectionError(err):
		return status.Error(codes.Unavailable, "service unavailable")
	default:
		return status.Error(codes.Internal, "internal service error")
	}
}
