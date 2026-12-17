package client

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"github.com/dong123444/RivetMQ/internal/apicontract"
	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/publicapi"
	"github.com/dong123444/RivetMQ/internal/queue"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// 此替身只实现 publicapi.Backend 的 Owner/Meta 分派边界；它不是复制集、Raft
// owner 或真实 Meta。测试验证真实 TLS、publicapi、rpcclient 与 SDK 之间的 wire 链路。
type remoteTestState struct {
	follower, leader         remoteTestNode
	createQueueCalls         atomic.Int32
	followerCreateQueueCalls atomic.Int32
	leaderCreateQueueCalls   atomic.Int32
	credentialCalls          atomic.Int32
	followerCredentialCalls  atomic.Int32
	leaderCredentialCalls    atomic.Int32
	credentialByKey          sync.Map
	publishCalls             atomic.Int32
	publishUnknown           atomic.Bool
	publishMu                sync.Mutex
	publishSizes             []int
	publishedIDs             []string
	claimCalls               atomic.Int32
	claimWaitMS              atomic.Uint32
	claimRouteUnready        atomic.Bool
	claimRouteRecovery       atomic.Bool
	claimRouteReady          atomic.Bool
	claimScenarioOldCalls    atomic.Int32
	claimScenarioNewCalls    atomic.Int32
	claimScenarioAttempts    chan remoteClaimAttempt
	renewRequests            chan *apiv1.RenewRequest
	ackRequests              chan *apiv1.ACKRequest
	nackRequests             chan *apiv1.NACKRequest
	position                 atomic.Uint64
	createQueueNotLeader     atomic.Bool
	settlementMoved          atomic.Bool
	settlementMoveMethod     atomic.Value
	settlementAttempts       chan remoteSettlementAttempt
	discardCalls             atomic.Int32
	followerDiscardCalls     atomic.Int32
	leaderDiscardCalls       atomic.Int32
	discardGeneration        atomic.Uint64
	discardLifecycleEpoch    atomic.Uint64
	followerGetTaskCalls     atomic.Int32
	leaderGetTaskCalls       atomic.Int32
	queryRouteScenario       atomic.Int32
	queryRouteDescribeCalls  atomic.Int32
	queryRouteOldCalls       atomic.Int32
	queryRouteNewCalls       atomic.Int32
	queryRouteAttempts       chan remoteQueryAttempt
	queryRouteBadDescription atomic.Bool
	queryRouteDescribeTotal  atomic.Int32
	queryObservedTerm        atomic.Uint64
	queryCommitIndex         atomic.Uint64
	queryAppliedIndex        atomic.Uint64
	queryReadIndex           atomic.Uint64
	routeTransitionMethod    atomic.Value
	routeTransitionPhase     atomic.Int32
	routeTransitionDescribe  atomic.Int32
	routeTransitionTerm8     atomic.Int32
	routeTransitionNoHint    atomic.Int32
	routeTransitionStartedAt atomic.Pointer[time.Time]
	routeTransitionDelayNS   atomic.Int64
	routeTransitionFirstCode atomic.Int32
	routeTransitionFinalCode atomic.Int32
}

const (
	routeTransitionUnknown int32 = iota
	routeTransitionNotLeader
)

type remoteSettlementAttempt struct {
	nodeUID, method  string
	entry            *apiv1.EntryID
	generation       uint64
	rawToken         []byte
	expectedRevision uint64
}

type remoteClaimAttempt struct {
	nodeUID string
	entry   *apiv1.EntryID
}

type remoteQueryAttempt struct {
	nodeUID     string
	target      *apiv1.QueueTarget
	entry       *apiv1.EntryID
	consistency apiv1.Consistency
}

type remoteTestNode struct {
	nodeUID, clientEndpoint, adminEndpoint, httpEndpoint string
	clientListen, adminListen, httpListen                string
	server                                               *publicapi.Server
}

type remoteTestBackend struct {
	state   *remoteTestState
	nodeUID string
}

func (b *remoteTestBackend) AuthenticateAPIKeyForUse(raw string, use meta.AuthorityUse) (auth.Session, error) {
	if use != meta.AuthorityManagement && use != meta.AuthorityData {
		return auth.Session{}, auth.ErrPermissionDenied
	}
	return b.AuthenticateAPIKey(raw)
}

func (b *remoteTestBackend) AuthenticateAPIKey(raw string) (auth.Session, error) {
	if raw != "wire-test-api-key" {
		return auth.Session{}, auth.ErrUnauthenticated
	}
	return auth.Session{}, nil
}

func (b *remoteTestBackend) ClientRPC(_ context.Context, _ auth.Session, method string, request proto.Message) (proto.Message, error) {
	switch method {
	case apiv1.Client_PublishBatch_FullMethodName:
		if b.state.publishUnknown.Load() {
			b.state.publishCalls.Add(1)
			return nil, status.Error(codes.Unavailable, "test transport loss")
		}
		req := request.(*apiv1.PublishBatchRequest)
		b.state.publishCalls.Add(1)
		b.state.publishMu.Lock()
		b.state.publishSizes = append(b.state.publishSizes, len(req.GetItems()))
		results := make([]*apiv1.OperationResult, len(req.GetItems()))
		for i, item := range req.GetItems() {
			b.state.publishedIDs = append(b.state.publishedIDs, item.GetEnvelope().GetMessageId())
			position := &apiv1.Position{Index: b.state.position.Add(1)}
			wire := &apiv1.OperationResult{Code: apiv1.ResultCode_RESULT_CODE_APPLIED, Target: proto.Clone(item.GetTarget()).(*apiv1.QueueTarget), EntryId: &apiv1.EntryID{PartitionUid: item.GetTarget().GetPartitionUid(), Position: proto.Clone(position).(*apiv1.Position)}, AppliedPosition: position}
			validated, err := remoteNormalizeOperation(item.GetTarget(), wire)
			if err != nil {
				b.state.publishMu.Unlock()
				return nil, status.Error(codes.Internal, "invalid publish fixture")
			}
			results[i] = validated
		}
		b.state.publishMu.Unlock()
		return &apiv1.PublishBatchResponse{Results: results}, nil
	case apiv1.Client_Claim_FullMethodName:
		req := request.(*apiv1.ClaimRequest)
		b.state.claimWaitMS.Store(req.GetWaitTimeoutMs())
		if b.state.claimRouteRecovery.Load() {
			if b.nodeUID == b.state.leader.nodeUID {
				attempt := b.state.claimScenarioOldCalls.Add(1)
				b.state.recordClaimScenarioAttempt(remoteClaimAttempt{nodeUID: b.nodeUID})
				if attempt == 1 {
					// 替身表示原 Claim 已可能被接纳并租赁 Entry 1，但响应丢失。
					// 只切换后续 DescribeQueue，不将原 Delivery 返回给 SDK。
					b.state.claimRouteReady.Store(true)
				}
				return nil, status.Error(codes.Unavailable, "simulated claim response loss")
			}
			b.state.claimScenarioNewCalls.Add(1)
			entry := &apiv1.EntryID{PartitionUid: req.GetTarget().GetPartitionUid(), Position: &apiv1.Position{Index: 2}}
			b.state.recordClaimScenarioAttempt(remoteClaimAttempt{nodeUID: b.nodeUID, entry: proto.Clone(entry).(*apiv1.EntryID)})
			claimResult, err := remoteNormalizeOperation(req.GetTarget(), &apiv1.OperationResult{Code: apiv1.ResultCode_RESULT_CODE_APPLIED, Target: proto.Clone(req.GetTarget()).(*apiv1.QueueTarget), AppliedPosition: &apiv1.Position{Index: 2}})
			if err != nil {
				return nil, status.Error(codes.Internal, "invalid recovered claim fixture")
			}
			return &apiv1.ClaimResponse{Result: claimResult, Deliveries: []*apiv1.Delivery{{EntryId: proto.Clone(entry).(*apiv1.EntryID), Envelope: &apiv1.MessageEnvelope{MessageId: "known-after-unknown", Body: []byte("payload")}, Generation: 1, DeliveryCount: 1, RawToken: remoteBytes(0x42, 32), LeaseRevision: 1, LeaseDurationNanos: uint64(time.Minute)}}}, nil
		}
		claim := b.state.claimCalls.Add(1)
		if claim > 2 {
			result, err := remoteNormalizeOperation(req.GetTarget(), &apiv1.OperationResult{Code: apiv1.ResultCode_RESULT_CODE_EMPTY, Target: proto.Clone(req.GetTarget()).(*apiv1.QueueTarget)})
			if err != nil {
				return nil, status.Error(codes.Internal, "invalid empty claim fixture")
			}
			return &apiv1.ClaimResponse{Result: result}, nil
		}
		entry := &apiv1.EntryID{PartitionUid: req.GetTarget().GetPartitionUid(), Position: &apiv1.Position{Index: uint64(claim)}}
		claimResult, err := remoteNormalizeOperation(req.GetTarget(), &apiv1.OperationResult{Code: apiv1.ResultCode_RESULT_CODE_APPLIED, Target: proto.Clone(req.GetTarget()).(*apiv1.QueueTarget), AppliedPosition: &apiv1.Position{Index: uint64(claim)}})
		if err != nil {
			return nil, status.Error(codes.Internal, "invalid claim result fixture")
		}
		return &apiv1.ClaimResponse{
			Result:     claimResult,
			Deliveries: []*apiv1.Delivery{{EntryId: entry, Envelope: &apiv1.MessageEnvelope{MessageId: fmt.Sprintf("claimed-%d", claim), Body: []byte("payload")}, Generation: 1, DeliveryCount: 1, RawToken: remoteBytes(0x31, 32), LeaseRevision: 1, LeaseDurationNanos: uint64(time.Minute)}},
		}, nil
	case apiv1.Client_Renew_FullMethodName:
		req := proto.Clone(request).(*apiv1.RenewRequest)
		b.state.renewRequests <- req
		b.recordSettlement(method, req.GetEntryId(), req.GetGeneration(), req.GetRawToken(), req.GetExpectedRevision())
		switch b.startRouteTransition(method) {
		case routeTransitionUnknown:
			return nil, status.Error(codes.Unavailable, "settlement result unavailable")
		case routeTransitionNotLeader:
			result, err := remoteNormalizeOperation(req.GetTarget(), &apiv1.OperationResult{Code: apiv1.ResultCode_RESULT_CODE_NOT_LEADER, Target: proto.Clone(req.GetTarget()).(*apiv1.QueueTarget)})
			if err != nil {
				return nil, status.Error(codes.Internal, "invalid route-transition settlement fixture")
			}
			return &apiv1.RenewResponse{Result: result}, nil
		}
		if b.state.settlementMoved.Load() && b.nodeUID == b.state.leader.nodeUID && b.state.settlementMoveMethod.Load() == method {
			result, err := remoteNormalizeOperation(req.GetTarget(), &apiv1.OperationResult{Code: apiv1.ResultCode_RESULT_CODE_NOT_LEADER, Target: proto.Clone(req.GetTarget()).(*apiv1.QueueTarget)})
			if err != nil {
				return nil, status.Error(codes.Internal, "invalid not-leader settlement fixture")
			}
			return &apiv1.RenewResponse{Result: result}, nil
		}
		result, err := deliveryOperation(req.GetTarget(), req.GetEntryId(), req.GetGeneration(), req.GetExpectedRevision()+1, uint64(time.Minute))
		if err != nil {
			return nil, status.Error(codes.Internal, "invalid renew result fixture")
		}
		return &apiv1.RenewResponse{Result: result}, nil
	case apiv1.Client_ACK_FullMethodName:
		req := proto.Clone(request).(*apiv1.ACKRequest)
		b.state.ackRequests <- req
		b.recordSettlement(method, req.GetEntryId(), req.GetGeneration(), req.GetRawToken(), 0)
		switch b.startRouteTransition(method) {
		case routeTransitionUnknown:
			return nil, status.Error(codes.Unavailable, "settlement result unavailable")
		case routeTransitionNotLeader:
			result, err := remoteNormalizeOperation(req.GetTarget(), &apiv1.OperationResult{Code: apiv1.ResultCode_RESULT_CODE_NOT_LEADER, Target: proto.Clone(req.GetTarget()).(*apiv1.QueueTarget)})
			if err != nil {
				return nil, status.Error(codes.Internal, "invalid route-transition settlement fixture")
			}
			return &apiv1.ACKResponse{Result: result}, nil
		}
		if b.state.settlementMoved.Load() && b.nodeUID == b.state.leader.nodeUID && b.state.settlementMoveMethod.Load() == method {
			result, err := remoteNormalizeOperation(req.GetTarget(), &apiv1.OperationResult{Code: apiv1.ResultCode_RESULT_CODE_NOT_LEADER, Target: proto.Clone(req.GetTarget()).(*apiv1.QueueTarget)})
			if err != nil {
				return nil, status.Error(codes.Internal, "invalid not-leader settlement fixture")
			}
			return &apiv1.ACKResponse{Result: result}, nil
		}
		if b.nodeUID == b.state.follower.nodeUID && b.state.routeTransitionPhase.Load() == 2 {
			if code := apiv1.ResultCode(b.state.routeTransitionFinalCode.Load()); code != apiv1.ResultCode_RESULT_CODE_UNSPECIFIED {
				result, err := remoteNormalizeOperation(req.GetTarget(), &apiv1.OperationResult{Code: code, Target: proto.Clone(req.GetTarget()).(*apiv1.QueueTarget)})
				if err != nil {
					return nil, status.Error(codes.Internal, "invalid final ACK rejection fixture")
				}
				return &apiv1.ACKResponse{Result: result}, nil
			}
		}
		result, err := deliveryOperation(req.GetTarget(), req.GetEntryId(), req.GetGeneration(), 0, 0)
		if err != nil {
			return nil, status.Error(codes.Internal, "invalid ACK result fixture")
		}
		return &apiv1.ACKResponse{Result: result}, nil
	case apiv1.Client_NACK_FullMethodName:
		req := proto.Clone(request).(*apiv1.NACKRequest)
		b.state.nackRequests <- req
		b.recordSettlement(method, req.GetEntryId(), req.GetGeneration(), req.GetRawToken(), req.GetExpectedRevision())
		switch b.startRouteTransition(method) {
		case routeTransitionUnknown:
			return nil, status.Error(codes.Unavailable, "settlement result unavailable")
		case routeTransitionNotLeader:
			result, err := remoteNormalizeOperation(req.GetTarget(), &apiv1.OperationResult{Code: apiv1.ResultCode_RESULT_CODE_NOT_LEADER, Target: proto.Clone(req.GetTarget()).(*apiv1.QueueTarget)})
			if err != nil {
				return nil, status.Error(codes.Internal, "invalid route-transition settlement fixture")
			}
			return &apiv1.NACKResponse{Result: result}, nil
		}
		if b.state.settlementMoved.Load() && b.nodeUID == b.state.leader.nodeUID && b.state.settlementMoveMethod.Load() == method {
			result, err := remoteNormalizeOperation(req.GetTarget(), &apiv1.OperationResult{Code: apiv1.ResultCode_RESULT_CODE_NOT_LEADER, Target: proto.Clone(req.GetTarget()).(*apiv1.QueueTarget)})
			if err != nil {
				return nil, status.Error(codes.Internal, "invalid not-leader settlement fixture")
			}
			return &apiv1.NACKResponse{Result: result}, nil
		}
		if b.nodeUID == b.state.follower.nodeUID && b.state.routeTransitionPhase.Load() == 2 {
			if code := apiv1.ResultCode(b.state.routeTransitionFinalCode.Load()); code != apiv1.ResultCode_RESULT_CODE_UNSPECIFIED {
				result, err := remoteNormalizeOperation(req.GetTarget(), &apiv1.OperationResult{Code: code, Target: proto.Clone(req.GetTarget()).(*apiv1.QueueTarget)})
				if err != nil {
					return nil, status.Error(codes.Internal, "invalid final NACK rejection fixture")
				}
				return &apiv1.NACKResponse{Result: result}, nil
			}
		}
		result, err := deliveryOperation(req.GetTarget(), req.GetEntryId(), req.GetGeneration(), 0, 0)
		if err != nil {
			return nil, status.Error(codes.Internal, "invalid NACK result fixture")
		}
		return &apiv1.NACKResponse{Result: result}, nil
	default:
		return nil, status.Error(codes.Unimplemented, "unused in this test")
	}
}

func (s *remoteTestState) recordClaimScenarioAttempt(attempt remoteClaimAttempt) {
	if s == nil || s.claimScenarioAttempts == nil {
		return
	}
	// 测试诊断不能阻塞 TLS backend；满时保留缓冲区中最早的调用事件。
	select {
	case s.claimScenarioAttempts <- attempt:
	default:
	}
}

func (b *remoteTestBackend) recordSettlement(method string, entry *apiv1.EntryID, generation uint64, token []byte, revision uint64) {
	if b.state.settlementAttempts == nil {
		return
	}
	b.state.settlementAttempts <- remoteSettlementAttempt{nodeUID: b.nodeUID, method: method, entry: proto.Clone(entry).(*apiv1.EntryID), generation: generation, rawToken: append([]byte(nil), token...), expectedRevision: revision}
}

func (b *remoteTestBackend) startRouteTransition(method string) int32 {
	if b.nodeUID != b.state.leader.nodeUID {
		return -1
	}
	configured, ok := b.state.routeTransitionMethod.Load().(string)
	if !ok || configured != method {
		return -1
	}
	if !b.state.routeTransitionPhase.CompareAndSwap(0, 1) {
		return -1
	}
	started := time.Now()
	b.state.routeTransitionStartedAt.Store(&started)
	return b.state.routeTransitionFirstCode.Load()
}

func (b *remoteTestBackend) AdminRPC(_ context.Context, _ auth.Session, method string, request proto.Message) (proto.Message, error) {
	switch method {
	case apiv1.Admin_DescribeCluster_FullMethodName:
		return b.describeCluster(), nil
	case apiv1.Admin_DescribeQueue_FullMethodName:
		response := b.describeQueue()
		b.state.queryRouteDescribeTotal.Add(1)
		if b.state.queryRouteBadDescription.Load() && len(response.GetPartitions()) == 1 {
			response.GetPartitions()[0].GetObservation().AppliedIndex = 0
		}
		if b.state.queryRouteScenario.Load() == 2 && b.state.queryRouteDescribeCalls.Add(1) >= 2 {
			b.state.queryRouteScenario.CompareAndSwap(2, 3)
		}
		if b.state.routeTransitionPhase.Load() == 1 {
			if len(response.GetPartitions()) == 1 && response.GetPartitions()[0].GetObservation().GetObservedTerm() == 8 {
				b.state.routeTransitionTerm8.Add(1)
			}
			if len(response.GetPartitions()) == 1 && response.GetPartitions()[0].GetLeaderHint() == nil {
				b.state.routeTransitionNoHint.Add(1)
			}
			seen := b.state.routeTransitionDescribe.Add(1)
			delay := time.Duration(b.state.routeTransitionDelayNS.Load())
			started := b.state.routeTransitionStartedAt.Load()
			if started != nil && ((delay == 0 && seen >= 2) || (delay > 0 && time.Since(*started) >= delay)) {
				// 先构造本次无 Ready 的真实 wire 响应，再切换后续描述结果。
				b.state.routeTransitionPhase.CompareAndSwap(1, 2)
			}
		}
		return response, nil
	case apiv1.Admin_CreateQueue_FullMethodName:
		if b.nodeUID == b.state.leader.nodeUID {
			b.state.leaderCreateQueueCalls.Add(1)
		} else {
			b.state.followerCreateQueueCalls.Add(1)
		}
		b.state.createQueueCalls.Add(1)
		req := request.(*apiv1.CreateQueueRequest)
		code := apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_APPLIED
		if b.state.createQueueNotLeader.CompareAndSwap(true, false) {
			code = apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_NOT_LEADER
		}
		return &apiv1.CreateQueueResponse{Result: b.adminResult(req.GetActionId(), code)}, nil
	case apiv1.Admin_CreateCredential_FullMethodName:
		if b.nodeUID == b.state.leader.nodeUID {
			b.state.leaderCredentialCalls.Add(1)
		} else {
			b.state.followerCredentialCalls.Add(1)
		}
		b.state.credentialCalls.Add(1)
		req := request.(*apiv1.CreateCredentialRequest)
		var count int32
		if raw, ok := b.state.credentialByKey.Load(req.GetKeyId()); ok {
			count = raw.(int32)
		}
		b.state.credentialByKey.Store(req.GetKeyId(), count+1)
		switch req.GetKeyId() {
		case "credential-first":
			return &apiv1.CreateCredentialResponse{Result: b.adminResult(req.GetActionId(), apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_APPLIED), KeyId: req.GetKeyId(), ApiKey: "one-time-secret-value"}, nil
		case "credential-already":
			return &apiv1.CreateCredentialResponse{Result: b.adminResult(req.GetActionId(), apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_ALREADY_APPLIED), KeyId: req.GetKeyId()}, nil
		default:
			return nil, status.Error(codes.Unavailable, "simulated unknown result")
		}
	case apiv1.Admin_Discard_FullMethodName:
		req := request.(*apiv1.EntryAdminRequest)
		b.state.discardCalls.Add(1)
		b.state.discardGeneration.Store(req.GetExpectedGeneration())
		b.state.discardLifecycleEpoch.Store(req.GetExpectedLifecycleEpoch())
		dataLeader := b.state.leader
		if b.state.settlementMoved.Load() {
			dataLeader = b.state.follower
		}
		if b.nodeUID == b.state.leader.nodeUID {
			b.state.leaderDiscardCalls.Add(1)
		} else {
			b.state.followerDiscardCalls.Add(1)
		}
		if b.nodeUID != dataLeader.nodeUID {
			return nil, status.Error(codes.FailedPrecondition, "entry admin request reached non-owner")
		}
		// APPLIED 是可持久化的审计回执，不要求带当前 leader hint 或 NodeUID。
		result := &apiv1.AdminOperationResult{Code: apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_APPLIED, ClusterUid: "wire-cluster", QueueUid: req.GetTarget().GetQueueUid(), OwnerGroupUid: "owner-group", ActionId: req.GetActionId(), AuditSequence: 2, AppliedPosition: &apiv1.Position{Index: 8}}
		return &apiv1.EntryAdminResponse{Result: result}, nil
	case apiv1.Admin_GetTask_FullMethodName:
		req := request.(*apiv1.GetTaskRequest)
		if phase := b.state.queryRouteScenario.Load(); phase != 0 {
			attempt := remoteQueryAttempt{nodeUID: b.nodeUID, target: proto.Clone(req.GetTarget()).(*apiv1.QueueTarget), entry: proto.Clone(req.GetEntryId()).(*apiv1.EntryID), consistency: req.GetConsistency()}
			if b.state.queryRouteAttempts != nil {
				select {
				case b.state.queryRouteAttempts <- attempt:
				default:
				}
			}
			if phase == 1 && b.nodeUID == b.state.leader.nodeUID {
				b.state.queryRouteOldCalls.Add(1)
				b.state.queryRouteScenario.CompareAndSwap(1, 2)
				return nil, status.Error(codes.Unavailable, "simulated first query transport failure")
			}
			if phase == 3 && b.nodeUID == b.state.follower.nodeUID {
				b.state.queryRouteNewCalls.Add(1)
			}
		}
		dataLeader := b.state.leader
		if b.state.settlementMoved.Load() {
			dataLeader = b.state.follower
		}
		if b.state.queryRouteScenario.Load() == 2 || b.state.queryRouteScenario.Load() == 3 {
			dataLeader = b.state.follower
		}
		if b.nodeUID == b.state.leader.nodeUID {
			b.state.leaderGetTaskCalls.Add(1)
		} else {
			b.state.followerGetTaskCalls.Add(1)
		}
		if b.nodeUID != dataLeader.nodeUID {
			return nil, status.Error(codes.FailedPrecondition, "task query reached non-owner")
		}
		entry := proto.Clone(req.GetEntryId()).(*apiv1.EntryID)
		term := uint64(7)
		if b.state.settlementMoved.Load() {
			term = 8
		}
		if observed := b.state.queryObservedTerm.Load(); observed != 0 {
			term = observed
		}
		if b.state.queryRouteScenario.Load() == 3 {
			term = 9
		}
		commit, applied, read := uint64(4), uint64(4), uint64(0)
		if req.GetConsistency() == apiv1.Consistency_CONSISTENCY_LINEARIZABLE {
			read = 4
		}
		if value := b.state.queryCommitIndex.Load(); value != 0 {
			commit = value
		}
		if value := b.state.queryAppliedIndex.Load(); value != 0 {
			applied = value
		}
		if value := b.state.queryReadIndex.Load(); value != 0 {
			read = value
		}
		return &apiv1.GetTaskResponse{Target: proto.Clone(req.GetTarget()).(*apiv1.QueueTarget), Observation: &apiv1.Observation{OwnerGroupUid: "owner-group", SourceNodeUid: dataLeader.nodeUID, ObservedTerm: term, CommitIndex: commit, AppliedIndex: applied, ReadIndex: read, Consistency: req.GetConsistency()}, Outcome: apiv1.QueryOutcome_QUERY_OUTCOME_OK, Task: &apiv1.TaskSummary{EntryId: entry, Metadata: &apiv1.MessageMetadata{MessageId: "remote-task"}, State: apiv1.TaskState_TASK_STATE_COMPLETED}}, nil
	default:
		return nil, status.Error(codes.Unimplemented, "unused in this test")
	}
}

func (b *remoteTestBackend) describeCluster() *apiv1.DescribeClusterResponse {
	return &apiv1.DescribeClusterResponse{
		ClusterUid: "wire-cluster", MetaGroupUid: "meta-group",
		Nodes: []*apiv1.NodeEndpoint{
			{NodeUid: b.state.follower.nodeUID, Client: b.state.follower.clientEndpoint, Admin: b.state.follower.adminEndpoint, DeclaredState: "ACTIVE", Revision: 1},
			{NodeUid: b.state.leader.nodeUID, Client: b.state.leader.clientEndpoint, Admin: b.state.leader.adminEndpoint, DeclaredState: "ACTIVE", Revision: 1},
		},
		Observation:       &apiv1.Observation{SourceNodeUid: b.nodeUID, MetaGroupUid: "meta-group", ObservedTerm: 11, CommitIndex: 1, AppliedIndex: 1, ReadIndex: 1, Consistency: apiv1.Consistency_CONSISTENCY_LINEARIZABLE},
		MetaLeaderNodeUid: b.state.leader.nodeUID, MetaLeaderAdminEndpoint: b.state.leader.adminEndpoint, MetaLeaderTerm: 12,
	}
}

func (b *remoteTestBackend) describeQueue() *apiv1.DescribeQueueResponse {
	owner := b.state.leader
	term := uint64(7)
	transitionPhase := b.state.routeTransitionPhase.Load()
	if b.state.settlementMoved.Load() {
		owner = b.state.follower
		term = 8
	}
	if transitionPhase > 0 {
		owner = b.state.follower
		term = 8
	}
	if b.state.claimRouteRecovery.Load() && b.state.claimRouteReady.Load() {
		owner = b.state.follower
		term = 8
	}
	if observed := b.state.queryObservedTerm.Load(); observed != 0 {
		term = observed
	}
	queryRoutePhase := b.state.queryRouteScenario.Load()
	if queryRoutePhase == 2 {
		owner = b.state.follower
		term = 8
	} else if queryRoutePhase == 3 {
		owner = b.state.follower
		term = 9
	}
	response := &apiv1.DescribeQueueResponse{
		ClusterUid: "wire-cluster", QueueUid: "wire-queue", Name: "wire-queue", DefinitionRevision: 3, LifecycleEpoch: 1, Rf: 1,
		Partitions: []*apiv1.PartitionDescription{{PartitionUid: "wire-partition", OwnerGroupUid: "owner-group", PlacementEpoch: 1, DesiredState: "ACTIVE", DesiredReplicas: []*apiv1.Replica{{NodeUid: owner.nodeUID, ReplicaId: 1}}, ActualVoters: []*apiv1.Replica{{NodeUid: owner.nodeUID, ReplicaId: 1}}, Observation: &apiv1.Observation{OwnerGroupUid: "owner-group", SourceNodeUid: owner.nodeUID, ObservedTerm: term, CommitIndex: 4, AppliedIndex: 4, Consistency: apiv1.Consistency_CONSISTENCY_EVENTUAL}, LeaderHint: &apiv1.LeaderHint{NodeUid: owner.nodeUID, ClientEndpoint: owner.clientEndpoint, ObservedTerm: term}, PartitionIndex: 0}},
		Nodes: []*apiv1.NodeEndpoint{
			{NodeUid: b.state.follower.nodeUID, Client: b.state.follower.clientEndpoint, Admin: b.state.follower.adminEndpoint, DeclaredState: "ACTIVE", Revision: 1},
			{NodeUid: b.state.leader.nodeUID, Client: b.state.leader.clientEndpoint, Admin: b.state.leader.adminEndpoint, DeclaredState: "ACTIVE", Revision: 1},
		},
		Observation: &apiv1.Observation{OwnerGroupUid: "owner-group", SourceNodeUid: b.nodeUID, ObservedTerm: 7, CommitIndex: 4, AppliedIndex: 4, ReadIndex: 4, Consistency: apiv1.Consistency_CONSISTENCY_LINEARIZABLE, MetaGroupUid: "meta-group"},
	}
	if transitionPhase == 1 || b.state.claimRouteUnready.Load() || queryRoutePhase == 2 {
		response.GetPartitions()[0].LeaderHint = nil
	}
	return response
}

func (b *remoteTestBackend) adminResult(action string, code apiv1.AdminOperationCode) *apiv1.AdminOperationResult {
	result := &apiv1.AdminOperationResult{Code: code, ClusterUid: "wire-cluster", OwnerGroupUid: "meta-group", ActionId: action, ObservedTerm: 12}
	if code == apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_APPLIED || code == apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_ALREADY_APPLIED {
		result.AuditSequence = 1
		result.AppliedPosition = &apiv1.Position{Index: 1}
		result.LeaderAdminEndpoint = b.state.leader.adminEndpoint
		result.LeaderNodeUid = b.state.leader.nodeUID
	}
	return result
}

func deliveryOperation(target *apiv1.QueueTarget, entry *apiv1.EntryID, generation, revision, leaseNanos uint64) (*apiv1.OperationResult, error) {
	position := &apiv1.Position{Index: entry.GetPosition().GetIndex() + 100, Ordinal: entry.GetPosition().GetOrdinal()}
	wire := &apiv1.OperationResult{Code: apiv1.ResultCode_RESULT_CODE_APPLIED, Target: proto.Clone(target).(*apiv1.QueueTarget), EntryId: proto.Clone(entry).(*apiv1.EntryID), Generation: generation, LeaseRevision: revision, LeaseDurationNanos: leaseNanos, AppliedPosition: position}
	return remoteNormalizeOperation(target, wire)
}

func remoteNormalizeOperation(target *apiv1.QueueTarget, wire *apiv1.OperationResult) (*apiv1.OperationResult, error) {
	expected := apicontract.Target{ClusterUID: meta.ClusterUID(target.GetClusterUid()), QueueUID: queue.QueueUID(target.GetQueueUid()), PartitionUID: queue.PartitionUID(target.GetPartitionUid()), PlacementEpoch: target.GetPlacementEpoch()}
	return apicontract.NormalizeOperationResult(expected, wire)
}

type remoteIntegration struct {
	client *Client
	state  *remoteTestState
}

func remoteBytes(value byte, count int) []byte {
	result := make([]byte, count)
	for i := range result {
		result[i] = value
	}
	return result
}

func newRemoteIntegration(t *testing.T) remoteIntegration {
	t.Helper()
	cert, roots := remoteIntegrationCertificate(t)
	state := &remoteTestState{renewRequests: make(chan *apiv1.RenewRequest, 16), ackRequests: make(chan *apiv1.ACKRequest, 16), nackRequests: make(chan *apiv1.NACKRequest, 16), settlementAttempts: make(chan remoteSettlementAttempt, 32), claimScenarioAttempts: make(chan remoteClaimAttempt, 32), queryRouteAttempts: make(chan remoteQueryAttempt, 8)}
	state.follower = startRemoteNode(t, cert, state, "node-follower")
	state.leader = startRemoteNode(t, cert, state, "node-leader")
	cfg := Config{Seeds: []Endpoint{{Admin: state.follower.adminEndpoint, Client: state.follower.clientEndpoint}, {Admin: state.leader.adminEndpoint, Client: state.leader.clientEndpoint}}, ClusterUID: "wire-cluster", APIKey: "wire-test-api-key", TLS: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS13}, MaxInflight: 8, ClaimSlots: 1, ExecutionSlots: 1, RPCTimeout: 3 * time.Second, DiscoveryTimeout: 2 * time.Second, ResolveTimeout: 2 * time.Second, Tracer: trace.NewNoopTracerProvider().Tracer("remote-integration-test")}
	c, err := New(cfg)
	if err != nil {
		t.Fatalf("SDK New: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if err := c.Close(ctx); err != nil {
			t.Errorf("SDK Close: %v", err)
		}
	})
	return remoteIntegration{client: c, state: state}
}

func remoteIntegrationCertificate(t *testing.T) (tls.Certificate, *x509.CertPool) {
	t.Helper()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	caTemplate := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "RivetMQ integration test CA"}, NotBefore: time.Now().Add(-time.Minute), NotAfter: time.Now().Add(time.Hour), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageCRLSign}
	caDER, err := x509.CreateCertificate(rand.Reader, caTemplate, caTemplate, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	ca, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatal(err)
	}
	leafKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	leafTemplate := &x509.Certificate{SerialNumber: big.NewInt(2), Subject: pkix.Name{CommonName: "RivetMQ loopback integration"}, NotBefore: time.Now().Add(-time.Minute), NotAfter: time.Now().Add(time.Hour), KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}, IPAddresses: []net.IP{net.ParseIP("127.0.0.1"), net.ParseIP("127.0.0.2"), net.ParseIP("127.0.0.3")}}
	leafDER, err := x509.CreateCertificate(rand.Reader, leafTemplate, ca, &leafKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(leafKey)
	if err != nil {
		t.Fatal(err)
	}
	certificate, err := tls.X509KeyPair(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: leafDER}), pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}))
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AddCert(ca)
	return certificate, roots
}

func startRemoteNode(t *testing.T, cert tls.Certificate, state *remoteTestState, nodeUID string) remoteTestNode {
	t.Helper()
	clientAddress := remoteFreeAddress(t, "127.0.0.1")
	adminAddress := remoteFreeAddress(t, "127.0.0.2")
	httpAddress := remoteFreeAddress(t, "127.0.0.3")
	endpoint := func(address string) string { return "https://" + address }
	node := remoteTestNode{nodeUID: nodeUID, clientListen: clientAddress, adminListen: adminAddress, httpListen: httpAddress, clientEndpoint: endpoint(clientAddress), adminEndpoint: endpoint(adminAddress), httpEndpoint: endpoint(httpAddress)}
	options := publicapi.Options{
		Client:  publicapi.ListenerOptions{ListenAddress: node.clientListen, AdvertiseEndpoint: node.clientEndpoint, TLS: &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS13}},
		Admin:   publicapi.ListenerOptions{ListenAddress: node.adminListen, AdvertiseEndpoint: node.adminEndpoint, TLS: &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS13}},
		HTTP:    publicapi.ListenerOptions{ListenAddress: node.httpListen, AdvertiseEndpoint: node.httpEndpoint, TLS: &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS13}},
		Backend: &remoteTestBackend{state: state, nodeUID: nodeUID},
	}
	server, err := publicapi.New(options)
	if err != nil {
		t.Fatalf("publicapi.New(%s): %v", nodeUID, err)
	}
	node.server = server
	if err := server.Start(context.Background()); err != nil {
		t.Fatalf("publicapi.Start(%s): %v", nodeUID, err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if err := server.Close(ctx); err != nil {
			t.Errorf("publicapi.Close(%s): %v", nodeUID, err)
		}
	})
	return node
}

func remoteFreeAddress(t *testing.T, host string) string {
	t.Helper()
	listener, err := net.Listen("tcp", net.JoinHostPort(host, "0"))
	if err != nil {
		t.Fatalf("reserve %s: %v", host, err)
	}
	address := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	return address
}

func TestRemoteIntegrationAdminUsesDiscoveredMetaLeaderAndCredentialSafety(t *testing.T) {
	integration := newRemoteIntegration(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	description, err := integration.client.Admin().DescribeCluster(ctx)
	if err != nil {
		t.Fatalf("DescribeCluster over TLS: %v", err)
	}
	if description.MetaLeaderAdminEndpoint != integration.state.leader.adminEndpoint || description.MetaLeaderNodeUID != "node-leader" {
		t.Fatalf("DescribeCluster did not return authoritative Meta leader: %+v", description)
	}
	integration.state.createQueueNotLeader.Store(true)
	result, err := integration.client.Admin().CreateQueue(ctx, CreateQueueInput{QueueUID: "new-queue", Name: "new-queue", RF: 1, DevSingleReplica: true, Partitions: []QueuePartitionPlan{{PartitionUID: "new-partition", OwnerGroupUID: "new-owner", Replicas: []ReplicaPlacement{{NodeUID: "node-leader", ReplicaID: 1}}}}, ActionID: "create-queue-once", Reason: "integration test"})
	if err != nil || result.Outcome != OutcomeKnownApplied {
		t.Fatalf("CreateQueue after verified NOT_LEADER refresh = %+v, %v", result, err)
	}
	if got := integration.state.followerCreateQueueCalls.Load(); got != 0 {
		t.Fatalf("CreateQueue went to follower seed %d times", got)
	}
	if got := integration.state.leaderCreateQueueCalls.Load(); got != 2 {
		t.Fatalf("want one verified NOT_LEADER and one refresh retry at leader, got %d calls", got)
	}

	created, err := integration.client.Admin().CreateCredential(ctx, CreateCredentialInput{KeyID: "credential-first", Principal: "integration", Roles: []string{"reader"}, ActionID: "credential-create-first", Reason: "integration test"})
	if err != nil || created.Result.Outcome != OutcomeKnownApplied {
		t.Fatalf("first CreateCredential = %+v, %v", created, err)
	}
	if got := created.RevealAPIKey(); got != "one-time-secret-value" {
		t.Fatalf("explicit secret reveal = %q", got)
	}
	for _, formatted := range []string{fmt.Sprint(created), fmt.Sprintf("%#v", created)} {
		if strings.Contains(formatted, "one-time-secret-value") {
			t.Fatalf("credential formatting leaked one-time secret: %s", formatted)
		}
	}
	wire, err := json.Marshal(created)
	if err != nil || strings.Contains(string(wire), "one-time-secret-value") {
		t.Fatalf("credential JSON leaked secret: %s, %v", wire, err)
	}

	already, err := integration.client.Admin().CreateCredential(ctx, CreateCredentialInput{KeyID: "credential-already", Principal: "integration", Roles: []string{"reader"}, ActionID: "credential-create-already", Reason: "integration test"})
	if err != nil || already.Result.Code != apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_ALREADY_APPLIED || already.RevealAPIKey() != "" {
		t.Fatalf("ALREADY must not reveal a secret: %+v, %v", already, err)
	}
	unknown, err := integration.client.Admin().CreateCredential(ctx, CreateCredentialInput{KeyID: "credential-unknown", Principal: "integration", Roles: []string{"reader"}, ActionID: "credential-create-unknown", Reason: "integration test"})
	if err == nil || unknown.Result.Outcome != OutcomeUnknown || unknown.RevealAPIKey() != "" {
		t.Fatalf("transport UNKNOWN must neither retry nor reveal secret: %+v, %v", unknown, err)
	}
	if got := integration.state.leaderCredentialCalls.Load(); got != 3 {
		t.Fatalf("credential action calls = %d, want exactly one per action including UNKNOWN", got)
	}
	if got := integration.state.followerCredentialCalls.Load(); got != 0 {
		t.Fatalf("credential write went to follower %d times", got)
	}
}

func TestRemoteIntegrationPublishBatchChunksAndUnknownIsNotRetried(t *testing.T) {
	integration := newRemoteIntegration(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	messages := make([]Message, 33)
	for i := range messages {
		messages[i] = Message{ID: fmt.Sprintf("wire-message-%02d", i), Body: []byte("body")}
	}
	items, err := integration.client.Producer().PublishBatch(ctx, QueueRef{UID: "wire-queue"}, messages)
	if err != nil {
		t.Fatalf("PublishBatch over TLS: %v", err)
	}
	if len(items) != len(messages) {
		t.Fatalf("result count = %d, want %d", len(items), len(messages))
	}
	for i, item := range items {
		if item.InputIndex != i || item.Result.Outcome != OutcomeKnownApplied {
			t.Fatalf("input ordinal %d lost in wire batches: %+v", i, item)
		}
	}
	integration.state.publishMu.Lock()
	sizes := append([]int(nil), integration.state.publishSizes...)
	ids := append([]string(nil), integration.state.publishedIDs...)
	integration.state.publishMu.Unlock()
	if len(sizes) != 2 || sizes[0] != 32 || sizes[1] != 1 {
		t.Fatalf("wire batch sizes = %v, want [32 1]", sizes)
	}
	if len(ids) != 33 {
		t.Fatalf("wire received %d message IDs, want 33", len(ids))
	}
	seen := make(map[string]int, len(ids))
	for _, id := range ids {
		seen[id]++
	}
	for _, message := range messages {
		if seen[message.ID] != 1 {
			t.Fatalf("message %q seen %d times on actual wire", message.ID, seen[message.ID])
		}
	}

	integration.state.publishUnknown.Store(true)
	before := integration.state.publishCalls.Load()
	unknown, err := integration.client.Producer().Publish(ctx, QueueRef{UID: "wire-queue"}, Message{ID: "wire-unknown"})
	if err == nil || unknown.Outcome != OutcomeUnknown {
		t.Fatalf("transport loss must yield UNKNOWN: %+v, %v", unknown, err)
	}
	if got := integration.state.publishCalls.Load() - before; got != 1 {
		t.Fatalf("UNKNOWN Publish was automatically retried %d times", got-1)
	}
}

func TestRemoteIntegrationClaimRenewAckNackUseTLSAndFrozenLeaseFence(t *testing.T) {
	integration := newRemoteIntegration(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	runDone := make(chan error, 1)
	consumer := integration.client.Consumer()
	go func() {
		runDone <- consumer.Run(ctx, QueueRef{UID: "wire-queue"}, func(handlerCtx context.Context, delivery *Delivery) error {
			switch delivery.Message().ID {
			case "claimed-1":
				request, ok := delivery.gate.beginRenew(delivery.leaseDuration, integration.client.config.ResolveTimeout, time.Now())
				if !ok || !delivery.resolveRenew(handlerCtx, request) {
					return errors.New("wire Renew did not confirm same fence")
				}
				if delivery.LeaseRevision() != 2 {
					return fmt.Errorf("Renew revision = %d, want 2", delivery.LeaseRevision())
				}
				result, err := delivery.Ack(handlerCtx)
				if err != nil || result.Outcome != OutcomeKnownApplied {
					return fmt.Errorf("wire ACK = %+v, %v", result, err)
				}
			case "claimed-2":
				result, err := delivery.Nack(handlerCtx, DispositionRetryable, "integration retry")
				if err != nil || result.Outcome != OutcomeKnownApplied {
					return fmt.Errorf("wire NACK = %+v, %v", result, err)
				}
				cancel()
			default:
				return fmt.Errorf("unexpected claim message %q", delivery.Message().ID)
			}
			return nil
		})
	}()
	select {
	case err := <-runDone:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Run returned %v after controlled cancellation", err)
		}
	case <-time.After(8 * time.Second):
		cancel()
		t.Fatal("Consumer.Run did not finish after ACK/NACK over TLS")
	}
	defer cancel()
	if got := integration.state.claimCalls.Load(); got < 2 {
		t.Fatalf("actual TLS Claim calls = %d, want at least 2", got)
	}
	if wait := integration.state.claimWaitMS.Load(); wait == 0 || time.Duration(wait)*time.Millisecond >= integration.client.config.RPCTimeout {
		t.Fatalf("wire Claim wait %dms must fit below total RPC timeout %s", wait, integration.client.config.RPCTimeout)
	}
	select {
	case renew := <-integration.state.renewRequests:
		if renew.GetExpectedRevision() != 1 || renew.GetGeneration() != 1 || string(renew.GetRawToken()) != string(remoteBytes(0x31, 32)) {
			t.Fatalf("Renew lost original fence/token: %+v", renew)
		}
	default:
		t.Fatal("no Renew crossed the public TLS listener")
	}
	select {
	case ack := <-integration.state.ackRequests:
		if ack.GetGeneration() != 1 || string(ack.GetRawToken()) != string(remoteBytes(0x31, 32)) {
			t.Fatalf("ACK lost original lease token: %+v", ack)
		}
	default:
		t.Fatal("no ACK crossed the public TLS listener")
	}
	select {
	case nack := <-integration.state.nackRequests:
		if nack.GetExpectedRevision() != 1 || nack.GetGeneration() != 1 || nack.GetDisposition() != apiv1.Disposition_DISPOSITION_RETRYABLE || nack.GetReason() != "integration retry" || string(nack.GetRawToken()) != string(remoteBytes(0x31, 32)) {
			t.Fatalf("NACK lost lease fence or disposition: %+v", nack)
		}
	default:
		t.Fatal("no NACK crossed the public TLS listener")
	}
}

func TestRemoteIntegrationACKRefreshesLeaderAndKeepsOriginalFence(t *testing.T) {
	integration := newRemoteIntegration(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	runDone := make(chan error, 1)
	consumer := integration.client.Consumer()
	var ackResult Result
	var ackErr error
	go func() {
		runDone <- consumer.Run(ctx, QueueRef{UID: "wire-queue"}, func(handlerCtx context.Context, delivery *Delivery) error {
			if delivery.Message().ID != "claimed-1" {
				return fmt.Errorf("unexpected delivery %q", delivery.Message().ID)
			}
			// 原路由已缓存到 node-leader；这次结算会先得到协议化 NOT_LEADER。
			integration.state.settlementMoveMethod.Store(apiv1.Client_ACK_FullMethodName)
			integration.state.settlementMoved.Store(true)
			ackResult, ackErr = delivery.Ack(handlerCtx)
			cancel()
			return nil
		})
	}()
	select {
	case err := <-runDone:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Consumer.Run stop = %v, want context.Canceled", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("同 fence ACK 未在五秒内从旧 leader 消解到新 leader")
	}
	if ackErr != nil || ackResult.Outcome != OutcomeKnownApplied {
		t.Fatalf("leader refresh 后 ACK 未知情应用: result=%+v err=%v", ackResult, ackErr)
	}
	var first, second remoteSettlementAttempt
	for i := 0; i < 2; i++ {
		select {
		case attempt := <-integration.state.settlementAttempts:
			if i == 0 {
				first = attempt
			} else {
				second = attempt
			}
		case <-time.After(2500 * time.Millisecond):
			t.Fatal("ACK 未在两个真实 TLS endpoint 上完成有限同 fence 消解")
		}
	}
	if first.method != apiv1.Client_ACK_FullMethodName || second.method != apiv1.Client_ACK_FullMethodName || first.nodeUID != integration.state.leader.nodeUID || second.nodeUID != integration.state.follower.nodeUID {
		t.Fatalf("ACK 没有沿旧 leader NOT_LEADER 刷新到新 leader: first=%+v second=%+v", first, second)
	}
	if !proto.Equal(first.entry, second.entry) || first.generation != second.generation || string(first.rawToken) != string(second.rawToken) {
		t.Fatalf("leader refresh 改变了原 Entry/generation/token fence: first=%+v second=%+v", first, second)
	}
}

func TestRemoteIntegrationRenewRefreshesLeaderAndKeepsOriginalFence(t *testing.T) {
	integration := newRemoteIntegration(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	runDone := make(chan error, 1)
	go func() {
		runDone <- integration.client.Consumer().Run(ctx, QueueRef{UID: "wire-queue"}, func(handlerCtx context.Context, delivery *Delivery) error {
			integration.state.settlementMoveMethod.Store(apiv1.Client_Renew_FullMethodName)
			integration.state.settlementMoved.Store(true)
			frozen, ok := delivery.gate.beginRenew(delivery.leaseDuration, integration.client.config.ResolveTimeout, time.Now())
			if !ok || !delivery.resolveRenew(handlerCtx, frozen) {
				return errors.New("Renew could not resolve the original fence after leader move")
			}
			result, err := delivery.Ack(handlerCtx)
			if err != nil || result.Outcome != OutcomeKnownApplied {
				return fmt.Errorf("ACK after Renew = %+v, %v", result, err)
			}
			cancel()
			return nil
		})
	}()
	select {
	case err := <-runDone:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Consumer.Run stop = %v, want context.Canceled", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("same-fence Renew did not refresh the leader within five seconds")
	}
	first, second := receiveSettlementPair(t, integration.state)
	if first.method != apiv1.Client_Renew_FullMethodName || second.method != apiv1.Client_Renew_FullMethodName || first.nodeUID != integration.state.leader.nodeUID || second.nodeUID != integration.state.follower.nodeUID {
		t.Fatalf("Renew did not move from old to new leader: first=%+v second=%+v", first, second)
	}
	assertSameRemoteFence(t, first, second)
	if first.expectedRevision != 1 || second.expectedRevision != 1 {
		t.Fatalf("Renew changed frozen expected revision: first=%d second=%d", first.expectedRevision, second.expectedRevision)
	}
	var renew1, renew2 *apiv1.RenewRequest
	select {
	case renew1 = <-integration.state.renewRequests:
	default:
		t.Fatal("missing first wire Renew")
	}
	select {
	case renew2 = <-integration.state.renewRequests:
	default:
		t.Fatal("missing refreshed wire Renew")
	}
	if !proto.Equal(renew1, renew2) {
		t.Fatalf("Renew refresh changed the complete frozen request: first=%+v second=%+v", renew1, renew2)
	}
}

func TestRemoteIntegrationNackRefreshesLeaderAndKeepsOriginalFence(t *testing.T) {
	integration := newRemoteIntegration(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	runDone := make(chan error, 1)
	go func() {
		runDone <- integration.client.Consumer().Run(ctx, QueueRef{UID: "wire-queue"}, func(handlerCtx context.Context, delivery *Delivery) error {
			integration.state.settlementMoveMethod.Store(apiv1.Client_NACK_FullMethodName)
			integration.state.settlementMoved.Store(true)
			result, err := delivery.Nack(handlerCtx, DispositionRetryable, "move during NACK")
			if err != nil || result.Outcome != OutcomeKnownApplied {
				return fmt.Errorf("NACK could not resolve the original fence after leader move: %+v, %v", result, err)
			}
			cancel()
			return nil
		})
	}()
	select {
	case err := <-runDone:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Consumer.Run stop = %v, want context.Canceled", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("same-fence NACK did not refresh the leader within five seconds")
	}
	first, second := receiveSettlementPair(t, integration.state)
	if first.method != apiv1.Client_NACK_FullMethodName || second.method != apiv1.Client_NACK_FullMethodName || first.nodeUID != integration.state.leader.nodeUID || second.nodeUID != integration.state.follower.nodeUID {
		t.Fatalf("NACK did not move from old to new leader: first=%+v second=%+v", first, second)
	}
	assertSameRemoteFence(t, first, second)
	if first.expectedRevision != 1 || second.expectedRevision != 1 {
		t.Fatalf("NACK changed frozen expected revision: first=%d second=%d", first.expectedRevision, second.expectedRevision)
	}
	var nack1, nack2 *apiv1.NACKRequest
	select {
	case nack1 = <-integration.state.nackRequests:
	default:
		t.Fatal("missing first wire NACK")
	}
	select {
	case nack2 = <-integration.state.nackRequests:
	default:
		t.Fatal("missing refreshed wire NACK")
	}
	if !proto.Equal(nack1, nack2) || nack1.GetDisposition() != apiv1.Disposition_DISPOSITION_RETRYABLE || nack1.GetReason() != "move during NACK" {
		t.Fatalf("NACK refresh changed frozen disposition/reason/fence: first=%+v second=%+v", nack1, nack2)
	}
}

func TestRemoteIntegrationSettlementRetriesAfterUnknownUntilRouteReady(t *testing.T) {
	for _, tc := range []struct {
		name        string
		method      string
		firstResult int32
	}{
		{name: "ACK/Unknown", method: apiv1.Client_ACK_FullMethodName, firstResult: routeTransitionUnknown},
		{name: "ACK/NotLeader", method: apiv1.Client_ACK_FullMethodName, firstResult: routeTransitionNotLeader},
		{name: "Renew/Unknown", method: apiv1.Client_Renew_FullMethodName, firstResult: routeTransitionUnknown},
		{name: "Renew/NotLeader", method: apiv1.Client_Renew_FullMethodName, firstResult: routeTransitionNotLeader},
		{name: "NACK/Unknown", method: apiv1.Client_NACK_FullMethodName, firstResult: routeTransitionUnknown},
		{name: "NACK/NotLeader", method: apiv1.Client_NACK_FullMethodName, firstResult: routeTransitionNotLeader},
	} {
		t.Run(tc.name, func(t *testing.T) {
			integration, delivery := newRouteTransitionDeliveryMode(t, tc.method, 0, tc.firstResult)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			started := time.Now()
			applied, _ := runRemoteTransitionSettlement(ctx, delivery, tc.method)
			if !applied {
				t.Fatalf("%s did not resolve as applied after the route became Ready", tc.name)
			}
			if elapsed := time.Since(started); elapsed > integration.client.config.ResolveTimeout {
				t.Fatalf("%s exceeded its original resolution budget", tc.name)
			}
			if integration.state.routeTransitionDescribe.Load() < 2 || integration.state.routeTransitionTerm8.Load() < 2 || integration.state.routeTransitionNoHint.Load() < 2 {
				t.Fatalf("%s did not receive two real term-8 not-Ready DescribeQueue responses", tc.name)
			}
			ready, err := integration.client.Admin().DescribeQueue(ctx, QueueRef{UID: "wire-queue"})
			if err != nil || len(ready.Partitions) != 1 || !ready.Partitions[0].Ready || ready.Partitions[0].LeaderNodeUID != integration.state.follower.nodeUID {
				t.Fatalf("%s did not end with the new Ready route: ready=%v err=%v", tc.name, len(ready.Partitions) == 1 && ready.Partitions[0].Ready, err)
			}
			first, second := receiveSettlementPair(t, integration.state)
			assertTransitionAttemptPair(t, first, second, tc.method, integration.state)
			assertTransitionRequestsEqual(t, integration.state, tc.method)
			if len(integration.state.settlementAttempts) != 0 {
				t.Fatalf("%s emitted more than two settlement wire requests", tc.name)
			}
		})
	}
}

func TestRemoteIntegrationSettlementDoesNotOutliveOriginalResolutionDeadline(t *testing.T) {
	for _, tc := range []struct {
		name        string
		method      string
		firstResult int32
	}{
		{name: "ACK/Unknown", method: apiv1.Client_ACK_FullMethodName, firstResult: routeTransitionUnknown},
		{name: "ACK/NotLeader", method: apiv1.Client_ACK_FullMethodName, firstResult: routeTransitionNotLeader},
		{name: "Renew/Unknown", method: apiv1.Client_Renew_FullMethodName, firstResult: routeTransitionUnknown},
		{name: "Renew/NotLeader", method: apiv1.Client_Renew_FullMethodName, firstResult: routeTransitionNotLeader},
		{name: "NACK/Unknown", method: apiv1.Client_NACK_FullMethodName, firstResult: routeTransitionUnknown},
		{name: "NACK/NotLeader", method: apiv1.Client_NACK_FullMethodName, firstResult: routeTransitionNotLeader},
	} {
		t.Run(tc.name, func(t *testing.T) {
			lateReady := 2150 * time.Millisecond
			integration, delivery := newRouteTransitionDeliveryMode(t, tc.method, lateReady, tc.firstResult)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			started := time.Now()
			applied, result := runRemoteTransitionSettlement(ctx, delivery, tc.method)
			elapsed := time.Since(started)
			if applied {
				t.Fatalf("%s applied despite the Ready route becoming available after the original deadline", tc.name)
			}
			if tc.method != apiv1.Client_Renew_FullMethodName {
				unknown := result.Outcome == OutcomeUnknown
				rejectedNotLeader := tc.firstResult == routeTransitionNotLeader && result.Outcome == OutcomeKnownRejected && result.Code == apiv1.ResultCode_RESULT_CODE_NOT_LEADER
				if !unknown && !rejectedNotLeader {
					t.Fatalf("%s did not return UNKNOWN or the original safe NOT_LEADER rejection", tc.name)
				}
			}
			if elapsed > integration.client.config.ResolveTimeout+350*time.Millisecond {
				t.Fatalf("%s did not preserve the original resolution deadline", tc.name)
			}
			// 等到迟到切主时刻，再真实读取两次描述，确认新路由已 Ready；
			// 操作应已以 UNKNOWN/false 收尾，不能因此重开消解期限。
			transitionStarted := integration.state.routeTransitionStartedAt.Load()
			if transitionStarted == nil {
				t.Fatal("fixture did not start the route transition after the original request")
			}
			if wait := time.Until(transitionStarted.Add(lateReady)); wait > 0 {
				time.Sleep(wait)
			}
			readCtx, readCancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer readCancel()
			_, err := integration.client.Admin().DescribeQueue(readCtx, QueueRef{UID: "wire-queue"})
			if err != nil {
				t.Fatalf("late route description failed: %v", err)
			}
			ready, err := integration.client.Admin().DescribeQueue(readCtx, QueueRef{UID: "wire-queue"})
			if err != nil || len(ready.Partitions) != 1 || !ready.Partitions[0].Ready || ready.Partitions[0].LeaderNodeUID != integration.state.follower.nodeUID {
				t.Fatalf("fixture did not expose the late Ready route: ready=%v err=%v", len(ready.Partitions) == 1 && ready.Partitions[0].Ready, err)
			}
			if got := len(integration.state.settlementAttempts); got != 1 {
				t.Fatalf("%s emitted %d settlement requests; want only the original dispatched request", tc.name, got)
			}
			attempt := <-integration.state.settlementAttempts
			if attempt.method != tc.method || attempt.nodeUID != integration.state.leader.nodeUID {
				t.Fatalf("%s original settlement did not go only to the cached old leader", tc.name)
			}
			if integration.state.routeTransitionPhase.Load() != 2 {
				t.Fatalf("%s did not reach the late Ready phase", tc.name)
			}
			if delivery.LeaseRevision() != 1 {
				t.Fatalf("%s changed the lease revision after its resolution deadline", tc.name)
			}
			assertSingleTransitionRequest(t, integration.state, delivery, tc.method)
		})
	}
}

func TestRemoteIntegrationSettlementUnknownThenRejectedRemainsUnknown(t *testing.T) {
	for _, tc := range []struct {
		name       string
		method     string
		rejectCode apiv1.ResultCode
	}{
		{name: "ACK/STALE_FENCE", method: apiv1.Client_ACK_FullMethodName, rejectCode: apiv1.ResultCode_RESULT_CODE_STALE_FENCE},
		{name: "NACK/CONFLICT", method: apiv1.Client_NACK_FullMethodName, rejectCode: apiv1.ResultCode_RESULT_CODE_CONFLICT},
	} {
		t.Run(tc.name, func(t *testing.T) {
			integration, delivery := newRouteTransitionDeliveryMode(t, tc.method, 0, routeTransitionUnknown)
			integration.state.routeTransitionFinalCode.Store(int32(tc.rejectCode))
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			applied, result := runRemoteTransitionSettlement(ctx, delivery, tc.method)
			if applied || result.Outcome != OutcomeUnknown {
				t.Fatalf("earlier UNKNOWN followed by %s must remain UNKNOWN, got outcome=%d code=%d", tc.rejectCode, result.Outcome, result.Code)
			}
			if integration.state.routeTransitionPhase.Load() != 2 || integration.state.routeTransitionDescribe.Load() < 2 || integration.state.routeTransitionTerm8.Load() < 2 || integration.state.routeTransitionNoHint.Load() < 2 {
				t.Fatal("fixture did not pass through the higher-term not-ready phase before the new Ready endpoint")
			}
			first, second := receiveSettlementPair(t, integration.state)
			assertTransitionAttemptPair(t, first, second, tc.method, integration.state)
			assertTransitionRequestsEqual(t, integration.state, tc.method)
			if first.nodeUID != integration.state.leader.nodeUID || second.nodeUID != integration.state.follower.nodeUID {
				t.Fatal("settlement did not use the old endpoint followed by the new endpoint")
			}
			if len(integration.state.settlementAttempts) != 0 {
				t.Fatal("settlement emitted an unexpected extra wire request")
			}
		})
	}
}

func newRouteTransitionDeliveryMode(t *testing.T, method string, readyDelay time.Duration, firstResult int32) (remoteIntegration, *Delivery) {
	t.Helper()
	integration := newRemoteIntegration(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	queueDescription, err := integration.client.Admin().DescribeQueue(ctx, QueueRef{UID: "wire-queue"})
	if err != nil || len(queueDescription.Partitions) != 1 || !queueDescription.Partitions[0].Ready || queueDescription.Partitions[0].LeaderNodeUID != integration.state.leader.nodeUID {
		t.Fatalf("initial route is not the expected Ready old leader: ready=%v err=%v", len(queueDescription.Partitions) == 1 && queueDescription.Partitions[0].Ready, err)
	}
	delivery, empty, err := integration.client.Consumer().claimOne(ctx, queueDescription, queueDescription.Partitions[0], 1)
	if err != nil || empty || delivery == nil {
		t.Fatalf("initial real TLS Claim did not return a delivery: empty=%v err=%v", empty, err)
	}
	integration.state.routeTransitionMethod.Store(method)
	integration.state.routeTransitionDelayNS.Store(int64(readyDelay))
	integration.state.routeTransitionFirstCode.Store(firstResult)
	return integration, delivery
}

func runRemoteTransitionSettlement(ctx context.Context, delivery *Delivery, method string) (bool, Result) {
	switch method {
	case apiv1.Client_ACK_FullMethodName:
		result, err := delivery.Ack(ctx)
		return err == nil && result.Outcome == OutcomeKnownApplied, result
	case apiv1.Client_Renew_FullMethodName:
		frozen, ok := delivery.gate.beginRenew(delivery.leaseDuration, delivery.client.config.ResolveTimeout, time.Now())
		return ok && delivery.resolveRenew(ctx, frozen), Result{Outcome: OutcomeUnknown}
	case apiv1.Client_NACK_FullMethodName:
		result, err := delivery.Nack(ctx, DispositionRetryable, "route transition retry")
		return err == nil && result.Outcome == OutcomeKnownApplied, result
	default:
		return false, Result{Outcome: OutcomeNotSent}
	}
}

func assertTransitionAttemptPair(t *testing.T, first, second remoteSettlementAttempt, method string, state *remoteTestState) {
	t.Helper()
	if first.method != method || second.method != method || first.nodeUID != state.leader.nodeUID || second.nodeUID != state.follower.nodeUID {
		t.Fatalf("%s did not use exactly old leader then Ready new leader", method)
	}
	if !proto.Equal(first.entry, second.entry) || first.generation != second.generation || !equalBytes(first.rawToken, second.rawToken) || first.expectedRevision != second.expectedRevision {
		t.Fatalf("%s changed its original settlement fence across the route transition", method)
	}
}

func assertTransitionRequestsEqual(t *testing.T, state *remoteTestState, method string) {
	t.Helper()
	switch method {
	case apiv1.Client_ACK_FullMethodName:
		first, second := <-state.ackRequests, <-state.ackRequests
		if !proto.Equal(first, second) || len(state.ackRequests) != 0 {
			t.Fatal("ACK wire request changed across the route transition")
		}
	case apiv1.Client_Renew_FullMethodName:
		first, second := <-state.renewRequests, <-state.renewRequests
		if !proto.Equal(first, second) || len(state.renewRequests) != 0 {
			t.Fatal("Renew wire request changed across the route transition")
		}
	case apiv1.Client_NACK_FullMethodName:
		first, second := <-state.nackRequests, <-state.nackRequests
		if !proto.Equal(first, second) || len(state.nackRequests) != 0 || first.GetExpectedRevision() != 1 || first.GetDisposition() != apiv1.Disposition_DISPOSITION_RETRYABLE || first.GetReason() != "route transition retry" {
			t.Fatal("NACK wire request changed its frozen fence, disposition, or reason")
		}
	}
}

func assertSingleTransitionRequest(t *testing.T, state *remoteTestState, delivery *Delivery, method string) {
	t.Helper()
	switch method {
	case apiv1.Client_ACK_FullMethodName:
		request := <-state.ackRequests
		if len(state.ackRequests) != 0 || !proto.Equal(request.GetEntryId(), entryProto(delivery.entry)) || request.GetGeneration() != delivery.generation || !equalBytes(request.GetRawToken(), delivery.token) {
			t.Fatal("ACK changed or repeated the original delivery fence")
		}
	case apiv1.Client_Renew_FullMethodName:
		request := <-state.renewRequests
		if len(state.renewRequests) != 0 || !proto.Equal(request.GetEntryId(), entryProto(delivery.entry)) || request.GetGeneration() != delivery.generation || request.GetExpectedRevision() != 1 || !equalBytes(request.GetRawToken(), delivery.token) {
			t.Fatal("Renew changed or repeated the original lease fence")
		}
	case apiv1.Client_NACK_FullMethodName:
		request := <-state.nackRequests
		if len(state.nackRequests) != 0 || !proto.Equal(request.GetEntryId(), entryProto(delivery.entry)) || request.GetGeneration() != delivery.generation || request.GetExpectedRevision() != 1 || !equalBytes(request.GetRawToken(), delivery.token) || request.GetDisposition() != apiv1.Disposition_DISPOSITION_RETRYABLE || request.GetReason() != "route transition retry" {
			t.Fatal("NACK changed or repeated the original lease fence")
		}
	}
}

func equalBytes(left, right []byte) bool {
	if len(left) != len(right) {
		return false
	}
	for i := range left {
		if left[i] != right[i] {
			return false
		}
	}
	return true
}

func TestRemoteIntegrationEntryAdminRoutesDataLeaderAndAllowsGenerationZero(t *testing.T) {
	integration := newRemoteIntegration(t)
	integration.state.settlementMoved.Store(true) // Data leader 是 follower，Meta leader 仍是 leader。
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	cluster, err := integration.client.Admin().DescribeCluster(ctx)
	if err != nil || cluster.MetaLeaderNodeUID != integration.state.leader.nodeUID {
		t.Fatalf("fixture未证明Meta leader仍是原节点: cluster=%+v err=%v", cluster, err)
	}
	description, err := integration.client.Admin().DescribeQueue(ctx, QueueRef{UID: "wire-queue"})
	if err != nil || description.LifecycleEpoch != 1 || len(description.Partitions) != 1 || description.Partitions[0].LeaderNodeUID != integration.state.follower.nodeUID || description.Partitions[0].LeaderAdminEndpoint != integration.state.follower.adminEndpoint {
		t.Fatalf("fixture未发现Data leader及真实lifecycle epoch: queue=%+v err=%v", description, err)
	}
	target := QueueTarget{ClusterUID: "wire-cluster", QueueUID: "wire-queue", PartitionUID: "wire-partition", PlacementEpoch: 1}
	entry := EntryID{PartitionUID: target.PartitionUID, Position: Position{Index: 5}}
	result, err := integration.client.Admin().Discard(ctx, EntryAdminInput{Target: target, Entry: entry, ExpectedGeneration: 0, ExpectedLifecycleEpoch: description.LifecycleEpoch, ActionID: "discard-generation-zero", Reason: "generation zero integration"})
	if err != nil || result.Outcome != OutcomeKnownApplied || result.Code != apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_APPLIED || result.OwnerGroupUID != "owner-group" || result.ActionID != "discard-generation-zero" || result.AuditSequence == 0 || result.AppliedPosition.Index == 0 {
		t.Fatalf("generation zero Discard 未由真实 Data owner 应用: result=%+v err=%v", result, err)
	}
	if got := integration.state.discardCalls.Load(); got != 1 || integration.state.followerDiscardCalls.Load() != 1 || integration.state.leaderDiscardCalls.Load() != 0 {
		t.Fatalf("Discard 未恰好一次直达 Data leader: total=%d follower=%d MetaLeader=%d", got, integration.state.followerDiscardCalls.Load(), integration.state.leaderDiscardCalls.Load())
	}
	if integration.state.discardGeneration.Load() != 0 || integration.state.discardLifecycleEpoch.Load() != 1 {
		t.Fatalf("Discard 改写了 generation/lifecycle CAS: generation=%d lifecycle=%d", integration.state.discardGeneration.Load(), integration.state.discardLifecycleEpoch.Load())
	}
}

func TestRemoteIntegrationGetTaskRoutesFromFollowerOnlySeedToDataLeader(t *testing.T) {
	integration := newRemoteIntegration(t)
	// 唯一 seed 是 Meta follower；DescribeQueue 返回的 Data leader 是另一节点。
	integration.client.config.Seeds = []Endpoint{{Admin: integration.state.follower.adminEndpoint, Client: integration.state.follower.clientEndpoint}}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	target := QueueTarget{ClusterUID: "wire-cluster", QueueUID: "wire-queue", PartitionUID: "wire-partition", PlacementEpoch: 1}
	entry := EntryID{PartitionUID: target.PartitionUID, Position: Position{Index: 5}}
	query, err := integration.client.Admin().GetTask(ctx, target, ConsistencyLinearizable, entry)
	if err != nil || query.Outcome != apiv1.QueryOutcome_QUERY_OUTCOME_OK || query.Task == nil || query.Task.Entry != entry || query.Task.State != apiv1.TaskState_TASK_STATE_COMPLETED {
		t.Fatalf("GetTask 未从 follower-only seed 路由到 Data leader: query=%+v err=%v", query, err)
	}
	if integration.state.followerGetTaskCalls.Load() != 0 || integration.state.leaderGetTaskCalls.Load() != 1 {
		t.Fatalf("GetTask未只访问发现出的 Data leader: follower=%d DataLeader=%d", integration.state.followerGetTaskCalls.Load(), integration.state.leaderGetTaskCalls.Load())
	}
}

func TestRemoteIntegrationGetTaskRefreshesMovedDataLeader(t *testing.T) {
	integration := newRemoteIntegration(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := integration.client.Admin().DescribeQueue(ctx, QueueRef{UID: "wire-queue"}); err != nil {
		t.Fatalf("initial Data route discovery failed: %v", err)
	}
	// 进程内缓存仍指向旧 Data leader；第一次 RPC 明确到达非 owner 后，查询刷新并重试一次。
	integration.state.settlementMoved.Store(true)
	target := QueueTarget{ClusterUID: "wire-cluster", QueueUID: "wire-queue", PartitionUID: "wire-partition", PlacementEpoch: 1}
	entry := EntryID{PartitionUID: target.PartitionUID, Position: Position{Index: 5}}
	query, err := integration.client.Admin().GetTask(ctx, target, ConsistencyLinearizable, entry)
	if err != nil || query.Outcome != apiv1.QueryOutcome_QUERY_OUTCOME_OK || query.Task == nil || query.Task.Entry != entry || query.Task.State != apiv1.TaskState_TASK_STATE_COMPLETED {
		t.Fatalf("moved Data leader query 未成功刷新: query=%+v err=%v", query, err)
	}
	if integration.state.leaderGetTaskCalls.Load() != 1 || integration.state.followerGetTaskCalls.Load() != 1 {
		t.Fatalf("查询没有在一次旧路由失败后仅访问新 Data leader: old=%d new=%d", integration.state.leaderGetTaskCalls.Load(), integration.state.followerGetTaskCalls.Load())
	}
}

func TestRemoteIntegrationGetTaskRefreshesCachedNotReadyRouteAfterIndependentFailure(t *testing.T) {
	integration := newRemoteIntegration(t)
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	target := QueueTarget{ClusterUID: "wire-cluster", QueueUID: "wire-queue", PartitionUID: "wire-partition", PlacementEpoch: 1}
	entry := EntryID{PartitionUID: target.PartitionUID, Position: Position{Index: 5}}

	initial, err := integration.client.Admin().DescribeQueue(ctx, QueueRef{UID: target.QueueUID})
	if err != nil || len(initial.Partitions) != 1 || !initial.Partitions[0].Ready || initial.Partitions[0].LeaderNodeUID != integration.state.leader.nodeUID {
		t.Fatalf("fixture没有预热真实旧Ready路由: route=%+v err=%v", initial.Partitions, err)
	}
	initialDescribeCalls := integration.state.queryRouteDescribeTotal.Load()
	initialAttempts := len(integration.state.queryRouteAttempts)
	integration.state.queryRouteScenario.Store(1)

	first, firstErr := integration.client.Admin().GetTask(ctx, target, ConsistencyLinearizable, entry)
	var unknown *OutcomeError
	if !errors.As(firstErr, &unknown) || unknown.Outcome != OutcomeUnknown || first.Task != nil {
		t.Errorf("首个已发查询的UNKNOWN证据被改写: query=%+v err=%v", first, firstErr)
	}
	if got := integration.state.queryRouteOldCalls.Load(); got != 1 || integration.state.queryRouteNewCalls.Load() != 0 {
		t.Fatalf("首个失败查询应仅到旧Data endpoint一次: old=%d new=%d", got, integration.state.queryRouteNewCalls.Load())
	}
	if got := integration.state.queryRouteDescribeTotal.Load() - initialDescribeCalls; got != 2 || integration.state.queryRouteScenario.Load() != 3 {
		t.Fatalf("首个失败查询没有通过两个合法not-ready观察完成一次有界刷新: describe=%d phase=%d", got, integration.state.queryRouteScenario.Load())
	}
	cache, err := integration.client.queueCache(target.QueueUID)
	if err != nil {
		t.Fatalf("获取测试客户端route cache失败: %v", err)
	}
	staged, ok := cache.Load()
	if !ok || len(staged.Partitions) != 1 || staged.Partitions[0].Ready || staged.Partitions[0].LeaderTerm != 8 {
		t.Fatalf("测试没有证明合法term 8无hint route被缓存: route=%+v found=%v", staged.Partitions, ok)
	}
	if len(integration.state.queryRouteAttempts) != initialAttempts+1 {
		t.Fatalf("首次UNKNOWN后存在意外GetTask自动重试: attempts=%d", len(integration.state.queryRouteAttempts)-initialAttempts)
	}
	firstAttempt := <-integration.state.queryRouteAttempts
	if firstAttempt.nodeUID != integration.state.leader.nodeUID || firstAttempt.target.GetQueueUid() != target.QueueUID || firstAttempt.target.GetPartitionUid() != target.PartitionUID || firstAttempt.target.GetPlacementEpoch() != target.PlacementEpoch || entryFromProto(firstAttempt.entry) != entry || firstAttempt.consistency != apiv1.Consistency_CONSISTENCY_LINEARIZABLE {
		t.Fatalf("首个GetTask wire身份/一致性不符: node=%s", firstAttempt.nodeUID)
	}

	// 后端在同一term的真实新owner上已Ready；下一次独立查询必须在同一Client内刷新NotReady cache。
	second, secondErr := integration.client.Admin().GetTask(ctx, target, ConsistencyLinearizable, entry)
	if secondErr != nil || second.Outcome != apiv1.QueryOutcome_QUERY_OUTCOME_OK || second.Task == nil || second.Task.Entry != entry || second.Task.State != apiv1.TaskState_TASK_STATE_COMPLETED {
		t.Fatalf("后续独立GetTask没有刷新缓存并路由至新Ready owner: query=%+v err=%v", second, secondErr)
	}
	if second.Observation.OwnerGroupUID != "owner-group" || second.Observation.SourceNodeUID != integration.state.follower.nodeUID || second.Observation.ObservedTerm != 9 || second.Observation.ReadIndex == 0 || second.Observation.AppliedIndex < second.Observation.ReadIndex {
		t.Fatalf("恢复查询未验证新owner的线性读取证明: observation=%+v", second.Observation)
	}
	if integration.state.queryRouteOldCalls.Load() != 1 || integration.state.queryRouteNewCalls.Load() != 1 {
		t.Fatalf("查询端点次数不符合独立查询合同: old=%d new=%d", integration.state.queryRouteOldCalls.Load(), integration.state.queryRouteNewCalls.Load())
	}
	secondAttempt := <-integration.state.queryRouteAttempts
	if secondAttempt.nodeUID != integration.state.follower.nodeUID || secondAttempt.target.GetQueueUid() != target.QueueUID || secondAttempt.target.GetPartitionUid() != target.PartitionUID || secondAttempt.target.GetPlacementEpoch() != target.PlacementEpoch || entryFromProto(secondAttempt.entry) != entry || secondAttempt.consistency != apiv1.Consistency_CONSISTENCY_LINEARIZABLE {
		t.Fatalf("恢复查询没有原样保持target/entry/consistency并访问新owner: node=%s", secondAttempt.nodeUID)
	}
	latest, ok := cache.Load()
	if !ok || len(latest.Partitions) != 1 || !latest.Partitions[0].Ready || latest.Partitions[0].LeaderNodeUID != integration.state.follower.nodeUID || latest.Partitions[0].LeaderTerm != 9 {
		t.Fatalf("route cache没有更新到新Ready owner: route=%+v found=%v", latest.Partitions, ok)
	}

}

func TestRemoteIntegrationGetTaskRejectsInvalidTargetAndDescriptionWithoutRefreshLoop(t *testing.T) {
	integration := newRemoteIntegration(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	target := QueueTarget{ClusterUID: "wire-cluster", QueueUID: "wire-queue", PartitionUID: "wire-partition", PlacementEpoch: 1}
	entry := EntryID{PartitionUID: target.PartitionUID, Position: Position{Index: 5}}
	if _, err := integration.client.Admin().DescribeQueue(ctx, QueueRef{UID: target.QueueUID}); err != nil {
		t.Fatalf("预热合法route失败: %v", err)
	}
	queryCallsBefore := integration.state.leaderGetTaskCalls.Load() + integration.state.followerGetTaskCalls.Load()
	describeCallsBefore := integration.state.queryRouteDescribeTotal.Load()
	for name, invalidTarget := range map[string]QueueTarget{
		"unknown-partition": {ClusterUID: target.ClusterUID, QueueUID: target.QueueUID, PartitionUID: "missing-partition", PlacementEpoch: target.PlacementEpoch},
		"wrong-placement":   {ClusterUID: target.ClusterUID, QueueUID: target.QueueUID, PartitionUID: target.PartitionUID, PlacementEpoch: target.PlacementEpoch + 1},
	} {
		if _, invalidErr := integration.client.Admin().GetTask(ctx, invalidTarget, ConsistencyLinearizable, entry); !errors.Is(invalidErr, ErrInvalidArgument) {
			t.Fatalf("%s没有保留InvalidArgument: %v", name, invalidErr)
		}
	}
	if got := integration.state.leaderGetTaskCalls.Load() + integration.state.followerGetTaskCalls.Load(); got != queryCallsBefore {
		t.Fatalf("静态非法target意外发出GetTask: before=%d after=%d", queryCallsBefore, got)
	}
	if got := integration.state.queryRouteDescribeTotal.Load(); got != describeCallsBefore {
		t.Fatalf("静态非法target触发重复发现: before=%d after=%d", describeCallsBefore, got)
	}

	// 损坏发现响应只尝试一次并保持InvalidArgument，不能进入循环刷新。
	integration.state.queryRouteBadDescription.Store(true)
	describeCallsBefore = integration.state.queryRouteDescribeTotal.Load()
	if _, badErr := integration.client.Admin().DescribeQueue(ctx, QueueRef{UID: target.QueueUID}); !errors.Is(badErr, ErrInvalidArgument) {
		t.Fatalf("损坏Queue description没有保留InvalidArgument: %v", badErr)
	}
	if got := integration.state.queryRouteDescribeTotal.Load() - describeCallsBefore; got != 1 {
		t.Fatalf("损坏description没有fail-fast: DescribeQueue RPC次数=%d", got)
	}
}

func TestRemoteIntegrationGetTaskAcceptsNewTermFromSameDataLeader(t *testing.T) {
	integration := newRemoteIntegration(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	initial, err := integration.client.Admin().DescribeQueue(ctx, QueueRef{UID: "wire-queue"})
	if err != nil || len(initial.Partitions) != 1 || initial.Partitions[0].LeaderNodeUID != integration.state.leader.nodeUID || initial.Partitions[0].LeaderTerm != 7 {
		t.Fatalf("initial route未固定到term 7的同一Data leader: route=%+v err=%v", initial.Partitions, err)
	}
	integration.state.queryObservedTerm.Store(8) // 同一节点重新当选；本地缓存仍是 term 7。
	target := QueueTarget{ClusterUID: "wire-cluster", QueueUID: "wire-queue", PartitionUID: "wire-partition", PlacementEpoch: 1}
	entry := EntryID{PartitionUID: target.PartitionUID, Position: Position{Index: 5}}
	query, err := integration.client.Admin().GetTask(ctx, target, ConsistencyLinearizable, entry)
	if err != nil || query.Outcome != apiv1.QueryOutcome_QUERY_OUTCOME_OK || query.Task == nil || query.Task.Entry != entry {
		t.Fatalf("同一Data leader的新term及有效线性proof被误判: query=%+v err=%v", query, err)
	}
	obs := query.Observation
	if obs.OwnerGroupUID != "owner-group" || obs.SourceNodeUID != integration.state.leader.nodeUID || obs.ObservedTerm != 8 || obs.Consistency != ConsistencyLinearizable || obs.CommitIndex < obs.ReadIndex || obs.AppliedIndex < obs.ReadIndex || obs.ReadIndex == 0 {
		t.Fatalf("测试未证明新term来自同一owner且read proof有效: observation=%+v", obs)
	}
}

func TestRemoteIntegrationGetTaskRejectsStaleTermOrInvalidReadProof(t *testing.T) {
	t.Run("stale-term", func(t *testing.T) {
		integration := newRemoteIntegration(t)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := integration.client.Admin().DescribeQueue(ctx, QueueRef{UID: "wire-queue"}); err != nil {
			t.Fatalf("initial route discovery failed: %v", err)
		}
		integration.state.queryObservedTerm.Store(6)
		target := QueueTarget{ClusterUID: "wire-cluster", QueueUID: "wire-queue", PartitionUID: "wire-partition", PlacementEpoch: 1}
		entry := EntryID{PartitionUID: target.PartitionUID, Position: Position{Index: 5}}
		query, err := integration.client.Admin().GetTask(ctx, target, ConsistencyLinearizable, entry)
		if err == nil || query.Outcome != apiv1.QueryOutcome_QUERY_OUTCOME_UNSPECIFIED || query.Task != nil {
			t.Fatalf("旧term proof被错误接受: query=%+v err=%v", query, err)
		}
	})
	t.Run("read-index-ahead-of-applied", func(t *testing.T) {
		integration := newRemoteIntegration(t)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := integration.client.Admin().DescribeQueue(ctx, QueueRef{UID: "wire-queue"}); err != nil {
			t.Fatalf("initial route discovery failed: %v", err)
		}
		integration.state.queryReadIndex.Store(5)
		integration.state.queryAppliedIndex.Store(4)
		target := QueueTarget{ClusterUID: "wire-cluster", QueueUID: "wire-queue", PartitionUID: "wire-partition", PlacementEpoch: 1}
		entry := EntryID{PartitionUID: target.PartitionUID, Position: Position{Index: 5}}
		query, err := integration.client.Admin().GetTask(ctx, target, ConsistencyLinearizable, entry)
		if err == nil || query.Outcome != apiv1.QueryOutcome_QUERY_OUTCOME_UNSPECIFIED || query.Task != nil {
			t.Fatalf("应用索引落后于read barrier的proof被错误接受: query=%+v err=%v", query, err)
		}
	})
}

func TestRemoteIntegrationProducerRefreshesCachedNotReadyRoute(t *testing.T) {
	integration := newRemoteIntegration(t)
	integration.state.claimRouteUnready.Store(true)
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	ref := QueueRef{UID: "wire-queue"}
	initial, err := integration.client.Admin().DescribeQueue(ctx, ref)
	if err != nil || len(initial.Partitions) != 1 || initial.Partitions[0].Ready {
		t.Fatalf("未能预热未就绪路由 %v", err)
	}
	integration.state.claimRouteUnready.Store(false)
	result, err := integration.client.Producer().Publish(ctx, ref, Message{ID: "publish-once"})
	if err != nil || result.Outcome != OutcomeKnownApplied || integration.state.publishCalls.Load() != 1 {
		t.Fatalf("恢复后应只发布一次，结果 %v，请求 %d，错误 %v", result.Outcome, integration.state.publishCalls.Load(), err)
	}
}

func TestRemoteIntegrationConsumerRefreshesCachedNotReadyRoute(t *testing.T) {
	integration := newRemoteIntegration(t)
	integration.state.claimRouteUnready.Store(true)
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	initial, err := integration.client.Admin().DescribeQueue(ctx, QueueRef{UID: "wire-queue"})
	if err != nil || len(initial.Partitions) != 1 || initial.Partitions[0].Ready {
		t.Fatalf("fixture did not prewarm an all-not-ready route: partitions=%d ready=%v err=%v", len(initial.Partitions), len(initial.Partitions) == 1 && initial.Partitions[0].Ready, err)
	}
	// 仅改变后端后续的实际发现视图；主测试不手动刷新 Consumer 缓存，由消费循环自行重新发现。
	integration.state.claimRouteUnready.Store(false)
	runCtx, stop := context.WithCancel(ctx)
	runDone := make(chan error, 1)
	consumer := integration.client.Consumer()
	var handled atomic.Int32
	go func() {
		runDone <- consumer.Run(runCtx, QueueRef{UID: "wire-queue"}, func(handlerCtx context.Context, delivery *Delivery) error {
			if delivery.Message().ID != "claimed-1" {
				return fmt.Errorf("unexpected known delivery %q", delivery.Message().ID)
			}
			result, ackErr := delivery.Ack(handlerCtx)
			if ackErr != nil || result.Outcome != OutcomeKnownApplied {
				return fmt.Errorf("ACK of known delivery failed: outcome=%d err=%v", result.Outcome, ackErr)
			}
			handled.Add(1)
			stop()
			return nil
		})
	}()
	select {
	case runErr := <-runDone:
		if !errors.Is(runErr, context.Canceled) {
			t.Fatalf("Consumer.Run returned %v after controlled cancellation", runErr)
		}
	case <-ctx.Done():
		stop()
		t.Fatal("Consumer did not refresh its cached not-ready route and process the known delivery")
	}
	if handled.Load() != 1 {
		t.Fatalf("known deliveries handled=%d, want exactly one", handled.Load())
	}
	if got := integration.state.ackRequests; len(got) != 1 {
		t.Fatalf("expected one ACK for the known delivery, got %d", len(got))
	}
}

func TestRemoteIntegrationConsumerRefreshesAfterUnknownClaimWithoutReplayingIt(t *testing.T) {
	integration := newRemoteIntegration(t)
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	initial, err := integration.client.Admin().DescribeQueue(ctx, QueueRef{UID: "wire-queue"})
	if err != nil || len(initial.Partitions) != 1 || !initial.Partitions[0].Ready || initial.Partitions[0].LeaderNodeUID != integration.state.leader.nodeUID {
		t.Fatalf("fixture did not prewarm the old Ready leader: partitions=%d ready=%v err=%v", len(initial.Partitions), len(initial.Partitions) == 1 && initial.Partitions[0].Ready, err)
	}
	integration.state.claimRouteRecovery.Store(true)
	runCtx, stop := context.WithCancel(ctx)
	runDone := make(chan error, 1)
	consumer := integration.client.Consumer()
	var handled atomic.Int32
	go func() {
		runDone <- consumer.Run(runCtx, QueueRef{UID: "wire-queue"}, func(handlerCtx context.Context, delivery *Delivery) error {
			if delivery.Message().ID != "known-after-unknown" || delivery.EntryID().Position.Index != 2 {
				return fmt.Errorf("unknown Claim delivery was recovered or unexpected entry was handled")
			}
			result, ackErr := delivery.Ack(handlerCtx)
			if ackErr != nil || result.Outcome != OutcomeKnownApplied {
				return fmt.Errorf("ACK of the new known delivery failed: outcome=%d err=%v", result.Outcome, ackErr)
			}
			handled.Add(1)
			stop()
			return nil
		})
	}()
	select {
	case runErr := <-runDone:
		if !errors.Is(runErr, context.Canceled) {
			t.Fatalf("Consumer.Run returned %v after controlled cancellation", runErr)
		}
	case <-ctx.Done():
		stop()
		t.Fatal("Consumer did not discover the new Ready route after the original Claim became UNKNOWN")
	}
	if handled.Load() != 1 {
		t.Fatalf("known deliveries handled=%d, want exactly one", handled.Load())
	}
	if got := integration.state.claimScenarioOldCalls.Load(); got != 1 {
		t.Fatalf("old endpoint received %d Claim calls; want only the original UNKNOWN attempt", got)
	}
	if got := integration.state.claimScenarioNewCalls.Load(); got < 1 {
		t.Fatal("no independent Claim reached the newly discovered endpoint")
	}
	first, second := <-integration.state.claimScenarioAttempts, <-integration.state.claimScenarioAttempts
	if first.nodeUID != integration.state.leader.nodeUID || first.entry != nil {
		t.Fatal("first Claim was not the single UNKNOWN attempt to the old endpoint")
	}
	if second.nodeUID != integration.state.follower.nodeUID || second.entry == nil || second.entry.GetPosition().GetIndex() != 2 {
		t.Fatal("next independent Claim did not reach the new endpoint and return only the known Entry")
	}
	select {
	case ack := <-integration.state.ackRequests:
		if ack.GetEntryId() == nil || ack.GetEntryId().GetPosition().GetIndex() != 2 {
			t.Fatal("ACK did not settle the known new Entry")
		}
	default:
		t.Fatal("the known delivery was not ACKed")
	}
}

func receiveSettlementPair(t *testing.T, state *remoteTestState) (remoteSettlementAttempt, remoteSettlementAttempt) {
	t.Helper()
	var pair [2]remoteSettlementAttempt
	for i := range pair {
		select {
		case pair[i] = <-state.settlementAttempts:
		case <-time.After(2500 * time.Millisecond):
			t.Fatal("settlement did not cross two real TLS endpoints")
		}
	}
	return pair[0], pair[1]
}

func assertSameRemoteFence(t *testing.T, first, second remoteSettlementAttempt) {
	t.Helper()
	if !proto.Equal(first.entry, second.entry) || first.generation != second.generation || string(first.rawToken) != string(second.rawToken) {
		t.Fatalf("route refresh changed the frozen delivery fence: first=%+v second=%+v", first, second)
	}
}
