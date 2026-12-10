package client

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"google.golang.org/grpc"
)

func TestOperationSDKExposesGetOperation(t *testing.T) {
	adminSDK := reflect.TypeOf((*Admin)(nil))
	if _, ok := adminSDK.MethodByName("GetOperation"); !ok {
		t.Fatal("Admin SDK 尚未暴露 GetOperation")
	}
}

func TestOperationGetUsesSameIDForReadOnlyRetry(t *testing.T) {
	stub := &operationSDKStub{}
	stub.get = func(call int, request *apiv1.GetOperationRequest) (*apiv1.GetOperationResponse, error) {
		if call == 1 {
			return nil, errors.New("response lost")
		}
		return operationResponse(request.GetOperationId()), nil
	}
	admin := operationAdmin(t, stub, 2)

	got, err := admin.GetOperation(context.Background(), "original-action")
	if err != nil {
		t.Fatalf("GetOperation: %v", err)
	}
	if len(stub.requests) != 2 || stub.requests[0] != "original-action" || stub.requests[1] != "original-action" {
		t.Fatalf("只读重试没有重复查询原 ID: %v", stub.requests)
	}
	if stub.mutations != 0 {
		t.Fatalf("查询触发了 mutation: %d", stub.mutations)
	}
	if got.Outcome != apiv1.QueryOutcome_QUERY_OUTCOME_OK || got.Operation == nil || got.Operation.OperationID != "original-action" {
		t.Fatalf("查询结果不完整: %+v", got)
	}
	if got.Operation.Source != "LEGACY_META_ACTION" || got.Operation.Execution != nil {
		t.Fatalf("legacy NOT_PROVIDED 映射错误: %+v", got.Operation)
	}
	if got.Operation.FirstResult.Outcome != OutcomeKnownApplied || got.Operation.FirstResult.AppliedPosition.Index != 4 {
		t.Fatalf("首次回执未保留: %+v", got.Operation.FirstResult)
	}
}

func TestOperationGetMapsPlannedAndNotFound(t *testing.T) {
	planned := operationResponse("replace-action")
	planned.Operation.ExecutionAvailability = apiv1.OperationExecutionAvailability_OPERATION_EXECUTION_AVAILABILITY_AVAILABLE
	planned.Operation.Execution = &apiv1.OperationExecution{Revision: 1, Phase: apiv1.OperationPhase_OPERATION_PHASE_PLANNED}
	planned.Operation.Kind = "BEGIN_REPLICA_REPLACEMENT"
	stub := &operationSDKStub{get: func(_ int, _ *apiv1.GetOperationRequest) (*apiv1.GetOperationResponse, error) { return planned, nil }}
	got, err := operationAdmin(t, stub, 1).GetOperation(context.Background(), "replace-action")
	if err != nil || got.Operation == nil || got.Operation.Execution == nil || got.Operation.Execution.Phase != "PLANNED" || got.Operation.Execution.Revision != 1 || got.Operation.Execution.Completed {
		t.Fatalf("PLANNED 执行视图映射错误: result=%+v err=%v", got, err)
	}

	notFound := operationResponse("missing-action")
	notFound.Outcome = apiv1.QueryOutcome_QUERY_OUTCOME_NOT_FOUND
	notFound.Operation = nil
	missingStub := &operationSDKStub{get: func(_ int, _ *apiv1.GetOperationRequest) (*apiv1.GetOperationResponse, error) { return notFound, nil }}
	missing, err := operationAdmin(t, missingStub, 1).GetOperation(context.Background(), "missing-action")
	if err != nil || missing.Outcome != apiv1.QueryOutcome_QUERY_OUTCOME_NOT_FOUND || missing.Operation != nil {
		t.Fatalf("NOT_FOUND 映射错误: result=%+v err=%v", missing, err)
	}
}

func TestOperationGetMapsControlEnrollmentWithoutMutation(t *testing.T) {
	stub := &operationSDKStub{get: func(_ int, request *apiv1.GetOperationRequest) (*apiv1.GetOperationResponse, error) {
		response := operationResponse(request.GetOperationId())
		response.Operation.Kind = "ENROLL_DATA_NODE"
		response.Operation.Source = apiv1.OperationSource_OPERATION_SOURCE_CONTROL_OPERATION
		response.Operation.FirstResult.NodeUid = "node-d"
		response.Operation.FirstResult.Revision = 1
		response.Operation.ExecutionAvailability = apiv1.OperationExecutionAvailability_OPERATION_EXECUTION_AVAILABILITY_AVAILABLE
		response.Operation.Execution = &apiv1.OperationExecution{Revision: 1, Phase: apiv1.OperationPhase_OPERATION_PHASE_ENROLLED}
		return response, nil
	}}
	got, err := operationAdmin(t, stub, 1).GetOperation(context.Background(), "enroll-action")
	if err != nil || got.Operation == nil || got.Operation.Source != "CONTROL_OPERATION" || got.Operation.Execution == nil || got.Operation.Execution.Phase != "ENROLLED" {
		t.Fatalf("登记 source/phase 没有按 wire 值映射：query=%+v err=%v", got, err)
	}
	if got.Operation.OperationID != "enroll-action" || len(stub.requests) != 1 || stub.requests[0] != "enroll-action" || stub.mutations != 0 {
		t.Fatalf("查询必须保留原 ID 且不触发提交：query=%+v requests=%v mutations=%d", got, stub.requests, stub.mutations)
	}
}

func TestCatalogSDKOperation(t *testing.T) {
	stub := &operationSDKStub{get: func(_ int, request *apiv1.GetOperationRequest) (*apiv1.GetOperationResponse, error) {
		response := operationResponse(request.GetOperationId())
		response.Operation.Kind = "ENABLE_CONTROL_CATALOG"
		return response, nil
	}}
	got, err := operationAdmin(t, stub, 1).GetOperation(context.Background(), "catalog-action")
	if err != nil || got.Operation == nil {
		t.Fatalf("查询目录回执失败：result=%+v err=%v", got, err)
	}
	if got.Operation.OperationID != "catalog-action" || got.Operation.Kind != "ENABLE_CONTROL_CATALOG" ||
		got.Operation.Source != "LEGACY_META_ACTION" || got.Operation.Execution != nil ||
		got.Operation.FirstResult.Outcome != OutcomeKnownApplied || got.Operation.FirstResult.AppliedPosition.Index != 4 {
		t.Fatalf("目录首次回执映射不完整：%+v", got.Operation)
	}
	if len(stub.requests) != 1 || stub.requests[0] != "catalog-action" || stub.mutations != 0 {
		t.Fatalf("查询不应修改或重提原操作：requests=%v mutations=%d", stub.requests, stub.mutations)
	}
}

func TestOperationGetRejectsInvalidProofAndScopeAsUnknown(t *testing.T) {
	tests := map[string]func(*apiv1.GetOperationResponse){
		"wrong_meta_group":   func(response *apiv1.GetOperationResponse) { response.MetaGroupUid = "other-meta" },
		"wrong_operation_id": func(response *apiv1.GetOperationResponse) { response.Operation.OperationId = "other-action" },
		"missing_proof":      func(response *apiv1.GetOperationResponse) { response.Observation = nil },
		"wrong_proof_scope":  func(response *apiv1.GetOperationResponse) { response.Observation.MetaGroupUid = "other-meta" },
		"late_first_result": func(response *apiv1.GetOperationResponse) {
			response.Operation.FirstResult.AppliedPosition.Index = response.Observation.AppliedIndex + 1
		},
		"unknown_outcome": func(response *apiv1.GetOperationResponse) { response.Outcome = apiv1.QueryOutcome(99) },
		"not_found_with_operation": func(response *apiv1.GetOperationResponse) {
			response.Outcome = apiv1.QueryOutcome_QUERY_OUTCOME_NOT_FOUND
		},
		"ok_without_operation": func(response *apiv1.GetOperationResponse) { response.Operation = nil },
		"unknown_source":       func(response *apiv1.GetOperationResponse) { response.Operation.Source = apiv1.OperationSource(99) },
		"unknown_availability": func(response *apiv1.GetOperationResponse) {
			response.Operation.ExecutionAvailability = apiv1.OperationExecutionAvailability(99)
		},
		"not_provided_with_execution": func(response *apiv1.GetOperationResponse) {
			response.Operation.Execution = &apiv1.OperationExecution{Revision: 1, Phase: apiv1.OperationPhase_OPERATION_PHASE_PLANNED}
		},
		"completed_planned": func(response *apiv1.GetOperationResponse) {
			response.Operation.ExecutionAvailability = apiv1.OperationExecutionAvailability_OPERATION_EXECUTION_AVAILABILITY_AVAILABLE
			response.Operation.Execution = &apiv1.OperationExecution{Revision: 1, Phase: apiv1.OperationPhase_OPERATION_PHASE_PLANNED, Completed: true}
		},
	}
	for name, mutate := range tests {
		t.Run(name, func(t *testing.T) {
			stub := &operationSDKStub{get: func(_ int, request *apiv1.GetOperationRequest) (*apiv1.GetOperationResponse, error) {
				response := operationResponse(request.GetOperationId())
				mutate(response)
				return response, nil
			}}
			got, err := operationAdmin(t, stub, 1).GetOperation(context.Background(), "original-action")
			var unknown *OutcomeError
			if !errors.As(err, &unknown) || unknown.Outcome != OutcomeUnknown || got.Operation != nil {
				t.Fatalf("损坏响应未折叠为 OutcomeUnknown: result=%+v err=%v", got, err)
			}
		})
	}
}

func TestOperationGetValidatesInputBeforeNetwork(t *testing.T) {
	stub := &operationSDKStub{}
	admin := operationAdmin(t, stub, 1)
	for _, operationID := range []string{"", " leading", "trailing ", "line\nfeed"} {
		if _, err := admin.GetOperation(context.Background(), operationID); !errors.Is(err, ErrInvalidArgument) {
			t.Errorf("ID %q 应在网络前拒绝，得到 %v", operationID, err)
		}
	}
	if _, err := admin.GetOperation(nil, "original-action"); !errors.Is(err, ErrInvalidArgument) {
		t.Errorf("nil context 应在网络前拒绝，得到 %v", err)
	}
	if len(stub.requests) != 0 || stub.mutations != 0 || stub.describeCalls != 0 {
		t.Fatalf("无效输入触发网络调用: requests=%v mutations=%d describe=%d", stub.requests, stub.mutations, stub.describeCalls)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := admin.GetOperation(ctx, "original-action"); err == nil {
		t.Fatal("已取消 context 不应获得查询结果")
	}
	if len(stub.requests) != 0 || stub.mutations != 0 {
		t.Fatalf("取消后的读取产生了查询或 mutation: requests=%v mutations=%d", stub.requests, stub.mutations)
	}
}

type operationSDKStub struct {
	apiv1.AdminClient
	get           func(int, *apiv1.GetOperationRequest) (*apiv1.GetOperationResponse, error)
	requests      []string
	describeCalls int
	mutations     int
}

func (s *operationSDKStub) DescribeCluster(ctx context.Context, _ *apiv1.DescribeClusterRequest, _ ...grpc.CallOption) (*apiv1.DescribeClusterResponse, error) {
	s.describeCalls++
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return &apiv1.DescribeClusterResponse{
		ClusterUid: "cluster-a", MetaGroupUid: "meta",
		Nodes:             []*apiv1.NodeEndpoint{{NodeUid: "observer", Admin: "https://node-a.example:8081", DeclaredState: "ACTIVE"}, {NodeUid: "leader", Admin: "https://node-a.example:8081", DeclaredState: "ACTIVE"}},
		Observation:       &apiv1.Observation{SourceNodeUid: "observer", MetaGroupUid: "meta", Consistency: apiv1.Consistency_CONSISTENCY_LINEARIZABLE},
		MetaLeaderNodeUid: "leader", MetaLeaderAdminEndpoint: "https://node-a.example:8081", MetaLeaderTerm: 9,
	}, nil
}

func (s *operationSDKStub) GetOperation(_ context.Context, request *apiv1.GetOperationRequest, _ ...grpc.CallOption) (*apiv1.GetOperationResponse, error) {
	s.requests = append(s.requests, request.GetOperationId())
	if s.get == nil {
		return nil, nil
	}
	return s.get(len(s.requests), request)
}

func (s *operationSDKStub) CreateQueue(context.Context, *apiv1.CreateQueueRequest, ...grpc.CallOption) (*apiv1.CreateQueueResponse, error) {
	s.mutations++
	return nil, nil
}

func operationAdmin(t *testing.T, stub *operationSDKStub, seedCount int) *Admin {
	t.Helper()
	seeds := make([]Endpoint, seedCount)
	for i := range seeds {
		seeds[i] = Endpoint{Admin: "https://seed-" + string(rune('a'+i)) + ".example:8081", Client: "https://seed-" + string(rune('a'+i)) + ".example:8080"}
	}
	cfg := Config{ClusterUID: "cluster-a", APIKey: "key", Seeds: seeds, MaxInflight: 4, ClaimSlots: 1, ExecutionSlots: 1, RPCTimeout: time.Second, DiscoveryTimeout: time.Second, ResolveTimeout: time.Second}
	return adminTestClient(cfg, stub).Admin()
}

func operationResponse(operationID string) *apiv1.GetOperationResponse {
	return &apiv1.GetOperationResponse{
		ClusterUid: "cluster-a", MetaGroupUid: "meta", OperationId: operationID,
		Observation: &apiv1.Observation{SourceNodeUid: "node-a", MetaGroupUid: "meta", ObservedTerm: 9, CommitIndex: 12, AppliedIndex: 11, ReadIndex: 10, Consistency: apiv1.Consistency_CONSISTENCY_LINEARIZABLE},
		Outcome:     apiv1.QueryOutcome_QUERY_OUTCOME_OK,
		Operation: &apiv1.OperationView{
			ClusterUid: "cluster-a", MetaGroupUid: "meta", OperationId: operationID, Kind: "CREATE_QUEUE",
			Source:                apiv1.OperationSource_OPERATION_SOURCE_LEGACY_META_ACTION,
			FirstResult:           &apiv1.AdminOperationResult{Code: apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_APPLIED, ClusterUid: "cluster-a", OwnerGroupUid: "meta", ActionId: operationID, AuditSequence: 1, AppliedPosition: &apiv1.Position{Index: 4}},
			ExecutionAvailability: apiv1.OperationExecutionAvailability_OPERATION_EXECUTION_AVAILABILITY_NOT_PROVIDED,
		},
	}
}
