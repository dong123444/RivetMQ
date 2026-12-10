package client

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestEnforcementRetirementsFromProtoKeepsIndependentOutcomes(t *testing.T) {
	const boot = "01000000000000000000000000000000"
	scope := &apiv1.MissingServiceScope{QueueUid: "q", PartitionUid: "p", OwnerGroupUid: "owner", LifecycleEpoch: 1, PlacementEpoch: 2}
	pending := &apiv1.EnforcementRetirement{NodeUid: "node", BootId: boot, ServiceEpoch: 4, Phase: "PENDING", MissingCount: 1, Missing: []*apiv1.MissingServiceScope{scope}}
	fenced := &apiv1.EnforcementRetirement{NodeUid: "node", BootId: boot, ServiceEpoch: 3, Phase: "FENCED", CompletedAt: &apiv1.Position{Index: 20}}
	stopped := &apiv1.EnforcementRetirement{NodeUid: "node", BootId: boot, ServiceEpoch: 2, Phase: "STOPPED"}
	wire := &apiv1.EnforcementRetirementDetails{Items: []*apiv1.EnforcementRetirement{pending, fenced, stopped}}
	status, ok := enforcementRetirementsFromProto(wire)
	if !ok || len(status.Items) != 3 || status.Items[0].Missing[0].PlacementEpoch != 2 || status.Items[1].CompletedAt.Index != 20 || status.Items[2].CompletedAt != nil {
		t.Fatalf("valid retirement progress was lost: %+v", status)
	}
	pending.MissingCount++
	if _, ok := enforcementRetirementsFromProto(wire); ok {
		t.Fatal("accepted a missing target without a truncated flag")
	}
	wire.Truncated = true
	if _, ok := enforcementRetirementsFromProto(wire); !ok {
		t.Fatal("rejected bounded partial retirement details")
	}
	fenced.BootId = strings.Repeat("1", 64)
	if _, ok := enforcementRetirementsFromProto(wire); ok {
		t.Fatal("accepted oversized service boot identity")
	}
}

func TestReadQueryDiagnosticRPCStageKeepsAttemptAndSanitizesCause(t *testing.T) {
	stub := &readQueryDiagnosticStub{}
	var calls atomic.Int32
	stub.lookup = func(context.Context, *apiv1.LookupMessageIDsRequest) (*apiv1.LookupMessageIDsResponse, error) {
		calls.Add(1)
		return nil, status.Error(codes.ResourceExhausted, "sensitive-readquery-marker")
	}
	stub.describeQueue = func(_ context.Context, request *apiv1.DescribeQueueRequest) (*apiv1.DescribeQueueResponse, error) {
		return readQueryDiagnosticQueueResponse(request), nil
	}
	c, target := readQueryDiagnosticRemoteClient(t, stub)
	_, err := c.Admin().LookupMessageIDs(context.Background(), target, ConsistencyLinearizable, "message-1", PageRequest{Limit: 1})
	if err == nil {
		t.Fatal("LookupMessageIDs error was nil")
	}
	var unknown *OutcomeError
	if !errors.As(err, &unknown) || unknown.Outcome != OutcomeUnknown {
		t.Fatalf("diagnostic must preserve OutcomeUnknown: %T %v", err, err)
	}
	for _, want := range []string{"stage=rpc", "code=ResourceExhausted", "previous_rpc=ResourceExhausted", "attempt=2", "operation outcome unknown"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("diagnostic %q missing %q", err, want)
		}
	}
	var rawStatus interface{ GRPCStatus() *status.Status }
	if strings.Contains(err.Error(), "sensitive-readquery-marker") || errors.As(err, &rawStatus) {
		t.Fatalf("raw status message/cause escaped diagnostic: %v", err)
	}
	if got := calls.Load(); got != 2 {
		t.Fatalf("RPC retry count changed: got %d want 2", got)
	}
}

func TestClusterDescriptionNodeAttributesValidationAndIsolation(t *testing.T) {
	base := func(attributes ...*apiv1.NodeAttributes) *apiv1.DescribeClusterResponse {
		nodes := []*apiv1.NodeEndpoint{
			{NodeUid: "observer", Admin: "127.0.0.1:1", DeclaredState: "ACTIVE"},
			{NodeUid: "leader", Admin: "127.0.0.1:2", DeclaredState: "ACTIVE"},
		}
		for i := range attributes {
			nodes[i].Attributes = attributes[i]
			nodes[i].Revision = 1
		}
		return &apiv1.DescribeClusterResponse{
			ClusterUid: "cluster-a", MetaGroupUid: "meta", Nodes: nodes,
			Observation:       &apiv1.Observation{SourceNodeUid: "observer", MetaGroupUid: "meta", Consistency: apiv1.Consistency_CONSISTENCY_LINEARIZABLE},
			MetaLeaderNodeUid: "leader", MetaLeaderAdminEndpoint: "127.0.0.1:2", MetaLeaderTerm: 1,
		}
	}

	t.Run("unknown remains nil and known values are independently allocated", func(t *testing.T) {
		resp := base(
			&apiv1.NodeAttributes{Controller: true, FaultDomain: "zone-a", Source: string(NodeAttributesInitialCatalog)},
			&apiv1.NodeAttributes{Data: true, FaultDomain: "", Source: string(NodeAttributesControlCatalog)},
		)
		got, _, err := clusterDescriptionFromProto(resp, "cluster-a")
		if err != nil {
			t.Fatalf("clusterDescriptionFromProto: %v", err)
		}
		if got.Nodes[0].Attributes == nil || got.Nodes[1].Attributes == nil || got.Nodes[0].Attributes == got.Nodes[1].Attributes {
			t.Fatalf("attributes must be present and independently allocated: %#v", got.Nodes)
		}
		if got.Nodes[0].Attributes.Source != NodeAttributesInitialCatalog || got.Nodes[1].Attributes.Source != NodeAttributesControlCatalog {
			t.Fatalf("attribute sources mismatch: %#v", got.Nodes)
		}
		resp.Nodes[0].Attributes = nil
		if got.Nodes[0].Attributes.FaultDomain != "zone-a" {
			t.Fatal("SDK attributes alias protobuf response")
		}
		unknown, _, err := clusterDescriptionFromProto(base(nil, nil), "cluster-a")
		if err != nil || unknown.Nodes[0].Attributes != nil || unknown.Nodes[1].Attributes != nil {
			t.Fatalf("unknown attributes must remain nil: %#v, %v", unknown.Nodes, err)
		}
	})

	tests := []struct {
		name string
		attr *apiv1.NodeAttributes
	}{
		{"unknown source", &apiv1.NodeAttributes{Controller: true, FaultDomain: "zone-a", Source: "OTHER"}},
		{"no roles", &apiv1.NodeAttributes{FaultDomain: "zone-a", Source: string(NodeAttributesControlCatalog)}},
		{"initial catalog empty fault domain", &apiv1.NodeAttributes{Data: true, Source: string(NodeAttributesInitialCatalog)}},
		{"fault domain surrounding whitespace", &apiv1.NodeAttributes{Data: true, FaultDomain: " zone-a", Source: string(NodeAttributesControlCatalog)}},
		{"fault domain control character", &apiv1.NodeAttributes{Data: true, FaultDomain: "zone\na", Source: string(NodeAttributesControlCatalog)}},
		{"fault domain invalid UTF-8", &apiv1.NodeAttributes{Data: true, FaultDomain: string([]byte{0xff}), Source: string(NodeAttributesControlCatalog)}},
		{"fault domain exceeds 128 bytes", &apiv1.NodeAttributes{Data: true, FaultDomain: strings.Repeat("a", 129), Source: string(NodeAttributesControlCatalog)}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, _, err := clusterDescriptionFromProto(base(tt.attr), "cluster-a")
			if !errors.Is(err, ErrInvalidArgument) {
				t.Fatalf("expected ErrInvalidArgument, got %v", err)
			}
		})
	}
	t.Run("attributes require a nonzero node revision", func(t *testing.T) {
		response := base(&apiv1.NodeAttributes{Data: true, FaultDomain: "zone-a", Source: string(NodeAttributesControlCatalog)})
		response.Nodes[0].Revision = 0
		_, _, err := clusterDescriptionFromProto(response, "cluster-a")
		if !errors.Is(err, ErrInvalidArgument) {
			t.Fatalf("expected ErrInvalidArgument for attributes without a node revision, got %v", err)
		}
	})
}

func TestReadQueryDiagnosticRouteRefreshPreservesPreviousRPCCode(t *testing.T) {
	stub := &readQueryDiagnosticStub{}
	var rpcCalls, refreshCalls atomic.Int32
	stub.lookup = func(context.Context, *apiv1.LookupMessageIDsRequest) (*apiv1.LookupMessageIDsResponse, error) {
		rpcCalls.Add(1)
		return nil, status.Error(codes.Unavailable, "sensitive-route-marker")
	}
	stub.describeQueue = func(context.Context, *apiv1.DescribeQueueRequest) (*apiv1.DescribeQueueResponse, error) {
		refreshCalls.Add(1)
		return nil, status.Error(codes.PermissionDenied, "sensitive-refresh-marker")
	}
	c, target := readQueryDiagnosticRemoteClient(t, stub)
	_, err := c.Admin().LookupMessageIDs(context.Background(), target, ConsistencyLinearizable, "message-1", PageRequest{Limit: 1})
	if err == nil {
		t.Fatal("LookupMessageIDs error was nil")
	}
	var unknown *OutcomeError
	if !errors.As(err, &unknown) || unknown.Outcome != OutcomeUnknown {
		t.Fatalf("diagnostic must preserve OutcomeUnknown: %T %v", err, err)
	}
	// discovery保留安全状态码，但不改变UNKNOWN结论或暴露远端文本。
	for _, want := range []string{"stage=route_refresh", "code=PermissionDenied", "previous_rpc=Unavailable", "attempt=2"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("diagnostic %q missing %q", err, want)
		}
	}
	for _, secret := range []string{"sensitive-route-marker", "sensitive-refresh-marker"} {
		if strings.Contains(err.Error(), secret) {
			t.Fatalf("raw status message escaped diagnostic: %v", err)
		}
	}
	if got := rpcCalls.Load(); got != 1 {
		t.Fatalf("RPC count changed: got %d want 1", got)
	}
	if got := refreshCalls.Load(); got != 1 {
		t.Fatalf("route refresh count changed: got %d want 1", got)
	}
}

func TestReadQueryDiagnosticRetriedResponseKeepsAttemptContext(t *testing.T) {
	stub := &readQueryDiagnosticStub{}
	var rpcCalls, refreshCalls atomic.Int32
	stub.lookup = func(context.Context, *apiv1.LookupMessageIDsRequest) (*apiv1.LookupMessageIDsResponse, error) {
		if rpcCalls.Add(1) == 1 {
			return nil, status.Error(codes.Unavailable, "sensitive-first-rpc-marker")
		}
		return readQueryDiagnosticResponse(), nil // 刷新路由升至term 8，但响应仍是term 7。
	}
	stub.describeQueue = func(_ context.Context, request *apiv1.DescribeQueueRequest) (*apiv1.DescribeQueueResponse, error) {
		refreshCalls.Add(1)
		return readQueryDiagnosticQueueResponse(request), nil
	}
	c, target := readQueryDiagnosticRemoteClient(t, stub)
	_, err := c.Admin().LookupMessageIDs(context.Background(), target, ConsistencyLinearizable, "message-1", PageRequest{Limit: 1})
	if err == nil {
		t.Fatal("stale observation response was accepted")
	}
	var unknown *OutcomeError
	if !errors.As(err, &unknown) || unknown.Outcome != OutcomeUnknown {
		t.Fatalf("diagnostic must preserve OutcomeUnknown: %T %v", err, err)
	}
	for _, want := range []string{"stage=observation_term", "code=OK", "previous_rpc=Unavailable", "attempt=2"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("diagnostic %q missing %q", err, want)
		}
	}
	if got := rpcCalls.Load(); got != 2 {
		t.Fatalf("RPC count changed: got %d want 2", got)
	}
	if got := refreshCalls.Load(); got != 1 {
		t.Fatalf("route refresh count changed: got %d want 1", got)
	}
}

func TestReadQueryDiagnosticLookupRejectReasons(t *testing.T) {
	tests := []struct {
		name   string
		stage  string
		mutate func(*apiv1.LookupMessageIDsResponse) *apiv1.LookupMessageIDsResponse
	}{
		{name: "nil_response", stage: "nil_response", mutate: func(*apiv1.LookupMessageIDsResponse) *apiv1.LookupMessageIDsResponse { return nil }},
		{name: "target_mismatch", stage: "target_mismatch", mutate: func(r *apiv1.LookupMessageIDsResponse) *apiv1.LookupMessageIDsResponse {
			r.Target.QueueUid = "other-queue"
			return r
		}},
		{name: "observation_owner", stage: "observation_owner", mutate: func(r *apiv1.LookupMessageIDsResponse) *apiv1.LookupMessageIDsResponse {
			r.Observation.OwnerGroupUid = "other-owner"
			return r
		}},
		{name: "observation_source", stage: "observation_source", mutate: func(r *apiv1.LookupMessageIDsResponse) *apiv1.LookupMessageIDsResponse {
			r.Observation.SourceNodeUid = "other-node"
			return r
		}},
		{name: "observation_term", stage: "observation_term", mutate: func(r *apiv1.LookupMessageIDsResponse) *apiv1.LookupMessageIDsResponse {
			r.Observation.ObservedTerm = 0
			return r
		}},
		{name: "observation_consistency", stage: "observation_consistency", mutate: func(r *apiv1.LookupMessageIDsResponse) *apiv1.LookupMessageIDsResponse {
			r.Observation.Consistency = apiv1.Consistency_CONSISTENCY_EVENTUAL
			return r
		}},
		{name: "observation_indices", stage: "observation_indices", mutate: func(r *apiv1.LookupMessageIDsResponse) *apiv1.LookupMessageIDsResponse {
			r.Observation.AppliedIndex = 3
			r.Observation.CommitIndex = 2
			return r
		}},
		{name: "item_count", stage: "item_count", mutate: func(r *apiv1.LookupMessageIDsResponse) *apiv1.LookupMessageIDsResponse {
			r.Items = append(r.Items, r.Items[0])
			return r
		}},
		{name: "item_partition", stage: "item_partition", mutate: func(r *apiv1.LookupMessageIDsResponse) *apiv1.LookupMessageIDsResponse {
			r.Items[0].EntryId.PartitionUid = "other-partition"
			return r
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stub := &readQueryDiagnosticStub{}
			var calls atomic.Int32
			stub.lookup = func(context.Context, *apiv1.LookupMessageIDsRequest) (*apiv1.LookupMessageIDsResponse, error) {
				calls.Add(1)
				return tt.mutate(readQueryDiagnosticResponse()), nil
			}
			c, target := readQueryDiagnosticRemoteClient(t, stub)
			_, err := c.Admin().LookupMessageIDs(context.Background(), target, ConsistencyLinearizable, "message-1", PageRequest{Limit: 1})
			if err == nil {
				t.Fatal("invalid response was accepted")
			}
			var unknown *OutcomeError
			if !errors.As(err, &unknown) || unknown.Outcome != OutcomeUnknown {
				t.Fatalf("diagnostic must preserve OutcomeUnknown: %T %v", err, err)
			}
			for _, want := range []string{"stage=" + tt.stage, "code=OK", "attempt=1", "operation outcome unknown"} {
				if !strings.Contains(err.Error(), want) {
					t.Fatalf("diagnostic %q missing %q", err, want)
				}
			}
			if got := calls.Load(); got != 1 {
				t.Fatalf("invalid response caused extra RPC: got %d want 1", got)
			}
		})
	}
}

func TestReadQueryDiagnosticPreservesPreSendAndOwnerlessInjection(t *testing.T) {
	cfg := testConfig()
	stub := &readQueryDiagnosticStub{}
	var calls atomic.Int32
	stub.lookup = func(_ context.Context, request *apiv1.LookupMessageIDsRequest) (*apiv1.LookupMessageIDsResponse, error) {
		calls.Add(1)
		return &apiv1.LookupMessageIDsResponse{Target: request.GetTarget()}, nil
	}
	c := adminTestClient(cfg, stub)
	page, err := c.Admin().LookupMessageIDs(context.Background(), QueueTarget{ClusterUID: cfg.ClusterUID, QueueUID: "queue-1", PartitionUID: "partition-1", PlacementEpoch: 1}, ConsistencyLinearizable, "message-1", PageRequest{Limit: 1})
	if err != nil || page.Items == nil || calls.Load() != 1 {
		t.Fatalf("ownerless test injection must continue accepting its response: page=%+v calls=%d err=%v", page, calls.Load(), err)
	}

	closed := adminTestClient(cfg, stub)
	closed.closed = true
	_, err = closed.Admin().LookupMessageIDs(context.Background(), QueueTarget{ClusterUID: cfg.ClusterUID, QueueUID: "queue-1", PartitionUID: "partition-1", PlacementEpoch: 1}, ConsistencyLinearizable, "message-1", PageRequest{Limit: 1})
	if !errors.Is(err, ErrClientClosed) {
		t.Fatalf("pre-send ClientClosed error type/behavior changed: %T %v", err, err)
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("pre-send ClientClosed path issued an RPC: got %d want 1 total", got)
	}
}

type readQueryDiagnosticStub struct {
	apiv1.AdminClient
	lookup        func(context.Context, *apiv1.LookupMessageIDsRequest) (*apiv1.LookupMessageIDsResponse, error)
	describeQueue func(context.Context, *apiv1.DescribeQueueRequest) (*apiv1.DescribeQueueResponse, error)
}

func (s *readQueryDiagnosticStub) LookupMessageIDs(ctx context.Context, r *apiv1.LookupMessageIDsRequest, _ ...grpc.CallOption) (*apiv1.LookupMessageIDsResponse, error) {
	return s.lookup(ctx, r)
}

func (s *readQueryDiagnosticStub) DescribeQueue(ctx context.Context, r *apiv1.DescribeQueueRequest, _ ...grpc.CallOption) (*apiv1.DescribeQueueResponse, error) {
	return s.describeQueue(ctx, r)
}

func readQueryDiagnosticRemoteClient(t *testing.T, stub apiv1.AdminClient) (*Client, QueueTarget) {
	t.Helper()
	cfg := testConfig()
	endpoint := "https://127.0.0.1:1"
	cfg.Seeds = []Endpoint{{Admin: endpoint}}
	c := adminTestClient(cfg, nil)
	target := QueueTarget{ClusterUID: cfg.ClusterUID, QueueUID: "queue-1", PartitionUID: "partition-1", PlacementEpoch: 1}
	route := PartitionRoute{Index: 0, PartitionUID: target.PartitionUID, OwnerGroupUID: "owner-1", PlacementEpoch: target.PlacementEpoch, Ready: true, LeaderEndpoint: "127.0.0.1:2", LeaderAdminEndpoint: endpoint, LeaderNodeUID: "node-1", LeaderTerm: 7}
	cache := NewRouteCache()
	if _, err := cache.StoreIfNewer(QueueDescription{ClusterUID: cfg.ClusterUID, QueueUID: target.QueueUID, Name: target.QueueUID, DefinitionRevision: 1, LifecycleEpoch: 1, Partitions: []PartitionRoute{route}}); err != nil {
		t.Fatal(err)
	}
	c.routes[target.QueueUID] = cache
	c.remotes[endpoint] = &remote{admin: stub}
	return c, target
}

func readQueryDiagnosticResponse() *apiv1.LookupMessageIDsResponse {
	return &apiv1.LookupMessageIDsResponse{
		Target:      &apiv1.QueueTarget{ClusterUid: "cluster-a", QueueUid: "queue-1", PartitionUid: "partition-1", PlacementEpoch: 1},
		Observation: &apiv1.Observation{OwnerGroupUid: "owner-1", SourceNodeUid: "node-1", ObservedTerm: 7, CommitIndex: 2, AppliedIndex: 2, ReadIndex: 2, Consistency: apiv1.Consistency_CONSISTENCY_LINEARIZABLE},
		Items:       []*apiv1.TaskSummary{{EntryId: &apiv1.EntryID{PartitionUid: "partition-1", Position: &apiv1.Position{Index: 1}}}},
	}
}

func readQueryDiagnosticQueueResponse(request *apiv1.DescribeQueueRequest) *apiv1.DescribeQueueResponse {
	members := []*apiv1.Replica{{NodeUid: "node-1", ReplicaId: 1}}
	return &apiv1.DescribeQueueResponse{
		ClusterUid: "cluster-a", QueueUid: request.GetQueueUid(), Name: "queue-1", DefinitionRevision: 1, LifecycleEpoch: 1,
		Nodes:       []*apiv1.NodeEndpoint{{NodeUid: "node-1", Client: "127.0.0.1:2", Admin: "127.0.0.1:1", DeclaredState: "ACTIVE"}},
		Partitions:  []*apiv1.PartitionDescription{{PartitionUid: "partition-1", OwnerGroupUid: "owner-1", PlacementEpoch: 1, DesiredState: "ACTIVE", DesiredReplicas: members, ActualVoters: members, PartitionIndex: 0, Observation: &apiv1.Observation{OwnerGroupUid: "owner-1", SourceNodeUid: "node-1", ObservedTerm: 8, AppliedIndex: 1, CommitIndex: 1, Consistency: apiv1.Consistency_CONSISTENCY_EVENTUAL}, LeaderHint: &apiv1.LeaderHint{NodeUid: "node-1", ClientEndpoint: "127.0.0.1:2", ObservedTerm: 8}}},
		Observation: &apiv1.Observation{SourceNodeUid: "node-1", Consistency: apiv1.Consistency_CONSISTENCY_LINEARIZABLE},
	}
}

func TestAdminDiscoverIsDeferredUntilRequested(t *testing.T) {
	cfg := testConfig()
	c, _ := New(cfg)
	if _, err := c.Admin().DescribeQueue(context.Background(), QueueRef{UID: "q"}); err == nil {
		t.Fatal("absent transport cannot synthesize discovery")
	}
}

func TestAdminWriteUsesMetaLeaderAndRetriesOnlyVerifiedNotLeader(t *testing.T) {
	cfg := testConfig()
	stub := &sdkAdminStub{}
	var calls atomic.Int32
	stub.createQueue = func(_ context.Context, request *apiv1.CreateQueueRequest) (*apiv1.CreateQueueResponse, error) {
		if calls.Add(1) == 1 {
			return &apiv1.CreateQueueResponse{Result: &apiv1.AdminOperationResult{Code: apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_NOT_LEADER, ClusterUid: cfg.ClusterUID, OwnerGroupUid: "meta", ActionId: request.GetActionId(), ObservedTerm: 9}}, nil
		}
		return &apiv1.CreateQueueResponse{Result: verifiedAdminResult(cfg.ClusterUID, request.GetActionId(), apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_APPLIED)}, nil
	}
	c := adminTestClient(cfg, stub)
	result, err := c.Admin().CreateQueue(context.Background(), CreateQueueInput{QueueUID: "queue-new", Name: "q", RF: 1, DevSingleReplica: true, Policy: QueuePolicy{}, Partitions: []QueuePartitionPlan{{PartitionUID: "p0", OwnerGroupUID: "o0", Replicas: []ReplicaPlacement{{NodeUID: "n1", ReplicaID: 1}}}}, ActionID: "action-1", Reason: "test"})
	if err != nil || result.Outcome != OutcomeKnownApplied || calls.Load() != 2 {
		t.Fatalf("verified NOT_LEADER retry failed: result=%+v calls=%d err=%v", result, calls.Load(), err)
	}
}

func TestAdminWriteUnknownDoesNotRetry(t *testing.T) {
	cfg := testConfig()
	stub := &sdkAdminStub{}
	var calls atomic.Int32
	stub.createQueue = func(_ context.Context, r *apiv1.CreateQueueRequest) (*apiv1.CreateQueueResponse, error) {
		calls.Add(1)
		return nil, status.Error(codes.Unavailable, "private transport detail")
	}
	c := adminTestClient(cfg, stub)
	result, err := c.Admin().CreateQueue(context.Background(), CreateQueueInput{QueueUID: "queue-new", Name: "q", RF: 1, DevSingleReplica: true, Partitions: []QueuePartitionPlan{{PartitionUID: "p0", OwnerGroupUID: "o0", Replicas: []ReplicaPlacement{{NodeUID: "n1", ReplicaID: 1}}}}, ActionID: "action-1", Reason: "test"})
	if err == nil || result.Outcome != OutcomeUnknown || calls.Load() != 1 {
		t.Fatalf("unknown Admin must not retry: result=%+v calls=%d err=%v", result, calls.Load(), err)
	}
	var unknown *OutcomeError
	if !errors.As(err, &unknown) || unknown.Outcome != OutcomeUnknown || !strings.Contains(err.Error(), "stage=rpc code=Unavailable") || strings.Contains(err.Error(), "private transport detail") {
		t.Fatalf("write diagnostic lost its outcome or exposed private transport detail: %v", err)
	}
}

func TestCreateCredentialSecretRequiresExplicitRevealAndOnlyFirstAppliedResult(t *testing.T) {
	cfg := testConfig()
	stub := &sdkAdminStub{}
	stub.createCredential = func(_ context.Context, r *apiv1.CreateCredentialRequest) (*apiv1.CreateCredentialResponse, error) {
		result := verifiedAdminResult(cfg.ClusterUID, r.GetActionId(), apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_APPLIED)
		return &apiv1.CreateCredentialResponse{Result: result, KeyId: r.GetKeyId(), ApiKey: "one-time-secret"}, nil
	}
	c := adminTestClient(cfg, stub)
	result, err := c.Admin().CreateCredential(context.Background(), CreateCredentialInput{KeyID: "key-1", Principal: "svc", Roles: []string{"writer"}, ActionID: "action-1", Reason: "test"})
	if err != nil {
		t.Fatal(err)
	}
	for _, formatted := range []string{fmt.Sprint(result), fmt.Sprintf("%#v", result)} {
		if strings.Contains(formatted, "one-time-secret") {
			t.Fatalf("credential secret leaked from formatting: %s", formatted)
		}
	}
	wire, e := json.Marshal(result)
	if e != nil {
		t.Fatal(e)
	}
	if strings.Contains(string(wire), "one-time-secret") {
		t.Fatalf("credential secret leaked from JSON: %s", wire)
	}
	if result.RevealAPIKey() != "one-time-secret" {
		t.Fatal("explicit RevealAPIKey did not return one-time secret")
	}
}

func TestCreateCredentialAlreadyAppliedDoesNotRevealSecret(t *testing.T) {
	cfg := testConfig()
	stub := &sdkAdminStub{}
	stub.createCredential = func(_ context.Context, r *apiv1.CreateCredentialRequest) (*apiv1.CreateCredentialResponse, error) {
		result := verifiedAdminResult(cfg.ClusterUID, r.GetActionId(), apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_ALREADY_APPLIED)
		return &apiv1.CreateCredentialResponse{Result: result, KeyId: r.GetKeyId(), ApiKey: "replayed-secret"}, nil
	}
	c := adminTestClient(cfg, stub)
	result, err := c.Admin().CreateCredential(context.Background(), CreateCredentialInput{KeyID: "key-1", Principal: "svc", Roles: []string{"writer"}, ActionID: "action-2", Reason: "retry"})
	if err != nil || result.Result.Outcome != OutcomeKnownApplied || result.Result.Code != apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_ALREADY_APPLIED {
		t.Fatalf("ALREADY_APPLIED credential result was not preserved: %+v err=%v", result.Result, err)
	}
	if result.RevealAPIKey() != "" {
		t.Fatal("replayed credential action must never reveal the one-time API key")
	}
}

func TestCreateCredentialUnknownTransportDoesNotRevealSecretOrRetry(t *testing.T) {
	cfg := testConfig()
	stub := &sdkAdminStub{}
	var calls atomic.Int32
	stub.createCredential = func(_ context.Context, r *apiv1.CreateCredentialRequest) (*apiv1.CreateCredentialResponse, error) {
		calls.Add(1)
		return &apiv1.CreateCredentialResponse{Result: verifiedAdminResult(cfg.ClusterUID, r.GetActionId(), apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_APPLIED), KeyId: r.GetKeyId(), ApiKey: "uncertain-secret"}, errors.New("response lost")
	}
	c := adminTestClient(cfg, stub)
	result, err := c.Admin().CreateCredential(context.Background(), CreateCredentialInput{KeyID: "key-1", Principal: "svc", Roles: []string{"writer"}, ActionID: "action-3", Reason: "create"})
	if err == nil || result.Result.Outcome != OutcomeUnknown || calls.Load() != 1 {
		t.Fatalf("unknown credential action must not retry: result=%+v calls=%d err=%v", result.Result, calls.Load(), err)
	}
	if result.RevealAPIKey() != "" {
		t.Fatal("unknown credential action must not return the possibly consumed API key")
	}
}

func TestAdminWriteAcceptsCommittedMetaReceiptWithoutLeaderHint(t *testing.T) {
	cfg := testConfig()
	stub := &sdkAdminStub{}
	var receipt *apiv1.AdminOperationResult
	stub.createQueue = func(_ context.Context, request *apiv1.CreateQueueRequest) (*apiv1.CreateQueueResponse, error) {
		receipt = &apiv1.AdminOperationResult{
			Code:       apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_APPLIED,
			ClusterUid: cfg.ClusterUID, OwnerGroupUid: "meta", ActionId: request.GetActionId(),
			AuditSequence: 7, AppliedPosition: &apiv1.Position{Index: 42}, QueueUid: request.GetQueueUid(), Revision: 1,
		}
		return &apiv1.CreateQueueResponse{Result: receipt}, nil
	}
	c := adminTestClient(cfg, stub)
	result, err := c.Admin().CreateQueue(context.Background(), CreateQueueInput{
		QueueUID: "queue-new", Name: "queue-new", RF: 1, DevSingleReplica: true,
		Partitions: []QueuePartitionPlan{{PartitionUID: "partition-0", OwnerGroupUID: "owner-0", Replicas: []ReplicaPlacement{{NodeUID: "node-1", ReplicaID: 1}}}},
		ActionID:   "committed-meta-action", Reason: "exercise Meta receipt without leader hint",
	})
	if err != nil || result.Outcome != OutcomeKnownApplied || result.Code != apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_APPLIED {
		t.Fatalf("有完整身份、审计与提交位置的 Meta APPLIED 回执不应因缺少 leader hint 变 UNKNOWN: result=%+v err=%v", result, err)
	}
	if result.ClusterUID != cfg.ClusterUID || result.OwnerGroupUID != "meta" || result.ActionID != "committed-meta-action" || result.AuditSequence != 7 || result.AppliedPosition != (Position{Index: 42}) || result.QueueUID != "queue-new" || result.Revision != 1 {
		t.Fatalf("SDK 丢失 Meta 回执身份或提交证明: %+v", result)
	}

	parsed := adminResult(receipt)
	route := metaRoute{endpoint: "127.0.0.1:2", nodeUID: "leader", metaGroupUID: "meta", term: 9}
	if !validAdminReply(parsed, cfg.ClusterUID, "committed-meta-action", "meta", route) {
		t.Fatal("完整 Meta receipt 应通过身份校验，即使 server 未提供 route leader hints")
	}
	for name, mutate := range map[string]func(*AdminResult){
		"cluster":          func(v *AdminResult) { v.ClusterUID = "other-cluster" },
		"owner":            func(v *AdminResult) { v.OwnerGroupUID = "other-meta" },
		"missing-owner":    func(v *AdminResult) { v.OwnerGroupUID = "" },
		"missing-cluster":  func(v *AdminResult) { v.ClusterUID = "" },
		"action":           func(v *AdminResult) { v.ActionID = "other-action" },
		"audit":            func(v *AdminResult) { v.AuditSequence = 0 },
		"applied-position": func(v *AdminResult) { v.AppliedPosition = Position{} },
		"unknown-enum":     func(v *AdminResult) { v.Code = apiv1.AdminOperationCode(99); v.Outcome = OutcomeKnownRejected },
	} {
		t.Run(name, func(t *testing.T) {
			invalid := parsed
			mutate(&invalid)
			if validAdminReply(invalid, cfg.ClusterUID, "committed-meta-action", "meta", route) {
				t.Fatalf("无效的 %s Meta receipt 被接受", name)
			}
		})
	}

	rejected := parsed
	rejected.Code = apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_CONFLICT
	rejected.Outcome = OutcomeKnownRejected
	if !validAdminReply(rejected, cfg.ClusterUID, "committed-meta-action", "meta", route) {
		t.Fatal("身份匹配的明确拒绝不应依赖当前 leader hint")
	}
	notLeader := rejected
	notLeader.Code = apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_NOT_LEADER
	notLeader.ObservedTerm = 9
	notLeader.AuditSequence = 0
	notLeader.AppliedPosition = Position{}
	if !validAdminReply(notLeader, cfg.ClusterUID, "committed-meta-action", "meta", route) {
		t.Fatal("带观察 term 的身份匹配 NOT_LEADER 应作为明确未接纳拒绝")
	}
	notLeader.ObservedTerm = 0
	if validAdminReply(notLeader, cfg.ClusterUID, "committed-meta-action", "meta", route) {
		t.Fatal("缺少观察 term 的 NOT_LEADER 不得作为可刷新拒绝")
	}
	unknownEnum := &apiv1.AdminOperationResult{Code: apiv1.AdminOperationCode(99), ClusterUid: cfg.ClusterUID, OwnerGroupUid: "meta", ActionId: "committed-meta-action"}
	if got := adminResult(unknownEnum); got.Outcome != OutcomeUnknown {
		t.Fatalf("未知 Admin enum 必须保守映射 UNKNOWN，得到 %+v", got)
	}
}

type sdkAdminStub struct {
	apiv1.AdminClient
	createQueue      func(context.Context, *apiv1.CreateQueueRequest) (*apiv1.CreateQueueResponse, error)
	createCredential func(context.Context, *apiv1.CreateCredentialRequest) (*apiv1.CreateCredentialResponse, error)
}

func (s *sdkAdminStub) DescribeCluster(context.Context, *apiv1.DescribeClusterRequest, ...grpc.CallOption) (*apiv1.DescribeClusterResponse, error) {
	return &apiv1.DescribeClusterResponse{ClusterUid: "cluster-a", MetaGroupUid: "meta", Nodes: []*apiv1.NodeEndpoint{{NodeUid: "observer", Admin: "127.0.0.1:1", DeclaredState: "ACTIVE"}, {NodeUid: "leader", Admin: "127.0.0.1:2", DeclaredState: "ACTIVE"}}, Observation: &apiv1.Observation{SourceNodeUid: "observer", MetaGroupUid: "meta", Consistency: apiv1.Consistency_CONSISTENCY_LINEARIZABLE}, MetaLeaderNodeUid: "leader", MetaLeaderAdminEndpoint: "127.0.0.1:2", MetaLeaderTerm: 9}, nil
}
func (s *sdkAdminStub) CreateQueue(ctx context.Context, r *apiv1.CreateQueueRequest, _ ...grpc.CallOption) (*apiv1.CreateQueueResponse, error) {
	return s.createQueue(ctx, r)
}
func (s *sdkAdminStub) CreateCredential(ctx context.Context, r *apiv1.CreateCredentialRequest, _ ...grpc.CallOption) (*apiv1.CreateCredentialResponse, error) {
	return s.createCredential(ctx, r)
}
func adminTestClient(cfg Config, stub apiv1.AdminClient) *Client {
	return &Client{config: cfg, adminStub: stub, inflight: make(chan struct{}, cfg.MaxInflight), claimSlots: make(chan struct{}, cfg.ClaimSlots), executionSlots: make(chan struct{}, cfg.ExecutionSlots), cache: NewRouteCache(), routes: make(map[string]*RouteCache), remotes: make(map[string]*remote), consumers: make(map[*Consumer]struct{}), activeDone: make(chan struct{})}
}
func verifiedAdminResult(cluster, action string, code apiv1.AdminOperationCode) *apiv1.AdminOperationResult {
	return &apiv1.AdminOperationResult{Code: code, ClusterUid: cluster, OwnerGroupUid: "meta", ActionId: action, AuditSequence: 1, AppliedPosition: &apiv1.Position{Index: 1}, LeaderAdminEndpoint: "127.0.0.1:2", LeaderNodeUid: "leader", ObservedTerm: 9}
}
