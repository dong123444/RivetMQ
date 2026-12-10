package client

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"unicode"
	"unicode/utf8"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Consistency 选择查询读取屏障。
type Consistency uint8

const (
	ConsistencyEventual Consistency = iota + 1
	ConsistencyLinearizable
)

type QueryOutcome = apiv1.QueryOutcome
type TaskState = apiv1.TaskState
type AdminPermission = apiv1.AdminPermission
type AdminResourceKind = apiv1.AdminResourceKind
type AdminOperationCode = apiv1.AdminOperationCode

type PageRequest struct {
	AfterSequence uint64
	Limit         uint32
	Cursor        []byte
}
type QueryPage struct {
	Cursor                      []byte
	LastSequence, PrunedThrough uint64
	PrunedAt                    Position
	HasMore                     bool
}
type Observation struct {
	OwnerGroupUID, SourceNodeUID, MetaGroupUID         string
	ObservedTerm, CommitIndex, AppliedIndex, ReadIndex uint64
	Consistency                                        Consistency
}
type TaskMetadata struct {
	MessageID, RoutingKey, ContentType, CorrelationID, ProducedAt, TraceParent, TraceState string
	BusinessVersion                                                                        uint64
	Headers                                                                                []Header
}
type TaskView struct {
	Entry                                                                                 EntryID
	Metadata                                                                              TaskMetadata
	BodySize                                                                              uint64
	State                                                                                 TaskState
	Generation                                                                            uint64
	DeliveryCount                                                                         uint32
	ReadySequence                                                                         Position
	LeaseRevision, LeaseDurationNanos, RetryGeneration, RetryDelayNanos, TerminalSequence uint64
}
type TaskQuery struct {
	Outcome       QueryOutcome
	Task          *TaskView
	Page          QueryPage
	Observation   Observation
	RequiredBytes uint64
}
type TaskPage struct {
	Outcome       QueryOutcome
	Items         []TaskView
	Page          QueryPage
	Observation   Observation
	RequiredBytes uint64
}
type TerminalSummary struct {
	OwnerGroupUID  string
	Sequence       uint64
	Entry          EntryID
	Generation     uint64
	State          TaskState
	SourcePosition Position
	FirstResult    Result
}
type TerminalPage struct {
	Outcome       QueryOutcome
	Items         []TerminalSummary
	Page          QueryPage
	Observation   Observation
	RequiredBytes uint64
}
type AuditIdentity struct {
	OwnerGroupUID string
	Position      Position
}
type AuditSummary struct {
	AuditID                                    AuditIdentity
	OwnerGroupUID, ActionID, QueueUID, NodeUID string
	Revision                                   uint64
	Sequence                                   uint64
	Principal, Reason, Operation               string
	Entry                                      EntryID
	Generation                                 uint64
	BeforeState, AfterState                    TaskState
	TargetFound                                bool
	Result                                     Result
}
type AuditPage struct {
	Outcome       QueryOutcome
	Items         []AuditSummary
	Page          QueryPage
	Observation   Observation
	RequiredBytes uint64
}
type AdminAction struct {
	ActionID                string
	OwnerGroupUID           string
	Sequence, AuditSequence uint64
	AuditID                 AuditIdentity
	Result                  Result
	Outcome                 QueryOutcome
	Page                    QueryPage
}

type AdminResult struct {
	Outcome                                                Outcome
	Code                                                   AdminOperationCode
	ClusterUID, OwnerGroupUID, ActionID, QueueUID, NodeUID string
	LeaderAdminEndpoint, LeaderNodeUID                     string
	ObservedTerm, AuditSequence, Revision                  uint64
	AppliedPosition                                        Position
}
type AdminWorkflow struct {
	ActionID                               string
	Code                                   apiv1.AdminWorkflowCode
	Revision, AppliedIndex, CompletedIndex uint64
	Summary                                string
}
type QueuePolicy struct {
	MaxDeliveryAttempts                                uint32
	LeaseDurationNanos                                 uint64
	RetryAlgorithm                                     string
	RetryBaseDelayNanos                                uint64
	RetryMultiplier                                    uint32
	RetryMaxDelayNanos                                 uint64
	TerminalResultRetentionNanos, RedriveCooldownNanos uint64
	MaxMessageBytes                                    uint32
	PolicyVersion                                      uint64
}
type ReplicaPlacement struct {
	NodeUID   string
	ReplicaID uint64
}
type QueuePartitionPlan struct {
	PartitionUID, OwnerGroupUID string
	Replicas                    []ReplicaPlacement
}
type CreateQueueInput struct {
	QueueUID, Name   string
	RF               uint32
	DevSingleReplica bool
	Policy           QueuePolicy
	Partitions       []QueuePartitionPlan
	ActionID, Reason string
}
type UpdateQueuePolicyInput struct {
	Queue            QueueRef
	ExpectedRevision uint64
	Policy           QueuePolicy
	ActionID, Reason string
}
type EntryAdminInput struct {
	Target                                     QueueTarget
	Entry                                      EntryID
	ExpectedGeneration, ExpectedLifecycleEpoch uint64
	ActionID, Reason                           string
}
type RoleGrant struct {
	Permission   AdminPermission
	ResourceKind AdminResourceKind
	ResourceUID  string
}
type UpsertRoleInput struct {
	RoleID           string
	ExpectedRevision uint64
	Grants           []RoleGrant
	ActionID, Reason string
}
type CreateCredentialInput struct {
	KeyID, Principal string
	Roles            []string
	ActionID, Reason string
}
type CredentialAdminInput struct {
	KeyID            string
	ExpectedRevision uint64
	ActionID, Reason string
}
type ReplaceCredentialRolesInput struct {
	KeyID            string
	ExpectedRevision uint64
	Roles            []string
	ActionID, Reason string
}
type CreateCredentialResult struct {
	Result AdminResult
	KeyID  string
	apiKey string
}

func (r CreateCredentialResult) RevealAPIKey() string { return r.apiKey }
func (r CreateCredentialResult) String() string {
	return "client.CreateCredentialResult{<secret redacted>}"
}
func (r CreateCredentialResult) GoString() string { return r.String() }
func (r CreateCredentialResult) MarshalJSON() ([]byte, error) {
	return json.Marshal(struct {
		Result AdminResult `json:"result"`
		KeyID  string      `json:"key_id"`
		APIKey string      `json:"api_key"`
	}{r.Result, r.KeyID, "<redacted>"})
}

type MetaAction struct {
	Outcome     QueryOutcome
	Result      AdminResult
	Observation Observation
}
type MetaAudit struct {
	Outcome                       QueryOutcome
	Audit                         AuditSummary
	Result                        AdminResult
	Position                      Position
	BeforeRevision, AfterRevision uint64
	Observation                   Observation
}
type MissingServiceInstance struct {
	NodeUID, BootID string
	ServiceEpoch    uint64
}
type MissingServiceScope struct {
	QueueUID, PartitionUID, OwnerGroupUID string
	LifecycleEpoch, PlacementEpoch        uint64
}
type EnforcementRetirement struct {
	NodeUID, BootID string
	ServiceEpoch    uint64
	Phase           string
	CompletedAt     *Position
	MissingCount    uint32
	Missing         []MissingServiceScope
}
type EnforcementRetirements struct {
	Items     []EnforcementRetirement
	Truncated bool
}
type EnforcementStatus struct {
	Outcome                   QueryOutcome
	Status                    AdminWorkflow
	TargetCount, MissingCount uint32
	Missing                   []MissingServiceInstance
	Retirements               EnforcementRetirements
	Page                      QueryPage
	Observation               Observation
}
type PolicyRolloutStatus struct {
	Outcome                   QueryOutcome
	Status                    AdminWorkflow
	Page                      QueryPage
	PendingPartitionUIDs      []string
	TargetCount, MissingCount uint32
	CommitPosition            Position
	DefinitionRevision        uint64
	Observation               Observation
}
type PartitionStatus struct {
	Target                                                                                                                 QueueTarget
	Observation                                                                                                            Observation
	AvailableCount, LeasedCount, RetryPendingCount, DLQCount, CompletedCount, DiscardedCount                               uint64
	AvailableCountKnown, LeasedCountKnown, RetryPendingCountKnown, DLQCountKnown, CompletedCountKnown, DiscardedCountKnown bool
	LocalMetrics                                                                                                           *LocalPartitionMetrics
}
type LocalPartitionMetrics struct {
	Consistency                                           Consistency
	ObservedAt                                            string
	SnapshotIndex, PendingCount, PendingBytes, LagEntries uint64
	PendingCountKnown, PendingBytesKnown, LagEntriesKnown bool
	Waiters                                               uint32
	WaitersKnown                                          bool
}
type PartitionStatusResult struct {
	Outcome QueryOutcome
	Status  *PartitionStatus
}
type QueueStatus struct {
	Outcome              QueryOutcome
	ClusterUID, QueueUID string
	DefinitionRevision   uint64
	Partitions           []PartitionStatus
	MissingPartitionUIDs []string
	Partial              bool
}
type NodeStatus struct {
	ClusterUID, NodeUID                                                               string
	ServiceEpoch                                                                      uint64
	RuntimePhase                                                                      string
	ManagementInstalled, ManagementReady, DataInstalled, DataReady                    bool
	Observation                                                                       Observation
	Consistency                                                                       Consistency
	ObservedAt                                                                        string
	ProcessHeapBytes, GoroutineCount, DiskFreeBytes, StorageBytes                     uint64
	ProcessHeapBytesKnown, GoroutineCountKnown, DiskFreeBytesKnown, StorageBytesKnown bool
}

type Admin struct{ client *Client }

func (a *Admin) DescribeCluster(ctx context.Context) (ClusterDescription, error) {
	if a == nil || a.client == nil {
		return ClusterDescription{}, ErrInvalidArgument
	}
	q, err := a.client.discoverCluster(ctx)
	if err != nil {
		return ClusterDescription{}, err
	}
	return q, nil
}
func (a *Admin) DescribeQueue(ctx context.Context, ref QueueRef) (QueueDescription, error) {
	if a == nil || a.client == nil {
		return QueueDescription{}, ErrInvalidArgument
	}
	return a.client.discoverQueue(ctx, ref)
}

func (a *Admin) GetTask(ctx context.Context, target QueueTarget, consistency Consistency, entry EntryID) (TaskQuery, error) {
	if err := validateAdminTarget(a, target); err != nil {
		return TaskQuery{}, err
	}
	if !validConsistency(consistency) {
		return TaskQuery{}, ErrInvalidArgument
	}
	var response *apiv1.GetTaskResponse
	route, err := a.callDataTarget(ctx, target, func(stub apiv1.AdminClient, callCtx context.Context) error {
		var e error
		response, e = stub.GetTask(callCtx, &apiv1.GetTaskRequest{Target: targetProto(target), Consistency: consistencyProto(consistency), EntryId: entryProto(entry)})
		return e
	})
	if err != nil {
		return TaskQuery{}, err
	}
	if response == nil || !sameTarget(targetFromProto(response.GetTarget()), target) || !validDataObservation(observation(response.GetObservation()), route, consistency) || response.GetOutcome() == apiv1.QueryOutcome_QUERY_OUTCOME_OK && response.GetTask() == nil || response.GetOutcome() == apiv1.QueryOutcome_QUERY_OUTCOME_NOT_FOUND && response.GetTask() != nil {
		return TaskQuery{Outcome: apiv1.QueryOutcome_QUERY_OUTCOME_UNSPECIFIED}, &OutcomeError{Outcome: OutcomeUnknown}
	}
	return TaskQuery{Outcome: response.GetOutcome(), Task: taskView(response.GetTask()), Page: queryPage(response.GetPage()), Observation: observation(response.GetObservation()), RequiredBytes: response.GetRequiredBytes()}, nil
}
func (a *Admin) LookupMessageIDs(ctx context.Context, target QueueTarget, consistency Consistency, messageID string, page PageRequest) (TaskPage, error) {
	if err := validateAdminTarget(a, target); err != nil {
		return TaskPage{}, err
	}
	if !validConsistency(consistency) || messageID == "" || !validPage(page) {
		return TaskPage{}, ErrInvalidArgument
	}
	var response *apiv1.LookupMessageIDsResponse
	rpcAttempt := 0
	previousRPC := codes.OK
	route, err := a.callDataTarget(ctx, target, func(stub apiv1.AdminClient, callCtx context.Context) error {
		rpcAttempt++
		var e error
		response, e = stub.LookupMessageIDs(callCtx, &apiv1.LookupMessageIDsRequest{Target: targetProto(target), Consistency: consistencyProto(consistency), MessageId: messageID, Limit: page.Limit, Cursor: append([]byte(nil), page.Cursor...)})
		if e != nil {
			previousRPC = queryDiagnosticCode(e)
		}
		return e
	})
	if err != nil {
		return TaskPage{}, err
	}
	if response == nil {
		return TaskPage{}, queryDiagnosticUnknown("nil_response", codes.OK, previousRPC, rpcAttempt)
	}
	if !sameTarget(targetFromProto(response.GetTarget()), target) {
		return TaskPage{}, queryDiagnosticUnknown("target_mismatch", codes.OK, previousRPC, rpcAttempt)
	}
	if stage := dataObservationFailure(observation(response.GetObservation()), route, consistency); stage != "" {
		return TaskPage{}, queryDiagnosticUnknown(stage, codes.OK, previousRPC, rpcAttempt)
	}
	if len(response.GetItems()) > int(page.Limit) {
		return TaskPage{}, queryDiagnosticUnknown("item_count", codes.OK, previousRPC, rpcAttempt)
	}
	out := TaskPage{Outcome: response.GetOutcome(), Page: queryPage(response.GetPage()), Observation: observation(response.GetObservation()), RequiredBytes: response.GetRequiredBytes(), Items: make([]TaskView, 0, len(response.GetItems()))}
	for _, item := range response.GetItems() {
		v := taskView(item)
		if v == nil || v.Entry.PartitionUID != target.PartitionUID {
			return TaskPage{}, queryDiagnosticUnknown("item_partition", codes.OK, previousRPC, rpcAttempt)
		}
		out.Items = append(out.Items, *v)
	}
	return out, nil
}
func (a *Admin) ListTerminal(ctx context.Context, target QueueTarget, consistency Consistency, page PageRequest) (TerminalPage, error) {
	if err := validateAdminTarget(a, target); err != nil {
		return TerminalPage{}, err
	}
	if !validConsistency(consistency) || !validPage(page) {
		return TerminalPage{}, ErrInvalidArgument
	}
	var response *apiv1.ListTerminalResponse
	route, err := a.callDataTarget(ctx, target, func(stub apiv1.AdminClient, callCtx context.Context) error {
		var e error
		response, e = stub.ListTerminal(callCtx, &apiv1.ListTerminalRequest{Target: targetProto(target), Consistency: consistencyProto(consistency), AfterSequence: page.AfterSequence, Limit: page.Limit, Cursor: append([]byte(nil), page.Cursor...)})
		return e
	})
	if err != nil {
		return TerminalPage{}, err
	}
	if response == nil || !sameTarget(targetFromProto(response.GetTarget()), target) || !validDataObservation(observation(response.GetObservation()), route, consistency) {
		return TerminalPage{}, &OutcomeError{Outcome: OutcomeUnknown}
	}
	out := TerminalPage{Outcome: response.GetOutcome(), Page: queryPage(response.GetPage()), Observation: observation(response.GetObservation()), RequiredBytes: response.GetRequiredBytes()}
	for _, v := range response.GetItems() {
		if v != nil {
			out.Items = append(out.Items, TerminalSummary{OwnerGroupUID: v.GetOwnerGroupUid(), Sequence: v.GetSequence(), Entry: entryFromProto(v.GetEntryId()), Generation: v.GetGeneration(), State: v.GetState(), SourcePosition: position(v.GetSourcePosition()), FirstResult: businessResult(v.GetFirstResult())})
		}
	}
	return out, nil
}
func (a *Admin) ListAudit(ctx context.Context, target QueueTarget, consistency Consistency, page PageRequest) (AuditPage, error) {
	if err := validateAdminTarget(a, target); err != nil {
		return AuditPage{}, err
	}
	if !validConsistency(consistency) || !validPage(page) {
		return AuditPage{}, ErrInvalidArgument
	}
	var response *apiv1.ListAuditResponse
	route, err := a.callDataTarget(ctx, target, func(stub apiv1.AdminClient, callCtx context.Context) error {
		var e error
		response, e = stub.ListAudit(callCtx, &apiv1.ListAuditRequest{Target: targetProto(target), Consistency: consistencyProto(consistency), AfterSequence: page.AfterSequence, Limit: page.Limit, Cursor: append([]byte(nil), page.Cursor...)})
		return e
	})
	if err != nil {
		return AuditPage{}, err
	}
	if response == nil || !sameTarget(targetFromProto(response.GetTarget()), target) || !validDataObservation(observation(response.GetObservation()), route, consistency) {
		return AuditPage{}, &OutcomeError{Outcome: OutcomeUnknown}
	}
	out := AuditPage{Outcome: response.GetOutcome(), Page: queryPage(response.GetPage()), Observation: observation(response.GetObservation()), RequiredBytes: response.GetRequiredBytes()}
	for _, v := range response.GetItems() {
		if v != nil {
			out.Items = append(out.Items, AuditSummary{AuditID: auditID(v.GetAuditId()), Sequence: v.GetSequence(), Principal: v.GetPrincipal(), Reason: v.GetReason(), Operation: v.GetOperation(), Entry: entryFromProto(v.GetEntryId()), Generation: v.GetGeneration(), BeforeState: v.GetBeforeState(), AfterState: v.GetAfterState(), TargetFound: v.GetTargetFound(), Result: businessResult(v.GetResult())})
		}
	}
	return out, nil
}
func (a *Admin) GetAdminAction(ctx context.Context, target QueueTarget, consistency Consistency, actionID string) (AdminAction, error) {
	if err := validateAdminTarget(a, target); err != nil {
		return AdminAction{}, err
	}
	if !validConsistency(consistency) || actionID == "" {
		return AdminAction{}, ErrInvalidArgument
	}
	var response *apiv1.GetAdminActionResponse
	route, err := a.callDataTarget(ctx, target, func(stub apiv1.AdminClient, callCtx context.Context) error {
		var e error
		response, e = stub.GetAdminAction(callCtx, &apiv1.GetAdminActionRequest{Target: targetProto(target), Consistency: consistencyProto(consistency), ActionId: actionID})
		return e
	})
	if err != nil {
		return AdminAction{}, err
	}
	if response == nil || !sameTarget(targetFromProto(response.GetTarget()), target) || !validDataObservation(observation(response.GetObservation()), route, consistency) || response.GetAction() != nil && response.GetAction().GetActionId() != actionID || response.GetOutcome() == apiv1.QueryOutcome_QUERY_OUTCOME_OK && response.GetAction() == nil {
		return AdminAction{}, &OutcomeError{Outcome: OutcomeUnknown}
	}
	out := AdminAction{Outcome: response.GetOutcome(), Page: queryPage(response.GetPage())}
	if v := response.GetAction(); v != nil {
		out.ActionID = v.GetActionId()
		out.OwnerGroupUID = v.GetOwnerGroupUid()
		out.Sequence = v.GetSequence()
		out.AuditID = auditID(v.GetAuditId())
		out.AuditSequence = v.GetAuditSequence()
		out.Result = businessResult(v.GetFirstResult())
	}
	return out, nil
}

func (a *Admin) CreateQueue(ctx context.Context, input CreateQueueInput) (AdminResult, error) {
	if a == nil || a.client == nil || !validAction(input.ActionID, input.Reason) || input.QueueUID == "" || input.Name == "" || input.RF == 0 || input.RF > 7 || len(input.Partitions) == 0 || len(input.Partitions) > 1024 {
		return AdminResult{Outcome: OutcomeNotSent}, ErrInvalidArgument
	}
	req := &apiv1.CreateQueueRequest{ClusterUid: a.client.config.ClusterUID, QueueUid: input.QueueUID, Name: input.Name, Rf: input.RF, DevSingleReplica: input.DevSingleReplica, Policy: policyProto(input.Policy), ActionId: input.ActionID, Reason: input.Reason, Partitions: make([]*apiv1.QueuePartitionPlan, len(input.Partitions))}
	seenPartitions := make(map[string]struct{}, len(input.Partitions))
	for i, p := range input.Partitions {
		if p.PartitionUID == "" || p.OwnerGroupUID == "" || len(p.Replicas) != int(input.RF) {
			return AdminResult{Outcome: OutcomeNotSent}, ErrInvalidArgument
		}
		if _, ok := seenPartitions[p.PartitionUID]; ok {
			return AdminResult{Outcome: OutcomeNotSent}, ErrInvalidArgument
		}
		seenPartitions[p.PartitionUID] = struct{}{}
		wire := &apiv1.QueuePartitionPlan{PartitionUid: p.PartitionUID, OwnerGroupUid: p.OwnerGroupUID}
		seenNodes := make(map[string]struct{}, len(p.Replicas))
		for _, replica := range p.Replicas {
			if replica.NodeUID == "" || replica.ReplicaID == 0 {
				return AdminResult{Outcome: OutcomeNotSent}, ErrInvalidArgument
			}
			if _, ok := seenNodes[replica.NodeUID]; ok {
				return AdminResult{Outcome: OutcomeNotSent}, ErrInvalidArgument
			}
			seenNodes[replica.NodeUID] = struct{}{}
			wire.Replicas = append(wire.Replicas, &apiv1.Replica{NodeUid: replica.NodeUID, ReplicaId: replica.ReplicaID})
		}
		req.Partitions[i] = wire
	}
	return a.write(ctx, input.ActionID, "", func(stub apiv1.AdminClient, callCtx context.Context) (*apiv1.AdminOperationResult, error) {
		response, err := stub.CreateQueue(callCtx, req)
		if err != nil || response == nil {
			return nil, err
		}
		return response.GetResult(), nil
	})
}
func (a *Admin) UpdateQueuePolicy(ctx context.Context, input UpdateQueuePolicyInput) (AdminResult, AdminWorkflow, error) {
	if a == nil || a.client == nil || !validAction(input.ActionID, input.Reason) || input.Queue.UID == "" || input.ExpectedRevision == 0 {
		return AdminResult{Outcome: OutcomeNotSent}, AdminWorkflow{}, ErrInvalidArgument
	}
	var workflow AdminWorkflow
	result, err := a.write(ctx, input.ActionID, "", func(stub apiv1.AdminClient, callCtx context.Context) (*apiv1.AdminOperationResult, error) {
		response, e := stub.UpdateQueuePolicy(callCtx, &apiv1.UpdateQueuePolicyRequest{ClusterUid: a.client.config.ClusterUID, QueueUid: input.Queue.UID, ExpectedRevision: input.ExpectedRevision, Policy: policyProto(input.Policy), ActionId: input.ActionID, Reason: input.Reason})
		if response != nil && response.GetRollout() != nil {
			workflow = workflowView(response.GetRollout())
		}
		if e != nil || response == nil {
			return nil, e
		}
		return response.GetResult(), nil
	})
	return result, workflow, err
}
func (a *Admin) Redrive(ctx context.Context, input EntryAdminInput) (AdminResult, error) {
	return a.entryAction(ctx, input, apiv1.Admin_Redrive_FullMethodName)
}
func (a *Admin) ForceRedrive(ctx context.Context, input EntryAdminInput) (AdminResult, error) {
	return a.entryAction(ctx, input, apiv1.Admin_ForceRedrive_FullMethodName)
}
func (a *Admin) Discard(ctx context.Context, input EntryAdminInput) (AdminResult, error) {
	return a.entryAction(ctx, input, apiv1.Admin_Discard_FullMethodName)
}
func (a *Admin) entryAction(ctx context.Context, input EntryAdminInput, method string) (AdminResult, error) {
	if a == nil || a.client == nil || !validAction(input.ActionID, input.Reason) || input.Entry.PartitionUID == "" || input.Target.PartitionUID != input.Entry.PartitionUID || input.ExpectedLifecycleEpoch == 0 {
		return AdminResult{Outcome: OutcomeNotSent}, ErrInvalidArgument
	}
	req := &apiv1.EntryAdminRequest{Target: targetProto(input.Target), EntryId: entryProto(input.Entry), ExpectedGeneration: input.ExpectedGeneration, ExpectedLifecycleEpoch: input.ExpectedLifecycleEpoch, ActionId: input.ActionID, Reason: input.Reason}
	return a.dataWrite(ctx, input.Target, input.ActionID, func(stub apiv1.AdminClient, callCtx context.Context) (*apiv1.AdminOperationResult, error) {
		var response *apiv1.EntryAdminResponse
		var err error
		switch method {
		case apiv1.Admin_Redrive_FullMethodName:
			response, err = stub.Redrive(callCtx, req)
		case apiv1.Admin_ForceRedrive_FullMethodName:
			response, err = stub.ForceRedrive(callCtx, req)
		default:
			response, err = stub.Discard(callCtx, req)
		}
		if err != nil || response == nil {
			return nil, err
		}
		return response.GetResult(), nil
	})
}
func (a *Admin) UpsertRole(ctx context.Context, input UpsertRoleInput) (AdminResult, error) {
	if a == nil || a.client == nil || !validAction(input.ActionID, input.Reason) || input.RoleID == "" {
		return AdminResult{Outcome: OutcomeNotSent}, ErrInvalidArgument
	}
	req := &apiv1.UpsertRoleRequest{ClusterUid: a.client.config.ClusterUID, RoleId: input.RoleID, ExpectedRevision: input.ExpectedRevision, ActionId: input.ActionID, Reason: input.Reason}
	for _, g := range input.Grants {
		if g.Permission == 0 || g.ResourceKind == 0 {
			return AdminResult{Outcome: OutcomeNotSent}, ErrInvalidArgument
		}
		req.Grants = append(req.Grants, &apiv1.RoleGrant{Permission: g.Permission, ResourceKind: g.ResourceKind, ResourceUid: g.ResourceUID})
	}
	return a.write(ctx, input.ActionID, "", func(stub apiv1.AdminClient, callCtx context.Context) (*apiv1.AdminOperationResult, error) {
		response, err := stub.UpsertRole(callCtx, req)
		if err != nil || response == nil {
			return nil, err
		}
		return response.GetResult(), nil
	})
}
func (a *Admin) CreateCredential(ctx context.Context, input CreateCredentialInput) (CreateCredentialResult, error) {
	if a == nil || a.client == nil || !validAction(input.ActionID, input.Reason) || input.KeyID == "" || input.Principal == "" || len(input.Roles) == 0 {
		return CreateCredentialResult{Result: AdminResult{Outcome: OutcomeNotSent}}, ErrInvalidArgument
	}
	var key string
	var keyID string
	result, err := a.write(ctx, input.ActionID, "", func(stub apiv1.AdminClient, callCtx context.Context) (*apiv1.AdminOperationResult, error) {
		response, e := stub.CreateCredential(callCtx, &apiv1.CreateCredentialRequest{ClusterUid: a.client.config.ClusterUID, KeyId: input.KeyID, Principal: input.Principal, Roles: append([]string(nil), input.Roles...), ActionId: input.ActionID, Reason: input.Reason})
		if response == nil || e != nil {
			return nil, e
		}
		if response.GetResult() != nil && response.GetResult().GetCode() == apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_APPLIED {
			key = response.GetApiKey()
			keyID = response.GetKeyId()
		}
		return response.GetResult(), nil
	})
	if result.Outcome != OutcomeKnownApplied || result.Code != apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_APPLIED {
		key = ""
		keyID = ""
	}
	return CreateCredentialResult{Result: result, KeyID: keyID, apiKey: key}, err
}
func (a *Admin) RevokeCredential(ctx context.Context, input CredentialAdminInput) (AdminResult, error) {
	if a == nil || a.client == nil || !validAction(input.ActionID, input.Reason) || input.KeyID == "" || input.ExpectedRevision == 0 {
		return AdminResult{Outcome: OutcomeNotSent}, ErrInvalidArgument
	}
	return a.write(ctx, input.ActionID, "", func(stub apiv1.AdminClient, callCtx context.Context) (*apiv1.AdminOperationResult, error) {
		response, err := stub.RevokeCredential(callCtx, &apiv1.CredentialAdminRequest{ClusterUid: a.client.config.ClusterUID, KeyId: input.KeyID, ExpectedRevision: input.ExpectedRevision, ActionId: input.ActionID, Reason: input.Reason})
		if err != nil || response == nil {
			return nil, err
		}
		return response.GetResult(), nil
	})
}
func (a *Admin) ReplaceCredentialRoles(ctx context.Context, input ReplaceCredentialRolesInput) (AdminResult, error) {
	if a == nil || a.client == nil || !validAction(input.ActionID, input.Reason) || input.KeyID == "" || input.ExpectedRevision == 0 || len(input.Roles) == 0 {
		return AdminResult{Outcome: OutcomeNotSent}, ErrInvalidArgument
	}
	return a.write(ctx, input.ActionID, "", func(stub apiv1.AdminClient, callCtx context.Context) (*apiv1.AdminOperationResult, error) {
		response, err := stub.ReplaceCredentialRoles(callCtx, &apiv1.ReplaceCredentialRolesRequest{ClusterUid: a.client.config.ClusterUID, KeyId: input.KeyID, ExpectedRevision: input.ExpectedRevision, Roles: append([]string(nil), input.Roles...), ActionId: input.ActionID, Reason: input.Reason})
		if err != nil || response == nil {
			return nil, err
		}
		return response.GetResult(), nil
	})
}

func (a *Admin) GetMetaAction(ctx context.Context, actionID string, consistency Consistency) (MetaAction, error) {
	if a == nil || a.client == nil || actionID == "" || !validConsistency(consistency) {
		return MetaAction{}, ErrInvalidArgument
	}
	var r *apiv1.GetMetaActionResponse
	err := a.callSeed(ctx, func(s apiv1.AdminClient, c context.Context) error {
		var e error
		r, e = s.GetMetaAction(c, &apiv1.GetMetaActionRequest{ClusterUid: a.client.config.ClusterUID, ActionId: actionID, Consistency: consistencyProto(consistency)})
		return e
	})
	if err != nil {
		return MetaAction{}, err
	}
	if r == nil {
		return MetaAction{}, &OutcomeError{Outcome: OutcomeUnknown}
	}
	return MetaAction{Outcome: r.GetOutcome(), Result: adminResult(r.GetResult()), Observation: observation(r.GetObservation())}, nil
}
func (a *Admin) GetMetaAudit(ctx context.Context, sequence uint64, consistency Consistency) (MetaAudit, error) {
	if a == nil || a.client == nil || sequence == 0 || !validConsistency(consistency) {
		return MetaAudit{}, ErrInvalidArgument
	}
	var r *apiv1.GetMetaAuditResponse
	err := a.callSeed(ctx, func(s apiv1.AdminClient, c context.Context) error {
		var e error
		r, e = s.GetMetaAudit(c, &apiv1.GetMetaAuditRequest{ClusterUid: a.client.config.ClusterUID, AuditSequence: sequence, Consistency: consistencyProto(consistency)})
		return e
	})
	if err != nil {
		return MetaAudit{}, err
	}
	if r == nil {
		return MetaAudit{}, &OutcomeError{Outcome: OutcomeUnknown}
	}
	out := MetaAudit{Outcome: r.GetOutcome(), Observation: observation(r.GetObservation())}
	if v := r.GetAudit(); v != nil {
		out.Audit = AuditSummary{ActionID: v.GetActionId(), QueueUID: v.GetQueueUid(), NodeUID: v.GetNodeUid(), Revision: v.GetRevision(), Sequence: v.GetAuditSequence(), Principal: v.GetPrincipal(), Reason: v.GetReason(), Operation: v.GetOperation()}
		out.Position = position(v.GetPosition())
		out.Audit.AuditID = AuditIdentity{Position: out.Position}
		out.Result = adminResult(v.GetResult())
		out.BeforeRevision = v.GetBeforeRevision()
		out.AfterRevision = v.GetAfterRevision()
	}
	return out, nil
}
func (a *Admin) GetEnforcementStatus(ctx context.Context, actionID string, consistency Consistency, page PageRequest) (EnforcementStatus, error) {
	if a == nil || a.client == nil || actionID == "" || !validConsistency(consistency) || !validPage(page) {
		return EnforcementStatus{}, ErrInvalidArgument
	}
	var r *apiv1.GetEnforcementStatusResponse
	err := a.callSeed(ctx, func(s apiv1.AdminClient, c context.Context) error {
		var e error
		r, e = s.GetEnforcementStatus(c, &apiv1.GetEnforcementStatusRequest{ClusterUid: a.client.config.ClusterUID, ActionId: actionID, Consistency: consistencyProto(consistency), Limit: page.Limit, Cursor: append([]byte(nil), page.Cursor...)})
		return e
	})
	if err != nil {
		return EnforcementStatus{}, err
	}
	if r == nil {
		return EnforcementStatus{}, &OutcomeError{Outcome: OutcomeUnknown}
	}
	retirements, ok := enforcementRetirementsFromProto(r.GetRetirements())
	if !ok {
		return EnforcementStatus{}, &OutcomeError{Outcome: OutcomeUnknown}
	}
	out := EnforcementStatus{Outcome: r.GetOutcome(), Status: workflowView(r.GetStatus()), TargetCount: r.GetTargetCount(), MissingCount: r.GetMissingCount(), Page: queryPage(r.GetPage()), Observation: observation(r.GetObservation())}
	out.Retirements = retirements
	for _, m := range r.GetMissing() {
		if m != nil {
			out.Missing = append(out.Missing, MissingServiceInstance{NodeUID: m.GetNodeUid(), BootID: m.GetBootId(), ServiceEpoch: m.GetServiceEpoch()})
		}
	}
	return out, nil
}

func enforcementRetirementsFromProto(wire *apiv1.EnforcementRetirementDetails) (EnforcementRetirements, bool) {
	out := EnforcementRetirements{Truncated: wire.GetTruncated()}
	if len(wire.GetItems()) > 32 {
		return EnforcementRetirements{}, false
	}
	missingTotal := 0
	for _, item := range wire.GetItems() {
		if item.GetNodeUid() == "" || len(item.GetBootId()) != 32 || item.GetServiceEpoch() == 0 {
			return EnforcementRetirements{}, false
		}
		var bootID [16]byte
		if _, err := hex.Decode(bootID[:], []byte(item.GetBootId())); err != nil || bootID == ([16]byte{}) {
			return EnforcementRetirements{}, false
		}
		missing, count := item.GetMissing(), item.GetMissingCount()
		missingTotal += len(missing)
		if missingTotal > 128 || count > 1024 || uint32(len(missing)) > count || !out.Truncated && count != uint32(len(missing)) {
			return EnforcementRetirements{}, false
		}
		p, phase := item.GetCompletedAt(), item.GetPhase()
		switch phase {
		case "PENDING":
			if p != nil || count == 0 {
				return EnforcementRetirements{}, false
			}
		case "FENCED":
			if p.GetIndex() == 0 || p.GetOrdinal() != 0 || count != 0 {
				return EnforcementRetirements{}, false
			}
		case "STOPPED":
			if p != nil || count != 0 {
				return EnforcementRetirements{}, false
			}
		default:
			return EnforcementRetirements{}, false
		}
		mapped := EnforcementRetirement{NodeUID: item.GetNodeUid(), BootID: item.GetBootId(), ServiceEpoch: item.GetServiceEpoch(), Phase: phase, MissingCount: count}
		if p != nil {
			mapped.CompletedAt = &Position{Index: p.GetIndex(), Ordinal: p.GetOrdinal()}
		}
		for _, scope := range missing {
			if scope.GetQueueUid() == "" || scope.GetPartitionUid() == "" || scope.GetOwnerGroupUid() == "" || scope.GetLifecycleEpoch() == 0 || scope.GetPlacementEpoch() == 0 {
				return EnforcementRetirements{}, false
			}
			mapped.Missing = append(mapped.Missing, MissingServiceScope{QueueUID: scope.GetQueueUid(), PartitionUID: scope.GetPartitionUid(), OwnerGroupUID: scope.GetOwnerGroupUid(), LifecycleEpoch: scope.GetLifecycleEpoch(), PlacementEpoch: scope.GetPlacementEpoch()})
		}
		out.Items = append(out.Items, mapped)
	}
	return out, true
}
func (a *Admin) GetPolicyRolloutStatus(ctx context.Context, queue QueueRef, actionID string, consistency Consistency, page PageRequest) (PolicyRolloutStatus, error) {
	if a == nil || a.client == nil || queue.UID == "" || actionID == "" || !validConsistency(consistency) || !validPage(page) {
		return PolicyRolloutStatus{}, ErrInvalidArgument
	}
	var r *apiv1.GetPolicyRolloutStatusResponse
	err := a.callSeed(ctx, func(s apiv1.AdminClient, c context.Context) error {
		var e error
		r, e = s.GetPolicyRolloutStatus(c, &apiv1.GetPolicyRolloutStatusRequest{ClusterUid: a.client.config.ClusterUID, QueueUid: queue.UID, ActionId: actionID, Consistency: consistencyProto(consistency), Limit: page.Limit, Cursor: append([]byte(nil), page.Cursor...)})
		return e
	})
	if err != nil {
		return PolicyRolloutStatus{}, err
	}
	if r == nil {
		return PolicyRolloutStatus{}, &OutcomeError{Outcome: OutcomeUnknown}
	}
	return PolicyRolloutStatus{Outcome: r.GetOutcome(), Status: workflowView(r.GetStatus()), Page: queryPage(r.GetPage()), PendingPartitionUIDs: append([]string(nil), r.GetPendingPartitionUids()...), TargetCount: r.GetTargetCount(), MissingCount: r.GetMissingCount(), CommitPosition: position(r.GetCommitPosition()), DefinitionRevision: r.GetDefinitionRevision(), Observation: observation(r.GetObservation())}, nil
}
func (a *Admin) GetPartitionStatus(ctx context.Context, target QueueTarget, consistency Consistency) (PartitionStatusResult, error) {
	if err := validateAdminTarget(a, target); err != nil {
		return PartitionStatusResult{}, err
	}
	if !validConsistency(consistency) {
		return PartitionStatusResult{}, ErrInvalidArgument
	}
	var r *apiv1.GetPartitionStatusResponse
	route, err := a.callDataTarget(ctx, target, func(s apiv1.AdminClient, c context.Context) error {
		var e error
		r, e = s.GetPartitionStatus(c, &apiv1.GetPartitionStatusRequest{Target: targetProto(target), Consistency: consistencyProto(consistency)})
		return e
	})
	if err != nil {
		return PartitionStatusResult{}, err
	}
	if r == nil {
		return PartitionStatusResult{}, &OutcomeError{Outcome: OutcomeUnknown}
	}
	status := partitionStatus(r.GetStatus())
	if status == nil || !sameTarget(status.Target, target) || !validDataObservation(status.Observation, route, consistency) {
		return PartitionStatusResult{}, &OutcomeError{Outcome: OutcomeUnknown}
	}
	return PartitionStatusResult{Outcome: r.GetOutcome(), Status: status}, nil
}
func (a *Admin) GetQueueStatus(ctx context.Context, queue QueueRef, consistency Consistency) (QueueStatus, error) {
	if a == nil || a.client == nil || queue.UID == "" || !validConsistency(consistency) {
		return QueueStatus{}, ErrInvalidArgument
	}
	var r *apiv1.GetQueueStatusResponse
	err := a.callSeed(ctx, func(s apiv1.AdminClient, c context.Context) error {
		var e error
		r, e = s.GetQueueStatus(c, &apiv1.GetQueueStatusRequest{ClusterUid: a.client.config.ClusterUID, QueueUid: queue.UID, Consistency: consistencyProto(consistency)})
		return e
	})
	if err != nil {
		return QueueStatus{}, err
	}
	if r == nil || r.GetClusterUid() != a.client.config.ClusterUID || r.GetQueueUid() != queue.UID {
		return QueueStatus{}, &OutcomeError{Outcome: OutcomeUnknown}
	}
	out := QueueStatus{Outcome: r.GetOutcome(), ClusterUID: r.GetClusterUid(), QueueUID: r.GetQueueUid(), DefinitionRevision: r.GetDefinitionRevision(), MissingPartitionUIDs: append([]string(nil), r.GetMissingPartitionUids()...), Partial: r.GetPartial()}
	for _, p := range r.GetPartitions() {
		if v := partitionStatus(p); v != nil {
			if v.Target.ClusterUID != out.ClusterUID || v.Target.QueueUID != out.QueueUID {
				return QueueStatus{}, &OutcomeError{Outcome: OutcomeUnknown}
			}
			out.Partitions = append(out.Partitions, *v)
		}
	}
	return out, nil
}
func (a *Admin) GetNodeStatus(ctx context.Context) (NodeStatus, error) {
	if a == nil || a.client == nil {
		return NodeStatus{}, ErrInvalidArgument
	}
	var r *apiv1.GetNodeStatusResponse
	err := a.callSeed(ctx, func(s apiv1.AdminClient, c context.Context) error {
		var e error
		r, e = s.GetNodeStatus(c, &apiv1.GetNodeStatusRequest{ClusterUid: a.client.config.ClusterUID})
		return e
	})
	if err != nil {
		return NodeStatus{}, err
	}
	if r == nil || r.GetClusterUid() != a.client.config.ClusterUID || r.GetNodeUid() == "" || r.GetObservation() == nil || r.GetObservation().GetSourceNodeUid() != r.GetNodeUid() || r.GetConsistency() != apiv1.Consistency_CONSISTENCY_EVENTUAL || !validNodeAuthorityProgress(r) {
		return NodeStatus{}, &OutcomeError{Outcome: OutcomeUnknown}
	}
	return NodeStatus{ClusterUID: r.GetClusterUid(), NodeUID: r.GetNodeUid(), ServiceEpoch: r.GetServiceEpoch(), RuntimePhase: r.GetRuntimePhase(), ManagementInstalled: r.GetManagementInstalled(), ManagementReady: r.GetManagementReady(), DataInstalled: r.GetDataInstalled(), DataReady: r.GetDataReady(), Observation: observation(r.GetObservation()), Consistency: consistencyFromProto(r.GetConsistency()), ObservedAt: r.GetObservedAt(), ProcessHeapBytes: r.GetProcessHeapBytes(), ProcessHeapBytesKnown: r.GetProcessHeapBytesKnown(), GoroutineCount: r.GetGoroutineCount(), GoroutineCountKnown: r.GetGoroutineCountKnown(), DiskFreeBytes: r.GetDiskFreeBytes(), DiskFreeBytesKnown: r.GetDiskFreeBytesKnown(), StorageBytes: r.GetStorageBytes(), StorageBytesKnown: r.GetStorageBytesKnown()}, nil
}

func validNodeAuthorityProgress(r *apiv1.GetNodeStatusResponse) bool {
	if r.GetManagementReady() && !r.GetManagementInstalled() || r.GetDataReady() && !r.GetDataInstalled() {
		return false
	}
	ready := r.GetManagementReady() || r.GetDataReady()
	switch r.GetRuntimePhase() {
	case "BOOTSTRAPPING":
		return r.GetServiceEpoch() == 0 && !ready
	case "CLAIMED":
		return r.GetServiceEpoch() != 0 && !ready
	case "REGISTERED":
		return r.GetServiceEpoch() != 0
	case "STOPPING", "SEALED":
		return !ready
	default:
		return false
	}
}

func (a *Admin) callSeed(ctx context.Context, call func(apiv1.AdminClient, context.Context) error) error {
	if a == nil || a.client == nil || ctx == nil {
		return ErrInvalidArgument
	}
	var last error
	for _, seed := range a.client.config.Seeds {
		callCtx, done, err := a.client.beginCall(ctx)
		if err != nil {
			return err
		}
		stub := a.client.adminStub
		if stub == nil {
			var remote *remote
			remote, err = a.client.ensureRemote(seed.Admin)
			if err == nil {
				stub = remote.admin
			}
		}
		if err == nil {
			err = call(stub, callCtx)
		}
		done()
		if err == nil {
			return nil
		}
		last = &OutcomeError{Outcome: OutcomeUnknown}
	}
	if last != nil {
		return last
	}
	return &OutcomeError{Outcome: OutcomeNotSent}
}

func (a *Admin) callDataTarget(ctx context.Context, target QueueTarget, call func(apiv1.AdminClient, context.Context) error) (PartitionRoute, error) {
	if a == nil || a.client == nil || ctx == nil || call == nil {
		return PartitionRoute{}, ErrInvalidArgument
	}
	if a.client.adminStub != nil {
		callCtx, done, err := a.client.beginCall(ctx)
		if err != nil {
			return PartitionRoute{}, err
		}
		defer done()
		if err := call(a.client.adminStub, callCtx); err != nil {
			return PartitionRoute{}, queryDiagnosticUnknown("rpc", queryDiagnosticCode(err), codes.OK, 1)
		}
		return PartitionRoute{}, nil
	}
	a.client.mu.Lock()
	queueCache := a.client.routes[target.QueueUID]
	a.client.mu.Unlock()
	hadQueueCache := false
	if queueCache != nil {
		_, hadQueueCache = queueCache.Load()
	}
	startedAny := false
	previousRPC := codes.OK
	for attempt := 0; attempt < 2; attempt++ {
		route, err := a.client.dataRouteForTarget(ctx, target, attempt > 0)
		if err != nil {
			if attempt == 0 && hadQueueCache && errors.Is(err, errTargetRouteNotReady) {
				continue // 只有已缓存的同身份NotReady路由才触发一次只读刷新。
			}
			if startedAny {
				return PartitionRoute{}, queryDiagnosticUnknown("route_refresh", queryDiagnosticCode(err), previousRPC, attempt+1)
			}
			if errors.Is(err, errTargetRouteNotReady) {
				return PartitionRoute{}, &OutcomeError{Outcome: OutcomeNotSent}
			}
			return PartitionRoute{}, err
		}
		callCtx, done, err := a.client.beginCall(ctx)
		if err != nil {
			if startedAny {
				return PartitionRoute{}, queryDiagnosticUnknown("call_begin", queryDiagnosticCode(err), previousRPC, attempt+1)
			}
			return PartitionRoute{}, err
		}
		remote, err := a.client.ensureRemote(route.LeaderAdminEndpoint)
		if err != nil {
			done()
			if startedAny {
				return PartitionRoute{}, queryDiagnosticUnknown("connection", queryDiagnosticCode(err), previousRPC, attempt+1)
			}
			return PartitionRoute{}, ErrNotSent
		}
		startedAny = true
		err = call(remote.admin, callCtx)
		done()
		if err != nil {
			if attempt == 0 {
				previousRPC = queryDiagnosticCode(err)
				continue // 查询可重试一次；写操作仍不走此路径。
			}
			return PartitionRoute{}, queryDiagnosticUnknown("rpc", queryDiagnosticCode(err), previousRPC, attempt+1)
		}
		return route, nil
	}
	return PartitionRoute{}, &OutcomeError{Outcome: OutcomeUnknown}
}

func validDataObservation(observation Observation, route PartitionRoute, consistency Consistency) bool {
	return dataObservationFailure(observation, route, consistency) == ""
}

func dataObservationFailure(observation Observation, route PartitionRoute, consistency Consistency) string {
	if route.OwnerGroupUID == "" { // adminStub 是既有单元测试注入点，不代表网络权威来源。
		return ""
	}
	if observation.OwnerGroupUID != route.OwnerGroupUID {
		return "observation_owner"
	}
	if observation.SourceNodeUID != route.LeaderNodeUID {
		return "observation_source"
	}
	if observation.ObservedTerm == 0 || observation.ObservedTerm < route.LeaderTerm {
		return "observation_term"
	}
	if observation.Consistency != consistency {
		return "observation_consistency"
	}
	if observation.AppliedIndex > observation.CommitIndex {
		return "observation_indices"
	}
	if consistency == ConsistencyLinearizable {
		if observation.ReadIndex == 0 || observation.ReadIndex > observation.AppliedIndex || observation.ReadIndex > observation.CommitIndex {
			return "observation_indices"
		}
		return ""
	}
	// EVENTUAL 读取不提供线性读屏障，因此其 ReadIndex 必须保持零。
	if consistency != ConsistencyEventual || observation.ReadIndex != 0 {
		return "observation_indices"
	}
	return ""
}

func queryDiagnosticUnknown(stage string, code, previousRPC codes.Code, attempt int) error {
	return fmt.Errorf("readonly query stage=%s code=%s previous_rpc=%s attempt=%d: %w", stage, code, previousRPC, attempt, &OutcomeError{Outcome: OutcomeUnknown})
}

func queryDiagnosticCode(err error) codes.Code {
	if err == nil {
		return codes.OK
	}
	if errors.Is(err, context.Canceled) {
		return codes.Canceled
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return codes.DeadlineExceeded
	}
	code := status.Code(err)
	switch code {
	case codes.Canceled, codes.InvalidArgument, codes.DeadlineExceeded, codes.NotFound, codes.AlreadyExists,
		codes.PermissionDenied, codes.ResourceExhausted, codes.FailedPrecondition, codes.Aborted,
		codes.OutOfRange, codes.Unimplemented, codes.Unauthenticated, codes.Internal, codes.Unavailable, codes.DataLoss:
		return code
	default:
		return codes.Unknown
	}
}

func (a *Admin) dataWrite(ctx context.Context, target QueueTarget, actionID string, invoke func(apiv1.AdminClient, context.Context) (*apiv1.AdminOperationResult, error)) (AdminResult, error) {
	if a == nil || a.client == nil || ctx == nil || !validAction(actionID, "x") || invoke == nil {
		return AdminResult{Outcome: OutcomeNotSent}, ErrInvalidArgument
	}
	if a.client.adminStub != nil {
		return a.write(ctx, actionID, "", invoke)
	}
	var rejected AdminResult
	for attempt := 0; attempt < 2; attempt++ {
		route, err := a.client.dataRouteForTarget(ctx, target, attempt > 0)
		if err != nil {
			if attempt == 1 && rejected.Outcome == OutcomeKnownRejected {
				return rejected, resultAdminError(rejected)
			}
			if errors.Is(err, errTargetRouteNotReady) {
				return AdminResult{Outcome: OutcomeNotSent}, ErrNotSent
			}
			return AdminResult{Outcome: OutcomeNotSent}, err
		}
		callCtx, done, err := a.client.beginCall(ctx)
		if err != nil {
			if rejected.Outcome == OutcomeKnownRejected {
				return rejected, resultAdminError(rejected)
			}
			return AdminResult{Outcome: OutcomeNotSent}, err
		}
		remote, remoteErr := a.client.ensureRemote(route.LeaderAdminEndpoint)
		if remoteErr != nil {
			done()
			if rejected.Outcome == OutcomeKnownRejected {
				return rejected, resultAdminError(rejected)
			}
			return AdminResult{Outcome: OutcomeNotSent}, ErrNotSent
		}
		response, invokeErr := invoke(remote.admin, callCtx)
		done()
		if invokeErr != nil {
			return AdminResult{Outcome: OutcomeUnknown}, &OutcomeError{Outcome: OutcomeUnknown}
		}
		result := adminResult(response)
		dataMetaRoute := metaRoute{endpoint: route.LeaderAdminEndpoint, nodeUID: route.LeaderNodeUID, metaGroupUID: route.OwnerGroupUID, term: route.LeaderTerm}
		if result.QueueUID != target.QueueUID || !validAdminReply(result, a.client.config.ClusterUID, actionID, route.OwnerGroupUID, dataMetaRoute) {
			return AdminResult{Outcome: OutcomeUnknown, Code: result.Code}, &OutcomeError{Outcome: OutcomeUnknown}
		}
		if result.Code == apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_NOT_LEADER && attempt == 0 {
			rejected = result
			continue
		}
		return result, resultAdminError(result)
	}
	return AdminResult{Outcome: OutcomeUnknown}, &OutcomeError{Outcome: OutcomeUnknown}
}

func (a *Admin) write(ctx context.Context, actionID, owner string, invoke func(apiv1.AdminClient, context.Context) (*apiv1.AdminOperationResult, error)) (AdminResult, error) {
	if a == nil || a.client == nil || ctx == nil || !validAction(actionID, "x") {
		return AdminResult{Outcome: OutcomeNotSent}, ErrInvalidArgument
	}
	var rejected AdminResult
	for attempt := 0; attempt < 2; attempt++ {
		route, err := a.client.discoverMetaRoute(ctx, attempt > 0)
		if err != nil {
			if attempt == 1 && rejected.Outcome == OutcomeKnownRejected {
				return rejected, resultAdminError(rejected)
			}
			if attempt == 0 {
				return AdminResult{Outcome: OutcomeNotSent}, err
			}
			return AdminResult{Outcome: OutcomeUnknown}, &OutcomeError{Outcome: OutcomeUnknown}
		}
		callCtx, done, err := a.client.beginCall(ctx)
		if err != nil {
			return AdminResult{Outcome: OutcomeNotSent}, err
		}
		stub := a.client.adminStub
		started := false
		if stub == nil {
			var remote *remote
			remote, err = a.client.ensureRemote(route.endpoint)
			if err == nil {
				stub = remote.admin
			}
		}
		var response *apiv1.AdminOperationResult
		if err == nil {
			started = true
			response, err = invoke(stub, callCtx)
		}
		done()
		if err != nil {
			if !started {
				return AdminResult{Outcome: OutcomeNotSent}, ErrNotSent
			}
			return AdminResult{Outcome: OutcomeUnknown}, fmt.Errorf("admin write stage=rpc code=%s: %w", queryDiagnosticCode(err), &OutcomeError{Outcome: OutcomeUnknown})
		}
		result := adminResult(response)
		expectedOwner := owner
		if expectedOwner == "" {
			expectedOwner = route.metaGroupUID
		}
		if !validAdminReply(result, a.client.config.ClusterUID, actionID, expectedOwner, route) {
			return AdminResult{Outcome: OutcomeUnknown, Code: result.Code}, fmt.Errorf("admin write stage=reply: %w", &OutcomeError{Outcome: OutcomeUnknown})
		}
		if result.Code == apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_NOT_LEADER && attempt == 0 {
			rejected = result
			continue
		}
		return result, resultAdminError(result)
	}
	return AdminResult{Outcome: OutcomeUnknown}, &OutcomeError{Outcome: OutcomeUnknown}
}

func (c *Client) discoverCluster(ctx context.Context) (ClusterDescription, error) {
	if ctx == nil {
		return ClusterDescription{}, ErrInvalidArgument
	}
	var last error
	for _, seed := range c.config.Seeds {
		callCtx, done, err := c.beginCall(ctx)
		if err != nil {
			return ClusterDescription{}, err
		}
		discoveryCtx, cancel := context.WithTimeout(callCtx, c.config.DiscoveryTimeout)
		var response *apiv1.DescribeClusterResponse
		if c.adminStub != nil {
			response, err = c.adminStub.DescribeCluster(discoveryCtx, &apiv1.DescribeClusterRequest{ClusterUid: c.config.ClusterUID})
		} else if c.rpc != nil {
			response, err = c.rpc.DescribeCluster(discoveryCtx, &apiv1.DescribeClusterRequest{ClusterUid: c.config.ClusterUID})
		} else {
			var remote *remote
			remote, err = c.ensureRemote(seed.Admin)
			if err == nil {
				response, err = remote.admin.DescribeCluster(discoveryCtx, &apiv1.DescribeClusterRequest{ClusterUid: c.config.ClusterUID})
			}
		}
		cancel()
		done()
		if err != nil {
			last = &OutcomeError{Outcome: OutcomeUnknown}
			continue
		}
		description, route, parseErr := clusterDescriptionFromProto(response, c.config.ClusterUID)
		if parseErr != nil {
			last = ErrInvalidArgument
			continue
		}
		c.mu.Lock()
		c.metaRoute = &route
		c.mu.Unlock()
		return description, nil
	}
	if last != nil {
		return ClusterDescription{}, last
	}
	return ClusterDescription{}, &OutcomeError{Outcome: OutcomeNotSent}
}

func (c *Client) discoverMetaRoute(ctx context.Context, force bool) (metaRoute, error) {
	c.mu.Lock()
	cached := c.metaRoute
	c.mu.Unlock()
	if cached != nil && !force {
		return *cached, nil
	}
	_, err := c.discoverCluster(ctx)
	if err != nil {
		return metaRoute{}, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.metaRoute == nil {
		return metaRoute{}, ErrOutcomeUnknown
	}
	return *c.metaRoute, nil
}

func clusterDescriptionFromProto(response *apiv1.DescribeClusterResponse, clusterUID string) (ClusterDescription, metaRoute, error) {
	if response == nil || response.GetClusterUid() != clusterUID || response.GetMetaGroupUid() == "" || response.GetObservation() == nil {
		return ClusterDescription{}, metaRoute{}, ErrInvalidArgument
	}
	nodes := make(map[string]*apiv1.NodeEndpoint)
	description := ClusterDescription{ClusterUID: response.GetClusterUid(), MetaGroupUID: response.GetMetaGroupUid(), MetaLeaderNodeUID: response.GetMetaLeaderNodeUid(), MetaLeaderAdminEndpoint: response.GetMetaLeaderAdminEndpoint(), MetaLeaderTerm: response.GetMetaLeaderTerm(), Observation: observation(response.GetObservation())}
	for _, n := range response.GetNodes() {
		if n == nil || n.GetNodeUid() == "" {
			return ClusterDescription{}, metaRoute{}, ErrInvalidArgument
		}
		if _, ok := nodes[n.GetNodeUid()]; ok {
			return ClusterDescription{}, metaRoute{}, ErrInvalidArgument
		}
		nodes[n.GetNodeUid()] = n
		node := NodeDescription{NodeUID: n.GetNodeUid(), ClientEndpoint: n.GetClient(), AdminEndpoint: n.GetAdmin(), RaftEndpoint: n.GetRaft(), DeclaredState: n.GetDeclaredState(), Revision: n.GetRevision()}
		if attributes := n.GetAttributes(); attributes != nil {
			if n.GetRevision() == 0 {
				return ClusterDescription{}, metaRoute{}, ErrInvalidArgument
			}
			parsed, ok := nodeAttributesFromProto(attributes)
			if !ok {
				return ClusterDescription{}, metaRoute{}, ErrInvalidArgument
			}
			node.Attributes = &parsed
		}
		description.Nodes = append(description.Nodes, node)
	}
	obs := response.GetObservation()
	observer := nodes[obs.GetSourceNodeUid()]
	if observer == nil || obs.GetMetaGroupUid() != response.GetMetaGroupUid() {
		return ClusterDescription{}, metaRoute{}, ErrInvalidArgument
	}
	leader := nodes[response.GetMetaLeaderNodeUid()]
	endpoint, err := normalizeEndpoint(response.GetMetaLeaderAdminEndpoint())
	if err != nil || leader == nil || response.GetMetaLeaderTerm() == 0 || leader.GetAdmin() == "" {
		return ClusterDescription{}, metaRoute{}, ErrInvalidArgument
	}
	registered, err := normalizeEndpoint(leader.GetAdmin())
	if err != nil || registered != endpoint {
		return ClusterDescription{}, metaRoute{}, ErrInvalidArgument
	}
	return description, metaRoute{endpoint: endpoint, nodeUID: leader.GetNodeUid(), metaGroupUID: response.GetMetaGroupUid(), term: response.GetMetaLeaderTerm()}, nil
}

func nodeAttributesFromProto(attributes *apiv1.NodeAttributes) (NodeAttributes, bool) {
	if attributes == nil || !attributes.GetController() && !attributes.GetData() {
		return NodeAttributes{}, false
	}
	faultDomain := attributes.GetFaultDomain()
	source := attributes.GetSource()
	if !utf8.ValidString(faultDomain) || len(faultDomain) > 128 || strings.TrimSpace(faultDomain) != faultDomain {
		return NodeAttributes{}, false
	}
	for _, r := range faultDomain {
		if unicode.IsControl(r) {
			return NodeAttributes{}, false
		}
	}
	switch source {
	case string(NodeAttributesInitialCatalog):
		if faultDomain == "" {
			return NodeAttributes{}, false
		}
	case string(NodeAttributesControlCatalog):
	default:
		return NodeAttributes{}, false
	}
	return NodeAttributes{Controller: attributes.GetController(), Data: attributes.GetData(), FaultDomain: faultDomain, Source: NodeAttributesSource(source)}, true
}

func validAdminReply(result AdminResult, cluster, action, owner string, route metaRoute) bool {
	if result.Outcome == OutcomeUnknown || result.ClusterUID != cluster || result.ActionID != action {
		return false
	}
	if owner == "" {
		owner = route.metaGroupUID
	}
	if owner == "" || result.OwnerGroupUID != owner {
		return false
	}
	switch result.Code {
	case apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_APPLIED, apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_ALREADY_APPLIED:
		return result.Outcome == OutcomeKnownApplied && result.AppliedPosition.Index > 0 && result.AuditSequence > 0
	case apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_NOT_LEADER:
		// 只有带有实际观察 term 的、身份匹配的未接纳拒绝才允许触发一次刷新。
		return result.Outcome == OutcomeKnownRejected && result.ObservedTerm > 0 && result.AuditSequence == 0 && result.AppliedPosition == (Position{})
	case apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_CONFLICT,
		apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_REJECTED,
		apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_NOT_READY,
		apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_NODE_OVERLOADED,
		apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_UNAUTHENTICATED,
		apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_PERMISSION_DENIED:
		return result.Outcome == OutcomeKnownRejected
	default:
		return false
	}
}
func resultAdminError(result AdminResult) error {
	if result.Outcome == OutcomeKnownRejected {
		return &OutcomeError{Outcome: OutcomeKnownRejected}
	}
	if result.Outcome == OutcomeUnknown {
		return &OutcomeError{Outcome: OutcomeUnknown}
	}
	return nil
}
func adminResult(r *apiv1.AdminOperationResult) AdminResult {
	if r == nil {
		return AdminResult{Outcome: OutcomeUnknown}
	}
	out := AdminResult{Code: r.GetCode(), ClusterUID: r.GetClusterUid(), OwnerGroupUID: r.GetOwnerGroupUid(), ActionID: r.GetActionId(), QueueUID: r.GetQueueUid(), NodeUID: r.GetNodeUid(), LeaderAdminEndpoint: r.GetLeaderAdminEndpoint(), LeaderNodeUID: r.GetLeaderNodeUid(), ObservedTerm: r.GetObservedTerm(), AuditSequence: r.GetAuditSequence(), Revision: r.GetRevision(), AppliedPosition: position(r.GetAppliedPosition())}
	switch r.GetCode() {
	case apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_APPLIED, apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_ALREADY_APPLIED:
		out.Outcome = OutcomeKnownApplied
	case apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_UNKNOWN, apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_UNSPECIFIED:
		out.Outcome = OutcomeUnknown
	case apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_CONFLICT,
		apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_REJECTED,
		apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_NOT_LEADER,
		apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_NOT_READY,
		apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_NODE_OVERLOADED,
		apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_UNAUTHENTICATED,
		apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_PERMISSION_DENIED:
		out.Outcome = OutcomeKnownRejected
	default:
		out.Outcome = OutcomeUnknown
	}
	return out
}
func businessResult(r *apiv1.OperationResult) Result {
	if r == nil {
		return Result{Outcome: OutcomeUnknown}
	}
	target := targetFromProto(r.GetTarget())
	return resultFromOperation(target, r)
}
func validAction(action, reason string) bool {
	return strings.TrimSpace(action) != "" && len(action) <= 256 && strings.TrimSpace(reason) != "" && len(reason) <= 1024
}
func validPage(p PageRequest) bool { return p.Limit > 0 && p.Limit <= 256 && len(p.Cursor) <= 4096 }
func validateAdminTarget(a *Admin, target QueueTarget) error {
	if a == nil || a.client == nil || target.ClusterUID != a.client.config.ClusterUID || target.QueueUID == "" || target.PartitionUID == "" || target.PlacementEpoch == 0 {
		return ErrInvalidArgument
	}
	return nil
}
func validConsistency(c Consistency) bool {
	return c == ConsistencyEventual || c == ConsistencyLinearizable
}
func consistencyProto(c Consistency) apiv1.Consistency {
	if c == ConsistencyLinearizable {
		return apiv1.Consistency_CONSISTENCY_LINEARIZABLE
	}
	if c == ConsistencyEventual {
		return apiv1.Consistency_CONSISTENCY_EVENTUAL
	}
	return apiv1.Consistency_CONSISTENCY_UNSPECIFIED
}
func consistencyFromProto(c apiv1.Consistency) Consistency {
	if c == apiv1.Consistency_CONSISTENCY_LINEARIZABLE {
		return ConsistencyLinearizable
	}
	return ConsistencyEventual
}
func policyProto(p QueuePolicy) *apiv1.TaskPolicy {
	return &apiv1.TaskPolicy{MaxDeliveryAttempts: p.MaxDeliveryAttempts, LeaseDurationNanos: p.LeaseDurationNanos, RetryAlgorithm: p.RetryAlgorithm, RetryBaseDelayNanos: p.RetryBaseDelayNanos, RetryMultiplier: p.RetryMultiplier, RetryMaxDelayNanos: p.RetryMaxDelayNanos, TerminalResultRetentionNanos: p.TerminalResultRetentionNanos, RedriveCooldownNanos: p.RedriveCooldownNanos, MaxMessageBytes: p.MaxMessageBytes, PolicyVersion: p.PolicyVersion}
}
func taskView(t *apiv1.TaskSummary) *TaskView {
	if t == nil {
		return nil
	}
	out := &TaskView{Entry: entryFromProto(t.GetEntryId()), BodySize: t.GetBodySize(), State: t.GetState(), Generation: t.GetGeneration(), DeliveryCount: t.GetDeliveryCount(), ReadySequence: position(t.GetReadySequence()), LeaseRevision: t.GetLeaseRevision(), LeaseDurationNanos: t.GetLeaseDurationNanos(), RetryGeneration: t.GetRetryGeneration(), RetryDelayNanos: t.GetRetryDelayNanos(), TerminalSequence: t.GetTerminalSequence()}
	if m := t.GetMetadata(); m != nil {
		out.Metadata = TaskMetadata{MessageID: m.GetMessageId(), RoutingKey: m.GetRoutingKey(), ContentType: m.GetContentType(), CorrelationID: m.GetCorrelationId(), ProducedAt: m.GetProducedAt(), TraceParent: m.GetTraceParent(), TraceState: m.GetTraceState(), BusinessVersion: m.GetBusinessVersion()}
		for _, h := range m.GetHeaders() {
			if h != nil {
				out.Metadata.Headers = append(out.Metadata.Headers, Header{Key: h.GetKey(), Value: h.GetValue()})
			}
		}
	}
	return out
}
func queryPage(p *apiv1.QueryPage) QueryPage {
	if p == nil {
		return QueryPage{}
	}
	return QueryPage{Cursor: append([]byte(nil), p.GetCursor()...), LastSequence: p.GetLastSequence(), PrunedThrough: p.GetPrunedThrough(), PrunedAt: position(p.GetPrunedAt()), HasMore: p.GetHasMore()}
}
func observation(o *apiv1.Observation) Observation {
	if o == nil {
		return Observation{}
	}
	return Observation{OwnerGroupUID: o.GetOwnerGroupUid(), SourceNodeUID: o.GetSourceNodeUid(), MetaGroupUID: o.GetMetaGroupUid(), ObservedTerm: o.GetObservedTerm(), CommitIndex: o.GetCommitIndex(), AppliedIndex: o.GetAppliedIndex(), ReadIndex: o.GetReadIndex(), Consistency: consistencyFromProto(o.GetConsistency())}
}
func workflowView(w *apiv1.AdminWorkflowStatus) AdminWorkflow {
	if w == nil {
		return AdminWorkflow{}
	}
	return AdminWorkflow{ActionID: w.GetActionId(), Code: w.GetCode(), Revision: w.GetRevision(), AppliedIndex: w.GetAppliedIndex(), CompletedIndex: w.GetCompletedIndex(), Summary: w.GetSummary()}
}
func partitionStatus(p *apiv1.PartitionStatus) *PartitionStatus {
	if p == nil {
		return nil
	}
	out := &PartitionStatus{Target: targetFromProto(p.GetTarget()), Observation: observation(p.GetObservation()), AvailableCount: p.GetAvailableCount(), AvailableCountKnown: p.GetAvailableCountKnown(), LeasedCount: p.GetLeasedCount(), LeasedCountKnown: p.GetLeasedCountKnown(), RetryPendingCount: p.GetRetryPendingCount(), RetryPendingCountKnown: p.GetRetryPendingCountKnown(), DLQCount: p.GetDlqCount(), DLQCountKnown: p.GetDlqCountKnown(), CompletedCount: p.GetCompletedCount(), CompletedCountKnown: p.GetCompletedCountKnown(), DiscardedCount: p.GetDiscardedCount(), DiscardedCountKnown: p.GetDiscardedCountKnown()}
	if m := p.GetLocalMetrics(); m != nil {
		out.LocalMetrics = &LocalPartitionMetrics{Consistency: consistencyFromProto(m.GetConsistency()), ObservedAt: m.GetObservedAt(), SnapshotIndex: m.GetSnapshotIndex(), PendingCount: m.GetPendingCount(), PendingCountKnown: m.GetPendingCountKnown(), PendingBytes: m.GetPendingBytes(), PendingBytesKnown: m.GetPendingBytesKnown(), Waiters: m.GetWaiters(), WaitersKnown: m.GetWaitersKnown(), LagEntries: m.GetLagEntries(), LagEntriesKnown: m.GetLagEntriesKnown()}
	}
	return out
}
func position(p *apiv1.Position) Position {
	if p == nil {
		return Position{}
	}
	return Position{Index: p.GetIndex(), Ordinal: p.GetOrdinal()}
}
func auditID(a *apiv1.AuditID) AuditIdentity {
	if a == nil {
		return AuditIdentity{}
	}
	return AuditIdentity{OwnerGroupUID: a.GetOwnerGroupUid(), Position: position(a.GetPosition())}
}
