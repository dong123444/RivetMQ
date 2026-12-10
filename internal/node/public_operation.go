package node

import (
	"context"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"github.com/dong123444/RivetMQ/internal/apicontract"
	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (r *Runtime) publicGetOperation(ctx context.Context, session auth.Session, wire *apiv1.GetOperationRequest) (*apiv1.GetOperationResponse, error) {
	if wire.GetClusterUid() != string(r.options.ClusterUID) {
		return nil, status.Error(codes.InvalidArgument, "invalid cluster")
	}
	proof, err := r.readPublicMeta(ctx, session, metastore.Query{Kind: metastore.QueryOperation, ActionID: meta.ActionID(wire.GetOperationId())})
	if err != nil {
		return nil, err
	}
	response := &apiv1.GetOperationResponse{
		ClusterUid: string(r.options.ClusterUID), MetaGroupUid: string(r.options.MetaGroupUID), OperationId: wire.GetOperationId(),
		Observation: publicMetaObservationProto(r, proof), Outcome: apiv1.QueryOutcome_QUERY_OUTCOME_NOT_FOUND,
	}
	if proof.Value.Found != (proof.Value.Operation != nil) {
		return nil, status.Error(codes.Internal, "internal service error")
	}
	if proof.Value.Found {
		operation, err := publicOperationViewProto(r.options.ClusterUID, r.options.MetaGroupUID, *proof.Value.Operation)
		if err != nil {
			return nil, status.Error(codes.Internal, "internal service error")
		}
		response.Outcome = apiv1.QueryOutcome_QUERY_OUTCOME_OK
		response.Operation = operation
	}
	if err := apicontract.ValidateGetOperationResponse(response, string(r.options.ClusterUID), string(r.options.MetaGroupUID), wire.GetOperationId()); err != nil {
		return nil, status.Error(codes.Internal, "internal service error")
	}
	return response, nil
}

func publicOperationViewProto(cluster meta.ClusterUID, group meta.MetaGroupUID, view meta.OperationView) (*apiv1.OperationView, error) {
	if err := view.Validate(); err != nil || view.ClusterUID != cluster || view.MetaGroupUID != group {
		return nil, status.Error(codes.Internal, "internal service error")
	}
	operation := &apiv1.OperationView{
		ClusterUid: string(view.ClusterUID), MetaGroupUid: string(view.MetaGroupUID), OperationId: string(view.OperationID), Kind: string(view.Kind),
		Source: operationSourceProto(view.Source), FirstResult: adminResultFromMeta(cluster, group, view.FirstResult),
		ExecutionAvailability: apiv1.OperationExecutionAvailability_OPERATION_EXECUTION_AVAILABILITY_NOT_PROVIDED,
	}
	if operation.GetSource() == apiv1.OperationSource_OPERATION_SOURCE_UNSPECIFIED {
		return nil, status.Error(codes.Internal, "internal service error")
	}
	if view.Execution != nil {
		var phase apiv1.OperationPhase
		switch view.Execution.Phase {
		case "PLANNED":
			phase = apiv1.OperationPhase_OPERATION_PHASE_PLANNED
		case "ENROLLED":
			phase = apiv1.OperationPhase_OPERATION_PHASE_ENROLLED
		case "ACTIVATED":
			phase = apiv1.OperationPhase_OPERATION_PHASE_ACTIVATED
		case "MANAGEMENT_ACTIVE":
			phase = apiv1.OperationPhase_OPERATION_PHASE_MANAGEMENT_ACTIVE
		case "LEARNER_CAUGHT_UP":
			phase = apiv1.OperationPhase_OPERATION_PHASE_LEARNER_CAUGHT_UP
		case "JOINT_COMMITTED":
			phase = apiv1.OperationPhase_OPERATION_PHASE_JOINT_COMMITTED
		case "CLEANUP_PENDING":
			phase = apiv1.OperationPhase_OPERATION_PHASE_CLEANUP_PENDING
		case "COMPLETED":
			phase = apiv1.OperationPhase_OPERATION_PHASE_COMPLETED
		default:
			return nil, status.Error(codes.Internal, "internal service error")
		}
		operation.ExecutionAvailability = apiv1.OperationExecutionAvailability_OPERATION_EXECUTION_AVAILABILITY_AVAILABLE
		operation.Execution = &apiv1.OperationExecution{Revision: view.Execution.Revision, Phase: phase, Completed: view.Execution.Completed}
	}
	return operation, nil
}

func operationSourceProto(source meta.OperationSource) apiv1.OperationSource {
	switch source {
	case meta.OperationSourceLegacyMeta:
		return apiv1.OperationSource_OPERATION_SOURCE_LEGACY_META_ACTION
	case meta.OperationSourceControlOperation:
		return apiv1.OperationSource_OPERATION_SOURCE_CONTROL_OPERATION
	default:
		return apiv1.OperationSource_OPERATION_SOURCE_UNSPECIFIED
	}
}
