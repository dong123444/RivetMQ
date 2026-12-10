package client

import (
	"context"
	"strings"
	"unicode"
	"unicode/utf8"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"github.com/dong123444/RivetMQ/internal/apicontract"
)

// OperationExecution 是操作执行状态的只读快照。
type OperationExecution struct {
	Revision  uint64
	Phase     string
	Completed bool
}

// Operation 是 Meta 操作首次结果及其可用执行视图。
type Operation struct {
	ClusterUID, MetaGroupUID, OperationID, Kind, Source string
	FirstResult                                         AdminResult
	Execution                                           *OperationExecution
}

// OperationQuery 是对 Meta 操作命名空间的一次线性一致读取。
type OperationQuery struct {
	Outcome     QueryOutcome
	Observation Observation
	Operation   *Operation
}

// GetOperation 按原操作 ID 查询 Meta 首次回执及可用的执行状态。
func (a *Admin) GetOperation(ctx context.Context, operationID string) (OperationQuery, error) {
	if a == nil || a.client == nil || ctx == nil || !validOperationID(operationID) {
		return OperationQuery{}, ErrInvalidArgument
	}

	route, err := a.client.discoverMetaRoute(ctx, false)
	if err != nil {
		return OperationQuery{}, err
	}

	var response *apiv1.GetOperationResponse
	read := func(stub apiv1.AdminClient, callCtx context.Context) error {
		var callErr error
		response, callErr = stub.GetOperation(callCtx, &apiv1.GetOperationRequest{
			ClusterUid:  a.client.config.ClusterUID,
			OperationId: operationID,
		})
		return callErr
	}
	if a.client.adminStub != nil {
		err = a.callSeed(ctx, read)
	} else {
		// DATA seed 可以发现 Meta，却不提供一般操作查询。沿已确认的 Meta endpoint 读取。
		remote, lookupErr := a.client.ensureRemote(route.endpoint)
		if lookupErr != nil {
			return OperationQuery{}, lookupErr
		}
		callCtx, done, callErr := a.client.beginCall(ctx)
		if callErr != nil {
			return OperationQuery{}, callErr
		}
		err = read(remote.admin, callCtx)
		done()
		if err != nil {
			err = a.callSeed(ctx, read)
		}
	}
	if err != nil {
		return OperationQuery{}, err
	}
	if apicontract.ValidateGetOperationResponse(response, a.client.config.ClusterUID, route.metaGroupUID, operationID) != nil {
		return OperationQuery{}, &OutcomeError{Outcome: OutcomeUnknown}
	}

	out := OperationQuery{
		Outcome:     response.GetOutcome(),
		Observation: observation(response.GetObservation()),
	}
	if wire := response.GetOperation(); wire != nil {
		source, ok := operationSourceName(wire.GetSource())
		if !ok {
			return OperationQuery{}, &OutcomeError{Outcome: OutcomeUnknown}
		}
		out.Operation = &Operation{
			ClusterUID:   wire.GetClusterUid(),
			MetaGroupUID: wire.GetMetaGroupUid(),
			OperationID:  wire.GetOperationId(),
			Kind:         wire.GetKind(),
			Source:       source,
			FirstResult:  adminResult(wire.GetFirstResult()),
		}
		if execution := wire.GetExecution(); execution != nil {
			phase, ok := operationPhaseName(execution.GetPhase())
			if !ok {
				return OperationQuery{}, &OutcomeError{Outcome: OutcomeUnknown}
			}
			out.Operation.Execution = &OperationExecution{
				Revision:  execution.GetRevision(),
				Phase:     phase,
				Completed: execution.GetCompleted(),
			}
		}
	}
	return out, nil
}

func operationSourceName(source apiv1.OperationSource) (string, bool) {
	switch source {
	case apiv1.OperationSource_OPERATION_SOURCE_LEGACY_META_ACTION:
		return "LEGACY_META_ACTION", true
	case apiv1.OperationSource_OPERATION_SOURCE_CONTROL_OPERATION:
		return "CONTROL_OPERATION", true
	default:
		return "", false
	}
}

func operationPhaseName(phase apiv1.OperationPhase) (string, bool) {
	switch phase {
	case apiv1.OperationPhase_OPERATION_PHASE_PLANNED:
		return "PLANNED", true
	case apiv1.OperationPhase_OPERATION_PHASE_ENROLLED:
		return "ENROLLED", true
	case apiv1.OperationPhase_OPERATION_PHASE_ACTIVATED:
		return "ACTIVATED", true
	case apiv1.OperationPhase_OPERATION_PHASE_MANAGEMENT_ACTIVE:
		return "MANAGEMENT_ACTIVE", true
	case apiv1.OperationPhase_OPERATION_PHASE_LEARNER_CAUGHT_UP:
		return "LEARNER_CAUGHT_UP", true
	case apiv1.OperationPhase_OPERATION_PHASE_JOINT_COMMITTED:
		return "JOINT_COMMITTED", true
	case apiv1.OperationPhase_OPERATION_PHASE_CLEANUP_PENDING:
		return "CLEANUP_PENDING", true
	case apiv1.OperationPhase_OPERATION_PHASE_COMPLETED:
		return "COMPLETED", true
	default:
		return "", false
	}
}

func validOperationID(value string) bool {
	if len(value) == 0 || len(value) > 128 || !utf8.ValidString(value) || value != strings.TrimSpace(value) {
		return false
	}
	for _, r := range value {
		if unicode.IsControl(r) {
			return false
		}
	}
	return true
}
