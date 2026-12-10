package client

import (
	"context"
	"fmt"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"github.com/dong123444/RivetMQ/internal/apicontract"
)

// MetaFormatProbeState 表示某个 Meta voter 的格式能力观察状态。
type MetaFormatProbeState uint8

const (
	MetaFormatProbeStateUnspecified MetaFormatProbeState = iota
	MetaFormatProbeStateReported
	MetaFormatProbeStateUnknown
)

// String 返回状态的稳定可读名称。
func (s MetaFormatProbeState) String() string {
	switch s {
	case MetaFormatProbeStateUnspecified:
		return "UNSPECIFIED"
	case MetaFormatProbeStateReported:
		return "REPORTED"
	case MetaFormatProbeStateUnknown:
		return "UNKNOWN"
	default:
		return fmt.Sprintf("UNKNOWN(%d)", s)
	}
}

// MetaFormatProbeReason 表示 voter 能力未知时的固定原因。
type MetaFormatProbeReason uint8

const (
	MetaFormatProbeReasonNone MetaFormatProbeReason = iota
	MetaFormatProbeReasonTimeout
	MetaFormatProbeReasonUnreachable
	MetaFormatProbeReasonEndpointUnavailable
	MetaFormatProbeReasonInvalidResponse
)

// String 返回原因的稳定可读名称。
func (r MetaFormatProbeReason) String() string {
	switch r {
	case MetaFormatProbeReasonNone:
		return "NONE"
	case MetaFormatProbeReasonTimeout:
		return "TIMEOUT"
	case MetaFormatProbeReasonUnreachable:
		return "UNREACHABLE"
	case MetaFormatProbeReasonEndpointUnavailable:
		return "ENDPOINT_UNAVAILABLE"
	case MetaFormatProbeReasonInvalidResponse:
		return "INVALID_RESPONSE"
	default:
		return fmt.Sprintf("UNKNOWN(%d)", r)
	}
}

// MetaVoterFormatSupport 是单个 Meta voter 的本地格式能力观察。
type MetaVoterFormatSupport struct {
	NodeUID                    string
	ReplicaID                  uint64
	State                      MetaFormatProbeState
	Reason                     MetaFormatProbeReason
	DecodableMetaFrameVersions []uint16
}

// MetaFormatSupport 是单个 Meta 节点对 voter 格式能力的一次 EVENTUAL 观察。
type MetaFormatSupport struct {
	ClusterUID, MetaGroupUID string
	Observation              Observation
	ObservedAt               string
	Voters                   []MetaVoterFormatSupport
	Partial                  bool
}

// GetMetaFormatSupport 读取当前 seed 的 Meta 格式能力观察，并按需尝试后续 seed。
func (a *Admin) GetMetaFormatSupport(ctx context.Context) (MetaFormatSupport, error) {
	if a == nil || a.client == nil || ctx == nil {
		return MetaFormatSupport{}, ErrInvalidArgument
	}

	var response *apiv1.GetMetaFormatSupportResponse
	err := a.callSeed(ctx, func(stub apiv1.AdminClient, callCtx context.Context) error {
		var callErr error
		response, callErr = stub.GetMetaFormatSupport(callCtx, &apiv1.GetMetaFormatSupportRequest{
			ClusterUid: a.client.config.ClusterUID,
		})
		return callErr
	})
	if err != nil {
		return MetaFormatSupport{}, err
	}
	if apicontract.ValidateGetMetaFormatSupportResponse(response, a.client.config.ClusterUID) != nil {
		return MetaFormatSupport{}, &OutcomeError{Outcome: OutcomeUnknown}
	}

	out := MetaFormatSupport{
		ClusterUID:   response.GetClusterUid(),
		MetaGroupUID: response.GetMetaGroupUid(),
		Observation:  observation(response.GetObservation()),
		ObservedAt:   response.GetObservedAt(),
		Partial:      response.GetPartial(),
		Voters:       make([]MetaVoterFormatSupport, 0, len(response.GetVoters())),
	}
	for _, voter := range response.GetVoters() {
		versions := voter.GetDecodableMetaFrameVersions()
		converted := make([]uint16, len(versions))
		for i, version := range versions {
			if version == 0 || version > 65535 {
				return MetaFormatSupport{}, &OutcomeError{Outcome: OutcomeUnknown}
			}
			converted[i] = uint16(version)
		}
		out.Voters = append(out.Voters, MetaVoterFormatSupport{
			NodeUID:                    voter.GetNodeUid(),
			ReplicaID:                  voter.GetReplicaId(),
			State:                      MetaFormatProbeState(voter.GetState()),
			Reason:                     MetaFormatProbeReason(voter.GetReason()),
			DecodableMetaFrameVersions: converted,
		})
	}
	return out, nil
}
