package apicontract

import (
	"time"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"google.golang.org/protobuf/proto"
)

// ValidateGetMetaFormatSupportResponse 校验本地 Meta 格式观察的公开响应合同。
// 该验证只约束响应内部一致性，不证明来源报告的 Meta group 或 voter 清单具有权威性。
func ValidateGetMetaFormatSupportResponse(wire *apiv1.GetMetaFormatSupportResponse, clusterUID string) error {
	invalid := func(field string) error { return newError(ErrorKindInvalidArgument, "meta_format_support."+field) }
	if wire == nil || !validAdminText(clusterUID, 1, 128) || !validAdminText(wire.GetClusterUid(), 1, 128) || wire.GetClusterUid() != clusterUID ||
		!validAdminText(wire.GetMetaGroupUid(), 1, 128) || len(wire.GetVoters()) != 1 && len(wire.GetVoters()) != 3 ||
		!validAdminText(wire.GetObservedAt(), 1, 64) {
		return invalid("scope")
	}
	if _, err := time.Parse(time.RFC3339Nano, wire.GetObservedAt()); err != nil {
		return invalid("observed_at")
	}
	if wire.GetObservation() == nil || wire.GetObservation().GetOwnerGroupUid() != "" || wire.GetObservation().GetConsistency() != apiv1.Consistency_CONSISTENCY_EVENTUAL ||
		wire.GetObservation().GetReadIndex() != 0 || wire.GetObservation().GetMetaGroupUid() != wire.GetMetaGroupUid() ||
		!validAdminText(wire.GetObservation().GetSourceNodeUid(), 1, 128) {
		return invalid("observation")
	}
	if err := rejectUnknown(proto.Message(wire)); err != nil {
		return err
	}

	seenNodes := make(map[string]struct{}, len(wire.GetVoters()))
	previousReplicaID := uint64(0)
	unknownCount := 0
	sourceReported := false
	for _, voter := range wire.GetVoters() {
		if voter == nil || !validAdminText(voter.GetNodeUid(), 1, 128) || voter.GetReplicaId() == 0 || voter.GetReplicaId() <= previousReplicaID {
			return invalid("voters.order")
		}
		previousReplicaID = voter.GetReplicaId()
		if _, duplicate := seenNodes[voter.GetNodeUid()]; duplicate {
			return invalid("voters.node_uid")
		}
		seenNodes[voter.GetNodeUid()] = struct{}{}
		if voter.GetNodeUid() == wire.GetObservation().GetSourceNodeUid() && voter.GetState() == apiv1.MetaFormatProbeState_META_FORMAT_PROBE_STATE_REPORTED {
			sourceReported = true
		}
		switch voter.GetState() {
		case apiv1.MetaFormatProbeState_META_FORMAT_PROBE_STATE_REPORTED:
			if voter.GetReason() != apiv1.MetaFormatProbeReason_META_FORMAT_PROBE_REASON_NONE || len(voter.GetDecodableMetaFrameVersions()) == 0 || len(voter.GetDecodableMetaFrameVersions()) > 32 {
				return invalid("voters.reported")
			}
			previousVersion := uint32(0)
			containsV1 := false
			for _, version := range voter.GetDecodableMetaFrameVersions() {
				if version == 0 || version > 65535 || version <= previousVersion {
					return invalid("voters.versions")
				}
				previousVersion = version
				containsV1 = containsV1 || version == 1
			}
			if !containsV1 {
				return invalid("voters.versions")
			}
		case apiv1.MetaFormatProbeState_META_FORMAT_PROBE_STATE_UNKNOWN:
			unknownCount++
			if len(voter.GetDecodableMetaFrameVersions()) != 0 || voter.GetReason() < apiv1.MetaFormatProbeReason_META_FORMAT_PROBE_REASON_TIMEOUT ||
				voter.GetReason() > apiv1.MetaFormatProbeReason_META_FORMAT_PROBE_REASON_INVALID_RESPONSE {
				return invalid("voters.unknown")
			}
		default:
			return invalid("voters.state")
		}
	}
	if !sourceReported || wire.GetPartial() != (unknownCount > 0) {
		return invalid("observation.source_or_partial")
	}
	return nil
}
