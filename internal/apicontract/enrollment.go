package apicontract

import (
	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"github.com/dong123444/RivetMQ/internal/meta"
)

// NormalizeEnrollmentRequest只接纳固定DATA登记字段，完整绑定必须通过领域校验。
func NormalizeEnrollmentRequest(wire *apiv1.EnrollDataNodeRequest) (meta.EnrollDataNodeInput, error) {
	if wire == nil {
		return meta.EnrollDataNodeInput{}, newError(ErrorKindInvalidArgument, "admin.enroll_data_node")
	}
	if err := rejectUnknown(wire); err != nil {
		return meta.EnrollDataNodeInput{}, err
	}
	if !validAdminText(wire.GetClusterUid(), 1, 128) || !validAdminText(wire.GetActionId(), 1, 128) || !validAdminText(wire.GetReason(), 1, 1024) || len(wire.GetCertificateFingerprint()) != 32 {
		return meta.EnrollDataNodeInput{}, newError(ErrorKindInvalidArgument, "admin.enroll_data_node")
	}
	input := meta.EnrollDataNodeInput{NodeUID: meta.NodeUID(wire.GetNodeUid()), Endpoints: meta.EndpointSet{Client: wire.GetClientEndpoint(), Admin: wire.GetAdminEndpoint(), Raft: wire.GetRaftEndpoint()}, Binding: meta.CertificateBinding{SAN: wire.GetCertificateSan()}, FaultDomain: wire.GetFaultDomain()}
	copy(input.Binding.Fingerprint[:], wire.GetCertificateFingerprint())
	if err := input.Validate(); err != nil {
		return meta.EnrollDataNodeInput{}, newError(ErrorKindInvalidArgument, "admin.enroll_data_node")
	}
	return input, nil
}
