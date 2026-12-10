package apicontract

import (
	"testing"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"google.golang.org/protobuf/proto"
)

func TestEnrollmentRequestContract(t *testing.T) {
	valid := &apiv1.EnrollDataNodeRequest{ClusterUid: "cluster", ActionId: "enroll-d", Reason: "增加数据副本", NodeUid: "data-d", ClientEndpoint: "127.0.0.1:9000", AdminEndpoint: "127.0.0.1:9001", RaftEndpoint: "127.0.0.1:9002", CertificateSan: "node-d", CertificateFingerprint: make([]byte, 32), FaultDomain: "zone-d"}
	valid.CertificateFingerprint[0] = 1
	if err := ValidateAdminRequest(valid); err != nil {
		t.Fatal("合法登记被拒绝", err)
	}
	cases := []struct {
		name   string
		change func(*apiv1.EnrollDataNodeRequest)
	}{
		{"empty pin", func(v *apiv1.EnrollDataNodeRequest) { v.CertificateFingerprint = nil }},
		{"long pin", func(v *apiv1.EnrollDataNodeRequest) { v.CertificateFingerprint = make([]byte, 33) }},
		{"zero pin", func(v *apiv1.EnrollDataNodeRequest) { v.CertificateFingerprint = make([]byte, 32) }},
		{"empty node", func(v *apiv1.EnrollDataNodeRequest) { v.NodeUid = "" }},
		{"empty action", func(v *apiv1.EnrollDataNodeRequest) { v.ActionId = "" }},
		{"empty reason", func(v *apiv1.EnrollDataNodeRequest) { v.Reason = "" }},
		{"empty raft", func(v *apiv1.EnrollDataNodeRequest) { v.RaftEndpoint = "" }},
		{"url raft", func(v *apiv1.EnrollDataNodeRequest) { v.RaftEndpoint = "https://127.0.0.1:9002" }},
		{"unknown", func(v *apiv1.EnrollDataNodeRequest) { v.ProtoReflect().SetUnknown([]byte{0xa0, 0x06, 1}) }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			v := proto.Clone(valid).(*apiv1.EnrollDataNodeRequest)
			tc.change(v)
			if err := ValidateAdminRequest(v); err == nil {
				t.Fatal("非法登记被接纳")
			}
		})
	}
}
