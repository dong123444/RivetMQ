package apicontract

import (
	"testing"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
)

func validMetaFormatSupportResponse() *apiv1.GetMetaFormatSupportResponse {
	return &apiv1.GetMetaFormatSupportResponse{
		ClusterUid: "cluster-a", MetaGroupUid: "meta-a", ObservedAt: "2026-10-30T10:00:00.123456789Z",
		Observation: &apiv1.Observation{SourceNodeUid: "node-a", MetaGroupUid: "meta-a", Consistency: apiv1.Consistency_CONSISTENCY_EVENTUAL},
		Voters: []*apiv1.MetaVoterFormatSupport{{NodeUid: "node-a", ReplicaId: 1, State: apiv1.MetaFormatProbeState_META_FORMAT_PROBE_STATE_REPORTED, DecodableMetaFrameVersions: []uint32{1, 2, 6}},
			{NodeUid: "node-b", ReplicaId: 2, State: apiv1.MetaFormatProbeState_META_FORMAT_PROBE_STATE_UNKNOWN, Reason: apiv1.MetaFormatProbeReason_META_FORMAT_PROBE_REASON_ENDPOINT_UNAVAILABLE},
			{NodeUid: "node-c", ReplicaId: 3, State: apiv1.MetaFormatProbeState_META_FORMAT_PROBE_STATE_UNKNOWN, Reason: apiv1.MetaFormatProbeReason_META_FORMAT_PROBE_REASON_TIMEOUT}},
		Partial: true,
	}
}

func TestMetaFormatSupportContract(t *testing.T) {
	tests := []struct {
		name  string
		edit  func(*apiv1.GetMetaFormatSupportResponse)
		valid bool
	}{
		{name: "rf3 partial", valid: true},
		{name: "rf1 reported", edit: func(w *apiv1.GetMetaFormatSupportResponse) { w.Voters = w.Voters[:1]; w.Partial = false }, valid: true},
		{name: "rf3 complete", edit: func(w *apiv1.GetMetaFormatSupportResponse) {
			for i := 1; i < len(w.Voters); i++ {
				w.Voters[i].State = apiv1.MetaFormatProbeState_META_FORMAT_PROBE_STATE_REPORTED
				w.Voters[i].Reason = apiv1.MetaFormatProbeReason_META_FORMAT_PROBE_REASON_NONE
				w.Voters[i].DecodableMetaFrameVersions = []uint32{1}
			}
			w.Partial = false
		}, valid: true},
		{name: "empty voters", edit: func(w *apiv1.GetMetaFormatSupportResponse) { w.Voters = nil; w.Partial = false }},
		{name: "two voters", edit: func(w *apiv1.GetMetaFormatSupportResponse) { w.Voters = w.Voters[:2] }},
		{name: "scope cluster", edit: func(w *apiv1.GetMetaFormatSupportResponse) { w.ClusterUid = "other" }},
		{name: "missing observation", edit: func(w *apiv1.GetMetaFormatSupportResponse) { w.Observation = nil }},
		{name: "group mismatch", edit: func(w *apiv1.GetMetaFormatSupportResponse) { w.Observation.MetaGroupUid = "other" }},
		{name: "data owner group", edit: func(w *apiv1.GetMetaFormatSupportResponse) { w.Observation.OwnerGroupUid = "data-group" }},
		{name: "not eventual", edit: func(w *apiv1.GetMetaFormatSupportResponse) {
			w.Observation.Consistency = apiv1.Consistency_CONSISTENCY_LINEARIZABLE
		}},
		{name: "read index", edit: func(w *apiv1.GetMetaFormatSupportResponse) { w.Observation.ReadIndex = 1 }},
		{name: "source unknown", edit: func(w *apiv1.GetMetaFormatSupportResponse) { w.Observation.SourceNodeUid = "node-b" }},
		{name: "unsorted replica", edit: func(w *apiv1.GetMetaFormatSupportResponse) { w.Voters[1].ReplicaId = 1 }},
		{name: "duplicate node", edit: func(w *apiv1.GetMetaFormatSupportResponse) { w.Voters[1].NodeUid = "node-a" }},
		{name: "unspecified state", edit: func(w *apiv1.GetMetaFormatSupportResponse) {
			w.Voters[0].State = apiv1.MetaFormatProbeState_META_FORMAT_PROBE_STATE_UNSPECIFIED
		}},
		{name: "unknown enum", edit: func(w *apiv1.GetMetaFormatSupportResponse) { w.Voters[0].State = 99 }},
		{name: "reported missing version one", edit: func(w *apiv1.GetMetaFormatSupportResponse) { w.Voters[0].DecodableMetaFrameVersions = []uint32{2, 3} }},
		{name: "reported duplicate version", edit: func(w *apiv1.GetMetaFormatSupportResponse) {
			w.Voters[0].DecodableMetaFrameVersions = []uint32{1, 2, 2}
		}},
		{name: "reported unsorted version", edit: func(w *apiv1.GetMetaFormatSupportResponse) {
			w.Voters[0].DecodableMetaFrameVersions = []uint32{1, 3, 2}
		}},
		{name: "reported version overflow", edit: func(w *apiv1.GetMetaFormatSupportResponse) {
			w.Voters[0].DecodableMetaFrameVersions = []uint32{1, 65536}
		}},
		{name: "unknown has versions", edit: func(w *apiv1.GetMetaFormatSupportResponse) { w.Voters[1].DecodableMetaFrameVersions = []uint32{1} }},
		{name: "unknown reason none", edit: func(w *apiv1.GetMetaFormatSupportResponse) {
			w.Voters[1].Reason = apiv1.MetaFormatProbeReason_META_FORMAT_PROBE_REASON_NONE
		}},
		{name: "reported reason nonzero", edit: func(w *apiv1.GetMetaFormatSupportResponse) {
			w.Voters[0].Reason = apiv1.MetaFormatProbeReason_META_FORMAT_PROBE_REASON_TIMEOUT
		}},
		{name: "partial false with unknown", edit: func(w *apiv1.GetMetaFormatSupportResponse) { w.Partial = false }},
		{name: "partial true without unknown", edit: func(w *apiv1.GetMetaFormatSupportResponse) {
			for i := 1; i < len(w.Voters); i++ {
				w.Voters[i].State = apiv1.MetaFormatProbeState_META_FORMAT_PROBE_STATE_REPORTED
				w.Voters[i].Reason = apiv1.MetaFormatProbeReason_META_FORMAT_PROBE_REASON_NONE
				w.Voters[i].DecodableMetaFrameVersions = []uint32{1}
			}
			w.Partial = true
		}},
		{name: "unknown reason out of range", edit: func(w *apiv1.GetMetaFormatSupportResponse) { w.Voters[1].Reason = 99 }},
		{name: "invalid timestamp", edit: func(w *apiv1.GetMetaFormatSupportResponse) { w.ObservedAt = "later" }},
		{name: "unknown response field", edit: func(w *apiv1.GetMetaFormatSupportResponse) { w.ProtoReflect().SetUnknown([]byte{0xA0, 0x06, 0x01}) }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			wire := validMetaFormatSupportResponse()
			if tt.edit != nil {
				tt.edit(wire)
			}
			err := ValidateGetMetaFormatSupportResponse(wire, "cluster-a")
			if tt.valid && err != nil {
				t.Fatalf("合法响应被拒绝：%v", err)
			}
			if !tt.valid && err == nil {
				t.Fatal("恶意或无效响应未被拒绝")
			}
		})
	}
	if err := ValidateAdminRequest(&apiv1.GetMetaFormatSupportRequest{ClusterUid: "cluster-a"}); err != nil {
		t.Fatalf("合法 request 被拒绝：%v", err)
	}
	if err := ValidateAdminRequest(&apiv1.GetMetaFormatSupportRequest{}); err == nil {
		t.Fatal("空 cluster scope 被接受")
	}
}
