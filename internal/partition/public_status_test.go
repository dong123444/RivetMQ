package partition

import "testing"

func TestResourceStatusIsPublishedSnapshotShape(t *testing.T) {
	var status ResourceStatus
	status.PendingBytes = 123
	status.P1PendingEntries = 2
	status.P2PendingBytes = 44
	status.AdmissionRejectReason = AdmissionRejectApplyLagSoft
	if status.PendingBytes != 123 || status.P1PendingEntries != 2 || status.P2PendingBytes != 44 || status.AdmissionRejectReason != AdmissionRejectApplyLagSoft {
		t.Fatalf("resource status fields lost: %+v", status)
	}
}
