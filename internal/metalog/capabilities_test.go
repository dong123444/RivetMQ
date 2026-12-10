package metalog

import (
	"encoding/binary"
	"reflect"
	"testing"

	"github.com/dong123444/RivetMQ/internal/meta"
)

func TestMetaFrameDecodeCapabilities(t *testing.T) {
	want := []uint16{1, 2, 3, 4, 5, 6, 8, 9, 10, 11}
	versions := SupportedMetaFrameDecodeVersions()
	if !reflect.DeepEqual(versions, want) {
		t.Fatalf("supported versions = %v, want %v", versions, want)
	}
	versions[0] = 99
	if got := SupportedMetaFrameDecodeVersions(); !reflect.DeepEqual(got, want) {
		t.Fatalf("returned versions alias shared storage: %v", got)
	}
	if got := SupportedMetaFrameDecodeVersions(); !reflect.DeepEqual(got, want) {
		t.Fatalf("repeated call changed versions: %v", got)
	}

	frames := []Frame{
		validGenesisFrame(),
		{Scope: Scope{ClusterUID: "c", MetaGroupUID: "m"}, Origin: Origin{ReplicaID: 1, RunID: [16]byte{1}, Sequence: 1}, Command: meta.Command{Kind: meta.CmdBeginQueueCreation, ClusterUID: "c", MetaGroupUID: "m", Admin: &meta.AdminContext{ActionID: "a", Principal: "p", Reason: "r", RequestID: "q", Source: "test", ObservedWallTime: "2026-10-14T00:00:00Z"}, BeginQueueCreation: &meta.BeginQueueCreationInput{QueueUID: "q", ExpectedRevision: 1, AttemptID: meta.AttemptID{1}, PlanDigest: [32]byte{1}}}},
		{Scope: Scope{ClusterUID: "cluster", MetaGroupUID: "meta"}, Origin: Origin{ReplicaID: 1, RunID: [16]byte{1}, Sequence: 1}, Command: meta.Command{Kind: meta.CmdBootstrapSecurity, ClusterUID: "cluster", MetaGroupUID: "meta", Admin: &meta.AdminContext{ActionID: "bootstrap", Principal: "root", Reason: "initial", RequestID: "r1", Source: "test", ObservedWallTime: "2026-10-14T00:00:00Z"}, BootstrapSecurity: &meta.BootstrapSecurityInput{Credential: meta.CredentialRecord{ID: "0123456789abcdef0123456789abcdef", SecretHash: [32]byte{1}, Principal: "root", Roles: []meta.RoleID{"root"}, Status: meta.CredentialActive, Revision: 1, SecurityEpoch: 1}, Role: meta.RoleRecord{ID: "root", Revision: 1, Grants: []meta.Grant{{Permission: meta.PermissionCredentialManage, Resource: meta.Resource{Kind: meta.ResourceCluster, ClusterUID: "cluster"}}}}}}},
		v4ReplacementFrame(), catalogV5Frame(), enrollmentV6Frame(),
	}
	for index, frame := range frames {
		encoded, err := Encode(frame)
		if err != nil {
			t.Fatalf("encode sample %d: %v", index+1, err)
		}
		got := binary.BigEndian.Uint16(encoded[8:10])
		if got != uint16(index+1) {
			t.Fatalf("sample %d encoded as v%d, want v%d", index+1, got, index+1)
		}
		if _, err := Decode(encoded); err != nil {
			t.Fatalf("decode v%d sample: %v", got, err)
		}
	}
}
