package metalog

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"strings"
	"testing"

	"github.com/dong123444/RivetMQ/internal/meta"
)

func TestV3SecurityFrameRoundTripAndKindVersionBinding(t *testing.T) {
	cmd := meta.Command{Kind: meta.CmdBootstrapSecurity, ClusterUID: "cluster", MetaGroupUID: "meta", Admin: &meta.AdminContext{ActionID: "bootstrap", Principal: "root", Reason: "initial", RequestID: "r1", Source: "test", ObservedWallTime: "2026-10-14T00:00:00Z"}, BootstrapSecurity: &meta.BootstrapSecurityInput{
		Credential: meta.CredentialRecord{ID: "0123456789abcdef0123456789abcdef", SecretHash: [32]byte{1}, Principal: "root", Roles: []meta.RoleID{"root"}, Status: meta.CredentialActive, Revision: 1, SecurityEpoch: 1},
		Role:       meta.RoleRecord{ID: "root", Revision: 1, Grants: []meta.Grant{{Permission: meta.PermissionCredentialManage, Resource: meta.Resource{Kind: meta.ResourceCluster, ClusterUID: "cluster"}}}},
	}}
	f := Frame{Scope: Scope{ClusterUID: "cluster", MetaGroupUID: "meta"}, Origin: Origin{ReplicaID: 1, RunID: [16]byte{1}, Sequence: 1}, Command: cmd}
	b, err := Encode(f)
	if err != nil {
		t.Fatal(err)
	}
	if got := binary.BigEndian.Uint16(b[8:10]); got != frameVersionV3 {
		t.Fatalf("version=%d, want v3", got)
	}
	d, err := Decode(b)
	if err != nil {
		t.Fatal(err)
	}
	again, err := Encode(d)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(b, again) {
		t.Fatal("v3 canonical round trip changed bytes")
	}
	wrong := bytes.Clone(b)
	binary.BigEndian.PutUint16(wrong[8:10], frameVersionV2)
	if _, err := Decode(wrong); err == nil {
		t.Fatal("v3 command accepted under v2 version")
	}
}

func TestV3DecoderRejectsUnknownDuplicateAndExtraJSON(t *testing.T) {
	frame := Frame{Scope: Scope{ClusterUID: "cluster", MetaGroupUID: "meta"}, Origin: Origin{ReplicaID: 1, RunID: [16]byte{1}, Sequence: 1}, Command: meta.Command{Kind: meta.CmdBootstrapSecurity, ClusterUID: "cluster", MetaGroupUID: "meta", Admin: &meta.AdminContext{ActionID: "bootstrap", Principal: "root", Reason: "initial", RequestID: "r1", Source: "test"}, BootstrapSecurity: &meta.BootstrapSecurityInput{Credential: meta.CredentialRecord{ID: "0123456789abcdef0123456789abcdef", SecretHash: [32]byte{1}, Principal: "root", Roles: []meta.RoleID{"root"}, Status: meta.CredentialActive, Revision: 1, SecurityEpoch: 1}, Role: meta.RoleRecord{ID: "root", Revision: 1, Grants: []meta.Grant{{Permission: meta.PermissionCredentialManage, Resource: meta.Resource{Kind: meta.ResourceCluster, ClusterUID: "cluster"}}}}}}}
	encoded, err := Encode(frame)
	if err != nil {
		t.Fatal(err)
	}
	mutate := func(payload []byte) []byte {
		out := make([]byte, frameHeaderSize+len(payload))
		copy(out, encoded[:frameHeaderSize])
		binary.BigEndian.PutUint32(out[10:14], uint32(len(payload)))
		sum := sha256.Sum256(payload)
		copy(out[14:46], sum[:])
		copy(out[frameHeaderSize:], payload)
		return out
	}
	payload := bytes.Clone(encoded[frameHeaderSize:])
	unknown := bytes.Replace(payload, []byte(`"Scope":`), []byte(`"Unknown":1,"Scope":`), 1)
	duplicate := bytes.Replace(payload, []byte(`"Scope":`), []byte(`"Scope":{"ClusterUID":"cluster","MetaGroupUID":"meta"},"Scope":`), 1)
	for label, bad := range map[string][]byte{"unknown field": mutate(unknown), "duplicate field": mutate(duplicate), "extra JSON value": mutate(append(bytes.Clone(payload), []byte(` {}`)...))} {
		if _, err := Decode(bad); err == nil {
			t.Errorf("v3 decoder accepted %s", label)
		}
	}
}

func TestV3EstimateRejectsOversizedSecurityTextBeforeEncoding(t *testing.T) {
	cmd := meta.Command{Kind: meta.CmdCreateCredential, ClusterUID: "cluster", MetaGroupUID: "meta", Admin: &meta.AdminContext{ActionID: "create", Principal: "root", Reason: "test", RequestID: "r1", Source: "test"}, CreateCredential: &meta.CreateCredentialInput{Credential: meta.CredentialRecord{ID: "0123456789abcdef0123456789abcdef", SecretHash: [32]byte{1}, Principal: strings.Repeat("x", MaxPayloadBytes), Roles: []meta.RoleID{"root"}, Status: meta.CredentialActive, Revision: 1, SecurityEpoch: 1}}}
	if _, err := Encode(Frame{Scope: Scope{ClusterUID: "cluster", MetaGroupUID: "meta"}, Origin: Origin{ReplicaID: 1, RunID: [16]byte{1}, Sequence: 1}, Command: cmd}); err == nil {
		t.Fatal("oversized v3 credential text accepted")
	}
}
