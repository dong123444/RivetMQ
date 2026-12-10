package metalog

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"testing"

	"github.com/dong123444/RivetMQ/internal/meta"
)

func TestV2FrameUsesFrozenCommandDTO(t *testing.T) {
	frame := Frame{Scope: Scope{ClusterUID: "c", MetaGroupUID: "m"}, Origin: Origin{ReplicaID: 1, RunID: [16]byte{1}, Sequence: 1}, Command: meta.Command{Kind: meta.CmdBeginQueueCreation, ClusterUID: "c", MetaGroupUID: "m", Admin: &meta.AdminContext{ActionID: "a", Principal: "p", Reason: "r", RequestID: "q", Source: "s", ObservedWallTime: "2026-10-14T00:00:00Z"}, BeginQueueCreation: &meta.BeginQueueCreationInput{QueueUID: "q", ExpectedRevision: 1, AttemptID: meta.AttemptID{1}, PlanDigest: [32]byte{1}}}}
	encoded, err := Encode(frame)
	if err != nil {
		t.Fatal(err)
	}
	if v := binary.BigEndian.Uint16(encoded[8:10]); v != frameVersionV2 {
		t.Fatalf("version=%d, want v2", v)
	}
	hash := sha256.Sum256(encoded)
	const frozenM2cSHA256 = "f1a2b1ded28f438bf39f0328dc724987d70cd3e311b2eceb46d1873cbf142592"
	if got := hex.EncodeToString(hash[:]); got != frozenM2cSHA256 {
		t.Fatalf("frozen v2 bytes hash=%s", got)
	}
	decoded, err := Decode(encoded)
	if err != nil {
		t.Fatal(err)
	}
	reencoded, err := Encode(decoded)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(encoded, reencoded) {
		t.Fatal("v2 bytes changed after round trip")
	}
}
