package metalog

import (
	"bytes"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/binary"
	"reflect"
	"testing"

	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/queue"
)

func TestServiceRetirementFramePreservesCompleteSignedEvidence(t *testing.T) {
	key := ed25519.NewKeyFromSeed(make([]byte, ed25519.SeedSize))
	var pub [32]byte
	copy(pub[:], key.Public().(ed25519.PublicKey))
	old := meta.ServiceClaim{ClusterUID: "c", MetaGroupUID: "m", Instance: meta.ServiceInstanceID{NodeUID: "n", ServiceEpoch: 1, BootID: [16]byte{1}}, PublicKey: pub, ActionID: "start-one", Position: queue.Position{Index: 1}}
	current := old
	current.Instance.ServiceEpoch, current.Instance.BootID, current.ActionID, current.Position.Index = 2, [16]byte{2}, "start-two", 3
	target := queue.ServiceTarget{ClusterUID: "c", MetaGroupUID: "m", QueueUID: "q", PartitionUID: "p", OwnerGroupUID: "g", LifecycleEpoch: 1, PlacementEpoch: 1, PlacementDigest: [32]byte{1}}
	challenge := meta.ServiceRetirementControl{Coordinator: current, Subject: old, Marker: current, RetirementDigest: [32]byte{2}, OriginalTarget: target, Target: target, Owner: "n", ReplicaID: 1, BootstrapDigest: [32]byte{3}, Nonce: [16]byte{4}}
	message, err := meta.ServiceRetirementControlSigningBytes(challenge)
	if err != nil {
		t.Fatal(err)
	}
	challenge.Signature = ed25519.Sign(key, message)
	evidence := meta.ServiceRetirementEvidence{Control: challenge, Reporter: current, RunID: [16]byte{5}, RequestID: [16]byte{6}, Term: 2, LeaderSession: 1, RuntimeEpoch: 1, ReadIndex: 8, AppliedIndex: 8, CommitIndex: 9, ConfigurationDigest: [32]byte{7}, FencePosition: queue.Position{Index: 7}}
	message, err = meta.ServiceRetirementEvidenceSigningBytes(evidence)
	if err != nil {
		t.Fatal(err)
	}
	evidence.Signature = ed25519.Sign(key, message)
	frame := Frame{Scope: Scope{ClusterUID: "c", MetaGroupUID: "m"}, Origin: Origin{ReplicaID: 1, RunID: [16]byte{8}, Sequence: 2},
		Command: meta.Command{Kind: meta.CmdRecordServiceRetirement, ClusterUID: "c", MetaGroupUID: "m", RecordServiceRetirement: &evidence}}
	wire, err := Encode(frame)
	if err != nil || binary.BigEndian.Uint16(wire[8:10]) != 11 {
		t.Fatal("固定退休证据版本未编码", err)
	}
	decoded, err := Decode(wire)
	if err != nil || !reflect.DeepEqual(decoded, frame) {
		t.Fatal("编码往返改变原挑战或认证观察", err)
	}
	for _, payload := range [][]byte{
		append([]byte(`{"Other":true,`), wire[frameHeaderSize+1:]...),
		bytes.Replace(wire[frameHeaderSize:], []byte(`"ReadIndex":8`), []byte(`"ReadIndex":9`), 1),
	} {
		changed := append(bytes.Clone(wire[:frameHeaderSize]), payload...)
		binary.BigEndian.PutUint32(changed[10:14], uint32(len(payload)))
		digest := sha256.Sum256(payload)
		copy(changed[14:frameHeaderSize], digest[:])
		if _, err := Decode(changed); err == nil {
			t.Fatal("重新计算帧摘要后接受未授权的字段或读取水位")
		}
	}
}
