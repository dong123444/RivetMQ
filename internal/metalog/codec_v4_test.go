package metalog

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"strings"
	"testing"

	"github.com/dong123444/RivetMQ/internal/meta"
)

func v4ReplacementFrame() Frame {
	command := meta.Command{
		Kind: meta.CmdBeginReplicaReplacement, ClusterUID: "cluster-a", MetaGroupUID: "meta-group-a",
		Admin: &meta.AdminContext{ActionID: "replace-replica-a", Principal: "operator", Reason: "replace failed replica", RequestID: "request-a", Source: "test", ObservedWallTime: "2026-10-28T00:00:00Z"},
		BeginReplicaReplacement: &meta.BeginReplicaReplacementInput{
			QueueUID: "queue-a", PartitionUID: "part-a", OwnerGroupUID: "owner-a",
			ExpectedQueueRevision: 7, ExpectedLifecycleEpoch: 4, ExpectedPlacementEpoch: 9,
			OldNodeUID: "node-a", OldReplicaID: 11, TargetNodeUID: "node-d",
			ExpectedTargetNodeRevision: 1, TargetReplicaID: 44, AttemptID: meta.AttemptID{1, 2, 3},
		},
	}
	return Frame{
		Scope:   Scope{ClusterUID: command.ClusterUID, MetaGroupUID: command.MetaGroupUID},
		Origin:  Origin{ReplicaID: 1, RunID: [16]byte{1, 2, 3}, Sequence: 1},
		Command: command,
	}
}

func rewriteV4Payload(encoded, payload []byte) []byte {
	frame := make([]byte, frameHeaderSize+len(payload))
	copy(frame[:frameHeaderSize], encoded[:frameHeaderSize])
	binary.BigEndian.PutUint32(frame[10:14], uint32(len(payload)))
	digest := sha256.Sum256(payload)
	copy(frame[14:46], digest[:])
	copy(frame[frameHeaderSize:], payload)
	return frame
}

func v4CanonicalFrameForMutation(t *testing.T) []byte {
	t.Helper()
	frame := v4ReplacementFrame()
	command := frame.Command
	type frozenCommandForMutation struct {
		Kind                    meta.CommandKind
		ClusterUID              meta.ClusterUID
		MetaGroupUID            meta.MetaGroupUID
		Admin                   *meta.AdminContext
		BeginReplicaReplacement *meta.BeginReplicaReplacementInput
	}
	wire := struct {
		Scope        Scope
		Origin       Origin
		InitialPeers []uint64
		Command      frozenCommandForMutation
	}{
		Scope: frame.Scope, Origin: frame.Origin,
		Command: frozenCommandForMutation{
			Kind: command.Kind, ClusterUID: command.ClusterUID, MetaGroupUID: command.MetaGroupUID,
			Admin: command.Admin, BeginReplicaReplacement: command.BeginReplicaReplacement,
		},
	}
	payload, err := json.Marshal(wire)
	if err != nil {
		t.Fatal(err)
	}
	encoded := make([]byte, frameHeaderSize+len(payload))
	copy(encoded[:8], frameMagic[:])
	binary.BigEndian.PutUint16(encoded[8:10], 4)
	binary.BigEndian.PutUint32(encoded[10:14], uint32(len(payload)))
	digest := sha256.Sum256(payload)
	copy(encoded[14:46], digest[:])
	copy(encoded[frameHeaderSize:], payload)
	return encoded
}

func TestV4ReplicaReplacementRoundTripAndKindVersionBinding(t *testing.T) {
	frame := v4ReplacementFrame()
	encoded, err := Encode(frame)
	if err != nil {
		t.Fatalf("编码替换意图: %v", err)
	}
	if version := binary.BigEndian.Uint16(encoded[8:10]); version != 4 {
		t.Fatalf("版本=%d，期望v4", version)
	}
	decoded, err := Decode(encoded)
	if err != nil {
		t.Fatalf("解码替换意图: %v", err)
	}
	reencoded, err := Encode(decoded)
	if err != nil || !bytes.Equal(reencoded, encoded) {
		t.Fatalf("替换意图解码重编码不稳定: err=%v", err)
	}

	for _, version := range []uint16{frameVersionV1, frameVersionV2, frameVersionV3} {
		wrongVersion := bytes.Clone(encoded)
		binary.BigEndian.PutUint16(wrongVersion[8:10], version)
		if _, err := Decode(wrongVersion); err == nil {
			t.Fatalf("旧v%d版本接受了新替换命令", version)
		}
	}

	legacy, err := Encode(v3CompatFrameForVersionBinding(t))
	if err != nil {
		t.Fatal(err)
	}
	wrongV4 := bytes.Clone(legacy)
	binary.BigEndian.PutUint16(wrongV4[8:10], 4)
	if _, err := Decode(wrongV4); err == nil {
		t.Fatal("v4版本接受了旧命令")
	}
}

func v3CompatFrameForVersionBinding(t *testing.T) Frame {
	t.Helper()
	commands := v3CompatCommands()
	frame := Frame{
		Scope:  Scope{ClusterUID: commands[0].ClusterUID, MetaGroupUID: commands[0].MetaGroupUID},
		Origin: Origin{ReplicaID: 1, RunID: [16]byte{1, 2, 3}, Sequence: 1}, Command: commands[0],
	}
	return frame
}

func TestV4WireCommandContainsOnlyFrozenFields(t *testing.T) {
	encoded, err := Encode(v4ReplacementFrame())
	if err != nil {
		t.Fatalf("编码替换意图: %v", err)
	}
	var wire struct {
		Command map[string]json.RawMessage `json:"Command"`
	}
	if err := json.Unmarshal(encoded[frameHeaderSize:], &wire); err != nil {
		t.Fatal(err)
	}
	want := []string{"Kind", "ClusterUID", "MetaGroupUID", "Admin", "BeginReplicaReplacement"}
	if len(wire.Command) != len(want) {
		t.Fatalf("v4命令字段数=%d，期望=%d: %v", len(wire.Command), len(want), wire.Command)
	}
	for _, field := range want {
		if _, ok := wire.Command[field]; !ok {
			t.Errorf("v4命令缺少冻结字段 %s", field)
		}
	}
}

func TestV4DecoderRejectsMutatedPayloadsAfterDigestRecalculation(t *testing.T) {
	encoded := v4CanonicalFrameForMutation(t)
	if _, err := Decode(encoded); err != nil {
		t.Fatalf("测试用规范v4原帧无效: %v", err)
	}
	payload := bytes.Clone(encoded[frameHeaderSize:])
	unknown := bytes.Replace(payload, []byte(`"Command":{`), []byte(`"Command":{"Unknown":1,`), 1)
	duplicate := bytes.Replace(payload, []byte(`"Scope":`), []byte(`"Scope":{"ClusterUID":"cluster-a","MetaGroupUID":"meta-group-a"},"Scope":`), 1)
	var emptyWire struct {
		Scope        Scope
		Origin       Origin
		InitialPeers []uint64
		Command      struct {
			Kind                    meta.CommandKind
			ClusterUID              meta.ClusterUID
			MetaGroupUID            meta.MetaGroupUID
			Admin                   *meta.AdminContext
			BeginReplicaReplacement json.RawMessage
		}
	}
	if err := json.Unmarshal(payload, &emptyWire); err != nil {
		t.Fatal(err)
	}
	emptyWire.Command.BeginReplicaReplacement = json.RawMessage(`null`)
	empty, err := json.Marshal(emptyWire)
	if err != nil {
		t.Fatal(err)
	}
	trailing := append(bytes.Clone(payload), []byte(` {}`)...)
	noncanonical := append(bytes.Clone(payload), ' ')
	for name, mutated := range map[string][]byte{
		"未知字段": unknown, "重复字段": duplicate, "空payload": empty, "尾随JSON": trailing, "非规范空白": noncanonical,
	} {
		t.Run(name, func(t *testing.T) {
			if bytes.Equal(mutated, payload) {
				t.Fatal("测试变体没有实际改变载荷")
			}
			if _, err := Decode(rewriteV4Payload(encoded, mutated)); err == nil {
				t.Fatalf("解码器接受了%s", name)
			}
		})
	}
	badDigest := bytes.Clone(encoded)
	badDigest[14] ^= 0x80
	if _, err := Decode(badDigest); err == nil {
		t.Fatal("解码器接受错误摘要")
	}
}

func TestV4EstimateRejectsOversizedReplacementText(t *testing.T) {
	frame := v4ReplacementFrame()
	frame.Command.BeginReplicaReplacement.TargetNodeUID = meta.NodeUID(strings.Repeat("x", MaxPayloadBytes))
	if err := estimateFrame(frame); err == nil {
		t.Fatal("estimateFrame接受了超过帧预算的替换目标文本")
	}
}
