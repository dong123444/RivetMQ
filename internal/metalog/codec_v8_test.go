package metalog

import (
	"bytes"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/dong123444/RivetMQ/internal/meta"
)

func serviceStartV8Frame(t *testing.T) Frame {
	t.Helper()
	private := ed25519.NewKeyFromSeed(append([]byte{1}, make([]byte, ed25519.SeedSize-1)...))
	public := private.Public().(ed25519.PublicKey)
	var key [32]byte
	copy(key[:], public)
	admin := meta.AdminContext{ActionID: "start-v8", Principal: "test", Reason: "v8测试", RequestID: "request", Source: "test", ObservedWallTime: "2026-11-08T00:00:00Z"}
	identity := meta.ServiceBootIdentity{NodeUID: "node-d", BootID: [16]byte{1}}
	input := meta.BeginServiceTakeoverInput{NodeUID: identity.NodeUID, Start: meta.ServiceStartProof{Identity: identity, PublicKey: key, Nonce: [16]byte{2}},
		Receipt: meta.InitReceipt{NodeUID: identity.NodeUID, Revision: 1, Endpoints: meta.EndpointSet{Raft: "127.0.0.1:7020"}, Binding: meta.CertificateBinding{SAN: "node-d.test", Fingerprint: [32]byte{4}}, BootID: identity.BootID, Nonce: [16]byte{3}, Capacity: 1}}
	input.Start.Signature = ed25519.Sign(private, meta.ServiceStartSigningBytes("session-cluster", "session-meta", admin, input))
	command := meta.Command{Kind: meta.CmdBeginServiceTakeover, ClusterUID: "session-cluster", MetaGroupUID: "session-meta", Admin: &admin, BeginServiceTakeover: &input}
	return Frame{Scope: Scope{ClusterUID: command.ClusterUID, MetaGroupUID: command.MetaGroupUID}, Origin: Origin{ReplicaID: 1, RunID: [16]byte{1}, Sequence: 1}, Command: command}
}

func TestServiceStartCodecV8RoundTripAndRejectsOldVersion(t *testing.T) {
	frame := serviceStartV8Frame(t)
	encoded, err := Encode(frame)
	if err != nil {
		t.Fatalf("编码v8启动接管命令失败: %v", err)
	}
	if version := binary.BigEndian.Uint16(encoded[8:10]); version != 8 {
		t.Fatalf("版本=%d，期望v8", version)
	}
	decoded, err := Decode(encoded)
	if err != nil || !reflect.DeepEqual(frame, decoded) {
		t.Fatalf("v8往返不一致: decoded=%+v err=%v", decoded, err)
	}
	old := bytes.Clone(encoded)
	binary.BigEndian.PutUint16(old[8:10], 7)
	if _, err := Decode(old); err == nil {
		t.Fatal("旧v7接管帧不得按新输入重解释")
	}
	oversized := frame
	oversized.Command = frame.Command.Clone()
	oversized.Command.BeginServiceTakeover.Receipt.Binding.SAN = strings.Repeat("x", MaxPayloadBytes)
	if _, err := Encode(oversized); err == nil {
		t.Fatal("超预算SAN被编码")
	}
}

func TestServiceStartCodecV8RejectsNonCanonicalPayload(t *testing.T) {
	encoded, err := Encode(serviceStartV8Frame(t))
	if err != nil {
		t.Fatal(err)
	}
	payload := string(encoded[frameHeaderSize:])
	for name, changed := range map[string]string{
		"unknown":   strings.TrimSuffix(payload, "}") + `,"unknown":1}`,
		"duplicate": strings.TrimSuffix(payload, "}") + `,"InitialPeers":null}`,
		"trailing":  payload + ` {}`,
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := Decode(rewriteV6Payload(encoded, []byte(changed))); err == nil {
				t.Fatal("v8帧接受歧义或额外JSON")
			}
		})
	}
}

// TestServiceStartCodecV8FrozenDigest 固定整个帧，防字段、签名域或编码顺序无声漂移。
func TestServiceStartCodecV8FrozenDigest(t *testing.T) {
	encoded, err := Encode(serviceStartV8Frame(t))
	if err != nil {
		t.Fatal(err)
	}
	actual := fmt.Sprintf("%x", sha256.Sum256(encoded))
	const expected = "8720faa4f4b5426f3bc048c85c6841721bcee719f94bc21c6a9db5cb2a411f9f"
	if actual != expected {
		t.Fatalf("v8固定帧摘要变化: got=%s want=%s", actual, expected)
	}
}
