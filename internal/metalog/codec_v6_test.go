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

func enrollmentV6Frame() Frame {
	command := meta.Command{
		Kind: meta.CmdEnrollDataNode, ClusterUID: "cluster-enrollment", MetaGroupUID: "meta-enrollment",
		Admin: &meta.AdminContext{ActionID: "enroll-node-a", Principal: "operator", Reason: "enroll data node", RequestID: "request-enrollment", Source: "test", ObservedWallTime: "2026-10-30T00:00:00Z"},
		EnrollDataNode: &meta.EnrollDataNodeInput{
			NodeUID: "node-a", Endpoints: meta.EndpointSet{Client: "127.0.0.1:7010", Admin: "127.0.0.1:7011", Raft: "127.0.0.1:7012"},
			Binding: meta.CertificateBinding{SAN: "spiffe://rivetmq/node-a", Fingerprint: [32]byte{1, 2, 3}}, FaultDomain: "zone-a",
		},
	}
	return Frame{
		Scope:  Scope{ClusterUID: command.ClusterUID, MetaGroupUID: command.MetaGroupUID},
		Origin: Origin{ReplicaID: 7, RunID: [16]byte{1, 2, 3}, Sequence: 9}, Command: command,
	}
}

func rewriteV6Payload(encoded, payload []byte) []byte {
	frame := make([]byte, frameHeaderSize+len(payload))
	copy(frame[:frameHeaderSize], encoded[:frameHeaderSize])
	binary.BigEndian.PutUint32(frame[10:14], uint32(len(payload)))
	digest := sha256.Sum256(payload)
	copy(frame[14:46], digest[:])
	copy(frame[frameHeaderSize:], payload)
	return frame
}

func TestEnrollmentV6Codec(t *testing.T) {
	frame := enrollmentV6Frame()
	encoded, err := Encode(frame)
	if err != nil {
		t.Fatalf("编码登记命令: %v", err)
	}
	if version := binary.BigEndian.Uint16(encoded[8:10]); version != frameVersionV6 {
		t.Fatalf("版本=%d，期望v6", version)
	}
	var wire struct {
		Scope        json.RawMessage `json:"Scope"`
		Origin       json.RawMessage `json:"Origin"`
		InitialPeers json.RawMessage `json:"InitialPeers"`
		Command      json.RawMessage `json:"Command"`
	}
	if err := json.Unmarshal(encoded[frameHeaderSize:], &wire); err != nil {
		t.Fatal(err)
	}
	assertV6JSONFields(t, wire.Scope, "ClusterUID", "MetaGroupUID")
	assertV6JSONFields(t, wire.Origin, "ReplicaID", "RunID", "Sequence")
	assertV6JSONFields(t, wire.Command, "Kind", "ClusterUID", "MetaGroupUID", "Admin", "EnrollDataNode")
	var command struct {
		Admin          json.RawMessage `json:"Admin"`
		EnrollDataNode json.RawMessage `json:"EnrollDataNode"`
	}
	if err := json.Unmarshal(wire.Command, &command); err != nil {
		t.Fatal(err)
	}
	assertV6JSONFields(t, command.Admin, "ActionID", "Principal", "Reason", "RequestID", "Source", "ObservedWallTime")
	assertV6JSONFields(t, command.EnrollDataNode, "NodeUID", "Endpoints", "Binding", "FaultDomain")
	var enrollment struct {
		Endpoints json.RawMessage `json:"Endpoints"`
		Binding   json.RawMessage `json:"Binding"`
	}
	if err := json.Unmarshal(command.EnrollDataNode, &enrollment); err != nil {
		t.Fatal(err)
	}
	assertV6JSONFields(t, enrollment.Endpoints, "Client", "Admin", "Raft")
	assertV6JSONFields(t, enrollment.Binding, "SAN", "Fingerprint")

	frame.Command.EnrollDataNode.FaultDomain = "mutated-after-encode"
	decoded, err := Decode(encoded)
	if err != nil {
		t.Fatalf("解码登记命令: %v", err)
	}
	if decoded.Command.Kind != meta.CmdEnrollDataNode || decoded.Command.EnrollDataNode == nil {
		t.Fatalf("解码命令类型错误: %+v", decoded.Command)
	}
	if got := decoded.Command.EnrollDataNode.FaultDomain; got != "zone-a" {
		t.Fatalf("编码结果受调用方修改影响: FaultDomain=%q", got)
	}
	reencoded, err := Encode(decoded)
	if err != nil || !bytes.Equal(reencoded, encoded) {
		t.Fatalf("v6往返编码不稳定: err=%v", err)
	}
	decoded.Command.EnrollDataNode.NodeUID = "mutated-after-decode"
	again, err := Decode(encoded)
	if err != nil || again.Command.EnrollDataNode.NodeUID != "node-a" {
		t.Fatalf("解码结果与帧存在别名: err=%v", err)
	}

	for _, version := range []uint16{frameVersionV1, frameVersionV2, frameVersionV3, frameVersionV4, frameVersionV5} {
		wrongVersion := bytes.Clone(encoded)
		binary.BigEndian.PutUint16(wrongVersion[8:10], version)
		if _, err := Decode(wrongVersion); err == nil {
			t.Errorf("旧v%d版本接受了登记命令", version)
		}
	}
	old, err := Encode(catalogV5Frame())
	if err != nil {
		t.Fatal(err)
	}
	binary.BigEndian.PutUint16(old[8:10], frameVersionV6)
	if _, err := Decode(old); err == nil {
		t.Fatal("v6版本接受了旧目录命令")
	}
}

func assertV6JSONFields(t *testing.T, raw json.RawMessage, wantFields ...string) {
	t.Helper()
	var got map[string]json.RawMessage
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatalf("解码 frozen DTO 对象: %v", err)
	}
	if len(got) != len(wantFields) {
		t.Fatalf("frozen DTO 字段数=%d，期望=%d: %v", len(got), len(wantFields), got)
	}
	for _, field := range wantFields {
		if _, ok := got[field]; !ok {
			t.Errorf("frozen DTO 缺少固定字段 %s", field)
		}
	}
}

func TestEnrollmentV6RejectsInvalidFrames(t *testing.T) {
	encoded, err := Encode(enrollmentV6Frame())
	if err != nil {
		t.Fatalf("编码登记命令: %v", err)
	}
	payload := bytes.Clone(encoded[frameHeaderSize:])
	unknown := bytes.Replace(payload, []byte(`"Command":{`), []byte(`"Command":{"Unknown":1,`), 1)
	duplicate := bytes.Replace(payload, []byte(`"Scope":`), []byte(`"Scope":{"ClusterUID":"cluster-enrollment","MetaGroupUID":"meta-enrollment"},"Scope":`), 1)
	wrongScope := bytes.Replace(payload, []byte(`"ClusterUID":"cluster-enrollment"`), []byte(`"ClusterUID":"other-cluster"`), 1)
	wrongOrigin := bytes.Replace(payload, []byte(`"ReplicaID":7`), []byte(`"ReplicaID":0`), 1)
	wrongKind := bytes.Replace(payload, []byte(`"ENROLL_DATA_NODE"`), []byte(`"UPDATE_NODE_ENDPOINTS"`), 1)
	trailing := append(bytes.Clone(payload), []byte(` {}`)...)
	noncanonical := append(bytes.Clone(payload), ' ')
	for name, mutated := range map[string][]byte{
		"未知字段": unknown, "重复字段": duplicate, "作用域错配": wrongScope, "来源无效": wrongOrigin,
		"命令kind错配": wrongKind, "额外JSON值": trailing, "非规范JSON": noncanonical,
	} {
		t.Run(name, func(t *testing.T) {
			if bytes.Equal(mutated, payload) {
				t.Fatal("测试变体没有实际改变载荷")
			}
			if _, err := Decode(rewriteV6Payload(encoded, mutated)); err == nil {
				t.Fatalf("解码器接受了%s", name)
			}
		})
	}
	badDigest := bytes.Clone(encoded)
	badDigest[14] ^= 0x80
	if _, err := Decode(badDigest); err == nil {
		t.Fatal("解码器接受错误摘要")
	}
	badLength := bytes.Clone(encoded)
	binary.BigEndian.PutUint32(badLength[10:14], uint32(len(payload)+1))
	if _, err := Decode(badLength); err == nil {
		t.Fatal("解码器接受错误长度")
	}
	tooLarge := enrollmentV6Frame()
	tooLarge.Command.EnrollDataNode.FaultDomain = strings.Repeat("x", MaxPayloadBytes)
	if _, err := Encode(tooLarge); err == nil {
		t.Fatal("编码器接受超过帧预算的登记字段")
	}
}
