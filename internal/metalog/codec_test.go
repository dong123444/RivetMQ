package metalog

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/queue"
)

func TestMetaCodecRoundTrip(t *testing.T) {
	frame := Frame{
		Scope:        Scope{ClusterUID: meta.ClusterUID("cluster"), MetaGroupUID: meta.MetaGroupUID("meta")},
		InitialPeers: []uint64{1},
		Command: meta.Command{
			Kind: meta.CmdGenesis, ClusterUID: "cluster", MetaGroupUID: "meta",
			Genesis: &meta.GenesisInput{FormatVersion: 1},
		},
	}
	encoded, err := Encode(frame)
	if err != nil {
		t.Fatalf("编码有效帧失败: %v", err)
	}
	decoded, err := Decode(encoded)
	if err != nil {
		t.Fatalf("解码有效帧失败: %v", err)
	}
	reencoded, err := Encode(decoded)
	if err != nil {
		t.Fatalf("重新编码有效帧失败: %v", err)
	}
	if !bytes.Equal(encoded, reencoded) {
		t.Fatal("有效帧往返后字节不一致")
	}
}

func TestMetaCodecGenesisBootstrapDigestRoundTrip(t *testing.T) {
	frame := validGenesisFrame()
	frame.Command.Genesis.BootstrapDigest[0] = 0xa5
	encoded, err := Encode(frame)
	if err != nil {
		t.Fatalf("编码带BootstrapDigest的Genesis失败: %v", err)
	}
	decoded, err := Decode(encoded)
	if err != nil {
		t.Fatalf("解码带BootstrapDigest的Genesis失败: %v", err)
	}
	if decoded.Command.Genesis.BootstrapDigest != frame.Command.Genesis.BootstrapDigest {
		t.Fatalf("Genesis BootstrapDigest往返不一致: got=%x want=%x", decoded.Command.Genesis.BootstrapDigest, frame.Command.Genesis.BootstrapDigest)
	}
}

func TestMetaCodecRejectsMalformedAndNoncanonicalFrames(t *testing.T) {
	frame := validGenesisFrame()
	encoded, err := Encode(frame)
	if err != nil {
		t.Fatal(err)
	}
	cases := map[string]func([]byte) []byte{
		"too_short": func(data []byte) []byte { return data[:len(data)-1] },
		"bad_magic": func(data []byte) []byte { result := bytes.Clone(data); result[0] ^= 0xff; return result },
		"unsupported_version": func(data []byte) []byte {
			result := bytes.Clone(data)
			binary.BigEndian.PutUint16(result[8:10], 2)
			return result
		},
		"bad_digest":       func(data []byte) []byte { result := bytes.Clone(data); result[14] ^= 0xff; return result },
		"trailing_payload": func(data []byte) []byte { return append(bytes.Clone(data), 0) },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := Decode(mutate(encoded)); err == nil {
				t.Fatal("损坏帧未被拒绝")
			}
		})
	}
	payload := string(encoded[frameHeaderSize:])
	unknown := strings.Replace(payload, `"Scope":`, `"Unknown":0,"Scope":`, 1)
	if _, err := Decode(withPayload(encoded, []byte(unknown))); err == nil {
		t.Fatal("未知JSON字段未被拒绝")
	}
	duplicate := strings.Replace(payload, `"Scope":`, `"Scope":{},"Scope":`, 1)
	if _, err := Decode(withPayload(encoded, []byte(duplicate))); err == nil {
		t.Fatal("重复JSON键未被拒绝")
	}
	noncanonical := withPayload(encoded, append(bytes.Clone(encoded[frameHeaderSize:]), ' '))
	if _, err := Decode(noncanonical); err == nil {
		t.Fatal("非规范JSON尾空格未被拒绝")
	}
}

func TestMetaCodecRequiresBoundedAndConsistentOrigin(t *testing.T) {
	frame := validGenesisFrame()
	frame.Scope.MetaGroupUID = "other"
	if _, err := Encode(frame); err == nil {
		t.Fatal("作用域不匹配的Genesis被接受")
	}
	frame = validGenesisFrame()
	frame.Origin.Sequence = 1
	if _, err := Encode(frame); err == nil {
		t.Fatal("带Origin的Genesis被接受")
	}
	frame = Frame{Scope: Scope{ClusterUID: "cluster", MetaGroupUID: "meta"}, Origin: Origin{ReplicaID: 1, RunID: [16]byte{1}, Sequence: 1},
		Command: meta.Command{Kind: meta.CmdRegisterNode, ClusterUID: "cluster", MetaGroupUID: "meta", RegisterNode: &meta.RegisterNodeInput{}}}
	if _, err := Encode(frame); err == nil {
		t.Fatal("静态无效的普通命令被接受")
	}
	frame = validGenesisFrame()
	frame.Scope.ClusterUID = meta.ClusterUID(strings.Repeat("a", MaxPayloadBytes))
	if _, err := Encode(frame); err == nil {
		t.Fatal("超限字段在JSON分配前未被拒绝")
	}
}

func validGenesisFrame() Frame {
	return Frame{Scope: Scope{ClusterUID: "cluster", MetaGroupUID: "meta"}, InitialPeers: []uint64{1},
		Command: meta.Command{Kind: meta.CmdGenesis, ClusterUID: "cluster", MetaGroupUID: "meta", Genesis: &meta.GenesisInput{FormatVersion: 1}}}
}

func withPayload(frame, payload []byte) []byte {
	result := make([]byte, frameHeaderSize+len(payload))
	copy(result, frame[:frameHeaderSize])
	binary.BigEndian.PutUint32(result[10:14], uint32(len(payload)))
	digest := sha256.Sum256(payload)
	copy(result[14:46], digest[:])
	copy(result[frameHeaderSize:], payload)
	return result
}

func TestMetaCodecCanonicalWireOrder(t *testing.T) {
	encoded, err := Encode(validGenesisFrame())
	if err != nil {
		t.Fatal(err)
	}
	var value map[string]json.RawMessage
	if err := json.Unmarshal(encoded[frameHeaderSize:], &value); err != nil {
		t.Fatal(err)
	}
	if len(value) != 4 {
		t.Fatalf("帧字段数不正确: %d", len(value))
	}
}

func TestMetaCodecEncodesMaximumLegalQueuePayload(t *testing.T) {
	const partitionCount = 1024
	const maxUID = 128
	partitions := make([]meta.PartitionDefinition, partitionCount)
	partitionUIDs := make([]queue.PartitionUID, partitionCount)
	var replicaID uint64
	for i := 0; i < partitionCount; i++ {
		prefix := fmt.Sprintf("p%04d", i)
		partitionUID := queue.PartitionUID(prefix + strings.Repeat("x", maxUID-len(prefix)))
		partitionUIDs[i] = partitionUID
		replicas := make([]meta.ReplicaPlacement, 3)
		for j := 0; j < 3; j++ {
			replicaID++
			nodePrefix := fmt.Sprintf("node-%07d", i*3+j)
			replicas[j] = meta.ReplicaPlacement{NodeUID: meta.NodeUID(nodePrefix + strings.Repeat("n", maxUID-len(nodePrefix))), ReplicaID: replicaID}
		}
		ownerPrefix := fmt.Sprintf("owner-%04d", i)
		partitions[i] = meta.PartitionDefinition{UID: partitionUID, QueueUID: "queue", OwnerGroupUID: queue.OwnerGroupUID(ownerPrefix + strings.Repeat("o", maxUID-len(ownerPrefix))),
			PlacementEpoch: 1, State: meta.PartitionCreating, Replicas: replicas}
	}
	definition := meta.QueueDefinition{UID: "queue", Name: strings.Repeat("q", maxUID), Revision: 1,
		Policy: queue.DefaultTaskPolicy(1), RF: 3, LifecycleEpoch: 1, Mode: queue.ModeCreating, Partitions: partitionUIDs}
	command := meta.Command{Kind: meta.CmdCreateQueue, ClusterUID: "cluster", MetaGroupUID: "meta",
		Admin:       &meta.AdminContext{ActionID: "action", Principal: "admin", Reason: "create", RequestID: "request", Source: "test", ObservedWallTime: "2026-10-12T00:00:00Z"},
		CreateQueue: &meta.CreateQueueInput{Definition: definition, Partitions: partitions}}
	frame := Frame{Scope: Scope{ClusterUID: "cluster", MetaGroupUID: "meta"}, Origin: Origin{ReplicaID: 1, RunID: [16]byte{1}, Sequence: 1}, Command: command}
	encoded, err := Encode(frame)
	if err != nil {
		t.Fatalf("最大合法队列结构不能编码: %v", err)
	}
	if len(encoded) >= frameHeaderSize+MaxPayloadBytes {
		t.Fatalf("最大合法队列编码意外接近或超过载荷限制: %d", len(encoded))
	}
	if _, err := Decode(encoded); err != nil {
		t.Fatalf("最大合法队列结构不能解码: %v", err)
	}
}

func TestMetaCodecDecodedFrameDoesNotAliasInputBytes(t *testing.T) {
	encoded, err := Encode(validGenesisFrame())
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := Decode(encoded)
	if err != nil {
		t.Fatal(err)
	}
	for i := range encoded {
		encoded[i] = 0
	}
	if decoded.InitialPeers[0] != 1 || decoded.Command.Genesis == nil || decoded.Command.Genesis.FormatVersion != 1 {
		t.Fatal("解码帧引用了调用者输入缓冲区")
	}
}
