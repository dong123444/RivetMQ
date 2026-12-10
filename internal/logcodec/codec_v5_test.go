package logcodec

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"reflect"
	"testing"

	"github.com/dong123444/RivetMQ/internal/queue"
)

func TestCapabilityV5IndependentPayloadDecodes(t *testing.T) {
	// 此匿名固定JSON独立描述合法CAPABILITY帧，不依赖尚未实现的v5领域类型。
	payload := []byte(`{"Kind":"CAPABILITY","Scope":{"ClusterUID":"cluster","QueueUID":"queue","OwnerGroupUID":"owner","PartitionUID":"partition"},"Origin":{"ReplicaID":1,"RunID":[1,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0],"Sequence":1},"ExecutionSource":null,"Command":null,"Batch":null,"Claim":null,"ServiceCapability":{"Fence":{"Token":{"ClusterUID":"cluster","MetaGroupUID":"meta","NodeUID":"node","Epoch":1,"BootID":[1,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0],"PublicKey":[1,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0]},"ClaimActionID":"claim-a","ClaimPosition":{"Index":2,"Ordinal":0}},"GrantActionID":"grant-a","GrantPosition":{"Index":3,"Ordinal":0},"Target":{"ClusterUID":"cluster","MetaGroupUID":"meta","QueueUID":"queue","PartitionUID":"partition","OwnerGroupUID":"owner","LifecycleEpoch":1,"PlacementEpoch":1,"PlacementDigest":[1,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0]}}}`)

	encoded := makeFrame(5, payload)
	frame, err := Decode(encoded)
	if err != nil {
		t.Fatalf("合法固定v5 CAPABILITY payload 应可解码: %v", err)
	}
	if string(frame.Kind) != "CAPABILITY" || frame.Scope != validScope() {
		t.Fatalf("v5帧解码结果不匹配: kind=%q scope=%+v", frame.Kind, frame.Scope)
	}
	digest := sha256.Sum256(payload)
	if got := fmt.Sprintf("%X", digest); got != "D5E50704DDCB29DACD11E89F0555A4A51C38D310AE63847795AA3C5BA94F8428" {
		t.Fatalf("固定v5 payload SHA漂移: %s", got)
	}
	if got := fmt.Sprintf("%X", encoded[14:frameHeaderBytes]); got != "D5E50704DDCB29DACD11E89F0555A4A51C38D310AE63847795AA3C5BA94F8428" {
		t.Fatalf("固定v5帧头SHA漂移: %s", got)
	}
	reencoded, err := Encode(frame)
	if err != nil || !bytes.Equal(reencoded, encoded) {
		t.Fatalf("生产编码器未保持独立固定v5字节: %v", err)
	}
	// 完整帧SHA由独立字节头（magic/version/length/SHA）和固定payload计算。
	if got := fmt.Sprintf("%X", sha256.Sum256(reencoded)); got != "FDC2108585731214435D1DFBBD0CEC8CB527F325CC10E72B0E5BC529AB894868" {
		t.Fatalf("固定v5完整帧SHA漂移: %s", got)
	}
}

func TestCapabilityV5RejectsMissingExecutionSource(t *testing.T) {
	f := v5Frame(KindCommand)
	if _, err := Encode(f); err != nil {
		t.Fatal("原始合法输入无效", err)
	}
	dto := toV5FrameDTO(f)
	dto.ExecutionSource = nil
	payload, err := json.Marshal(dto)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Decode(makeFrame(5, payload)); err == nil {
		t.Fatal("v5业务帧没有执行来源仍被接受")
	}
}

func v5Target() queue.ServiceTarget {
	return queue.ServiceTarget{ClusterUID: "cluster", MetaGroupUID: "meta", QueueUID: "queue", PartitionUID: "partition", OwnerGroupUID: "owner", LifecycleEpoch: 1, PlacementEpoch: 1, PlacementDigest: [32]byte{1}}
}

func v5ExecutionSource() *queue.DataExecutionSource {
	return &queue.DataExecutionSource{Service: &queue.ServiceExecution{Token: queue.ServiceToken{ClusterUID: "cluster", MetaGroupUID: "meta", NodeUID: "node", Epoch: 1, BootID: [16]byte{1}, PublicKey: [32]byte{2}}, ClaimActionID: "claim-a", ClaimPosition: queue.Position{Index: 1}, GrantActionID: "grant-a", GrantPosition: queue.Position{Index: 2}, Target: v5Target()}}
}

func v5Capability() *queue.ServiceCapabilityInput {
	return &queue.ServiceCapabilityInput{Fence: queue.ServiceFenceInput{Token: queue.ServiceToken{ClusterUID: "cluster", MetaGroupUID: "meta", NodeUID: "node", Epoch: 1, BootID: [16]byte{1}, PublicKey: [32]byte{2}}, ClaimActionID: "claim-a", ClaimPosition: queue.Position{Index: 1}}, GrantActionID: "grant-a", GrantPosition: queue.Position{Index: 2}, Target: v5Target()}
}

func v5Frame(kind FrameKind) Frame {
	f := Frame{Kind: kind, Scope: validScope(), Origin: Origin{ReplicaID: 1, RunID: [16]byte{1}, Sequence: 1}}
	switch kind {
	case KindCommand:
		f.Command = validPublishFrame().Command
		f.ExecutionSource = v5ExecutionSource()
	case KindBatch:
		f.Batch = validBatchPublishFrame(1, 1).Batch
		f.ExecutionSource = v5ExecutionSource()
	case KindClaimBatch:
		f.Claim = &queue.ClaimBatchCommand{QueueUID: "queue", PartitionUID: "partition", LifecycleEpoch: 1, Items: []queue.ClaimBatchItem{{EntryID: queue.EntryID{PartitionUID: "partition", Position: queue.Position{Index: 1}}, Generation: 1, Input: queue.ClaimInput{ExpectedReadySequence: queue.Position{Index: 1}, TokenHash: queue.TokenHash{1}, LeaseDuration: 1}}}}
		f.ExecutionSource = v5ExecutionSource()
	case KindServiceCapability:
		f.ServiceCapability = v5Capability()
	}
	return f
}

func TestCapabilityV5FourPayloadsRoundTrip(t *testing.T) {
	for _, kind := range []FrameKind{KindCommand, KindBatch, KindClaimBatch, KindServiceCapability} {
		t.Run(string(kind), func(t *testing.T) {
			in := v5Frame(kind)
			encoded, err := Encode(in)
			if err != nil {
				t.Fatal(err)
			}
			if got := uint16(encoded[8])<<8 | uint16(encoded[9]); got != 5 {
				t.Fatalf("version=%d", got)
			}
			out, err := Decode(encoded)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(out, in) {
				t.Fatalf("v5往返不同: got=%+v want=%+v", out, in)
			}
		})
	}
}

func TestCapabilityV5RejectsInvalidUnionAndScope(t *testing.T) {
	cases := map[string]func(*Frame){
		"wrong target scope":     func(f *Frame) { f.Scope.QueueUID = "other" },
		"capability with source": func(f *Frame) { f.ExecutionSource = v5ExecutionSource() },
		"system forged publish":  func(f *Frame) { f.ExecutionSource = &queue.DataExecutionSource{SystemOperation: queue.CmdPublish} },
		"genesis mixed":          func(f *Frame) { f.Genesis = validGenesisFrame().Genesis },
		"service fence mixed":    func(f *Frame) { f.ServiceFence = validServiceFenceFrame(t).ServiceFence },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			f := v5Frame(KindServiceCapability)
			if name == "system forged publish" {
				f = v5Frame(KindCommand)
			}
			if _, err := Encode(f); err != nil {
				t.Fatal("负例的原始正例无效", err)
			}
			mutate(&f)
			if _, err := Encode(f); err == nil {
				t.Fatal("混合或越界帧被编码")
			}
		})
	}
}

func TestCapabilityV5RejectsDuplicateAndUnknownFields(t *testing.T) {
	encoded, err := Encode(v5Frame(KindServiceCapability))
	if err != nil {
		t.Fatal(err)
	}
	payload := append([]byte(nil), encoded[frameHeaderBytes:]...)
	duplicate := bytes.Replace(payload, []byte(`{"Kind":"CAPABILITY",`), []byte(`{"Kind":"CAPABILITY","Kind":"CAPABILITY",`), 1)
	unknown := bytes.Replace(payload, []byte(`{"Kind":`), []byte(`{"Unknown":0,"Kind":`), 1)
	for name, p := range map[string][]byte{"duplicate": duplicate, "unknown": unknown} {
		if _, err := Decode(makeFrame(5, p)); err == nil {
			t.Fatalf("%s field应拒绝", name)
		}
	}
}

func TestCapabilityV5CloneDoesNotAliasPointers(t *testing.T) {
	f := v5Frame(KindCommand)
	clone := cloneFrame(f)
	clone.ExecutionSource.Service.Target.PlacementDigest[0]++
	if f.ExecutionSource.Service.Target.PlacementDigest[0] == clone.ExecutionSource.Service.Target.PlacementDigest[0] {
		t.Fatal("执行来源clone共享目标数组")
	}
	c := v5Frame(KindServiceCapability)
	cloned := cloneFrame(c)
	cloned.ServiceCapability.Fence.Token.PublicKey[0]++
	if c.ServiceCapability.Fence.Token.PublicKey[0] == cloned.ServiceCapability.Fence.Token.PublicKey[0] {
		t.Fatal("能力clone共享token数组")
	}
}
