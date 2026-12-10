package logcodec

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"reflect"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/queue"
)

func TestBatchCodecPublishRoundTrip(t *testing.T) {
	frame := validBatchPublishFrame(3, 64)
	encoded, err := Encode(frame)
	if err != nil {
		t.Fatalf("编码合法 BATCH: %v", err)
	}
	decoded, err := Decode(encoded)
	if err != nil {
		t.Fatalf("解码合法 BATCH: %v", err)
	}
	if decoded.Kind != KindBatch || decoded.Batch == nil || decoded.Command != nil || decoded.Genesis != nil {
		t.Fatalf("BATCH 帧族或 payload 不符: %+v", decoded)
	}
	if len(decoded.Batch.Publish.Envelopes) != 3 {
		t.Fatalf("批次项数=%d，期望3", len(decoded.Batch.Publish.Envelopes))
	}
}

func TestBatchCodecAllKindsRoundTrip(t *testing.T) {
	entryID := queue.EntryID{PartitionUID: "partition", Position: queue.Position{Index: 3}}
	commands := []queue.BatchCommand{
		*validBatchPublishFrame(1, 16).Batch,
		{Kind: queue.CmdACKBatch, QueueUID: "queue", PartitionUID: "partition", ACK: &queue.ACKBatchInput{Items: []queue.ACKBatchItem{{EntryID: entryID, TokenHash: queue.TokenHash{1}}}}},
		{Kind: queue.CmdRenewBatch, QueueUID: "queue", PartitionUID: "partition", Renew: &queue.RenewBatchInput{Items: []queue.RenewBatchItem{{EntryID: entryID, Input: queue.RenewInput{TokenHash: queue.TokenHash{2}, ExpectedRevision: 1, LeaseDuration: time.Second}}}}},
		{Kind: queue.CmdNACKBatch, QueueUID: "queue", PartitionUID: "partition", NACK: &queue.NACKBatchInput{Items: []queue.NACKBatchItem{{EntryID: entryID, Input: queue.NACKInput{TokenHash: queue.TokenHash{3}, ExpectedRevision: 1, Reason: "retry"}}}}},
	}
	for _, command := range commands {
		t.Run(string(command.Kind), func(t *testing.T) {
			frame := validBatchFrameForCommand(command)
			encoded, err := Encode(frame)
			if err != nil {
				t.Fatalf("编码 %s: %v", command.Kind, err)
			}
			if got := binary.BigEndian.Uint16(encoded[8:10]); got != frameV2Version {
				t.Fatalf("版本=%d，期望2", got)
			}
			decoded, err := Decode(encoded)
			if err != nil {
				t.Fatalf("解码 %s: %v", command.Kind, err)
			}
			if !reflect.DeepEqual(decoded, frame) {
				t.Fatalf("%s 往返不一致", command.Kind)
			}
		})
	}
}

func TestBatchCodecCommandBudgetLimitMinusOneExactAndPlusOne(t *testing.T) {
	for _, target := range []int{maxBatchCommandJSONBytes - 1, maxBatchCommandJSONBytes, maxBatchCommandJSONBytes + 1} {
		t.Run(fmt.Sprint(target), func(t *testing.T) {
			command := validBatchPublishCommandAtJSONSize(t, target)
			independent, err := json.Marshal(command)
			if err != nil {
				t.Fatal(err)
			}
			if len(independent) != target {
				t.Fatalf("独立 json.Marshal 长度=%d，期望=%d", len(independent), target)
			}
			err = CheckBatchCommandBudget(command)
			if target <= maxBatchCommandJSONBytes && err != nil {
				t.Fatalf("边界内命令被拒绝: %v", err)
			}
			if target > maxBatchCommandJSONBytes && err == nil {
				t.Fatal("超过 1 MiB 的规范批次命令被接受")
			}
		})
	}
	if err := CheckBatchCommandBudget(queue.BatchCommand{}); err == nil {
		t.Fatal("无 payload 的命令通过预算检查")
	}
}

func TestBatchCodecBudgetMetadataOnlyEscapesAndPolicy(t *testing.T) {
	frame := validBatchPublishFrame(32, 0)
	for i := range frame.Batch.Publish.Envelopes {
		envelope := &frame.Batch.Publish.Envelopes[i]
		if i%2 == 0 {
			envelope.Body = nil
		}
		envelope.Metadata.Headers = []queue.Header{{Key: "pad", Value: strings.Repeat("x", 4096)}}
	}
	frame.Batch.Publish.Policy = queue.DefaultTaskPolicy(7)
	frame.Batch.Publish.Policy.MaxDeliveryAttempts = 19
	frame.Batch.Publish.Policy.RedriveCooldown = 17 * time.Minute
	frame.Batch.Publish.Policy.TerminalResultRetention = 23 * time.Hour
	metadataOnlyJSON, err := json.Marshal(*frame.Batch)
	if err != nil {
		t.Fatal(err)
	}
	if len(metadataOnlyJSON) >= maxBatchCommandJSONBytes {
		t.Fatalf("元数据测试命令意外达到预算: %d", len(metadataOnlyJSON))
	}
	if err := CheckBatchCommandBudget(*frame.Batch); err != nil {
		t.Fatalf("元数据与冻结策略开销有效时被拒绝: %v", err)
	}

	escaped := validBatchPublishFrame(1, 5)
	escaped.Batch.Publish.Envelopes[0].Metadata.CorrelationID = "<>&/雪\u2028"
	escaped.Batch.Publish.Envelopes[0].Metadata.Headers = []queue.Header{{Key: "a", Value: "引号\"和反斜杠\\"}}
	escaped.Batch.Publish.Envelopes[0].Body = []byte{0x00, 0xff, 0x80, 'x', '\n'}
	escapedJSON, err := json.Marshal(*escaped.Batch)
	if err != nil {
		t.Fatal(err)
	}
	if len(escapedJSON) >= maxBatchCommandJSONBytes {
		t.Fatal("转义测试数据应低于预算")
	}
	if err := CheckBatchCommandBudget(*escaped.Batch); err != nil {
		t.Fatalf("转义、非 ASCII 和 base64 数据被错误拒绝: %v", err)
	}
	if _, err := Encode(escaped); err != nil {
		t.Fatalf("转义批次帧编码失败: %v", err)
	}

	invalidUTF8 := validBatchPublishFrame(1, 1).Batch.Clone()
	invalidUTF8.Publish.Envelopes[0].Metadata.CorrelationID = string([]byte{0xff})
	if err := CheckBatchCommandBudget(invalidUTF8); err == nil {
		t.Fatal("非法 UTF-8 通过批次 JSON 预算检查")
	}
}

func TestBatchCodecBudgetRejectsOversizeBeforeLargeAllocation(t *testing.T) {
	command := *validBatchPublishFrame(6, 200*1024).Batch
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	err := CheckBatchCommandBudget(command)
	runtime.ReadMemStats(&after)
	if err == nil {
		t.Fatal("超出 1 MiB 的命令通过预算预检")
	}
	if allocated := after.TotalAlloc - before.TotalAlloc; allocated >= maxBatchCommandJSONBytes {
		t.Fatalf("拒绝前分配 %d 字节，预算预检发生大分配", allocated)
	}
}

func TestBatchCodecRejectsFrameFamilyMismatches(t *testing.T) {
	batch := validBatchPublishFrame(1, 16).Batch
	command := validPublishFrame()
	cases := map[string]Frame{
		"legacy genesis with batch": func() Frame {
			f := validGenesisFrame()
			f.Batch = batch
			return f
		}(),
		"legacy command with batch": func() Frame {
			f := command
			f.Batch = batch
			return f
		}(),
		"batch kind with legacy command":  {Kind: KindBatch, Scope: validScope(), Origin: command.Origin, Command: command.Command},
		"batch kind with genesis payload": {Kind: KindBatch, Scope: validScope(), Origin: command.Origin, Genesis: validGenesisFrame().Genesis, Batch: batch},
	}
	for name, frame := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := Encode(frame); err == nil {
				t.Fatal("混合帧族被接受")
			}
		})
	}
}

func TestBatchCodecRejectsScopeAndOriginMismatches(t *testing.T) {
	valid := validBatchPublishFrame(1, 8)
	cases := map[string]Frame{
		"queue UID": func() Frame {
			f := valid
			batch := *f.Batch
			batch.QueueUID = "other-queue"
			f.Batch = &batch
			return f
		}(),
		"partition UID": func() Frame {
			f := valid
			batch := *f.Batch
			batch.PartitionUID = "other-partition"
			f.Batch = &batch
			return f
		}(),
		"zero replica": func() Frame {
			f := valid
			f.Origin.ReplicaID = 0
			return f
		}(),
		"zero run ID": func() Frame {
			f := valid
			f.Origin.RunID = [16]byte{}
			return f
		}(),
		"zero sequence": func() Frame {
			f := valid
			f.Origin.Sequence = 0
			return f
		}(),
	}
	for name, frame := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := Encode(frame); err == nil {
				t.Fatal("scope 或 origin 不匹配的 BATCH 帧被接受")
			}
		})
	}
}

func TestBatchCodecRejectsNoncanonicalAndMalformedV2(t *testing.T) {
	encoded, err := Encode(validBatchPublishFrame(1, 8))
	if err != nil {
		t.Fatal(err)
	}
	payload := encoded[frameHeaderBytes:]
	duplicate := bytes.Replace(payload, []byte(`,"Scope":`), []byte(`,"Kind":"BATCH","Scope":`), 1)
	unknown := append(append([]byte(nil), payload[:len(payload)-1]...), []byte(`,"Unknown":1}`)...)
	whitespace := append(append([]byte(nil), payload...), ' ')
	trailingJSON := append(append([]byte(nil), payload...), []byte(` {}`)...)
	wrongFamily, err := json.Marshal(validGenesisFrame())
	if err != nil {
		t.Fatal(err)
	}
	wrongCommandFamily, err := json.Marshal(validPublishFrame())
	if err != nil {
		t.Fatal(err)
	}
	cases := map[string][]byte{
		"duplicate field":     wrapPayloadVersion(frameV2Version, duplicate),
		"unknown field":       wrapPayloadVersion(frameV2Version, unknown),
		"trailing whitespace": wrapPayloadVersion(frameV2Version, whitespace),
		"trailing value":      wrapPayloadVersion(frameV2Version, trailingJSON),
		"wrong frame family":  wrapPayloadVersion(frameV2Version, wrongFamily),
		"v2 command family":   wrapPayloadVersion(frameV2Version, wrongCommandFamily),
		"bad SHA":             func() []byte { b := append([]byte(nil), encoded...); b[14] ^= 1; return b }(),
		"bad length": func() []byte {
			b := append([]byte(nil), encoded...)
			binary.BigEndian.PutUint32(b[10:14], uint32(len(payload)+1))
			return b
		}(),
		"wrong magic":         func() []byte { b := append([]byte(nil), encoded...); b[0] ^= 1; return b }(),
		"unknown version":     func() []byte { return wrapPayloadVersion(3, payload) }(),
		"v1 with batch field": wrapPayloadVersion(frameVersion, mustJSON(t, validBatchPublishFrame(1, 8))),
	}
	for name, data := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := Decode(data); err == nil {
				t.Fatal("畸形或跨版本帧被接受")
			}
		})
	}
}

func TestBatchCodecDecodeReturnsDeepCopy(t *testing.T) {
	frame := validBatchPublishFrame(1, 4)
	frame.Batch.Publish.Envelopes[0].Metadata.Headers = []queue.Header{{Key: "a", Value: "before"}}
	encoded, err := Encode(frame)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := Decode(encoded)
	if err != nil {
		t.Fatal(err)
	}
	decoded.Batch.Publish.Envelopes[0].Body[0] = 9
	decoded.Batch.Publish.Envelopes[0].Metadata.Headers[0].Value = "after"
	if frame.Batch.Publish.Envelopes[0].Body[0] != 0 || frame.Batch.Publish.Envelopes[0].Metadata.Headers[0].Value != "before" {
		t.Fatal("解码结果与输入批次共享可变切片")
	}
}

func validBatchPublishCommandAtJSONSize(t *testing.T, target int) queue.BatchCommand {
	t.Helper()
	low, high := 0, 200*1024
	for low <= high {
		middle := low + (high-low)/2
		command := *validBatchPublishFrame(4, middle).Batch
		encoded, err := json.Marshal(command)
		if err != nil {
			t.Fatal(err)
		}
		if len(encoded) <= target {
			low = middle + 1
		} else {
			high = middle - 1
		}
	}
	if high < 0 {
		t.Fatal("未找到预算边界测试正文长度")
	}
	command := *validBatchPublishFrame(4, high).Batch
	encoded, err := json.Marshal(command)
	if err != nil {
		t.Fatal(err)
	}
	padding := target - len(encoded)
	if padding < 0 || padding > 256 {
		t.Fatalf("无法用 metadata 精确补齐测试长度: base=%d target=%d padding=%d", len(encoded), target, padding)
	}
	command.Publish.Envelopes[0].Metadata.CorrelationID = strings.Repeat("x", padding)
	encoded, err = json.Marshal(command)
	if err != nil {
		t.Fatal(err)
	}
	if len(encoded) != target {
		t.Fatalf("边界夹具 JSON 长度=%d，期望=%d", len(encoded), target)
	}
	return command
}

func validBatchFrameForCommand(command queue.BatchCommand) Frame {
	scope := validScope()
	return Frame{Kind: KindBatch, Scope: scope, Origin: Origin{ReplicaID: 1, RunID: [16]byte{1}, Sequence: 1}, Batch: &command}
}

func wrapPayloadVersion(version uint16, payload []byte) []byte {
	data := make([]byte, frameHeaderBytes+len(payload))
	copy(data[:8], frameMagic[:])
	binary.BigEndian.PutUint16(data[8:10], version)
	binary.BigEndian.PutUint32(data[10:14], uint32(len(payload)))
	digest := sha256.Sum256(payload)
	copy(data[14:frameHeaderBytes], digest[:])
	copy(data[frameHeaderBytes:], payload)
	return data
}

func mustJSON(t *testing.T, value any) []byte {
	t.Helper()
	encoded, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return encoded
}

func validBatchPublishFrame(count, bodySize int) Frame {
	scope := validScope()
	envelopes := make([]queue.MessageEnvelope, count)
	for i := range envelopes {
		envelopes[i] = queue.MessageEnvelope{
			Metadata: queue.EnvelopeMetadata{MessageID: fmt.Sprintf("batch-message-%02d", i)},
			Body:     make([]byte, bodySize),
		}
	}
	batch := queue.BatchCommand{
		Kind: queue.CmdPublishBatch, QueueUID: scope.QueueUID, PartitionUID: scope.PartitionUID,
		Publish: &queue.PublishBatchInput{Envelopes: envelopes, Policy: queue.DefaultTaskPolicy(1)},
	}
	return Frame{
		Kind: KindBatch, Scope: scope, Origin: Origin{ReplicaID: 1, RunID: [16]byte{1}, Sequence: 1}, Batch: &batch,
	}
}
