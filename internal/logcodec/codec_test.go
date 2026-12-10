package logcodec

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"runtime"
	"strings"
	"testing"

	"github.com/dong123444/RivetMQ/internal/queue"
)

func validScope() Scope {
	return Scope{ClusterUID: "cluster", QueueUID: "queue", OwnerGroupUID: "owner", PartitionUID: "partition"}
}

func validPublishFrame() Frame {
	cmd := queue.Command{
		Kind: queue.CmdPublish, QueueUID: "queue", PartitionUID: "partition",
		Publish: &queue.PublishInput{
			Envelope: queue.MessageEnvelope{Metadata: queue.EnvelopeMetadata{MessageID: "message"}, Body: []byte("body")},
			Policy:   queue.DefaultTaskPolicy(1),
		},
	}
	return Frame{Kind: KindCommand, Scope: validScope(), Origin: Origin{ReplicaID: 1, RunID: [16]byte{1}, Sequence: 1}, Command: &cmd}
}

func validGenesisFrame() Frame {
	s := validScope()
	return Frame{Kind: KindGenesis, Scope: s, Genesis: &Genesis{Scope: s, InitialPeers: []uint64{1, 2, 3}}}
}

func TestCodecOldFrameFamiliesRejectMixedServiceFence(t *testing.T) {
	claim := Frame{Kind: KindClaimBatch, Scope: validScope(), Origin: Origin{ReplicaID: 1, RunID: [16]byte{1}, Sequence: 1}, Claim: &queue.ClaimBatchCommand{}}
	// 先构造并验证合法v3正例，避免空Claim造成假拒绝。
	for _, f := range []Frame{validGenesisFrame(), validPublishFrame(), validBatchPublishFrame(1, 1), claim} {
		if f.Kind == KindClaimBatch {
			f.Claim = &queue.ClaimBatchCommand{QueueUID: "queue", PartitionUID: "partition", LifecycleEpoch: 1, Items: []queue.ClaimBatchItem{{EntryID: queue.EntryID{PartitionUID: "partition", Position: queue.Position{Index: 1}}, Generation: 1, Input: queue.ClaimInput{ExpectedReadySequence: queue.Position{Index: 1}, TokenHash: queue.TokenHash{1}, LeaseDuration: 1}}}}
		}
		if _, err := Encode(f); err != nil {
			t.Fatalf("旧族正例无效 %s: %v", f.Kind, err)
		}
		f.ServiceFence = validServiceFenceFrame(t).ServiceFence
		if _, err := Encode(f); err == nil {
			t.Fatalf("旧族%s把围栏字段静默丢弃", f.Kind)
		}
	}
}

func validDiscardFrame(owner queue.OwnerGroupUID) Frame {
	entryID := queue.EntryID{PartitionUID: "partition", Position: queue.Position{Index: 1}}
	return Frame{
		Kind: KindCommand, Scope: validScope(), Origin: Origin{ReplicaID: 1, RunID: [16]byte{1}, Sequence: 1},
		Command: &queue.Command{
			Kind: queue.CmdDiscard, QueueUID: "queue", PartitionUID: "partition", EntryID: entryID, Generation: 1,
			Admin: &queue.AdminInput{
				ExpectedState: queue.StateDLQ,
				Audit: queue.AuditContext{
					OwnerGroupUID: owner, ActionID: "action", Principal: "principal", Reason: "discard", Operation: queue.CmdDiscard,
					Target: queue.AdminTarget{QueueUID: "queue", PartitionUID: "partition", EntryID: entryID, Generation: 1, ExpectedState: queue.StateDLQ},
					Policy: queue.DefaultAuditPolicy(1),
				},
			},
		},
	}
}

func TestCodecRejectsChangedPayload(t *testing.T) {
	data, err := Encode(validPublishFrame())
	if err != nil {
		t.Fatal(err)
	}
	needle := []byte("cluster")
	i := bytes.Index(data, needle)
	if i < 0 {
		t.Fatal("编码中找不到 scope UID")
	}
	data[i] = 'C'
	if _, err = Decode(data); err == nil {
		t.Fatal("正文改变后仍被接受")
	}
}

func TestCodecGenesisRoundTrip(t *testing.T) {
	frame := validGenesisFrame()
	data, err := Encode(frame)
	if err != nil {
		t.Fatal(err)
	}
	got, err := Decode(data)
	if err != nil {
		t.Fatal(err)
	}
	if got.Kind != KindGenesis || got.Genesis == nil || got.Genesis.Scope != frame.Scope || len(got.Genesis.InitialPeers) != 3 {
		t.Fatalf("Genesis 往返不符: %+v", got)
	}
}

func TestCodecFrameHeader(t *testing.T) {
	data, err := Encode(validGenesisFrame())
	if err != nil {
		t.Fatal(err)
	}
	if len(data) < 46 || string(data[:8]) != "RVMQLOG1" || binary.BigEndian.Uint16(data[8:10]) != 1 {
		t.Fatalf("帧头不符合格式: %x", data[:min(len(data), 46)])
	}
	if got := binary.BigEndian.Uint32(data[10:14]); got != uint32(len(data)-46) {
		t.Fatalf("payload 长度不符: header=%d actual=%d", got, len(data)-46)
	}
	digest := sha256.Sum256(data[46:])
	if !bytes.Equal(data[14:46], digest[:]) {
		t.Fatal("帧头 SHA-256 不符")
	}
}

func TestCodecPublishRoundTripAndBodyIsolation(t *testing.T) {
	frame := validPublishFrame()
	data, err := Encode(frame)
	if err != nil {
		t.Fatal(err)
	}
	got, err := Decode(data)
	if err != nil {
		t.Fatal(err)
	}
	got.Command.Publish.Envelope.Body[0] = 'X'
	if string(frame.Command.Publish.Envelope.Body) != "body" {
		t.Fatal("Decode 与入参共享正文切片")
	}
}

func TestCodecAcceptsEmptyBodyAndMaxUint64(t *testing.T) {
	frame := validPublishFrame()
	frame.Origin.Sequence = ^uint64(0)
	frame.Command.Publish.Envelope.Body = []byte{}
	data, err := Encode(frame)
	if err != nil {
		t.Fatal(err)
	}
	got, err := Decode(data)
	if err != nil {
		t.Fatal(err)
	}
	if got.Origin.Sequence != ^uint64(0) || got.Command.Publish.Envelope.Body == nil || len(got.Command.Publish.Envelope.Body) != 0 {
		t.Fatalf("边界值丢失: %+v", got)
	}
}

func TestCodecRejectsMalformedFrames(t *testing.T) {
	valid, err := Encode(validGenesisFrame())
	if err != nil {
		t.Fatal(err)
	}
	cases := map[string][]byte{
		"truncated header":        valid[:20],
		"wrong magic":             append([]byte("BADMAGIC"), valid[8:]...),
		"wrong version":           append(append([]byte(nil), valid[:8]...), append([]byte{0, 2}, valid[10:]...)...),
		"trailing bytes":          append(append([]byte(nil), valid...), 0),
		"oversized header length": append(append([]byte(nil), valid[:10]...), []byte{0, 0x80, 0, 1}...),
	}
	for name, data := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := Decode(data); err == nil {
				t.Fatal("畸形帧被接受")
			}
		})
	}
}

func TestCodecRejectsUnknownDuplicateAndNoncanonicalJSON(t *testing.T) {
	data, err := Encode(validGenesisFrame())
	if err != nil {
		t.Fatal(err)
	}
	payload := append([]byte(nil), data[46:]...)
	unknown := append(append([]byte(nil), payload[:len(payload)-1]...), []byte(`,"Extra":1}`)...)
	duplicate := append([]byte(`{"Kind":"GENESIS",`), payload[1:]...)
	trailingSpace := append(append([]byte(nil), payload...), ' ')
	trailingValue := append(append([]byte(nil), payload...), []byte(` {}`)...)
	for name, changed := range map[string][]byte{
		"unknown field":           unknown,
		"duplicate field":         duplicate,
		"noncanonical whitespace": trailingSpace,
		"trailing JSON value":     trailingValue,
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := Decode(wrapPayload(changed)); err == nil {
				t.Fatal("非规范 JSON 被接受")
			}
		})
	}
}

func wrapPayload(payload []byte) []byte {
	data := make([]byte, 46+len(payload))
	copy(data[:8], []byte("RVMQLOG1"))
	binary.BigEndian.PutUint16(data[8:10], 1)
	binary.BigEndian.PutUint32(data[10:14], uint32(len(payload)))
	digest := sha256.Sum256(payload)
	copy(data[14:46], digest[:])
	copy(data[46:], payload)
	return data
}

func TestCodecRejectsInvalidScopeOriginUnionAndPeers(t *testing.T) {
	cases := map[string]Frame{}
	f := validGenesisFrame()
	f.Scope.ClusterUID = ""
	cases["missing scope UID"] = f
	f = validGenesisFrame()
	f.Genesis.Scope.PartitionUID = "other"
	cases["genesis scope mismatch"] = f
	f = validGenesisFrame()
	f.Genesis.InitialPeers = []uint64{2, 1, 3}
	cases["unordered peers"] = f
	f = validGenesisFrame()
	f.Genesis.InitialPeers = []uint64{1, 1, 3}
	cases["duplicate peers"] = f
	f = validGenesisFrame()
	f.Genesis.InitialPeers = []uint64{0}
	cases["zero peer"] = f
	f = validPublishFrame()
	f.Origin.RunID = [16]byte{}
	cases["zero command origin"] = f
	f = validPublishFrame()
	f.Command.PartitionUID = "other"
	cases["command scope mismatch"] = f
	f = validPublishFrame()
	f.Genesis = &Genesis{Scope: f.Scope, InitialPeers: []uint64{1}}
	cases["union overlap"] = f
	f = validGenesisFrame()
	f.Origin = Origin{ReplicaID: 1}
	cases["genesis origin"] = f
	for name, frame := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := Encode(frame); err == nil {
				t.Fatal("非法帧被接受")
			}
		})
	}
}

func TestCodecUIDBoundariesAndPayloadLimit(t *testing.T) {
	for _, uid := range []string{"x", strings.Repeat("界", 42) + "xy"} {
		frame := validGenesisFrame()
		frame.Scope.ClusterUID = uid
		frame.Genesis.Scope = frame.Scope
		if _, err := Encode(frame); err != nil {
			t.Fatalf("合法 UID %q 被拒绝: %v", uid, err)
		}
	}
	for name, uid := range map[string]string{
		"empty":         "",
		"too long":      strings.Repeat("a", 129),
		"invalid UTF-8": string([]byte{0xff}),
	} {
		t.Run(name, func(t *testing.T) {
			frame := validGenesisFrame()
			frame.Scope.ClusterUID = uid
			frame.Genesis.Scope = frame.Scope
			if _, err := Encode(frame); err == nil {
				t.Fatal("非法 UID 被接受")
			}
		})
	}
	frame := validPublishFrame()
	frame.Command.Publish.Envelope.Body = make([]byte, MaxPayloadBytes+1)
	if _, err := Encode(frame); err == nil {
		t.Fatal("超限正文被编码")
	}
}

func TestCodecRejectsInvalidUTF8AnywhereInCommandText(t *testing.T) {
	frame := validPublishFrame()
	frame.Command.Publish.Envelope.Metadata.CorrelationID = string([]byte{0xff})
	if _, err := Encode(frame); err == nil {
		t.Fatal("非法 UTF-8 被 JSON 替换后写入日志")
	}
	nack := Frame{
		Kind: KindCommand, Scope: validScope(), Origin: Origin{ReplicaID: 1, RunID: [16]byte{1}, Sequence: 1},
		Command: &queue.Command{
			Kind: queue.CmdRetryableNACK, QueueUID: "queue", PartitionUID: "partition",
			EntryID: queue.EntryID{PartitionUID: "partition", Position: queue.Position{Index: 2}},
			NACK:    &queue.NACKInput{ExpectedRevision: 1, Reason: string([]byte{0xff})},
		},
	}
	if err := nack.Command.Validate(); err != nil {
		t.Fatalf("NACK 应通过现有校验以验证 codec 的文本扫描: %v", err)
	}
	if _, err := Encode(nack); err == nil {
		t.Fatal("NACK Reason 非法 UTF-8 被 JSON 替换后写入日志")
	}
}

func TestCodecAdminOwnerMustMatchScope(t *testing.T) {
	frame := validDiscardFrame("other-owner")
	if err := frame.Command.Validate(); err != nil {
		t.Fatalf("测试命令应通过既有校验: %v", err)
	}
	if _, err := Encode(frame); err == nil {
		t.Fatal("OwnerGroupUID 与 Scope 不一致的命令被接受")
	}
}

func TestCodecRejectsOversizedTextBeforeMarshalAllocation(t *testing.T) {
	frame := validPublishFrame()
	frame.Command.Publish.Envelope.Metadata.CorrelationID = strings.Repeat("x", 12*1024*1024)
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	_, err := Encode(frame)
	runtime.ReadMemStats(&after)
	if err == nil {
		t.Fatal("超限元数据被接受")
	}
	if allocated := after.TotalAlloc - before.TotalAlloc; allocated > MaxPayloadBytes {
		t.Fatalf("超限前分配了 %d 字节，未在 Marshal 前有界拒绝", allocated)
	}
}

func TestCodecPayloadEstimatorMatchesJSONMarshalAndEdges(t *testing.T) {
	frames := []Frame{validGenesisFrame(), validPublishFrame(), validDiscardFrame("owner")}
	escaped := validGenesisFrame()
	escaped.Scope.ClusterUID = "<>&/\n雪\u2028"
	escaped.Genesis.Scope = escaped.Scope
	binaryBody := validPublishFrame()
	binaryBody.Command.Publish.Envelope.Body = []byte{0xff, 0x00, 0x80}
	frames = append(frames, escaped, binaryBody)
	for _, frame := range frames {
		actual, err := json.Marshal(frame)
		if err != nil {
			t.Fatal(err)
		}
		got, err := estimateFramePayloadBytes(frame)
		if err != nil {
			t.Fatal(err)
		}
		if got != len(actual) {
			t.Fatalf("预估字节数 %d 与 Marshal 长度 %d 不同", got, len(actual))
		}
	}

	frame := validPublishFrame()
	frame.Command.Publish.Envelope.Metadata.CorrelationID = ""
	base, err := json.Marshal(frame)
	if err != nil {
		t.Fatal(err)
	}
	frame.Command.Publish.Envelope.Metadata.CorrelationID = strings.Repeat("a", MaxPayloadBytes-len(base))
	encoded, err := Encode(frame)
	if err != nil {
		t.Fatalf("恰好达到上限的 payload 被拒绝: %v", err)
	}
	if got := len(encoded) - frameHeaderBytes; got != MaxPayloadBytes {
		t.Fatalf("边界 payload 长度=%d，期望=%d", got, MaxPayloadBytes)
	}
	frame.Command.Publish.Envelope.Metadata.CorrelationID += "a"
	if _, err := Encode(frame); err == nil {
		t.Fatal("超过上限一个字节的 payload 被接受")
	}
}

func TestCodecBidirectionalStability(t *testing.T) {
	emptyHeaders := validPublishFrame()
	emptyHeaders.Command.Publish.Envelope.Metadata.Headers = []queue.Header{}
	for _, frame := range []Frame{validGenesisFrame(), validPublishFrame(), emptyHeaders} {
		first, err := Encode(frame)
		if err != nil {
			t.Fatal(err)
		}
		decoded, err := Decode(first)
		if err != nil {
			t.Fatal(err)
		}
		second, err := Encode(decoded)
		if err != nil {
			t.Fatal(err)
		}
		if string(first) != string(second) {
			t.Fatal("编码往返不稳定")
		}
	}
}

func FuzzCodecBounded(f *testing.F) {
	genesis, err := Encode(validGenesisFrame())
	if err != nil {
		f.Fatal(err)
	}
	publish, err := Encode(validPublishFrame())
	if err != nil {
		f.Fatal(err)
	}
	empty := validPublishFrame()
	empty.Origin.Sequence = ^uint64(0)
	empty.Command.Publish.Envelope.Body = []byte{}
	emptyData, err := Encode(empty)
	if err != nil {
		f.Fatal(err)
	}
	for _, seed := range [][]byte{genesis, publish, emptyData, {0}, {1}, genesis[:20], append([]byte(nil), genesis[:46]...), []byte("RVMQLOG1\x00\x01\xff\xff\xff\xff")} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > MaxPayloadBytes+46 {
			t.Skip()
		}
		frame, err := Decode(data)
		if err != nil {
			return
		}
		encoded, err := Encode(frame)
		if err != nil {
			t.Fatalf("解码成功后编码失败: %v", err)
		}
		decoded, err := Decode(encoded)
		if err != nil {
			t.Fatalf("重新编码不可解码: %v", err)
		}
		encodedAgain, err := Encode(decoded)
		if err != nil {
			t.Fatal(err)
		}
		if string(encoded) != string(encodedAgain) {
			t.Fatal("模糊测试发现编码不稳定")
		}
	})
}
