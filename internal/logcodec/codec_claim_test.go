package logcodec

import (
	"bytes"
	"encoding/base64"
	"encoding/hex"
	"reflect"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/queue"
)

// TestClaimV2Capture 为实现 v3 前固定捕获旧 v2 的四类 BATCH 字节。
// 输出只含确定性测试夹具，供主模型记录为独立兼容性样本。
func TestClaimV2Capture(t *testing.T) {
	entryID := queue.EntryID{PartitionUID: "partition", Position: queue.Position{Index: 3}}
	commands := []queue.BatchCommand{
		*validBatchPublishFrame(1, 16).Batch,
		{Kind: queue.CmdACKBatch, QueueUID: "queue", PartitionUID: "partition", ACK: &queue.ACKBatchInput{Items: []queue.ACKBatchItem{{EntryID: entryID, TokenHash: queue.TokenHash{1}}}}},
		{Kind: queue.CmdRenewBatch, QueueUID: "queue", PartitionUID: "partition", Renew: &queue.RenewBatchInput{Items: []queue.RenewBatchItem{{EntryID: entryID, Input: queue.RenewInput{TokenHash: queue.TokenHash{2}, ExpectedRevision: 1, LeaseDuration: time.Second}}}}},
		{Kind: queue.CmdNACKBatch, QueueUID: "queue", PartitionUID: "partition", NACK: &queue.NACKBatchInput{Items: []queue.NACKBatchItem{{EntryID: entryID, Input: queue.NACKInput{TokenHash: queue.TokenHash{3}, ExpectedRevision: 1, Reason: "retry"}}}}},
	}
	for _, command := range commands {
		command := command
		t.Run(string(command.Kind), func(t *testing.T) {
			encoded, err := Encode(validBatchFrameForCommand(command))
			if err != nil {
				t.Fatalf("编码旧版 %s BATCH 样本: %v", command.Kind, err)
			}
			if got := frameVersionFromBytes(encoded); got != frameV2Version {
				t.Fatalf("旧版 %s BATCH 样本版本=%d，期望2", command.Kind, got)
			}
			t.Logf("legacy-v2 kind=%s hex=%s base64=%s", command.Kind, hex.EncodeToString(encoded), base64.StdEncoding.EncodeToString(encoded))
		})
	}
}

// 这些样本来自旧编码器的真实日志捕获；常量故意独立于当前 Encode 实现。
var legacyClaimV2Samples = map[queue.CommandKind]string{
	queue.CmdPublishBatch: "UlZNUUxPRzEAAgAAA3c39kn/vJtjt/Bg5K8cB+uQzqa1SQuh9zmlxnVZ45BmNHsiS2luZCI6IkJBVENIIiwiU2NvcGUiOnsiQ2x1c3RlclVJRCI6ImNsdXN0ZXIiLCJRdWV1ZVVJRCI6InF1ZXVlIiwiT3duZXJHcm91cFVJRCI6Im93bmVyIiwiUGFydGl0aW9uVUlEIjoicGFydGl0aW9uIn0sIk9yaWdpbiI6eyJSZXBsaWNhSUQiOjEsIlJ1bklEIjpbMSwwLDAsMCwwLDAsMCwwLDAsMCwwLDAsMCwwLDAsMF0sIlNlcXVlbmNlIjoxfSwiR2VuZXNpcyI6bnVsbCwiQ29tbWFuZCI6bnVsbCwiQmF0Y2giOnsiS2luZCI6IlBVQkxJU0hfQkFUQ0giLCJRdWV1ZVVJRCI6InF1ZXVlIiwiUGFydGl0aW9uVUlEIjoicGFydGl0aW9uIiwiUHVibGlzaCI6eyJFbnZlbG9wZXMiOlt7Ik1ldGFkYXRhIjp7Ik1lc3NhZ2VJRCI6ImJhdGNoLW1lc3NhZ2UtMDAiLCJSb3V0aW5nS2V5IjoiIiwiQ29udGVudFR5cGUiOiIiLCJDb3JyZWxhdGlvbklEIjoiIiwiQnVzaW5lc3NWZXJzaW9uIjowLCJIZWFkZXJzIjpudWxsLCJQcm9kdWNlZEF0IjoiIiwiVHJhY2VQYXJlbnQiOiIiLCJUcmFjZVN0YXRlIjoiIn0sIkJvZHkiOiJBQUFBQUFBQUFBQUFBQUFBQUFBQUFBPT0ifV0sIlBvbGljeSI6eyJQb2xpY3lWZXJzaW9uIjoxLCJNYXhEZWxpdmVyeUF0dGVtcHRzIjoxMSwiTGVhc2VEdXJhdGlvbiI6MzAwMDAwMDAwMDAsIlJldHJ5QWxnb3JpdGhtIjoiZXhwb25lbnRpYWxfZXF1YWxfaml0dGVyX3YxIiwiUmV0cnlCYXNlRGVsYXkiOjEwMDAwMDAwMDAsIlJldHJ5TXVsdGlwbGllciI6MiwiUmV0cnlNYXhEZWxheSI6MzAwMDAwMDAwMDAwLCJUZXJtaW5hbFJlc3VsdFJldGVudGlvbiI6NjAwMDAwMDAwMDAwLCJSZWRyaXZlQ29vbGRvd24iOjMwMDAwMDAwMDAwMCwiTWF4TWVzc2FnZUJ5dGVzIjoyNjIxNDR9fSwiQUNLIjpudWxsLCJSZW5ldyI6bnVsbCwiTkFDSyI6bnVsbH19",
	queue.CmdACKBatch:     "UlZNUUxPRzEAAgAAAhNmzt+t0BAV8ABSb28NiAnnor0jobz7JNrmRhRjVWVBJXsiS2luZCI6IkJBVENIIiwiU2NvcGUiOnsiQ2x1c3RlclVJRCI6ImNsdXN0ZXIiLCJRdWV1ZVVJRCI6InF1ZXVlIiwiT3duZXJHcm91cFVJRCI6Im93bmVyIiwiUGFydGl0aW9uVUlEIjoicGFydGl0aW9uIn0sIk9yaWdpbiI6eyJSZXBsaWNhSUQiOjEsIlJ1bklEIjpbMSwwLDAsMCwwLDAsMCwwLDAsMCwwLDAsMCwwLDAsMF0sIlNlcXVlbmNlIjoxfSwiR2VuZXNpcyI6bnVsbCwiQ29tbWFuZCI6bnVsbCwiQmF0Y2giOnsiS2luZCI6IkFDS19CQVRDSCIsIlF1ZXVlVUlEIjoicXVldWUiLCJQYXJ0aXRpb25VSUQiOiJwYXJ0aXRpb24iLCJQdWJsaXNoIjpudWxsLCJBQ0siOnsiSXRlbXMiOlt7IkVudHJ5SUQiOnsiUGFydGl0aW9uVUlEIjoicGFydGl0aW9uIiwiUG9zaXRpb24iOnsiSW5kZXgiOjMsIk9yZGluYWwiOjB9fSwiR2VuZXJhdGlvbiI6MCwiVG9rZW5IYXNoIjpbMSwwLDAsMCwwLDAsMCwwLDAsMCwwLDAsMCwwLDAsMCwwLDAsMCwwLDAsMCwwLDAsMCwwLDAsMCwwLDAsMCwwXX1dfSwiUmVuZXciOm51bGwsIk5BQ0siOm51bGx9fQ==",
	queue.CmdRenewBatch:   "UlZNUUxPRzEAAgAAAk+ewuad3MmGyRZhpxarNA4DBdpXn0uCaZB+JmIVWRc9QHsiS2luZCI6IkJBVENIIiwiU2NvcGUiOnsiQ2x1c3RlclVJRCI6ImNsdXN0ZXIiLCJRdWV1ZVVJRCI6InF1ZXVlIiwiT3duZXJHcm91cFVJRCI6Im93bmVyIiwiUGFydGl0aW9uVUlEIjoicGFydGl0aW9uIn0sIk9yaWdpbiI6eyJSZXBsaWNhSUQiOjEsIlJ1bklEIjpbMSwwLDAsMCwwLDAsMCwwLDAsMCwwLDAsMCwwLDAsMF0sIlNlcXVlbmNlIjoxfSwiR2VuZXNpcyI6bnVsbCwiQ29tbWFuZCI6bnVsbCwiQmF0Y2giOnsiS2luZCI6IlJFTkVXX0JBVENIIiwiUXVldWVVSUQiOiJxdWV1ZSIsIlBhcnRpdGlvblVJRCI6InBhcnRpdGlvbiIsIlB1Ymxpc2giOm51bGwsIkFDSyI6bnVsbCwiUmVuZXciOnsiSXRlbXMiOlt7IkVudHJ5SUQiOnsiUGFydGl0aW9uVUlEIjoicGFydGl0aW9uIiwiUG9zaXRpb24iOnsiSW5kZXgiOjMsIk9yZGluYWwiOjB9fSwiR2VuZXJhdGlvbiI6MCwiSW5wdXQiOnsiVG9rZW5IYXNoIjpbMiwwLDAsMCwwLDAsMCwwLDAsMCwwLDAsMCwwLDAsMCwwLDAsMCwwLDAsMCwwLDAsMCwwLDAsMCwwLDAsMCwwXSwiRXhwZWN0ZWRSZXZpc2lvbiI6MSwiTGVhc2VEdXJhdGlvbiI6MTAwMDAwMDAwMH19XX0sIk5BQ0siOm51bGx9fQ==",
	queue.CmdNACKBatch:    "UlZNUUxPRzEAAgAAAn1RUDRs4/8YYHOakBvewCtjG97KS9+/2FN/bFAnn+A8xXsiS2luZCI6IkJBVENIIiwiU2NvcGUiOnsiQ2x1c3RlclVJRCI6ImNsdXN0ZXIiLCJRdWV1ZVVJRCI6InF1ZXVlIiwiT3duZXJHcm91cFVJRCI6Im93bmVyIiwiUGFydGl0aW9uVUlEIjoicGFydGl0aW9uIn0sIk9yaWdpbiI6eyJSZXBsaWNhSUQiOjEsIlJ1bklEIjpbMSwwLDAsMCwwLDAsMCwwLDAsMCwwLDAsMCwwLDAsMF0sIlNlcXVlbmNlIjoxfSwiR2VuZXNpcyI6bnVsbCwiQ29tbWFuZCI6bnVsbCwiQmF0Y2giOnsiS2luZCI6Ik5BQ0tfQkFUQ0giLCJRdWV1ZVVJRCI6InF1ZXVlIiwiUGFydGl0aW9uVUlEIjoicGFydGl0aW9uIiwiUHVibGlzaCI6bnVsbCwiQUNLIjpudWxsLCJSZW5ldyI6bnVsbCwiTkFDSyI6eyJJdGVtcyI6W3siRW50cnlJRCI6eyJQYXJ0aXRpb25VSUQiOiJwYXJ0aXRpb24iLCJQb3NpdGlvbiI6eyJJbmRleCI6MywiT3JkaW5hbCI6MH19LCJHZW5lcmF0aW9uIjowLCJQZXJtYW5lbnQiOmZhbHNlLCJJbnB1dCI6eyJUb2tlbkhhc2giOlszLDAsMCwwLDAsMCwwLDAsMCwwLDAsMCwwLDAsMCwwLDAsMCwwLDAsMCwwLDAsMCwwLDAsMCwwLDAsMCwwLDBdLCJFeHBlY3RlZFJldmlzaW9uIjoxLCJSZXRyeURlbGF5IjowLCJOZXh0UmV0cnlHZW5lcmF0aW9uIjowLCJSZWFzb24iOiJyZXRyeSJ9fV19fX0=",
}

func TestClaimV2CapturedSamplesRemainByteCompatible(t *testing.T) {
	entryID := queue.EntryID{PartitionUID: "partition", Position: queue.Position{Index: 3}}
	commands := map[queue.CommandKind]queue.BatchCommand{
		queue.CmdPublishBatch: *validBatchPublishFrame(1, 16).Batch,
		queue.CmdACKBatch:     {Kind: queue.CmdACKBatch, QueueUID: "queue", PartitionUID: "partition", ACK: &queue.ACKBatchInput{Items: []queue.ACKBatchItem{{EntryID: entryID, TokenHash: queue.TokenHash{1}}}}},
		queue.CmdRenewBatch:   {Kind: queue.CmdRenewBatch, QueueUID: "queue", PartitionUID: "partition", Renew: &queue.RenewBatchInput{Items: []queue.RenewBatchItem{{EntryID: entryID, Input: queue.RenewInput{TokenHash: queue.TokenHash{2}, ExpectedRevision: 1, LeaseDuration: time.Second}}}}},
		queue.CmdNACKBatch:    {Kind: queue.CmdNACKBatch, QueueUID: "queue", PartitionUID: "partition", NACK: &queue.NACKBatchInput{Items: []queue.NACKBatchItem{{EntryID: entryID, Input: queue.NACKInput{TokenHash: queue.TokenHash{3}, ExpectedRevision: 1, Reason: "retry"}}}}},
	}
	for kind, expected := range commands {
		kind, expected := kind, expected
		t.Run(string(kind), func(t *testing.T) {
			captured, err := base64.StdEncoding.DecodeString(legacyClaimV2Samples[kind])
			if err != nil {
				t.Fatalf("解码旧版样本: %v", err)
			}
			decoded, err := Decode(captured)
			if err != nil {
				t.Fatalf("解码旧版 %s BATCH 样本: %v", kind, err)
			}
			want := validBatchFrameForCommand(expected)
			if !reflect.DeepEqual(decoded, want) {
				t.Fatalf("旧版 %s 样本解码内容改变", kind)
			}
			reencoded, err := Encode(decoded)
			if err != nil || !bytes.Equal(reencoded, captured) {
				t.Fatalf("旧版 %s 样本未逐字节往返: err=%v", kind, err)
			}
		})
	}
}

func TestClaimV3CodecShell(t *testing.T) {
	entryID := queue.EntryID{PartitionUID: "partition", Position: queue.Position{Index: 3}}
	frame := Frame{Kind: KindClaimBatch, Scope: validScope(), Origin: Origin{ReplicaID: 1, RunID: [16]byte{1}, Sequence: 2},
		Claim: &queue.ClaimBatchCommand{QueueUID: "queue", PartitionUID: "partition", LifecycleEpoch: 1,
			Items: []queue.ClaimBatchItem{{EntryID: entryID, Generation: 1,
				Input: queue.ClaimInput{ExpectedReadySequence: entryID.Position, TokenHash: queue.TokenHash{1}, LeaseDuration: time.Second}}}}}
	encoded, err := Encode(frame)
	if err != nil {
		t.Fatalf("有效 CLAIM_BATCH 编码失败: %v", err)
	}
	if got := frameVersionFromBytes(encoded); got != frameV3Version {
		t.Fatalf("CLAIM_BATCH 版本=%d，期望3", got)
	}
	decoded, err := Decode(encoded)
	if err != nil || !reflect.DeepEqual(decoded, frame) {
		t.Fatalf("CLAIM_BATCH v3 往返不一致: decoded=%+v err=%v", decoded, err)
	}
}

func TestClaimV3CodecRejectsUnknownFieldsAndReturnsIndependentClone(t *testing.T) {
	entryID := queue.EntryID{PartitionUID: "partition", Position: queue.Position{Index: 3}}
	frame := Frame{Kind: KindClaimBatch, Scope: validScope(), Origin: Origin{ReplicaID: 1, RunID: [16]byte{1}, Sequence: 2},
		Claim: &queue.ClaimBatchCommand{QueueUID: "queue", PartitionUID: "partition", LifecycleEpoch: 1,
			Items: []queue.ClaimBatchItem{{EntryID: entryID, Generation: 1,
				Input: queue.ClaimInput{ExpectedReadySequence: entryID.Position, TokenHash: queue.TokenHash{1}, LeaseDuration: time.Second}}}}}
	encoded, err := Encode(frame)
	if err != nil {
		t.Fatalf("编码 ClaimBatch: %v", err)
	}
	decoded, err := Decode(encoded)
	if err != nil {
		t.Fatalf("解码 ClaimBatch: %v", err)
	}
	decoded.Claim.Items[0].Input.TokenHash[0] = 9
	if frame.Claim.Items[0].Input.TokenHash[0] != 1 {
		t.Fatal("Decode 返回的 ClaimBatch 与输入帧共享内存")
	}

	payload := append([]byte(nil), encoded[frameHeaderBytes:]...)
	if len(payload) == 0 || payload[len(payload)-1] != '}' {
		t.Fatal("测试帧 payload 不是 JSON object")
	}
	payload = append(payload[:len(payload)-1], []byte(`,"Unknown":1}`)...)
	if _, err := Decode(makeFrame(frameV3Version, payload)); err == nil {
		t.Fatal("v3 decoder 接受未知 frame 字段")
	}
}

func frameVersionFromBytes(encoded []byte) uint16 {
	if len(encoded) < frameHeaderBytes {
		return 0
	}
	return uint16(encoded[8])<<8 | uint16(encoded[9])
}
