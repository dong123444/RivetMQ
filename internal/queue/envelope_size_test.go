package queue

import (
	"strings"
	"testing"

	raftcmdv1 "github.com/dong123444/RivetMQ/api/rivetmq/raftcmd/v1"
	"google.golang.org/protobuf/proto"
)

func TestBatchEnvelopeEncodedSizeMatchesGeneratedProto(t *testing.T) {
	input := MessageEnvelope{Metadata: EnvelopeMetadata{
		MessageID: "消息-id", RoutingKey: "orders.created", ContentType: "application/example",
		CorrelationID: "correlation", BusinessVersion: 300,
		Headers:    []Header{{Key: "first", Value: "值"}, {Key: "second", Value: "value"}},
		ProducedAt: "2026-10-16T12:34:56Z", TraceParent: "00-12345678901234567890123456789012-1234567890123456-01", TraceState: "vendor=data",
	}, Body: []byte{0, 1, 2, 255}}
	wire := &raftcmdv1.MessageEnvelope{
		MessageId: input.Metadata.MessageID, RoutingKey: input.Metadata.RoutingKey, ContentType: input.Metadata.ContentType,
		CorrelationId: input.Metadata.CorrelationID, BusinessVersion: input.Metadata.BusinessVersion,
		Body: input.Body, ProducedAt: input.Metadata.ProducedAt, TraceParent: input.Metadata.TraceParent, TraceState: input.Metadata.TraceState,
	}
	for _, header := range input.Metadata.Headers {
		wire.Headers = append(wire.Headers, &raftcmdv1.Header{Key: header.Key, Value: header.Value})
	}
	encoded, err := proto.Marshal(wire)
	if err != nil {
		t.Fatal(err)
	}
	got, err := EnvelopeEncodedSize(input)
	if err != nil {
		t.Fatal(err)
	}
	if got != uint64(len(encoded)) {
		t.Fatalf("编码长度错误：got=%d proto.Marshal=%d", got, len(encoded))
	}
}

func TestBatchEnvelopeEncodedSizeMatchesProtoVarintBoundaries(t *testing.T) {
	for _, version := range []uint64{127, 128, 16383, 16384, 1 << 63} {
		input := MessageEnvelope{Metadata: EnvelopeMetadata{MessageID: "id", BusinessVersion: version, Headers: []Header{{Key: "a", Value: strings.Repeat("x", 128)}}}}
		wire := &raftcmdv1.MessageEnvelope{MessageId: input.Metadata.MessageID, BusinessVersion: version, Headers: []*raftcmdv1.Header{{Key: "a", Value: strings.Repeat("x", 128)}}}
		encoded, err := proto.Marshal(wire)
		if err != nil {
			t.Fatal(err)
		}
		got, err := EnvelopeEncodedSize(input)
		if err != nil {
			t.Fatal(err)
		}
		if got != uint64(len(encoded)) {
			t.Fatalf("version=%d 长度错误：got=%d proto=%d", version, got, len(encoded))
		}
	}
}

func TestBatchEnvelopeEncodedSizeRejectsInvalidUTF8(t *testing.T) {
	if _, err := EnvelopeEncodedSize(MessageEnvelope{Metadata: EnvelopeMetadata{MessageID: string([]byte{0xff})}}); err == nil {
		t.Fatal("非法 UTF-8 信封字段未被拒绝")
	}
}

func TestBatchEnvelopeEncodedSizePolicyLimitMinusExactPlus(t *testing.T) {
	envelope := MessageEnvelope{Metadata: EnvelopeMetadata{MessageID: "limit"}, Body: make([]byte, 64)}
	wire := &raftcmdv1.MessageEnvelope{MessageId: "limit", Body: envelope.Body}
	encoded, err := proto.Marshal(wire)
	if err != nil {
		t.Fatal(err)
	}
	limit := uint32(len(encoded))
	for _, test := range []struct {
		delta     int
		wantValid bool
	}{{-1, false}, {0, true}, {1, true}} {
		command := BatchCommand{Kind: CmdPublishBatch, QueueUID: "queue-a", PartitionUID: "partition-a", Publish: &PublishBatchInput{Policy: DefaultTaskPolicy(1), Envelopes: []MessageEnvelope{envelope}}}
		command.Publish.Policy.MaxMessageBytes = uint32(int64(limit) + int64(test.delta))
		err := command.Validate()
		if (err == nil) != test.wantValid {
			t.Fatalf("limit delta=%d 校验结果错误：%v", test.delta, err)
		}
	}
}

func TestBatchEnvelopeEncodedSizeCountsZeroValueAsEmptyMessage(t *testing.T) {
	encoded, err := proto.Marshal(&raftcmdv1.MessageEnvelope{})
	if err != nil {
		t.Fatal(err)
	}
	got, err := EnvelopeEncodedSize(MessageEnvelope{})
	if err != nil {
		t.Fatal(err)
	}
	if got != uint64(len(encoded)) {
		t.Fatalf("零值信封编码长度错误：got=%d proto.Marshal=%d", got, len(encoded))
	}
}
