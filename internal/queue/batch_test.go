package queue

import "testing"

func validPublishBatch() BatchCommand {
	return BatchCommand{
		Kind: CmdPublishBatch, QueueUID: "queue-test", PartitionUID: "partition-test",
		Publish: &PublishBatchInput{Policy: DefaultTaskPolicy(1), Envelopes: []MessageEnvelope{
			{Metadata: EnvelopeMetadata{MessageID: "one"}, Body: []byte("body-one")},
		}},
	}
}

func TestBatchValidateAcceptsValidPayloadAndRejectsMixedPayload(t *testing.T) {
	valid := validPublishBatch()
	if err := valid.Validate(); err != nil {
		t.Fatalf("合法单项 PublishBatch 被拒绝：%v", err)
	}
	valid.ACK = &ACKBatchInput{Items: []ACKBatchItem{{}}}
	if err := valid.Validate(); err == nil {
		t.Fatal("互斥 payload 未被拒绝")
	}
}

func TestBatchCommandClonePreventsAliases(t *testing.T) {
	original := validPublishBatch()
	original.Publish.Envelopes[0].Metadata.Headers = []Header{{Key: "a", Value: "before"}}
	cloned := original.Clone()
	if cloned.Publish == nil || len(cloned.Publish.Envelopes) != 1 || len(cloned.Publish.Envelopes[0].Body) == 0 || len(cloned.Publish.Envelopes[0].Metadata.Headers) != 1 {
		t.Fatal("BatchCommand.Clone 未保留完整信封数据")
	}
	cloned.Publish.Envelopes[0].Body[0] = 'X'
	cloned.Publish.Envelopes[0].Metadata.Headers[0].Value = "after"
	if string(original.Publish.Envelopes[0].Body) != "body-one" || original.Publish.Envelopes[0].Metadata.Headers[0].Value != "before" {
		t.Fatal("BatchCommand.Clone 与原始信封共享可变数据")
	}
	result := BatchResult{Items: []Result{{Code: CodeApplied}}}
	copy := result.Clone()
	if len(copy.Items) != len(result.Items) {
		t.Fatal("BatchResult.Clone 未保留结果数量")
	}
	copy.Items[0].Code = CodeConflict
	if result.Items[0].Code != CodeApplied {
		t.Fatal("BatchResult.Clone 与原结果共享切片")
	}
}
