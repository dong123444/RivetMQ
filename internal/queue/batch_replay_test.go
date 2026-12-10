package queue

import "testing"

func TestBatchValidateCountBounds(t *testing.T) {
	for _, count := range []int{1, 32} {
		command := validPublishBatch()
		command.Publish.Envelopes = make([]MessageEnvelope, count)
		for i := range command.Publish.Envelopes {
			command.Publish.Envelopes[i].Metadata.MessageID = "item"
		}
		if err := command.Validate(); err != nil {
			t.Fatalf("%d 项合法批次被拒绝：%v", count, err)
		}
	}
	for _, count := range []int{0, 33} {
		command := validPublishBatch()
		command.Publish.Envelopes = make([]MessageEnvelope, count)
		if err := command.Validate(); err == nil {
			t.Fatalf("%d 项批次应因条数界限而明确拒绝，got %v", count, err)
		}
	}
}

func TestBatchValidateAllKindsAt32AndRejects33(t *testing.T) {
	baseID := EntryID{PartitionUID: "partition-a", Position: Position{Index: 4}}
	commands := []BatchCommand{
		{Kind: CmdPublishBatch, QueueUID: "queue-a", PartitionUID: "partition-a", Publish: &PublishBatchInput{Policy: DefaultTaskPolicy(1), Envelopes: make([]MessageEnvelope, 32)}},
		{Kind: CmdACKBatch, QueueUID: "queue-a", PartitionUID: "partition-a", ACK: &ACKBatchInput{Items: make([]ACKBatchItem, 32)}},
		{Kind: CmdRenewBatch, QueueUID: "queue-a", PartitionUID: "partition-a", Renew: &RenewBatchInput{Items: make([]RenewBatchItem, 32)}},
		{Kind: CmdNACKBatch, QueueUID: "queue-a", PartitionUID: "partition-a", NACK: &NACKBatchInput{Items: make([]NACKBatchItem, 32)}},
	}
	for _, command := range commands {
		switch command.Kind {
		case CmdPublishBatch:
			for i := range command.Publish.Envelopes {
				command.Publish.Envelopes[i].Metadata.MessageID = "item"
			}
		case CmdACKBatch:
			for i := range command.ACK.Items {
				command.ACK.Items[i] = ACKBatchItem{EntryID: baseID}
			}
		case CmdRenewBatch:
			for i := range command.Renew.Items {
				command.Renew.Items[i] = RenewBatchItem{EntryID: baseID, Input: RenewInput{ExpectedRevision: 1, LeaseDuration: DefaultTaskPolicy(1).LeaseDuration}}
			}
		case CmdNACKBatch:
			for i := range command.NACK.Items {
				command.NACK.Items[i] = NACKBatchItem{EntryID: baseID, Input: NACKInput{ExpectedRevision: 1}}
			}
		}
		if err := command.Validate(); err != nil {
			t.Fatalf("32 项 %s 被拒绝：%v", command.Kind, err)
		}
		tooMany := command.Clone()
		switch tooMany.Kind {
		case CmdPublishBatch:
			tooMany.Publish.Envelopes = append(tooMany.Publish.Envelopes, MessageEnvelope{Metadata: EnvelopeMetadata{MessageID: "extra"}})
		case CmdACKBatch:
			tooMany.ACK.Items = append(tooMany.ACK.Items, ACKBatchItem{EntryID: baseID})
		case CmdRenewBatch:
			tooMany.Renew.Items = append(tooMany.Renew.Items, RenewBatchItem{EntryID: baseID, Input: RenewInput{ExpectedRevision: 1, LeaseDuration: DefaultTaskPolicy(1).LeaseDuration}})
		case CmdNACKBatch:
			tooMany.NACK.Items = append(tooMany.NACK.Items, NACKBatchItem{EntryID: baseID, Input: NACKInput{ExpectedRevision: 1}})
		}
		if err := tooMany.Validate(); err == nil {
			t.Fatalf("33 项 %s 未被拒绝", command.Kind)
		}
	}
}

func TestBatchValidateRejectsWrongPayloadAndEntryScope(t *testing.T) {
	command := validPublishBatch()
	command.ACK = &ACKBatchInput{Items: []ACKBatchItem{{EntryID: EntryID{PartitionUID: "partition-test", Position: Position{Index: 1}}}}}
	if err := command.Validate(); err == nil {
		t.Fatal("混合 payload 未被拒绝")
	}

	command = BatchCommand{Kind: CmdACKBatch, QueueUID: "queue-test", PartitionUID: "partition-test", ACK: &ACKBatchInput{Items: []ACKBatchItem{{EntryID: EntryID{PartitionUID: "foreign", Position: Position{Index: 1}}}}}}
	if err := command.Validate(); err == nil {
		t.Fatal("跨分区 EntryID 未被拒绝")
	}
	command.Kind = CmdRenewBatch
	if err := command.Validate(); err == nil {
		t.Fatal("batch kind 与 payload 不匹配未被拒绝")
	}
}

func TestBatchValidateAllowsZeroGeneration(t *testing.T) {
	command := BatchCommand{Kind: CmdACKBatch, QueueUID: "queue-a", PartitionUID: "partition-a",
		ACK: &ACKBatchInput{Items: []ACKBatchItem{{EntryID: EntryID{PartitionUID: "partition-a", Position: Position{Index: 1}}, Generation: 0}}}}
	if err := command.Validate(); err != nil {
		t.Fatalf("generation=0 是合法输入，校验却失败：%v", err)
	}
}
