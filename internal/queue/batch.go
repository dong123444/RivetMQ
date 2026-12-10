package queue

const (
	CmdPublishBatch CommandKind = "PUBLISH_BATCH"
	CmdACKBatch     CommandKind = "ACK_BATCH"
	CmdRenewBatch   CommandKind = "RENEW_BATCH"
	CmdNACKBatch    CommandKind = "NACK_BATCH"
)

type BatchCommand struct {
	Kind         CommandKind
	QueueUID     QueueUID
	PartitionUID PartitionUID
	Publish      *PublishBatchInput
	ACK          *ACKBatchInput
	Renew        *RenewBatchInput
	NACK         *NACKBatchInput
}

type PublishBatchInput struct {
	Envelopes []MessageEnvelope
	Policy    TaskPolicySnapshot
}

type ACKBatchItem struct {
	EntryID    EntryID
	Generation uint64
	TokenHash  TokenHash
}

type RenewBatchItem struct {
	EntryID    EntryID
	Generation uint64
	Input      RenewInput
}

type NACKBatchItem struct {
	EntryID    EntryID
	Generation uint64
	Permanent  bool
	Input      NACKInput
}

type ACKBatchInput struct{ Items []ACKBatchItem }
type RenewBatchInput struct{ Items []RenewBatchItem }
type NACKBatchInput struct{ Items []NACKBatchItem }

type BatchResult struct{ Items []Result }

func (c BatchCommand) Clone() BatchCommand {
	copy := c
	if c.Publish != nil {
		publish := *c.Publish
		publish.Envelopes = make([]MessageEnvelope, len(c.Publish.Envelopes))
		for i, envelope := range c.Publish.Envelopes {
			publish.Envelopes[i] = envelope.Clone()
		}
		copy.Publish = &publish
	}
	if c.ACK != nil {
		ack := *c.ACK
		ack.Items = append([]ACKBatchItem(nil), c.ACK.Items...)
		copy.ACK = &ack
	}
	if c.Renew != nil {
		renew := *c.Renew
		renew.Items = append([]RenewBatchItem(nil), c.Renew.Items...)
		copy.Renew = &renew
	}
	if c.NACK != nil {
		nack := *c.NACK
		nack.Items = append([]NACKBatchItem(nil), c.NACK.Items...)
		copy.NACK = &nack
	}
	return copy
}

func (r BatchResult) Clone() BatchResult {
	r.Items = append([]Result(nil), r.Items...)
	return r
}
