package queue

import (
	"testing"
	"time"
)

func TestCommandValidatePayloadAndTargets(t *testing.T) {
	valid := Command{Kind: CmdPublish, QueueUID: "queue-a", PartitionUID: "partition-a", Publish: &PublishInput{
		Envelope: MessageEnvelope{Metadata: EnvelopeMetadata{MessageID: "message"}}, Policy: DefaultTaskPolicy(1),
	}}
	if err := valid.Validate(); err != nil {
		t.Fatalf("valid publish: %v", err)
	}
	cases := []struct {
		name string
		edit func(*Command)
	}{
		{"missing queue", func(c *Command) { c.QueueUID = "" }},
		{"missing partition", func(c *Command) { c.PartitionUID = "" }},
		{"unexpected entry id", func(c *Command) { c.EntryID = EntryID{PartitionUID: "partition-a", Position: Position{Index: 1}} }},
		{"unexpected generation", func(c *Command) { c.Generation = 1 }},
		{"missing payload", func(c *Command) { c.Publish = nil }},
		{"extra payload", func(c *Command) { c.Claim = &ClaimInput{} }},
		{"invalid message id", func(c *Command) { c.Publish.Envelope.Metadata.MessageID = string([]byte{0xff}) }},
		{"invalid policy", func(c *Command) { c.Publish.Policy.PolicyVersion = 0 }},
		{"routing key too large", func(c *Command) { c.Publish.Envelope.Metadata.RoutingKey = string(make([]byte, 257)) }},
		{"content type too large", func(c *Command) { c.Publish.Envelope.Metadata.ContentType = string(make([]byte, 129)) }},
		{"too many headers", func(c *Command) { c.Publish.Envelope.Metadata.Headers = make([]Header, 65) }},
		{"reserved header", func(c *Command) { c.Publish.Envelope.Metadata.Headers = []Header{{Key: "rivetmq.internal"}} }},
		{"duplicate or unsorted headers", func(c *Command) { c.Publish.Envelope.Metadata.Headers = []Header{{Key: "z"}, {Key: "a"}} }},
		{"oversized header value", func(c *Command) {
			c.Publish.Envelope.Metadata.Headers = []Header{{Key: "a", Value: string(make([]byte, 4097))}}
		}},
		{"header keys and values exceed aggregate", func(c *Command) {
			c.Publish.Envelope.Metadata.Headers = []Header{{Key: "a", Value: string(make([]byte, 4096))}, {Key: "b", Value: string(make([]byte, 4096))}, {Key: "c", Value: string(make([]byte, 4096))}, {Key: "d", Value: string(make([]byte, 4096))}}
		}},
	}
	boundary := valid
	boundary.Publish = &PublishInput{Policy: DefaultTaskPolicy(1), Envelope: MessageEnvelope{Metadata: EnvelopeMetadata{
		MessageID: "message",
		Headers:   []Header{{Key: "a", Value: string(make([]byte, 4095))}, {Key: "b", Value: string(make([]byte, 4095))}, {Key: "c", Value: string(make([]byte, 4095))}, {Key: "d", Value: string(make([]byte, 4095))}},
	}}}
	if err := boundary.Validate(); err != nil {
		t.Fatalf("header key plus value aggregate exactly 16 KiB must pass: %v", err)
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cmd := valid
			payload := *valid.Publish
			metadata := payload.Envelope.Metadata.Clone()
			payload.Envelope.Metadata = metadata
			cmd.Publish = &payload
			tc.edit(&cmd)
			if err := cmd.Validate(); err == nil {
				t.Fatalf("invalid command accepted: %+v", cmd)
			}
		})
	}

	renew := Command{Kind: CmdRenew, QueueUID: "queue-a", PartitionUID: "partition-a", EntryID: EntryID{PartitionUID: "partition-a", Position: Position{Index: 3}}, Generation: 1, Renew: &RenewInput{ExpectedRevision: 1, LeaseDuration: time.Second}}
	if err := renew.Validate(); err != nil {
		t.Fatalf("positive Renew duration is statically valid: %v", err)
	}
	renew.Renew.ExpectedRevision = 0
	if err := renew.Validate(); err == nil {
		t.Fatal("zero expected revision accepted")
	}
}

func TestCommandValidateEveryKindUnion(t *testing.T) {
	id := EntryID{PartitionUID: "partition-a", Position: Position{Index: 8}}
	base := func(kind CommandKind) Command {
		return Command{Kind: kind, QueueUID: "queue-a", PartitionUID: "partition-a", EntryID: id, Generation: 1}
	}
	cases := []struct {
		name string
		cmd  Command
	}{
		{"claim", func() Command {
			c := base(CmdClaim)
			c.Generation = 0
			c.Claim = &ClaimInput{ExpectedReadySequence: Position{Index: 2}, LeaseDuration: time.Second}
			return c
		}()},
		{"renew", func() Command {
			c := base(CmdRenew)
			c.Renew = &RenewInput{ExpectedRevision: 1, LeaseDuration: time.Second}
			return c
		}()},
		{"ack", func() Command { c := base(CmdACK); c.ACK = &ACKInput{}; return c }()},
		{"expire", func() Command { c := base(CmdExpire); c.Expire = &ExpireInput{ExpectedRevision: 1}; return c }()},
		{"retryable nack", func() Command {
			c := base(CmdRetryableNACK)
			c.NACK = &NACKInput{ExpectedRevision: 1, Reason: "retry"}
			return c
		}()},
		{"permanent nack", func() Command {
			c := base(CmdPermanentNACK)
			c.NACK = &NACKInput{ExpectedRevision: 1, Reason: "permanent"}
			return c
		}()},
		{"retry ready", func() Command {
			c := base(CmdRetryReady)
			c.RetryReady = &RetryReadyInput{ExpectedRetryGeneration: 1}
			return c
		}()},
		{"queue fence", func() Command {
			c := base(CmdQueueFence)
			c.EntryID = EntryID{}
			c.Generation = 0
			c.Fence = &QueueFenceInput{Epoch: 2, Mode: ModePausedAll}
			return c
		}()},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.cmd.Validate(); err != nil {
				t.Fatalf("valid %s command: %v", tc.name, err)
			}
		})
	}
	bad := cases[1].cmd
	bad.ACK = &ACKInput{}
	if err := bad.Validate(); err == nil {
		t.Fatal("multiple payload union members accepted")
	}
}

func TestCommandValidateAllowsInitialGenerationAndRequiresClaimTarget(t *testing.T) {
	id := EntryID{PartitionUID: "partition-a", Position: Position{Index: 4}}
	commands := []Command{
		{Kind: CmdClaim, QueueUID: "queue-a", PartitionUID: "partition-a", EntryID: id, Claim: &ClaimInput{ExpectedReadySequence: Position{Index: 2}, LeaseDuration: time.Second}},
		{Kind: CmdRenew, QueueUID: "queue-a", PartitionUID: "partition-a", EntryID: id, Renew: &RenewInput{ExpectedRevision: 1, LeaseDuration: time.Second}},
		{Kind: CmdACK, QueueUID: "queue-a", PartitionUID: "partition-a", EntryID: id, ACK: &ACKInput{}},
		{Kind: CmdRetryableNACK, QueueUID: "queue-a", PartitionUID: "partition-a", EntryID: id, NACK: &NACKInput{ExpectedRevision: 1}},
		{Kind: CmdPermanentNACK, QueueUID: "queue-a", PartitionUID: "partition-a", EntryID: id, NACK: &NACKInput{ExpectedRevision: 1}},
	}
	for _, cmd := range commands {
		if err := cmd.Validate(); err != nil {
			t.Errorf("generation zero %s command must be valid: %v", cmd.Kind, err)
		}
	}
	claim := commands[0]
	claim.EntryID = EntryID{}
	if err := claim.Validate(); err == nil {
		t.Fatal("Claim without its explicit target EntryID accepted")
	}
	claim = commands[0]
	claim.EntryID.PartitionUID = "partition-other"
	if err := claim.Validate(); err == nil {
		t.Fatal("Claim target from another partition accepted")
	}
}

func TestCommandValidateRejectsNegativeTimingAndOversizedReason(t *testing.T) {
	claim := Command{Kind: CmdClaim, QueueUID: "queue-a", PartitionUID: "partition-a", EntryID: EntryID{PartitionUID: "partition-a", Position: Position{Index: 2}}, Claim: &ClaimInput{ExpectedReadySequence: Position{Index: 1}, LeaseDuration: -1}}
	if err := claim.Validate(); err == nil {
		t.Fatal("negative Claim duration accepted")
	}
	for _, kind := range []CommandKind{CmdRetryableNACK, CmdPermanentNACK} {
		cmd := validNackCommand(kind)
		cmd.NACK.Reason = string(make([]byte, 1025))
		if err := cmd.Validate(); err == nil {
			t.Errorf("%s reason over 1 KiB accepted", kind)
		}
	}
	expire := Command{Kind: CmdExpire, QueueUID: "queue-a", PartitionUID: "partition-a", EntryID: EntryID{PartitionUID: "partition-a", Position: Position{Index: 2}}, Expire: &ExpireInput{ExpectedRevision: 1, RetryDelay: -1}}
	if err := expire.Validate(); err == nil {
		t.Fatal("negative Expire delay accepted")
	}
}

func TestRenewFingerprintUsesSemanticFieldsWithBoundaries(t *testing.T) {
	base := validRenewCommand()
	want, err := RenewFingerprint(base)
	if err != nil {
		t.Fatal(err)
	}
	identical, err := RenewFingerprint(base)
	if err != nil || identical != want {
		t.Fatalf("identical Renew fingerprint differs: %x %v", identical, err)
	}
	variants := []func(*Command){
		func(c *Command) { c.QueueUID = "queue-b" },
		func(c *Command) { c.PartitionUID = "partition-b"; c.EntryID.PartitionUID = "partition-b" },
		func(c *Command) { c.EntryID.Position.Ordinal++ },
		func(c *Command) { c.Generation++ },
		func(c *Command) { c.Renew.TokenHash[0] = 1 },
		func(c *Command) { c.Renew.ExpectedRevision++ },
		func(c *Command) { c.Renew.LeaseDuration++ },
	}
	for i, mutate := range variants {
		cmd := cloneCommand(base)
		mutate(&cmd)
		got, err := RenewFingerprint(cmd)
		if err != nil {
			t.Fatalf("variant %d invalid: %v", i, err)
		}
		if got == want {
			t.Errorf("semantic Renew field variant %d collided", i)
		}
	}
	// 不带长度前缀的裸字符串流完全相同，编码必须仍保持可区分。
	a := cloneCommand(base)
	a.QueueUID, a.PartitionUID, a.EntryID.PartitionUID = "aaa", "a", "a"
	b := cloneCommand(base)
	b.QueueUID, b.PartitionUID, b.EntryID.PartitionUID = "a", "aa", "aa"
	bareA := string(a.QueueUID) + string(a.PartitionUID) + string(a.EntryID.PartitionUID)
	bareB := string(b.QueueUID) + string(b.PartitionUID) + string(b.EntryID.PartitionUID)
	if bareA != bareB {
		t.Fatalf("boundary fixture is not ambiguous without length prefixes: %q != %q", bareA, bareB)
	}
	ha, err := RenewFingerprint(a)
	if err != nil {
		t.Fatal(err)
	}
	hb, err := RenewFingerprint(b)
	if err != nil {
		t.Fatal(err)
	}
	if ha == hb {
		t.Fatal("length-prefixed identity fields collided across concatenation boundary")
	}
}

func TestNackFingerprintExcludesLeaderRetryChoice(t *testing.T) {
	base := validNackCommand(CmdRetryableNACK)
	want, err := NackFingerprint(base)
	if err != nil {
		t.Fatal(err)
	}
	changedChoice := cloneCommand(base)
	changedChoice.NACK.RetryDelay = 4 * time.Second
	changedChoice.NACK.NextRetryGeneration = 99
	got, err := NackFingerprint(changedChoice)
	if err != nil {
		t.Fatal(err)
	}
	if got != want {
		t.Fatal("Leader retry choice must not change NACK semantic fingerprint")
	}
	variants := []func(*Command){
		func(c *Command) { c.QueueUID = "queue-b" },
		func(c *Command) { c.EntryID.Position.Ordinal++ },
		func(c *Command) { c.Generation++ },
		func(c *Command) { c.NACK.TokenHash[0] = 1 },
		func(c *Command) { c.NACK.ExpectedRevision++ },
		func(c *Command) { c.NACK.Reason = "other" },
		func(c *Command) { c.Kind = CmdPermanentNACK },
	}
	for i, mutate := range variants {
		cmd := cloneCommand(base)
		mutate(&cmd)
		got, err := NackFingerprint(cmd)
		if err != nil {
			t.Fatalf("variant %d invalid: %v", i, err)
		}
		if got == want {
			t.Errorf("semantic NACK field variant %d collided", i)
		}
	}
}

func TestAdminFingerprintExcludesPresentationAndServerPolicy(t *testing.T) {
	base := validAdminTestCommand(CmdRedrive)
	base.Admin.Audit.ActionID = "action-a"
	want, err := AdminFingerprint(base)
	if err != nil {
		t.Fatal(err)
	}
	changed := cloneCommand(base)
	changed.Admin.Audit.RequestID = "request-retry"
	changed.Admin.Audit.Source = "console"
	changed.Admin.Audit.ObservedWallTime = "later"
	changed.Admin.Audit.Policy = DefaultAuditPolicy(2)
	changed.Admin.NewPolicy = DefaultTaskPolicy(2)
	got, err := AdminFingerprint(changed)
	if err != nil || got != want {
		t.Fatalf("展示字段或服务端策略破坏 action 重试：%x %v", got, err)
	}
	variants := []func(*Command){
		func(c *Command) { c.Admin.Audit.Principal = "other-admin" },
		func(c *Command) { c.Admin.Audit.Reason = "另一个原因" },
		func(c *Command) { c.Admin.Audit.Target.Generation++; c.Generation++ },
		func(c *Command) {
			c.Admin.Audit.Target.EntryID.Position.Index++
			c.EntryID = c.Admin.Audit.Target.EntryID
		},
		func(c *Command) { c.Kind = CmdForceRedrive; c.Admin.Audit.Operation = CmdForceRedrive },
	}
	for i, mutate := range variants {
		cmd := cloneCommand(base)
		mutate(&cmd)
		got, err := AdminFingerprint(cmd)
		if err != nil {
			t.Fatalf("语义变体 %d 不应在测试夹具上失效：%v", i, err)
		}
		if got == want {
			t.Errorf("管理语义字段变体 %d 未改变 fingerprint", i)
		}
	}
}

func validRenewCommand() Command {
	return Command{Kind: CmdRenew, QueueUID: "queue-a", PartitionUID: "partition-a", EntryID: EntryID{PartitionUID: "partition-a", Position: Position{Index: 5, Ordinal: 2}}, Generation: 7, Renew: &RenewInput{TokenHash: TokenHash{3}, ExpectedRevision: 4, LeaseDuration: time.Second}}
}

func validNackCommand(kind CommandKind) Command {
	return Command{Kind: kind, QueueUID: "queue-a", PartitionUID: "partition-a", EntryID: EntryID{PartitionUID: "partition-a", Position: Position{Index: 5, Ordinal: 2}}, Generation: 7, NACK: &NACKInput{TokenHash: TokenHash{3}, ExpectedRevision: 4, RetryDelay: time.Second, NextRetryGeneration: 5, Reason: "temporary failure"}}
}

func cloneCommand(c Command) Command {
	if c.Publish != nil {
		value := *c.Publish
		value.Envelope = value.Envelope.Clone()
		c.Publish = &value
	}
	if c.Claim != nil {
		value := *c.Claim
		c.Claim = &value
	}
	if c.Renew != nil {
		value := *c.Renew
		c.Renew = &value
	}
	if c.ACK != nil {
		value := *c.ACK
		c.ACK = &value
	}
	if c.Expire != nil {
		value := *c.Expire
		c.Expire = &value
	}
	if c.NACK != nil {
		value := *c.NACK
		c.NACK = &value
	}
	if c.RetryReady != nil {
		value := *c.RetryReady
		c.RetryReady = &value
	}
	if c.Fence != nil {
		value := *c.Fence
		c.Fence = &value
	}
	if c.Admin != nil {
		value := *c.Admin
		c.Admin = &value
	}
	if c.Eligible != nil {
		value := *c.Eligible
		c.Eligible = &value
	}
	if c.Prune != nil {
		value := *c.Prune
		c.Prune = &value
	}
	return c
}
