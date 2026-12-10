package queue

import (
	"strings"
	"testing"
	"time"
)

func TestPositionCompareLexicographic(t *testing.T) {
	cases := []struct {
		name string
		a, b Position
		want int
	}{
		{"先比较索引", Position{Index: 3, Ordinal: ^uint32(0)}, Position{Index: 4}, -1},
		{"同索引序号零起点", Position{Index: 9, Ordinal: 0}, Position{Index: 9, Ordinal: 1}, -1},
		{"同索引最大序号", Position{Index: 9, Ordinal: 1}, Position{Index: 9, Ordinal: ^uint32(0)}, -1},
		{"相等", Position{Index: 9, Ordinal: ^uint32(0)}, Position{Index: 9, Ordinal: ^uint32(0)}, 0},
		{"逆序", Position{Index: 10}, Position{Index: 9, Ordinal: ^uint32(0)}, 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.a.Compare(tc.b); got != tc.want {
				t.Fatalf("Compare(%+v, %+v) = %d, want %d", tc.a, tc.b, got, tc.want)
			}
		})
	}
}

func TestPositionValidateRequiresPositiveIndex(t *testing.T) {
	if err := (Position{Ordinal: ^uint32(0)}).Validate(); err == nil {
		t.Fatal("Index=0 must be rejected even when ordinal is nonzero")
	}
	if err := (Position{Index: 1, Ordinal: ^uint32(0)}).Validate(); err != nil {
		t.Fatalf("largest ordinal is valid: %v", err)
	}
}

func TestEntryIDValidateRequiresPartitionAndPosition(t *testing.T) {
	valid := EntryID{PartitionUID: "partition-a", Position: Position{Index: 1}}
	if err := valid.Validate(); err != nil {
		t.Fatalf("valid entry: %v", err)
	}
	for name, id := range map[string]EntryID{
		"empty partition": {Position: Position{Index: 1}},
		"zero index":      {PartitionUID: "partition-a"},
	} {
		t.Run(name, func(t *testing.T) {
			if err := id.Validate(); err == nil {
				t.Fatalf("invalid entry %+v accepted", id)
			}
		})
	}
}

func TestValidateMessageIDUsesUTF8ByteLengthWithoutNormalization(t *testing.T) {
	valid := []string{"x", strings.Repeat("a", 128), strings.Repeat("界", 42) + "ab"} // 128 个 UTF-8 字节
	for _, id := range valid {
		if err := ValidateMessageID(id); err != nil {
			t.Errorf("valid %d-byte ID rejected: %v", len(id), err)
		}
	}
	invalid := []struct {
		name string
		id   string
	}{
		{"empty", ""},
		{"129 ascii bytes", strings.Repeat("a", 129)},
		{"multibyte overflow", strings.Repeat("界", 43)},
		{"invalid utf8", string([]byte{0xff})},
	}
	for _, tc := range invalid {
		t.Run(tc.name, func(t *testing.T) {
			if err := ValidateMessageID(tc.id); err == nil {
				t.Fatalf("invalid ID %q accepted", tc.id)
			}
		})
	}
	// 空格是标识内容，函数只校验编码和长度，不应擅自 trim。
	if err := ValidateMessageID(" "); err != nil {
		t.Fatalf("single space is a valid opaque ID: %v", err)
	}
}

func TestQueueStateValidate(t *testing.T) {
	valid := QueueState{
		QueueUID: "q", PartitionUID: "p",
		OwnerGroupUID: "owner-a",
		Fence:         QueueFence{Epoch: 1, Mode: ModeActive, Position: Position{Index: 1}},
		OwnerState:    OwnerActive,
	}
	if err := valid.Validate(); err != nil {
		t.Fatalf("valid queue state: %v", err)
	}
	invalid := []struct {
		name string
		edit func(*QueueState)
	}{
		{"missing queue", func(s *QueueState) { s.QueueUID = "" }},
		{"missing partition", func(s *QueueState) { s.PartitionUID = "" }},
		{"missing owner group", func(s *QueueState) { s.OwnerGroupUID = "" }},
		{"zero epoch", func(s *QueueState) { s.Fence.Epoch = 0 }},
		{"bad position", func(s *QueueState) { s.Fence.Position = Position{} }},
		{"unknown mode", func(s *QueueState) { s.Fence.Mode = "ALIEN" }},
		{"unknown owner", func(s *QueueState) { s.OwnerState = "ALIEN" }},
	}
	for _, tc := range invalid {
		t.Run(tc.name, func(t *testing.T) {
			state := valid
			tc.edit(&state)
			if err := state.Validate(); err == nil {
				t.Fatalf("invalid queue state %+v accepted", state)
			}
		})
	}
}

func TestTaskRecordValidateInvariants(t *testing.T) {
	policy := DefaultTaskPolicy(1)
	base := TaskRecord{
		QueueUID: "q",
		ID:       EntryID{PartitionUID: "p", Position: Position{Index: 2, Ordinal: 1}},
		Metadata: EnvelopeMetadata{MessageID: "message"},
		State:    StateAvailable, Generation: 0,
		Policy: policy, ReadySequence: Position{Index: 3},
	}
	if err := base.Validate(); err != nil {
		t.Fatalf("initial available record is valid: %v", err)
	}
	leased := base
	leased.State, leased.ReadySequence = StateLeased, Position{}
	leased.HasActiveToken, leased.ActiveTokenHash = true, TokenHash{1}
	leased.DeliveryCount, leased.LeaseRevision, leased.LeaseDuration = 1, 1, policy.LeaseDuration
	retrying := base
	retrying.State, retrying.ReadySequence = StateRetryPending, Position{}
	retrying.RetryGeneration, retrying.RetryDelay, retrying.DeliveryCount = 1, time.Second, 1
	cases := []struct {
		name string
		from TaskRecord
		edit func(*TaskRecord)
	}{
		{"identity required", base, func(r *TaskRecord) { r.QueueUID = "" }},
		{"policy validated", base, func(r *TaskRecord) { r.Policy.PolicyVersion = 0 }},
		{"available ready position required", base, func(r *TaskRecord) { r.ReadySequence = Position{} }},
		{"nonavailable has no ready position", retrying, func(r *TaskRecord) { r.ReadySequence = Position{Index: 4} }},
		{"leased requires active token", leased, func(r *TaskRecord) { r.HasActiveToken = false }},
		{"active only while leased", base, func(r *TaskRecord) { r.HasActiveToken = true; r.ActiveTokenHash[0] = 1 }},
		{"leased revision required", leased, func(r *TaskRecord) { r.LeaseRevision = 0 }},
		{"leased count required", leased, func(r *TaskRecord) { r.DeliveryCount = 0 }},
		{"lease duration frozen", leased, func(r *TaskRecord) { r.LeaseDuration = policy.LeaseDuration - 1 }},
		{"active hash cleared outside lease", base, func(r *TaskRecord) { r.ActiveTokenHash[0] = 1 }},
		{"revision cleared outside lease", base, func(r *TaskRecord) { r.LeaseRevision = 1 }},
		{"duration cleared outside lease", base, func(r *TaskRecord) { r.LeaseDuration = time.Second }},
		{"late token only allowed in waiting states", func() TaskRecord {
			r := base
			r.State = StateDLQ
			r.ReadySequence = Position{}
			r.DeliveryCount = 1
			r.DLQPosition = Position{Index: 5}
			return r
		}(), func(r *TaskRecord) { r.HasLateAckToken = true; r.LateAckTokenHash[0] = 1 }},
		{"late token cannot coexist with active", leased, func(r *TaskRecord) { r.HasLateAckToken = true; r.LateAckTokenHash[0] = 2 }},
		{"late hash requires explicit flag", base, func(r *TaskRecord) { r.LateAckTokenHash[0] = 1 }},
		{"late token requires a prior delivery", base, func(r *TaskRecord) { r.HasLateAckToken = true }},
		{"late token requires remaining attempts", base, func(r *TaskRecord) { r.HasLateAckToken = true; r.DeliveryCount = policy.MaxDeliveryAttempts }},
		{"retry pending requires generation", func() TaskRecord { r := retrying; r.RetryGeneration = 0; return r }(), func(r *TaskRecord) { r.RetryGeneration = 0 }},
		{"retry pending requires remaining attempts", retrying, func(r *TaskRecord) { r.DeliveryCount = policy.MaxDeliveryAttempts }},
		{"retry delay bounded", retrying, func(r *TaskRecord) { r.RetryDelay = policy.RetryMaxDelay + 1 }},
		{"retry delay nonnegative", retrying, func(r *TaskRecord) { r.RetryDelay = -1 }},
		{"nonretry has no delay", base, func(r *TaskRecord) { r.RetryDelay = 1 }},
		{"delivery count bounded", base, func(r *TaskRecord) { r.DeliveryCount = policy.MaxDeliveryAttempts + 1 }},
		{"leased count cannot be zero", leased, func(r *TaskRecord) { r.DeliveryCount = 0 }},
		{"retry count cannot be zero", retrying, func(r *TaskRecord) { r.DeliveryCount = 0 }},
		{"dlq count cannot be zero", func() TaskRecord {
			r := base
			r.State = StateDLQ
			r.ReadySequence = Position{}
			r.DeliveryCount = 1
			r.DLQPosition = Position{Index: 5}
			return r
		}(), func(r *TaskRecord) { r.DeliveryCount = 0 }},
		{"completed count cannot be zero", func() TaskRecord {
			r := base
			r.State = StateCompleted
			r.ReadySequence = Position{}
			r.DeliveryCount = 1
			r.TerminalSequence = 1
			return r
		}(), func(r *TaskRecord) { r.DeliveryCount = 0 }},
		{"discarded count cannot be zero", func() TaskRecord {
			r := base
			r.State = StateDiscarded
			r.ReadySequence = Position{}
			r.DeliveryCount = 1
			r.TerminalSequence = 1
			return r
		}(), func(r *TaskRecord) { r.DeliveryCount = 0 }},
		{"unknown state rejected", base, func(r *TaskRecord) { r.State = "UNKNOWN" }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			record := tc.from
			tc.edit(&record)
			if err := record.Validate(); err == nil {
				t.Fatalf("invalid record %+v accepted", record)
			}
		})
	}
	// Has 字段明确表示 token 是否存在，因此全零 hash 也是合法 token 内容。
	zeroHashLease := leased
	zeroHashLease.ActiveTokenHash = TokenHash{}
	if err := zeroHashLease.Validate(); err != nil {
		t.Fatalf("explicitly present zero hash is valid: %v", err)
	}
	lateAvailable := base
	lateAvailable.DeliveryCount = 1
	lateAvailable.HasLateAckToken, lateAvailable.LateAckTokenHash = true, TokenHash{2}
	if err := lateAvailable.Validate(); err != nil {
		t.Fatalf("available record may retain a late token: %v", err)
	}
	// Retry generation 可保留历史值；0 generation 也是合法初始代。
	retry := retrying
	retry.RetryGeneration = 4
	if err := retry.Validate(); err != nil {
		t.Fatalf("retry record with historical generation: %v", err)
	}
	completed := base
	completed.State, completed.ReadySequence, completed.Generation, completed.DeliveryCount, completed.TerminalSequence = StateCompleted, Position{}, 0, 1, 1
	if err := completed.Validate(); err != nil {
		t.Fatalf("generation zero terminal record: %v", err)
	}
}

func TestTaskRecordCloneCopiesHeaders(t *testing.T) {
	original := TaskRecord{Metadata: EnvelopeMetadata{Headers: []Header{{Key: "a", Value: "before"}}}}
	clone := original.Clone()
	clone.Metadata.Headers[0].Value = "after"
	if original.Metadata.Headers[0].Value != "before" {
		t.Fatal("clone header mutation changed source record")
	}
}

func TestMessageEnvelopeCloneCopiesBodyAndHeaders(t *testing.T) {
	original := MessageEnvelope{
		Metadata: EnvelopeMetadata{Headers: []Header{{Key: "a", Value: "before"}}},
		Body:     []byte("before"),
	}
	clone := original.Clone()
	clone.Metadata.Headers[0].Value = "after"
	clone.Body[0] = 'A'
	if original.Metadata.Headers[0].Value != "before" || string(original.Body) != "before" {
		t.Fatal("clone mutation changed source envelope")
	}
}
