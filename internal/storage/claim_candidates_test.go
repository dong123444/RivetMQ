package storage

import (
	"bytes"
	"errors"
	"strings"
	"testing"

	"github.com/dong123444/RivetMQ/internal/dataquery"
	"github.com/dong123444/RivetMQ/internal/queue"
	"go.etcd.io/bbolt"
)

func TestClaimCandidatesReturnsReadyOrderAndBodyReference(t *testing.T) {
	state, body := stateFixture(t)
	result := stateApply(t, state, body, 2, statePublish())
	meta, queueState, candidates, err := state.ClaimCandidates(1, nil)
	if err != nil {
		t.Fatalf("查询 ready 候选: %v", err)
	}
	if meta.AppliedIndex != 2 || queueState.QueueUID != validIdentity().Scope.QueueUID || len(candidates) != 1 {
		t.Fatalf("候选视图身份/数量不符: meta=%+v queue=%+v count=%d", meta, queueState, len(candidates))
	}
	if candidates[0].Task.ID != result.EntryID || candidates[0].Task.State != queue.StateAvailable || candidates[0].BodyRef.EntryID != result.EntryID {
		t.Fatalf("候选任务与正文引用不匹配: %+v", candidates[0])
	}
	claimState, err := state.ClaimState()
	if err != nil {
		t.Fatalf("有界读取 Claim 状态: %v", err)
	}
	if claimState.Meta.AppliedIndex != meta.AppliedIndex || claimState.Queue != queueState {
		t.Fatalf("ClaimState 与候选读取的原子状态不一致: claim=%+v candidatesMeta=%+v candidatesQueue=%+v", claimState, meta, queueState)
	}
}

func TestClaimCandidatesBoundsEveryDecodedRow(t *testing.T) {
	cases := []struct {
		name    string
		bucket  string
		metaKey []byte
	}{
		{name: "meta-applied", bucket: BucketMeta, metaKey: metaKeyApplied},
		{name: "meta-queue", bucket: BucketMeta, metaKey: metaKeyQueue},
		{name: "bodyrefs", bucket: BucketBodyRefs},
		{name: "renew", bucket: BucketRenew},
		{name: "completion", bucket: BucketCompletion},
		{name: "disposition", bucket: BucketDisposition},
	}
	for _, testCase := range cases {
		testCase := testCase
		t.Run(testCase.name, func(t *testing.T) {
			state, body := stateFixture(t)
			published := stateApply(t, state, body, 2, statePublish())
			key := testCase.metaKey
			if key == nil {
				key, _ = keyEntry(published.EntryID)
			}
			raw := bytes.Repeat([]byte("x"), int(claimCandidateMaxRowBytes)+1)
			if err := state.db.Update(func(tx *bbolt.Tx) error {
				return tx.Bucket([]byte(testCase.bucket)).Put(key, raw)
			}); err != nil {
				t.Fatal(err)
			}
			_, _, _, err := state.ClaimCandidates(1, nil)
			var budget dataquery.BudgetError
			var fault *Fault
			if !errors.As(err, &budget) || errors.As(err, &fault) {
				t.Fatalf("超限 %s row 未先返回独立预算错误: %T %v", testCase.name, err, err)
			}
			if testCase.name == "meta-applied" || testCase.name == "meta-queue" {
				_, stateErr := state.ClaimState()
				var stateBudget dataquery.BudgetError
				var stateFault *Fault
				if !errors.As(stateErr, &stateBudget) || errors.As(stateErr, &stateFault) {
					t.Fatalf("超限 %s row 未使 ClaimState 先返回独立预算错误: %T %v", testCase.name, stateErr, stateErr)
				}
			}
		})
	}
}

func TestClaimCandidatesEnforcesTwoMiBTotalCandidateRows(t *testing.T) {
	state, body := stateFixture(t)
	var last queue.EntryID
	for i := 0; i < 3; i++ {
		command := statePublish()
		command.Publish.Envelope.Metadata.MessageID = string(rune('a' + i))
		command.Publish.Envelope.Metadata.CorrelationID = strings.Repeat("x", 700*1024)
		last = stateApply(t, state, body, uint64(i+2), command).EntryID
	}
	_, _, _, err := state.ClaimCandidates(3, nil)
	var budget dataquery.BudgetError
	if !errors.As(err, &budget) || budget.LimitBytes != claimCandidateMaxTotalBytes {
		t.Fatalf("候选行总量超过 2 MiB 未触发 typed budget: last=%+v budget=%+v err=%v", last, budget, err)
	}
}

func TestClaimCandidatesCorruptBodyReferenceRemainsFault(t *testing.T) {
	state, body := stateFixture(t)
	published := stateApply(t, state, body, 2, statePublish())
	key, err := keyEntry(published.EntryID)
	if err != nil {
		t.Fatal(err)
	}
	if err := state.db.Update(func(tx *bbolt.Tx) error {
		ref, err := decodeRow[BodyRef](tx.Bucket([]byte(BucketBodyRefs)).Get(key))
		if err != nil {
			return err
		}
		ref.Length++
		encoded, err := encodeRow(ref)
		if err != nil {
			return err
		}
		return tx.Bucket([]byte(BucketBodyRefs)).Put(key, encoded)
	}); err != nil {
		t.Fatal(err)
	}
	_, _, _, err = state.ClaimCandidates(1, nil)
	var fault *Fault
	if !errors.As(err, &fault) || fault.Code != FaultCorrupt {
		t.Fatalf("损坏的 BodyRef 未保留 FaultCorrupt: %T %v", err, err)
	}
}

func TestClaimCandidatesPreservesReadyOrderAndSkipsOnlyReserved(t *testing.T) {
	state, body := stateFixture(t)
	first := stateApply(t, state, body, 2, statePublish())
	second := stateApply(t, state, body, 3, statePublish())
	candidates, err := func() ([]ClaimCandidate, error) {
		_, _, values, err := state.ClaimCandidates(2, map[queue.EntryID]struct{}{first.EntryID: {}})
		return values, err
	}()
	if err != nil {
		t.Fatalf("读取已保留队头后的候选: %v", err)
	}
	if len(candidates) != 1 || candidates[0].Task.ID != second.EntryID {
		t.Fatalf("保留候选以外的 ready 顺序不符: %+v", candidates)
	}
}

func TestClaimCandidatesReservationLimitIsTypedBudget(t *testing.T) {
	state, _ := stateFixture(t)
	reserved := make(map[queue.EntryID]struct{}, claimCandidateMaxReservations+1)
	for i := 0; i <= claimCandidateMaxReservations; i++ {
		reserved[queue.EntryID{PartitionUID: "partition-a", Position: queue.Position{Index: uint64(i + 1)}}] = struct{}{}
	}
	_, _, _, err := state.ClaimCandidates(1, reserved)
	var budget ClaimCandidateReservationLimitError
	var fault *Fault
	if !errors.As(err, &budget) || errors.As(err, &fault) {
		t.Fatalf("reservation 超限未返回独立预算错误: %T %v", err, err)
	}
}
