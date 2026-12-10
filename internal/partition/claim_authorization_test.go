package partition

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"github.com/dong123444/RivetMQ/internal/apicontract"
	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/storage"
)

func TestClaimAuthorizationRejectsBeforeCandidateLookup(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	gate, session, _ := authorizationFixtureWithPermissions(t, nil, []meta.Permission{meta.PermissionQueuePublish, meta.PermissionQueueInspect})
	var candidateReads atomic.Int32
	r, err := openAuthorizationRunner(t, Options{DataDir: t.TempDir(), Identity: runnerIdentity([]uint64{1}, 1), ManualTicks: true, AuthGate: gate, Hook: func(point storage.Point) error {
		if point == claimBeforeCandidatesPoint {
			candidateReads.Add(1)
		}
		return nil
	}}, session)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close(ctx)
	if err := r.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	proposal, err := proposeFixtureCommand(r, ctx, runnerPublish())
	if err != nil {
		t.Fatal(err)
	}
	if result := <-proposal.Done; result.Err != nil {
		t.Fatal(result.Err)
	}
	request, err := apicontract.NormalizeClaim(&apiv1.ClaimRequest{Target: &apiv1.QueueTarget{ClusterUid: "c", QueueUid: "q", PartitionUid: "p", PlacementEpoch: 1}, MaxMessages: 1, MaxResponseBytes: 4 << 20})
	if err != nil {
		t.Fatal(err)
	}
	_, err = r.ClaimAuthorized(ctx, session, request)
	if !errors.Is(err, auth.ErrPermissionDenied) {
		t.Fatalf("没有 queue.consume 的会话必须在读候选前拒绝：%v", err)
	}
	if candidateReads.Load() != 0 {
		t.Fatalf("授权失败后仍读取了 Claim 候选：%d", candidateReads.Load())
	}
}

func TestClaimWaitTicketInvalidationOnRevokeTTLAndSeal(t *testing.T) {
	for _, action := range []string{"revoke", "ttl", "seal"} {
		t.Run(action, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
			defer cancel()
			clock := newMutableAuthClock(time.Now())
			gate, session, revoke := authorizationFixtureWithPermissions(t, clock, []meta.Permission{meta.PermissionQueueConsume})
			budget := NewClaimBudget()
			r, err := openAuthorizationRunner(t, Options{DataDir: t.TempDir(), Identity: runnerIdentity([]uint64{1}, 1), ManualTicks: true, AuthGate: gate, ClaimBudget: budget}, session)
			if err != nil {
				t.Fatal(err)
			}
			defer closeBatchTestRunner(t, r)
			if err := r.Campaign(ctx); err != nil {
				t.Fatal(err)
			}
			request, err := apicontract.NormalizeClaim(&apiv1.ClaimRequest{Target: &apiv1.QueueTarget{ClusterUid: "c", QueueUid: "q", PartitionUid: "p", PlacementEpoch: 1}, MaxMessages: 1, WaitTimeoutMs: 10000, MaxResponseBytes: 4 << 20})
			if err != nil {
				t.Fatal(err)
			}
			type answer struct {
				outcome apicontract.ClaimOutcome
				err     error
			}
			answerCh := make(chan answer, 1)
			go func() {
				outcome, claimErr := r.ClaimAuthorized(ctx, session, request)
				answerCh <- answer{outcome: outcome, err: claimErr}
			}()
			deadline := time.Now().Add(2 * time.Second)
			for time.Now().Before(deadline) {
				budget.mu.Lock()
				waiters := budget.waiters
				budget.mu.Unlock()
				if waiters == 1 {
					break
				}
				time.Sleep(time.Millisecond)
			}
			budget.mu.Lock()
			waiters := budget.waiters
			budget.mu.Unlock()
			if waiters != 1 {
				t.Fatal("已认证 Claim 未安装等待者")
			}
			var expected error
			switch action {
			case "revoke":
				revoke()
				expected = auth.ErrUnauthenticated
			case "ttl":
				clock.Advance(auth.DefaultLimits().TTL)
				expected = auth.ErrAuthorityUnavailable
			case "seal":
				if _, err := gate.Seal(ctx); err != nil {
					t.Fatalf("Gate.Seal失败：%v", err)
				}
				expected = auth.ErrServiceSealed
			}
			select {
			case got := <-answerCh:
				if !errors.Is(got.err, expected) || len(got.outcome.Deliveries) != 0 {
					t.Fatalf("%s 后已接纳等待者必须拒绝交付：outcome=%+v err=%v want=%v", action, got.outcome, got.err, expected)
				}
			case <-ctx.Done():
				t.Fatalf("%s 后等待者没有收敛", action)
			}
			deadline = time.Now().Add(2 * time.Second)
			for time.Now().Before(deadline) {
				budget.mu.Lock()
				waiters = budget.waiters
				budget.mu.Unlock()
				if waiters == 0 {
					return
				}
				time.Sleep(time.Millisecond)
			}
			t.Fatal("撤权/TTL/Seal 后 waiter/ticket 预算没有释放")
		})
	}
}
