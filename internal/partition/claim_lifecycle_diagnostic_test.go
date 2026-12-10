package partition

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"github.com/dong123444/RivetMQ/internal/apicontract"
	"github.com/dong123444/RivetMQ/internal/storage"
)

func TestClaimWatchdogAuthorityViewControlledClockDiagnostic(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	entered, release := make(chan struct{}), make(chan struct{})
	var armed atomic.Bool
	var fired atomic.Bool
	var candidatesCalls atomic.Int32
	var bodyReadCalls atomic.Int32
	var authorityViewCalls atomic.Int32
	clock := &testMonoClock{}
	r, err := openAuthorizedOwnerFixture(t, Options{DataDir: t.TempDir(), Identity: runnerIdentity([]uint64{1}, 1), TickInterval: time.Millisecond, ElectionTick: 3, HeartbeatTick: 1, Clock: clock, Hook: func(got storage.Point) error {
		if !armed.Load() {
			return nil
		}
		switch got {
		case claimBeforeCandidatesPoint:
			candidatesCalls.Add(1)
		case claimBeforeBodyReadPoint:
			bodyReadCalls.Add(1)
		case claimBeforeAuthorityViewPoint:
			authorityViewCalls.Add(1)
		default:
			return nil
		}
		if got != claimBeforeAuthorityViewPoint || !fired.CompareAndSwap(false, true) {
			return nil
		}
		close(entered)
		<-release
		return nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	closed := false
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
		if !closed {
			closeCtx, closeCancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer closeCancel()
			_ = r.Close(closeCtx)
		}
	}()
	if err := r.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	proposal, err := proposeFixtureCommand(r, ctx, runnerPublish())
	if err != nil {
		t.Fatal(err)
	}
	select {
	case outcome := <-proposal.Done:
		if outcome.Err != nil {
			t.Fatal(outcome.Err)
		}
	case <-ctx.Done():
		t.Fatal("初始化 Publish 未完成")
	}
	request, err := apicontract.NormalizeClaim(&apiv1.ClaimRequest{Target: &apiv1.QueueTarget{ClusterUid: "c", QueueUid: "q", PartitionUid: "p", PlacementEpoch: 1}, MaxMessages: 1, MaxResponseBytes: 4 << 20})
	if err != nil {
		t.Fatal(err)
	}
	armed.Store(true)
	type answer struct {
		outcome apicontract.ClaimOutcome
		err     error
	}
	claimDone := make(chan answer, 1)
	go func() {
		outcome, claimErr := claimFixture(r, ctx, request)
		claimDone <- answer{outcome: outcome, err: claimErr}
	}()
	select {
	case <-entered:
	case got := <-claimDone:
		t.Fatalf("Claim在authority-view hook前已返回：outcome=%+v err=%v hooks={candidates:%d body:%d authority:%d} status=%+v", got.outcome, got.err, candidatesCalls.Load(), bodyReadCalls.Load(), authorityViewCalls.Load(), r.Status())
	case <-ctx.Done():
		t.Fatalf("Claim在15秒内未触达authority-view hook：hooks={candidates:%d body:%d authority:%d} status=%+v", candidatesCalls.Load(), bodyReadCalls.Load(), authorityViewCalls.Load(), r.Status())
	}
	clock.tick.Store(int64(11 * time.Millisecond))
	deadline := time.Now().Add(2 * time.Second)
	for r.Status().Enabled && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if r.Status().Enabled {
		t.Errorf("阻塞点 %q 未由 watchdog 停用副本：status=%+v", claimBeforeAuthorityViewPoint, r.Status())
	}
	closeDone := make(chan error, 1)
	closeCtx, closeCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer closeCancel()
	go func() { closeDone <- r.Close(closeCtx) }()
	select {
	case got := <-claimDone:
		t.Errorf("authority-view真实退出前 Claim 已答复：outcome=%+v err=%v", got.outcome, got.err)
	case <-time.After(25 * time.Millisecond):
	}
	select {
	case closeErr := <-closeDone:
		t.Errorf("authority-view真实退出前 Close 已返回：%v", closeErr)
	case <-time.After(25 * time.Millisecond):
	}
	close(release)
	select {
	case <-claimDone:
	case <-ctx.Done():
		t.Fatalf("释放authority-view屏障后 Claim 未退出：status=%+v", r.Status())
	}
	select {
	case closeErr := <-closeDone:
		if closeErr != nil {
			t.Fatal(closeErr)
		}
	case <-ctx.Done():
		t.Fatalf("释放authority-view屏障后 Close 未退出：status=%+v", r.Status())
	}
	closed = true
}
