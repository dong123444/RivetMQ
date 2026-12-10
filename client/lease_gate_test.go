package client

import (
	"context"
	"testing"
	"time"
)

func TestRenewUnknownRetriesSameFenceAndFingerprint(t *testing.T) {
	g := newLeaseGate(4, time.Now().Add(time.Minute))
	first, ok := g.beginRenew(10*time.Second, 10*time.Second, time.Now())
	if !ok {
		t.Fatal("first Renew not admitted")
	}
	g.markRenewUnknown()
	retry, ok := g.retryRenew()
	if !ok {
		t.Fatal("unknown Renew must remain retryable within the same frozen fence")
	}
	if retry.revision != first.revision || retry.fingerprint != first.fingerprint {
		t.Fatalf("retry mutated fence/fingerprint: first=%+v retry=%+v", first, retry)
	}
}

func TestNackDrainsInflightRenewAndUsesAdvancedRevision(t *testing.T) {
	g := newLeaseGate(4, time.Now().Add(time.Minute))
	renew, _ := g.beginRenew(10*time.Second, 10*time.Second, time.Now())
	if !g.beginNack() {
		t.Fatal("NACK intent rejected")
	}
	if _, ok := g.nackMaySend(); ok {
		t.Fatal("NACK may not race an unresolved Renew")
	}
	g.completeRenew(renew, 1, 5, 10*time.Second)
	revision, ok := g.nackMaySend()
	if !ok || revision != 5 {
		t.Fatalf("NACK must use confirmed next revision: rev=%d ok=%v", revision, ok)
	}
}

func TestLateReceiptDoesNotExtendResolutionDeadline(t *testing.T) {
	start := time.Now().Add(-time.Second)
	g := newLeaseGate(2, start.Add(30*time.Second))
	g.resolutionEnds = start.Add(30 * time.Second)
	request, _ := g.beginRenew(30*time.Second, 30*time.Second, start)
	deadline := g.resolutionDeadline()
	g.markRenewUnknown()
	if g.completeRenew(request, 2, 2, 30*time.Second) { // 同 revision 的 ALREADY_APPLIED 不是有效消解
		t.Fatal("ALREADY_APPLIED without an advanced revision must not resolve the frozen Renew")
	}
	if got := g.resolutionDeadline(); !got.Equal(deadline) {
		t.Fatalf("late receipt reset resolution deadline: %v != %v", got, deadline)
	}
	if _, ok := g.retryRenew(); !ok {
		t.Fatal("invalid historical receipt cleared the frozen Renew")
	}
}

func TestResolvedRenewOpensFreshBudgetForNextFence(t *testing.T) {
	start := time.Now()
	g := newLeaseGate(2, start.Add(time.Minute))
	first, ok := g.beginRenew(30*time.Second, 10*time.Second, start)
	if !ok {
		t.Fatal("first Renew was not admitted")
	}
	if !g.completeRenew(first, 1, 3, 30*time.Second) {
		t.Fatal("valid APPLIED receipt did not resolve the frozen Renew")
	}
	secondSent := start.Add(2 * time.Second)
	if _, ok := g.beginRenew(30*time.Second, 10*time.Second, secondSent); !ok {
		t.Fatal("new fence was not admitted after the prior fence resolved")
	}
	if got, want := g.resolutionDeadline(), secondSent.Add(10*time.Second); !got.Equal(want) {
		t.Fatalf("new fence did not receive its own fixed budget: got %v want %v", got, want)
	}
}

func TestUnknownRenewResolutionHonorsContext(t *testing.T) {
	g := newLeaseGate(1, time.Now().Add(time.Second))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := g.resolve(ctx, time.Second); err == nil {
		t.Fatal("resolution must stop when caller context is canceled")
	}
}

func TestUnknownRenewCannotStartNextFenceBeforeResolution(t *testing.T) {
	g := newLeaseGate(1, time.Now().Add(time.Minute))
	first, _ := g.beginRenew(time.Second, time.Second, time.Now())
	g.markRenewUnknown()
	if _, ok := g.beginRenew(time.Second, time.Second, time.Now()); ok {
		t.Fatal("new revision request started while prior Renew is unknown")
	}
	retry, ok := g.retryRenew()
	if !ok || retry != first {
		t.Fatal("only the frozen original fence may be retried")
	}
}
