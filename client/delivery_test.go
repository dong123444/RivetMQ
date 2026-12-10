package client

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func TestDeliveryFormattingAndJSONRedactTokenAndReturnCopies(t *testing.T) {
	d := &Delivery{entry: EntryID{PartitionUID: "p", Position: Position{Index: 1}}, generation: 2, revision: 3, token: []byte("secret-token"), message: Message{ID: "m", Body: []byte("body"), Headers: []Header{{Key: "k", Value: "v"}}}, leaseDeadline: time.Now().Add(time.Second)}
	for _, got := range []string{d.String(), d.GoString()} {
		if strings.Contains(got, "secret-token") {
			t.Fatalf("token leaked: %s", got)
		}
	}
	wire, err := json.Marshal(d)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(wire), "secret-token") {
		t.Fatalf("token leaked in JSON: %s", wire)
	}
	message := d.Message()
	message.Body[0] = 'X'
	message.Headers[0].Value = "changed"
	if string(d.message.Body) != "body" || d.message.Headers[0].Value != "v" {
		t.Fatal("Delivery.Message must return deep copies")
	}
}

func TestMessageFormattingAndJSONRedactBody(t *testing.T) {
	m := Message{ID: "m", Body: []byte("private-body")}
	for _, got := range []string{m.String(), m.GoString()} {
		if strings.Contains(got, "private-body") {
			t.Fatalf("body leaked: %s", got)
		}
	}
	wire, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(wire), "private-body") {
		t.Fatalf("body leaked in JSON: %s", wire)
	}
}

func TestLateClaimNeedsFreshConfirmedRenewBudget(t *testing.T) {
	claimSent := time.Now().Add(-time.Minute)
	d := &Delivery{leaseDuration: time.Second, leaseDeadline: claimSent.Add(time.Second)}
	if d.canStartHandler(time.Now(), false, time.Time{}) {
		t.Fatal("late Claim must not start handler")
	}
	newSent := time.Now()
	if !d.canStartHandler(time.Now(), true, newSent.Add(time.Second)) {
		t.Fatal("fresh first-success Renew with live budget should start handler")
	}
}

func TestRenewalDelaySchedulesNearOneThirdOfLease(t *testing.T) {
	if got, want := renewalDelay(90*time.Second, 90*time.Second, 0), 30*time.Second; got != want {
		t.Fatalf("renewal should begin near one third of the lease: got %s want %s", got, want)
	}
	if got := renewalDelay(10*time.Second, 90*time.Second, 0); got != 0 {
		t.Fatalf("renewal after the target point should start immediately, got %s", got)
	}
}
