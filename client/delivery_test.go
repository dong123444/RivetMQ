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

func TestDeliveryMarshalJSONWaitsForRenewalRevisionAndRedactsToken(t *testing.T) {
	d := &Delivery{entry: EntryID{PartitionUID: "p", Position: Position{Index: 7, Ordinal: 2}}, generation: 4, revision: 5, token: []byte("private-token"), message: Message{ID: "message-1"}}
	started := make(chan struct{})
	result := make(chan []byte, 1)
	var marshalErr error

	// 模拟后台续约持有状态写锁并推进 revision；JSON 序列化应等待续约完成。
	d.stateMu.Lock()
	go func() {
		close(started)
		wire, err := json.Marshal(d)
		marshalErr = err
		result <- wire
	}()
	<-started
	select {
	case wire := <-result:
		d.stateMu.Unlock()
		t.Fatalf("MarshalJSON 未等待续约写锁：%s", wire)
	case <-time.After(20 * time.Millisecond):
	}
	d.revision = 6
	d.stateMu.Unlock()

	wire := <-result
	if marshalErr != nil {
		t.Fatal(marshalErr)
	}
	var got struct {
		Entry      EntryID `json:"entry"`
		Generation uint64  `json:"generation"`
		Revision   uint64  `json:"revision"`
		MessageID  string  `json:"message_id"`
	}
	if err := json.Unmarshal(wire, &got); err != nil {
		t.Fatal(err)
	}
	if got.Entry != d.entry || got.Generation != 4 || got.Revision != 6 || got.MessageID != "message-1" {
		t.Fatalf("unexpected Delivery JSON fields: %+v", got)
	}
	if strings.Contains(string(wire), "private-token") {
		t.Fatalf("token leaked in JSON: %s", wire)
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
