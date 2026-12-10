package raftplane

import (
	"context"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/storage"
	"go.etcd.io/raft/v3/raftpb"
)

func transportIdentity() storage.Identity {
	return storage.Identity{Scope: logcodec.Scope{ClusterUID: "cluster", QueueUID: "queue", PartitionUID: "partition", OwnerGroupUID: "owner"}, ReplicaID: 1, InitialPeers: []uint64{1, 2}}
}

func newTestTransport(t *testing.T, endpoint string, limits Limits, current CurrentRun) (*Transport, *Client) {
	t.Helper()
	pair := testPair(t, endpoint)
	client, err := NewClient(pair.client, limits)
	if err != nil {
		t.Fatal(err)
	}
	resolve := func(scope GroupScope) (Route, bool) {
		if scope.Kind != "DATA" || scope.ClusterUID != "cluster" {
			return Route{}, false
		}
		return Route{Scope: scope, Bindings: map[uint64]string{1: "a", 2: "b"}}, true
	}
	transport, err := NewTransport(client, "a", [16]byte{9}, limits, resolve, current)
	if err != nil {
		t.Fatal(err)
	}
	return transport, client
}

func TestTransportQueueIsBoundedAndTrySendNeverWaitsForWorker(t *testing.T) {
	limits := DefaultLimits()
	limits.MaxQueueMessages = 1
	workerEntered := make(chan struct{}, 1)
	workerRelease := make(chan struct{})
	var calls atomic.Int32
	var blockWorker atomic.Bool
	transport, client := newTestTransport(t, "127.0.0.1:1", limits, func(GroupScope, [16]byte, uint64) bool {
		if blockWorker.Load() && calls.Add(1) == 2 {
			workerEntered <- struct{}{}
			<-workerRelease
		}
		return true
	})
	identity := transportIdentity()
	message := raftpb.Message{Type: raftpb.MsgHeartbeat, From: 1, To: 2, Term: 1}
	for name, invalid := range map[string]raftpb.Message{
		"responses": {Type: raftpb.MsgAppResp, From: 1, To: 2, Responses: []raftpb.Message{{Type: raftpb.MsgHeartbeat}}},
		"snapshot":  {Type: raftpb.MsgAppResp, From: 1, To: 2, Snapshot: &raftpb.Snapshot{}},
		"context":   {Type: raftpb.MsgHeartbeat, From: 1, To: 2, Context: make([]byte, 65)},
		"entry":     {Type: raftpb.MsgApp, From: 1, To: 2, Entries: []raftpb.Entry{{Index: 1, Term: 1, Type: raftpb.EntryType(9)}}},
	} {
		if transport.Data().TrySend(identity, [16]byte{2}, 1, invalid) {
			t.Fatalf("TrySend accepted unsafe %s message", name)
		}
	}
	calls.Store(0)
	blockWorker.Store(true)
	if !transport.Data().TrySend(identity, [16]byte{2}, 1, message) {
		t.Fatal("first bounded message was rejected")
	}
	select {
	case <-workerEntered:
	case <-time.After(time.Second):
		t.Fatal("worker did not reach controlled run check")
	}
	started := time.Now()
	if transport.Data().TrySend(identity, [16]byte{2}, 1, message) {
		t.Fatal("queue accepted beyond per-peer message limit")
	}
	if time.Since(started) > 100*time.Millisecond {
		t.Fatal("TrySend blocked on network worker")
	}
	close(workerRelease)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := transport.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if err := client.Close(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestTransportDropsLateRunAndReportsUnreachableAsynchronously(t *testing.T) {
	var runChecks atomic.Int32
	transport, client := newTestTransport(t, "127.0.0.1:1", Limits{}, func(GroupScope, [16]byte, uint64) bool {
		return runChecks.Add(1) == 1
	})
	unreachable := make(chan struct{}, 1)
	transport.SetUnreachableHandler(func(GroupScope, uint64, uint64) { unreachable <- struct{}{} })
	if !transport.Data().TrySend(transportIdentity(), [16]byte{2}, 1, raftpb.Message{Type: raftpb.MsgHeartbeat, From: 1, To: 2, Term: 1}) {
		t.Fatal("eligible message was rejected at enqueue")
	}
	select {
	case <-unreachable:
	case <-time.After(2 * time.Second):
		t.Fatal("late-run discard did not report unreachable")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := transport.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if err := client.Close(ctx); err != nil {
		t.Fatal(err)
	}

	closed, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	endpoint := closed.Addr().String()
	_ = closed.Close()
	transport, client = newTestTransport(t, endpoint, Limits{}, func(GroupScope, [16]byte, uint64) bool { return true })
	unreachable = make(chan struct{}, 1)
	transport.SetUnreachableHandler(func(GroupScope, uint64, uint64) { unreachable <- struct{}{} })
	if !transport.Data().TrySend(transportIdentity(), [16]byte{2}, 1, raftpb.Message{Type: raftpb.MsgHeartbeat, From: 1, To: 2, Term: 1}) {
		t.Fatal("transport rejected enqueue before network failure")
	}
	select {
	case <-unreachable:
	case <-time.After(5 * time.Second):
		t.Fatal("network failure did not report unreachable")
	}
	if err := transport.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if err := client.Close(ctx); err != nil {
		t.Fatal(err)
	}
}
