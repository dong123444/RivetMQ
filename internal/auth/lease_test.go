package auth

import (
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/queue"
)

func TestWaitTicketInvalidationClosesOnce(t *testing.T) {
	ticket := &WaitTicket{done: make(chan struct{})}
	ticket.invalidate()
	ticket.invalidate()
	select {
	case <-ticket.Done():
	default:
		t.Fatal("失效必须关闭 Done")
	}
}

func TestWaitTicketPartitionMustMatchSnapshotBinding(t *testing.T) {
	now := time.Unix(100, 0)
	limits := DefaultLimits()
	limits.WaitTickets = 4
	limits.WaitTicketsPerPartition = 1
	gate, request, proof, raw := gateFixtureWithLimits(t, &now, false, limits)
	if _, err := gate.Install(request, proof); err != nil {
		t.Fatal(err)
	}
	session, err := gate.Authenticate(raw)
	if err != nil {
		t.Fatal(err)
	}
	valid := ResourceRequest{Scope: ScopeData, QueueUIDs: []queue.QueueUID{"queue-a"}, PartitionUID: "part-a", OwnerGroupUID: "owner-a", LifecycleEpoch: 1, Operation: queue.CmdPublish, Permission: Permission(meta.PermissionQueuePublish)}
	if _, err := gate.NewWaitTicket(session, valid); err != nil {
		t.Fatalf("真实 partition binding 应接受: %v", err)
	}
	forged := valid
	forged.PartitionUID = "caller-invented-partition"
	if _, err := gate.NewWaitTicket(session, forged); err == nil {
		t.Fatal("调用方任意 partition 字符串不得绕过每分区票据预算")
	}
}
