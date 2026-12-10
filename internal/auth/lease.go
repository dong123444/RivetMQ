package auth

import (
	"sync"
	"time"

	"github.com/dong123444/RivetMQ/internal/queue"
)

// WaitTicket 是与 session、资源和 gate 失效代数绑定的私有等待票据。
type WaitTicket struct {
	mu           sync.Mutex
	keyID        string
	principal    string
	queueUID     queue.QueueUID
	partitionUID queue.PartitionUID
	epoch        uint64
	generation   uint64
	expires      time.Time
	done         chan struct{}
	closed       bool
	gate         *Gate
	timer        *time.Timer
}

func (*WaitTicket) String() string   { return "WaitTicket{[REDACTED]}" }
func (*WaitTicket) GoString() string { return "WaitTicket{[REDACTED]}" }

// Done 在 epoch、TTL 或 seal 使票据失效时关闭。
func (t *WaitTicket) Done() <-chan struct{} {
	if t == nil {
		ch := make(chan struct{})
		close(ch)
		return ch
	}
	return t.done
}

func (t *WaitTicket) invalidate() {
	t.mu.Lock()
	if !t.closed {
		close(t.done)
		t.closed = true
	}
	t.mu.Unlock()
}

func (t *WaitTicket) invalidateLocked() {
	t.mu.Lock()
	if !t.closed {
		close(t.done)
		t.closed = true
		if t.timer != nil {
			t.timer.Stop()
		}
	}
	t.mu.Unlock()
}

// Cancel 主动移除等待票据并关闭其通知。
func (t *WaitTicket) Cancel() {
	if t == nil {
		return
	}
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return
	}
	t.closed = true
	close(t.done)
	if t.timer != nil {
		t.timer.Stop()
	}
	gate := t.gate
	t.mu.Unlock()
	if gate != nil {
		gate.mu.Lock()
		delete(gate.waiters, t)
		gate.mu.Unlock()
	}
}

// NewWaitTicket 注册受节点/分区预算限制的失效通知。
func (g *Gate) NewWaitTicket(session Session, request ResourceRequest) (*WaitTicket, error) {
	if request.Scope != ScopeData || request.Operation == "" || request.Cluster || len(request.QueueUIDs) != 1 || request.QueueUIDs[0] == "" || request.PartitionUID == "" {
		return nil, ErrPermissionDenied
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	g.expireWaitersLocked()
	if g.sealed.Load() {
		return nil, ErrServiceSealed
	}
	installed := g.validInstalledLocked()
	if installed == nil {
		return nil, ErrAuthorityUnavailable
	}
	uid := request.QueueUIDs[0]
	if err := CheckAdmission(installed.snapshot, session, Admission{Scope: ScopeData, QueueUID: uid, OwnerGroupUID: request.OwnerGroupUID, PartitionUID: request.PartitionUID, LifecycleEpoch: request.LifecycleEpoch, Operation: request.Operation, Permission: request.Permission}, g.identity); err != nil {
		return nil, err
	}
	if len(g.waiters) >= g.limits.WaitTickets {
		return nil, ErrResourceLimit
	}
	perPartition := 0
	for ticket := range g.waiters {
		if ticket.partitionUID == request.PartitionUID {
			perPartition++
		}
	}
	if perPartition >= g.limits.WaitTicketsPerPartition {
		return nil, ErrResourceLimit
	}
	ticket := &WaitTicket{keyID: string(session.keyID), principal: session.principal, queueUID: uid, partitionUID: request.PartitionUID, epoch: session.securityEpoch, generation: installed.sequence, expires: installed.expires, done: make(chan struct{}), gate: g}
	remaining := installed.expires.Sub(g.now())
	if remaining <= 0 {
		return nil, ErrAuthorityUnavailable
	}
	g.waiters[ticket] = struct{}{}
	ticket.timer = time.AfterFunc(remaining, ticket.Cancel)
	return ticket, nil
}
