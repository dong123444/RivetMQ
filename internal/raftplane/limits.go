package raftplane

import (
	"errors"
	"sync"
	"time"
)

// ConnectionBudget在本节点共享inbound与outbound真实连接额度。
type ConnectionBudget struct {
	slots  chan struct{}
	mu     sync.Mutex
	closed bool
}

func NewConnectionBudget(max int) (*ConnectionBudget, error) {
	if max < 1 || max > 128 {
		return nil, errors.New("连接额度必须为1..128")
	}
	return &ConnectionBudget{slots: make(chan struct{}, max)}, nil
}
func (b *ConnectionBudget) tryAcquire() bool {
	if b == nil {
		return false
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return false
	}
	select {
	case b.slots <- struct{}{}:
		return true
	default:
		return false
	}
}
func (b *ConnectionBudget) release() {
	if b == nil {
		return
	}
	<-b.slots
}
func (b *ConnectionBudget) capacity() int {
	if b == nil {
		return 0
	}
	return cap(b.slots)
}
func (b *ConnectionBudget) Close() {
	if b == nil {
		return
	}
	b.mu.Lock()
	b.closed = true
	b.mu.Unlock()
}

// Limits为RaftPlane固定的应用层资源预算。
type Limits struct {
	MaxConnections    int
	MaxHandlers       int
	MaxRecordBytes    uint64
	MaxControlBytes   uint64
	MaxHeaderBytes    uint32
	MaxQueueMessages  int
	MaxQueueBytes     uint64
	MaxNodeQueueBytes uint64
	MaxSnapshotChunk  uint32
	HandshakeTimeout  time.Duration
	HeaderTimeout     time.Duration
	RequestTimeout    time.Duration
}

func DefaultLimits() Limits {
	return Limits{MaxConnections: 128, MaxHandlers: 32, MaxRecordBytes: 16 << 20, MaxControlBytes: 8 << 20, MaxHeaderBytes: 4 << 10, MaxQueueMessages: 128, MaxQueueBytes: 16 << 20, MaxNodeQueueBytes: 64 << 20, MaxSnapshotChunk: 1 << 20, HandshakeTimeout: 3 * time.Second, HeaderTimeout: 3 * time.Second, RequestTimeout: 5 * time.Second}
}

func normalizeLimits(l Limits) (Limits, error) {
	d := DefaultLimits()
	if l.MaxConnections == 0 {
		l.MaxConnections = d.MaxConnections
	}
	if l.MaxHandlers == 0 {
		l.MaxHandlers = d.MaxHandlers
	}
	if l.MaxRecordBytes == 0 {
		l.MaxRecordBytes = d.MaxRecordBytes
	}
	if l.MaxControlBytes == 0 {
		l.MaxControlBytes = d.MaxControlBytes
	}
	if l.MaxHeaderBytes == 0 {
		l.MaxHeaderBytes = d.MaxHeaderBytes
	}
	if l.MaxQueueMessages == 0 {
		l.MaxQueueMessages = d.MaxQueueMessages
	}
	if l.MaxQueueBytes == 0 {
		l.MaxQueueBytes = d.MaxQueueBytes
	}
	if l.MaxNodeQueueBytes == 0 {
		l.MaxNodeQueueBytes = d.MaxNodeQueueBytes
	}
	if l.MaxSnapshotChunk == 0 {
		l.MaxSnapshotChunk = d.MaxSnapshotChunk
	}
	if l.HandshakeTimeout == 0 {
		l.HandshakeTimeout = d.HandshakeTimeout
	}
	if l.HeaderTimeout == 0 {
		l.HeaderTimeout = d.HeaderTimeout
	}
	if l.RequestTimeout == 0 {
		l.RequestTimeout = d.RequestTimeout
	}
	// 这些值是固定安全上限，只允许调用方降低。
	if l.MaxConnections <= 0 || l.MaxConnections > d.MaxConnections || l.MaxHandlers <= 0 || l.MaxHandlers > d.MaxHandlers || l.MaxRecordBytes == 0 || l.MaxRecordBytes > d.MaxRecordBytes || l.MaxControlBytes == 0 || l.MaxControlBytes > d.MaxControlBytes || l.MaxHeaderBytes == 0 || l.MaxHeaderBytes > d.MaxHeaderBytes || l.MaxQueueMessages <= 0 || l.MaxQueueMessages > d.MaxQueueMessages || l.MaxQueueBytes == 0 || l.MaxQueueBytes > d.MaxQueueBytes || l.MaxNodeQueueBytes == 0 || l.MaxNodeQueueBytes > d.MaxNodeQueueBytes || l.MaxSnapshotChunk == 0 || l.MaxSnapshotChunk > d.MaxSnapshotChunk {
		return Limits{}, errors.New("RaftPlane资源额度只能处于批准的硬上限内")
	}
	if l.HandshakeTimeout <= 0 || l.HandshakeTimeout > d.HandshakeTimeout || l.HeaderTimeout <= 0 || l.HeaderTimeout > d.HeaderTimeout || l.RequestTimeout <= 0 || l.RequestTimeout > d.RequestTimeout {
		return Limits{}, errors.New("RaftPlane网络超时超出固定预算")
	}
	return l, nil
}
