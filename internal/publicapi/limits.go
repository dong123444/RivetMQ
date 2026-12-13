package publicapi

import (
	"errors"
	"fmt"
	"sync"
)

const (
	defaultMaxConnections = 128
	defaultMaxHandlers    = 256
	defaultMaxRecvBytes   = 1 << 20
	defaultMaxSendBytes   = 4 << 20
	defaultMaxMetadata    = 16 << 10
	hardMaxPublicHandlers = 4096
	hardMaxPublicBytes    = 256 << 20
)

// Limits 为单个公共 listener 配置有限连接、请求和 handler 准入预算。
type Limits struct {
	MaxConnections    int `json:"max_connections,omitempty"`
	MaxHandlers       int `json:"max_handlers,omitempty"`
	MaxRecvMsgBytes   int `json:"max_recv_msg_bytes,omitempty"`
	MaxSendMsgBytes   int `json:"max_send_msg_bytes,omitempty"`
	MaxMetadataBytes  int `json:"max_metadata_bytes,omitempty"`
	MaxInFlightBytes  int `json:"max_in_flight_bytes,omitempty"`
	P1ReserveHandlers int `json:"p1_reserve_handlers,omitempty"`
	P1ReserveBytes    int `json:"p1_reserve_bytes,omitempty"`
	P2ReserveHandlers int `json:"p2_reserve_handlers,omitempty"`
	P2ReserveBytes    int `json:"p2_reserve_bytes,omitempty"`
}

func (l Limits) normalized() (Limits, error) {
	if l.MaxConnections == 0 {
		l.MaxConnections = defaultMaxConnections
	}
	if l.MaxHandlers == 0 {
		l.MaxHandlers = defaultMaxHandlers
	}
	if l.MaxRecvMsgBytes == 0 {
		l.MaxRecvMsgBytes = defaultMaxRecvBytes
	}
	if l.MaxSendMsgBytes == 0 {
		l.MaxSendMsgBytes = defaultMaxSendBytes
	}
	if l.MaxMetadataBytes == 0 {
		l.MaxMetadataBytes = defaultMaxMetadata
	}
	if l.MaxConnections < 1 || l.MaxConnections > 65536 || l.MaxHandlers < 2 || l.MaxHandlers > hardMaxPublicHandlers ||
		l.MaxRecvMsgBytes < 1 || l.MaxRecvMsgBytes > defaultMaxSendBytes || l.MaxSendMsgBytes < 1 || l.MaxSendMsgBytes > defaultMaxSendBytes ||
		l.MaxMetadataBytes < 256 || l.MaxMetadataBytes > defaultMaxMetadata {
		return Limits{}, errors.New("publicapi: invalid or unbounded listener budgets")
	}
	if l.MaxInFlightBytes == 0 {
		if l.MaxHandlers > hardMaxPublicBytes/l.MaxRecvMsgBytes {
			return Limits{}, errors.New("publicapi: in-flight byte budget overflows")
		}
		l.MaxInFlightBytes = l.MaxHandlers * l.MaxRecvMsgBytes
	}
	if l.P1ReserveHandlers == 0 {
		l.P1ReserveHandlers = min(64, max(1, l.MaxHandlers/4))
	}
	if l.P2ReserveHandlers == 0 {
		l.P2ReserveHandlers = min(32, l.MaxHandlers/8)
	}
	if l.MaxInFlightBytes < l.MaxRecvMsgBytes || l.MaxInFlightBytes > hardMaxPublicBytes ||
		l.P1ReserveHandlers < 1 || l.P1ReserveHandlers >= l.MaxHandlers || l.P2ReserveHandlers < 0 || l.P2ReserveHandlers >= l.MaxHandlers-l.P1ReserveHandlers {
		return Limits{}, errors.New("publicapi: invalid or unbounded listener budgets")
	}
	if l.P1ReserveBytes == 0 {
		if l.P1ReserveHandlers > l.MaxInFlightBytes/l.MaxRecvMsgBytes {
			return Limits{}, errors.New("publicapi: P1 reserve exceeds in-flight byte budget")
		}
		l.P1ReserveBytes = l.P1ReserveHandlers * l.MaxRecvMsgBytes
	}
	if l.P2ReserveBytes == 0 {
		if l.P2ReserveHandlers > l.MaxInFlightBytes/l.MaxRecvMsgBytes {
			return Limits{}, errors.New("publicapi: P2 reserve exceeds in-flight byte budget")
		}
		l.P2ReserveBytes = l.P2ReserveHandlers * l.MaxRecvMsgBytes
	}
	// 准入按完整请求计费。先留出一个 P3 请求，再逐项扣减，避免预留之和溢出。
	reservable := l.MaxInFlightBytes - l.MaxRecvMsgBytes
	if l.P1ReserveBytes < l.MaxRecvMsgBytes || l.P1ReserveBytes > reservable ||
		l.P2ReserveBytes < 0 || l.P2ReserveBytes > reservable-l.P1ReserveBytes {
		return Limits{}, errors.New("publicapi: invalid or unbounded listener budgets")
	}
	return l, nil
}

type priority uint8

const (
	priorityP1 priority = iota + 1
	priorityP2
	priorityP3
)

type admission struct {
	mu          sync.Mutex
	limits      Limits
	active      int
	activeBytes int
	closed      bool
	handlers    sync.WaitGroup
}

func newAdmission(limits Limits) *admission { return &admission{limits: limits} }

func (a *admission) acquire(class priority) (*lease, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed {
		return nil, errServerClosed
	}
	handlerLimit, byteLimit := a.limits.MaxHandlers, a.limits.MaxInFlightBytes
	switch class {
	case priorityP2:
		handlerLimit -= a.limits.P1ReserveHandlers
		byteLimit -= a.limits.P1ReserveBytes
	case priorityP3:
		handlerLimit -= a.limits.P1ReserveHandlers + a.limits.P2ReserveHandlers
		byteLimit -= a.limits.P1ReserveBytes + a.limits.P2ReserveBytes
	case priorityP1:
	default:
		return nil, fmt.Errorf("publicapi: unknown admission class")
	}
	reservedBytes := a.limits.MaxRecvMsgBytes
	if a.active+1 > handlerLimit || a.activeBytes+reservedBytes > byteLimit {
		return nil, errOverloaded
	}
	a.active++
	a.activeBytes += reservedBytes
	a.handlers.Add(1)
	return &lease{admission: a, bytes: reservedBytes}, nil
}

func (a *admission) closeAdmission() {
	a.mu.Lock()
	a.closed = true
	a.mu.Unlock()
}

type lease struct {
	once      sync.Once
	admission *admission
	bytes     int
}

func (l *lease) release() {
	if l == nil || l.admission == nil {
		return
	}
	l.once.Do(func() {
		l.admission.mu.Lock()
		l.admission.active--
		l.admission.activeBytes -= l.bytes
		l.admission.mu.Unlock()
		l.admission.handlers.Done()
	})
}
