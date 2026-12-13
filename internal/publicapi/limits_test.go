package publicapi

import (
	"math"
	"testing"
)

func TestNewRejectsUnboundedListenerBudgets(t *testing.T) {
	options, _ := testOptions(t, &testBackend{}, testLimits())
	options.Client.Limits.MaxHandlers = -1
	if _, err := New(options); err == nil {
		t.Fatal("New accepted a negative public handler limit")
	}
}

func TestLimitsNormalizedRejectsOverflowingReserves(t *testing.T) {
	tests := []struct {
		name   string
		change func(*Limits)
	}{
		{"P1 handlers", func(l *Limits) { l.P1ReserveHandlers = math.MaxInt }},
		{"P2 handlers", func(l *Limits) { l.P2ReserveHandlers = math.MaxInt }},
		{"P1 bytes", func(l *Limits) { l.P1ReserveBytes = math.MaxInt }},
		{"P2 bytes", func(l *Limits) { l.P2ReserveBytes = math.MaxInt }},
		{"negative reserve", func(l *Limits) { l.P2ReserveBytes = -1 }},
		{"P3 short by one byte", func(l *Limits) { l.MaxInFlightBytes = (64+32+1)*defaultMaxRecvBytes - 1 }},
		{"P2 default bytes exceed budget", func(l *Limits) { l.MaxInFlightBytes = 31 * defaultMaxRecvBytes; l.P1ReserveBytes = defaultMaxRecvBytes }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			limits := Limits{}
			tt.change(&limits)
			if _, err := limits.normalized(); err == nil {
				t.Fatal("normalized accepted an invalid reserve")
			}
		})
	}
}

func TestLimitsNormalizedAllowsExplicitByteReserves(t *testing.T) {
	// 显式字节预留独立于处理槽数量，不应按默认乘积误拒。
	limits := Limits{MaxHandlers: hardMaxPublicHandlers, MaxInFlightBytes: 3 * defaultMaxRecvBytes,
		P1ReserveHandlers: 1024, P2ReserveHandlers: 1024,
		P1ReserveBytes: defaultMaxRecvBytes, P2ReserveBytes: defaultMaxRecvBytes}
	if _, err := limits.normalized(); err != nil {
		t.Fatalf("显式预留仍可容纳一条 P3 请求：%v", err)
	}
}

func TestLimitsNormalizedLeavesOneFullRequestForP3(t *testing.T) {
	limits, err := (Limits{
		MaxHandlers:       3,
		MaxRecvMsgBytes:   256,
		MaxInFlightBytes:  768,
		P1ReserveHandlers: 1,
		P2ReserveHandlers: 1,
		P1ReserveBytes:    256,
		P2ReserveBytes:    256,
	}).normalized()
	if err != nil {
		t.Fatalf("normalized rejected an exact-fit P3 budget: %v", err)
	}
	a := newAdmission(limits)
	lease, err := a.acquire(priorityP3)
	if err != nil {
		t.Fatalf("P3 could not acquire its full request budget: %v", err)
	}
	lease.release()
}

func TestLimitsNormalizedDefaults(t *testing.T) {
	limits, err := (Limits{}).normalized()
	if err != nil {
		t.Fatalf("normalized rejected defaults: %v", err)
	}
	want := Limits{
		MaxConnections: 128, MaxHandlers: 256, MaxRecvMsgBytes: 1 << 20,
		MaxSendMsgBytes: 4 << 20, MaxMetadataBytes: 16 << 10,
		MaxInFlightBytes: 256 << 20, P1ReserveHandlers: 64, P2ReserveHandlers: 32,
		P1ReserveBytes: 64 << 20, P2ReserveBytes: 32 << 20,
	}
	if limits != want {
		t.Fatalf("normalized defaults = %+v, want %+v", limits, want)
	}
}
