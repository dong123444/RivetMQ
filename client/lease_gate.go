package client

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"sync"
	"time"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
)

type leasePhase uint8

const (
	leaseActive leasePhase = iota
	leaseNackDraining
	leaseSettled
	leaseOutcomeUnknown
)

type frozenRenew struct {
	revision    uint64
	fingerprint [32]byte
	sentAt      time.Time
}
type frozenNack struct {
	revision    uint64
	disposition Disposition
	reason      string
	fingerprint [32]byte
	sentAt      time.Time
}
type leaseGate struct {
	mu             sync.Mutex
	phase          leasePhase
	revision       uint64
	pendingRenew   *frozenRenew
	pendingNack    *frozenNack
	nackWanted     bool
	deadline       time.Time
	resolutionEnds time.Time
}

func newLeaseGate(revision uint64, deadline time.Time) *leaseGate {
	return &leaseGate{phase: leaseActive, revision: revision, deadline: deadline}
}

func (g *leaseGate) beginRenew(duration, resolutionBudget time.Duration, sentAt time.Time) (frozenRenew, bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.phase != leaseActive || g.pendingRenew != nil {
		return frozenRenew{}, false
	}
	// 只有上一条 Renew 已明确消解，才为新 fence 建立新的期限。
	if g.pendingNack == nil {
		g.resolutionEnds = time.Time{}
	}
	request := frozenRenew{revision: g.revision, sentAt: sentAt, fingerprint: renewFingerprint(g.revision, duration)}
	if g.resolutionEnds.IsZero() {
		g.resolutionEnds = sentAt.Add(minDuration(duration, resolutionBudget))
	}
	g.pendingRenew = &request
	return request, true
}

func (g *leaseGate) beginNack() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.phase != leaseActive && g.phase != leaseOutcomeUnknown {
		return false
	}
	g.phase = leaseNackDraining
	g.nackWanted = true
	return true
}

func renewFingerprint(revision uint64, duration time.Duration) [32]byte {
	var data [16]byte
	binary.BigEndian.PutUint64(data[:8], revision)
	binary.BigEndian.PutUint64(data[8:], uint64(duration))
	return sha256.Sum256(data[:])
}

func (g *leaseGate) completeRenew(request frozenRenew, code uint32, nextRevision uint64, duration time.Duration) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.pendingRenew == nil || *g.pendingRenew != request {
		return false
	}
	committed := (code == uint32(apiv1.ResultCode_RESULT_CODE_APPLIED) || code == uint32(apiv1.ResultCode_RESULT_CODE_ALREADY_APPLIED)) && nextRevision == g.revision+1
	knownRejected := code != uint32(apiv1.ResultCode_RESULT_CODE_APPLIED) && code != uint32(apiv1.ResultCode_RESULT_CODE_ALREADY_APPLIED) && code != uint32(apiv1.ResultCode_RESULT_CODE_OUTCOME_UNKNOWN) && code != uint32(apiv1.ResultCode_RESULT_CODE_UNSPECIFIED)
	if !committed && !knownRejected {
		return false
	}
	if committed {
		g.revision = nextRevision
		candidate := request.sentAt.Add(duration)
		if candidate.After(g.deadline) {
			g.deadline = candidate
		}
	}
	if g.phase == leaseOutcomeUnknown {
		g.phase = leaseActive
	}
	g.pendingRenew = nil
	return true
}

func (g *leaseGate) nackMaySend() (uint64, bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.revision, g.phase == leaseNackDraining && g.pendingRenew == nil
}

func (g *leaseGate) markOutcomeUnknown() {
	g.mu.Lock()
	if g.phase != leaseNackDraining && g.phase != leaseSettled {
		g.phase = leaseOutcomeUnknown
	}
	g.mu.Unlock()
}

func (g *leaseGate) markRenewUnknown() {
	g.mu.Lock()
	if g.pendingRenew != nil && g.phase == leaseActive {
		g.phase = leaseOutcomeUnknown
	}
	g.mu.Unlock()
}

func (g *leaseGate) retryRenew() (frozenRenew, bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.pendingRenew == nil || g.phase != leaseOutcomeUnknown && g.phase != leaseNackDraining {
		return frozenRenew{}, false
	}
	return *g.pendingRenew, true
}

func (g *leaseGate) resolutionDeadline() time.Time {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.resolutionEnds
}

func (g *leaseGate) beginNackRequest(disposition Disposition, reason string, budget time.Duration) (frozenNack, bool) {
	if disposition != DispositionRetryable && disposition != DispositionPermanent || len(reason) > 1024 || budget <= 0 {
		return frozenNack{}, false
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.pendingNack != nil {
		if g.pendingNack.disposition != disposition || g.pendingNack.reason != reason {
			return frozenNack{}, false
		}
		return *g.pendingNack, true
	}
	if g.phase != leaseActive && g.phase != leaseOutcomeUnknown {
		return frozenNack{}, false
	}
	g.phase = leaseNackDraining
	g.nackWanted = true
	// 未有待消解 Renew 时，NACK 是新的控制操作，应使用自身的预算。
	if g.pendingRenew == nil {
		g.resolutionEnds = time.Time{}
	}
	sentAt := time.Now()
	fingerprint := nackFingerprint(g.revision, disposition, reason)
	request := frozenNack{revision: g.revision, disposition: disposition, reason: reason, fingerprint: fingerprint, sentAt: sentAt}
	g.pendingNack = &request
	if g.resolutionEnds.IsZero() {
		g.resolutionEnds = sentAt.Add(budget)
	}
	return request, true
}

func nackFingerprint(revision uint64, disposition Disposition, reason string) [32]byte {
	data := make([]byte, 8+1+len(reason))
	binary.BigEndian.PutUint64(data[:8], revision)
	data[8] = byte(disposition)
	copy(data[9:], reason)
	return sha256.Sum256(data)
}

func (g *leaseGate) nackRequestReady(budget time.Duration) (frozenNack, bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.phase != leaseNackDraining || g.pendingRenew != nil || g.pendingNack == nil {
		return frozenNack{}, false
	}
	request := *g.pendingNack
	if request.revision != g.revision {
		request.revision = g.revision
		request.sentAt = time.Now()
		request.fingerprint = nackFingerprint(g.revision, request.disposition, request.reason)
		g.pendingNack = &request
	}
	if g.resolutionEnds.IsZero() {
		g.resolutionEnds = request.sentAt.Add(budget)
	}
	return request, true
}

func (g *leaseGate) resolve(ctx context.Context, budget time.Duration) error {
	if budget <= 0 {
		return ErrOutcomeUnknown
	}
	g.mu.Lock()
	end := g.resolutionEnds
	g.mu.Unlock()
	if end.IsZero() {
		end = time.Now().Add(budget)
	}
	for time.Now().Before(end) {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !sleepContext(ctx, 25*time.Millisecond) {
			return ctx.Err()
		}
		if time.Now().Before(end) {
			continue
		}
	}
	g.markOutcomeUnknown()
	return ErrOutcomeUnknown
}

func (g *leaseGate) markSettled() {
	g.mu.Lock()
	g.phase = leaseSettled
	g.pendingRenew = nil
	g.pendingNack = nil
	g.mu.Unlock()
}

func (g *leaseGate) current() (uint64, time.Time, leasePhase) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.revision, g.deadline, g.phase
}

func (g *leaseGate) handlerSettlementAllowed() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.phase == leaseActive || g.phase == leaseOutcomeUnknown
}

func (g *leaseGate) renewConfirmed(request frozenRenew) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.pendingRenew == nil && g.revision == request.revision+1 && (g.phase == leaseActive || g.phase == leaseNackDraining)
}

var errLeaseGateConflict = errors.New("delivery control request conflict")
