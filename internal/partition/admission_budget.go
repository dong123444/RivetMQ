package partition

import (
	"errors"

	"github.com/dong123444/RivetMQ/internal/queue"
)

const (
	publicPendingEntries    uint64 = 1024
	publicPendingBytes      uint64 = 16 << 20
	publicP1ReserveEntries  uint64 = 205
	publicP1ReserveBytes    uint64 = 3_355_444
	publicSoftLagEntries    uint64 = 10_000
	publicSoftLagBytes      uint64 = 64 << 20
	publicHardLagEntries    uint64 = 50_000
	publicHardLagBytes      uint64 = 256 << 20
	minimumP1ReserveEntries uint64 = 64
)

var (
	ErrAdmissionLimitsInvalid = errors.New("分区准入预算无效")
	ErrAdmissionBudgetFull    = errors.New("分区pending预算不足")
	ErrAdmissionBackpressure  = errors.New("分区应用延迟超过准入阈值")
)

type AdmissionLimits struct {
	PendingEntries   uint64
	PendingBytes     uint64
	P1ReserveEntries uint64
	P1ReserveBytes   uint64
	SoftLagEntries   uint64
	SoftLagBytes     uint64
	HardLagEntries   uint64
	HardLagBytes     uint64
}

type AdmissionClass uint8

const (
	AdmissionP1 AdmissionClass = iota + 1
	AdmissionP2
)

// PublicAdmissionLimits 返回不放宽公共模式合同的默认分区预算。
func PublicAdmissionLimits() AdmissionLimits {
	return AdmissionLimits{
		PendingEntries: publicPendingEntries, PendingBytes: publicPendingBytes,
		P1ReserveEntries: publicP1ReserveEntries, P1ReserveBytes: publicP1ReserveBytes,
		SoftLagEntries: publicSoftLagEntries, SoftLagBytes: publicSoftLagBytes,
		HardLagEntries: publicHardLagEntries, HardLagBytes: publicHardLagBytes,
	}
}

func normalizeAdmissionLimits(input AdmissionLimits) (AdmissionLimits, error) {
	defaults := PublicAdmissionLimits()
	values := []*uint64{&input.PendingEntries, &input.PendingBytes, &input.P1ReserveEntries, &input.P1ReserveBytes, &input.SoftLagEntries, &input.SoftLagBytes, &input.HardLagEntries, &input.HardLagBytes}
	defaultValues := []uint64{defaults.PendingEntries, defaults.PendingBytes, defaults.P1ReserveEntries, defaults.P1ReserveBytes, defaults.SoftLagEntries, defaults.SoftLagBytes, defaults.HardLagEntries, defaults.HardLagBytes}
	for index, value := range values {
		if *value == 0 {
			*value = defaultValues[index]
		}
	}
	if input.PendingEntries > defaults.PendingEntries || input.PendingBytes > defaults.PendingBytes || input.SoftLagEntries > defaults.SoftLagEntries || input.SoftLagBytes > defaults.SoftLagBytes || input.HardLagEntries > defaults.HardLagEntries || input.HardLagBytes > defaults.HardLagBytes {
		return AdmissionLimits{}, ErrAdmissionLimitsInvalid
	}
	minEntries := input.PendingEntries / 5
	if input.PendingEntries%5 != 0 {
		minEntries++
	}
	if minEntries < minimumP1ReserveEntries {
		minEntries = minimumP1ReserveEntries
	}
	minBytes := input.PendingBytes / 5
	if input.PendingBytes%5 != 0 {
		minBytes++
	}
	if input.P1ReserveEntries < minEntries || input.P1ReserveBytes < minBytes || input.P1ReserveEntries >= input.PendingEntries || input.P1ReserveBytes >= input.PendingBytes || input.SoftLagEntries > input.HardLagEntries || input.SoftLagBytes > input.HardLagBytes {
		return AdmissionLimits{}, ErrAdmissionLimitsInvalid
	}
	return input, nil
}

func classifyCommand(kind queue.CommandKind) (AdmissionClass, bool) {
	switch kind {
	case queue.CmdACK, queue.CmdRenew, queue.CmdExpire, queue.CmdRetryableNACK, queue.CmdPermanentNACK,
		queue.CmdRetryReady, queue.CmdQueueFence, queue.CmdPruneTerminalReceipts, queue.CmdPruneAuditRecords,
		queue.CmdPruneAdminActions, queue.CmdMarkRedriveEligible:
		return AdmissionP1, true
	case queue.CmdPublish, queue.CmdClaim, queue.CmdRedrive, queue.CmdForceRedrive, queue.CmdDiscard:
		return AdmissionP2, true
	default:
		return 0, false
	}
}

func classifyBatch(kind queue.CommandKind) (AdmissionClass, bool) {
	switch kind {
	case queue.CmdACKBatch, queue.CmdRenewBatch, queue.CmdNACKBatch:
		return AdmissionP1, true
	case queue.CmdPublishBatch:
		return AdmissionP2, true
	default:
		return 0, false
	}
}

type admissionUsage struct {
	entries, bytes     uint64
	p1Entries, p1Bytes uint64
	p2Entries, p2Bytes uint64
}

func (r *Runner) currentAdmissionUsage() admissionUsage {
	var usage admissionUsage
	for _, pending := range r.pending {
		usage.entries++
		usage.bytes += pending.frameBytes
		if pending.admissionClass == AdmissionP1 {
			usage.p1Entries++
			usage.p1Bytes += pending.frameBytes
		} else if pending.admissionClass == AdmissionP2 {
			usage.p2Entries++
			usage.p2Bytes += pending.frameBytes
		}
	}
	return usage
}

func (r *Runner) publicAdmissionReason(class AdmissionClass, frameBytes uint64, internal bool) AdmissionRejectReason {
	if r.options.AdmissionLimits == nil {
		return AdmissionRejectNone
	}
	limits := *r.options.AdmissionLimits
	if !internal && (r.applyLagEntries >= limits.HardLagEntries || r.applyLagBytes >= limits.HardLagBytes) {
		return AdmissionRejectApplyLagHard
	}
	if class == AdmissionP2 && (r.applyLagEntries >= limits.SoftLagEntries || r.applyLagBytes >= limits.SoftLagBytes) {
		return AdmissionRejectApplyLagSoft
	}
	usage := r.currentAdmissionUsage()
	if usage.entries >= limits.PendingEntries {
		return AdmissionRejectPendingEntries
	}
	if frameBytes > limits.PendingBytes || usage.bytes > limits.PendingBytes-frameBytes {
		return AdmissionRejectPendingBytes
	}
	if class == AdmissionP2 {
		p2EntryLimit := limits.PendingEntries - limits.P1ReserveEntries
		p2ByteLimit := limits.PendingBytes - limits.P1ReserveBytes
		if usage.p2Entries >= p2EntryLimit {
			return AdmissionRejectPendingEntries
		}
		if frameBytes > p2ByteLimit || usage.p2Bytes > p2ByteLimit-frameBytes {
			return AdmissionRejectPendingBytes
		}
	}
	return AdmissionRejectNone
}

func (r *Runner) noteAdmissionReject(reason AdmissionRejectReason) {
	if r != nil && reason != AdmissionRejectNone {
		r.admissionRejectReason = reason
		if r.options.EventSink != nil {
			event := Event{Kind: "ADMISSION_REJECT", QueueUID: r.identity.Scope.QueueUID, PartitionUID: r.identity.Scope.PartitionUID, Result: ObserveRejected, Admission: reason}
			if !enqueueEvent(r.events, event) {
				r.dropped.Add(1)
			}
		}
	}
}

func admissionError(reason AdmissionRejectReason) error {
	switch reason {
	case AdmissionRejectApplyLagSoft, AdmissionRejectApplyLagHard:
		return errors.Join(ErrNotAdmitted, ErrAdmissionBackpressure)
	case AdmissionRejectPendingEntries, AdmissionRejectPendingBytes, AdmissionRejectNodePublishBytes:
		return errors.Join(ErrNotAdmitted, ErrAdmissionBudgetFull)
	default:
		return ErrNotAdmitted
	}
}
