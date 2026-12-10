package partition

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/queue"
)

func TestPublicAdmissionLimitsUseFrozenDefaultAndP1Reserve(t *testing.T) {
	limits := PublicAdmissionLimits()
	if limits.PendingEntries != 1024 || limits.PendingBytes != 16<<20 {
		t.Fatalf("public admission defaults changed: %+v", limits)
	}
	if limits.P1ReserveEntries < 64 || limits.P1ReserveEntries*5 < limits.PendingEntries || limits.P1ReserveBytes*5 < limits.PendingBytes {
		t.Fatalf("P1 reserve is below the minimum policy: %+v", limits)
	}
	normalized, err := normalizeAdmissionLimits(limits)
	if err != nil || normalized != limits {
		t.Fatalf("public defaults should validate unchanged: %+v, %v", normalized, err)
	}
}

func TestOwnerAdmissionRejectEmitsFixedReason(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	sink := &observationEventSink{events: make(chan Event, 16)}
	limits := PublicAdmissionLimits()
	budget := NewPublishBudget()
	if !budget.TryAcquire(maxNodePublishBytes) {
		t.Fatal("测试应先真实占满共享发布预算")
	}
	r, err := openAuthorizedOwnerFixture(t, Options{DataDir: t.TempDir(), Identity: runnerIdentity([]uint64{1}, 1), ManualTicks: true,
		AdmissionLimits: &limits, PublishBudget: budget, EventSink: sink})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		closeCtx, closeCancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer closeCancel()
		if err := r.Close(closeCtx); err != nil {
			t.Errorf("关闭准入观测Runner: %v", err)
		}
		budget.Release(maxNodePublishBytes)
	})
	if err := r.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	_, err = proposeFixtureCommand(r, ctx, runnerPublish())
	if !errors.Is(err, ErrNotAdmitted) {
		t.Fatalf("共享发布预算满时真实Publish应被拒绝：%v", err)
	}
	if status := r.ResourceStatus(); status.AdmissionRejectReason != AdmissionRejectNodePublishBytes {
		t.Fatalf("owner必须发布固定低基数的真实拒绝原因：%+v", status)
	}
	event := waitObservationEvent(t, sink, func(event Event) bool { return event.Kind == "ADMISSION_REJECT" })
	if event.Admission != AdmissionRejectNodePublishBytes {
		t.Fatalf("准入拒绝事件必须携带固定真实reason：%+v", event)
	}
}

func TestAdmissionClassifierCoversAllCommandFamilies(t *testing.T) {
	p1 := []queue.CommandKind{queue.CmdACK, queue.CmdRenew, queue.CmdExpire, queue.CmdRetryableNACK, queue.CmdPermanentNACK, queue.CmdRetryReady, queue.CmdQueueFence, queue.CmdPruneTerminalReceipts, queue.CmdPruneAuditRecords, queue.CmdPruneAdminActions, queue.CmdMarkRedriveEligible}
	for _, kind := range p1 {
		if class, ok := classifyCommand(kind); !ok || class != AdmissionP1 {
			t.Errorf("command %v should be P1: class=%v ok=%v", kind, class, ok)
		}
	}
	p2 := []queue.CommandKind{queue.CmdPublish, queue.CmdClaim, queue.CmdRedrive, queue.CmdForceRedrive, queue.CmdDiscard}
	for _, kind := range p2 {
		if class, ok := classifyCommand(kind); !ok || class != AdmissionP2 {
			t.Errorf("command %v should be P2: class=%v ok=%v", kind, class, ok)
		}
	}
	if class, ok := classifyBatch(queue.CmdPublishBatch); !ok || class != AdmissionP2 {
		t.Fatalf("PublishBatch should be P2: class=%v ok=%v", class, ok)
	}
	for _, kind := range []queue.CommandKind{queue.CmdACKBatch, queue.CmdRenewBatch, queue.CmdNACKBatch} {
		if class, ok := classifyBatch(kind); !ok || class != AdmissionP1 {
			t.Errorf("batch %v should be P1: class=%v ok=%v", kind, class, ok)
		}
	}
}
