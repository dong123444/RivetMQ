package client

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
)

type reviewDrainRPC struct {
	recordingRPC
	calls                    atomic.Int32
	entered, release, second chan struct{}
	secondOnce               sync.Once
}

func (r *reviewDrainRPC) Renew(ctx context.Context, request *apiv1.RenewRequest) (*apiv1.RenewResponse, error) {
	if r.calls.Add(1) == 1 {
		close(r.entered)
		select {
		case <-r.release:
			return nil, errors.New("first response lost")
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	r.secondOnce.Do(func() { close(r.second) })
	return &apiv1.RenewResponse{Result: &apiv1.OperationResult{Code: apiv1.ResultCode_RESULT_CODE_APPLIED, Target: request.GetTarget(), EntryId: request.GetEntryId(), Generation: request.GetGeneration(), LeaseRevision: request.GetExpectedRevision() + 1, LeaseDurationNanos: uint64(time.Second), AppliedPosition: &apiv1.Position{Index: 10}}}, nil
}

func (*reviewDrainRPC) NACK(_ context.Context, request *apiv1.NACKRequest) (*apiv1.NACKResponse, error) {
	return &apiv1.NACKResponse{Result: &apiv1.OperationResult{Code: apiv1.ResultCode_RESULT_CODE_APPLIED, Target: request.GetTarget(), EntryId: request.GetEntryId(), Generation: request.GetGeneration(), AppliedPosition: &apiv1.Position{Index: 11}}}, nil
}

func TestReviewNackWaitsForActualInflightRenewBeforeResolving(t *testing.T) {
	cfg := testConfig()
	cfg.ClusterUID = "c"
	c, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	rpc := &reviewDrainRPC{entered: make(chan struct{}), release: make(chan struct{}), second: make(chan struct{})}
	var unblock sync.Once
	release := func() { unblock.Do(func() { close(rpc.release) }) }
	defer func() {
		release()
		closeCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = c.Close(closeCtx)
	}()
	c.rpc = rpc
	q := routeSnapshot(1, 1)
	if _, err := c.cache.StoreIfNewer(q); err != nil {
		t.Fatal(err)
	}
	d := &Delivery{client: c, target: QueueTarget{ClusterUID: "c", QueueUID: "q", PartitionUID: "p", PlacementEpoch: 1}, entry: EntryID{PartitionUID: "p", Position: Position{Index: 3}}, generation: 0, revision: 1, token: make([]byte, 32), leaseDuration: time.Second, gate: newLeaseGate(1, time.Now().Add(time.Second))}
	request, ok := d.gate.beginRenew(time.Second, time.Second, time.Now())
	if !ok {
		t.Fatal("首个Renew未进入gate")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	renewDone := make(chan bool, 1)
	go func() { renewDone <- d.resolveRenew(ctx, request) }()
	select {
	case <-rpc.entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	type answer struct {
		result Result
		err    error
	}
	nackDone := make(chan answer, 1)
	go func() { result, err := d.Nack(ctx, DispositionRetryable, "retry"); nackDone <- answer{result, err} }()
	select {
	case <-rpc.second:
		t.Error("NACK意图不能在原Renew仍执行时并发启动第二个Renew")
	case <-time.After(25 * time.Millisecond):
	}
	release()
	select {
	case got := <-nackDone:
		if got.err != nil || got.result.Outcome != OutcomeKnownApplied {
			t.Fatalf("排空并消解Renew后NACK应完成：%+v", got)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	select {
	case <-renewDone:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}
