package client

import (
	"context"
	"errors"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"strings"
	"testing"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
)

func TestPublishUnknownKeepsSanitizedRPCCodeWithoutReplay(t *testing.T) {
	for _, code := range []codes.Code{codes.PermissionDenied, codes.ResourceExhausted, codes.Unavailable, codes.DeadlineExceeded} {
		t.Run(code.String(), func(t *testing.T) {
			c, err := New(testConfig())
			if err != nil {
				t.Fatal(err)
			}
			if _, err := c.cache.StoreIfNewer(routeSnapshot(1, 1)); err != nil {
				t.Fatal(err)
			}
			rpc := &recordingRPC{publishErr: status.Error(code, "secret-credential-and-internal-endpoint")}
			c.rpc = rpc
			items, err := c.Producer().publishBatch(context.Background(), QueueRef{UID: "q"}, []Message{{ID: "same-id"}})
			if err != nil || len(items) != 1 || items[0].Result.Outcome != OutcomeUnknown || rpc.publishCalls != 1 {
				t.Fatal("改变未知结果或自动重发", items, err, rpc.publishCalls)
			}
			var outcome *OutcomeError
			if !errors.As(items[0].Err, &outcome) || outcome.Outcome != OutcomeUnknown {
				t.Fatal("错误链丢失结果类型")
			}
			text := items[0].Err.Error()
			if !strings.Contains(text, "stage=rpc") || !strings.Contains(text, "code="+code.String()) || strings.Contains(text, "secret-") {
				t.Fatal("状态丢失或底层文本泄漏", text)
			}
		})
	}
}

func TestSplitPublishPreservesOrdinalAcross32Chunk(t *testing.T) {
	q := routeSnapshot(1, 1)
	messages := make([]Message, 33)
	for i := range messages {
		messages[i] = Message{ID: "message"}
	}
	batches, err := splitPublish(q, normalizePublishTestMessages(t, messages))
	if err != nil {
		t.Fatal(err)
	}
	if len(batches) != 2 || len(batches[0]) != 32 || len(batches[1]) != 1 || batches[1][0] != 32 {
		t.Fatalf("wrong chunk/ordinal mapping: %#v", batches)
	}
}

func TestSplitPublishUsesRaftCommandBudget(t *testing.T) {
	messages := make([]Message, 8)
	for i := range messages {
		messages[i] = Message{ID: "large-message", Body: make([]byte, 128<<10),
			Headers: []Header{{Key: "test", Value: strings.Repeat("<&", 100)}}}
	}
	batches, err := splitPublish(routeSnapshot(1, 1), normalizePublishTestMessages(t, messages))
	if err != nil || len(batches) != 2 || len(batches[0]) != 5 || len(batches[1]) != 3 || batches[1][0] != 5 {
		t.Fatalf("128 KiB 正文及 JSON 转义头部应按日志命令限额拆批: batches=%v err=%v", batches, err)
	}
}

func TestSplitPublishUsesHashSlotMappedByPartitionIndex(t *testing.T) {
	q := QueueDescription{ClusterUID: "c", QueueUID: "q", DefinitionRevision: 1, Partitions: []PartitionRoute{
		{Index: 1, PartitionUID: "p1", OwnerGroupUID: "o1", PlacementEpoch: 1, Ready: true, LeaderEndpoint: "b", LeaderNodeUID: "n1", LeaderTerm: 1},
		{Index: 0, PartitionUID: "p0", OwnerGroupUID: "o0", PlacementEpoch: 1, Ready: true, LeaderEndpoint: "a", LeaderNodeUID: "n0", LeaderTerm: 1},
	}}
	batches, err := splitPublish(q, normalizePublishTestMessages(t, []Message{{ID: "message-0"}, {ID: "message-1"}, {ID: "message-2"}}))
	if err != nil {
		t.Fatal(err)
	}
	if len(batches) < 2 {
		t.Fatalf("distinct routing keys should reach distinct indexed partitions, got %#v", batches)
	}
}

func normalizePublishTestMessages(t *testing.T, messages []Message) []publishEnvelope {
	t.Helper()
	envelopes := make([]publishEnvelope, len(messages))
	for i, message := range messages {
		var err error
		envelopes[i], err = normalizeMessage(message)
		if err != nil {
			t.Fatal(err)
		}
	}
	return envelopes
}

func TestPublishBatchStaticFailureReturnsNotSentForEveryOrdinal(t *testing.T) {
	c, err := New(testConfig())
	if err != nil {
		t.Fatal(err)
	}
	p := c.Producer()
	got, err := p.PublishBatch(context.Background(), QueueRef{UID: "q"}, []Message{{ID: "valid"}, {ID: ""}, {ID: "valid-2"}})
	if err == nil {
		t.Fatal("static invalid input must fail locally")
	}
	if len(got) != 3 {
		t.Fatalf("want one result per input ordinal, got %d", len(got))
	}
	for i, item := range got {
		if item.InputIndex != i || item.Result.Outcome != OutcomeNotSent {
			t.Fatalf("input %d lost explicit NotSent result: %+v", i, item)
		}
	}
}

func TestPublishUnknownDoesNotAutomaticallyRetry(t *testing.T) {
	cfg := testConfig()
	c, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	q := routeSnapshot(1, 1)
	if _, err := c.cache.StoreIfNewer(q); err != nil {
		t.Fatal(err)
	}
	rpc := &recordingRPC{publishErr: errors.New("transport lost")}
	c.rpc = rpc
	got, err := c.Producer().publishBatch(context.Background(), QueueRef{UID: "q"}, []Message{{ID: "same-id"}})
	if err != nil {
		t.Fatalf("per-item UNKNOWN must be returned as an item result: %v", err)
	}
	if rpc.publishCalls != 1 {
		t.Fatalf("unknown Publish was automatically retried: calls=%d", rpc.publishCalls)
	}
	if len(got) != 1 || got[0].Result.Outcome != OutcomeUnknown {
		t.Fatalf("missing per-item UNKNOWN: %+v", got)
	}
}

func TestInvalidBatchDoesNotCallRPCAndMapsEveryInputNotSent(t *testing.T) {
	cfg := testConfig()
	c, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	rpc := &recordingRPC{}
	c.rpc = rpc
	items, err := c.Producer().PublishBatch(context.Background(), QueueRef{UID: "q"}, []Message{{ID: "ok"}, {ID: ""}, {ID: "also-ok"}})
	if err == nil {
		t.Fatal("invalid batch must be rejected")
	}
	if rpc.publishCalls != 0 {
		t.Fatalf("static validation called RPC %d times", rpc.publishCalls)
	}
	if len(items) != 3 {
		t.Fatalf("want 3 ordinal results, got %d", len(items))
	}
	for i, item := range items {
		if item.InputIndex != i || item.Result.Outcome != OutcomeNotSent {
			t.Fatalf("item %d was not classified NotSent: %+v", i, item)
		}
	}
}

type recordingRPC struct {
	publishCalls int
	publishErr   error
}

func (r *recordingRPC) DescribeCluster(context.Context, *apiv1.DescribeClusterRequest) (*apiv1.DescribeClusterResponse, error) {
	return nil, errors.New("unused")
}
func (r *recordingRPC) DescribeQueue(context.Context, *apiv1.DescribeQueueRequest) (*apiv1.DescribeQueueResponse, error) {
	return nil, errors.New("unused")
}
func (r *recordingRPC) PublishBatch(context.Context, *apiv1.PublishBatchRequest) (*apiv1.PublishBatchResponse, error) {
	r.publishCalls++
	return nil, r.publishErr
}
func (r *recordingRPC) Claim(context.Context, *apiv1.ClaimRequest) (*apiv1.ClaimResponse, error) {
	return nil, errors.New("unused")
}
func (r *recordingRPC) Renew(context.Context, *apiv1.RenewRequest) (*apiv1.RenewResponse, error) {
	return nil, errors.New("unused")
}
func (r *recordingRPC) ACK(context.Context, *apiv1.ACKRequest) (*apiv1.ACKResponse, error) {
	return nil, errors.New("unused")
}
func (r *recordingRPC) NACK(context.Context, *apiv1.NACKRequest) (*apiv1.NACKResponse, error) {
	return nil, errors.New("unused")
}
func (r *recordingRPC) GetDeliveryStatus(context.Context, *apiv1.GetDeliveryStatusRequest) (*apiv1.GetDeliveryStatusResponse, error) {
	return nil, errors.New("unused")
}
