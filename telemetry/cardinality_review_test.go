package telemetry

import (
	"context"
	"fmt"
	"io"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"
)

// TestActualMetricSeriesStayWithinConfiguredBudget 按真实导出模型统计全部序列，包含直方图各bucket。
func TestActualMetricSeriesStayWithinConfiguredBudget(t *testing.T) {
	for _, tc := range []struct{ limit, scopes int }{{minSeriesLimit, 1}, {2048, 52}, {2200, 57}} {
		t.Run(fmt.Sprintf("limit-%d", tc.limit), func(t *testing.T) {
			verifyActualMetricSeriesBudget(t, tc.limit, tc.scopes)
		})
	}
}

func verifyActualMetricSeriesBudget(t *testing.T, limit, scopes int) {
	t.Helper()
	r, err := New(Options{Identity: Identity{ClusterUID: "cluster", NodeUID: "node", Component: "broker", Environment: "test"}, QueueCapacity: 1024, SeriesLimit: limit, Writer: io.Discard})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close(context.Background())
	snapshot := Snapshot{Node: NodeSnapshot{
		DiskFreeKnown: true, StorageBytesKnown: true, StateBytesKnown: true, ReferencedBodyBytesKnown: true,
		QuorumKnown: true, QuorumExpiresAt: time.Now().Add(time.Hour),
	}}
	for i := 0; i < scopes; i++ {
		snapshot.Partitions = append(snapshot.Partitions, PartitionSnapshot{
			QueueUID: "queue", PartitionUID: fmt.Sprintf("p-%03d", i), StorageBytesKnown: true,
			StateBytesKnown: true, ReferencedBodyBytesKnown: true, QuorumKnown: true, QuorumExpiresAt: time.Now().Add(time.Hour),
			TaskCountsKnown: true, OldestAgeKnown: true,
		})
	}
	if err := r.UpdateSnapshot(snapshot); err != nil {
		t.Fatalf("已允许的拓扑预算不能被拒绝：%v", err)
	}
	if r.RegisterScope("queue", "over-budget") {
		t.Fatal("已用满拓扑预算后不得继续接纳新scope")
	}
	operations := []Operation{OperationPublish, OperationClaim, OperationRenew, OperationACK, OperationNACK, OperationExpire, OperationRedrive, OperationSettlement, OperationQuery, OperationRaftApply, OperationSnapshot, OperationRepair, OperationAdmission}
	results := []ResultCode{"applied", "rejected", "unknown", "failed", "accepted", "not_leader", "node_overloaded", "apply_backpressure", "too_many_waiters", "rate_limited"}
	for _, operation := range operations {
		for _, result := range results {
			if !r.Record(Event{QueueUID: "queue", PartitionUID: "p-000", Operation: operation, Code: result, Duration: time.Millisecond}) {
				t.Fatal("有界测试事件未被接纳")
			}
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := r.Close(ctx); err != nil {
		t.Fatal(err)
	}
	families, err := r.registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	series := 0
	for _, family := range families {
		for _, metric := range family.Metric {
			switch family.GetType() {
			case dto.MetricType_HISTOGRAM:
				// protobuf模型存放有限bucket；text格式另外输出+Inf、sum和count。
				series += len(metric.GetHistogram().Bucket) + 3
			case dto.MetricType_SUMMARY:
				series += len(metric.GetSummary().Quantile) + 2
			default:
				series++
			}
		}
	}
	if series > limit {
		t.Fatalf("已接纳scope和固定标签组合产生%d条真实序列，超过预算%d", series, limit)
	}
}
