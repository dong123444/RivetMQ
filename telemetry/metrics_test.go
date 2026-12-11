package telemetry

import (
	"context"
	"io"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"
)

func TestMetricLabelSchemaAndCardinalityCap(t *testing.T) {
	r, err := New(validOptions(io.Discard))
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close(context.Background())
	first := Snapshot{Partitions: []PartitionSnapshot{{QueueUID: "queue-a", PartitionUID: "partition-a", Available: 3, StorageBytesKnown: false}}}
	if err := r.UpdateSnapshot(first); err != nil {
		t.Fatal(err)
	}
	before := scrape(t, r)
	for _, forbidden := range []string{"message_id", "entry_id", "token", "action_id", "trace_id", "consumer_instance", "error"} {
		if strings.Contains(before, forbidden+"=") {
			t.Fatalf("forbidden metric label %s", forbidden)
		}
	}
	if !r.RegisterScope("queue-b", "partition-b") {
		t.Fatal("second scope should fit fixed series cap")
	}
	if r.RegisterScope("queue-over-limit", "partition-over-limit") {
		t.Fatal("new scope exceeded series budget")
	}
	afterErr := r.UpdateSnapshot(Snapshot{Partitions: []PartitionSnapshot{{QueueUID: "queue-a", PartitionUID: "partition-a"}, {QueueUID: "queue-b", PartitionUID: "partition-b"}, {QueueUID: "queue-c", PartitionUID: "partition-c"}}})
	if afterErr == nil {
		t.Fatal("over-budget snapshot was partially accepted")
	}
	if got := scrape(t, r); got != before {
		t.Fatal("failed snapshot update changed metrics")
	}
}

func TestClaimRequestCounterOnlyExportsFixedResults(t *testing.T) {
	r, err := New(validOptions(io.Discard))
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close(context.Background())
	before := scrape(t, r)
	r.RecordClaimRequestResult("arbitrary-client-value")
	if got := scrape(t, r); got != before {
		t.Fatal("非固定结果改变了导出指标")
	}
	r.RecordClaimRequestResult("empty")
	if got := scrape(t, r); !strings.Contains(got, `node_uid="node-a",result="empty"} 1`+"\n") {
		t.Fatal("空领取结果未同步计入节点指标")
	}
}

func TestExtendedBrokerMetricsExistAtDeploymentBudget(t *testing.T) {
	options := validOptions(io.Discard)
	options.SeriesLimit = 2048
	r, err := New(options)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close(context.Background())
	text := scrape(t, r)
	for _, name := range []string{"rivetmq_claim_request_duration_seconds", "rivetmq_claim_limited_total", "rivetmq_claim_active_bytes_peak", "rivetmq_claim_reject_active_bytes", "rivetmq_meta_topology_read_duration_seconds", "rivetmq_meta_topology_read_retries_total"} {
		if !strings.Contains(text, "# TYPE "+name+" ") {
			t.Errorf("部署预算下缺少 %s", name)
		}
	}
	r.RecordClaimRequest("resource_exhausted", 50*time.Millisecond, "waiters")
	r.RecordClaimRequest("resource_exhausted", 50*time.Millisecond, "candidate_bytes")
	r.RecordClaimRequest("resource_exhausted", 50*time.Millisecond, "body_bytes")
	r.RecordMetaTopologyRead(150*time.Millisecond, 2)
	// 拒绝时刻占用直方图：还原 30s 抓取间隔内被拒时的真实活动字节。
	r.RecordClaimRejectActive(8 << 20)
	r.RecordClaimRejectActive(0) // 0 占用不得计入，避免噪声。
	if err := r.UpdateSnapshot(Snapshot{Node: NodeSnapshot{ClaimPeakBytes: 4096}}); err != nil {
		t.Fatal(err)
	}
	got := scrape(t, r)
	for _, sample := range []string{
		`node_uid="node-a",result="resource_exhausted"} 3`,
		`node_uid="node-a",reason="waiters"} 1`,
		`node_uid="node-a",reason="candidate_bytes"} 1`,
		`node_uid="node-a",reason="body_bytes"} 1`,
		`rivetmq_claim_active_bytes_peak{cluster_uid="cluster-a",component="broker",environment="test",node_uid="node-a"} 4096`,
		`rivetmq_claim_reject_active_bytes_count{cluster_uid="cluster-a",component="broker",environment="test",node_uid="node-a"} 1`,
		`rivetmq_meta_topology_read_retries_total{cluster_uid="cluster-a",component="broker",environment="test",node_uid="node-a"} 2`,
	} {
		if !strings.Contains(got, sample+"\n") {
			t.Errorf("缺少观测样本 %q", sample)
		}
	}
}

func TestSnapshotUnknownAndValues(t *testing.T) {
	r, err := New(validOptions(io.Discard))
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close(context.Background())
	input := Snapshot{Node: NodeSnapshot{Leader: true, Term: 9, Commit: 12, Applied: 11, Persisted: 12, DiskFreeKnown: false}, Partitions: []PartitionSnapshot{{QueueUID: "queue-a", PartitionUID: "partition-a", TaskCountsKnown: true, OldestAgeKnown: true, Available: 5, Leased: 2, OldestAvailableSeconds: 4.5}}}
	if err := r.UpdateSnapshot(input); err != nil {
		t.Fatal(err)
	}
	text := scrape(t, r)
	if !strings.Contains(text, `raft_term{`) || !strings.Contains(text, " 9\n") {
		t.Fatal("Raft term not exported")
	}
	if !strings.Contains(text, `queue_tasks{`) || !strings.Contains(text, " 5\n") {
		t.Fatal("available state count not exported")
	}
	if strings.Contains(text, `disk_free_bytes{`) {
		t.Fatal("unknown disk capacity was exported as a numeric value")
	}
}

func TestUnknownPartitionTaskObservationOmitsTaskAndOldestFamilies(t *testing.T) {
	r, err := New(validOptions(io.Discard))
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close(context.Background())
	if err := r.UpdateSnapshot(Snapshot{Partitions: []PartitionSnapshot{{QueueUID: "queue-unknown", PartitionUID: "partition-unknown", Available: 9, OldestAvailableSeconds: 42}}}); err != nil {
		t.Fatal(err)
	}
	text := scrape(t, r)
	if strings.Contains(text, "rivetmq_queue_tasks{") {
		t.Fatal("未查询到权威任务计数时不应导出默认值或未验证数值")
	}
	if strings.Contains(text, "rivetmq_queue_oldest_age_seconds{") {
		t.Fatal("未查询到权威最老年龄时不应导出默认值或未验证数值")
	}
}

func TestKnownTaskMetricsIncludeAllSixQueueStates(t *testing.T) {
	r, err := New(validOptions(io.Discard))
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close(context.Background())
	if err := r.UpdateSnapshot(Snapshot{Partitions: []PartitionSnapshot{{
		QueueUID: "queue-six", PartitionUID: "partition-six", TaskCountsKnown: true,
		Available: 1, Leased: 2, RetryPending: 3, DLQ: 4, Completed: 5, Discarded: 6,
	}}}); err != nil {
		t.Fatal(err)
	}
	text := scrape(t, r)
	for _, state := range []struct {
		name  string
		value string
	}{
		{"available", "1"}, {"leased", "2"}, {"retry_pending", "3"},
		{"dlq", "4"}, {"completed", "5"}, {"discarded", "6"},
	} {
		found := false
		for _, line := range strings.Split(text, "\n") {
			if strings.HasPrefix(line, "rivetmq_queue_tasks{") && strings.Contains(line, `state="`+state.name+`"`) && strings.HasSuffix(line, " "+state.value) {
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("known %s count missing from metric exposition:\n%s", state.name, text)
		}
	}
}

func TestDeliveryCountIsExportedAsBoundedClaimObservation(t *testing.T) {
	options := validOptions(io.Discard)
	options.QueueCapacity = 16
	r, err := New(options)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close(context.Background())
	if !r.RegisterScope("queue-delivery", "partition-delivery") {
		t.Fatal("single bounded test scope should fit series budget")
	}
	counts := []uint64{1, 2, 3, 5, 8}
	for _, count := range counts {
		event := Event{QueueUID: "queue-delivery", PartitionUID: "partition-delivery", Operation: OperationClaim, Code: ResultApplied, Signal: SignalDeliveryCount, DeliveryCount: uint32(count)}
		if !r.Record(event) {
			t.Fatal("valid claim event with delivery count should enter bounded recorder queue")
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := r.Close(ctx); err != nil {
		t.Fatalf("wait for bounded event processing: %v", err)
	}
	families, err := r.registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	histogram := findDeliveryCountHistogram(families)
	if histogram == nil {
		t.Fatal("deliveryCount distribution must be exported as a Prometheus histogram")
	}
	if histogram.GetSampleCount() != uint64(len(counts)) || histogram.GetSampleSum() != 19 {
		t.Fatalf("deliveryCount distribution has wrong sample count or sum: count=%d sum=%g", histogram.GetSampleCount(), histogram.GetSampleSum())
	}
	wantBuckets := []struct {
		bound float64
		count uint64
	}{{1, 1}, {2, 2}, {3, 3}, {5, 4}, {10, 5}}
	buckets := histogram.GetBucket()
	if len(buckets) != len(wantBuckets) {
		t.Fatalf("deliveryCount histogram must use fixed finite bucket boundaries: got %d buckets", len(buckets))
	}
	for i, want := range wantBuckets {
		if buckets[i].GetUpperBound() != want.bound || buckets[i].GetCumulativeCount() != want.count {
			t.Errorf("deliveryCount bucket %d = (%g,%d), want (%g,%d)", i, buckets[i].GetUpperBound(), buckets[i].GetCumulativeCount(), want.bound, want.count)
		}
	}
}

func findDeliveryCountHistogram(families []*dto.MetricFamily) *dto.Histogram {
	for _, family := range families {
		if family.GetName() != "rivetmq_delivery_count" || family.GetType() != dto.MetricType_HISTOGRAM {
			continue
		}
		for _, metric := range family.GetMetric() {
			for _, label := range metric.GetLabel() {
				if label.GetName() == "delivery_count" {
					return nil
				}
				switch label.GetValue() {
				case "1", "2", "3", "5", "8":
					return nil
				}
			}
			if histogram := metric.GetHistogram(); histogram != nil {
				return histogram
			}
		}
	}
	return nil
}

func TestLateACKMetricRequiresAndSeparatesReducerDisposition(t *testing.T) {
	options := validOptions(io.Discard)
	options.QueueCapacity = 8
	r, err := New(options)
	if err != nil {
		t.Fatal(err)
	}
	for _, result := range []struct {
		code        ResultCode
		disposition LateACKResult
	}{{ResultApplied, LateACKAccepted}, {ResultRejected, LateACKRejected}} {
		if !r.Record(Event{Operation: OperationACK, Code: result.code, Signal: SignalLateACK, LateACK: result.disposition}) {
			t.Fatalf("固定late-ACK disposition %q应进入队列", result.disposition)
		}
	}
	closeCtx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := r.Close(closeCtx); err != nil {
		t.Fatalf("wait for late-ACK metrics: %v", err)
	}
	families, err := r.registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	counts := map[string]float64{}
	for _, family := range families {
		if family.GetName() != "rivetmq_late_ack_total" {
			continue
		}
		for _, metric := range family.GetMetric() {
			result := ""
			for _, label := range metric.GetLabel() {
				if label.GetName() == "result" {
					result = label.GetValue()
				}
			}
			counts[result] = metric.GetCounter().GetValue()
		}
	}
	if counts[string(LateACKAccepted)] != 1 || counts[string(LateACKRejected)] != 1 {
		t.Fatalf("late-ACK只接受固定状态机判定并分开计数: %v", counts)
	}
}

func TestStorageDurationsUseIndependentFixedStageSeries(t *testing.T) {
	options := validOptions(io.Discard)
	options.QueueCapacity = 8
	r, err := New(options)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close(context.Background())
	for _, stage := range []StorageStage{StageWALSync, StageBodyAppend, StageDBTransaction} {
		event := Event{Operation: OperationRaftApply, Code: ResultApplied, Duration: time.Millisecond, Signal: SignalStorageStage, Stage: stage}
		if !r.Record(event) {
			t.Fatalf("fixed storage stage %q should enter bounded recorder queue", stage)
		}
	}
	closeCtx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := r.Close(closeCtx); err != nil {
		t.Fatal(err)
	}
	text := waitForMetricText(t, r, "rivetmq_storage_stage_duration_seconds")
	for _, stage := range []StorageStage{StageWALSync, StageBodyAppend, StageDBTransaction} {
		if !strings.Contains(text, `stage="`+string(stage)+`"`) {
			t.Errorf("missing independent bounded storage duration series for %s:\n%s", stage, text)
		}
	}
	families, err := r.registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, stage := range []StorageStage{StageWALSync, StageBodyAppend, StageDBTransaction} {
		var count uint64
		for _, family := range families {
			if family.GetName() != "rivetmq_storage_stage_duration_seconds" {
				continue
			}
			for _, metric := range family.GetMetric() {
				for _, label := range metric.GetLabel() {
					if label.GetName() == "stage" && label.GetValue() == string(stage) {
						count = metric.GetHistogram().GetSampleCount()
					}
				}
			}
		}
		if count != 1 {
			t.Errorf("stage %s must count one event without inflating operation_total: got %d", stage, count)
		}
	}
	for _, family := range families {
		if family.GetName() == "rivetmq_operation_total" && len(family.GetMetric()) != 0 {
			t.Fatal("storage stage samples must not be reported as business operation counts")
		}
	}
}

func waitForMetricText(t *testing.T, r *Recorder, family string) string {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		text := scrape(t, r)
		if strings.Contains(text, family) {
			return text
		}
		time.Sleep(time.Millisecond)
	}
	return scrape(t, r)
}

func scrape(t *testing.T, r *Recorder) string {
	t.Helper()
	rec := httptest.NewRecorder()
	r.MetricsHandler().ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
	if rec.Code != 200 {
		t.Fatalf("metrics status %d", rec.Code)
	}
	return rec.Body.String()
}

func TestStorageMetricsUseIndependentKnownFlags(t *testing.T) {
	r, err := New(validOptions(io.Discard))
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close(context.Background())
	node := NodeSnapshot{WALBytes: 11, LiveBodyBytes: 22, SnapshotBytes: 33, ReclaimableBytes: 44, StorageBytesKnown: false,
		WALBytesKnown: true, StateBytesKnown: true, StateBytes: 0, ReferencedBodyBytesKnown: true, ReferencedBodyBytes: 55}
	part := PartitionSnapshot{QueueUID: "storage-q", PartitionUID: "storage-p", WALBytes: 12, LiveBodyBytes: 23, SnapshotBytes: 34, ReclaimableBytes: 45, StorageBytesKnown: false,
		WALBytesKnown: true, StateBytesKnown: true, StateBytes: 0, ReferencedBodyBytesKnown: true, ReferencedBodyBytes: 66}
	if err := r.UpdateSnapshot(Snapshot{Node: node, Partitions: []PartitionSnapshot{part}}); err != nil {
		t.Fatal(err)
	}
	text := scrape(t, r)
	for _, sample := range []struct {
		family string
		labels []string
		value  string
	}{
		{"rivetmq_storage_bytes", []string{`kind="wal"`}, "11"},
		{"rivetmq_storage_bytes", []string{`kind="active_state"`}, "0"},
		{"rivetmq_storage_bytes", []string{`kind="referenced_body"`}, "55"},
		{"rivetmq_partition_storage_bytes", []string{`queue_uid="storage-q"`, `partition_uid="storage-p"`, `kind="wal"`}, "12"},
		{"rivetmq_partition_storage_bytes", []string{`queue_uid="storage-q"`, `partition_uid="storage-p"`, `kind="active_state"`}, "0"},
		{"rivetmq_partition_storage_bytes", []string{`queue_uid="storage-q"`, `partition_uid="storage-p"`, `kind="referenced_body"`}, "66"},
	} {
		if !hasMetricSample(text, sample.family, sample.value, sample.labels...) {
			t.Errorf("独立Known标记为真的存储分类应导出实际值 %s{%v} %s：\n%s", sample.family, sample.labels, sample.value, text)
		}
	}
	for _, kind := range []string{"live_body", "snapshot", "reclaimable"} {
		if hasMetricSample(text, "rivetmq_storage_bytes", "", `kind="`+kind+`"`) || hasMetricSample(text, "rivetmq_partition_storage_bytes", "", `kind="`+kind+`"`) {
			t.Errorf("分类%s未知时不得把其数值导出为已知", kind)
		}
	}
}

func TestKnownStorageDiskAndTaskMetricsExpireWithoutSnapshotUpdate(t *testing.T) {
	r, err := New(validOptions(io.Discard))
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close(context.Background())
	expires := time.Now().Add(time.Second)
	node := NodeSnapshot{DiskFreeBytes: 100, DiskFreeKnown: true, WALBytes: 200}
	node.WALBytesKnown = true
	node.StorageExpiresAt = expires
	node.DiskFreeExpiresAt = expires
	part := PartitionSnapshot{QueueUID: "ttl-q", PartitionUID: "ttl-p", TaskCountsKnown: true, OldestAgeKnown: true, Available: 7, OldestAvailableSeconds: 5}
	part.TaskCountsExpiresAt = expires
	if err := r.UpdateSnapshot(Snapshot{Node: node, Partitions: []PartitionSnapshot{part}}); err != nil {
		t.Fatal(err)
	}
	initial := scrape(t, r)
	if !hasMetricSample(initial, "rivetmq_storage_bytes", "200", `kind="wal"`) || !hasMetricSample(initial, "rivetmq_disk_free_bytes", "100") || !hasMetricSample(initial, "rivetmq_queue_tasks", "7", `queue_uid="ttl-q"`, `partition_uid="ttl-p"`, `state="available"`) || !hasMetricSample(initial, "rivetmq_queue_oldest_age_seconds", "5", `queue_uid="ttl-q"`, `partition_uid="ttl-p"`, `state="available"`) {
		t.Fatalf("未到期的真实已知样本未导出：\n%s", initial)
	}
	time.Sleep(time.Until(expires) + 20*time.Millisecond)
	stale := scrape(t, r)
	if hasMetricSample(stale, "rivetmq_storage_bytes", "", `kind="wal"`) || hasMetricSample(stale, "rivetmq_disk_free_bytes", "") || hasMetricSample(stale, "rivetmq_queue_tasks", "", `queue_uid="ttl-q"`, `partition_uid="ttl-p"`, `state="available"`) || hasMetricSample(stale, "rivetmq_queue_oldest_age_seconds", "", `queue_uid="ttl-q"`, `partition_uid="ttl-p"`, `state="available"`) {
		t.Fatalf("已过期的Known缓存必须在scrape时撤去，不能继续暴露旧值：\n%s", stale)
	}
}

func TestLocalElectionCountersExportNodeAndPartitionValues(t *testing.T) {
	r, err := New(validOptions(io.Discard))
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close(context.Background())
	node := NodeSnapshot{LocalElections: 7}
	part := PartitionSnapshot{QueueUID: "election-q", PartitionUID: "election-p", LocalElections: 3}
	if err := r.UpdateSnapshot(Snapshot{Node: node, Partitions: []PartitionSnapshot{part}}); err != nil {
		t.Fatal(err)
	}
	text := scrape(t, r)
	if !hasMetricSample(text, "rivetmq_raft_local_elections_total", "7") {
		t.Fatalf("Meta节点本进程LocalElections counter缺失或错误：\n%s", text)
	}
	if !hasMetricSample(text, "rivetmq_partition_raft_local_elections_total", "3", `queue_uid="election-q"`, `partition_uid="election-p"`) {
		t.Fatalf("Data分区本进程LocalElections counter缺失或错误：\n%s", text)
	}
}

func TestQuorumConfirmedExportsOnlyFreshKnownProof(t *testing.T) {
	r, err := New(validOptions(io.Discard))
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close(context.Background())
	part := PartitionSnapshot{QueueUID: "quorum-q", PartitionUID: "quorum-p"}
	part.QuorumKnown = true
	part.QuorumExpiresAt = time.Now().Add(time.Minute)
	node := NodeSnapshot{QuorumKnown: true, QuorumExpiresAt: time.Now().Add(time.Minute)}
	if err := r.UpdateSnapshot(Snapshot{Node: node, Partitions: []PartitionSnapshot{part}}); err != nil {
		t.Fatal(err)
	}
	text := scrape(t, r)
	if !hasMetricSample(text, "rivetmq_raft_quorum_confirmed", "1") {
		t.Fatalf("未到期的真实Meta quorum确认应导出1：\n%s", text)
	}
	if !hasMetricSample(text, "rivetmq_partition_raft_quorum_confirmed", "1", `queue_uid="quorum-q"`, `partition_uid="quorum-p"`) {
		t.Fatalf("未到期的真实quorum确认应导出1：\n%s", text)
	}
	part2 := PartitionSnapshot{QueueUID: "quorum-q", PartitionUID: "quorum-p", QuorumKnown: true, QuorumExpiresAt: time.Now().Add(-time.Second)}
	node2 := NodeSnapshot{QuorumKnown: true, QuorumExpiresAt: time.Now().Add(-time.Second)}
	if err := r.UpdateSnapshot(Snapshot{Node: node2, Partitions: []PartitionSnapshot{part2}}); err != nil {
		t.Fatal(err)
	}
	expired := scrape(t, r)
	if hasMetricSample(expired, "rivetmq_partition_raft_quorum_confirmed", "", `queue_uid="quorum-q"`, `partition_uid="quorum-p"`) || hasMetricSample(expired, "rivetmq_raft_quorum_confirmed", "") {
		t.Fatalf("过期quorum证据必须省略，不能以0或旧1继续暴露：\n%s", expired)
	}
	part3 := PartitionSnapshot{QueueUID: "quorum-q", PartitionUID: "quorum-p", QuorumKnown: true}
	node3 := NodeSnapshot{QuorumKnown: true}
	if err := r.UpdateSnapshot(Snapshot{Node: node3, Partitions: []PartitionSnapshot{part3}}); err != nil {
		t.Fatal(err)
	}
	withoutDeadline := scrape(t, r)
	if hasMetricSample(withoutDeadline, "rivetmq_partition_raft_quorum_confirmed", "", `queue_uid="quorum-q"`, `partition_uid="quorum-p"`) || hasMetricSample(withoutDeadline, "rivetmq_raft_quorum_confirmed", "") {
		t.Fatalf("没有过期时刻的quorum标记不能当作当前有效证明：\n%s", withoutDeadline)
	}
}

func hasMetricSample(exposition, family, value string, labels ...string) bool {
	for _, line := range strings.Split(exposition, "\n") {
		if !strings.HasPrefix(line, family+"{") {
			continue
		}
		matched := true
		for _, label := range labels {
			if !strings.Contains(line, label) {
				matched = false
				break
			}
		}
		if !matched {
			continue
		}
		if value == "" || strings.HasSuffix(line, " "+value) {
			return true
		}
	}
	return false
}
