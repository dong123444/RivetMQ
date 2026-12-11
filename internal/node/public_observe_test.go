package node

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/partition"
	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/telemetry"
	"google.golang.org/grpc/metadata"
)

type blockedObservationWriter struct {
	started chan struct{}
	release chan struct{}
	once    sync.Once
}

func TestBrokerExportsClaimRequestResultsSeparatelyFromRaftApply(t *testing.T) {
	f := newPublicRuntimeFixtureWithObservation(t, &ObservationOptions{Environment: "test"})
	target := createPublicTestQueue(t, f)
	client, _, ctx := f.clientClient(t)
	request := &apiv1.ClaimRequest{Target: &target, MaxMessages: 2, MaxResponseBytes: 1 << 20}
	for _, id := range []string{"claim-metric-1", "claim-metric-2"} {
		publish, err := client.Publish(ctx, &apiv1.PublishRequest{Target: &target, Envelope: &apiv1.MessageEnvelope{MessageId: id}})
		if err != nil || publish.GetResult().GetCode() != apiv1.ResultCode_RESULT_CODE_APPLIED {
			t.Fatalf("准备领取指标用任务: result=%v err=%v", publish, err)
		}
	}
	claim, err := client.Claim(ctx, request)
	if err != nil || len(claim.GetDeliveries()) != 2 {
		t.Fatalf("批量领取未返回两条消息: count=%d err=%v", len(claim.GetDeliveries()), err)
	}
	empty, err := client.Claim(ctx, request)
	if err != nil || empty.GetResult().GetCode() != apiv1.ResultCode_RESULT_CODE_EMPTY {
		t.Fatalf("空领取未返回 EMPTY: result=%v err=%v", empty, err)
	}
	deadline := time.Now().Add(time.Second)
	for {
		response := httptest.NewRecorder()
		f.runtime.publicMetricsHandler().ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/metrics", nil))
		counts := make(map[string]string)
		for _, line := range strings.Split(response.Body.String(), "\n") {
			if strings.HasPrefix(line, "rivetmq_claim_requests_total{") {
				for _, result := range []string{"delivered", "empty"} {
					if strings.Contains(line, `result="`+result+`"`) {
						counts[result] = strings.Fields(line)[1]
					}
				}
			}
		}
		if counts["delivered"] == "1" && counts["empty"] == "1" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("领取指标应按请求分别计数，批量两条只计一次: %v", counts)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func (w *blockedObservationWriter) Write(data []byte) (int, error) {
	w.once.Do(func() { close(w.started) })
	<-w.release
	return len(data), nil
}

func TestPublicObservationCollectsRealNodeBudgetValues(t *testing.T) {
	recorder, err := telemetry.New(telemetry.Options{
		Identity: telemetry.Identity{ClusterUID: "cluster", NodeUID: "node", Component: "broker", Environment: "test"},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := recorder.Close(ctx); err != nil {
			t.Errorf("关闭telemetry recorder: %v", err)
		}
	}()

	rt := &Runtime{
		publishBudget:  partition.NewPublishBudget(),
		snapshotBudget: partition.NewSnapshotBudget(),
		dataReadSlots:  make(chan struct{}, 4),
	}
	if !rt.publishBudget.TryAcquire(512) || !rt.snapshotBudget.TryAcquire() {
		t.Fatal("测试预算无法预留")
	}
	rt.dataReadSlots <- struct{}{}
	rt.dataReadBytes.Store(128)
	observer := &publicObserver{recorder: recorder, scopes: make(map[observationScope]struct{})}
	if err := observer.collect(rt); err != nil {
		t.Fatal(err)
	}

	response := httptest.NewRecorder()
	recorder.MetricsHandler().ServeHTTP(response, httptest.NewRequest("GET", "/metrics", nil))
	if response.Code != 200 {
		t.Fatalf("metrics响应状态=%d", response.Code)
	}
	body := response.Body.String()
	if !hasMetricLine(body, "rivetmq_inflight_bytes", `kind="publish"`, "512") ||
		!hasMetricLine(body, "rivetmq_query_slots", "", "1") ||
		!hasMetricLine(body, "rivetmq_inflight_bytes", `kind="query"`, "128") ||
		!hasMetricLine(body, "rivetmq_snapshot_transfers", "", "1") {
		t.Fatalf("真实节点预算未进入指标 exposition:\n%s", body)
	}
}

func TestPublicObservationCollectsAuthoritativePartitionTaskCounts(t *testing.T) {
	f := newNodeDataReadFixture(t)
	recorder, err := telemetry.New(telemetry.Options{
		Identity: telemetry.Identity{ClusterUID: "cluster", NodeUID: "node", Component: "broker", Environment: "test"},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := recorder.Close(ctx); err != nil {
			t.Errorf("关闭telemetry recorder: %v", err)
		}
	})
	observer := &publicObserver{recorder: recorder, scopes: make(map[observationScope]struct{})}
	if err := observer.collect(f.runtime); err != nil {
		t.Fatal(err)
	}
	response := httptest.NewRecorder()
	recorder.MetricsHandler().ServeHTTP(response, httptest.NewRequest("GET", "/metrics", nil))
	if response.Code != 200 {
		t.Fatalf("metrics响应状态=%d", response.Code)
	}
	labels := []string{`queue_uid="node-data-read-queue"`, `partition_uid="node-data-read-partition"`}
	body := response.Body.String()
	if !hasMetricLineWithLabels(body, "rivetmq_queue_oldest_age_seconds", "0", append(labels, `state="available"`)...) {
		t.Fatal("首次观察到分区队首时应从已观测等待 0 秒开始")
	}
	for _, expected := range []struct {
		state string
		value string
	}{
		{state: "available", value: "1"},
		{state: "leased", value: "0"},
		{state: "retry_pending", value: "0"},
		{state: "dlq", value: "0"},
		{state: "completed", value: "0"},
		{state: "discarded", value: "0"},
	} {
		if !hasMetricLineWithLabels(body, "rivetmq_queue_tasks", expected.value, append(labels, `state="`+expected.state+`"`)...) {
			t.Fatalf("实际partition状态读取未导出 %s=%s：%s", expected.state, expected.value, body)
		}
	}
	if got := len(f.runtime.dataReadSlots); got != 0 || f.runtime.dataReadBytes.Load() != 0 {
		t.Fatalf("只读采集返回后未释放真实node预算：slots=%d bytes=%d", got, f.runtime.dataReadBytes.Load())
	}
}

func TestObservedReadyHeadAgeResetsOnNewHeadOrTerm(t *testing.T) {
	start := time.Now()
	first := observedTaskCounts{observedAt: start, firstSeen: start, readyKnown: true, readyHead: queue.Position{Index: 8}, runID: [16]byte{1}, term: 3}
	next := first
	next.observedAt = start.Add(2 * time.Second)
	next.firstSeen = next.observedAt
	if got := next.withPrevious(first); got.observedAt.Sub(got.firstSeen) != 2*time.Second {
		t.Fatalf("同一队首应累加连续观测时间: %+v", got)
	}
	for _, changed := range []observedTaskCounts{
		{observedAt: next.observedAt, firstSeen: next.observedAt, readyKnown: true, readyHead: queue.Position{Index: 9}, runID: first.runID, term: first.term},
		{observedAt: next.observedAt, firstSeen: next.observedAt, readyKnown: true, readyHead: first.readyHead, runID: first.runID, term: 4},
		{observedAt: next.observedAt, firstSeen: next.observedAt, readyKnown: true, readyHead: first.readyHead, runID: [16]byte{2}, term: first.term},
	} {
		if got := changed.withPrevious(first); !got.firstSeen.Equal(changed.observedAt) {
			t.Fatalf("队首、任期或运行代次变化时应重新计时: %+v", got)
		}
	}
}

func TestPublicOperationSpanRecordsFixedRejectedResultAndLatency(t *testing.T) {
	recorder, err := telemetry.New(telemetry.Options{
		Identity: telemetry.Identity{ClusterUID: "cluster", NodeUID: "node", Component: "broker", Environment: "test"},
		Writer:   io.Discard,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := recorder.Close(ctx); err != nil {
			t.Errorf("关闭telemetry recorder: %v", err)
		}
	})
	if !recorder.RegisterScope("queue", "partition") {
		t.Fatal("无法登记测试scope")
	}
	observer := publicOperationObserver{recorder: recorder}
	_, span := observer.StartOperation(context.Background(), partition.ObservePublish, logcodec.Scope{QueueUID: "queue", PartitionUID: "partition"})
	if span == nil {
		t.Fatal("固定publish operation span未创建")
	}
	span.End(partition.ObserveRejected, queue.Position{Index: 12, Ordinal: 1}, 3)
	deadline := time.Now().Add(time.Second)
	var body string
	for time.Now().Before(deadline) {
		response := httptest.NewRecorder()
		recorder.MetricsHandler().ServeHTTP(response, httptest.NewRequest("GET", "/metrics", nil))
		body = response.Body.String()
		if hasMetricLineWithLabels(body, "rivetmq_operation_total", "1", `operation="publish"`, `result="rejected"`) &&
			hasMetricLineWithLabels(body, "rivetmq_operation_duration_seconds_count", "1", `operation="publish"`) {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("operation span没有记录固定rejected结果与耗时：%s", body)
}

func TestBatchRejectedApplyEventMapsToRaftApplyRejected(t *testing.T) {
	recorder, err := telemetry.New(telemetry.Options{
		Identity: telemetry.Identity{ClusterUID: "cluster", NodeUID: "node", Component: "broker", Environment: "test"},
		Writer:   io.Discard,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := recorder.Close(ctx); err != nil {
			t.Errorf("关闭telemetry recorder: %v", err)
		}
	})
	if !recorder.RegisterScope("queue", "partition") {
		t.Fatal("无法登记测试scope")
	}
	sink := publicPartitionEventSink{recorder: recorder}
	sink.Emit(partition.Event{
		Kind: "APPLY", QueueUID: "queue", PartitionUID: "partition", Code: string(queue.CmdPublishBatch),
		Result: partition.ObserveRejected, Position: queue.Position{Index: 9}, Duration: time.Millisecond,
	})
	deadline := time.Now().Add(time.Second)
	var body string
	for time.Now().Before(deadline) {
		response := httptest.NewRecorder()
		recorder.MetricsHandler().ServeHTTP(response, httptest.NewRequest("GET", "/metrics", nil))
		body = response.Body.String()
		if hasMetricLineWithLabels(body, "rivetmq_operation_total", "1", `operation="raft_apply"`, `result="rejected"`) {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("batch apply拒绝结果被命令kind伪装为成功：%s", body)
}

func TestStorageStageAlwaysRecordsMetricsButOnlyLogsSlowSamples(t *testing.T) {
	var logs bytes.Buffer
	recorder, err := telemetry.New(telemetry.Options{
		Identity: telemetry.Identity{ClusterUID: "cluster", NodeUID: "node", Component: "broker", Environment: "test"},
		Writer:   &logs,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer recorder.Close(context.Background())
	sink := publicPartitionEventSink{recorder: recorder}
	for _, duration := range []time.Duration{49 * time.Millisecond, 50 * time.Millisecond} {
		sink.Emit(partition.Event{Kind: "STORAGE_STAGE", QueueUID: "queue", PartitionUID: "partition", Stage: partition.StageWALSync, Duration: duration})
	}
	sink.Emit(partition.Event{Kind: "STORAGE_FAILURE", QueueUID: "queue", PartitionUID: "partition", Failure: partition.FailureWALSync})
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := recorder.Close(ctx); err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(logs.String()), "\n")
	if len(lines) != 2 || !strings.Contains(lines[0], `"signal":"storage_stage"`) ||
		!strings.Contains(lines[0], `"duration_ns":50000000`) || !strings.Contains(lines[0], `"result":"accepted"`) ||
		!strings.Contains(lines[1], `"signal":"storage_failure"`) || !strings.Contains(lines[1], `"result":"failed"`) {
		t.Fatalf("日志应只保留慢阶段和真实故障: %s", logs.String())
	}
	response := httptest.NewRecorder()
	recorder.MetricsHandler().ServeHTTP(response, httptest.NewRequest("GET", "/metrics", nil))
	body := response.Body.String()
	if !hasMetricLineWithLabels(body, "rivetmq_storage_stage_duration_seconds_count", "2", `stage="wal_sync"`) ||
		!hasMetricLineWithLabels(body, "rivetmq_storage_failure_total", "1", `kind="wal_sync"`) {
		t.Fatalf("快慢样本及真实故障都必须保留指标: %s", body)
	}
}

func hasMetricLine(body, name, label, value string) bool {
	for _, line := range strings.Split(body, "\n") {
		if !strings.HasPrefix(line, name) || !strings.HasSuffix(line, " "+value) || label != "" && !strings.Contains(line, label) {
			continue
		}
		return true
	}
	return false
}

func hasMetricLineWithLabels(body, name, value string, labels ...string) bool {
	for _, line := range strings.Split(body, "\n") {
		if !strings.HasPrefix(line, name) || !strings.HasSuffix(line, " "+value) {
			continue
		}
		matched := true
		for _, label := range labels {
			if !strings.Contains(line, label) {
				matched = false
				break
			}
		}
		if matched {
			return true
		}
	}
	return false
}

func TestPublicPartitionEventSinkDoesNotWaitForWriter(t *testing.T) {
	writer := &blockedObservationWriter{started: make(chan struct{}), release: make(chan struct{})}
	recorder, err := telemetry.New(telemetry.Options{
		Identity:      telemetry.Identity{ClusterUID: "cluster", NodeUID: "node", Component: "broker", Environment: "test"},
		QueueCapacity: 1,
		Writer:        writer,
	})
	if err != nil {
		t.Fatal(err)
	}
	closed := false
	defer func() {
		if !closed {
			close(writer.release)
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			_ = recorder.Close(ctx)
		}
	}()

	sink := publicPartitionEventSink{recorder: recorder}
	event := partition.Event{Kind: "APPLY", QueueUID: "queue", PartitionUID: "partition", Code: string(queue.CodeApplied)}
	sink.Emit(event)
	select {
	case <-writer.started:
	case <-time.After(time.Second):
		t.Fatal("遥测worker未进入阻塞Writer")
	}
	start := time.Now()
	sink.Emit(event) // 阻塞Writer期间仍可放入一个有界事件。
	sink.Emit(event) // 队列已满，必须丢弃而不能等待。
	if elapsed := time.Since(start); elapsed > 50*time.Millisecond {
		t.Fatalf("分区事件sink被阻塞Writer拖慢: %s", elapsed)
	}

	response := httptest.NewRecorder()
	recorder.MetricsHandler().ServeHTTP(response, httptest.NewRequest("GET", "/metrics", nil))
	if response.Code != 200 || !hasMetricLine(response.Body.String(), "rivetmq_telemetry_dropped_total", `signal="event"`, "1") {
		t.Fatalf("满队列应增加固定event丢弃指标，状态=%d body=%s", response.Code, response.Body.String())
	}

	close(writer.release)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := recorder.Close(ctx); err != nil {
		t.Fatal(err)
	}
	closed = true
}

func TestBrokerACKAppliesWhileObservationWriterIsBlocked(t *testing.T) {
	writer := &blockedObservationWriter{started: make(chan struct{}), release: make(chan struct{})}
	f := newPublicRuntimeFixtureWithObservation(t, &ObservationOptions{Environment: "test", QueueCapacity: 1, SampleRatio: 1, Writer: writer})
	t.Cleanup(func() {
		close(writer.release)
	})

	target := createPublicTestQueue(t, f)
	client, _, baseCtx := f.clientClient(t)
	callCtx, cancel := context.WithTimeout(baseCtx, 8*time.Second)
	defer cancel()
	publish := func(messageID string) *apiv1.OperationResult {
		t.Helper()
		response, callErr := client.Publish(callCtx, &apiv1.PublishRequest{
			Target:   &target,
			Envelope: &apiv1.MessageEnvelope{MessageId: messageID, Body: []byte(messageID), ProducedAt: time.Now().UTC().Format(time.RFC3339Nano)},
		})
		if callErr != nil || response.GetResult() == nil || response.GetResult().GetCode() != apiv1.ResultCode_RESULT_CODE_APPLIED {
			t.Fatalf("准备观测阻塞用任务失败：response=%+v err=%v", response, callErr)
		}
		return response.GetResult()
	}
	first := publish("blocked-writer-first")
	select {
	case <-writer.started:
	case <-callCtx.Done():
		t.Fatalf("分区apply没有进入真实阻塞Writer：%v", callCtx.Err())
	}
	second := publish("blocked-writer-second") // 阻塞的第一条导出仍在运行，这条占满有界队列。
	claim, err := client.Claim(callCtx, &apiv1.ClaimRequest{Target: &target, MaxMessages: 2, MaxResponseBytes: 1 << 20})
	if err != nil || len(claim.GetDeliveries()) != 2 {
		t.Fatalf("Writer阻塞期间Claim未完成：response=%+v err=%v", claim, err)
	}
	var ackEntry *apiv1.Delivery
	var secondClaimed bool
	for _, delivery := range claim.GetDeliveries() {
		if delivery.GetEntryId().GetPosition().GetIndex() == first.GetEntryId().GetPosition().GetIndex() {
			ackEntry = delivery
		}
		if delivery.GetEntryId().GetPosition().GetIndex() == second.GetEntryId().GetPosition().GetIndex() {
			secondClaimed = true
		}
	}
	if ackEntry == nil || !secondClaimed {
		t.Fatalf("Claim未返回第一条真实任务：%+v", claim.GetDeliveries())
	}
	response, err := client.ACK(callCtx, &apiv1.ACKRequest{
		Target: &target, EntryId: ackEntry.GetEntryId(), Generation: ackEntry.GetGeneration(), RawToken: ackEntry.GetRawToken(),
	})
	if err != nil || response.GetResult() == nil || response.GetResult().GetCode() != apiv1.ResultCode_RESULT_CODE_APPLIED {
		t.Fatalf("真实Broker ACK被遥测Writer阻塞或未应用：response=%+v err=%v", response, err)
	}
}

func TestBrokerACKAppliesWhileOTLPCollectorResponseIsBlocked(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, io.LimitReader(r.Body, 1<<20))
		select {
		case <-started:
		default:
			close(started)
		}
		select {
		case <-release:
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, "{}")
		case <-r.Context().Done():
		}
	}))
	t.Cleanup(collector.Close)
	writer := &blockedObservationWriter{started: make(chan struct{}), release: make(chan struct{})}
	f := newPublicRuntimeFixtureWithObservation(t, &ObservationOptions{
		Environment: "test", OTLPHTTPEndpoint: collector.URL, QueueCapacity: 1, SampleRatio: 1, Writer: writer,
	})
	t.Cleanup(func() {
		releaseOnce.Do(func() { close(release) })
		close(writer.release)
	})

	target := createPublicTestQueue(t, f)
	client, _, baseCtx := f.clientClient(t)
	callCtx, cancel := context.WithTimeout(baseCtx, 8*time.Second)
	defer cancel()
	publish := func(messageID string) *apiv1.OperationResult {
		t.Helper()
		response, callErr := client.Publish(callCtx, &apiv1.PublishRequest{
			Target: &target, Envelope: &apiv1.MessageEnvelope{MessageId: messageID, Body: []byte(messageID), ProducedAt: time.Now().UTC().Format(time.RFC3339Nano)},
		})
		if callErr != nil || response.GetResult() == nil || response.GetResult().GetCode() != apiv1.ResultCode_RESULT_CODE_APPLIED {
			t.Fatalf("准备OTLP阻塞用任务失败：response=%+v err=%v", response, callErr)
		}
		return response.GetResult()
	}
	first := publish("blocked-otlp-first")
	select {
	case <-started:
	case <-callCtx.Done():
		t.Fatalf("OTLP exporter未进入真实HTTP response阻塞：%v", callCtx.Err())
	}
	second := publish("blocked-otlp-second")
	claim, err := client.Claim(callCtx, &apiv1.ClaimRequest{Target: &target, MaxMessages: 2, MaxResponseBytes: 1 << 20})
	if err != nil || len(claim.GetDeliveries()) != 2 {
		t.Fatalf("Collector阻塞期间Claim未完成：response=%+v err=%v", claim, err)
	}
	var ackEntry *apiv1.Delivery
	var secondClaimed bool
	for _, delivery := range claim.GetDeliveries() {
		if delivery.GetEntryId().GetPosition().GetIndex() == first.GetEntryId().GetPosition().GetIndex() {
			ackEntry = delivery
		}
		if delivery.GetEntryId().GetPosition().GetIndex() == second.GetEntryId().GetPosition().GetIndex() {
			secondClaimed = true
		}
	}
	if ackEntry == nil || !secondClaimed {
		t.Fatalf("Collector阻塞期间Claim未返回两条真实任务：%+v", claim.GetDeliveries())
	}
	response, err := client.ACK(callCtx, &apiv1.ACKRequest{
		Target: &target, EntryId: ackEntry.GetEntryId(), Generation: ackEntry.GetGeneration(), RawToken: ackEntry.GetRawToken(),
	})
	if err != nil || response.GetResult() == nil || response.GetResult().GetCode() != apiv1.ResultCode_RESULT_CODE_APPLIED {
		t.Fatalf("OTLP HTTP response阻塞期间真实Broker ACK未应用：response=%+v err=%v", response, err)
	}
	releaseOnce.Do(func() { close(release) })
}

func TestPublicTraceparentBecomesProposalSpanParent(t *testing.T) {
	type exportedSpan struct {
		TraceID      string `json:"traceId"`
		SpanID       string `json:"spanId"`
		ParentSpanID string `json:"parentSpanId"`
		Name         string `json:"name"`
		Kind         int    `json:"kind"`
	}
	type exportedRequest struct {
		ResourceSpans []struct {
			ScopeSpans []struct {
				Spans []exportedSpan `json:"spans"`
			} `json:"scopeSpans"`
		} `json:"resourceSpans"`
	}
	exported := make(chan []exportedSpan, 8)
	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var payload exportedRequest
		if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&payload); err == nil {
			var spans []exportedSpan
			for _, resource := range payload.ResourceSpans {
				for _, scope := range resource.ScopeSpans {
					spans = append(spans, scope.Spans...)
				}
			}
			select {
			case exported <- spans:
			default:
			}
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, "{}")
	}))
	t.Cleanup(collector.Close)
	f := newPublicRuntimeFixtureWithObservation(t, &ObservationOptions{
		Environment: "test", OTLPHTTPEndpoint: collector.URL, QueueCapacity: 16, SampleRatio: 1,
	})
	target := createPublicTestQueue(t, f)
	client, _, baseCtx := f.clientClient(t)
	ctx, cancel := context.WithTimeout(baseCtx, 8*time.Second)
	defer cancel()
	const traceID = "4bf92f3577b34da6a3ce929d0e0e4736"
	const remoteParentID = "00f067aa0ba902b7"
	ctx = metadata.AppendToOutgoingContext(ctx, "traceparent", "00-"+traceID+"-"+remoteParentID+"-01")
	response, err := client.Publish(ctx, &apiv1.PublishRequest{
		Target:   &target,
		Envelope: &apiv1.MessageEnvelope{MessageId: "traceparent-propagation", Body: []byte("safe"), ProducedAt: time.Now().UTC().Format(time.RFC3339Nano)},
	})
	if err != nil || response.GetResult() == nil || response.GetResult().GetCode() != apiv1.ResultCode_RESULT_CODE_APPLIED {
		t.Fatalf("带W3C traceparent的真实公共Publish失败：response=%+v err=%v", response, err)
	}
	deadline := time.NewTimer(6 * time.Second)
	defer deadline.Stop()
	var spans []exportedSpan
	for {
		select {
		case batch := <-exported:
			spans = append(spans, batch...)
			var serverSpan *exportedSpan
			for i := range spans {
				if spans[i].TraceID == traceID && spans[i].Kind == 2 {
					serverSpan = &spans[i]
					break
				}
			}
			if serverSpan == nil || serverSpan.ParentSpanID != remoteParentID {
				continue
			}
			for i := range spans {
				candidate := &spans[i]
				if candidate.TraceID == traceID && candidate.Name == "publish" && candidate.Kind == 1 && candidate.ParentSpanID == serverSpan.SpanID {
					return
				}
			}
		case <-deadline.C:
			t.Fatalf("W3C上下文未形成API server→proposal父子trace关系，已导出=%+v", spans)
		case <-ctx.Done():
			t.Fatalf("等待OTLP span时公共调用context结束：%v", ctx.Err())
		}
	}
}
