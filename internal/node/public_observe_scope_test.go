package node

import (
	"context"
	"io"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/telemetry"
)

func TestPublicObservationSkipsScopesOutsideRecorderBudget(t *testing.T) {
	t.Run("异scope已占满预算仍更新Node快照", func(t *testing.T) {
		fixture := newNodeDataReadFixture(t)
		recorder, err := telemetry.New(telemetry.Options{
			Identity:    telemetry.Identity{ClusterUID: "cluster", NodeUID: "node", Component: "broker", Environment: "test"},
			SeriesLimit: 412, Writer: io.Discard,
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			if closeErr := recorder.Close(ctx); closeErr != nil {
				t.Errorf("关闭telemetry recorder: %v", closeErr)
			}
		})
		if recorder.ScopeLimit() != 1 {
			t.Fatalf("SeriesLimit=412应只允许一个分区scope，得到%d", recorder.ScopeLimit())
		}
		if !recorder.RegisterScope("foreign-queue", "foreign-partition") {
			t.Fatal("预登记异scope失败")
		}
		if err = recorder.UpdateSnapshot(telemetry.Snapshot{Node: telemetry.NodeSnapshot{QueryBytes: 7}}); err != nil {
			t.Fatalf("写入初始Node快照失败: %v", err)
		}
		release, reserveErr := fixture.runtime.reserveDataRead()
		if reserveErr != nil {
			t.Fatalf("无法预留真实查询预算: %v", reserveErr)
		}
		defer release()
		observer := &publicObserver{recorder: recorder, scopes: make(map[observationScope]struct{})}
		if err = observer.collect(fixture.runtime); err != nil {
			t.Fatalf("scope预算已满时采集应跳过分区且更新Node快照: %v", err)
		}

		response := httptest.NewRecorder()
		recorder.MetricsHandler().ServeHTTP(response, httptest.NewRequest("GET", "/metrics", nil))
		body := response.Body.String()
		queryBudgetMatches := false
		for _, line := range strings.Split(body, "\n") {
			fields := strings.Fields(line)
			if len(fields) != 2 || !strings.HasPrefix(fields[0], "rivetmq_inflight_bytes{") || !strings.Contains(fields[0], `kind="query"`) {
				continue
			}
			value, parseErr := strconv.ParseFloat(fields[1], 64)
			queryBudgetMatches = parseErr == nil && value == 1048576
		}
		if response.Code != 200 || !queryBudgetMatches {
			t.Fatalf("Node快照未更新真实查询预算: status=%d body=%s", response.Code, body)
		}
		if strings.Contains(body, string(fixture.scope.QueueUID)) || strings.Contains(body, string(fixture.scope.PartitionUID)) {
			t.Fatalf("未登记的分区scope泄漏进metrics: %s", body)
		}
	})

	t.Run("已登记的同scope仍输出真实六态计数", func(t *testing.T) {
		fixture := newNodeDataReadFixture(t)
		recorder, err := telemetry.New(telemetry.Options{
			Identity:    telemetry.Identity{ClusterUID: "cluster", NodeUID: "node", Component: "broker", Environment: "test"},
			SeriesLimit: 412, Writer: io.Discard,
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			if closeErr := recorder.Close(ctx); closeErr != nil {
				t.Errorf("关闭telemetry recorder: %v", closeErr)
			}
		})
		if recorder.ScopeLimit() != 1 || !recorder.RegisterScope(string(fixture.scope.QueueUID), string(fixture.scope.PartitionUID)) {
			t.Fatal("无法将真实fixture scope预登记到单scope预算")
		}
		observer := &publicObserver{recorder: recorder, scopes: make(map[observationScope]struct{})}
		if err = observer.collect(fixture.runtime); err != nil {
			t.Fatalf("同scope采集失败: %v", err)
		}
		response := httptest.NewRecorder()
		recorder.MetricsHandler().ServeHTTP(response, httptest.NewRequest("GET", "/metrics", nil))
		labels := []string{`queue_uid="` + string(fixture.scope.QueueUID) + `"`, `partition_uid="` + string(fixture.scope.PartitionUID) + `"`}
		if response.Code != 200 || !hasMetricLineWithLabels(response.Body.String(), "rivetmq_queue_tasks", "1", append(labels, `state="available"`)...) {
			t.Fatalf("预登记真实scope后未输出任务六态计数: status=%d body=%s", response.Code, response.Body.String())
		}
		for _, state := range []string{"leased", "retry_pending", "dlq", "completed", "discarded"} {
			if !hasMetricLineWithLabels(response.Body.String(), "rivetmq_queue_tasks", "0", append(labels, `state="`+state+`"`)...) {
				t.Fatalf("真实任务计数缺少%s状态: %s", state, response.Body.String())
			}
		}
	})
}
