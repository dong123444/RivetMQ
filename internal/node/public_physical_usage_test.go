package node

import (
	"context"
	"io"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"github.com/dong123444/RivetMQ/internal/partition"
	"github.com/dong123444/RivetMQ/telemetry"
)

func TestPublicObservationCollectsActualPartitionStorageCategories(t *testing.T) {
	f := newNodeDataReadFixture(t)
	group, err := f.runtime.externalGroup(f.scope)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := group.runner.CreateSnapshot(f.ctx, partition.DefaultSnapshotCandidateLimits()); err != nil {
		t.Fatalf("准备真实保留快照失败: %v", err)
	}
	recorder, err := telemetry.New(telemetry.Options{
		Identity: telemetry.Identity{ClusterUID: "cluster", NodeUID: "node", Component: "broker", Environment: "test"}, Writer: io.Discard,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := recorder.Close(ctx); err != nil {
			t.Errorf("关闭存储观测Recorder: %v", err)
		}
	})
	observer := &publicObserver{recorder: recorder, ctx: f.ctx, scopes: make(map[observationScope]struct{})}
	deadline := time.Now().Add(3 * time.Second)
	for {
		if err := observer.collect(f.runtime); err != nil {
			t.Fatal(err)
		}
		response := httptest.NewRecorder()
		recorder.MetricsHandler().ServeHTTP(response, httptest.NewRequest("GET", "/metrics", nil))
		if response.Code != 200 {
			t.Fatalf("采样后的metrics响应状态=%d", response.Code)
		}
		body := response.Body.String()
		labels := []string{`queue_uid="node-data-read-queue"`, `partition_uid="node-data-read-partition"`}
		complete := true
		for _, kind := range []string{"wal", "active_state", "live_body", "snapshot"} {
			if !positivePhysicalMetric(body, "rivetmq_partition_storage_bytes", append(labels, `kind="`+kind+`"`)...) {
				complete = false
			}
		}
		if complete {
			for _, kind := range []string{"referenced_body", "reclaimable"} {
				for _, line := range strings.Split(body, "\n") {
					if strings.HasPrefix(line, "rivetmq_partition_storage_bytes{") && strings.Contains(line, `kind="`+kind+`"`) {
						t.Fatalf("没有全量引用/回收资格证明时不得把%s报成已知: %s", kind, line)
					}
				}
			}
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("真实WAL、当前state/body及保留快照物理字节没有进入独立分类指标:\n%s", body)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestPublicNodeStatusReportsCachedDiskWithNoDataPartitions(t *testing.T) {
	f := newPublicRuntimeFixtureWithObservation(t, &ObservationOptions{Environment: "test", Writer: io.Discard})
	f.runtime.groupsMu.RLock()
	groupCount := len(f.runtime.groups)
	f.runtime.groupsMu.RUnlock()
	if groupCount != 0 {
		t.Fatalf("无Data分区磁盘采样夹具意外已有%d组", groupCount)
	}
	if err := f.runtime.observer.collect(f.runtime); err != nil {
		t.Fatal(err)
	}
	client, _, ctx := f.adminClient(t)
	response, err := client.GetNodeStatus(ctx, &apiv1.GetNodeStatusRequest{ClusterUid: string(f.options.ClusterUID)})
	if err != nil {
		t.Fatalf("真实TLS节点状态读取失败: %v", err)
	}
	if !response.GetDiskFreeBytesKnown() || response.GetDiskFreeBytes() == 0 {
		t.Fatalf("没有Data分区时也必须读取Node DataDir所在卷的有效可用空间缓存: known=%v bytes=%d", response.GetDiskFreeBytesKnown(), response.GetDiskFreeBytes())
	}
	if response.GetStorageBytesKnown() {
		t.Fatal("只采集活动Data子集不能冒称已测得全部Meta、旧derived及staging的Node总存储")
	}
	if response.GetConsistency() != apiv1.Consistency_CONSISTENCY_EVENTUAL || response.GetObservedAt() == "" {
		t.Fatal("本机磁盘缓存必须保持带观测时间的EVENTUAL状态")
	}
}

func positivePhysicalMetric(body, family string, labels ...string) bool {
	for _, line := range strings.Split(body, "\n") {
		if !strings.HasPrefix(line, family+"{") {
			continue
		}
		matches := true
		for _, label := range labels {
			matches = matches && strings.Contains(line, label)
		}
		if !matches {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) == 2 {
			value, err := strconv.ParseFloat(fields[1], 64)
			return err == nil && value > 0
		}
	}
	return false
}
