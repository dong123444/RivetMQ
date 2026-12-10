package node

import (
	"context"
	"errors"
	"io"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"testing"
	"time"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"github.com/dong123444/RivetMQ/internal/storage"
)

func TestPublicPhysicalSamplingDoesNotBlockACKScrapeAndCloseJoins(t *testing.T) {
	f := newPublicRuntimeFixtureWithObservation(t, &ObservationOptions{Environment: "test", Writer: io.Discard})
	target := createPublicTestQueue(t, f)
	client, _, clientCtx := f.clientClient(t)
	callCtx, cancelCall := context.WithTimeout(clientCtx, 8*time.Second)
	defer cancelCall()
	published, err := client.Publish(callCtx, &apiv1.PublishRequest{
		Target:   &target,
		Envelope: &apiv1.MessageEnvelope{MessageId: "physical-observation-ack", Body: []byte("payload"), ProducedAt: time.Now().UTC().Format(time.RFC3339Nano)},
	})
	if err != nil || published == nil || published.GetResult() == nil || published.GetResult().GetCode() != apiv1.ResultCode_RESULT_CODE_APPLIED {
		t.Fatalf("准备真实任务失败: response-present=%v err=%v", published != nil, err)
	}
	claimed, err := client.Claim(callCtx, &apiv1.ClaimRequest{Target: &target, MaxMessages: 1, MaxResponseBytes: 1 << 20})
	if err != nil || claimed == nil || len(claimed.GetDeliveries()) != 1 {
		deliveryCount := 0
		if claimed != nil {
			deliveryCount = len(claimed.GetDeliveries())
		}
		t.Fatalf("准备真实租约失败: deliveries=%d err=%v", deliveryCount, err)
	}
	delivery := claimed.GetDeliveries()[0]

	observer := f.runtime.observer
	if observer == nil || observer.recorder == nil {
		t.Fatal("测试fixture没有启动公共观测worker")
	}
	stopPublicObserver(t, observer)
	entered := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseScan := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(releaseScan)
	progressCtx := storage.WithPhysicalUsageProgress(f.runtime.ctx, func(stage string) error {
		if stage == "scan-started" {
			select {
			case <-entered:
			default:
				close(entered)
			}
			<-release
		}
		return nil
	})
	observer.ctx, observer.cancel = context.WithCancel(progressCtx)
	observer.done = make(chan struct{})
	go observer.run(f.runtime)

	select {
	case <-entered:
	case <-callCtx.Done():
		t.Fatalf("物理采样未进入受控屏障: %v", callCtx.Err())
	case <-time.After(5 * time.Second):
		t.Fatal("物理采样未在限定时间内进入受控屏障")
	}

	ackDone := make(chan error, 1)
	go func() {
		response, ackErr := client.ACK(callCtx, &apiv1.ACKRequest{
			Target: &target, EntryId: delivery.GetEntryId(), Generation: delivery.GetGeneration(), RawToken: delivery.GetRawToken(),
		})
		if ackErr == nil && (response == nil || response.GetResult() == nil || response.GetResult().GetCode() != apiv1.ResultCode_RESULT_CODE_APPLIED) {
			ackErr = errors.New("真实ACK未返回APPLIED")
		}
		ackDone <- ackErr
	}()
	select {
	case ackErr := <-ackDone:
		if ackErr != nil {
			t.Fatalf("物理采样阻塞期间真实TLS ACK失败: %v", ackErr)
		}
	case <-callCtx.Done():
		t.Fatalf("物理采样阻塞了真实TLS ACK: %v", callCtx.Err())
	case <-time.After(2 * time.Second):
		t.Fatal("物理采样阻塞期间真实TLS ACK超过2秒")
	}

	scrapeDone := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		response := httptest.NewRecorder()
		observer.recorder.MetricsHandler().ServeHTTP(response, httptest.NewRequest("GET", "/metrics", nil))
		scrapeDone <- response
	}()
	select {
	case response := <-scrapeDone:
		if response.Code != 200 {
			t.Fatalf("采样阻塞期间scrape状态=%d", response.Code)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("采样阻塞期间scrape等待了后台采集")
	}

	closeCtx, cancelClose := context.WithTimeout(context.Background(), 50*time.Millisecond)
	closeErr := f.runtime.closePublicObservation(closeCtx)
	cancelClose()
	if !errors.Is(closeErr, context.DeadlineExceeded) {
		t.Fatalf("采样仍阻塞时Close应超时并保留join状态，得到: %v", closeErr)
	}
	select {
	case <-observer.done:
		t.Fatal("Close超时后后台采样worker已提前退出")
	default:
	}

	releaseScan()
	joinCtx, cancelJoin := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancelJoin()
	select {
	case <-observer.done:
	case <-joinCtx.Done():
		t.Fatalf("释放采样屏障后worker未真实退出: %v", joinCtx.Err())
	}
	if err := f.runtime.Close(joinCtx); err != nil {
		t.Fatalf("worker真实退出后Runtime Close仍失败: %v", err)
	}
}

func TestPublicNodeStatusServesOnlyFreshMatchingDiskCache(t *testing.T) {
	f := newPublicRuntimeFixtureWithObservation(t, &ObservationOptions{Environment: "test", Writer: io.Discard})
	observer := f.runtime.observer
	if observer == nil || observer.recorder == nil {
		t.Fatal("测试fixture没有启动公共观测worker")
	}
	stopPublicObserver(t, observer)
	client, _, adminCtx := f.adminClient(t)

	observer.mu.Lock()
	observer.diskFree = storage.UsageValue{Bytes: 777, Known: true}
	observer.diskObservedAt = time.Now()
	observer.diskSource = f.options.DataDir
	observer.mu.Unlock()
	response, err := client.GetNodeStatus(adminCtx, &apiv1.GetNodeStatusRequest{ClusterUid: string(f.options.ClusterUID)})
	if err != nil || !response.GetDiskFreeBytesKnown() || response.GetDiskFreeBytes() != 777 {
		t.Fatalf("TLS GetNodeStatus没有直接返回匹配的缓存值: known=%v bytes=%d err=%v", response.GetDiskFreeBytesKnown(), response.GetDiskFreeBytes(), err)
	}

	for _, test := range []struct {
		name       string
		source     string
		observedAt time.Time
	}{
		{name: "source不匹配", source: filepath.Join(f.options.DataDir, "other-source"), observedAt: time.Now()},
		{name: "正好到期", source: f.options.DataDir, observedAt: time.Now().Add(-publicPhysicalUsageTTL)},
		{name: "未来观测时间", source: f.options.DataDir, observedAt: time.Now().Add(time.Second)},
	} {
		t.Run(test.name, func(t *testing.T) {
			observer.mu.Lock()
			observer.diskFree = storage.UsageValue{Bytes: 999, Known: true}
			observer.diskObservedAt = test.observedAt
			observer.diskSource = test.source
			observer.mu.Unlock()
			result, callErr := client.GetNodeStatus(adminCtx, &apiv1.GetNodeStatusRequest{ClusterUid: string(f.options.ClusterUID)})
			if callErr != nil {
				t.Fatalf("TLS GetNodeStatus失败: %v", callErr)
			}
			if result.GetDiskFreeBytesKnown() || result.GetDiskFreeBytes() != 0 {
				t.Fatalf("不匹配或过期的缓存必须返回unknown: known=%v bytes=%d", result.GetDiskFreeBytesKnown(), result.GetDiskFreeBytes())
			}
		})
	}
}

func stopPublicObserver(t *testing.T, observer *publicObserver) {
	t.Helper()
	observer.cancel()
	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	select {
	case <-observer.done:
	case <-timer.C:
		t.Fatal("等待公共观测worker退出超时")
	}
}
