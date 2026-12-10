package node

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/meta"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestManagementAuthorityRefreshWaitsForInFlightConfirmation(t *testing.T) {
	var armed atomic.Bool
	var blocked atomic.Bool
	entered, release := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	previous := securityTestHooks.AfterGateInstallBeforeAck
	securityTestHooks.AfterGateInstallBeforeAck = func(uint64, [32]byte) {
		if armed.Load() && blocked.CompareAndSwap(false, true) {
			close(entered)
			<-release
		}
	}
	// Runtime先关闭，最后才恢复全局测试钩子；避免与后台刷新读取钩子竞态。
	t.Cleanup(func() { securityTestHooks.AfterGateInstallBeforeAck = previous })
	f := newPublicRuntimeFixture(t)
	defer unblock()
	armed.Store(true)
	first, second := make(chan error, 1), make(chan error, 1)
	ctx, cancel := context.WithTimeout(f.ctx, 5*time.Second)
	defer cancel()
	go func() { first <- f.runtime.refreshAuthorityWithSlot(ctx) }()
	select {
	case <-entered:
	case err := <-first:
		t.Fatal("未进入实际proof确认窗口", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	go func() { second <- f.runtime.refreshAuthorityWithSlot(ctx) }()
	select {
	case err := <-second:
		t.Fatal("前一证明尚未确认便完成后续刷新", err)
	case <-time.After(150 * time.Millisecond):
	}
	cancelled, stopWait := context.WithCancel(ctx)
	stopWait()
	if err := f.runtime.refreshAuthorityWithSlot(cancelled); !errors.Is(err, context.Canceled) {
		t.Fatal("取消的等待者未沿原预算退出", err)
	}
	if len(f.runtime.managementProofSlot) != 1 {
		t.Fatal("取消等待者释放了真实在途证明槽")
	}
	unblock()
	for _, done := range []chan error{first, second} {
		select {
		case err := <-done:
			if err != nil {
				t.Fatal("串行刷新未完成", err)
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
}

func TestRuntimePublicAuthorityUsesRemainIndependent(t *testing.T) {
	for _, closed := range []meta.AuthorityUse{meta.AuthorityManagement, meta.AuthorityData} {
		t.Run(map[meta.AuthorityUse]string{meta.AuthorityManagement: "management-closed", meta.AuthorityData: "data-closed"}[closed], func(t *testing.T) {
			f := newPublicRuntimeFixture(t)
			authenticator, ok := any(f.runtime).(interface {
				AuthenticateAPIKeyForUse(string, meta.AuthorityUse) (auth.Session, error)
			})
			if !ok {
				t.Fatal("公开认证缺少服务端选定用途入口")
			}
			target := createPublicTestQueue(t, f)
			for {
				if f.runtime.dataAuthorityInstalled.Load() {
					if _, err := authenticator.AuthenticateAPIKeyForUse(f.apiKey, meta.AuthorityData); err == nil {
						break
					}
				}
				select {
				case <-f.ctx.Done():
					t.Fatal("自动DATA资格未收敛", f.ctx.Err())
				case <-time.After(25 * time.Millisecond):
				}
			}
			f.runtime.serviceDataPausedForTest.Store(true)
			gate := f.runtime.authGate.Load()
			if closed == meta.AuthorityData {
				gate = f.runtime.dataGate.Load()
			}
			if err := gate.CloseAdmission(f.ctx); err != nil {
				t.Fatal(err)
			}
			if closed == meta.AuthorityManagement {
				f.runtime.authInstalled.Store(false)
			} else {
				f.runtime.dataAuthorityInstalled.Store(false)
			}
			if _, err := authenticator.AuthenticateAPIKeyForUse(f.apiKey, 255); err == nil {
				t.Fatal("未知用途获得认证")
			}
			client, _, ctx := f.clientClient(t)
			admin, _, adminCtx := f.adminClient(t)
			if closed == meta.AuthorityData {
				if _, err := client.Publish(ctx, &apiv1.PublishRequest{Target: &target}); status.Code(err) != codes.Unavailable {
					t.Fatalf("DATA未就绪误分类: %v", err)
				}
				description, err := admin.DescribeQueue(adminCtx, &apiv1.DescribeQueueRequest{ClusterUid: target.ClusterUid, QueueUid: target.QueueUid})
				if err != nil || len(description.GetPartitions()) != 1 {
					t.Fatal("DATA关闭使管理元数据不可读", err)
				}
				if description.GetPartitions()[0].GetLeaderHint() != nil {
					t.Fatal("管理查询伪造DATA可服务地址")
				}
				summary, err := admin.GetPartitionStatus(adminCtx, &apiv1.GetPartitionStatusRequest{Target: &target, Consistency: apiv1.Consistency_CONSISTENCY_LINEARIZABLE})
				if err != nil || summary.GetStatus() == nil || !summary.GetStatus().GetAvailableCountKnown() {
					t.Fatal("管理摘要依赖DATA门禁", err)
				}
				return
			}
			if _, err := admin.DescribeCluster(adminCtx, &apiv1.DescribeClusterRequest{ClusterUid: target.ClusterUid}); status.Code(err) != codes.Unavailable {
				t.Fatalf("MANAGEMENT未就绪误分类: %v", err)
			}
			published, err := client.Publish(ctx, &apiv1.PublishRequest{Target: &target, Envelope: &apiv1.MessageEnvelope{MessageId: "independent-data", Body: []byte("real-body"), ProducedAt: time.Now().UTC().Format(time.RFC3339Nano)}})
			if err != nil || published.GetResult().GetCode() != apiv1.ResultCode_RESULT_CODE_APPLIED {
				t.Fatal("管理关闭阻断DATA发布", err, published)
			}
			task, err := admin.GetTask(adminCtx, &apiv1.GetTaskRequest{Target: &target, EntryId: published.GetResult().GetEntryId(), Consistency: apiv1.Consistency_CONSISTENCY_LINEARIZABLE})
			if err != nil || task.GetTask() == nil {
				t.Fatal("管理关闭阻断Admin服务中的DATA读取", err)
			}
			claimed, err := client.Claim(ctx, &apiv1.ClaimRequest{Target: &target, MaxMessages: 1, MaxResponseBytes: 1 << 20})
			if err != nil || len(claimed.GetDeliveries()) != 1 || string(claimed.GetDeliveries()[0].GetEnvelope().GetBody()) != "real-body" {
				t.Fatal("管理关闭阻断DATA领取/正文释放", err)
			}
			delivery := claimed.GetDeliveries()[0]
			acked, err := client.ACK(ctx, &apiv1.ACKRequest{Target: &target, EntryId: delivery.GetEntryId(), Generation: delivery.GetGeneration(), RawToken: delivery.GetRawToken()})
			if err != nil || acked.GetResult().GetCode() != apiv1.ResultCode_RESULT_CODE_APPLIED {
				t.Fatal("管理关闭阻断DATA确认", err, acked)
			}
		})
	}
}
