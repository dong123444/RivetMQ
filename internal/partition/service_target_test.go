package partition

import (
	"context"
	"errors"
	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/storage"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/queue"
)

// 相同物理placement从CREATING变为ACTIVE后，完整摘要变化必须来自受信Meta观察。
func TestTrustedDataTargetUpdateUsesMetaOrderAndRejectsStaleProjection(t *testing.T) {
	id := runnerIdentity([]uint64{1}, 1)
	active := capabilityWALInput(id).Target
	creating := active
	creating.PlacementDigest[0]++
	gate, session := partitionGateFixture(t, active, meta.AuthorityData)
	ctx, r := openPartitionServiceRunner(t, id, creating, gate, nil, nil)
	if _, err := r.ProposeAuthorized(ctx, session, runnerPublish()); err == nil {
		t.Fatal("创建态摘要可冒用ACTIVE授权")
	}
	updater, ok := any(r).(interface {
		UpdateDataTarget(context.Context, queue.ServiceTarget, uint64) error
	})
	if !ok {
		t.Fatal("缺少受信Meta目标更新入口")
	}
	if err := updater.UpdateDataTarget(ctx, active, 20); err != nil {
		t.Fatal("完整受信目标无法替换创建态绑定", err)
	}
	proposal, err := r.ProposeAuthorized(ctx, session, runnerPublish())
	if err != nil {
		t.Fatal("真实ACTIVE目标仍被初始摘要卡住", err)
	}
	select {
	case out := <-proposal.Done:
		if out.Err != nil || out.Result.Code != queue.CodeApplied {
			t.Fatal(out)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	for _, at := range []uint64{19, 20} {
		if err := updater.UpdateDataTarget(ctx, creating, at); err == nil {
			t.Fatal("旧或同Meta位置冲突观察回退目标", at)
		}
	}
	wrong := active
	wrong.OwnerGroupUID = "foreign"
	if err := updater.UpdateDataTarget(ctx, wrong, 21); err == nil {
		t.Fatal("目标更新跨越真实Data组scope")
	}
	wrong = active
	wrong.MetaGroupUID = "foreign"
	if err := updater.UpdateDataTarget(ctx, wrong, 21); err == nil {
		t.Fatal("目标更新更换Meta权威域")
	}
	if err := updater.UpdateDataTarget(ctx, active, 22); err != nil {
		t.Fatal("相同当前目标不能刷新Meta观察水位", err)
	}
}

func TestTrustedDataTargetUpdateRechecksBlockedBodyRelease(t *testing.T) {
	for _, change := range []bool{false, true} {
		name := "same-target-refresh"
		if change {
			name = "changed-target"
		}
		t.Run(name, func(t *testing.T) {
			id := runnerIdentity([]uint64{1}, 1)
			target := capabilityWALInput(id).Target
			gate, session := partitionGateFixture(t, target, meta.AuthorityData)
			entered, release := make(chan struct{}), make(chan struct{})
			var once sync.Once
			unblock := func() { once.Do(func() { close(release) }) }
			defer unblock()
			var calls atomic.Int32
			ctx, r := openPartitionServiceRunner(t, id, target, gate, nil, nil, func(point storage.Point) error {
				if point == "after_service_execution_observation" && calls.Add(1) == 2 {
					close(entered)
					<-release
				}
				return nil
			})
			type result struct {
				body []byte
				err  error
			}
			done := make(chan result, 1)
			go func() {
				body, err := r.ReadBodyAuthorized(ctx, session, queue.EntryID{PartitionUID: "p", Position: queue.Position{Index: 4}})
				done <- result{body, err}
			}()
			select {
			case <-entered:
			case got := <-done:
				t.Fatal("未到实际正文释放边界", got.err)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			next := target
			if change {
				next.PlacementDigest[0]++
			}
			progress, stop := context.WithTimeout(ctx, 300*time.Millisecond)
			defer stop()
			if err := r.UpdateDataTarget(progress, next, 20); err != nil {
				t.Fatal("原生读取阻塞目标更新owner", err)
			}
			unblock()
			select {
			case got := <-done:
				if change {
					if !errors.Is(got.err, auth.ErrAuthorityUnavailable) || len(got.body) != 0 {
						t.Fatal("目标变化后释放旧正文", got.err, len(got.body))
					}
				} else if got.err != nil || len(got.body) == 0 {
					t.Fatal("相同目标刷新误伤合法在途读取", got.err)
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if !r.Status().Enabled {
				t.Fatal("目标变化正常拒绝导致Raft停用")
			}
		})
	}
}
