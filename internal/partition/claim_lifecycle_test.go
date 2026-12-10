package partition

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"github.com/dong123444/RivetMQ/internal/apicontract"
	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/storage"
)

func TestClaimCloseWaitsForRealBlockedCandidateIO(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	entered, release := make(chan struct{}), make(chan struct{})
	var armed atomic.Bool
	r, err := openAuthorizedOwnerFixture(t, Options{DataDir: t.TempDir(), Identity: runnerIdentity([]uint64{1}, 1), ManualTicks: true, Hook: func(point storage.Point) error {
		if armed.Load() && point == claimBeforeCandidatesPoint {
			select {
			case entered <- struct{}{}:
			default:
			}
			<-release
		}
		return nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	closed := false
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
		if !closed {
			closeCtx, closeCancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer closeCancel()
			_ = r.Close(closeCtx)
		}
	}()
	if err := r.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	p, err := proposeFixtureCommand(r, ctx, runnerPublish())
	if err != nil {
		t.Fatal(err)
	}
	if result := <-p.Done; result.Err != nil {
		t.Fatal(result.Err)
	}
	request, err := apicontract.NormalizeClaim(&apiv1.ClaimRequest{Target: &apiv1.QueueTarget{ClusterUid: "c", QueueUid: "q", PartitionUid: "p", PlacementEpoch: 1}, MaxMessages: 1, MaxResponseBytes: 4 << 20})
	if err != nil {
		t.Fatal(err)
	}
	armed.Store(true)
	claimDone := make(chan error, 1)
	go func() { _, claimErr := claimFixture(r, ctx, request); claimDone <- claimErr }()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("Claim 没有到达候选读取 hook")
	}
	closeDone := make(chan error, 1)
	go func() { closeDone <- r.Close(ctx) }()
	select {
	case err := <-closeDone:
		t.Fatalf("Close 在候选 native IO 仍阻塞时提前返回：%v", err)
	case <-time.After(30 * time.Millisecond):
	}
	select {
	case err := <-claimDone:
		t.Fatalf("Claim 在真实候选 IO 退出前提前答复：%v", err)
	case <-time.After(30 * time.Millisecond):
	}
	close(release)
	select {
	case err := <-claimDone:
		if err == nil {
			t.Fatal("关闭中的 Claim 不应成功")
		}
	case <-ctx.Done():
		t.Fatal("Claim 在释放 IO 后没有退出")
	}
	select {
	case err := <-closeDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("Close 未等 owner 退出")
	}
	closed = true
}

func TestClaimBlockedOwnerAndApplyIOWatchdogCloseJoin(t *testing.T) {
	points := []storage.Point{
		claimBeforeCandidatesPoint,
		claimBeforeBodyReadPoint,
		claimBeforeAuthorityViewPoint,
	}
	for _, point := range points {
		t.Run(string(point), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			entered, release := make(chan struct{}), make(chan struct{})
			var armed atomic.Bool
			var fired atomic.Bool
			clock := &testMonoClock{}
			r, err := openAuthorizedOwnerFixture(t, Options{DataDir: t.TempDir(), Identity: runnerIdentity([]uint64{1}, 1), TickInterval: time.Millisecond, ElectionTick: 3, HeartbeatTick: 1, Clock: clock, Hook: func(got storage.Point) error {
				if !armed.Load() || got != point || !fired.CompareAndSwap(false, true) {
					return nil
				}
				close(entered)
				<-release
				return nil
			}})
			if err != nil {
				t.Fatal(err)
			}
			closed := false
			defer func() {
				select {
				case <-release:
				default:
					close(release)
				}
				if !closed {
					closeCtx, closeCancel := context.WithTimeout(context.Background(), 5*time.Second)
					defer closeCancel()
					_ = r.Close(closeCtx)
				}
			}()
			if err := r.Campaign(ctx); err != nil {
				t.Fatal(err)
			}
			proposal, err := proposeFixtureCommand(r, ctx, runnerPublish())
			if err != nil {
				t.Fatal(err)
			}
			select {
			case outcome := <-proposal.Done:
				if outcome.Err != nil {
					t.Fatal(outcome.Err)
				}
			case <-ctx.Done():
				t.Fatal("初始化 Publish 未完成")
			}
			request, err := apicontract.NormalizeClaim(&apiv1.ClaimRequest{Target: &apiv1.QueueTarget{ClusterUid: "c", QueueUid: "q", PartitionUid: "p", PlacementEpoch: 1}, MaxMessages: 1, MaxResponseBytes: 4 << 20})
			if err != nil {
				t.Fatal(err)
			}
			armed.Store(true)
			type answer struct {
				outcome apicontract.ClaimOutcome
				err     error
			}
			claimDone := make(chan answer, 1)
			go func() {
				outcome, claimErr := claimFixture(r, ctx, request)
				claimDone <- answer{outcome: outcome, err: claimErr}
			}()
			select {
			case <-entered:
			case <-ctx.Done():
				t.Fatalf("Claim 没有触达阻塞点 %q", point)
			}
			clock.tick.Store(int64(11 * time.Millisecond))
			deadline := time.Now().Add(2 * time.Second)
			for r.Status().Enabled && time.Now().Before(deadline) {
				time.Sleep(time.Millisecond)
			}
			if r.Status().Enabled {
				t.Errorf("阻塞点 %q 未由 watchdog 停用副本", point)
			}
			closeDone := make(chan error, 1)
			closeCtx, closeCancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer closeCancel()
			go func() { closeDone <- r.Close(closeCtx) }()
			select {
			case got := <-claimDone:
				t.Errorf("阻塞点 %q 真实退出前 Claim 已答复：outcome=%+v err=%v", point, got.outcome, got.err)
			case <-time.After(25 * time.Millisecond):
			}
			select {
			case closeErr := <-closeDone:
				t.Errorf("阻塞点 %q 真实退出前 Close 已返回：%v", point, closeErr)
			case <-time.After(25 * time.Millisecond):
			}
			close(release)
			select {
			case <-claimDone:
			case <-ctx.Done():
				t.Fatalf("释放阻塞点 %q 后 Claim 未退出", point)
			}
			select {
			case closeErr := <-closeDone:
				if closeErr != nil {
					t.Fatal(closeErr)
				}
			case <-ctx.Done():
				t.Fatalf("释放阻塞点 %q 后 Close 未退出", point)
			}
			closed = true
		})
	}
}

func TestClaimAuthorizationRevocationAtAppendAndReleaseBarriers(t *testing.T) {
	for _, point := range []storage.Point{claimBeforeBodyReadPoint, claimBeforeAuthorityViewPoint} {
		t.Run(string(point), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			gate, session, revoke := claimLifecycleAuthorizationFixture(t)
			entered, release := make(chan struct{}), make(chan struct{})
			var armed atomic.Bool
			var fired atomic.Bool
			var authorityViewCalls atomic.Int32
			var blockedCall atomic.Int32
			var runner *Runner
			var observedApplied uint64
			var observedTaskFound, observedLeased bool
			var observationErr error
			var published Outcome
			id, root := runnerIdentity([]uint64{1}, 1), t.TempDir()
			input := capabilityWALInput(id)
			if err := prepareAuthorizedOwnerWAL(root, id, input); err != nil {
				t.Fatal(err)
			}
			r, err := Open(Options{DataDir: root, Identity: id, DataTarget: input.Target, ManualTicks: true, AuthGate: gate, Hook: func(got storage.Point) error {
				if !armed.Load() || got != point {
					return nil
				}
				call := int32(0)
				if point == claimBeforeAuthorityViewPoint {
					call = authorityViewCalls.Add(1)
					// 第一次调用发生在入场 refreshClaimAuthority；只阻塞第二次的
					// completion 最终 ClaimState 读取，确保撤权窗口位于提交之后。
					if call < 2 {
						return nil
					}
				}
				if !fired.CompareAndSwap(false, true) {
					return nil
				}
				blockedCall.Store(call)
				if point == claimBeforeAuthorityViewPoint {
					// 直接经线程安全 StateStore 只读 API 观察 bbolt 中已提交的
					// applied 和任务 lease；此处不能通过 Runner.Read 排队等待 owner。
					state, stateErr := runner.state.ClaimState()
					if stateErr != nil {
						observationErr = stateErr
					} else {
						observedApplied = state.Meta.AppliedIndex
					}
					observationErr = errors.Join(observationErr, runner.state.Read(func(view queue.ReadView) error {
						task, found := view.Task(published.Result.EntryID)
						observedTaskFound = found
						observedLeased = found && task.State == queue.StateLeased && task.HasActiveToken
						return nil
					}))
				}
				close(entered)
				<-release
				return nil
			}})
			if err != nil {
				t.Fatal(err)
			}
			authorizedOwnerFixtures.Store(r, &authorizedOwnerFixture{session: session})
			t.Cleanup(func() { authorizedOwnerFixtures.Delete(r) })
			runner = r
			closed := false
			defer func() {
				select {
				case <-release:
				default:
					close(release)
				}
				if !closed {
					closeCtx, closeCancel := context.WithTimeout(context.Background(), 5*time.Second)
					defer closeCancel()
					_ = r.Close(closeCtx)
				}
			}()
			if err := r.Campaign(ctx); err != nil {
				t.Fatal(err)
			}
			proposal, err := proposeFixtureCommand(r, ctx, runnerPublish())
			if err != nil {
				t.Fatal(err)
			}
			select {
			case published = <-proposal.Done:
				if published.Err != nil {
					t.Fatal(published.Err)
				}
			case <-ctx.Done():
				t.Fatal("初始化 Publish 未完成")
			}
			before := r.Status().Commit
			request, err := apicontract.NormalizeClaim(&apiv1.ClaimRequest{Target: &apiv1.QueueTarget{ClusterUid: "c", QueueUid: "q", PartitionUid: "p", PlacementEpoch: 1}, MaxMessages: 1, MaxResponseBytes: 4 << 20})
			if err != nil {
				t.Fatal(err)
			}
			armed.Store(true)
			type answer struct {
				outcome apicontract.ClaimOutcome
				err     error
			}
			claimDone := make(chan answer, 1)
			go func() {
				outcome, claimErr := r.ClaimAuthorized(ctx, session, request)
				claimDone <- answer{outcome: outcome, err: claimErr}
			}()
			select {
			case <-entered:
			case <-ctx.Done():
				t.Fatalf("Claim 没有触达撤权屏障 %q", point)
			}
			if point == claimBeforeAuthorityViewPoint {
				if blockedCall.Load() < 2 {
					t.Fatalf("最终释放屏障不是第二次 authority view 调用: calls=%d blocked=%d", authorityViewCalls.Load(), blockedCall.Load())
				}
				if observationErr != nil || observedApplied <= before || !observedTaskFound || !observedLeased {
					t.Fatalf("completion hook 的 StateStore 读取未证明已应用 lease: before=%d applied=%d found=%v leased=%v err=%v", before, observedApplied, observedTaskFound, observedLeased, observationErr)
				}
			}
			revoke()
			close(release)
			var got answer
			select {
			case got = <-claimDone:
			case <-ctx.Done():
				t.Fatalf("撤权后 Claim 未在屏障 %q 收敛", point)
			}
			if got.err == nil || len(got.outcome.Deliveries) != 0 {
				t.Fatalf("撤权后不得交付敏感结果：point=%q outcome=%+v err=%v", point, got.outcome, got.err)
			}
			if point == claimBeforeBodyReadPoint && r.Status().Commit != before {
				t.Fatalf("追加前撤权仍写入Raft：before=%d after=%d", before, r.Status().Commit)
			}
			if point == claimBeforeAuthorityViewPoint {
				var task queue.TaskRecord
				found := false
				if err := r.Read(ctx, func(view queue.ReadView) error { task, found = view.Task(published.Result.EntryID); return nil }); err != nil {
					t.Fatal(err)
				}
				if !found || task.State != queue.StateLeased || !task.HasActiveToken {
					t.Fatalf("最终释放前撤权后应保留已提交的lease事实，但不交付token：found=%v task=%+v", found, task)
				}
			}
			closeCtx, closeCancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer closeCancel()
			if err := r.Close(closeCtx); err != nil {
				t.Fatal(err)
			}
			closed = true
		})
	}
}

func TestClaimApplyFailureWindowsNeverDeliverOutcome(t *testing.T) {
	for _, point := range []storage.Point{storage.BeforeDBCommit, storage.AfterDBCommit, storage.BeforeCompletion} {
		t.Run(string(point), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			var armed atomic.Bool
			var fired atomic.Bool
			r, err := openAuthorizedOwnerFixture(t, Options{DataDir: t.TempDir(), Identity: runnerIdentity([]uint64{1}, 1), ManualTicks: true, Hook: func(got storage.Point) error {
				if armed.Load() && got == point && fired.CompareAndSwap(false, true) {
					return fmt.Errorf("Claim 故障窗口 %s", point)
				}
				return nil
			}})
			if err != nil {
				t.Fatal(err)
			}
			closed := false
			defer func() {
				if !closed {
					closeCtx, closeCancel := context.WithTimeout(context.Background(), 5*time.Second)
					defer closeCancel()
					_ = r.Close(closeCtx)
				}
			}()
			if err := r.Campaign(ctx); err != nil {
				t.Fatal(err)
			}
			proposal, err := proposeFixtureCommand(r, ctx, runnerPublish())
			if err != nil {
				t.Fatal(err)
			}
			if outcome := <-proposal.Done; outcome.Err != nil {
				t.Fatal(outcome.Err)
			}
			request, err := apicontract.NormalizeClaim(&apiv1.ClaimRequest{Target: &apiv1.QueueTarget{ClusterUid: "c", QueueUid: "q", PartitionUid: "p", PlacementEpoch: 1}, MaxMessages: 1, MaxResponseBytes: 4 << 20})
			if err != nil {
				t.Fatal(err)
			}
			armed.Store(true)
			outcome, claimErr := claimFixture(r, ctx, request)
			if claimErr == nil || len(outcome.Deliveries) != 0 {
				t.Fatalf("故障窗口 %q 不能交付Claim结果：outcome=%+v err=%v", point, outcome, claimErr)
			}
			if !fired.Load() {
				t.Fatalf("Claim 未触发真实存储故障窗口 %q", point)
			}
			if r.Status().Enabled {
				t.Fatalf("Claim 故障窗口 %q 后副本仍启用：%+v", point, r.Status())
			}
			closeCtx, closeCancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer closeCancel()
			if err := r.Close(closeCtx); err != nil {
				t.Fatal(err)
			}
			closed = true
		})
	}
}

func claimLifecycleAuthorizationFixture(t *testing.T) (*auth.Gate, auth.Session, func()) {
	t.Helper()
	target := capabilityWALInput(runnerIdentity([]uint64{1}, 1)).Target
	gate, session, revoke := partitionGateProjectionFixture(t, target, meta.AuthorityData)
	return gate, session, func() {
		if err := revoke(); err != nil {
			t.Fatal(err)
		}
	}
}
