package partition

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/dataquery"
	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/storage"
)

func TestDataReadAuthorizationChecksQueuePermissionBeforeQuery(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	gate, session, _ := authorizationFixture(t, false)
	r, err := openAuthorizationRunner(t, Options{DataDir: t.TempDir(), Identity: runnerIdentity([]uint64{1}, 1), ManualTicks: true, AuthGate: gate}, session)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close(ctx)
	if err = r.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	query := dataquery.Query{Kind: dataquery.KindTask, Consistency: dataquery.ConsistencyEventual, EntryID: queue.EntryID{PartitionUID: "p", Position: queue.Position{Index: 999}}}
	if _, err = r.ReadDataAuthorized(ctx, session, query); !errors.Is(err, auth.ErrPermissionDenied) {
		t.Fatalf("缺少queue.inspect的session未在读取前拒绝: %v", err)
	}
}

func TestDataReadDropsResultWhenAuthorizationRevokedDuringQuery(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	gate, session, revoke := authorizationFixture(t)
	var armed atomic.Bool
	entered := make(chan struct{})
	release := make(chan struct{})
	var released atomic.Bool
	openRelease := func() {
		if released.CompareAndSwap(false, true) {
			close(release)
		}
	}
	r, err := openAuthorizationRunner(t, Options{DataDir: t.TempDir(), Identity: runnerIdentity([]uint64{1}, 1), ManualTicks: true, AuthGate: gate, Hook: func(point storage.Point) error {
		if point == dataReadBeforeQueryPoint && armed.Load() {
			select {
			case <-entered:
			default:
				close(entered)
			}
			<-release
		}
		return nil
	}}, session)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		openRelease()
		closeCtx, stop := context.WithTimeout(context.Background(), 3*time.Second)
		defer stop()
		if closeErr := r.Close(closeCtx); closeErr != nil {
			t.Errorf("释放查询Hook后关闭runner失败: %v", closeErr)
		}
	}()
	if err = r.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	proposal, err := proposeFixtureCommand(r, ctx, runnerPublish())
	if err != nil {
		t.Fatal(err)
	}
	var committed Outcome
	select {
	case committed = <-proposal.Done:
	case <-ctx.Done():
		t.Fatal("Publish未完成")
	}
	if committed.Err != nil {
		t.Fatalf("Publish失败: %+v", committed)
	}
	armed.Store(true)
	type result struct {
		proof DataReadProof
		err   error
	}
	resultCh := make(chan result, 1)
	go func() {
		proof, readErr := r.ReadDataAuthorized(ctx, session, dataquery.Query{Kind: dataquery.KindTask, Consistency: dataquery.ConsistencyLinearizable, EntryID: committed.Result.EntryID})
		resultCh <- result{proof: proof, err: readErr}
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("查询没有到达已登记的ReadIndex屏障后Hook")
	}
	revoke()
	openRelease()
	select {
	case got := <-resultCh:
		if !errors.Is(got.err, auth.ErrUnauthenticated) || got.proof.Value.Task != nil {
			t.Fatalf("撤权后敏感结果仍被释放: proof=%+v err=%v", got.proof, got.err)
		}
	case <-ctx.Done():
		t.Fatal("撤权后查询没有完成最终Gate复检")
	}
}

func TestDataReadDropsResultWhenGateSealsDuringQuery(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	gate, session, _ := authorizationFixture(t)
	var armed atomic.Bool
	entered := make(chan struct{})
	release := make(chan struct{})
	var released atomic.Bool
	openRelease := func() {
		if released.CompareAndSwap(false, true) {
			close(release)
		}
	}
	r, err := openAuthorizationRunner(t, Options{DataDir: t.TempDir(), Identity: runnerIdentity([]uint64{1}, 1), ManualTicks: true, AuthGate: gate, Hook: func(point storage.Point) error {
		if point == dataReadBeforeQueryPoint && armed.Load() {
			select {
			case <-entered:
			default:
				close(entered)
			}
			<-release
		}
		return nil
	}}, session)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		openRelease()
		closeCtx, stop := context.WithTimeout(context.Background(), 3*time.Second)
		defer stop()
		if closeErr := r.Close(closeCtx); closeErr != nil {
			t.Errorf("释放查询Hook后关闭runner失败: %v", closeErr)
		}
	}()
	if err = r.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	proposal, err := proposeFixtureCommand(r, ctx, runnerPublish())
	if err != nil {
		t.Fatal(err)
	}
	var committed Outcome
	select {
	case committed = <-proposal.Done:
	case <-ctx.Done():
		t.Fatal("Publish未完成")
	}
	if committed.Err != nil {
		t.Fatalf("Publish失败: %+v", committed)
	}
	armed.Store(true)
	resultCh := make(chan error, 1)
	go func() {
		_, readErr := r.ReadDataAuthorized(ctx, session, dataquery.Query{Kind: dataquery.KindTask, Consistency: dataquery.ConsistencyLinearizable, EntryID: committed.Result.EntryID})
		resultCh <- readErr
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("查询没有到达ReadIndex后的查询Hook")
	}
	if _, err = gate.Seal(ctx); err != nil {
		t.Fatalf("Gate在只读查询等待期间未能封口: %v", err)
	}
	openRelease()
	select {
	case readErr := <-resultCh:
		if !errors.Is(readErr, auth.ErrServiceSealed) {
			t.Fatalf("Gate封口后查询没有被拒绝: %v", readErr)
		}
	case <-ctx.Done():
		t.Fatal("Gate封口后查询未完成最终复检")
	}
}

func TestDataReadAuthorizedRejectsRevokedSessionBeforeReading(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	gate, session, revoke := authorizationFixture(t)
	revoke()
	r, err := openAuthorizationRunner(t, Options{DataDir: t.TempDir(), Identity: runnerIdentity([]uint64{1}, 1), ManualTicks: true, AuthGate: gate}, session)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close(ctx)
	if err = r.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	query := dataquery.Query{Kind: dataquery.KindTask, Consistency: dataquery.ConsistencyEventual, EntryID: queue.EntryID{PartitionUID: "p", Position: queue.Position{Index: 1}}}
	if _, err = r.ReadDataAuthorized(ctx, session, query); !errors.Is(err, auth.ErrUnauthenticated) {
		t.Fatalf("已撤销session未在查询前拒绝: %v", err)
	}
}

func TestDataReadAuthorizationTTLExpiresWhileQueryWaits(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	clock := newMutableAuthClock(time.Now())
	gate, session := authorizationFixtureWithClock(t, clock)
	var armed atomic.Bool
	entered := make(chan struct{})
	release := make(chan struct{})
	var released atomic.Bool
	openRelease := func() {
		if released.CompareAndSwap(false, true) {
			close(release)
		}
	}
	r, err := openAuthorizationRunner(t, Options{DataDir: t.TempDir(), Identity: runnerIdentity([]uint64{1}, 1), ManualTicks: true, AuthGate: gate, Hook: func(point storage.Point) error {
		if point == dataReadBeforeQueryPoint && armed.Load() {
			select {
			case <-entered:
			default:
				close(entered)
			}
			<-release
		}
		return nil
	}}, session)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		openRelease()
		closeCtx, stop := context.WithTimeout(context.Background(), 3*time.Second)
		defer stop()
		if closeErr := r.Close(closeCtx); closeErr != nil {
			t.Errorf("释放查询Hook后关闭runner失败: %v", closeErr)
		}
	}()
	if err = r.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	request, err := dataquery.NewDeliveryRequest(queue.EntryID{PartitionUID: "p", Position: queue.Position{Index: 1}}, 0, make([]byte, 32))
	if err != nil {
		t.Fatal(err)
	}
	armed.Store(true)
	resultCh := make(chan error, 1)
	go func() {
		_, readErr := r.ReadDataAuthorized(ctx, session, request.Query())
		resultCh <- readErr
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("授权读取未到达真实查询Hook")
	}
	clock.Advance(auth.DefaultLimits().TTL)
	openRelease()
	select {
	case readErr := <-resultCh:
		if !errors.Is(readErr, auth.ErrAuthorityUnavailable) {
			t.Fatalf("等待期间TTL到期后未拒绝结果: %v", readErr)
		}
	case <-ctx.Done():
		t.Fatal("TTL到期复检后读取未答复")
	}
}

func TestDataReadWatchdogObservesBlockedAuthorizationStateView(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	gate, session, _ := authorizationFixture(t)
	var armed atomic.Bool
	entered := make(chan struct{})
	release := make(chan struct{})
	var released atomic.Bool
	openRelease := func() {
		if released.CompareAndSwap(false, true) {
			close(release)
		}
	}
	r, err := openAuthorizationRunner(t, Options{DataDir: t.TempDir(), Identity: runnerIdentity([]uint64{1}, 1), ManualTicks: true, TickInterval: time.Millisecond, ElectionTick: 3, HeartbeatTick: 1, AuthGate: gate, Hook: func(point storage.Point) error {
		if point == dataReadBeforeAuthorityViewPoint && armed.Load() {
			select {
			case <-entered:
			default:
				close(entered)
			}
			<-release
		}
		return nil
	}}, session)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		openRelease()
		closeCtx, stop := context.WithTimeout(context.Background(), 3*time.Second)
		defer stop()
		if closeErr := r.Close(closeCtx); closeErr != nil {
			t.Errorf("释放授权状态View Hook后关闭runner失败: %v", closeErr)
		}
	}()
	if err = r.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	proposal, err := proposeFixtureCommand(r, ctx, runnerPublish())
	if err != nil {
		t.Fatal(err)
	}
	var committed Outcome
	select {
	case committed = <-proposal.Done:
	case <-ctx.Done():
		t.Fatal("初始化Publish未完成")
	}
	if committed.Err != nil || committed.Result.Code != queue.CodeApplied {
		t.Fatalf("初始化Publish未提交: %+v", committed)
	}
	armed.Store(true)
	readResult := make(chan error, 1)
	go func() {
		_, readErr := r.ReadDataAuthorized(ctx, session, dataquery.Query{Kind: dataquery.KindTask, Consistency: dataquery.ConsistencyEventual, EntryID: committed.Result.EntryID})
		readResult <- readErr
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("授权读取没有到达ReplicaState前的观测点")
	}
	deadline := time.Now().Add(time.Second)
	for r.Status().Enabled && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if r.Status().Enabled {
		t.Error("pendingReady为零时，阻塞授权状态View没有触发watchdog停用")
	}
	closeCtx, closeCancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer closeCancel()
	closeResult := make(chan error, 1)
	go func() { closeResult <- r.Close(closeCtx) }()
	select {
	case readErr := <-readResult:
		t.Errorf("ReplicaState Hook未退出时读取已答复: %v", readErr)
	case <-time.After(30 * time.Millisecond):
	}
	select {
	case closeErr := <-closeResult:
		t.Errorf("ReplicaState Hook未退出时Close已返回: %v", closeErr)
	case <-time.After(30 * time.Millisecond):
	}
	openRelease()
	select {
	case readErr := <-readResult:
		if !errors.Is(readErr, ErrStopped) {
			t.Errorf("显式Close后预期读取返回ErrStopped，得到: %v", readErr)
		}
	case <-ctx.Done():
		t.Error("ReplicaState Hook释放后读取没有收敛")
	}
	select {
	case closeErr := <-closeResult:
		if closeErr != nil {
			t.Errorf("ReplicaState Hook释放后Close失败: %v", closeErr)
		}
	case <-closeCtx.Done():
		t.Errorf("ReplicaState Hook释放后Close未完成: %v", closeCtx.Err())
	}
}
