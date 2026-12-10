package partition

import (
	"context"
	"encoding/binary"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/dataquery"
	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/storage"
	"go.etcd.io/raft/v3"
)

func TestDataReadContextEncodesIndependent48ByteIdentity(t *testing.T) {
	run := [16]byte{1, 2, 3}
	request := [16]byte{4, 5, 6}
	first := dataReadContext(run, 7, 11, request)
	second := dataReadContext(run, 7, 12, request)
	if len(first) != 48 || first[:16][0] != 1 || first[34] != 6 {
		t.Fatalf("ReadIndex context布局错误: %x", first)
	}
	if first == second {
		t.Fatal("独立单调read sequence没有改变ReadIndex context")
	}
	if got := binary.BigEndian.Uint64(first[16:24]); got != 7 {
		t.Fatalf("session没有按大端写入: %d", got)
	}
	if got := binary.BigEndian.Uint64(first[24:32]); got != 11 {
		t.Fatalf("独立read sequence没有按大端写入: %d", got)
	}
}

func TestDataReadStateConsumesOnlyExactIndependentReservations(t *testing.T) {
	oldContext := dataReadContext([16]byte{1}, 7, 11, [16]byte{4})
	newContext := dataReadContext([16]byte{1}, 7, 12, [16]byte{5})
	old := &pendingDataRead{ctx: oldContext, reserved: true}
	newer := &pendingDataRead{ctx: newContext, reserved: true}
	r := &Runner{dataReadReservations: map[string]*pendingDataRead{
		string(oldContext[:]): old,
		string(newContext[:]): newer,
	}}
	unknown := dataReadContext([16]byte{9}, 7, 12, [16]byte{5})
	short := append([]byte(nil), newContext[:47]...)
	r.consumeDataReadStates([]raft.ReadState{
		{RequestCtx: short, Index: 90},
		{RequestCtx: unknown[:], Index: 91},
		{RequestCtx: newContext[:], Index: 22},
		{RequestCtx: oldContext[:], Index: 21},
		{RequestCtx: oldContext[:], Index: 1},
		{RequestCtx: newContext[:], Index: 2},
	})
	if old.reserved || old.read != 21 || newer.reserved || newer.read != 22 {
		t.Fatalf("重复/乱序ReadState改变了独立reservation: old=%+v new=%+v", old, newer)
	}
	if len(r.dataReadReservations) != 0 {
		t.Fatalf("陌生或畸形context误占reservation: %d", len(r.dataReadReservations))
	}
}

func TestDataReadRuntimeEpochDoesNotReleaseRawNodeReservation(t *testing.T) {
	oldContext := dataReadContext([16]byte{1}, 7, 11, [16]byte{4})
	newContext := dataReadContext([16]byte{1}, 7, 12, [16]byte{5})
	oldID, newID := [16]byte{1}, [16]byte{2}
	oldReply := make(chan ownerReply, 1)
	old := &pendingDataRead{ctx: oldContext, reserved: true, request: ownerRequest{epoch: 1, ctx: context.Background(), reply: oldReply}}
	newer := &pendingDataRead{ctx: newContext, reserved: true, request: ownerRequest{epoch: 2, ctx: context.Background(), reply: make(chan ownerReply, 1)}}
	runtime := newRuntimeGuard(&defaultClock{start: time.Now()}, time.Second)
	r := &Runner{runtime: runtime, dataReadWake: make(chan struct{}, 1), dataReads: map[[16]byte]*pendingDataRead{
		oldID: old,
		newID: newer,
	}, dataReadReservations: map[string]*pendingDataRead{
		string(oldContext[:]): old,
		string(newContext[:]): newer,
	}}
	if _, err := runtime.advance(1); err != nil {
		t.Fatal(err)
	}
	r.processDataReadWake()
	select {
	case reply := <-oldReply:
		if !errors.Is(reply.err, ErrStopped) {
			t.Fatalf("epoch变化没有收敛旧请求: %v", reply.err)
		}
	default:
		t.Fatal("epoch变化没有答复旧请求")
	}
	if len(r.dataReadReservations) != 2 || old.reserved == false || !newer.reserved || len(r.dataReads) != 1 {
		t.Fatalf("单独runtime epoch变化清除了RawNode reservation: old=%+v new=%+v", old, newer)
	}
	// 旧RawNode context之后到达时，只释放其精确旧reservation，不能使新请求成功。
	r.consumeDataReadStates([]raft.ReadState{{RequestCtx: oldContext[:], Index: 12}})
	if old.reserved || newer.read != 0 || !newer.reserved || len(r.dataReadReservations) != 1 {
		t.Fatalf("旧ReadState释放了新reservation或未精确回收旧额: old=%+v new=%+v count=%d", old, newer, len(r.dataReadReservations))
	}
}

func TestDataReadWatchdogWaitsForBlockedQueryIOToExit(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var armed atomic.Bool
	entered := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce atomic.Bool
	openRelease := func() {
		if releaseOnce.CompareAndSwap(false, true) {
			close(release)
		}
	}
	r, err := openAuthorizedOwnerFixture(t, Options{DataDir: t.TempDir(), Identity: runnerIdentity([]uint64{1}, 1), ManualTicks: true, TickInterval: time.Millisecond, ElectionTick: 3, HeartbeatTick: 1, Hook: func(point storage.Point) error {
		if point == dataReadBeforeQueryPoint && armed.Load() {
			select {
			case <-entered:
			default:
				close(entered)
			}
			<-release
		}
		return nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		openRelease()
		closeCtx, stop := context.WithTimeout(context.Background(), 3*time.Second)
		defer stop()
		if closeErr := r.Close(closeCtx); closeErr != nil {
			t.Errorf("Hook释放后关闭runner失败: %v", closeErr)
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
	if committed.Err != nil || committed.Result.Code != queue.CodeApplied {
		t.Fatalf("Publish未提交: %+v", committed)
	}
	armed.Store(true)
	resultCh := make(chan error, 1)
	go func() {
		_, readErr := r.ReadData(context.Background(), dataquery.Query{Kind: dataquery.KindTask, Consistency: dataquery.ConsistencyLinearizable, EntryID: committed.Result.EntryID})
		resultCh <- readErr
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("读取没有进入真实查询Hook")
	}
	deadline := time.Now().Add(time.Second)
	for r.Status().Enabled && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if r.Status().Enabled {
		t.Fatal("阻塞I/O超过stallLimit后watchdog没有停用副本")
	}
	select {
	case readErr := <-resultCh:
		t.Fatalf("watchdog在阻塞I/O退出前答复: %v", readErr)
	case <-time.After(20 * time.Millisecond):
	}
	openRelease()
	select {
	case readErr := <-resultCh:
		if !errors.Is(readErr, ErrStopped) {
			t.Fatalf("I/O退出后预期副本停用错误，得到: %v", readErr)
		}
	case <-ctx.Done():
		t.Fatal("Hook退出后owner没有答复读取")
	}
}

func TestDataReadIOWatchdogUsesMonotonicRuntimeClock(t *testing.T) {
	clock := &testMonoClock{}
	clock.tick.Store(1)
	r := &Runner{runtime: newRuntimeGuard(clock, 10*time.Millisecond)}
	endIO := r.beginDataReadIO()
	defer endIO()
	if r.dataReadIOStarted.Load() == 0 {
		t.Fatal("DataRead I/O没有登记为活动状态")
	}
	// 在IO仍活动时仅推进单调时钟，不提前调用endIO或等待wall clock。
	clock.tick.Add(int64(11 * time.Millisecond))
	r.checkDataReadIOWatchdog()
	if r.runtime.enabled.Load() {
		t.Fatal("超过stallLimit的单调时钟没有触发IO watchdog")
	}
}
