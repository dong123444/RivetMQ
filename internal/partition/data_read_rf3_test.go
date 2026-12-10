package partition

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/dataquery"
	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/storage"
)

func TestDataReadRF3NeedsRealReadIndexQuorum(t *testing.T) {
	h := newAuthorizedHarness(t, []uint64{1, 2, 3}, nil)
	defer h.close(t)
	leader := h.leader(t)
	proposal, err := proposeFixtureCommand(leader, h.ctx, runnerPublish())
	if err != nil {
		t.Fatal(err)
	}
	h.pump(t)
	var committed Outcome
	select {
	case committed = <-proposal.Done:
	default:
		t.Fatal("Publish没有完成")
	}
	if committed.Err != nil || committed.Result.Code != queue.CodeApplied {
		t.Fatalf("Publish没有被多数派提交: %+v", committed)
	}
	query := dataquery.Query{Kind: dataquery.KindTask, Consistency: dataquery.ConsistencyLinearizable, EntryID: committed.Result.EntryID}
	type result struct {
		proof DataReadProof
		err   error
	}
	resultCh := make(chan result, 1)
	go func() {
		proof, readErr := leader.ReadData(h.ctx, query)
		resultCh <- result{proof: proof, err: readErr}
	}()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		h.pump(t)
		select {
		case got := <-resultCh:
			if got.err != nil {
				t.Fatalf("真实RF3 ReadIndex读取失败: %v", got.err)
			}
			if got.proof.ReadIndex == 0 || got.proof.AppliedIndex < got.proof.ReadIndex || got.proof.Value.Task == nil || got.proof.Value.Outcome != dataquery.OutcomeOK {
				t.Fatalf("读取结果未绑定已应用屏障: %+v", got.proof)
			}
			return
		default:
			time.Sleep(time.Millisecond)
		}
	}
	t.Fatal("RF3多数派没有返回ReadIndex证明")
}

func TestDataReadRF3SurvivesAllReplicaReopen(t *testing.T) {
	h := newAuthorizedHarness(t, []uint64{1, 2, 3}, nil)
	leader := h.leader(t)
	proposal, err := proposeFixtureCommand(leader, h.ctx, runnerPublish())
	if err != nil {
		t.Fatal(err)
	}
	h.pump(t)
	var committed Outcome
	select {
	case committed = <-proposal.Done:
	case <-h.ctx.Done():
		t.Fatal("RF3 Publish未完成")
	}
	if committed.Err != nil || committed.Result.Code != queue.CodeApplied {
		t.Fatalf("RF3 Publish未应用: %+v", committed)
	}
	roots := make(map[uint64]string, 3)
	for id, replica := range h.nodes {
		roots[id] = replica.options.DataDir
	}
	h.close(t)
	h.cancel = nil
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	h2 := &harness{nodes: make(map[uint64]*Runner), transport: &harnessTransport{links: make(map[[2]uint64]bool)}, ctx: ctx, cancel: cancel}
	for _, id := range []uint64{1, 2, 3} {
		reopened, openErr := openAuthorizedOwnerFixture(t, Options{DataDir: roots[id], Identity: runnerIdentity([]uint64{1, 2, 3}, id), ManualTicks: true, Transport: h2.transport})
		if openErr != nil {
			t.Fatalf("副本%d恢复Data状态失败: %v", id, openErr)
		}
		h2.nodes[id] = reopened
	}
	defer h2.close(t)
	recoveredLeader := h2.leader(t)
	query := dataquery.Query{Kind: dataquery.KindTask, Consistency: dataquery.ConsistencyLinearizable, EntryID: committed.Result.EntryID}
	type readResult struct {
		proof DataReadProof
		err   error
	}
	resultCh := make(chan readResult, 1)
	go func() {
		proof, readErr := recoveredLeader.ReadData(ctx, query)
		resultCh <- readResult{proof: proof, err: readErr}
	}()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		h2.pump(t)
		select {
		case got := <-resultCh:
			if got.err != nil || got.proof.Value.Task == nil || got.proof.Value.Task.EntryID != committed.Result.EntryID || got.proof.AppliedIndex < got.proof.ReadIndex {
				t.Fatalf("三副本全重开后的线性读取错误: %+v %v", got.proof, got.err)
			}
			return
		default:
			time.Sleep(time.Millisecond)
		}
	}
	t.Fatal("三副本全重开后未返回真实ReadIndex结果")
}

func TestDataReadManualTicksCloseQuiescesPendingOwnerRead(t *testing.T) {
	h := newAuthorizedHarness(t, []uint64{1, 2, 3}, nil)
	defer h.close(t)
	leader := h.leader(t)
	for id := range h.nodes {
		if id != leader.identity.ReplicaID {
			h.setLink(leader.identity.ReplicaID, id, false)
			h.setLink(id, leader.identity.ReplicaID, false)
		}
	}
	readCtx, cancelRead := context.WithCancel(context.Background())
	resultCh := make(chan error, 1)
	go func() {
		_, err := leader.ReadData(readCtx, dataquery.Query{Kind: dataquery.KindTask, Consistency: dataquery.ConsistencyLinearizable, EntryID: queue.EntryID{PartitionUID: leader.identity.Scope.PartitionUID, Position: queue.Position{Index: 1}}})
		resultCh <- err
	}()
	time.Sleep(20 * time.Millisecond)
	cancelRead()
	select {
	case err := <-resultCh:
		if err == nil {
			t.Fatal("取消后的无quorum读取返回成功")
		}
	case <-time.After(time.Second):
		t.Fatal("ManualTicks下取消没有唤醒owner")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := leader.Close(ctx); err != nil {
		t.Fatalf("关闭未等待owner真实退出: %v", err)
	}
}

func TestDataReadCancellationDoesNotReleaseRawNodeReservation(t *testing.T) {
	registered := make(chan struct{}, dataReadCapacity)
	release := make(chan struct{}, dataReadCapacity)
	h := newAuthorizedHarness(t, []uint64{1, 2, 3}, map[uint64]storage.Hook{1: func(point storage.Point) error {
		if point == dataReadAfterRegisterPoint {
			registered <- struct{}{}
			<-release
		}
		return nil
	}})
	defer func() {
		close(release)
		h.close(t)
	}()
	leader := h.leader(t)
	for id := range h.nodes {
		if id != leader.identity.ReplicaID {
			h.setLink(leader.identity.ReplicaID, id, false)
			h.setLink(id, leader.identity.ReplicaID, false)
		}
	}
	if leader.identity.ReplicaID != 1 {
		t.Fatal("预期Hook所在的副本成为Leader")
	}
	query := dataquery.Query{Kind: dataquery.KindTask, Consistency: dataquery.ConsistencyLinearizable, EntryID: queue.EntryID{PartitionUID: leader.identity.Scope.PartitionUID, Position: queue.Position{Index: 1}}}
	for i := 0; i < dataReadCapacity; i++ {
		ctx, cancel := context.WithCancel(context.Background())
		resultCh := make(chan error, 1)
		go func() {
			_, err := leader.ReadData(ctx, query)
			resultCh <- err
		}()
		select {
		case <-registered:
		case <-time.After(2 * time.Second):
			cancel()
			t.Fatal("读取没有在真实RawNode登记后到达测试Hook")
		}
		cancel()
		release <- struct{}{}
		select {
		case err := <-resultCh:
			if err == nil {
				t.Fatal("被取消的无quorum读取返回成功")
			}
		case <-time.After(2 * time.Second):
			t.Fatal("取消读取没有在owner安全点答复")
		}
	}
	if _, err := leader.ReadData(context.Background(), query); !errors.Is(err, ErrNotAdmitted) {
		t.Fatalf("64个已取消但未消费ReadState的reservation没有占满容量: %v", err)
	}
}

func TestDataReadOldLeaderContextCannotCrossTermAfterIsolation(t *testing.T) {
	registered := make(chan struct{}, 1)
	release := make(chan struct{}, 1)
	h := newAuthorizedHarness(t, []uint64{1, 2, 3}, map[uint64]storage.Hook{1: func(point storage.Point) error {
		if point == dataReadAfterRegisterPoint {
			registered <- struct{}{}
			<-release
		}
		return nil
	}})
	defer func() {
		close(release)
		if h.cancel != nil {
			h.close(t)
		}
	}()
	oldLeader := h.leader(t)
	if oldLeader.identity.ReplicaID != 1 {
		t.Fatal("预期副本1成为初始Leader")
	}
	readCtx, cancelRead := context.WithTimeout(h.ctx, 8*time.Second)
	defer cancelRead()
	resultCh := make(chan error, 1)
	go func() {
		_, err := oldLeader.ReadData(readCtx, dataquery.Query{Kind: dataquery.KindTask, Consistency: dataquery.ConsistencyLinearizable, EntryID: queue.EntryID{PartitionUID: oldLeader.identity.Scope.PartitionUID, Position: queue.Position{Index: 1}}})
		resultCh <- err
	}()
	select {
	case <-registered:
	case <-h.ctx.Done():
		t.Fatal("旧Leader没有在RawNode登记ReadIndex")
	}
	for id := range h.nodes {
		if id != oldLeader.identity.ReplicaID {
			h.setLink(oldLeader.identity.ReplicaID, id, false)
			h.setLink(id, oldLeader.identity.ReplicaID, false)
		}
	}
	var newLeader *Runner
	for i := 0; i < 100 && newLeader == nil; i++ {
		for id, replica := range h.nodes {
			if id != oldLeader.identity.ReplicaID {
				if err := replica.Tick(h.ctx); err != nil {
					t.Fatal(err)
				}
			}
		}
		h.pump(t)
		for id, replica := range h.nodes {
			if id != oldLeader.identity.ReplicaID && replica.Status().Ready {
				newLeader = replica
			}
		}
	}
	if newLeader == nil {
		t.Fatal("多数派隔离期间未选出新Leader")
	}
	for id := range h.nodes {
		h.setLink(oldLeader.identity.ReplicaID, id, true)
		h.setLink(id, oldLeader.identity.ReplicaID, true)
	}
	release <- struct{}{}
	h.pump(t)
	if err := newLeader.Tick(h.ctx); err != nil {
		t.Fatal(err)
	}
	h.pump(t)
	select {
	case err := <-resultCh:
		if err == nil {
			t.Fatal("旧term的ReadIndex context跨切主返回成功")
		}
	case <-h.ctx.Done():
		t.Fatal("切主后旧ReadIndex请求没有答复")
	}
}
