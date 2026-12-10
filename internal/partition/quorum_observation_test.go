package partition

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/dataquery"
	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/storage"
	"go.etcd.io/raft/v3/raftpb"
)

func waitPartitionQuorumObservation(t *testing.T, ctx context.Context, r *Runner, readIndex uint64) Status {
	t.Helper()
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for {
		status := r.Status()
		if status.QuorumKnown && status.QuorumReadIndex == readIndex {
			return status
		}
		select {
		case <-ctx.Done():
			t.Fatalf("owner未在测试期限内发布与ReadProof匹配的quorum观察: read_index=%d", readIndex)
		case <-ticker.C:
		}
	}
}

func TestPartitionQuorumObservationUsesReadIndexStartAndExpiresAtFiveSeconds(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	clock := &testMonoClock{}
	clock.tick.Store(int64(time.Second))
	var armed atomic.Bool
	entered := make(chan struct{})
	release := make(chan struct{})
	var released atomic.Bool
	openRelease := func() {
		if released.CompareAndSwap(false, true) {
			close(release)
		}
	}
	r, err := openAuthorizedOwnerFixture(t, Options{DataDir: t.TempDir(), Identity: runnerIdentity([]uint64{1}, 1), ManualTicks: true, Clock: clock, Hook: func(point storage.Point) error {
		if point == dataReadAfterReadStatePoint && armed.Load() {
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
			t.Errorf("关闭RF1 runner失败: %v", closeErr)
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
		t.Fatal("测试前置Publish未完成")
	}
	if committed.Err != nil || committed.Result.Code != queue.CodeApplied {
		t.Fatalf("线性读取测试前的任务未真实提交: %v", committed.Err)
	}
	if got := r.Status(); got.QuorumKnown {
		t.Fatal("没有ReadIndex证据时quorum必须unknown")
	}
	firstProof, err := r.ReadData(ctx, dataquery.Query{Kind: dataquery.KindTask, Consistency: dataquery.ConsistencyLinearizable, EntryID: committed.Result.EntryID})
	if err != nil || firstProof.ReadIndex == 0 || firstProof.AppliedIndex < firstProof.ReadIndex {
		t.Fatalf("正常线性读取正控未产生真实ReadIndex证明: read=%d applied=%d err=%v", firstProof.ReadIndex, firstProof.AppliedIndex, err)
	}
	previousStatus := waitPartitionQuorumObservation(t, ctx, r, firstProof.ReadIndex)
	previousIndex := previousStatus.QuorumReadIndex
	previousStart := previousStatus.QuorumRequestStarted
	previousSession := previousStatus.QuorumLeaderSession
	if previousIndex != firstProof.ReadIndex {
		t.Fatalf("观察位置未绑定真实ReadProof: observed=%d proof=%d", previousIndex, firstProof.ReadIndex)
	}
	if previousSession != firstProof.LeaderSession || previousSession != previousStatus.LeaderSession {
		t.Fatalf("观察未绑定成功ReadProof的leader session: observed=%d proof=%d status=%d", previousSession, firstProof.LeaderSession, previousStatus.LeaderSession)
	}

	armed.Store(true)
	type readResult struct {
		proof DataReadProof
		err   error
	}
	result := make(chan readResult, 1)
	go func() {
		proof, readErr := r.ReadData(ctx, dataquery.Query{Kind: dataquery.KindTask, Consistency: dataquery.ConsistencyLinearizable, EntryID: committed.Result.EntryID})
		result <- readResult{proof: proof, err: readErr}
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("真实ReadIndex未抵达ReadState后屏障")
	}
	status := r.Status()
	if !status.QuorumKnown || status.QuorumReadIndex != previousIndex || status.QuorumRequestStarted != previousStart {
		t.Fatal("第二个ReadIndex尚未完成，不得覆盖先前已成功的quorum观察")
	}
	clock.tick.Store(int64(6 * time.Second))
	openRelease()
	select {
	case got := <-result:
		if got.err != nil || got.proof.ReadIndex == 0 || got.proof.AppliedIndex < got.proof.ReadIndex {
			t.Fatalf("阻塞后释放的真实ReadData未完成: proofRead=%d applied=%d err=%v", got.proof.ReadIndex, got.proof.AppliedIndex, got.err)
		}
	case <-ctx.Done():
		t.Fatal("释放ReadState屏障后读取未完成")
	}
	status = r.Status()
	if status.QuorumKnown || status.QuorumRemaining != 0 {
		t.Fatal("成功响应超过从请求开始计算的5秒TTL，不得成为known quorum observation")
	}
}

func TestPartitionEventualReadDoesNotRefreshQuorumObservation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	r, err := openAuthorizedOwnerFixture(t, Options{DataDir: t.TempDir(), Identity: runnerIdentity([]uint64{1}, 1), ManualTicks: true})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = r.Close(ctx) }()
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
		t.Fatal("EVENTUAL负控的前置Publish未完成")
	}
	if committed.Err != nil || committed.Result.Code != queue.CodeApplied {
		t.Fatalf("EVENTUAL负控的前置Publish未提交: %v", committed.Err)
	}
	linearProof, err := r.ReadData(ctx, dataquery.Query{Kind: dataquery.KindTask, Consistency: dataquery.ConsistencyLinearizable, EntryID: committed.Result.EntryID})
	if err != nil || linearProof.ReadIndex == 0 {
		t.Fatalf("EVENTUAL负控前置线性读取失败: read=%d err=%v", linearProof.ReadIndex, err)
	}
	before := waitPartitionQuorumObservation(t, ctx, r, linearProof.ReadIndex)
	beforeIndex := before.QuorumReadIndex
	beforeStart := before.QuorumRequestStarted
	if _, err = r.ReadPartitionSummary(ctx, dataquery.ConsistencyEventual, 1); err != nil {
		t.Fatal(err)
	}
	after := r.Status()
	if !after.QuorumKnown || after.QuorumReadIndex != beforeIndex || after.QuorumRequestStarted != beforeStart {
		t.Fatal("EVENTUAL本地读取不能生成或刷新quorum ReadIndex观察")
	}
}

func TestPartitionQuorumObservationExpiresWhenCurrentTermChanges(t *testing.T) {
	h := newAuthorizedHarness(t, []uint64{1, 2, 3}, nil)
	t.Cleanup(func() { h.close(t) })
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
		t.Fatal("RF3前置Publish未完成")
	}
	if committed.Err != nil || committed.Result.Code != queue.CodeApplied {
		t.Fatalf("RF3前置Publish未提交: %v", committed.Err)
	}
	type readOutcome struct {
		index uint64
		err   error
	}
	readResult := make(chan readOutcome, 1)
	go func() {
		proof, readErr := leader.ReadData(h.ctx, dataquery.Query{Kind: dataquery.KindTask, Consistency: dataquery.ConsistencyLinearizable, EntryID: committed.Result.EntryID})
		if readErr == nil && (proof.ReadIndex == 0 || proof.AppliedIndex < proof.ReadIndex) {
			readErr = errors.New("RF3 ReadData proof incomplete")
		}
		readResult <- readOutcome{index: proof.ReadIndex, err: readErr}
	}()
	var readIndex uint64
	for {
		select {
		case outcome := <-readResult:
			if outcome.err != nil {
				t.Fatalf("RF3 quorum ReadData失败: %v", outcome.err)
			}
			readIndex = outcome.index
			goto readComplete
		case <-h.ctx.Done():
			t.Fatal("RF3 quorum ReadData超时")
		default:
		}
		h.pump(t)
		time.Sleep(time.Millisecond)
	}
readComplete:
	_ = waitPartitionQuorumObservation(t, h.ctx, leader, readIndex)
	term := leader.Status().Term
	from := uint64(1)
	if from == leader.identity.ReplicaID {
		from = 2
	}
	if err = leader.Step(h.ctx, raftpb.Message{Type: raftpb.MsgApp, From: from, To: leader.identity.ReplicaID, Term: term + 1}); err != nil {
		t.Fatalf("注入固定成员更高任期AppendEntries失败: %v", err)
	}
	if leader.Status().Term != term+1 {
		t.Fatalf("高任期消息未更新当前term: before=%d after=%d", term, leader.Status().Term)
	}
	if leader.Status().QuorumKnown {
		t.Fatal("成功ReadIndex的观察不得跨当前任期变化继续报告known")
	}
}
