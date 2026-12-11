package partition

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/dataquery"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/storage"
	"go.etcd.io/raft/v3"
)

func TestPartitionSummaryBindsLifecycleAndContainsOnlyCounts(t *testing.T) {
	id := runnerIdentity([]uint64{1}, 1)
	target := capabilityWALInput(id).Target
	gate, _ := partitionGateFixture(t, target, meta.AuthorityData)
	ctx, r := openPartitionServiceRunner(t, id, target, gate, nil, nil)
	reader, ok := any(r).(interface {
		ReadPartitionSummary(context.Context, dataquery.Consistency, uint64) (DataReadProof, error)
	})
	if !ok {
		t.Fatal("缺少只读计数且绑定生命周期的管理摘要入口")
	}
	for _, consistency := range []dataquery.Consistency{dataquery.ConsistencyEventual, dataquery.ConsistencyLinearizable} {
		proof, err := reader.ReadPartitionSummary(ctx, consistency, 1)
		if err != nil || proof.Value.Outcome != dataquery.OutcomeOK || proof.Value.PartitionCounts.Available != 1 || proof.Value.Task != nil || len(proof.Value.Messages)+len(proof.Value.Terminals)+len(proof.Value.Audits) != 0 || proof.Value.Action != nil || proof.Value.Delivery != nil {
			t.Fatal("摘要包含错误数据", err)
		}
		if proof.Value.ReadyHeadKnown || proof.Value.ReadyHead != (queue.Position{}) {
			t.Fatalf("管理摘要包含内部队首观测字段: %+v", proof.Value)
		}
		if _, err := reader.ReadPartitionSummary(ctx, consistency, 2); !errors.Is(err, auth.ErrPermissionDenied) {
			t.Fatal("不同生命周期摘要仍被释放", err)
		}
	}
}

func TestDataReadRF1LinearizableReturnsAppliedGenerationZero(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	r, err := openAuthorizedOwnerFixture(t, Options{DataDir: t.TempDir(), Identity: runnerIdentity([]uint64{1}, 1), ManualTicks: true})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if closeErr := r.Close(ctx); closeErr != nil {
			t.Errorf("关闭分区失败: %v", closeErr)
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
		t.Fatal("Publish未提交")
	}
	if committed.Err != nil || committed.Result.Code != queue.CodeApplied {
		t.Fatalf("Publish未实际应用: %+v", committed)
	}
	if committed.Result.Generation != 0 {
		t.Fatalf("夹具未产生Generation 0任务: %+v", committed.Result)
	}

	proof, err := r.ReadData(ctx, dataquery.Query{
		Kind:        dataquery.KindTask,
		Consistency: dataquery.ConsistencyLinearizable,
		EntryID:     committed.Result.EntryID,
	})
	if err != nil {
		t.Fatalf("合法RF1线性读取失败: %v", err)
	}
	status := r.Status()
	if proof.Scope != r.identity.Scope || proof.ReplicaID != 1 || proof.RunID != status.RunID {
		t.Fatalf("读取证明未绑定真实副本身份: %+v", proof)
	}
	if proof.RequestID == ([16]byte{}) || proof.LeaderSession == 0 || proof.RuntimeEpoch != status.Epoch {
		t.Fatalf("读取证明关联身份无效: %+v", proof)
	}
	if proof.Consistency != dataquery.ConsistencyLinearizable || proof.ReadIndex == 0 || proof.ReadIndex > proof.CommitIndex || proof.AppliedIndex < proof.ReadIndex {
		t.Fatalf("线性读取证明屏障无效: %+v", proof)
	}
	if proof.Value.Outcome != dataquery.OutcomeOK || proof.Value.Task == nil || proof.Value.Task.EntryID != committed.Result.EntryID || proof.Value.Task.Generation != 0 {
		t.Fatalf("返回值不是同一Generation 0任务的白名单摘要: %+v", proof.Value)
	}
}

func TestDataReadCancellationWaitsForRealQueryHookExit(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var armed atomic.Bool
	entered := make(chan struct{})
	release := make(chan struct{})
	var released atomic.Bool
	openRelease := func() {
		if released.CompareAndSwap(false, true) {
			close(release)
		}
	}
	r, err := openAuthorizedOwnerFixture(t, Options{DataDir: t.TempDir(), Identity: runnerIdentity([]uint64{1}, 1), ManualTicks: true, Hook: func(point storage.Point) error {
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
		t.Fatal("Publish未应用")
	}
	if committed.Err != nil || committed.Result.Code != queue.CodeApplied {
		t.Fatalf("Publish没有提交: %+v", committed)
	}
	armed.Store(true)
	readCtx, cancelRead := context.WithCancel(context.Background())
	resultCh := make(chan error, 1)
	go func() {
		_, readErr := r.ReadData(readCtx, dataquery.Query{Kind: dataquery.KindTask, Consistency: dataquery.ConsistencyLinearizable, EntryID: committed.Result.EntryID})
		resultCh <- readErr
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("真实查询Hook没有开始")
	}
	cancelRead()
	select {
	case got := <-resultCh:
		t.Fatalf("读取I/O仍阻塞时提前返回: %v", got)
	case <-time.After(40 * time.Millisecond):
	}
	openRelease()
	select {
	case got := <-resultCh:
		if !errors.Is(got, context.Canceled) {
			t.Fatalf("Hook退出后未返回取消结果: %v", got)
		}
	case <-ctx.Done():
		t.Fatal("Hook已退出但读取没有答复")
	}
}

func TestDataReadWaitsAfterRealReadStateBeforeProofDelivery(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var armed atomic.Bool
	entered := make(chan struct{})
	release := make(chan struct{})
	var released atomic.Bool
	openRelease := func() {
		if released.CompareAndSwap(false, true) {
			close(release)
		}
	}
	r, err := openAuthorizedOwnerFixture(t, Options{DataDir: t.TempDir(), Identity: runnerIdentity([]uint64{1}, 1), ManualTicks: true, Hook: func(point storage.Point) error {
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
			t.Errorf("释放ReadState Hook后关闭runner失败: %v", closeErr)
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
	type readResult struct {
		proof DataReadProof
		err   error
	}
	resultCh := make(chan readResult, 1)
	go func() {
		proof, readErr := r.ReadData(ctx, dataquery.Query{Kind: dataquery.KindTask, Consistency: dataquery.ConsistencyLinearizable, EntryID: committed.Result.EntryID})
		resultCh <- readResult{proof: proof, err: readErr}
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("owner未在WAL同步后接收到真实ReadState")
	}
	select {
	case got := <-resultCh:
		t.Fatalf("ReadState处理/Ready apply安全点仍暂停时提前交付: %+v %v", got.proof, got.err)
	case <-time.After(20 * time.Millisecond):
	}
	openRelease()
	select {
	case got := <-resultCh:
		if got.err != nil || got.proof.ReadIndex == 0 || got.proof.AppliedIndex < got.proof.ReadIndex || got.proof.Value.Task == nil {
			t.Fatalf("释放真实ReadState安全点后证明无效: %+v %v", got.proof, got.err)
		}
	case <-ctx.Done():
		t.Fatal("真实ReadState继续处理后读取未完成")
	}
}

func TestDataReadReadStateAndBlockedCommittedNoopShareRealReady(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var r *Runner
	var armed atomic.Bool
	readStateIndex := make(chan uint64, 1)
	readyCommitIndex := make(chan uint64, 1)
	applyCommitIndex := make(chan uint64, 1)
	applyEntered := make(chan struct{})
	releaseApply := make(chan struct{})
	var applyEnteredOnce atomic.Bool
	var applyReleased atomic.Bool
	openApply := func() {
		if applyReleased.CompareAndSwap(false, true) {
			close(releaseApply)
		}
	}
	hook := func(point storage.Point) error {
		if !armed.Load() {
			return nil
		}
		switch point {
		case dataReadBeforeReadIndexPoint:
			// 先由当前owner真实提议noop，并按正常顺序持久化、发送消息和Advance。
			if err := r.node.Propose(nil); err != nil {
				return err
			}
			epoch := r.runtime.epoch()
			var ready raft.Ready
			if err := r.runtime.run(epoch, func() error {
				if !r.node.HasReady() {
					return errors.New("真实noop提议没有Ready")
				}
				ready = r.node.Ready()
				return nil
			}); err != nil {
				return err
			}
			if len(ready.CommittedEntries) != 0 {
				return errors.New("noop append Ready意外携带已提交项")
			}
			if err := persistReady(r.log, r.memory, ready); err != nil {
				return err
			}
			r.persisted, _ = r.memory.LastIndex()
			if err := r.dispatchReadyMessages(epoch, ready.Messages); err != nil {
				return err
			}
			return r.runtime.run(epoch, func() error { r.node.Advance(ready); return nil })
		case dataReadAfterReadStatePoint:
			readyCommitIndex <- r.node.Status().Commit
			for _, pending := range r.dataReads {
				if pending.read != 0 {
					readStateIndex <- pending.read
					break
				}
			}
		case storage.BeforeDBCommit:
			if applyEnteredOnce.CompareAndSwap(false, true) {
				applyCommitIndex <- r.node.Status().Commit
				close(applyEntered)
			}
			<-releaseApply
		}
		return nil
	}
	var err error
	r, err = openAuthorizedOwnerFixture(t, Options{DataDir: t.TempDir(), Identity: runnerIdentity([]uint64{1}, 1), ManualTicks: true, Hook: hook})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		openApply()
		closeCtx, stop := context.WithTimeout(context.Background(), 3*time.Second)
		defer stop()
		if closeErr := r.Close(closeCtx); closeErr != nil {
			t.Errorf("释放DB apply Hook后关闭runner失败: %v", closeErr)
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
	type readResult struct {
		proof DataReadProof
		err   error
	}
	resultCh := make(chan readResult, 1)
	go func() {
		proof, readErr := r.ReadData(ctx, dataquery.Query{Kind: dataquery.KindTask, Consistency: dataquery.ConsistencyLinearizable, EntryID: committed.Result.EntryID})
		resultCh <- readResult{proof: proof, err: readErr}
	}()
	var index uint64
	select {
	case index = <-readStateIndex:
	case <-ctx.Done():
		t.Fatal("真实Ready没有在WAL同步后产出ReadState")
	}
	if index == 0 {
		t.Fatal("真实Raft ReadState屏障为零")
	}
	var readyCommit uint64
	select {
	case readyCommit = <-readyCommitIndex:
	case <-ctx.Done():
		t.Fatal("ReadState所在Ready没有报告Raft commit位置")
	}
	var noopCommit uint64
	select {
	case <-applyEntered:
		noopCommit = <-applyCommitIndex
	case <-ctx.Done():
		t.Fatal("ReadState所在Ready的真实noop没有进入DB提交屏障")
	}
	if noopCommit > readyCommit {
		t.Fatalf("真实noop不在含ReadState的Ready提交范围内: noopCommit=%d readyCommit=%d", noopCommit, readyCommit)
	}
	select {
	case got := <-resultCh:
		t.Fatalf("对应真实DB apply仍阻塞时ReadIndex提前交付: %+v %v", got.proof, got.err)
	case <-time.After(30 * time.Millisecond):
	}
	openApply()
	select {
	case got := <-resultCh:
		if got.err != nil || got.proof.ReadIndex != index || got.proof.AppliedIndex < index || got.proof.AppliedIndex < noopCommit {
			t.Fatalf("真实DB apply完成后的ReadIndex证明不满足屏障: read=%d noopCommit=%d proof=%+v err=%v", index, noopCommit, got.proof, got.err)
		}
	case <-ctx.Done():
		t.Fatal("释放真实DB commit后读取未交付")
	}
}
