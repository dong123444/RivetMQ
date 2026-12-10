package metaraft

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/metastore"
	"go.etcd.io/raft/v3/raftpb"
)

func TestMetaLocalElectionsCountsOnlyCurrentProcessSelfVoteAndRecoverySeedsHighwater(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	dir := t.TempDir()
	options := Options{DataDir: dir, Identity: m2bIdentity(1), ManualTicks: true}
	r, err := Open(options)
	if err != nil {
		t.Fatal(err)
	}
	firstRunner := r
	t.Cleanup(func() {
		closeCtx, stop := context.WithTimeout(context.Background(), 3*time.Second)
		defer stop()
		_ = firstRunner.Close(closeCtx)
	})
	if err = m2bElectUntilReady(ctx, r, 1); err != nil {
		t.Fatal(err)
	}
	status := r.Status()
	if got := status.LocalElections; got != 1 {
		t.Fatalf("真实RF1自投票新任期应计一次，得到 %d", got)
	}
	if status.Term == 0 || !status.Leader || !status.Ready {
		t.Fatalf("RF1未形成真实ready任期: %+v", status)
	}
	if err = r.Close(ctx); err != nil {
		t.Fatal(err)
	}

	r, err = Open(options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		closeCtx, stop := context.WithTimeout(context.Background(), 3*time.Second)
		defer stop()
		_ = r.Close(closeCtx)
	})
	if got := r.Status().LocalElections; got != 0 {
		t.Fatalf("恢复HardState任期仅初始化highwater，不应计入新进程选举，得到 %d", got)
	}
	if r.Status().Term < status.Term {
		t.Fatalf("重启后任期低于恢复highwater: before=%d after=%d", status.Term, r.Status().Term)
	}
}

func TestMetaLocalElectionsAutoTickAndFollowerPreVoteOrOtherVoteDoNotCount(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	r, err := Open(Options{DataDir: t.TempDir(), Identity: m2bIdentity(1), TickInterval: 5 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		closeCtx, stop := context.WithTimeout(context.Background(), 3*time.Second)
		defer stop()
		_ = r.Close(closeCtx)
	})
	deadline := time.NewTimer(8 * time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for !r.Status().Ready || !r.Status().Leader {
		select {
		case <-ctx.Done():
			t.Fatal("Meta RF1自动Tick未真实完成选举")
		case <-deadline.C:
			t.Fatal("Meta RF1自动Tick选举超时")
		case <-ticker.C:
		}
	}
	if got := r.Status().LocalElections; got != 1 {
		t.Fatalf("Meta自动Tick的真实自投票新任期应计一次，得到 %d", got)
	}

	peerRunner, err := Open(Options{DataDir: t.TempDir(), Identity: m2bRF3Identity(1), ManualTicks: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		closeCtx, stop := context.WithTimeout(context.Background(), 3*time.Second)
		defer stop()
		_ = peerRunner.Close(closeCtx)
	})
	if tickErr := peerRunner.Tick(ctx); tickErr != nil {
		t.Fatalf("Meta RF3初始Tick排空bootstrap Ready失败: %v", tickErr)
	}
	baseline, _, err := peerRunner.memory.InitialState()
	if err != nil {
		t.Fatal(err)
	}
	lastIndex, err := peerRunner.memory.LastIndex()
	if err != nil {
		t.Fatal(err)
	}
	lastTerm, err := peerRunner.memory.Term(lastIndex)
	if err != nil {
		t.Fatal(err)
	}
	messages := []raftpb.Message{
		{Type: raftpb.MsgPreVote, From: 2, To: 1, Term: 10},
		{Type: raftpb.MsgVote, From: 2, To: 1, Term: 10, Index: lastIndex, LogTerm: lastTerm},
		{Type: raftpb.MsgApp, From: 2, To: 1, Term: 11, Index: lastIndex, LogTerm: lastTerm},
	}
	for i, message := range messages {
		if stepErr := peerRunner.Step(ctx, message); stepErr != nil {
			t.Fatalf("Meta接收有效follow/预投票/他人选票消息失败: %v", stepErr)
		}
		hardState, _, stateErr := peerRunner.memory.InitialState()
		if stateErr != nil {
			t.Fatal(stateErr)
		}
		switch i {
		case 0:
			if hardState != baseline {
				t.Fatalf("Meta预投票不得改变HardState: before=%+v after=%+v", baseline, hardState)
			}
		case 1:
			if hardState.Term != 10 || hardState.Vote != 2 {
				t.Fatalf("Meta有效日志匹配的选票未记录为投给其他副本: term=%d vote=%d", hardState.Term, hardState.Vote)
			}
		case 2:
			if hardState.Term != 11 || hardState.Vote == 1 {
				t.Fatalf("Meta更高任期跟随未形成非自投票HardState: term=%d vote=%d", hardState.Term, hardState.Vote)
			}
		}
	}
	if got := peerRunner.Status().LocalElections; got != 0 {
		t.Fatalf("Meta更高任期跟随、预投票或投票给他人不计本地选举，得到 %d", got)
	}
}

func TestMetaQuorumObservationRequiresCompletedReadProofAndUsesRequestStartTTL(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	var armed atomic.Bool
	readSeen := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	openRelease := func() { releaseOnce.Do(func() { close(release) }) }
	r, err := Open(Options{DataDir: t.TempDir(), Identity: m2bIdentity(1), ManualTicks: true, Hook: func(point metastore.Point) error {
		if point == metastore.AfterReadState && armed.Load() {
			select {
			case <-readSeen:
			default:
				close(readSeen)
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
			t.Errorf("关闭Meta runner失败: %v", closeErr)
		}
	}()
	if err = m2bElectUntilReady(ctx, r, 1); err != nil {
		t.Fatal(err)
	}
	initial := r.Status()
	if initial.QuorumKnown {
		t.Fatal("真实ReadProof之前quorum必须unknown")
	}
	request := ReadRequest{RequestID: [16]byte{0x91}, Query: metastore.Query{Kind: metastore.QueryMeta}}
	started := time.Now()
	proof, err := driveMetaReadForObservation(ctx, r, request)
	if err != nil || proof.ReadIndex == 0 || proof.AppliedIndex < proof.ReadIndex || proof.CommitIndex < proof.ReadIndex {
		t.Fatalf("真实RF1 ReadProof不完整: read=%d applied=%d commit=%d err=%v", proof.ReadIndex, proof.AppliedIndex, proof.CommitIndex, err)
	}
	status := r.Status()
	if !status.QuorumKnown {
		t.Fatal("成功完成且匹配的真实ReadProof应产生短期quorum观察")
	}
	if got := status.QuorumReadIndex; got != proof.ReadIndex {
		t.Fatalf("quorum观察ReadIndex与真实证明不符: got=%d proof=%d", got, proof.ReadIndex)
	}
	if got := status.QuorumTerm; got != proof.ObservedTerm {
		t.Fatalf("quorum观察任期与真实证明不符: got=%d proof=%d", got, proof.ObservedTerm)
	}
	if got := status.QuorumLeaderSession; got != status.LeaderSession {
		t.Fatalf("quorum观察未绑定成功读取时的leader session: observed=%d status=%d", got, status.LeaderSession)
	}
	previousStart := status.QuorumRequestStarted
	local, localErr := r.ReadLocal(ctx, metastore.Query{Kind: metastore.QueryMeta})
	if localErr != nil || local.AppliedIndex == 0 {
		t.Fatalf("Meta本地读取负控无效: applied=%d err=%v", local.AppliedIndex, localErr)
	}
	localStatus := r.Status()
	if !localStatus.QuorumKnown || localStatus.QuorumReadIndex != proof.ReadIndex || localStatus.QuorumRequestStarted != previousStart {
		t.Fatal("Meta本地applied读取不能产生或刷新ReadProof quorum观察")
	}
	if age := time.Since(started); age >= 5*time.Second {
		t.Fatalf("正常RF1 ReadProof耗时异常，TTL用例无法区分请求起点: %s", age)
	}

	armed.Store(true)
	readResult := make(chan error, 1)
	stopTicks := make(chan struct{})
	ticksDone := make(chan struct{})
	var stopTicksOnce sync.Once
	go func() {
		defer close(ticksDone)
		for {
			select {
			case <-stopTicks:
				return
			default:
			}
			if tickErr := r.Tick(ctx); tickErr != nil {
				return
			}
			time.Sleep(time.Millisecond)
		}
	}()
	stopTicking := func() { stopTicksOnce.Do(func() { close(stopTicks) }) }
	t.Cleanup(func() {
		openRelease()
		stopTicking()
		timer := time.NewTimer(3 * time.Second)
		defer timer.Stop()
		select {
		case <-ticksDone:
		case <-timer.C:
			t.Error("ReadIndex测试Tick驱动未在释放hook后退出")
		}
	})
	go func() {
		_, readErr := r.ReadLinearizable(ctx, ReadRequest{RequestID: [16]byte{0x92}, Query: metastore.Query{Kind: metastore.QueryMeta}})
		readResult <- readErr
	}()
	for {
		select {
		case <-readSeen:
			goto readStateSeen
		case err := <-readResult:
			t.Fatalf("ReadIndex在抵达ReadState屏障前结束: %v", err)
		case <-ctx.Done():
			t.Fatal("第二个ReadIndex未抵达真实ReadState屏障")
		case <-time.After(time.Millisecond):
		}
	}
readStateSeen:
	// ReadState屏障晚于请求真正进入owner，故从这里再等待完整TTL不会早于请求起点。
	readStateReached := time.Now()
	pendingStatus := r.Status()
	if !pendingStatus.QuorumKnown || pendingStatus.QuorumReadIndex != proof.ReadIndex || pendingStatus.QuorumRequestStarted != previousStart {
		t.Fatal("ReadState已匹配但ReadProof尚未完成时，不得用未完成请求刷新旧观察")
	}
	// Meta runner 当前没有可注入单调时钟；在请求起点之后等待超过完整TTL，
	// 用真实计时器验证晚完成不能把成功观察的期限从响应时刻重新起算。
	wait := time.Until(readStateReached.Add(5 * time.Second))
	if wait > 0 {
		timer := time.NewTimer(wait)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			t.Fatal("等待quorum observation TTL时测试deadline到期")
		}
	}
	openRelease()
	stopTicking()
	timer := time.NewTimer(3 * time.Second)
	select {
	case <-ticksDone:
		timer.Stop()
	case <-timer.C:
		t.Fatal("释放ReadState后Tick驱动未退出")
	}
	select {
	case readErr := <-readResult:
		if readErr != nil {
			t.Fatalf("释放ReadState屏障后读取失败: %v", readErr)
		}
	case <-ctx.Done():
		t.Fatal("释放ReadState屏障后读取未完成")
	}
	if r.Status().QuorumKnown || r.Status().QuorumRemaining != 0 {
		t.Fatal("从ReadIndex请求开始已超5秒，晚完成不能发布known quorum")
	}
}

func TestMetaQuorumObservationDoesNotSurviveCurrentTermChange(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	mesh := &m2bMesh{runners: make(map[uint64]*Runner), queues: make(map[uint64][]meshMessage)}
	for replica := uint64(1); replica <= 3; replica++ {
		runner, err := Open(Options{DataDir: t.TempDir(), Identity: m2bRF3Identity(replica), Transport: mesh, ManualTicks: true})
		if err != nil {
			t.Fatalf("打开Meta RF3副本%d失败: %v", replica, err)
		}
		mesh.runners[replica] = runner
		current := runner
		t.Cleanup(func() {
			closeCtx, stop := context.WithTimeout(context.Background(), 3*time.Second)
			defer stop()
			_ = current.Close(closeCtx)
		})
	}
	var leader *Runner
	if err := m2bWait(ctx, mesh, func() bool {
		leader = m2bReadyLeader(mesh)
		return leader != nil
	}); err != nil {
		t.Fatalf("等待Meta RF3真实leader失败: %v", err)
	}
	proof, err := m2bReadLinearizable(ctx, mesh, leader, ReadRequest{RequestID: [16]byte{0xA1}, Query: metastore.Query{Kind: metastore.QueryMeta}})
	if err != nil || proof.ReadIndex == 0 || proof.AppliedIndex < proof.ReadIndex {
		t.Fatalf("Meta RF3 quorum ReadProof失败: read=%d applied=%d err=%v", proof.ReadIndex, proof.AppliedIndex, err)
	}
	if !leader.Status().QuorumKnown {
		t.Fatal("真实RF3 ReadProof完成后应产生短期quorum观察")
	}
	term := leader.Status().Term
	from := uint64(1)
	if from == leader.identity.ReplicaID {
		from = 2
	}
	if err = leader.Step(ctx, raftpb.Message{Type: raftpb.MsgApp, From: from, To: leader.identity.ReplicaID, Term: term + 1}); err != nil {
		t.Fatalf("Meta注入固定成员更高任期AppendEntries失败: %v", err)
	}
	if leader.Status().Term != term+1 {
		t.Fatalf("Meta高任期消息未改变term: before=%d after=%d", term, leader.Status().Term)
	}
	if leader.Status().QuorumKnown {
		t.Fatal("Meta成功ReadProof观察不得跨当前任期变化继续报告known")
	}
}

func driveMetaReadForObservation(ctx context.Context, runner *Runner, request ReadRequest) (ReadProof, error) {
	type response struct {
		proof ReadProof
		err   error
	}
	result := make(chan response, 1)
	go func() {
		proof, err := runner.ReadLinearizable(ctx, request)
		result <- response{proof: proof, err: err}
	}()
	for {
		select {
		case got := <-result:
			return got.proof, got.err
		default:
		}
		if err := runner.Tick(ctx); err != nil {
			return ReadProof{}, err
		}
		select {
		case got := <-result:
			return got.proof, got.err
		case <-ctx.Done():
			return ReadProof{}, ctx.Err()
		case <-time.After(time.Millisecond):
		}
	}
}
