package metaraft

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/metalog"
	"github.com/dong123444/RivetMQ/internal/metastore"
	raft "go.etcd.io/raft/v3"
)

// 同步单 owner 夹具使用真实 RawNode、WAL 和 DB；只控制 Ready/apply 的推进时机。
func TestMetaRaftRealReadStateCannotCompleteBeforeBlockedApply(t *testing.T) {
	id := m2bIdentity(1)
	dir, err := metastore.OpenDirectory(filepath.Join(t.TempDir(), "read-apply"), id)
	if err != nil {
		t.Fatal(err)
	}
	var armed atomic.Bool
	readSeen, applySeen, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	hook := func(p metastore.Point) error {
		if armed.Load() {
			switch p {
			case metastore.AfterReadState:
				close(readSeen)
			case metastore.BeforeDBCommit:
				close(applySeen)
				<-release
			}
		}
		return nil
	}
	w, _, err := metastore.OpenWAL(dir, hook)
	if err != nil {
		_ = dir.Close()
		t.Fatal(err)
	}
	s, err := metastore.OpenFreshState(filepath.Join(dir.RunDir(), "state.db"), id, hook)
	if err != nil {
		_ = w.Close()
		_ = dir.Close()
		t.Fatal(err)
	}
	memory := raft.NewMemoryStorage()
	raw, err := raft.NewRawNode(&raft.Config{ID: 1, ElectionTick: 10, HeartbeatTick: 1, Storage: limitedStorage{memory}, MaxInflightMsgs: 256, MaxSizePerMsg: 1 << 20, ReadOnlyOption: raft.ReadOnlySafe, CheckQuorum: true, PreVote: true, DisableProposalForwarding: true})
	if err != nil {
		_ = s.Close()
		_ = w.Close()
		_ = dir.Close()
		t.Fatal(err)
	}
	r := &Runner{options: Options{Identity: id, Limits: DefaultLimits(), Hook: hook}, identity: id, directory: dir, wal: w, store: s, memory: memory, raw: raw, runID: dir.RunID(), epoch: 1,
		pendingReads: make(map[uint64]*pendingRead), pendingProposals: make(map[uint64]pendingProposal), readReservations: make(map[uint64][48]byte),
		readWaiters: make(map[chan readReply]struct{}), proposalWaiters: make(map[chan Outcome]struct{}), transportQueue: make(chan transportItem, 128)}
	r.wireEpoch.Store(1)
	var draining chan error
	defer func() {
		unblock()
		if draining != nil {
			<-draining
		}
		r.ioWG.Wait()
		_ = s.Close()
		_ = w.Close()
		_ = dir.Close()
	}()
	if err = raw.Bootstrap([]raft.Peer{{ID: 1}}); err != nil {
		t.Fatal(err)
	}
	if err = r.drainReady(); err != nil {
		t.Fatal(err)
	}
	if err = raw.Campaign(); err != nil {
		t.Fatal(err)
	}
	if err = r.drainReady(); err != nil {
		t.Fatal(err)
	}
	if !r.genesisApplied() {
		t.Fatal("真实夹具未提交 Genesis")
	}
	before := r.appliedIndex
	accept := make(chan proposeReply, 1)
	r.handlePropose(proposeCommand{ctx: context.Background(), cmd: m2bRegisterNodeCommand("read-after-apply", 24001), gate: &acceptanceGate{}, reply: accept})
	proposal := <-accept
	if proposal.err != nil || proposal.proposal.Origin == (metalog.Origin{}) {
		t.Fatalf("未接纳真实提议: %+v", proposal)
	}
	// 第一个 Ready 只同步新 entry；Advance 的真实自确认使 commit 前进，DB 尚未应用它。
	rd := raw.Ready()
	if len(rd.CommittedEntries) != 0 || len(rd.Entries) != 1 {
		t.Fatalf("夹具未获得先持久、后自确认的 Ready: %+v", rd)
	}
	if err = w.Persist(rd.HardState, rd.Entries); err != nil {
		t.Fatal(err)
	}
	if err = memory.Append(rd.Entries); err != nil {
		t.Fatal(err)
	}
	if !raft.IsEmptyHardState(rd.HardState) {
		if err = memory.SetHardState(rd.HardState); err != nil {
			t.Fatal(err)
		}
	}
	r.persistedIndex = rd.Entries[0].Index
	raw.Advance(rd)
	if raw.BasicStatus().Commit <= before {
		t.Fatal("真实自确认未推进 commit")
	}
	reply := make(chan readReply, 1)
	r.handleLinearRead(linearReadCommand{ctx: context.Background(), read: ReadRequest{RequestID: [16]byte{11}, Query: metastore.Query{Kind: metastore.QueryNode, NodeUID: "read-after-apply"}}, reply: reply})
	armed.Store(true)
	draining = make(chan error, 1)
	go func() { draining <- r.drainReady() }()
	select {
	case <-applySeen:
	case <-time.After(5 * time.Second):
		t.Fatal("没有进入真实 DB apply 阻塞")
	}
	select {
	case <-readSeen:
	default:
		t.Fatal("apply 前尚未登记真实 ReadState")
	}
	select {
	case value := <-reply:
		t.Fatalf("ReadState 已到但 apply 未完成时回答了读取: %+v", value)
	default:
	}
	unblock()
	if err = <-draining; err != nil {
		t.Fatal(err)
	}
	draining = nil
	value := <-reply
	if value.err != nil || value.proof.ReadIndex <= before || value.proof.AppliedIndex < value.proof.ReadIndex || value.proof.CommitIndex < value.proof.ReadIndex || value.proof.Value.Node == nil || value.proof.Value.Node.UID != "read-after-apply" {
		t.Fatalf("apply 完成后真实读证明不完整: %+v", value)
	}
}

func TestMetaRaftCanceledQuorumReadsRemainBoundedUntilReadStateOrLeaderChange(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	mesh := &m2bMesh{runners: make(map[uint64]*Runner), queues: make(map[uint64][]meshMessage)}
	limits := DefaultLimits()
	limits.MaxPendingReads = 2
	for id := uint64(1); id <= 3; id++ {
		r, err := Open(Options{DataDir: fmt.Sprintf("%s\\read-cap-%d", t.TempDir(), id), Identity: m2bRF3Identity(id), Limits: limits, ManualTicks: true, Transport: mesh})
		if err != nil {
			t.Fatal(err)
		}
		defer r.Close(context.Background())
		mesh.runners[id] = r
	}
	if err := m2bWait(ctx, mesh, func() bool { return m2bReadyLeader(mesh) != nil }); err != nil {
		t.Fatal(err)
	}
	leader := m2bReadyLeader(mesh)
	mesh.mu.Lock()
	mesh.drop = true
	mesh.queues = make(map[uint64][]meshMessage)
	mesh.mu.Unlock()
	for i := 0; i < 2; i++ {
		readCtx, cancelRead := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() {
			_, err := leader.ReadLinearizable(readCtx, ReadRequest{RequestID: [16]byte{9}, Query: metastore.Query{Kind: metastore.QueryMeta}})
			done <- err
		}()
		for leader.Status().PendingReads != 1 {
			select {
			case err := <-done:
				cancelRead()
				t.Fatalf("未登记读取: %v", err)
			case <-ctx.Done():
				cancelRead()
				t.Fatal(ctx.Err())
			case <-time.After(time.Millisecond):
			}
		}
		cancelRead()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatalf("取消读取: %v", err)
		}
		for leader.Status().PendingReads != 0 {
			select {
			case <-ctx.Done():
				t.Fatal("取消请求未清理")
			case <-time.After(time.Millisecond):
			}
		}
	}
	short, cancelShort := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancelShort()
	_, err := leader.ReadLinearizable(short, ReadRequest{RequestID: [16]byte{9}, Query: metastore.Query{Kind: metastore.QueryMeta}})
	if !errors.Is(err, ErrResourceBlocked) {
		t.Fatalf("未确认 ReadIndex 必须保留容量，拒绝第三个请求: %v", err)
	}
	if local, err := leader.ReadLocal(ctx, metastore.Query{Kind: metastore.QueryMeta}); err != nil || !local.Value.Found {
		t.Fatalf("读门禁不应停用本地查询: %+v %v", local, err)
	}
	mesh.mu.Lock()
	mesh.drop = false
	mesh.mu.Unlock()
	if err = m2bWait(ctx, mesh, func() bool { return !leader.Status().ResourceBlocked }); err != nil {
		t.Fatalf("quorum恢复后读槽未释放: %v", err)
	}
	proof, err := m2bReadLinearizable(ctx, mesh, leader, ReadRequest{RequestID: [16]byte{9}, Query: metastore.Query{Kind: metastore.QueryMeta}})
	if err != nil || proof.RequestID != ([16]byte{9}) || proof.RunID != leader.Status().RunID || proof.ReadIndex == 0 || proof.AppliedIndex < proof.ReadIndex {
		t.Fatalf("同外部nonce的新请求不能误用旧回复: %+v %v", proof, err)
	}
}

// 此用例只检查内部 ReadState 关联与 applied 门槛，真正 quorum 证据由 RF3 harness 提供。
func TestMetaRaftReadStateMatchesFullContextAndWaitsForApplied(t *testing.T) {
	r := &Runner{identity: m2bIdentity(1), runID: [16]byte{4}, epoch: 3, leaderSession: 5, appliedIndex: 8,
		options: Options{Limits: DefaultLimits()}, pendingReads: make(map[uint64]*pendingRead),
		pendingProposals: make(map[uint64]pendingProposal), readWaiters: make(map[chan readReply]struct{})}
	reply := make(chan readReply, 1)
	p := &pendingRead{requestID: [16]byte{6}, sequence: 7, runID: r.runID, session: 5, epoch: 3, term: 2, ctx: context.Background(), reply: reply}
	r.pendingReads[7] = p
	r.readWaiters[reply] = struct{}{}
	request := make([]byte, 48)
	copy(request[:16], r.runID[:])
	binary.BigEndian.PutUint64(request[16:24], 5)
	binary.BigEndian.PutUint64(request[24:32], 7)
	copy(request[32:], p.requestID[:])
	for _, offset := range []int{0, 23, 31, 32} {
		stale := append([]byte(nil), request...)
		stale[offset] ^= 1
		r.registerReadState(raft.ReadState{Index: 9, RequestCtx: stale})
		if p.readIndex != 0 {
			t.Fatalf("错误 context 的 ReadState 满足请求: offset=%d", offset)
		}
	}
	r.registerReadState(raft.ReadState{Index: 9, RequestCtx: request})
	if p.readIndex != 9 {
		t.Fatal("完整匹配 context 未登记 ReadIndex")
	}
	if err := r.deliverReadyReads(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-reply:
		t.Fatal("applied 尚未到 ReadIndex 即交付结果")
	default:
	}
	r.registerReadState(raft.ReadState{Index: 8, RequestCtx: request})
	if p.readIndex != 9 {
		t.Fatal("乱序重复 ReadState 降低已登记 ReadIndex")
	}
	r.cancelRead(7, context.Canceled)
	<-reply
	r.registerReadState(raft.ReadState{Index: 10, RequestCtx: request})
	if len(r.pendingReads) != 0 {
		t.Fatal("迟到 ReadState 恢复已取消请求")
	}
}

func TestMetaRaftCanceledLinearReadReleasesPendingState(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	block := atomic.Bool{}
	entered := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseHook := func() { releaseOnce.Do(func() { close(release) }) }
	defer releaseHook()
	var once atomic.Bool
	hook := func(point metastore.Point) error {
		if point == metastore.BeforeReadQuery && block.Load() && once.CompareAndSwap(false, true) {
			close(entered)
			<-release
		}
		return nil
	}
	runner, err := Open(Options{DataDir: t.TempDir() + `\read-cancel`, Identity: m2bIdentity(1), ManualTicks: true, Hook: hook})
	if err != nil {
		t.Fatal(err)
	}
	defer runner.Close(context.Background())
	if err := m2bElectUntilReady(ctx, runner, 1); err != nil {
		t.Fatalf("RF1 未 ready: %v", err)
	}
	block.Store(true)
	readCtx, cancelRead := context.WithCancel(ctx)
	readDone := make(chan error, 1)
	go func() {
		_, err := runner.ReadLinearizable(readCtx, ReadRequest{RequestID: [16]byte{3}, Query: metastore.Query{Kind: metastore.QueryMeta}})
		readDone <- err
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("ReadIndex 未到达可控查询边界")
	}
	cancelRead()
	if err := <-readDone; err == nil {
		t.Fatal("取消的线性读取返回成功")
	}
	releaseHook()
	deadline := time.Now().Add(time.Second)
	for runner.Status().PendingReads != 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if pending := runner.Status().PendingReads; pending != 0 {
		t.Fatalf("取消读取未收敛，仍有 %d 个 pending", pending)
	}
}
