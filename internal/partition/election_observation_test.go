package partition

import (
	"context"
	"testing"
	"time"

	"go.etcd.io/raft/v3/raftpb"
)

func TestPartitionLocalElectionsCountsSelfVoteOnceAndRecoveryOnlySeedsHighwater(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	dir := t.TempDir()
	options := Options{DataDir: dir, Identity: runnerIdentity([]uint64{1}, 1), ManualTicks: true}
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
	if err = r.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	if !r.Status().Leader || !r.Status().Ready {
		t.Fatalf("RF1真实Campaign未成为ready leader: %+v", r.Status())
	}
	if got := r.Status().LocalElections; got != 1 {
		t.Fatalf("RF1真实自投票新任期应计一次，得到 %d", got)
	}
	status := r.Status()
	if status.Term == 0 {
		t.Fatal("RF1选举未形成真实非零任期")
	}
	if err = r.Close(ctx); err != nil {
		t.Fatal(err)
	}

	// 恢复的 HardState.Term 只作为 highwater；重启本身不算本进程选举。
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
		t.Fatalf("恢复HardState自投票不能计入本进程选举，得到 %d", got)
	}
	if r.Status().Term < status.Term {
		t.Fatalf("重启后任期低于恢复的highwater: before=%d after=%d", status.Term, r.Status().Term)
	}
}

func TestPartitionLocalElectionsAutoTickAndFollowerPreVoteOrOtherVoteDoNotCount(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	r, err := Open(Options{DataDir: t.TempDir(), Identity: runnerIdentity([]uint64{1}, 1), TickInterval: 5 * time.Millisecond})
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
			t.Fatal("RF1自动Tick未真实完成选举")
		case <-deadline.C:
			t.Fatal("RF1自动Tick选举超时")
		case <-ticker.C:
		}
	}
	if got := r.Status().LocalElections; got != 1 {
		t.Fatalf("自动Tick的真实自投票新任期应计一次，得到 %d", got)
	}

	// 单副本 RawNode 的成员表不接受外部节点，另用三副本 owner 验证跟随、预投票、投给他人不增加本地选举数。
	h := newHarness(t, []uint64{1, 2, 3})
	t.Cleanup(func() { h.close(t) })
	peer := h.nodes[1]
	if tickErr := peer.Tick(h.ctx); tickErr != nil {
		t.Fatalf("分区RF3初始Tick排空bootstrap Ready失败: %v", tickErr)
	}
	baseline, _, err := peer.memory.InitialState()
	if err != nil {
		t.Fatal(err)
	}
	lastIndex, err := peer.memory.LastIndex()
	if err != nil {
		t.Fatal(err)
	}
	lastTerm, err := peer.memory.Term(lastIndex)
	if err != nil {
		t.Fatal(err)
	}
	messages := []raftpb.Message{
		{Type: raftpb.MsgPreVote, From: 2, To: 1, Term: 10},
		{Type: raftpb.MsgVote, From: 2, To: 1, Term: 10, Index: lastIndex, LogTerm: lastTerm},
		{Type: raftpb.MsgApp, From: 2, To: 1, Term: 11, Index: lastIndex, LogTerm: lastTerm},
	}
	for i, message := range messages {
		if stepErr := peer.Step(h.ctx, message); stepErr != nil {
			t.Fatalf("投递有效的 follower/预投票/他人选票消息失败: %v", stepErr)
		}
		hardState, _, stateErr := peer.memory.InitialState()
		if stateErr != nil {
			t.Fatal(stateErr)
		}
		switch i {
		case 0:
			if hardState != baseline {
				t.Fatalf("预投票不得改变HardState: before=%+v after=%+v", baseline, hardState)
			}
		case 1:
			if hardState.Term != 10 || hardState.Vote != 2 {
				t.Fatalf("有效日志匹配的选票未记录为投给其他副本: term=%d vote=%d", hardState.Term, hardState.Vote)
			}
		case 2:
			if hardState.Term != 11 || hardState.Vote == 1 {
				t.Fatalf("更高任期跟随消息未形成非自投票HardState: term=%d vote=%d", hardState.Term, hardState.Vote)
			}
		}
	}
	if got := peer.Status().LocalElections; got != 0 {
		t.Fatalf("更高任期跟随、预投票或投票给他人不计为本地选举，得到 %d", got)
	}
}
