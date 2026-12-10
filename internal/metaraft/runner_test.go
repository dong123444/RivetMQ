package metaraft

import (
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/metastore"
	"go.etcd.io/raft/v3/raftpb"
)

func TestMetaRaftStepRejectsAsyncResponsesAndSnapshotFields(t *testing.T) {
	for _, m := range []raftpb.Message{
		{From: 2, To: 1, Type: raftpb.MsgHeartbeat, Responses: []raftpb.Message{{Type: raftpb.MsgApp}}},
		{From: 2, To: 1, Type: raftpb.MsgApp, Snapshot: &raftpb.Snapshot{}},
	} {
		if err := validateMessage(m, m2bRF3Identity(1), DefaultLimits()); err == nil {
			t.Fatal("同步内部传输接纳了额外异步响应或快照字段")
		}
	}
}

func TestMetaRaftRunnerRejectsInvalidIdentityBeforeOpeningStorage(t *testing.T) {
	dir := t.TempDir() + `\node`
	_, err := Open(Options{DataDir: dir, Identity: metastore.Identity{}})
	if err == nil {
		t.Fatal("无效身份被接受")
	}
}

func TestMetaRaftPartialStoreLimitsAreNormalized(t *testing.T) {
	got, err := normalizeRuntimeLimits(Limits{Store: metastore.Limits{MaxRuns: 3, MaxLogBytes: 4096}})
	if err != nil {
		t.Fatalf("部分 Store limits 被拒绝: %v", err)
	}
	defaults := metastore.DefaultLimits()
	if got.Store.MaxRuns != 3 || got.Store.MaxLogBytes != 4096 {
		t.Fatalf("显式 Store limits 被覆盖: %+v", got.Store)
	}
	if got.Store.MaxLogEntries != defaults.MaxLogEntries || got.Store.MaxRecoveryBytes != defaults.MaxRecoveryBytes || got.Store.MaxWALSegments != defaults.MaxWALSegments {
		t.Fatalf("Store 零字段未逐项补默认值: got=%+v defaults=%+v", got.Store, defaults)
	}
}

func TestMetaRaftOptionsRejectNegativeLimitsAndNormalizeZeros(t *testing.T) {
	if _, err := normalizeRuntimeLimits(Limits{Store: metastore.Limits{MaxRuns: -1}}); err == nil {
		t.Fatal("负 Store 限制被接受")
	}
	if _, err := normalizeRuntimeLimits(Limits{InboxCapacity: -1}); err == nil {
		t.Fatal("负运行时限制被接受")
	}
	got, err := normalizeRuntimeLimits(Limits{OperationTimeout: time.Second, Store: metastore.Limits{MaxRuns: 7}})
	if err != nil {
		t.Fatalf("零值字段的部分配置被拒绝: %v", err)
	}
	defaults := DefaultLimits()
	if got.InboxCapacity != defaults.InboxCapacity || got.MaxPendingReads != defaults.MaxPendingReads || got.MaxMessageEntries != 256 || got.Store.MaxRuns != 7 {
		t.Fatalf("零值没有按字段填充默认值: %+v", got)
	}
}

func TestMetaRaftLimitsUseLockedDefaults(t *testing.T) {
	limits := DefaultLimits()
	if limits.InboxCapacity != 128 || limits.MaxPendingProposals != 128 || limits.MaxPendingReads != 256 || limits.MaxMessageEntries != 256 {
		t.Fatalf("请求/消息默认上限错误: %+v", limits)
	}
	if limits.MaxPendingBytes != 16<<20 || limits.MaxUncommittedBytes != 16<<20 || limits.MaxMessageBytes != 16<<20 {
		t.Fatalf("字节默认上限错误: %+v", limits)
	}
	if limits.OperationTimeout.Seconds() != 60 {
		t.Fatalf("操作预算错误: %s", limits.OperationTimeout)
	}
}
