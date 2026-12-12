package partition

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/storage"
	"go.etcd.io/raft/v3/raftpb"
)

func cooldownWindowFixture(t *testing.T, hook storage.Hook) (*timerEngine, *recoveryResources, *testMonoClock) {
	t.Helper()
	id := runnerIdentity([]uint64{1}, 1)
	root := t.TempDir()
	writeCapabilityWAL(t, root, id, true, false, false)
	res, err := recoverResources(root, id, hook, 10, 1)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := closeRecoveryResources(res); err != nil {
			t.Error(err)
		}
	})
	clock := &testMonoClock{}
	engine := newTimerEngine(clock, id.Scope)
	if err := engine.rebuild(1, 1, res.state); err != nil {
		t.Fatal(err)
	}
	return engine, res, clock
}

func applyCooldownCommand(t *testing.T, e *timerEngine, res *recoveryResources, cmd queue.Command) queue.Result {
	t.Helper()
	meta, err := res.state.Meta()
	if err != nil {
		t.Fatal(err)
	}
	cmd.QueueUID, cmd.PartitionUID = res.directory.Identity().Scope.QueueUID, res.directory.Identity().Scope.PartitionUID
	source := *capabilityWALSource(capabilityWALInput(res.directory.Identity()))
	if cmd.Kind == queue.CmdRetryReady || cmd.Kind == queue.CmdMarkRedriveEligible || cmd.Kind == queue.CmdPruneTerminalReceipts || cmd.Kind == queue.CmdPruneAuditRecords || cmd.Kind == queue.CmdPruneAdminActions {
		source = queue.DataExecutionSource{SystemOperation: cmd.Kind}
	}
	out, err := res.state.ApplyCommand(raftpb.Entry{Index: meta.AppliedIndex + 1, Term: 1}, cmd, res.body, source)
	if err != nil || out.Result.Code != queue.CodeApplied {
		t.Fatal("冷却夹具真实命令未应用", out.Result.Code, err)
	}
	if err := e.apply(out.Effects); err != nil {
		t.Fatal(err)
	}
	return out.Result
}

func enterCooldownDLQ(t *testing.T, e *timerEngine, res *recoveryResources, id queue.EntryID) {
	t.Helper()
	applyCooldownCommand(t, e, res, queue.Command{Kind: queue.CmdClaim, EntryID: id, Claim: &queue.ClaimInput{ExpectedReadySequence: id.Position, TokenHash: queue.TokenHash{3}, LeaseDuration: queue.DefaultTaskPolicy(1).LeaseDuration}})
	applyCooldownCommand(t, e, res, queue.Command{Kind: queue.CmdPermanentNACK, EntryID: id, NACK: &queue.NACKInput{TokenHash: queue.TokenHash{3}, ExpectedRevision: 1}})
}

func completeRetentionTask(t *testing.T, e *timerEngine, res *recoveryResources, id queue.EntryID) {
	t.Helper()
	applyCooldownCommand(t, e, res, queue.Command{Kind: queue.CmdClaim, EntryID: id, Claim: &queue.ClaimInput{ExpectedReadySequence: id.Position, TokenHash: queue.TokenHash{3}, LeaseDuration: queue.DefaultTaskPolicy(1).LeaseDuration}})
	applyCooldownCommand(t, e, res, queue.Command{Kind: queue.CmdACK, EntryID: id, ACK: &queue.ACKInput{TokenHash: queue.TokenHash{3}}})
}

func TestRetentionKeepsVerifiedPrefixAfterUnrelatedCommit(t *testing.T) {
	e, res, _ := cooldownWindowFixture(t, nil)
	completeRetentionTask(t, e, res, queue.EntryID{PartitionUID: "p", Position: queue.Position{Index: 4}})
	for range 31 {
		task := applyCooldownCommand(t, e, res, runnerPublish()).EntryID
		completeRetentionTask(t, e, res, task)
	}
	sample := func(clearWindow bool) float64 {
		return testing.AllocsPerRun(5, func() {
			m, _, err := res.state.CommittedView()
			if err != nil {
				t.Fatal(err)
			}
			if err := res.state.ApplyNoop(raftpb.Entry{Index: m.AppliedIndex + 1, Term: 1}); err != nil {
				t.Fatal(err)
			}
			if clearWindow {
				e.retentionSnapshot = nil
			}
			if commands, err := e.dueRetention(0); err != nil || len(commands) != 0 {
				t.Fatalf("未到期窗口返回清理命令：%v %v", commands, err)
			}
		})
	}
	cold := sample(true)
	warm := sample(false)
	if warm*2 >= cold {
		t.Fatalf("无关提交后重读已验证前缀：冷窗口分配 %.0f 次，复用窗口分配 %.0f 次", cold, warm)
	}
}

func TestCooldownDoesNotScanTasksWhenCommittedDLQIsEmpty(t *testing.T) {
	var visits atomic.Int32
	e, res, clock := cooldownWindowFixture(t, func(p storage.Point) error {
		if p == "before_state_task_visit" {
			visits.Add(1)
		}
		return nil
	})
	before := visits.Load()
	for range 3 {
		applyCooldownCommand(t, e, res, runnerPublish())
		if commands, err := e.dueCooldowns(0); err != nil || len(commands) != 0 {
			t.Fatal(commands, err)
		}
	}
	if visits.Load() != before {
		t.Fatalf("无死信时仍扫描任务表 %d 次", visits.Load()-before)
	}
	id := queue.EntryID{PartitionUID: "p", Position: queue.Position{Index: 4}}
	enterCooldownDLQ(t, e, res, id)
	if commands, err := e.dueCooldowns(0); err != nil || len(commands) != 0 || visits.Load() != before+1 {
		t.Fatal("出现首条死信后未恢复扫描", commands, err)
	}
	clock.tick.Store(int64(queue.DefaultTaskPolicy(1).RedriveCooldown))
	if commands, err := e.dueCooldowns(clock.Now()); err != nil || len(commands) != 1 || commands[0].EntryID != id {
		t.Fatal("到期死信未进入冷却候选", commands, err)
	}
}

func TestRetentionReuseElapsedPruneAndNewCandidate(t *testing.T) {
	var reads atomic.Int32
	e, res, _ := cooldownWindowFixture(t, func(p storage.Point) error {
		if p == "before_state_read" {
			reads.Add(1)
		}
		return nil
	})
	completeRetentionTask(t, e, res, queue.EntryID{PartitionUID: "p", Position: queue.Position{Index: 4}})
	base := reads.Load()
	if commands, err := e.dueRetention(0); err != nil || len(commands) != 0 || reads.Load() != base+4 {
		t.Fatal("初始窗口未完整读取", commands, err, reads.Load()-base)
	}
	duration := queue.DefaultTaskPolicy(1).TerminalResultRetention
	if commands, err := e.dueRetention(duration - 1); err != nil || len(commands) != 0 || reads.Load() != base+4 {
		t.Fatal("缓存导致提前清理或重复读取", commands, err)
	}
	commands, err := e.dueRetention(duration)
	if err != nil || len(commands) != 1 || commands[0].Kind != queue.CmdPruneTerminalReceipts || commands[0].Prune.ExpectedWatermark != 0 || commands[0].Prune.Through != 1 {
		t.Fatal("复用窗口未按期选择连续前缀", commands, err)
	}
	if again, err := e.dueRetention(duration); err != nil || !reflect.DeepEqual(commands, again) || reads.Load() != base+4 {
		t.Fatal("同水位选择不稳定", again, err)
	}
	applyCooldownCommand(t, e, res, commands[0])
	base = reads.Load()
	if commands, err := e.dueRetention(duration); err != nil || len(commands) != 0 || reads.Load() != base+4 || e.retentionSnapshot.state.Terminal.PrunedThrough != 1 {
		t.Fatal("清理提交后未更新watermark", commands, err)
	}
	second := applyCooldownCommand(t, e, res, runnerPublish()).EntryID
	completeRetentionTask(t, e, res, second)
	if commands, err := e.dueRetention(duration); err != nil || len(commands) != 0 {
		t.Fatal("新候选继承旧等待资格", commands, err)
	}
	if commands, err := e.dueRetention(2*duration - 1); err != nil || len(commands) != 0 {
		t.Fatal(commands, err)
	}
	commands, err = e.dueRetention(2 * duration)
	if err != nil || len(commands) != 1 || commands[0].Prune.ExpectedWatermark != 1 || commands[0].Prune.Through != 2 {
		t.Fatal("新候选未等待完整保留期", commands, err)
	}
}

func TestRetentionReuseRebuildRestartsWait(t *testing.T) {
	e, res, clock := cooldownWindowFixture(t, nil)
	completeRetentionTask(t, e, res, queue.EntryID{PartitionUID: "p", Position: queue.Position{Index: 4}})
	if _, err := e.dueRetention(0); err != nil {
		t.Fatal(err)
	}
	duration := queue.DefaultTaskPolicy(1).TerminalResultRetention
	clock.tick.Store(int64(duration))
	if err := e.rebuild(2, 2, res.state); err != nil || e.retentionSnapshot != nil {
		t.Fatal("重建继承旧窗口", err)
	}
	if commands, err := e.dueRetention(duration); err != nil || len(commands) != 0 {
		t.Fatal("重建继承旧时限", commands, err)
	}
	if commands, err := e.dueRetention(2 * duration); err != nil || len(commands) != 1 {
		t.Fatal(commands, err)
	}
}

func TestRetentionReuseReadFailuresDiscardSnapshot(t *testing.T) {
	for failAt := int32(1); failAt <= 4; failAt++ {
		t.Run(fmt.Sprint(failAt), func(t *testing.T) {
			var reads, armed atomic.Int32
			cause := errors.New("保留窗口受控读取故障")
			e, res, _ := cooldownWindowFixture(t, func(p storage.Point) error {
				if p == "before_state_read" {
					n := reads.Add(1)
					if n == armed.Load() {
						return cause
					}
				}
				return nil
			})
			if _, err := e.dueRetention(0); err != nil {
				t.Fatal(err)
			}
			completeRetentionTask(t, e, res, queue.EntryID{PartitionUID: "p", Position: queue.Position{Index: 4}})
			armed.Store(reads.Load() + failAt)
			if commands, err := e.dueRetention(0); !errors.Is(err, cause) || len(commands) != 0 || e.retentionSnapshot != nil {
				t.Fatal("不完整窗口获得复用资格", commands, err)
			}
			base := reads.Load()
			armed.Store(0)
			duration := queue.DefaultTaskPolicy(1).TerminalResultRetention
			if commands, err := e.dueRetention(duration); err != nil || len(commands) != 0 || reads.Load() != base+4 || e.retentionSnapshot == nil {
				t.Fatal("失败窗口推进等待或未完整重读", commands, err)
			}
			if commands, err := e.dueRetention(2 * duration); err != nil || len(commands) != 1 {
				t.Fatal("读取恢复后未完整等待", commands, err)
			}
			if err := res.state.Close(); err != nil {
				t.Fatal(err)
			}
			if _, err := e.dueRetention(2 * duration); !errors.Is(err, storage.ErrCommittedViewUnavailable) || e.retentionSnapshot != nil {
				t.Fatal("关闭后仍复用窗口", err)
			}
		})
	}
}

func TestRetentionReuseRejectsMixedCommitPrefix(t *testing.T) {
	var res *recoveryResources
	var armed atomic.Bool
	e, resource, _ := cooldownWindowFixture(t, func(p storage.Point) error {
		if p == "before_state_read" && armed.Swap(false) {
			m, _, err := res.state.CommittedView()
			if err != nil {
				return err
			}
			return res.state.ApplyNoop(raftpb.Entry{Index: m.AppliedIndex + 1, Term: 1})
		}
		return nil
	})
	res = resource
	completeRetentionTask(t, e, res, queue.EntryID{PartitionUID: "p", Position: queue.Position{Index: 4}})
	armed.Store(true)
	if commands, err := e.dueRetention(0); err != nil || len(commands) != 0 || e.retentionSnapshot != nil {
		t.Fatal("接受混合提交前缀", commands, err)
	}
	duration := queue.DefaultTaskPolicy(1).TerminalResultRetention
	if commands, err := e.dueRetention(duration); err != nil || len(commands) != 0 || e.retentionSnapshot == nil {
		t.Fatal("丢弃的混合前缀推进等待起点", commands, err)
	}
	if commands, err := e.dueRetention(2 * duration); err != nil || len(commands) != 1 {
		t.Fatal(commands, err)
	}
}

func TestRetentionReuseCannotCrossStoresAtSameIndex(t *testing.T) {
	e, first, _ := cooldownWindowFixture(t, nil)
	completeRetentionTask(t, e, first, queue.EntryID{PartitionUID: "p", Position: queue.Position{Index: 4}})
	if _, err := e.dueRetention(0); err != nil {
		t.Fatal(err)
	}
	_, second, _ := cooldownWindowFixture(t, nil)
	for index := uint64(5); index <= 6; index++ {
		if err := second.state.ApplyNoop(raftpb.Entry{Index: index, Term: 1}); err != nil {
			t.Fatal(err)
		}
	}
	e.store = second.state
	if commands, err := e.dueRetention(queue.DefaultTaskPolicy(1).TerminalResultRetention); err != nil || len(commands) != 0 || e.retentionSnapshot.store != second.state || len(e.retentionSnapshot.windows[queue.RetentionTerminal]) != 0 {
		t.Fatal("同水位复用另一store的回执", commands, err)
	}
}

func TestRetentionReuseActiveOwnerKeepsAdminActions(t *testing.T) {
	e, res, _ := cooldownWindowFixture(t, nil)
	id := queue.EntryID{PartitionUID: "p", Position: queue.Position{Index: 4}}
	enterCooldownDLQ(t, e, res, id)
	applyCooldownCommand(t, e, res, queue.Command{Kind: queue.CmdDiscard, EntryID: id, Admin: &queue.AdminInput{ExpectedState: queue.StateDLQ, Audit: queue.AuditContext{OwnerGroupUID: e.scope.OwnerGroupUID, ActionID: "retention-discard", Principal: "测试主体", Operation: queue.CmdDiscard, Reason: "验证保留窗口", Policy: queue.DefaultAuditPolicy(1), Target: queue.AdminTarget{QueueUID: e.scope.QueueUID, PartitionUID: e.scope.PartitionUID, EntryID: id, ExpectedState: queue.StateDLQ}}}})
	if _, err := e.dueRetention(0); err != nil {
		t.Fatal(err)
	}
	commands, err := e.dueRetention(queue.DefaultAuditPolicy(1).RetainFor + queue.DefaultTaskPolicy(1).TerminalResultRetention)
	if err != nil || len(commands) != 2 || commands[0].Kind != queue.CmdPruneTerminalReceipts || commands[1].Kind != queue.CmdPruneAuditRecords {
		t.Fatal("活动owner动作被清理或其他流未到期", commands, err)
	}
	for _, cmd := range commands {
		applyCooldownCommand(t, e, res, cmd)
	}
	if err := res.state.Read(func(v queue.ReadView) error {
		_, status, err := queue.LookupAdminAction(v, "retention-discard")
		if err != nil || status != queue.LookupFound {
			return errors.Join(err, errors.New("活动owner动作记录丢失"))
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestCooldownReuseKeepsElapsedAndRebuildRestarts(t *testing.T) {
	var visits atomic.Int32
	e, res, clock := cooldownWindowFixture(t, func(p storage.Point) error {
		if p == "before_state_task_visit" {
			visits.Add(1)
		}
		return nil
	})
	id := queue.EntryID{PartitionUID: "p", Position: queue.Position{Index: 4}}
	enterCooldownDLQ(t, e, res, id)
	duration := queue.DefaultTaskPolicy(1).RedriveCooldown
	if commands, err := e.dueCooldowns(0); err != nil || len(commands) != 0 {
		t.Fatal(commands, err)
	}
	warm := visits.Load()
	clock.tick.Store(int64(duration - 1))
	if commands, err := e.dueCooldowns(clock.Now()); err != nil || len(commands) != 0 || visits.Load() != warm {
		t.Fatal("复用窗口重置或提前冷却", commands, err)
	}
	clock.tick.Add(1)
	first, err := e.dueCooldowns(clock.Now())
	if err != nil || len(first) != 1 || first[0].Kind != queue.CmdMarkRedriveEligible {
		t.Fatal(first, err)
	}
	second, err := e.dueCooldowns(clock.Now())
	if err != nil || !reflect.DeepEqual(first, second) || visits.Load() != warm {
		t.Fatal("同水位选择不稳定", err)
	}
	if err := e.rebuild(2, 2, res.state); err != nil {
		t.Fatal(err)
	}
	if e.cooldownScanKnown {
		t.Fatal("重建继承旧扫描资格")
	}
	if commands, err := e.dueCooldowns(clock.Now()); err != nil || len(commands) != 0 {
		t.Fatal("重建继承旧已等待时间", commands, err)
	}
	clock.tick.Add(int64(duration))
	if commands, err := e.dueCooldowns(clock.Now()); err != nil || len(commands) != 1 {
		t.Fatal(commands, err)
	}
}

func TestCooldownReuseFailureDoesNotAdvanceWatermark(t *testing.T) {
	var fail atomic.Bool
	var visits atomic.Int32
	cause := errors.New("受控冷却扫描故障")
	e, res, _ := cooldownWindowFixture(t, func(p storage.Point) error {
		if p == "before_state_task_visit" {
			visits.Add(1)
			if fail.Load() {
				return cause
			}
		}
		return nil
	})
	enterCooldownDLQ(t, e, res, queue.EntryID{PartitionUID: "p", Position: queue.Position{Index: 4}})
	if _, err := e.dueCooldowns(0); err != nil {
		t.Fatal(err)
	}
	warm := visits.Load()
	oldIndex := e.cooldownScanIndex
	m, err := res.state.Meta()
	if err != nil {
		t.Fatal(err)
	}
	if err := res.state.ApplyNoop(raftpb.Entry{Index: m.AppliedIndex + 1, Term: 1}); err != nil {
		t.Fatal(err)
	}
	fail.Store(true)
	for i := 0; i < 2; i++ {
		if _, err := e.dueCooldowns(0); !errors.Is(err, cause) {
			t.Fatal(err)
		}
		if e.cooldownScanKnown || e.cooldownScanIndex != oldIndex {
			t.Fatal("失败扫描获得新资格")
		}
	}
	fail.Store(false)
	if _, err := e.dueCooldowns(0); err != nil {
		t.Fatal(err)
	}
	if !e.cooldownScanKnown || e.cooldownScanIndex != m.AppliedIndex+1 || visits.Load() != warm+3 {
		t.Fatal("失败后没有重试权威扫描")
	}
	if err := res.state.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := e.dueCooldowns(0); !errors.Is(err, storage.ErrCommittedViewUnavailable) {
		t.Fatal("关闭后复用旧窗口", err)
	}
	if e.cooldownScanKnown {
		t.Fatal("事实不可用后仍保留扫描资格")
	}
}

func TestCooldownReuseRejectsChangedScanWatermark(t *testing.T) {
	var res *recoveryResources
	var change atomic.Bool
	e, resource, _ := cooldownWindowFixture(t, func(p storage.Point) error {
		if p == "before_state_task_visit" && change.Swap(false) {
			m, _, err := res.state.CommittedView()
			if err != nil {
				return err
			}
			return res.state.ApplyNoop(raftpb.Entry{Index: m.AppliedIndex + 1, Term: 1})
		}
		return nil
	})
	res = resource
	enterCooldownDLQ(t, e, res, queue.EntryID{PartitionUID: "p", Position: queue.Position{Index: 4}})
	change.Store(true)
	commands, err := e.dueCooldowns(0)
	if err != nil || len(commands) != 0 || e.cooldownScanKnown {
		t.Fatal("扫描期间水位变化仍发布窗口", commands, err)
	}
	if _, err := e.dueCooldowns(0); err != nil {
		t.Fatal(err)
	}
	m, _, err := res.state.CommittedView()
	if err != nil || !e.cooldownScanKnown || e.cooldownScanIndex != m.AppliedIndex {
		t.Fatal("水位稳定后未重新扫描", err)
	}
}

func TestCooldownReuseCannotCrossStoresAtSameIndex(t *testing.T) {
	e, first, _ := cooldownWindowFixture(t, nil)
	enterCooldownDLQ(t, e, first, queue.EntryID{PartitionUID: "p", Position: queue.Position{Index: 4}})
	if _, err := e.dueCooldowns(0); err != nil {
		t.Fatal(err)
	}
	_, second, _ := cooldownWindowFixture(t, nil)
	for index := uint64(5); index <= 6; index++ {
		if err := second.state.ApplyNoop(raftpb.Entry{Index: index, Term: 1}); err != nil {
			t.Fatal(err)
		}
	}
	if len(e.cooldowns) != 1 {
		t.Fatal("夹具未建立旧窗口")
	}
	e.store = second.state
	if _, err := e.dueCooldowns(0); err != nil {
		t.Fatal(err)
	}
	if len(e.cooldowns) != 0 || e.cooldownScanStore != second.state {
		t.Fatal("同applied复用另一store候选")
	}
}

func TestCooldownReuseRefillsAfterSameCountCandidateChange(t *testing.T) {
	e, res, clock := cooldownWindowFixture(t, nil)
	first := queue.EntryID{PartitionUID: "p", Position: queue.Position{Index: 4}}
	enterCooldownDLQ(t, e, res, first)
	second := applyCooldownCommand(t, e, res, runnerPublish()).EntryID
	enterCooldownDLQ(t, e, res, second)
	if _, err := e.dueCooldowns(0); err != nil {
		t.Fatal(err)
	}
	_, before, err := res.state.CommittedView()
	if err != nil {
		t.Fatal(err)
	}
	// 受信缩小内存窗口以模拟未驻留后继；存储中的真实候选保持不变。
	for key := range e.cooldowns {
		if key.EntryID == second {
			delete(e.cooldowns, key)
		}
	}
	clock.tick.Store(int64(queue.DefaultTaskPolicy(1).RedriveCooldown))
	commands, err := e.dueCooldowns(clock.Now())
	if err != nil || len(commands) != 1 || commands[0].EntryID != first {
		t.Fatal(commands, err)
	}
	applyCooldownCommand(t, e, res, commands[0])
	_, after, err := res.state.CommittedView()
	if err != nil || before.DLQ != after.DLQ {
		t.Fatal("应保持DLQ总数不变", err)
	}
	commands, err = e.dueCooldowns(clock.Now())
	if err != nil || len(commands) != 0 || len(e.cooldowns) != 1 {
		t.Fatal("缺失后继未完整重新等待", commands, err)
	}
	for key := range e.cooldowns {
		if key.EntryID != second {
			t.Fatal("未补入真实后继")
		}
	}
	clock.tick.Add(int64(queue.DefaultTaskPolicy(1).RedriveCooldown))
	commands, err = e.dueCooldowns(clock.Now())
	if err != nil || len(commands) != 1 || commands[0].EntryID != second {
		t.Fatal(commands, err)
	}
}

func TestRetryDelayUsesBoundedEqualJitterAndSaturates(t *testing.T) {
	policy := queue.DefaultTaskPolicy(1)
	wantCaps := []time.Duration{time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second, 16 * time.Second, 32 * time.Second, 64 * time.Second, 128 * time.Second, 256 * time.Second, 5 * time.Minute}
	for attempt, cap := range wantCaps {
		delivery := uint32(attempt + 1)
		half := cap / 2
		got, err := retryDelay(policy, delivery, 0)
		if err != nil || got != half {
			t.Fatalf("attempt %d sample 0: delay=%v err=%v want %v", delivery, got, err, half)
		}
		got, err = retryDelay(policy, delivery, uint64(half-1))
		if err != nil || got != cap-1 {
			t.Fatalf("attempt %d upper sample: delay=%v err=%v want %v", delivery, got, err, cap-1)
		}
		if _, err = retryDelay(policy, delivery, uint64(half)); err == nil {
			t.Fatalf("attempt %d accepted sample at excluded upper bound", delivery)
		}
	}

	policy.RetryBaseDelay = time.Duration(1 << 62)
	policy.RetryMaxDelay = time.Duration(1<<63 - 1)
	policy.RetryMultiplier = 4
	got, err := retryDelay(policy, 11, 0)
	if err != nil || got != policy.RetryMaxDelay/2 {
		t.Fatalf("overflow cap did not saturate: %v %v", got, err)
	}

	policy = queue.DefaultTaskPolicy(1)
	policy.RetryBaseDelay, policy.RetryMaxDelay = time.Nanosecond, time.Nanosecond
	if got, err = retryDelay(policy, 1, 0); err != nil || got != 0 {
		t.Fatalf("half-zero case: %v %v", got, err)
	}
	if _, err = retryDelay(policy, 1, 1); err == nil {
		t.Fatal("half-zero case accepted nonzero sample")
	}
}

func TestRetryCapMultiplierOneDoesNotLoopPerAttempt(t *testing.T) {
	policy := queue.DefaultTaskPolicy(1)
	policy.RetryMultiplier = 1
	policy.MaxDeliveryAttempts = ^uint32(0)
	result := make(chan time.Duration, 1)
	go func() {
		cap, err := retryCap(policy, ^uint32(0)-1)
		if err != nil {
			result <- -1
			return
		}
		result <- cap
	}()
	select {
	case cap := <-result:
		if cap != policy.RetryBaseDelay {
			t.Fatalf("multiplier=1 cap=%v, want base delay %v", cap, policy.RetryBaseDelay)
		}
	case <-time.After(200 * time.Millisecond):
		t.Fatal("合法的高deliveryCount计算超过200ms；倍率1不应按attempt循环")
	}
}

func TestTimerRebuildRestartsFullLeaseAndReturnsStableProposal(t *testing.T) {
	clock := &testMonoClock{}
	scope := logcodec.Scope{ClusterUID: "cluster", QueueUID: "queue", OwnerGroupUID: "owner", PartitionUID: "partition"}
	identity := storage.Identity{FormatVersion: 1, Scope: scope, ReplicaID: 1, InitialPeers: []uint64{1}, DevelopmentSingleNode: true}
	dir := t.TempDir()
	state, body := timerTestStores(t, dir, identity)
	defer state.Close()
	defer body.Close()
	applyLeasedTask(t, state, body, scope)

	engine := newTimerEngine(clock, scope)
	if err := engine.rebuild(1, 1, state); err != nil {
		t.Fatal(err)
	}
	if engine.count() != 1 {
		t.Fatalf("active timer count=%d", engine.count())
	}
	clock.tick.Store(int64(5*time.Second - time.Nanosecond))
	commands, err := engine.due(1, 1)
	if err != nil || len(commands) != 0 {
		t.Fatalf("lease expired early: commands=%v err=%v", commands, err)
	}
	clock.tick.Store(int64(5 * time.Second))
	commands, err = engine.due(1, 1)
	if err != nil || len(commands) != 1 || commands[0].Kind != queue.CmdExpire {
		t.Fatalf("lease expiry proposal: commands=%v err=%v", commands, err)
	}
	first := commands[0]
	commands, err = engine.due(1, 1)
	if err != nil || len(commands) != 1 || !sameExpire(first, commands[0]) {
		t.Fatalf("pending proposal changed across polls: %v %v", commands, err)
	}
	if first.Expire.RetryDelay < 500*time.Millisecond || first.Expire.RetryDelay >= time.Second || first.Expire.NextRetryGeneration != 1 {
		t.Fatalf("retry proposal fields invalid: %+v", first.Expire)
	}
	if err := engine.apply(queue.Effects{Timers: []queue.TimerEffect{{Kind: queue.TimerCancelLease, EntryID: first.EntryID, Generation: first.Generation, TokenHash: first.Expire.TokenHash, LeaseRevision: first.Expire.ExpectedRevision}, {Kind: queue.TimerStartRetry, EntryID: first.EntryID, Generation: first.Generation, RetryGeneration: first.Expire.NextRetryGeneration, Duration: first.Expire.RetryDelay}}}); err != nil {
		t.Fatal(err)
	}
	if engine.count() != 1 {
		t.Fatalf("lease->retry did not reuse capacity: %d", engine.count())
	}
	if _, err := engine.due(1, 2); err == nil {
		t.Fatal("due accepted a stale session")
	}
	if err := engine.rebuild(2, 2, state); err != nil {
		t.Fatal(err)
	}
	clock.tick.Store(int64(5*time.Second + first.Expire.RetryDelay - time.Nanosecond))
	commands, err = engine.due(2, 2)
	if err != nil || len(commands) != 0 {
		t.Fatalf("new term inherited old retry wait: commands=%v err=%v", commands, err)
	}
	clock.tick.Add(1)
	commands, err = engine.due(2, 2)
	if err != nil || len(commands) != 0 {
		t.Fatalf("rebuild of still-leased committed view should retain full lease, commands=%v err=%v", commands, err)
	}
	clock.tick.Store(int64(10 * time.Second))
	commands, err = engine.due(2, 2)
	if err != nil || len(commands) != 1 || commands[0].Kind != queue.CmdExpire {
		t.Fatalf("rebuilt leader did not expire after a full lease from takeover: commands=%v err=%v", commands, err)
	}
}

func TestTimerRejectsInvalidSessionAndRetryPolicy(t *testing.T) {
	clock := &testMonoClock{}
	scope := logcodec.Scope{ClusterUID: "cluster", QueueUID: "queue", OwnerGroupUID: "owner", PartitionUID: "partition"}
	engine := newTimerEngine(clock, scope)
	if _, err := engine.due(1, 1); err == nil {
		t.Fatal("due accepted before rebuild")
	}
	policy := queue.DefaultTaskPolicy(1)
	policy.RetryAlgorithm = "unknown"
	if _, err := retryDelay(policy, 1, 0); err == nil {
		t.Fatal("retryDelay accepted an unknown algorithm")
	}
	effect := queue.TimerEffect{Kind: queue.TimerStartLease, EntryID: queue.EntryID{PartitionUID: scope.PartitionUID, Position: queue.Position{Index: 1}}, Duration: 5 * time.Second, LeaseRevision: 1}
	if err := validateTimerEffect(effect); err != nil {
		t.Fatalf("合法零token哈希租约被拒绝: %v", err)
	}
}

func TestCooldownWindowIsBoundedWithoutTreatingDLQAsActiveCapacity(t *testing.T) {
	waits := make([]queue.WaitRequirement, maxTimerEntries+1)
	for i := range waits {
		id := queue.EntryID{PartitionUID: "partition", Position: queue.Position{Index: uint64(i + 1)}}
		key := queue.WaitKey{Kind: queue.WaitRedriveCooldown, EntryID: id, Generation: 1, OriginPosition: queue.Position{Index: uint64(i + 2)}}
		waits[i] = queue.WaitRequirement{Key: key, Duration: time.Minute}
	}
	window := boundedCooldownWindow(waits)
	if len(window) != maxTimerEntries {
		t.Fatalf("冷却窗口大小=%d, want %d", len(window), maxTimerEntries)
	}
	lastID := queue.EntryID{PartitionUID: "partition", Position: queue.Position{Index: maxTimerEntries}}
	if _, ok := window[queue.WaitKey{Kind: queue.WaitRedriveCooldown, EntryID: lastID, Generation: 1, OriginPosition: queue.Position{Index: maxTimerEntries + 1}}]; !ok {
		t.Fatal("有界前缀缺少第4096个冷却项")
	}
	excludedID := queue.EntryID{PartitionUID: "partition", Position: queue.Position{Index: maxTimerEntries + 1}}
	if _, ok := window[queue.WaitKey{Kind: queue.WaitRedriveCooldown, EntryID: excludedID, Generation: 1, OriginPosition: queue.Position{Index: maxTimerEntries + 2}}]; ok {
		t.Fatal("冷却窗口未限制为4096项")
	}
}

func TestRetryWindowDeletedCursorAndConservativeRefill(t *testing.T) {
	e, res, clock := cooldownWindowFixture(t, nil)
	const delay = 2 * time.Second
	var ids []queue.EntryID
	for range 3 {
		id := applyCooldownCommand(t, e, res, runnerPublish()).EntryID
		ids = append(ids, id)
		applyCooldownCommand(t, e, res, queue.Command{Kind: queue.CmdClaim, EntryID: id, Claim: &queue.ClaimInput{ExpectedReadySequence: id.Position, TokenHash: queue.TokenHash{3}, LeaseDuration: queue.DefaultTaskPolicy(1).LeaseDuration}})
		applyCooldownCommand(t, e, res, queue.Command{Kind: queue.CmdRetryableNACK, EntryID: id, NACK: &queue.NACKInput{TokenHash: queue.TokenHash{3}, ExpectedRevision: 1, RetryDelay: delay, NextRetryGeneration: 1}})
	}
	if page, more, err := res.state.RetryWindow(queue.EntryID{}, 2); err != nil || !more || len(page) != 2 || page[0].EntryID != ids[2] || page[1].EntryID != ids[1] {
		t.Fatal("倒序首页不符", page, more, err)
	}
	if page, more, err := res.state.RetryWindow(ids[1], 1); err != nil || more || len(page) != 1 || page[0].EntryID != ids[0] {
		t.Fatal("次页游标应排除自身", page, more, err)
	}
	// 已经开始计时的优先项轮到受保护位置时，沿用准确起点。
	window := retryWindow{overflow: true}
	window.start(e.retries.timers[ids[2]].effect, 0, false)
	if err := window.refill(res.state, delay/2); err != nil {
		t.Fatal(err)
	}
	if timer := window.timers[ids[2]]; timer == nil || timer.index != -1 || timer.deadline != uint64(delay) || len(window.replaceable) != 0 {
		t.Fatal("轮转没有保留原计时或仍能被新任务换出", timer)
	}
	clock.tick.Store(int64(delay))
	applyCooldownCommand(t, e, res, queue.Command{Kind: queue.CmdRetryReady, EntryID: ids[1], RetryReady: &queue.RetryReadyInput{ExpectedRetryGeneration: 1}})
	if page, more, err := res.state.RetryWindow(ids[1], 1); err != nil || more || len(page) != 1 || page[0].EntryID != ids[0] {
		t.Fatal("删除游标后漏项", page, more, err)
	}
	// 模拟页尾补入，之前已在窗口内的项保持原到期时间。
	e.retries.remove(e.retries.timers[ids[0]])
	e.retries.before, e.retries.overflow = ids[1], true
	if due, err := e.due(1, 1); err != nil || len(due) != 1 || due[0].EntryID != ids[2] || e.count() != 2 || e.retries.before != (queue.EntryID{}) {
		t.Fatal("补入后应只命中原窗口中已等待的任务", due, err)
	}
	applyCooldownCommand(t, e, res, queue.Command{Kind: queue.CmdRetryReady, EntryID: ids[2], RetryReady: &queue.RetryReadyInput{ExpectedRetryGeneration: 1}})
	clock.tick.Add(int64(delay - 1))
	if due, err := e.due(1, 1); err != nil || len(due) != 0 {
		t.Fatal("补入后提前到期", due, err)
	}
	clock.tick.Add(1)
	if due, err := e.due(1, 1); err != nil || len(due) != 1 || due[0].EntryID != ids[0] || due[0].RetryReady.ExpectedRetryGeneration != 1 {
		t.Fatal("补入任务未按代次到期", due, err)
	}
}

func TestApplyTimerCapacityFailureUsesSentinelAndIsAtomic(t *testing.T) {
	clock := &testMonoClock{}
	scope := logcodec.Scope{ClusterUID: "cluster", QueueUID: "queue", OwnerGroupUID: "owner", PartitionUID: "partition"}
	engine := newTimerEngine(clock, scope)
	engine.term, engine.session = 1, 1
	engine.cooldownObserver, _ = queue.NewWaitObserver(scope.OwnerGroupUID, 1)
	for i := 1; i <= maxTimerEntries; i++ {
		id := queue.EntryID{PartitionUID: scope.PartitionUID, Position: queue.Position{Index: uint64(i)}}
		engine.active[id] = leaseTimer{generation: 1, revision: 1, started: 0, duration: time.Second}
	}
	before := make(map[queue.EntryID]leaseTimer, len(engine.active))
	for id, timer := range engine.active {
		before[id] = timer
	}
	newID := queue.EntryID{PartitionUID: scope.PartitionUID, Position: queue.Position{Index: maxTimerEntries + 1}}
	effects := queue.Effects{Timers: []queue.TimerEffect{{Kind: queue.TimerStartLease, EntryID: newID, Generation: 1, LeaseRevision: 1, Duration: time.Second}}}
	err := engine.apply(effects)
	if !errors.Is(err, errTimerCapacity) {
		t.Fatalf("apply capacity error=%v, want errTimerCapacity", err)
	}
	if len(engine.active) != maxTimerEntries || !reflect.DeepEqual(engine.active, before) {
		t.Fatal("容量失败部分修改了active timer状态")
	}
}

func TestRebuildTimerCapacityFailurePreservesCommittedTasksAndEngine(t *testing.T) {
	clock := &testMonoClock{}
	const count = maxTimerEntries + 1
	const committed = 2*count + 3 // 成员、Genesis 和服务授权各占一个位置。
	root, identity := claimCapacityWALFixture(t, count)
	recoveryStarted := time.Now()
	runner, err := openAuthorizedOwnerFixture(t, Options{DataDir: root, Identity: identity, Clock: clock, ManualTicks: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("恢复%d条已提交日志用时%s", committed, time.Since(recoveryStarted))
	// 关闭独立取得预算，失败路径也须等待资源退出后再清理临时目录。
	t.Cleanup(func() {
		closeCtx, closeCancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer closeCancel()
		if err := runner.Close(closeCtx); err != nil {
			t.Errorf("运行器关闭未完成: %v", err)
		}
	})
	// Open为同步恢复且不接受context，操作预算从成功恢复之后开始。
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	state := runner.state
	engine := newTimerEngine(clock, identity.Scope)
	err = engine.rebuild(1, 1, state)
	if !errors.Is(err, errTimerCapacity) {
		t.Fatalf("rebuild capacity error=%v, want errTimerCapacity", err)
	}
	if engine.term != 0 || engine.session != 0 || engine.store != nil || len(engine.active) != 0 {
		t.Fatal("容量失败部分安装了timer重建状态")
	}
	if meta, err := state.Meta(); err != nil || meta.AppliedIndex != uint64(committed) {
		t.Fatalf("timer门禁改变了已提交DB事实: meta=%+v err=%v", meta, err)
	}
	if err := runner.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	status := runner.Status()
	if !status.Enabled || !status.Leader || status.Ready || !status.ResourceBlocked || status.Leased != count || status.Applied != status.Commit {
		t.Fatalf("真实WAL恢复超容量应保留事实并门禁: %+v", status)
	}
	session, err := ownerFixtureSession(runner)
	if err != nil {
		t.Fatal(err)
	}
	request := queue.Command{Kind: queue.CmdACK, QueueUID: identity.Scope.QueueUID, PartitionUID: identity.Scope.PartitionUID,
		EntryID: queue.EntryID{PartitionUID: identity.Scope.PartitionUID, Position: queue.Position{Index: 4}}, ACK: &queue.ACKInput{}}
	if _, err := runner.ProposeAuthorized(ctx, session, request); !errors.Is(err, ErrNotReady) {
		t.Fatalf("资源门禁仍接纳: %v", err)
	}
}

func timerTestStores(t *testing.T, root string, identity storage.Identity) (*storage.StateStore, *storage.BodyStore) {
	t.Helper()
	statePath := filepath.Join(root, "state.db")
	state, err := storage.OpenFreshState(statePath, identity, nil)
	if err != nil {
		t.Fatal(err)
	}
	bodyDir := filepath.Join(root, "body")
	body, err := storage.OpenBody(bodyDir, identity.Scope.PartitionUID, nil)
	if err != nil {
		state.Close()
		t.Fatal(err)
	}
	if err := state.ApplyGenesis(raftpb.Entry{Type: raftpb.EntryNormal, Index: 1, Term: 1}, logcodec.Genesis{Scope: identity.Scope, InitialPeers: []uint64{1}}); err != nil {
		t.Fatal(err)
	}
	return state, body
}

func applyLeasedTask(t *testing.T, state *storage.StateStore, body *storage.BodyStore, scope logcodec.Scope) {
	t.Helper()
	policy := queue.DefaultTaskPolicy(1)
	policy.LeaseDuration = 5 * time.Second
	publish := queue.Command{Kind: queue.CmdPublish, QueueUID: scope.QueueUID, PartitionUID: scope.PartitionUID, Publish: &queue.PublishInput{Envelope: queue.MessageEnvelope{Metadata: queue.EnvelopeMetadata{MessageID: "message-1"}, Body: []byte("body")}, Policy: policy}}
	identity := storage.Identity{FormatVersion: 1, Scope: scope, ReplicaID: 1, InitialPeers: []uint64{1}, DevelopmentSingleNode: true}
	source := installPartitionTestCapability(t, state, identity, 2)
	if _, err := state.ApplyCommand(raftpb.Entry{Type: raftpb.EntryNormal, Index: 3, Term: 1}, publish, body, source); err != nil {
		t.Fatal(err)
	}
	id := queue.EntryID{PartitionUID: scope.PartitionUID, Position: queue.Position{Index: 3}}
	claim := queue.Command{Kind: queue.CmdClaim, QueueUID: scope.QueueUID, PartitionUID: scope.PartitionUID, EntryID: id, Generation: 0, Claim: &queue.ClaimInput{ExpectedReadySequence: queue.Position{Index: 3}, TokenHash: queue.TokenHash{1}, LeaseDuration: policy.LeaseDuration}}
	if _, err := state.ApplyCommand(raftpb.Entry{Type: raftpb.EntryNormal, Index: 4, Term: 1}, claim, body, source); err != nil {
		t.Fatal(err)
	}
}

func sameExpire(a, b queue.Command) bool {
	return a.Kind == b.Kind && a.EntryID == b.EntryID && a.Generation == b.Generation && *a.Expire == *b.Expire
}
