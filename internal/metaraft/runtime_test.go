package metaraft

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
)

func TestAutomaticMetaTicksKeepOnePendingWhileOwnerBlocked(t *testing.T) {
	r := &Runner{
		options:      Options{TickInterval: 2 * time.Millisecond},
		commands:     make(chan runnerCommand, 4),
		closeRequest: make(chan struct{}),
		ownerDone:    make(chan struct{}),
		tickDone:     make(chan struct{}),
	}
	go r.tickWorker()
	t.Cleanup(func() {
		close(r.closeRequest)
		select {
		case <-r.tickDone:
		case <-time.After(time.Second):
			t.Error("未处理的 tick 阻止自动计时器关闭")
		}
	})
	nextTick := func() tickCommand {
		t.Helper()
		select {
		case command := <-r.commands:
			return command.(tickCommand)
		case <-time.After(time.Second):
			t.Fatal("没有收到自动 tick")
			return tickCommand{}
		}
	}
	pending := nextTick()
	select {
	case <-r.commands:
		t.Fatal("上一次 tick 尚未处理，又产生了自动 tick")
	case <-time.After(30 * time.Millisecond):
	}
	pending.reply <- nil
	_ = nextTick()
}

// 在子进程验证故障后保留的目录 guard，进程退出才释放其原生锁。
func TestMetaRaftPersistenceFaultStopsFutureReady(t *testing.T) {
	point := metastore.Point(os.Getenv("RIVETMQ_M2B_FAULT_POINT"))
	if point == "" {
		for _, p := range []metastore.Point{metastore.AfterWALSave, metastore.AfterWALSync, metastore.BeforeDBCommit, metastore.AfterDBCommit} {
			t.Run(string(p), func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
				defer cancel()
				cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestMetaRaftPersistenceFaultStopsFutureReady$", "-test.v")
				cmd.Env = append(os.Environ(), "RIVETMQ_M2B_FAULT_POINT="+string(p), "RIVETMQ_M2B_FAULT_DIR="+filepath.Join(t.TempDir(), "fault"))
				if out, err := cmd.CombinedOutput(); err != nil {
					t.Fatalf("故障子进程验证失败: %v\n%s", err, out)
				}
			})
		}
		return
	}
	var armed atomic.Bool
	var effects atomic.Int64
	cause := errors.New("注入持久操作失败")
	r, err := Open(Options{DataDir: os.Getenv("RIVETMQ_M2B_FAULT_DIR"), Identity: m2bIdentity(1), ManualTicks: true, Hook: func(p metastore.Point) error {
		if armed.Load() {
			effects.Add(1)
			if p == point {
				return cause
			}
		}
		return nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err = m2bElectUntilReady(ctx, r, 1); err != nil {
		t.Fatal(err)
	}
	armed.Store(true)
	p, err := r.Propose(ctx, m2bRegisterNodeCommand("fault-node", 21001))
	if err != nil {
		t.Fatal(err)
	}
	select {
	case out := <-p.Done:
		if !errors.Is(out.Err, ErrUnknown) || !errors.Is(out.Err, cause) {
			t.Fatalf("故障后应 UNKNOWN 且保留 cause: %+v", out)
		}
	case <-ctx.Done():
		t.Fatal("故障未收敛 pending")
	}
	before := effects.Load()
	for i := 0; i < 5; i++ {
		if r.Tick(ctx) == nil || r.Campaign(ctx) == nil || r.Step(ctx, raftpb.Message{From: 1, To: 1, Type: raftpb.MsgHeartbeat, Term: 100}) == nil {
			t.Fatal("故障后仍接受运行命令")
		}
	}
	if effects.Load() != before {
		t.Fatal("故障后发生新的 WAL/apply/Advance 副作用")
	}
	status := r.Status()
	if status.Enabled || status.Ready || status.PendingProposals != 0 || status.Fault == nil || !errors.Is(status.Fault, cause) {
		t.Fatalf("故障状态错误: %+v", status)
	}
	// 不绕过 guard，Close 可返回原始持久故障；子进程退出后由 OS 释放句柄。
	_ = r.Close(ctx)
}

type m2bBlockingTransport struct {
	entered, release chan struct{}
	once             sync.Once
}

func (b *m2bBlockingTransport) TrySend(metastore.Identity, [16]byte, uint64, raftpb.Message) bool {
	b.once.Do(func() { close(b.entered) })
	<-b.release
	return true
}

func TestMetaRaftCloseWaitsForTransportAndKeepsDirectoryUntilWorkerExits(t *testing.T) {
	b := &m2bBlockingTransport{entered: make(chan struct{}), release: make(chan struct{})}
	var release sync.Once
	defer release.Do(func() { close(b.release) })
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	r, err := Open(Options{DataDir: filepath.Join(t.TempDir(), "transport"), Identity: m2bRF3Identity(1), Transport: b, ManualTicks: true})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { release.Do(func() { close(b.release) }); _ = r.Close(ctx) }()
	for {
		if err = r.Campaign(ctx); err != nil {
			t.Fatal(err)
		}
		if err = r.Tick(ctx); err != nil {
			t.Fatal(err)
		}
		select {
		case <-b.entered:
			goto transportEntered
		case <-ctx.Done():
			t.Fatal("worker 未进入传输阻塞")
		case <-time.After(time.Millisecond):
		}
	}
transportEntered:
	// 传输 worker 阻塞不占 owner；本地 store 读取仍能返回。
	if _, err = r.ReadLocal(ctx, metastore.Query{Kind: metastore.QueryMeta}); err != nil {
		t.Fatal(err)
	}
	short, cancelShort := context.WithTimeout(ctx, 20*time.Millisecond)
	defer cancelShort()
	if err = r.Close(short); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("传输尚未退出时 Close 错误: %v", err)
	}
	if r.Status().Enabled || r.Status().Ready {
		t.Fatal("关闭后仍发布可用状态")
	}
	if second, err := metastore.OpenDirectory(r.directory.Root(), m2bRF3Identity(1)); err == nil {
		_ = second.Close()
		t.Fatal("worker 未退出即释放目录资格")
	}
	release.Do(func() { close(b.release) })
	if err = r.Close(ctx); err != nil {
		t.Fatalf("传输退出后 Close 失败: %v", err)
	}
	select {
	case <-r.transportDone:
	default:
		t.Fatal("Close 未 join 传输 worker")
	}
}

func TestMetaRaftCancellationOrCloseAtCompletionReturnsUnknown(t *testing.T) {
	for _, mode := range []string{"cancel", "close"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			var armed atomic.Bool
			entered, release := make(chan struct{}), make(chan struct{})
			var once sync.Once
			unblock := func() { once.Do(func() { close(release) }) }
			r, err := Open(Options{DataDir: filepath.Join(t.TempDir(), mode), Identity: m2bIdentity(1), ManualTicks: true, Hook: func(p metastore.Point) error {
				if p == metastore.BeforeCompletion && armed.Load() {
					close(entered)
					<-release
				}
				return nil
			}})
			if err != nil {
				t.Fatal(err)
			}
			defer func() { unblock(); _ = r.Close(ctx) }()
			if err = m2bElectUntilReady(ctx, r, 1); err != nil {
				t.Fatal(err)
			}
			proposalCtx, cancelProposal := context.WithCancel(ctx)
			defer cancelProposal()
			armed.Store(true)
			command := m2bRegisterNodeCommand("completion-node", 21002)
			p, err := r.Propose(proposalCtx, command)
			if err != nil {
				t.Fatal(err)
			}
			select {
			case <-entered:
			case <-ctx.Done():
				t.Fatal("提议未到真实 completion 边界")
			}
			if mode == "cancel" {
				cancelProposal()
			} else {
				short, cancelShort := context.WithTimeout(ctx, 20*time.Millisecond)
				defer cancelShort()
				if err = r.Close(short); !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("阻塞 IO 的 Close 应超时: %v", err)
				}
			}
			unblock()
			select {
			case out := <-p.Done:
				if !errors.Is(out.Err, ErrUnknown) {
					t.Fatalf("已接纳后 %s 应 UNKNOWN: %+v", mode, out)
				}
			case <-ctx.Done():
				t.Fatal("未完成 UNKNOWN")
			}
			if mode == "cancel" {
				local, err := r.ReadLocal(ctx, metastore.Query{Kind: metastore.QueryAction, ActionID: command.Admin.ActionID})
				if err != nil || !local.Value.Found || local.Value.Action == nil {
					t.Fatalf("UNKNOWN 后必须仍可查到实际提交 action: %+v %v", local, err)
				}
			} else if err = r.Close(ctx); err != nil {
				t.Fatalf("真实 IO 退出后 Close: %v", err)
			}
		})
	}
}

func TestMetaRecoveryWatchdogTracksCompletedWork(t *testing.T) {
	limits := DefaultLimits()
	limits.OperationTimeout = 250 * time.Millisecond
	r := &Runner{options: Options{Limits: limits}, appliedIndex: 42}
	err := r.guardProgress(metastore.FaultApply, "validate_recovery", func(advance func()) error {
		for i := 0; i < 10; i++ {
			time.Sleep(40 * time.Millisecond)
			advance()
		}
		return nil
	})
	if err != nil || r.guardFault.Load() != nil {
		t.Fatalf("持续取得进展的校验不应触发超时: %v", err)
	}
	corrupt := &metastore.Fault{Code: metastore.FaultCorrupt, Cause: errors.New("无效的历史记录")}
	if err := r.guardProgress(metastore.FaultApply, "validate_recovery", func(advance func()) error {
		advance()
		return corrupt
	}); err != corrupt {
		t.Fatalf("实际校验错误被覆盖: %v", err)
	}
	release := make(chan struct{})
	err = r.guardProgress(metastore.FaultApply, "validate_recovery", func(advance func()) error {
		advance()
		<-release
		return nil
	})
	close(release)
	r.ioWG.Wait()
	var fault *metastore.Fault
	if !errors.As(err, &fault) || fault.Code != metastore.FaultApply || fault.LastTrustedIndex != 42 ||
		!strings.Contains(fault.Cause.Error(), "operation=validate_recovery") {
		t.Fatalf("真正停止推进的校验应按应用停滞处理: %v", err)
	}
}

func TestMetaRaftWatchdogDisablesServiceAndKeepsResourcesUntilIOExits(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	var once bool
	hook := func(point metastore.Point) error {
		if point == metastore.BeforeDBCommit && !once {
			once = true
			close(entered)
			<-release
		}
		return nil
	}
	limits := DefaultLimits()
	limits.OperationTimeout = 50 * time.Millisecond
	runner, err := Open(Options{DataDir: t.TempDir() + `\watchdog`, Identity: m2bIdentity(1), ManualTicks: true, Limits: limits, Hook: hook})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	for i := 0; i < 8; i++ {
		_ = runner.Campaign(ctx)
		_ = runner.Tick(ctx)
		select {
		case <-entered:
			i = 8
		default:
		}
	}
	select {
	case <-entered:
	case <-ctx.Done():
		close(release)
		_ = runner.Close(context.Background())
		t.Fatal("初始成员配置写事务未进入阻塞 hook")
	}
	deadline := time.Now().Add(time.Second)
	for runner.Status().Enabled && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	status := runner.Status()
	if status.Enabled || status.Fault == nil {
		t.Fatalf("watchdog 未独立停用状态: %+v", status)
	}
	short, cancelShort := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancelShort()
	if err := runner.Close(short); err == nil {
		t.Fatal("底层 I/O 仍阻塞时 Close 错误地提前返回成功")
	}
	close(release)
	closeCtx, cancelClose := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancelClose()
	if err := runner.Close(closeCtx); err != nil {
		t.Fatalf("I/O 退出后 Close 未完成资源关闭: %v", err)
	}
	if status.Fault.Code != metastore.FaultApply || status.Fault.Cause == nil ||
		!strings.Contains(status.Fault.Cause.Error(), "operation=apply_conf_change") {
		t.Fatalf("watchdog 故障应标明被阻塞的应用操作: code=%s cause=%v", status.Fault.Code, status.Fault.Cause)
	}
}

func TestMetaRaftNilEntrypointsReturnErrors(t *testing.T) {
	var runner *Runner
	if !errors.Is(runner.Tick(context.Background()), ErrClosed) || !errors.Is(runner.Campaign(context.Background()), ErrClosed) || !errors.Is(runner.Step(context.Background(), raftpb.Message{}), ErrClosed) {
		t.Fatal("nil Runner 的入口没有返回 ErrClosed")
	}
	active, err := Open(Options{DataDir: t.TempDir() + `\nil-context`, Identity: m2bIdentity(1), ManualTicks: true})
	if err != nil {
		t.Fatal(err)
	}
	defer active.Close(context.Background())
	if active.Campaign(nil) == nil || active.Tick(nil) == nil || active.Step(nil, raftpb.Message{}) == nil {
		t.Fatal("有效 Runner 的 nil context 入口没有返回错误")
	}
}

func TestMetaRaftPendingProposalCapacityRecoversAfterCancellation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	mesh := &m2bMesh{runners: make(map[uint64]*Runner), queues: make(map[uint64][]meshMessage)}
	limits := DefaultLimits()
	limits.MaxPendingProposals = 1
	for id := uint64(1); id <= 3; id++ {
		r, err := Open(Options{DataDir: fmt.Sprintf("%s\\proposal-cap-%d", t.TempDir(), id), Identity: m2bRF3Identity(id), Limits: limits, ManualTicks: true, Transport: mesh})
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
	proposalCtx, cancelProposal := context.WithCancel(ctx)
	defer cancelProposal()
	p, err := leader.Propose(proposalCtx, m2bRegisterNodeCommand("pending-first", 23001))
	if err != nil {
		t.Fatal(err)
	}
	_, err = leader.Propose(ctx, m2bRegisterNodeCommand("pending-second", 23002))
	if !errors.Is(err, ErrNotAdmitted) || !errors.Is(err, ErrResourceBlocked) {
		t.Fatalf("提议容量拒绝不可识别为未接纳: %v", err)
	}
	cancelProposal()
	select {
	case out := <-p.Done:
		if !errors.Is(out.Err, ErrUnknown) {
			t.Fatalf("已接纳取消应 UNKNOWN: %+v", out)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	for leader.Status().PendingProposals != 0 {
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}
	if leader.Status().ResourceBlocked {
		t.Fatal("临时 pending 容量释放后门禁仍永久置位")
	}
	if _, err = leader.Propose(ctx, m2bRegisterNodeCommand("pending-third", 23003)); err != nil {
		t.Fatalf("槽位释放后新提议未重新可接纳: %v", err)
	}
}

func TestMetaRaftReadyLogByteBoundary(t *testing.T) {
	r := &Runner{memory: raft.NewMemoryStorage(), options: Options{Limits: DefaultLimits()}}
	if err := r.memory.Append([]raftpb.Entry{
		{Index: 1, Term: 1, Data: []byte("a")},
		{Index: 2, Term: 1},
		{Index: 3, Term: 1},
	}); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name     string
		incoming []raftpb.Entry
		bytes    int64
	}{
		{"append-empty", []raftpb.Entry{{Index: 4, Term: 2}}, 4*32 + 1},
		{"replace-tail", []raftpb.Entry{{Index: 2, Term: 2, Data: []byte("bc")}}, 2*32 + 3},
		{"replace-all", []raftpb.Entry{{Index: 1, Term: 2}, {Index: 2, Term: 2}}, 2 * 32},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r.options.Limits.Store.MaxLogBytes = tc.bytes
			if !r.readyWithinLogLimits(tc.incoming) {
				t.Fatal("恰好达到字节上限时应允许写入")
			}
			r.options.Limits.Store.MaxLogBytes--
			if r.readyWithinLogLimits(tc.incoming) {
				t.Fatal("超过 WAL 字节上限 1 字节仍通过预检")
			}
		})
	}
}

func TestMetaRaftLogResourceGateRejectsBeforeAdmissionAndKeepsLocalReads(t *testing.T) {
	for _, test := range []struct {
		name  string
		limit func(*metastore.Limits)
	}{
		{name: "entry-count", limit: func(l *metastore.Limits) { l.MaxLogEntries = 7 }},
		{name: "log-bytes", limit: func(l *metastore.Limits) { l.MaxLogBytes = 12000 }},
		// 第二次提议的载荷总量仍能容纳，计入五条日志的固定开销后就会超限。
		{name: "overhead", limit: func(l *metastore.Limits) { l.MaxLogBytes = 2180 }},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			limits := DefaultLimits()
			test.limit(&limits.Store)
			runner, err := Open(Options{DataDir: t.TempDir() + `\resource-` + test.name, Identity: m2bIdentity(1), ManualTicks: true, Limits: limits})
			if err != nil {
				t.Fatal(err)
			}
			defer runner.Close(context.Background())
			if err = m2bElectUntilReady(ctx, runner, 1); err != nil {
				t.Fatalf("RF1 未 ready: %v", err)
			}
			accepted := 0
			blocked := false
			var beforeReject uint64
			for i := 0; i < 20; i++ {
				last, err := runner.memory.LastIndex()
				if err != nil {
					t.Fatal(err)
				}
				proposal, err := runner.Propose(ctx, m2bRegisterNodeCommand(meta.NodeUID(fmt.Sprintf("resource-%s-%d", test.name, i)), 20000+i))
				if err != nil {
					if !errors.Is(err, ErrResourceBlocked) || !errors.Is(err, ErrNotAdmitted) {
						t.Fatalf("資源限制錯誤不可辨認: %v", err)
					}
					lastAfter, lastErr := runner.memory.LastIndex()
					if lastErr != nil || lastAfter != last {
						t.Fatalf("被拒提議已進入 Raft log: before=%d after=%d err=%v", last, lastAfter, lastErr)
					}
					beforeReject = last
					blocked = true
					break
				}
				accepted++
				for {
					select {
					case outcome := <-proposal.Done:
						if outcome.Err != nil {
							t.Fatalf("已接纳提议未完成: %v", outcome.Err)
						}
						goto proposalDone
					default:
					}
					if err = runner.Tick(ctx); err != nil {
						t.Fatalf("推进已接纳提议: %v", err)
					}
				}
			proposalDone:
			}
			if !blocked || accepted == 0 {
				t.Fatalf("未同时验证已接纳和资源拒绝: accepted=%d blocked=%v", accepted, blocked)
			}
			if test.name == "overhead" && accepted != 1 {
				t.Fatalf("应在第二次提议时拒绝写入，实际已接纳 %d 次", accepted)
			}
			status := runner.Status()
			if !status.Enabled || !status.ResourceBlocked || status.AppliedIndex < beforeReject {
				t.Fatalf("资源门禁应只阻断新提议且保持本地服务: %+v", status)
			}
			local, err := runner.ReadLocal(ctx, metastore.Query{Kind: metastore.QueryMeta})
			if err != nil || !local.Value.Found {
				t.Fatalf("资源门禁后本地读取不可用: found=%v err=%v", local.Value.Found, err)
			}
		})
	}
}

func TestCloneRaftMessageIsolatesEntriesContextAndSnapshot(t *testing.T) {
	original := raftpb.Message{
		Context:  []byte("read-context"),
		Entries:  []raftpb.Entry{{Data: []byte("entry-data")}},
		Snapshot: &raftpb.Snapshot{Data: []byte("snapshot-data")},
	}
	clone := cloneRaftMessage(original)
	clone.Context[0] = 'R'
	clone.Entries[0].Data[0] = 'E'
	clone.Snapshot.Data[0] = 'S'
	if string(original.Context) != "read-context" || string(original.Entries[0].Data) != "entry-data" || string(original.Snapshot.Data) != "snapshot-data" {
		t.Fatal("消息副本与原消息共享可变底层切片")
	}
}
