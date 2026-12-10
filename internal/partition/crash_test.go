package partition

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/storage"
)

const (
	crashWorkerEnv  = "RIVETMQ_TEST_WORKER"
	crashDataDirEnv = "RIVETMQ_TEST_DATA_DIR"
	crashPointEnv   = "RIVETMQ_TEST_POINT"
	crashModeEnv    = "RIVETMQ_TEST_MODE"
)

type crashReport struct {
	Point   string `json:"point"`
	Applied uint64 `json:"applied"`
	Commit  uint64 `json:"commit"`
}

// TestCrashWorker由父测试启动；目标hook触发后输出有限报告并等待父进程终止。
func TestCrashWorker(t *testing.T) {
	if os.Getenv(crashWorkerEnv) != "1" {
		return
	}
	dataDir := os.Getenv(crashDataDirEnv)
	point := os.Getenv(crashPointEnv)
	mode := os.Getenv(crashModeEnv)
	if mode == "" {
		mode = "publish"
	}
	if !filepath.IsAbs(dataDir) || point == "" {
		t.Fatalf("worker参数非法: dir=%q point=%q", dataDir, point)
	}
	var armed atomic.Bool
	var baselineCommit atomic.Uint64
	var runner *Runner
	var fired atomic.Bool
	var confHookCount uint64
	if mode == "conf" {
		armed.Store(true)
	}
	hook := func(got storage.Point) error {
		if mode == "conf" {
			if string(got) == point {
				confHookCount++
				if confHookCount == 3 {
					applied := uint64(2)
					if got == storage.AfterDBCommit {
						applied = 3
					}
					if err := json.NewEncoder(os.Stdout).Encode(crashReport{Point: string(got), Applied: applied, Commit: 6}); err != nil {
						return err
					}
					select {}
				}
			}
			return nil
		}
		if !armed.Load() || string(got) != point || !fired.CompareAndSwap(false, true) {
			return nil
		}
		if got == storage.AfterWALSync || got == storage.BeforeAdvance {
			// 首个Ready可能只同步了新entry且尚未持久化新的HardState.Commit。
			if runner.node.Status().Commit <= baselineCommit.Load() {
				fired.Store(false)
				return nil
			}
		}
		status := runner.Status()
		if err := json.NewEncoder(os.Stdout).Encode(crashReport{Point: string(got), Applied: status.Applied, Commit: runner.node.Status().Commit}); err != nil {
			return err
		}
		select {}
	}
	var err error
	identity := runnerIdentity([]uint64{1}, 1)
	if mode == "conf" {
		identity = recoveryTestIdentity()
	}
	runner, err = openAuthorizedOwnerFixture(t, Options{DataDir: dataDir, Identity: identity, ManualTicks: true, Hook: hook})
	if err != nil {
		t.Fatal(err)
	}
	if mode == "conf" {
		t.Fatalf("ConfChange hook没有命中已提交entry: %s", point)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	defer func() {
		if closeErr := runner.Close(context.Background()); closeErr != nil {
			t.Errorf("关闭worker runner: %v", closeErr)
		}
	}()
	if err = runner.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	for !runner.Status().Ready {
		select {
		case <-ctx.Done():
			t.Fatalf("Campaign后未达到Ready: %v", ctx.Err())
		case <-deadline.C:
			t.Fatalf("Campaign后未达到Ready: %+v", runner.Status())
		case <-time.After(5 * time.Millisecond):
		}
	}
	if mode == "admin" {
		publishResult := crashPropose(t, runner, ctx, runnerPublish())
		task := crashTask(t, runner)
		if publishResult.EntryID != task.ID {
			t.Fatalf("Publish结果EntryID不匹配: result=%+v task=%+v", publishResult, task.ID)
		}
		claim := queue.Command{Kind: queue.CmdClaim, QueueUID: "q", PartitionUID: "p", EntryID: task.ID, Generation: task.Generation,
			Claim: &queue.ClaimInput{ExpectedReadySequence: task.ReadySequence, TokenHash: queue.TokenHash{1}, LeaseDuration: task.Policy.LeaseDuration}}
		if result := crashPropose(t, runner, ctx, claim); result.Code != queue.CodeApplied {
			t.Fatalf("Claim未应用: %+v", result)
		}
		nack := queue.Command{Kind: queue.CmdPermanentNACK, QueueUID: "q", PartitionUID: "p", EntryID: task.ID, Generation: task.Generation,
			NACK: &queue.NACKInput{TokenHash: queue.TokenHash{1}, ExpectedRevision: 1, Reason: "crash-test"}}
		if result := crashPropose(t, runner, ctx, nack); result.Code != queue.CodeApplied {
			t.Fatalf("PermanentNACK未应用: %+v", result)
		}
		task = crashTask(t, runner)
		if task.State != queue.StateDLQ {
			t.Fatalf("PermanentNACK后任务不是DLQ: %s", task.State)
		}
		audit := queue.AuditContext{OwnerGroupUID: "g", ActionID: "crash-discard", Principal: "crash-test", Operation: queue.CmdDiscard,
			Target: queue.AdminTarget{QueueUID: "q", PartitionUID: "p", EntryID: task.ID, Generation: task.Generation, ExpectedState: queue.StateDLQ},
			Reason: "恢复崩溃测试", Policy: queue.DefaultAuditPolicy(1)}
		discard := queue.Command{Kind: queue.CmdDiscard, QueueUID: "q", PartitionUID: "p", EntryID: task.ID, Generation: task.Generation,
			Admin: &queue.AdminInput{ExpectedState: queue.StateDLQ, Audit: audit}}
		baselineCommit.Store(runner.node.Status().Commit)
		armed.Store(true)
		if result := crashPropose(t, runner, ctx, discard); result.Code != queue.CodeApplied {
			t.Fatalf("Discard未应用: %+v", result)
		}
	} else if mode == "publish" {
		// Hook在Open/Campaign期间由armed保持关闭，只观察本次Publish的目标故障点。
		baselineCommit.Store(runner.node.Status().Commit)
		armed.Store(true)
		if result := crashPropose(t, runner, ctx, runnerPublish()); result.Code != queue.CodeApplied {
			t.Fatalf("Publish未应用: %+v", result)
		}
	} else {
		t.Fatalf("未知worker模式: %s", mode)
	}
	t.Fatalf("Publish返回但目标hook未触发: %s", point)
}

func TestCrashRecoveryAtReadyBoundaries(t *testing.T) {
	points := []storage.Point{
		storage.AfterWALSave,
		storage.AfterWALSync,
		storage.AfterBodyAppend,
		storage.BeforeDBCommit,
		storage.AfterDBCommit,
		storage.BeforeCompletion,
		storage.BeforeAdvance,
	}
	for _, point := range points {
		t.Run(string(point), func(t *testing.T) {
			root := t.TempDir()
			if !filepath.IsAbs(root) {
				t.Fatalf("TempDir不是绝对路径: %s", root)
			}
			report, stderr := killCrashWorkerAt(t, root, point, "publish")
			if report.Point != string(point) {
				t.Fatalf("hook报告点=%q, 期望=%q", report.Point, point)
			}
			verifyCrashRecovery(t, root, point, "publish", report, stderr)
		})
	}
	adminPoints := []storage.Point{storage.BeforeDBCommit, storage.AfterDBCommit, storage.BeforeCompletion, storage.BeforeAdvance}
	for _, point := range adminPoints {
		t.Run("ADMIN_"+string(point), func(t *testing.T) {
			root := t.TempDir()
			report, stderr := killCrashWorkerAt(t, root, point, "admin")
			if report.Point != string(point) {
				t.Fatalf("hook报告点=%q, 期望=%q", report.Point, point)
			}
			verifyCrashRecovery(t, root, point, "admin", report, stderr)
		})
	}
	confPoints := []storage.Point{storage.BeforeDBCommit, storage.AfterDBCommit}
	for _, point := range confPoints {
		t.Run("CONF_"+string(point), func(t *testing.T) {
			root := t.TempDir()
			id := recoveryTestIdentity()
			writeRecoveryFixture(t, root, id, true)
			report, stderr := killCrashWorkerAt(t, root, point, "conf")
			wantApplied := uint64(2)
			if point == storage.AfterDBCommit {
				wantApplied = 3
			}
			if report.Point != string(point) || report.Applied != wantApplied || report.Commit != 6 {
				t.Fatalf("hook没有命中ConfChange index3事务: got=%+v want point=%s applied=%d commit=6", report, point, wantApplied)
			}
			verifyConfChangeCrashRecovery(t, root, id, stderr)
		})
	}
}

func verifyConfChangeCrashRecovery(t *testing.T, root string, id storage.Identity, stderr string) {
	t.Helper()
	res, err := recoverResources(root, id, nil, 10, 1)
	if err != nil {
		t.Fatalf("配置事务进程终止后恢复失败: %v stderr=%s", err, stderr)
	}
	defer func() {
		if err := closeRecoveryResources(res); err != nil {
			t.Error(err)
		}
	}()
	meta, err := res.state.Meta()
	if err != nil || meta.AppliedIndex != 6 || res.node.Status().Commit != 6 || !reflect.DeepEqual(meta.ConfState.Voters, []uint64{1, 2, 3}) {
		t.Fatalf("配置及applied事实不一致: %+v err=%v", meta, err)
	}
	count := 0
	if err := res.state.VisitTasks(func(task queue.TaskRecord, ref storage.BodyRef) error {
		count++
		body, err := res.body.Read(ref)
		if err != nil {
			return err
		}
		if task.ID.Position.Index != 6 || string(body) != "committed-body" {
			return errors.New("恢复包含未提交尾部或错误正文")
		}
		return nil
	}); err != nil || count != 1 {
		t.Fatalf("业务事实错误: count=%d err=%v", count, err)
	}
}

func killCrashWorkerAt(t *testing.T, dataDir string, point storage.Point, mode string) (crashReport, string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(ctx, executable, "-test.run=^TestCrashWorker$", "-test.v")
	cmd.Env = append(os.Environ(),
		crashWorkerEnv+"=1",
		crashDataDirEnv+"="+dataDir,
		crashPointEnv+"="+string(point),
		crashModeEnv+"="+mode,
	)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	var stderr limitedCrashBuffer
	cmd.Stderr = &stderr
	if err = cmd.Start(); err != nil {
		t.Fatal(err)
	}
	reports := make(chan crashReport, 1)
	scanErrors := make(chan error, 1)
	go func() {
		scanner := bufio.NewScanner(stdout)
		scanner.Buffer(make([]byte, 1024), 64*1024)
		for scanner.Scan() {
			var report crashReport
			if json.Unmarshal(scanner.Bytes(), &report) == nil && report.Point != "" {
				reports <- report
				return
			}
		}
		if scanErr := scanner.Err(); scanErr != nil {
			scanErrors <- scanErr
			return
		}
		scanErrors <- io.EOF
	}()
	waited := make(chan error, 1)
	go func() { waited <- cmd.Wait() }()
	var report crashReport
	select {
	case report = <-reports:
	case scanErr := <-scanErrors:
		waitErr := <-waited
		t.Fatalf("worker未报告目标hook: scan=%v wait=%v stderr=%s", scanErr, waitErr, stderr.String())
	case <-ctx.Done():
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
		}
		waitErr := <-waited
		t.Fatalf("等待worker hook超时: %v wait=%v stderr=%s", ctx.Err(), waitErr, stderr.String())
	}
	if report.Point != string(point) {
		_ = cmd.Process.Kill()
		<-waited
		t.Fatalf("worker在错误hook暂停: got=%q want=%q", report.Point, point)
	}
	if killErr := cmd.Process.Kill(); killErr != nil && !errors.Is(killErr, os.ErrProcessDone) {
		<-waited
		t.Fatalf("杀死测试worker失败: %v", killErr)
	}
	<-waited
	return report, stderr.String()
}

func verifyCrashRecovery(t *testing.T, root string, point storage.Point, mode string, report crashReport, stderr string) {
	t.Helper()
	if mode == "admin" && report.Commit <= report.Applied {
		t.Fatalf("admin hook没有提供Discard已commit证据: %+v", report)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	runner, err := openAuthorizedOwnerFixture(t, Options{DataDir: root, Identity: runnerIdentity([]uint64{1}, 1), ManualTicks: true})
	if err != nil {
		if point == storage.AfterWALSave {
			var fault *storage.Fault
			if errors.As(err, &fault) && fault.Code == storage.FaultCorrupt {
				if _, statErr := os.Stat(filepath.Join(root, "wal")); statErr != nil {
					t.Fatalf("WAL损坏隔离时日志目录未保留: %v; stderr=%s", statErr, stderr)
				}
				return
			}
		}
		t.Fatalf("崩溃后重开失败 point=%s: %v; stderr=%s", point, err, stderr)
	}
	defer func() {
		closeCtx, closeCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer closeCancel()
		if closeErr := runner.Close(closeCtx); closeErr != nil {
			t.Errorf("关闭恢复runner: %v", closeErr)
		}
	}()
	meta, err := runner.state.Meta()
	if err != nil {
		t.Fatal(err)
	}
	status := runner.Status()
	if meta.AppliedIndex != status.Commit {
		t.Fatalf("重放未到达commit: applied=%d commit=%d", meta.AppliedIndex, status.Commit)
	}
	if !reflect.DeepEqual(meta.ConfState.Voters, []uint64{1}) {
		t.Fatalf("真实ConfState错误: %+v", meta.ConfState)
	}
	var tasks []queue.TaskRecord
	if err = runner.state.VisitTasks(func(task queue.TaskRecord, _ storage.BodyRef) error {
		tasks = append(tasks, task)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(tasks) == 0 && point == storage.AfterWALSave {
		return // Save尚未Sync时，磁盘可能只留下此前的提交前缀。
	}
	if len(tasks) != 1 || tasks[0].Metadata.MessageID != "m" {
		t.Fatalf("崩溃恢复Publish次数/身份错误 point=%s tasks=%d hookStatus=%+v stderr=%s", point, len(tasks), report, stderr)
	}
	if mode == "admin" && tasks[0].State != queue.StateDiscarded {
		t.Fatalf("Discard未恢复: state=%s", tasks[0].State)
	}
	body, err := runner.ReadBody(ctx, tasks[0].ID)
	if err != nil || string(body) != "abc" {
		t.Fatalf("恢复正文错误: %q %v", body, err)
	}
	if mode == "admin" {
		var terminal queue.TerminalReceipt
		var audit queue.AuditRecord
		var action queue.AdminActionReceipt
		err = runner.Read(ctx, func(view queue.ReadView) error {
			retention := view.Retention()
			if retention.Terminal.LastSequence != 1 || retention.Audit.LastSequence != 1 || retention.Action.LastSequence != 1 {
				return fmt.Errorf("重放产生了重复或缺失保留记录: %+v", retention)
			}
			var status queue.LookupStatus
			var lookupErr error
			action, status, lookupErr = queue.LookupAdminAction(view, "crash-discard")
			if lookupErr != nil || status != queue.LookupFound {
				return fmt.Errorf("首次action查询失败: status=%s err=%v", status, lookupErr)
			}
			if action.FirstResult.Code != queue.CodeApplied {
				return fmt.Errorf("action FirstResult=%s", action.FirstResult.Code)
			}
			audit, status, lookupErr = queue.LookupAudit(view, action.AuditSequence)
			if lookupErr != nil || status != queue.LookupFound {
				return fmt.Errorf("audit查询失败: status=%s err=%v", status, lookupErr)
			}
			terminal, status, lookupErr = queue.LookupTerminal(view, tasks[0].TerminalSequence)
			if lookupErr != nil || status != queue.LookupFound || terminal.State != queue.StateDiscarded {
				return fmt.Errorf("terminal查询失败: status=%s err=%v", status, lookupErr)
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if action.ActionID != "crash-discard" || audit.Context.ActionID != action.ActionID || audit.Result != action.FirstResult || audit.Result.Code != queue.CodeApplied {
			t.Fatalf("Action/Audit首次事实不一致: action=%+v audit=%+v", action, audit)
		}
	}
}

func crashPropose(t *testing.T, runner *Runner, ctx context.Context, command queue.Command) queue.Result {
	t.Helper()
	proposal, err := proposeFixtureCommand(runner, ctx, command)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case outcome := <-proposal.Done:
		if outcome.Err != nil {
			t.Fatal(outcome.Err)
		}
		return outcome.Result
	case <-ctx.Done():
		t.Fatalf("等待提议应用超时: %v", ctx.Err())
		return queue.Result{}
	}
}

func crashTask(t *testing.T, runner *Runner) queue.TaskRecord {
	t.Helper()
	var tasks []queue.TaskRecord
	if err := runner.state.VisitTasks(func(task queue.TaskRecord, _ storage.BodyRef) error {
		tasks = append(tasks, task)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(tasks) != 1 {
		t.Fatalf("期望唯一任务，实际=%d", len(tasks))
	}
	return tasks[0]
}

type limitedCrashBuffer struct{ bytes.Buffer }

func (b *limitedCrashBuffer) Write(data []byte) (int, error) {
	const maxBytes = 64 * 1024
	remaining := maxBytes - b.Len()
	if remaining > 0 {
		if len(data) < remaining {
			_, _ = b.Buffer.Write(data)
		} else {
			_, _ = b.Buffer.Write(data[:remaining])
		}
	}
	return len(data), nil
}
