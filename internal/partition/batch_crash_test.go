package partition

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/storage"
)

const (
	batchCrashWorkerEnv = "RIVETMQ_BATCH_CRASH_WORKER"
	batchCrashDirEnv    = "RIVETMQ_BATCH_CRASH_DIR"
	batchCrashPointEnv  = "RIVETMQ_BATCH_CRASH_POINT"
)

type batchCrashReport struct {
	Point      string `json:"point"`
	Applied    uint64 `json:"applied"`
	Commit     uint64 `json:"commit"`
	BaseCommit uint64 `json:"base_commit"`
}

// TestBatchCrashWorker仅由父测试启动，在真实存储hook内等待进程Kill。
func TestBatchCrashWorker(t *testing.T) {
	if os.Getenv(batchCrashWorkerEnv) != "1" {
		return
	}
	root, point := os.Getenv(batchCrashDirEnv), storage.Point(os.Getenv(batchCrashPointEnv))
	if !filepath.IsAbs(root) || point == "" {
		t.Fatalf("worker参数非法：dir=%q point=%q", root, point)
	}
	var armed atomic.Bool
	var fired atomic.Bool
	var baseline atomic.Uint64
	var runner *Runner
	hook := func(got storage.Point) error {
		if !armed.Load() || got != point || !fired.CompareAndSwap(false, true) {
			return nil
		}
		if (point == storage.AfterWALSave || point == storage.AfterWALSync) && runner.node.Status().Commit <= baseline.Load() {
			fired.Store(false)
			return nil
		}
		meta, err := runner.state.Meta()
		if err != nil {
			return err
		}
		report := batchCrashReport{Point: string(got), Applied: meta.AppliedIndex, Commit: runner.node.Status().Commit, BaseCommit: baseline.Load()}
		if err := json.NewEncoder(os.Stdout).Encode(report); err != nil {
			return err
		}
		select {}
	}
	var err error
	runner, err = openAuthorizedOwnerFixture(t, Options{DataDir: root, Identity: runnerIdentity([]uint64{1}, 1), ManualTicks: true, Hook: hook})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := runner.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	for !runner.Status().Ready {
		select {
		case <-ctx.Done():
			t.Fatalf("Campaign后未达到Ready：%v", ctx.Err())
		case <-deadline.C:
			t.Fatalf("Campaign后未达到Ready：%+v", runner.Status())
		case <-time.After(5 * time.Millisecond):
		}
	}
	baseline.Store(runner.node.Status().Commit)
	armed.Store(true)
	go func() {
		proposal, proposeErr := proposeFixtureBatch(runner, ctx, testBatchPublish("crash-a", "crash-b"))
		if proposeErr != nil {
			return
		}
		<-proposal.Done
	}()
	time.Sleep(5 * time.Second)
	t.Fatalf("批次worker未命中真实hook：%s", point)
}

func TestBatchCrashRecoveryAtOwnerWALAndApplyBoundaries(t *testing.T) {
	points := []storage.Point{
		storage.AfterWALSave,
		storage.AfterWALSync,
		storage.AfterDBCommit,
		storage.BeforeCompletion,
	}
	for _, point := range points {
		t.Run(string(point), func(t *testing.T) {
			root := t.TempDir()
			report, stderr := killBatchCrashWorker(t, root, point)
			if report.Point != string(point) {
				t.Fatalf("worker报告hook点=%q，期望=%q", report.Point, point)
			}
			if (point == storage.AfterWALSave || point == storage.AfterWALSync) && report.Commit <= report.BaseCommit {
				t.Fatalf("WAL hook未命中新批次HardState.Commit：report=%+v", report)
			}
			if (point == storage.AfterWALSave || point == storage.AfterWALSync) && report.Applied >= report.Commit {
				t.Fatalf("WAL hook发生在状态机应用后，不是DB前边界：report=%+v", report)
			}
			if (point == storage.AfterDBCommit || point == storage.BeforeCompletion) && report.Applied != report.Commit {
				t.Fatalf("DB提交/完成hook未观察到新批次applied：report=%+v", report)
			}
			verifyBatchCrashRecovery(t, root, point, report, stderr)
		})
	}
}

func killBatchCrashWorker(t *testing.T, root string, point storage.Point) (batchCrashReport, string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(ctx, executable, "-test.run=^TestBatchCrashWorker$", "-test.v")
	cmd.Env = append(os.Environ(), batchCrashWorkerEnv+"=1", batchCrashDirEnv+"="+root, batchCrashPointEnv+"="+string(point))
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	var stderr batchCrashBuffer
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	reports := make(chan batchCrashReport, 1)
	readErrors := make(chan error, 1)
	go func() {
		scanner := bufio.NewScanner(stdout)
		scanner.Buffer(make([]byte, 1024), 32*1024)
		for scanner.Scan() {
			var report batchCrashReport
			if json.Unmarshal(scanner.Bytes(), &report) == nil && report.Point != "" {
				reports <- report
				return
			}
		}
		if err := scanner.Err(); err != nil {
			readErrors <- err
		} else {
			readErrors <- io.EOF
		}
	}()
	waited := make(chan error, 1)
	go func() { waited <- cmd.Wait() }()
	var report batchCrashReport
	select {
	case report = <-reports:
	case readErr := <-readErrors:
		waitErr := <-waited
		t.Fatalf("worker未报告hook：scan=%v wait=%v stderr=%s", readErr, waitErr, stderr.String())
	case <-ctx.Done():
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
		}
		waitErr := <-waited
		t.Fatalf("等待批次worker超时：%v wait=%v stderr=%s", ctx.Err(), waitErr, stderr.String())
	}
	pid := cmd.Process.Pid
	killErr := cmd.Process.Kill()
	if killErr != nil {
		waitErr := <-waited
		t.Fatalf("真实Kill失败：pid=%d point=%s kill=%v wait=%v exit=%v", pid, point, killErr, waitErr, cmd.ProcessState)
	}
	waitErr := <-waited
	if waitErr == nil || cmd.ProcessState == nil || cmd.ProcessState.ExitCode() == 0 {
		t.Fatalf("真实Kill后进程退出证据不成立：pid=%d point=%s kill=%v wait=%v state=%v", pid, point, killErr, waitErr, cmd.ProcessState)
	}
	t.Logf("真实子进程Kill证据：pid=%d point=%s kill=%v wait=%v exit=%d", pid, point, killErr, waitErr, cmd.ProcessState.ExitCode())
	return report, stderr.String()
}

func verifyBatchCrashRecovery(t *testing.T, root string, point storage.Point, report batchCrashReport, stderr string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	runner, err := openAuthorizedOwnerFixture(t, Options{DataDir: root, Identity: runnerIdentity([]uint64{1}, 1), ManualTicks: true})
	if err != nil {
		t.Fatalf("真实Kill后runner恢复失败（%s）：%v stderr=%s", point, err, stderr)
	}
	defer func() {
		closeCtx, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		if err := runner.Close(closeCtx); err != nil {
			t.Errorf("关闭批次崩溃恢复runner：%v", err)
		}
	}()
	var tasks []queue.TaskRecord
	if err := runner.state.VisitTasks(func(task queue.TaskRecord, _ storage.BodyRef) error {
		tasks = append(tasks, task)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	sort.Slice(tasks, func(i, j int) bool { return tasks[i].ID.Position.Ordinal < tasks[j].ID.Position.Ordinal })
	if len(tasks) != 0 && len(tasks) != 2 {
		t.Fatalf("恢复产生部分批次，违反原子性：point=%s tasks=%d hook=%+v", point, len(tasks), report)
	}
	if point != storage.AfterWALSave && len(tasks) != 2 {
		t.Fatalf("Sync后或DB提交后Kill应恢复完整批次：point=%s tasks=%d hook=%+v", point, len(tasks), report)
	}
	if len(tasks) == 0 {
		return
	}
	for i, task := range tasks {
		if task.ID.Position.Index != tasks[0].ID.Position.Index || task.ID.Position.Ordinal != uint32(i) || task.ID.Position.Index != report.Commit {
			t.Fatalf("恢复后的批次位置不共用index/连续ordinal：i=%d task=%+v first=%+v", i, task.ID.Position, tasks[0].ID.Position)
		}
		body, err := runner.ReadBody(ctx, task.ID)
		want := "crash-a"
		if i == 1 {
			want = "crash-b"
		}
		if err != nil || string(body) != want {
			t.Fatalf("恢复ordinal %d正文错误：%q %v", i, body, err)
		}
	}
}

type batchCrashBuffer struct{ data []byte }

func (b *batchCrashBuffer) Write(p []byte) (int, error) {
	const limit = 32 * 1024
	remaining := limit - len(b.data)
	if remaining > 0 {
		if len(p) > remaining {
			b.data = append(b.data, p[:remaining]...)
		} else {
			b.data = append(b.data, p...)
		}
	}
	return len(p), nil
}

func (b *batchCrashBuffer) String() string { return string(b.data) }
