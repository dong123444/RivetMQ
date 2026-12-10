package storage

import (
	"bufio"
	"bytes"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/logcodec"
)

const (
	batchCrashRootEnv  = "RIVETMQ_BATCH_CRASH_ROOT"
	batchCrashPointEnv = "RIVETMQ_BATCH_CRASH_POINT"
)

func TestBatchCrashWorker(t *testing.T) {
	root := os.Getenv(batchCrashRootEnv)
	if root == "" {
		return
	}
	if !filepath.IsAbs(root) {
		t.Fatal("崩溃worker目录必须是绝对路径")
	}
	id := validIdentity()
	directory, err := OpenDirectory(root, id)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := directory.Close(); err != nil {
			t.Error("关闭崩溃worker目录", err)
		}
	}()
	writer, recovered, err := OpenWAL(directory, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := writer.Close(); err != nil {
			t.Error("关闭崩溃worker WAL", err)
		}
	}()
	if len(recovered.Entries) != 2 {
		t.Fatalf("崩溃worker没有读到两条权威WAL记录: %d", len(recovered.Entries))
	}
	stores, err := OpenFreshCatalogStores(
		filepath.Join(directory.RunDir(), "state.db"),
		filepath.Join(directory.RunDir(), "body"), id, DefaultBodyCatalogLimits(), nil,
	)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if stores.State != nil {
			if err := stores.State.Close(); err != nil {
				t.Error("关闭崩溃worker状态", err)
			}
		}
		if stores.Body != nil {
			if err := stores.Body.Close(); err != nil {
				t.Error("关闭崩溃worker正文", err)
			}
		}
	}()
	genesis, err := logcodec.Decode(recovered.Entries[0].Data)
	if err != nil || genesis.Genesis == nil {
		t.Fatalf("解码崩溃worker Genesis失败: %v", err)
	}
	if err := stores.State.ApplyGenesis(recovered.Entries[0], *genesis.Genesis); err != nil {
		t.Fatal(err)
	}
	frame, err := logcodec.Decode(recovered.Entries[1].Data)
	if err != nil || frame.Batch == nil {
		t.Fatalf("解码崩溃worker批次失败: %v", err)
	}
	point := Point(os.Getenv(batchCrashPointEnv))
	if point != AfterBodyAppend && point != AfterDBCommit {
		t.Fatalf("未知崩溃接缝: %q", point)
	}
	var notified bool
	stopAtPoint := func(got Point) error {
		if got == point && !notified {
			notified = true
			if _, err := fmt.Fprintln(os.Stdout, "READY_FOR_KILL"); err != nil {
				return err
			}
			<-make(chan struct{})
		}
		return nil
	}
	if point == AfterBodyAppend {
		stores.Body.hook = stopAtPoint
	} else {
		stores.State.hook = stopAtPoint
	}
	if _, err := applyKernelBatchCommand(stores.State, recovered.Entries[1], *frame.Batch, stores.Body); err != nil {
		t.Fatal(err)
	}
	t.Fatal("批次应用返回，崩溃接缝未停住worker")
}

func TestBatchProcessKillLeavesWALAsRebuildAuthority(t *testing.T) {
	for _, point := range []Point{AfterBodyAppend, AfterDBCommit} {
		t.Run(string(point), func(t *testing.T) {
			root := t.TempDir()
			id, _ := writeMixedBatchWAL(t, root)
			executable, err := os.Executable()
			if err != nil {
				t.Fatal(err)
			}
			command := exec.Command(executable, "-test.run=^TestBatchCrashWorker$", "-test.timeout=45s")
			command.Env = append(os.Environ(), batchCrashRootEnv+"="+root, batchCrashPointEnv+"="+string(point))
			stdout, err := command.StdoutPipe()
			if err != nil {
				t.Fatal(err)
			}
			var stderr bytes.Buffer
			command.Stderr = &stderr
			if err := command.Start(); err != nil {
				t.Fatal(err)
			}
			lineResult := make(chan struct {
				line string
				err  error
			}, 1)
			go func() {
				line, readErr := bufio.NewReader(stdout).ReadString('\n')
				lineResult <- struct {
					line string
					err  error
				}{line: line, err: readErr}
			}()
			select {
			case ready := <-lineResult:
				if ready.err != nil || strings.TrimSpace(ready.line) != "READY_FOR_KILL" {
					_ = command.Process.Kill()
					waitErr := command.Wait()
					t.Fatalf("worker未到达崩溃接缝: line=%q read=%v wait=%v stderr=%s", ready.line, ready.err, waitErr, stderr.String())
				}
			case <-time.After(45 * time.Second):
				killErr := command.Process.Kill()
				waitErr := command.Wait()
				t.Fatalf("worker未及时到达崩溃接缝: kill=%v wait=%v stderr=%s", killErr, waitErr, stderr.String())
			}
			killErr := command.Process.Kill()
			waitErr := command.Wait()
			if killErr != nil || waitErr == nil {
				t.Fatalf("未证明真实进程被终止: Kill=%v Wait=%v stderr=%s", killErr, waitErr, stderr.String())
			}

			_, _, stores, recovered := openBatchRecoveryRun(t, root, id)
			if len(recovered.Entries) != 2 || recovered.HardState.Commit != 2 {
				t.Fatalf("进程终止后权威WAL不完整: %+v", recovered)
			}
			applyMixedBatchEntries(t, stores, recovered.Entries)
			refs := liveTaskRefs(t, stores.State)
			if len(refs) != 2 {
				t.Fatalf("真实进程终止后从WAL重建结果不完整: %d", len(refs))
			}
		})
	}
}
