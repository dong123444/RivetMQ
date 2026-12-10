package metaraft

import (
	"bufio"
	"context"
	"crypto/sha256"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metastore"
)

func TestMetaRaftCrashHelperProcess(t *testing.T) {
	root := os.Getenv("RIVETMQ_M2B_CRASH_DIR")
	if root == "" {
		return
	}
	identity := m2bIdentity(1)
	target := os.Getenv("RIVETMQ_M2B_CRASH_POINT")
	armed := atomic.Bool{}
	runner, err := Open(Options{
		DataDir:     root,
		Identity:    identity,
		ManualTicks: true,
		Hook: func(point metastore.Point) error {
			if armed.Load() && string(point) == target {
				_, _ = os.Stderr.WriteString("M2B_CRASH_WINDOW=" + target + "\n")
				select {}
			}
			return nil
		},
	})
	if err != nil {
		t.Fatalf("crash helper Open: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := m2bElectUntilReady(ctx, runner, 1); err != nil {
		t.Fatalf("crash helper 等待 ready: %v", err)
	}
	commit := func(command meta.Command) {
		proposal, err := runner.Propose(ctx, command)
		if err != nil {
			t.Fatalf("crash helper 提议登记命令: %v", err)
		}
		for {
			select {
			case outcome := <-proposal.Done:
				if outcome.Err != nil {
					t.Fatalf("crash helper 登记命令: %v", outcome.Err)
				}
				return
			default:
			}
			if err := runner.Tick(ctx); err != nil {
				t.Fatalf("crash helper Tick: %v", err)
			}
		}
	}
	commit(m2bRegisterNodeCommand("crash-baseline", 19001))
	// completion 在 Advance 前交付，先用 owner 命令确保 baseline 的整个 Ready 已结束。
	if err = runner.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	armed.Store(true)
	proposal, err := runner.Propose(ctx, m2bRegisterNodeCommand("crash-window-node", 19002))
	if err != nil {
		t.Fatalf("crash helper 提议登记命令: %v", err)
	}
	for {
		select {
		case outcome := <-proposal.Done:
			if outcome.Err != nil {
				t.Fatalf("crash helper 登记命令: %v", outcome.Err)
			}
			return
		default:
		}
		if err := runner.Tick(ctx); err != nil {
			t.Fatalf("crash helper Tick: %v", err)
		}
	}
}

func TestMetaRaftCrashKillAtEveryPersistenceBoundaryReopensFromWAL(t *testing.T) {
	preservedCount := 0
	points := []metastore.Point{
		metastore.AfterWALSave,
		metastore.AfterWALSync,
		metastore.BeforeDBCommit,
		metastore.AfterDBCommit,
		metastore.BeforeCompletion,
		metastore.BeforeAdvance,
	}
	for _, point := range points {
		t.Run(string(point), func(t *testing.T) {
			root := filepath.Join(t.TempDir(), "crash-rf1")
			command := exec.Command(os.Args[0], "-test.run=^TestMetaRaftCrashHelperProcess$")
			command.Env = append(os.Environ(), "RIVETMQ_M2B_CRASH_DIR="+root, "RIVETMQ_M2B_CRASH_POINT="+string(point))
			stderr, err := command.StderrPipe()
			if err != nil {
				t.Fatal(err)
			}
			if err = command.Start(); err != nil {
				t.Fatalf("启动 crash 子进程: %v", err)
			}
			ready := make(chan string, 1)
			go func() {
				scanner := bufio.NewScanner(stderr)
				for scanner.Scan() {
					if line := scanner.Text(); strings.HasPrefix(line, "M2B_CRASH_WINDOW=") {
						ready <- line
						return
					}
				}
				ready <- ""
			}()
			select {
			case line := <-ready:
				if line != "M2B_CRASH_WINDOW="+string(point) {
					_ = command.Process.Kill()
					_ = command.Wait()
					t.Fatalf("子进程未到达 %s 故障窗口，收到 %q", point, line)
				}
			case <-time.After(15 * time.Second):
				_ = command.Process.Kill()
				_ = command.Wait()
				t.Fatalf("等待 %s 故障窗口超时", point)
			}
			if err = command.Process.Kill(); err != nil {
				t.Fatalf("Kill crash 子进程: %v", err)
			}
			_ = command.Wait()
			// Kill 后的官方 pipeline 私有文件只能保留，不能成为恢复事实。
			tempHashes := make(map[string][32]byte)
			for _, name := range []string{"0.tmp", "1.tmp"} {
				path := filepath.Join(root, "wal", name)
				f, err := os.Open(path)
				if os.IsNotExist(err) {
					continue
				}
				if err != nil {
					t.Fatal(err)
				}
				h := sha256.New()
				_, readErr := io.Copy(h, f)
				closeErr := f.Close()
				if readErr != nil || closeErr != nil {
					t.Fatal(readErr, closeErr)
				}
				var sum [32]byte
				copy(sum[:], h.Sum(nil))
				tempHashes[name] = sum
			}

			runner, err := Open(Options{DataDir: root, Identity: m2bIdentity(1), ManualTicks: true})
			if err != nil {
				t.Fatalf("Kill 后从 WAL 重开: %v", err)
			}
			defer runner.Close(context.Background())
			for name, before := range tempHashes {
				path := filepath.Join(root, "preserved", filepath.Base(runner.directory.RunDir()), name)
				f, err := os.Open(path)
				if err != nil {
					t.Fatalf("Kill 遗留 %s 未保留: %v", name, err)
				}
				h := sha256.New()
				_, readErr := io.Copy(h, f)
				closeErr := f.Close()
				var after [32]byte
				copy(after[:], h.Sum(nil))
				if readErr != nil || closeErr != nil || after != before {
					t.Fatalf("Kill 遗留 %s 被覆盖或改变", name)
				}
				preservedCount++
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err = m2bElectUntilReady(ctx, runner, 1); err != nil {
				t.Fatalf("Kill 后重开未恢复 ready: %v; status=%+v", err, runner.Status())
			}
			for _, uid := range []string{"crash-baseline", "crash-window-node"} {
				read, readErr := runner.ReadLocal(ctx, metastore.Query{Kind: metastore.QueryNode, NodeUID: meta.NodeUID(uid)})
				if readErr != nil || !read.Value.Found {
					t.Fatalf("Kill 后缺少 WAL 应恢复的登记 %q: found=%v err=%v", uid, read.Value.Found, readErr)
				}
			}
		})
	}
	if preservedCount == 0 {
		t.Fatal("六个真实 Kill 窗口均未观察到 pipeline 临时文件，缺少保留路径证据")
	}
}
