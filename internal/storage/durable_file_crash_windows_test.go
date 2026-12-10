//go:build windows && amd64

package storage

import (
	"bufio"
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

const durableWorkerEnv = "RIVETMQ_DURABLE_FILE_WORKER"
const durableDirectoryEnv = "RIVETMQ_DURABLE_FILE_DIRECTORY"
const durableStageEnv = "RIVETMQ_DURABLE_FILE_STAGE"
const durableSourceEnv = "RIVETMQ_DURABLE_FILE_SOURCE"
const durableTargetEnv = "RIVETMQ_DURABLE_FILE_TARGET"
const durableSizeEnv = "RIVETMQ_DURABLE_FILE_SIZE"
const durableSHAEnv = "RIVETMQ_DURABLE_FILE_SHA"
const durableNameEnv = "RIVETMQ_DURABLE_FILE_NAME"
const durablePrefix = "RIVETMQ_DURABLE_FILE "

type durableWorkerReport struct {
	Stage string `json:"stage"`
}
type durableCrashEvidence struct {
	Stage           string        `json:"stage"`
	Volume          durableVolume `json:"volume"`
	SourcePresent   bool          `json:"source_present"`
	TargetPresent   bool          `json:"target_present"`
	ProcessKill     bool          `json:"process_kill"`
	PowerLossTested bool          `json:"power_loss_tested"`
}

func TestDurableFileWorker(t *testing.T) {
	if os.Getenv(durableWorkerEnv) != "1" {
		return
	}
	dir := os.Getenv(durableDirectoryEnv)
	point := os.Getenv(durableStageEnv)
	size, e := strconv.ParseUint(os.Getenv(durableSizeEnv), 10, 64)
	if e != nil {
		t.Fatal(e)
	}
	checksum, e := hex.DecodeString(os.Getenv(durableSHAEnv))
	if e != nil || len(checksum) != 32 {
		t.Fatalf("worker SHA无效: %v", e)
	}
	var sum [32]byte
	copy(sum[:], checksum)
	src, dst := os.Getenv(durableSourceEnv), os.Getenv(durableTargetEnv)
	if filepath.Clean(filepath.Dir(src)) != filepath.Clean(dir) || filepath.Clean(filepath.Dir(dst)) != filepath.Clean(dir) {
		t.Fatalf("worker目录与source/target父路径不一致: dir=%q src=%q dst=%q", dir, src, dst)
	}
	want := SnapshotFile{Name: os.Getenv(durableNameEnv), Size: size, Checksum: sum}
	ops, e := nativeDurableFileOps()
	if e != nil {
		t.Fatal(e)
	}
	ops.stage = func(stage string) error {
		if stage != point {
			return nil
		}
		payload, e := json.Marshal(durableWorkerReport{Stage: stage})
		if e != nil {
			return e
		}
		if len(payload) > 8192 {
			return errors.New("worker JSON握手超过8KiB")
		}
		if _, e = fmt.Fprintln(os.Stdout, durablePrefix+string(payload)); e != nil {
			return e
		}
		select {}
	}
	report, e := publishDurableFile(context.Background(), src, dst, want, DurableFileLimits{MaxFileBytes: size}, ops)
	t.Fatalf("worker未停在指定边界 stage=%s report=%+v err=%v", point, report, e)
}
func TestDurableFileProcessCrashMatrix(t *testing.T) {
	points := []string{"source-opened", "source-verified", "source-synced", "source-closed", "renamed", "directory-synced", "target-verified"}
	for _, drive := range []string{"C:", "D:"} {
		for at, point := range points {
			t.Run(drive+"/"+point, func(t *testing.T) {
				var dir string
				if drive == "C:" {
					dir = t.TempDir()
				} else {
					dir = durableOwnTemp(t, durableProjectRoot(t))
				}
				durableRequireNTFS(t, dir, drive)
				src, dst, want, _ := durableRealPair(t, dir)
				volume, e := durableVolumeFor(dir)
				if e != nil {
					t.Fatal(e)
				}
				ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
				defer cancel()
				cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestDurableFileWorker$", "-test.timeout=25s")
				for _, item := range os.Environ() {
					if !strings.HasPrefix(strings.ToUpper(item), "RIVETMQ_DURABLE_FILE_") {
						cmd.Env = append(cmd.Env, item)
					}
				}
				cmd.Env = append(cmd.Env, durableWorkerEnv+"=1", durableDirectoryEnv+"="+dir, durableStageEnv+"="+point,
					durableSourceEnv+"="+src, durableTargetEnv+"="+dst, durableSizeEnv+"="+strconv.FormatUint(want.Size, 10),
					durableSHAEnv+"="+hex.EncodeToString(want.Checksum[:]), durableNameEnv+"="+want.Name)
				var stderr bytes.Buffer
				cmd.Stderr = &stderr
				stdout, e := cmd.StdoutPipe()
				if e != nil {
					t.Fatal(e)
				}
				if e = cmd.Start(); e != nil {
					t.Fatal(e)
				}
				waited := false
				cleanupProcess := func() error {
					if waited {
						return nil
					}
					killErr := cmd.Process.Kill()
					waitErr := cmd.Wait()
					waited = true
					var exitErr *exec.ExitError
					if killErr == nil && errors.As(waitErr, &exitErr) {
						waitErr = nil
					}
					var cleanupErr error
					if killErr != nil {
						cleanupErr = fmt.Errorf("清理worker Kill失败: %w", killErr)
					}
					if waitErr != nil {
						cleanupErr = errors.Join(cleanupErr, fmt.Errorf("清理worker Wait失败: %w", waitErr))
					}
					return cleanupErr
				}
				defer func() {
					if e := cleanupProcess(); e != nil {
						t.Error(e)
					}
				}()
				scanner := bufio.NewScanner(stdout)
				scanner.Buffer(make([]byte, 1024), 8192)
				matched := false
				for scanner.Scan() {
					line := scanner.Text()
					if strings.HasPrefix(line, durablePrefix) {
						var worker durableWorkerReport
						if e = json.Unmarshal([]byte(strings.TrimPrefix(line, durablePrefix)), &worker); e != nil {
							cleanupErr := cleanupProcess()
							t.Fatalf("JSON握手错误: %v; worker cleanup: %v", e, cleanupErr)
						}
						matched = worker.Stage == point
						break
					}
				}
				scanErr := scanner.Err()
				if !matched || scanErr != nil || ctx.Err() != nil {
					cleanupErr := cleanupProcess()
					t.Fatalf("未命中真实窗口: scan=%v cleanup=%v ctx=%v stderr=%s", scanErr, cleanupErr, ctx.Err(), stderr.String())
				}
				if e = cmd.Process.Kill(); e != nil {
					waitErr := cmd.Wait()
					waited = true
					t.Fatalf("主动Kill失败: %v; Wait=%v; stderr=%s", e, waitErr, stderr.String())
				}
				waitErr := cmd.Wait()
				waited = true
				var exitErr *exec.ExitError
				if !errors.As(waitErr, &exitErr) || ctx.Err() != nil {
					t.Fatalf("未确认主动Kill/Wait: wait=%v ctx=%v stderr=%s", waitErr, ctx.Err(), stderr.String())
				}
				wantPath, absent := src, dst
				if at >= 4 {
					wantPath, absent = dst, src
				}
				durableCheckFile(t, wantPath, want)
				if e = exclusivePublishProbeOpen(wantPath); e != nil {
					t.Fatalf("Wait后句柄仍占用: %v", e)
				}
				if _, e = os.Lstat(absent); !errors.Is(e, os.ErrNotExist) {
					t.Fatalf("另一路径状态错误: %v", e)
				}
				ev := durableCrashEvidence{Stage: point, Volume: volume, SourcePresent: at < 4, TargetPresent: at >= 4, ProcessKill: true, PowerLossTested: false}
				data, e := json.Marshal(ev)
				if e != nil {
					t.Fatal(e)
				}
				t.Logf("DurableFile crash证据 %s", data)
			})
		}
	}
}
