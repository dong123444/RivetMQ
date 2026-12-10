//go:build windows

package storage

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const publishProbeWorkerKey = "RIVETMQ_PUBLISH_PROBE_WORKER"
const publishProbeDirKey = "RIVETMQ_PUBLISH_PROBE_DIR"
const publishProbePointKey = "RIVETMQ_PUBLISH_PROBE_POINT"
const publishProbeReportPrefix = "RIVETMQ_PUBLISH_PROBE "

type publishProbeWorkerReport struct {
	Boundary publishProbeStage `json:"boundary"`
}
type publishProbeCrashEvidence struct {
	Boundary        publishProbeStage       `json:"boundary"`
	Environment     publishProbeEnvironment `json:"environment"`
	SourcePresent   bool                    `json:"observed_source"`
	TargetPresent   bool                    `json:"observed_target"`
	ProcessKill     bool                    `json:"process_kill"`
	PowerLossTested bool                    `json:"power_loss_tested"`
}

func TestPublishProbeWorker(t *testing.T) {
	if os.Getenv(publishProbeWorkerKey) != "1" {
		return
	}
	dir := os.Getenv(publishProbeDirKey)
	point := publishProbeStage(os.Getenv(publishProbePointKey))
	report, err := runPublishProbe(dir, nativePublishProbeOps(), func(stage publishProbeStage) error {
		if stage != point {
			return nil
		}
		if _, err := fmt.Fprint(os.Stdout, publishProbeReportPrefix); err != nil {
			return err
		}
		if err := json.NewEncoder(os.Stdout).Encode(publishProbeWorkerReport{Boundary: stage}); err != nil {
			return err
		}
		select {}
	})
	t.Fatalf("子进程未命中窗口：report=%+v err=%v", report, err)
}

func TestPublishProbeProcessCrashMatrix(t *testing.T) {
	points := []publishProbeStage{probeCreated, probeWritten, probeFileSynced, probeClosed, probeRenamed, probeDirSynced, probeVerified}
	for at, point := range points {
		t.Run(string(point), func(t *testing.T) {
			dir := t.TempDir()
			environment, err := nativePublishProbeEnvironment(dir)
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			command := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestPublishProbeWorker$", "-test.timeout=25s")
			for _, item := range os.Environ() {
				if !strings.HasPrefix(strings.ToUpper(item), "RIVETMQ_PUBLISH_PROBE_") {
					command.Env = append(command.Env, item)
				}
			}
			command.Env = append(command.Env, publishProbeWorkerKey+"=1", publishProbeDirKey+"="+dir, publishProbePointKey+"="+string(point))
			var stderr bytes.Buffer
			command.Stderr = &stderr
			stdout, err := command.StdoutPipe()
			if err != nil {
				t.Fatal(err)
			}
			if err = command.Start(); err != nil {
				t.Fatal(err)
			}
			// 所有提前失败路径也结束并回收本测试启动的唯一子进程。
			waited := false
			defer func() {
				if !waited {
					_ = command.Process.Kill()
					_ = command.Wait()
				}
			}()
			scanner := bufio.NewScanner(stdout)
			scanner.Buffer(make([]byte, 1024), 8192)
			var worker publishProbeWorkerReport
			matched := false
			for scanner.Scan() {
				line := scanner.Text()
				if !strings.HasPrefix(line, publishProbeReportPrefix) {
					continue
				}
				if err = json.Unmarshal([]byte(strings.TrimPrefix(line, publishProbeReportPrefix)), &worker); err != nil {
					t.Fatal(err)
				}
				matched = true
				break
			}
			scanErr := scanner.Err()
			if !matched || scanErr != nil || worker.Boundary != point || ctx.Err() != nil {
				_ = command.Process.Kill()
				waitErr := command.Wait()
				waited = true
				t.Fatalf("窗口未命中：worker=%+v scan=%v wait=%v context=%v stderr=%s", worker, scanErr, waitErr, ctx.Err(), stderr.String())
			}
			if err = command.Process.Kill(); err != nil {
				t.Fatal(err)
			}
			waitErr := command.Wait()
			waited = true
			var exitErr *exec.ExitError
			if !errors.As(waitErr, &exitErr) || ctx.Err() != nil {
				t.Fatalf("未确认主动终止：wait=%v context=%v", waitErr, ctx.Err())
			}
			source, target := filepath.Join(dir, probeSource), filepath.Join(dir, probeTarget)
			expectedPath, absentPath := source, target
			if at >= 4 {
				expectedPath, absentPath = target, source
			}
			content := publishProbePayload
			if point == probeCreated {
				content = nil
			}
			if err = verifyPublishProbeFile(expectedPath, int64(len(content)), sha256.Sum256(content)); err != nil {
				t.Fatal(err)
			}
			if err = exclusivePublishProbeOpen(expectedPath); err != nil {
				t.Fatalf("子进程退出后句柄仍占用：%v", err)
			}
			if _, err = os.Lstat(absentPath); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("另一路径状态错误：%v", err)
			}
			evidence := publishProbeCrashEvidence{Boundary: point, Environment: environment, SourcePresent: at < 4, TargetPresent: at >= 4, ProcessKill: true, PowerLossTested: false}
			encoded, err := json.Marshal(evidence)
			if err != nil {
				t.Fatal(err)
			}
			t.Logf("发布探针证据 %s", encoded)
		})
	}
}
