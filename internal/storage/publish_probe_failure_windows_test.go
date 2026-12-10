//go:build windows

package storage

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"syscall"
	"testing"
)

type publishProbeFake struct {
	trace []string
	fail  string
	short bool
	cause error
}

func (f *publishProbeFake) call(name string) error {
	f.trace = append(f.trace, name)
	if name == f.fail {
		return f.cause
	}
	return nil
}
func (f *publishProbeFake) Write(p []byte) (int, error) {
	err := f.call("write")
	if err != nil {
		return 0, err
	}
	if f.short {
		return len(p) - 1, nil
	}
	return len(p), nil
}
func (f *publishProbeFake) Sync() error  { return f.call("sync") }
func (f *publishProbeFake) Close() error { return f.call("close") }
func (f *publishProbeFake) ops() publishProbeOps {
	return publishProbeOps{
		create: func(string) (publishProbeFile, error) {
			if err := f.call("create"); err != nil {
				return nil, err
			}
			return f, nil
		},
		move:    func(string, string) error { return f.call("move") },
		syncDir: func(string) error { return f.call("dirsync") },
		verify:  func(string, int64, [32]byte) error { return f.call("verify") },
	}
}

func TestPublishProbeOrder(t *testing.T) {
	fake := &publishProbeFake{}
	var stages []publishProbeStage
	report, err := runPublishProbe(t.TempDir(), fake.ops(), func(s publishProbeStage) error {
		stages = append(stages, s)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	wantTrace := []string{"create", "write", "sync", "close", "move", "dirsync", "verify"}
	wantStages := []publishProbeStage{probeCreated, probeWritten, probeFileSynced, probeClosed, probeRenamed, probeDirSynced, probeVerified}
	if !reflect.DeepEqual(fake.trace, wantTrace) || !reflect.DeepEqual(stages, wantStages) {
		t.Fatalf("顺序错误：trace=%v stages=%v", fake.trace, stages)
	}
	if report.LastCompleted != probeVerified || !report.RenameAttempted || !report.WriterClosed || !report.TargetVerified {
		t.Fatalf("报告错误：%+v", report)
	}
}

func TestPublishProbeOperationFailures(t *testing.T) {
	all := []string{"create", "write", "sync", "close", "move", "dirsync", "verify"}
	completed := []publishProbeStage{"", probeCreated, probeWritten, probeFileSynced, probeClosed, probeRenamed, probeDirSynced}
	for at, operation := range all {
		t.Run(operation, func(t *testing.T) {
			cause := fmt.Errorf("注入 %s 失败", operation)
			fake := &publishProbeFake{fail: operation, cause: cause}
			report, err := runPublishProbe(t.TempDir(), fake.ops(), nil)
			if !errors.Is(err, cause) {
				t.Fatalf("原因丢失：%v", err)
			}
			want := append([]string(nil), all[:at+1]...)
			if operation == "write" || operation == "sync" {
				want = append(want, "close")
			}
			if !reflect.DeepEqual(fake.trace, want) {
				t.Fatalf("失败后继续执行：%v", fake.trace)
			}
			if report.LastCompleted != completed[at] || report.RenameAttempted != (at >= 4) || report.TargetVerified {
				t.Fatalf("失败报告错误：%+v", report)
			}
			if report.WriterClosed != (at > 0 && operation != "close") {
				t.Fatalf("关闭证据错误：%+v", report)
			}
		})
	}
}

func TestPublishProbeShortWrite(t *testing.T) {
	fake := &publishProbeFake{short: true}
	report, err := runPublishProbe(t.TempDir(), fake.ops(), nil)
	if !errors.Is(err, io.ErrShortWrite) || report.LastCompleted != probeCreated || report.RenameAttempted || !report.WriterClosed {
		t.Fatalf("短写被接纳：report=%+v err=%v", report, err)
	}
	if !reflect.DeepEqual(fake.trace, []string{"create", "write", "close"}) {
		t.Fatal(fake.trace)
	}
}

func TestPublishProbeHookFailures(t *testing.T) {
	points := []publishProbeStage{probeCreated, probeWritten, probeFileSynced, probeClosed, probeRenamed, probeDirSynced, probeVerified}
	for at, point := range points {
		t.Run(string(point), func(t *testing.T) {
			fake := &publishProbeFake{}
			cause := errors.New("完成边界故障")
			report, err := runPublishProbe(t.TempDir(), fake.ops(), func(s publishProbeStage) error {
				if s == point {
					return cause
				}
				return nil
			})
			if !errors.Is(err, cause) || report.LastCompleted != point || report.RenameAttempted != (at >= 4) || report.TargetVerified != (point == probeVerified) || !report.WriterClosed {
				t.Fatalf("边界报告错误：report=%+v err=%v", report, err)
			}
			all := []string{"create", "write", "sync", "close", "move", "dirsync", "verify"}
			want := append([]string(nil), all[:at+1]...)
			if at < 3 {
				want = append(want, "close")
			}
			if !reflect.DeepEqual(fake.trace, want) {
				t.Fatalf("边界失败后继续：%v", fake.trace)
			}
		})
	}
}

func TestPublishProbeCleanupCloseFailure(t *testing.T) {
	fake := &publishProbeFake{fail: "close", cause: errors.New("关闭失败")}
	first := errors.New("边界失败")
	report, err := runPublishProbe(t.TempDir(), fake.ops(), func(publishProbeStage) error { return first })
	if !errors.Is(err, first) || !errors.Is(err, fake.cause) || report.WriterClosed || report.RenameAttempted {
		t.Fatalf("关闭错误被吞没：report=%+v err=%v", report, err)
	}
}

func TestPublishProbeNativeRoundTrip(t *testing.T) {
	dir := t.TempDir()
	report, err := runPublishProbe(dir, nativePublishProbeOps(), nil)
	if err != nil {
		t.Fatalf("原生发布失败：report=%+v err=%v", report, err)
	}
	if report.LastCompleted != probeVerified || !report.TargetVerified {
		t.Fatal(report)
	}
	if _, err = os.Lstat(filepath.Join(dir, probeSource)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("源文件仍在：%v", err)
	}
	if err = exclusivePublishProbeOpen(filepath.Join(dir, probeTarget)); err != nil {
		t.Fatal(err)
	}
}

func TestPublishProbeExistingFilesPreserved(t *testing.T) {
	for _, name := range []string{probeSource, probeTarget} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, name)
			original := []byte("已存在的探针夹具")
			if err := os.WriteFile(path, original, 0600); err != nil {
				t.Fatal(err)
			}
			report, err := runPublishProbe(dir, nativePublishProbeOps(), nil)
			if err == nil || report.TargetVerified {
				t.Fatalf("覆盖碰撞未拒绝：%+v", report)
			}
			actual, readErr := os.ReadFile(path)
			if readErr != nil || string(actual) != string(original) {
				t.Fatalf("原文件被改动：%q %v", actual, readErr)
			}
			if name == probeSource && report.RenameAttempted {
				t.Fatal("源文件碰撞后仍尝试更名")
			}
			if name == probeTarget {
				if !report.RenameAttempted {
					t.Fatal("未记录更名尝试")
				}
				if err = verifyPublishProbeFile(filepath.Join(dir, probeSource), int64(len(publishProbePayload)), publishProbeChecksum); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}

func TestPublishProbeMovedThenErrorPreserved(t *testing.T) {
	dir := t.TempDir()
	ops := nativePublishProbeOps()
	nativeMove := ops.move
	cause := errors.New("更名完成但调用方收到错误")
	ops.move = func(from, to string) error {
		if err := nativeMove(from, to); err != nil {
			return err
		}
		return cause
	}
	report, err := runPublishProbe(dir, ops, nil)
	if !errors.Is(err, cause) || !report.RenameAttempted || report.LastCompleted != probeClosed || report.TargetVerified {
		t.Fatalf("不明结果被误报：%+v %v", report, err)
	}
	if err = verifyPublishProbeFile(filepath.Join(dir, probeTarget), int64(len(publishProbePayload)), publishProbeChecksum); err != nil {
		t.Fatal(err)
	}
	if _, err = os.Lstat(filepath.Join(dir, probeSource)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("源文件状态错误：%v", err)
	}
}

func TestPublishProbeParentSyncFailurePreservesTarget(t *testing.T) {
	dir := t.TempDir()
	ops := nativePublishProbeOps()
	cause := errors.New("目录同步失败")
	ops.syncDir = func(string) error { return cause }
	report, err := runPublishProbe(dir, ops, nil)
	if !errors.Is(err, cause) || report.LastCompleted != probeRenamed || !report.RenameAttempted || report.TargetVerified {
		t.Fatalf("同步失败误报完成：%+v %v", report, err)
	}
	if err = verifyPublishProbeFile(filepath.Join(dir, probeTarget), int64(len(publishProbePayload)), publishProbeChecksum); err != nil {
		t.Fatal(err)
	}
}

func TestPublishProbeVerificationRejectsDamage(t *testing.T) {
	for _, content := range [][]byte{[]byte("错误内容"), publishProbePayload[:len(publishProbePayload)-1], append(append([]byte(nil), publishProbePayload...), 0)} {
		dir := t.TempDir()
		path := filepath.Join(dir, probeTarget)
		if err := os.WriteFile(path, content, 0600); err != nil {
			t.Fatal(err)
		}
		if err := verifyPublishProbeFile(path, int64(len(publishProbePayload)), publishProbeChecksum); err == nil {
			t.Fatal("损坏内容未拒绝")
		}
		if err := exclusivePublishProbeOpen(path); err != nil {
			t.Fatalf("验证返回后仍持有句柄：%v", err)
		}
	}
}

func TestPublishProbeNativeBoolAndEnvironment(t *testing.T) {
	if err := publishProbeBoolError(1, syscall.ERROR_ACCESS_DENIED); err != nil {
		t.Fatal("成功返回值被旧 LastError 覆盖")
	}
	if !errors.Is(publishProbeBoolError(0, syscall.Errno(0)), syscall.EINVAL) {
		t.Fatal("零错误码掩盖失败")
	}
	if !errors.Is(publishProbeBoolError(0, syscall.ERROR_ACCESS_DENIED), syscall.ERROR_ACCESS_DENIED) {
		t.Fatal("原生错误码丢失")
	}
	environment, err := nativePublishProbeEnvironment(t.TempDir())
	if err != nil || environment.GOOS != "windows" || environment.VolumeRoot == "" || environment.FileSystem == "" {
		t.Fatalf("环境报告错误：%+v %v", environment, err)
	}
	t.Logf("实际卷环境：%+v；未执行断电验证", environment)
}

func TestPublishProbeInvalidDirectory(t *testing.T) {
	for _, dir := range []string{"relative", filepath.Join(t.TempDir(), "missing")} {
		fake := &publishProbeFake{}
		report, err := runPublishProbe(dir, fake.ops(), nil)
		if err == nil || len(fake.trace) != 0 || report.RenameAttempted {
			t.Fatalf("无效路径仍执行：%+v %v", report, err)
		}
	}
}
