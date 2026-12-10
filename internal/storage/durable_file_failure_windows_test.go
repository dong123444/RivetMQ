//go:build windows && amd64

package storage

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

func durableProjectRoot(t *testing.T) string {
	t.Helper()
	wd, e := os.Getwd()
	if e != nil {
		t.Fatal(e)
	}
	root := filepath.Clean(filepath.Join(wd, "..", ".."))
	if _, e = os.Stat(filepath.Join(root, "go.mod")); e != nil {
		t.Fatalf("未从storage工作目录定位项目根: %v", e)
	}
	return root
}
func durableOwnTemp(t *testing.T, root string) string {
	t.Helper()
	dir, e := os.MkdirTemp(root, ".durable-file-test-")
	if e != nil {
		t.Fatal(e)
	}
	abs, e := filepath.Abs(dir)
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() {
		resolvedRoot, e := filepath.EvalSymlinks(root)
		if e != nil {
			t.Error(e)
			return
		}
		resolvedDir, e := filepath.EvalSymlinks(abs)
		if e != nil {
			t.Error(e)
			return
		}
		rel, e := filepath.Rel(resolvedRoot, resolvedDir)
		if e != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || !strings.HasPrefix(filepath.Base(resolvedDir), ".durable-file-test-") {
			t.Errorf("拒绝清理非本测试目录 rel=%q path=%q", rel, resolvedDir)
			return
		}
		if e = os.RemoveAll(resolvedDir); e != nil {
			t.Error("自建目录清理失败", e)
		}
	})
	return abs
}
func durableRealPair(t *testing.T, dir string) (string, string, SnapshotFile, DurableFileLimits) {
	t.Helper()
	src := filepath.Join(dir, "source.tmp")
	dst := filepath.Join(dir, "g-0123456789abcdef0123456789abcdef.state")
	body := bytes.Repeat([]byte("durable-snapshot-file"), 4096)
	sum := sha256.Sum256(body)
	if e := os.WriteFile(src, body, 0600); e != nil {
		t.Fatal(e)
	}
	return src, dst, SnapshotFile{Name: filepath.Base(dst), Size: uint64(len(body)), Checksum: sum}, DurableFileLimits{MaxFileBytes: uint64(len(body))}
}
func durableRequireNTFS(t *testing.T, dir, drive string) {
	t.Helper()
	v, e := durableVolumeFor(dir)
	if e != nil {
		t.Fatalf("真实卷探测失败: %v", e)
	}
	if v.DriveType != durableDriveFixed || !strings.EqualFold(v.FileSystem, "NTFS") || !strings.EqualFold(filepath.VolumeName(v.Root), drive) {
		t.Fatalf("真实目录不是固定NTFS，支持边界未满足: %+v", v)
	}
}
func durableCheckFile(t *testing.T, path string, want SnapshotFile) {
	t.Helper()
	f, e := os.Open(path)
	if e != nil {
		t.Fatal(e)
	}
	h := sha256.New()
	n, readErr := io.Copy(h, f)
	closeErr := f.Close()
	if e = errors.Join(readErr, closeErr); e != nil {
		t.Fatal(e)
	}
	if uint64(n) != want.Size || !bytes.Equal(h.Sum(nil), want.Checksum[:]) {
		t.Fatalf("真实文件与SnapshotFile不一致 size=%d sha=%x", n, h.Sum(nil))
	}
}
func durablePublishWithIndependentIdentity(t *testing.T, src, dst string, want SnapshotFile, l DurableFileLimits) DurableFileReport {
	t.Helper()
	source, e := os.Open(src)
	if e != nil {
		t.Fatal(e)
	}
	sourceInfo, e := source.Stat()
	closeErr := source.Close()
	if e = errors.Join(e, closeErr); e != nil {
		t.Fatal(e)
	}
	report, e := PublishDurableFile(context.Background(), src, dst, want, l)
	if e != nil {
		t.Fatalf("真实发布失败: %+v %v", report, e)
	}
	target, e := os.Open(dst)
	if e != nil {
		t.Fatal(e)
	}
	targetInfo, e := target.Stat()
	same := e == nil && os.SameFile(sourceInfo, targetInfo)
	closeErr = target.Close()
	if e = errors.Join(e, closeErr); e != nil {
		t.Fatal(e)
	}
	if !same {
		t.Fatalf("独立source/target handle.Stat FileID不相同 source=%v target=%v", sourceInfo, targetInfo)
	}
	if e = exclusivePublishProbeOpen(dst); e != nil {
		t.Fatalf("返回后目标仍被独占占用: %v", e)
	}
	return report
}
func TestDurableFileRealVolumeAndPublish(t *testing.T) {
	dir := t.TempDir()
	durableRequireNTFS(t, dir, "C:")
	src, dst, want, l := durableRealPair(t, dir)
	durablePublishWithIndependentIdentity(t, src, dst, want, l)
	durableCheckFile(t, dst, want)
	if _, e := os.Lstat(src); !errors.Is(e, os.ErrNotExist) {
		t.Fatalf("源仍存在: %v", e)
	}
}
func TestDurableFileProjectVolumePublish(t *testing.T) {
	dir := durableOwnTemp(t, durableProjectRoot(t))
	durableRequireNTFS(t, dir, "D:")
	src, dst, want, l := durableRealPair(t, dir)
	durablePublishWithIndependentIdentity(t, src, dst, want, l)
	durableCheckFile(t, dst, want)
	if _, e := os.Lstat(src); !errors.Is(e, os.ErrNotExist) {
		t.Fatalf("源仍存在: %v", e)
	}
}
func TestDurableFileTargetCollisionPreservesBothFiles(t *testing.T) {
	dir := t.TempDir()
	durableRequireNTFS(t, dir, "C:")
	src, dst, want, l := durableRealPair(t, dir)
	old := []byte("pre-existing target must not change")
	if e := os.WriteFile(dst, old, 0600); e != nil {
		t.Fatal(e)
	}
	report, e := PublishDurableFile(context.Background(), src, dst, want, l)
	got, readErr := os.ReadFile(dst)
	if !errors.Is(e, ErrDurableFileConflict) || report.RenameAttempted || readErr != nil || !bytes.Equal(got, old) {
		t.Fatalf("目标碰撞报告/原目标错误 %+v %v %v", report, e, readErr)
	}
	durableCheckFile(t, src, want)
}
func TestDurableFileMoveCompletedThenErrorIsUnknown(t *testing.T) {
	dir := t.TempDir()
	durableRequireNTFS(t, dir, "C:")
	src, dst, want, l := durableRealPair(t, dir)
	ops, e := nativeDurableFileOps()
	if e != nil {
		t.Fatal(e)
	}
	move := ops.move
	cause := errors.New("Move完成后包装错误")
	ops.move = func(a, b string) error {
		if e := move(a, b); e != nil {
			return e
		}
		return cause
	}
	report, e := publishDurableFile(context.Background(), src, dst, want, l, ops)
	if !errors.Is(e, cause) || !errors.Is(e, ErrDurableFileUnknown) || !report.RenameAttempted || report.File != (SnapshotFile{}) {
		t.Fatalf("Move不明被误报 %+v %v", report, e)
	}
	durableCheckFile(t, dst, want)
	if _, e = os.Lstat(src); !errors.Is(e, os.ErrNotExist) {
		t.Fatalf("Move结果不符: %v", e)
	}
}
func TestDurableFileRealCloseThenInjectedErrorIsUnknown(t *testing.T) {
	dir := t.TempDir()
	durableRequireNTFS(t, dir, "C:")
	src, dst, want, l := durableRealPair(t, dir)
	ops, e := nativeDurableFileOps()
	if e != nil {
		t.Fatal(e)
	}
	open := ops.openSource
	cause := errors.New("真实Close之后包装错误")
	ops.openSource = func(p string) (durableFile, error) {
		f, e := open(p)
		if e != nil {
			return f, e
		}
		return &durableCloseError{durableFile: f, cause: cause}, nil
	}
	report, e := publishDurableFile(context.Background(), src, dst, want, l, ops)
	if !errors.Is(e, cause) || !errors.Is(e, ErrDurableFileUnknown) || !report.CloseUncertain || report.RenameAttempted {
		t.Fatalf("关闭错误分类错误 %+v %v", report, e)
	}
	if err := exclusivePublishProbeOpen(src); err != nil {
		t.Fatalf("真实Close已成功的源仍被占用: %v", err)
	}
}
func TestDurableFileRealFailureMatrix(t *testing.T) {
	for _, mode := range []string{"source-size", "source-sha", "source-growth", "source-replaced", "target-replaced", "move-race"} {
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()
			durableRequireNTFS(t, dir, "C:")
			src, dst, want, limits := durableRealPair(t, dir)
			original := want
			body, err := os.ReadFile(src)
			if err != nil {
				t.Fatal(err)
			}
			anchor, err := os.Open(src)
			if err != nil {
				t.Fatal(err)
			}
			originalInfo, statErr := anchor.Stat()
			if err = errors.Join(statErr, anchor.Close()); err != nil {
				t.Fatal(err)
			}
			ops, err := nativeDurableFileOps()
			if err != nil {
				t.Fatal(err)
			}
			oldPath := filepath.Join(dir, "preserved-original.tmp")
			competitor := []byte("late competitor must survive")
			class := ErrDurableFileFormat
			afterMove := false
			switch mode {
			case "source-size":
				want.Size--
			case "source-sha":
				want.Checksum[0] ^= 1
			case "source-growth":
				ops.stage = func(stage string) error {
					if stage != "source-opened" {
						return nil
					}
					f, err := os.OpenFile(src, os.O_WRONLY|os.O_APPEND, 0)
					if err != nil {
						return err
					}
					n, writeErr := f.Write([]byte{0x7e})
					if n != 1 {
						writeErr = errors.Join(writeErr, io.ErrShortWrite)
					}
					return errors.Join(writeErr, f.Close())
				}
			case "source-replaced":
				class = ErrDurableFileConflict
				base := ops.openSource
				ops.openSource = func(path string) (durableFile, error) {
					if err := os.Rename(src, oldPath); err != nil {
						return nil, err
					}
					if err := os.WriteFile(src, body, 0600); err != nil {
						return nil, err
					}
					return base(path)
				}
			case "target-replaced":
				class, afterMove = ErrDurableFileConflict, true
				ops.stage = func(stage string) error {
					if stage != "renamed" {
						return nil
					}
					if err := os.Rename(dst, oldPath); err != nil {
						return err
					}
					return os.WriteFile(dst, body, 0600)
				}
			case "move-race":
				class, afterMove = ErrDurableFileIO, true
				base := ops.move
				ops.move = func(a, b string) error {
					if err := os.WriteFile(b, competitor, 0600); err != nil {
						return err
					}
					return base(a, b)
				}
			}
			got, err := publishDurableFile(context.Background(), src, dst, want, limits, ops)
			if !errors.Is(err, class) || got.File != (SnapshotFile{}) || got.RenameAttempted != afterMove || errors.Is(err, ErrDurableFileUnknown) != afterMove {
				t.Fatalf("真实故障阶段或类别不符: mode=%s got=%+v err=%v", mode, got, err)
			}
			switch mode {
			case "source-growth":
				data, readErr := os.ReadFile(src)
				if readErr != nil || !bytes.Equal(data, append(append([]byte(nil), body...), 0x7e)) {
					t.Fatalf("增长文件被改写: %v", readErr)
				}
			case "source-replaced":
				durableCheckFile(t, src, original)
				durableCheckFile(t, oldPath, original)
			case "target-replaced":
				durableCheckFile(t, dst, original)
				durableCheckFile(t, oldPath, original)
				f, openErr := os.Open(dst)
				if openErr != nil {
					t.Fatal(openErr)
				}
				info, statErr := f.Stat()
				if err = errors.Join(statErr, f.Close()); err != nil {
					t.Fatal(err)
				}
				if os.SameFile(originalInfo, info) {
					t.Fatal("目标替换故障未制造不同 FileID")
				}
			case "move-race":
				durableCheckFile(t, src, original)
				data, readErr := os.ReadFile(dst)
				if readErr != nil || !bytes.Equal(data, competitor) {
					t.Fatalf("竞争目标被覆盖: %v", readErr)
				}
			default:
				durableCheckFile(t, src, original)
			}
			if !afterMove {
				if _, err := os.Lstat(dst); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("更名前拒绝仍产生目标: %v", err)
				}
			}
		})
	}
}
func TestDurableFileNativeVolumeEvidence(t *testing.T) {
	dir := t.TempDir()
	durableRequireNTFS(t, dir, "C:")
	v, e := durableVolumeFor(dir)
	if e != nil || v.Root == "" || v.FileSystem == "" || v.DriveType != durableDriveFixed {
		t.Fatalf("NTFS证据不完整 %+v %v", v, e)
	}
	t.Logf("实际卷证据 %+v；未执行断电验证", v)
}
func TestDurableFileNativeProcedureFindFailure(t *testing.T) {
	cause := errors.New("LazyProc.Find injected failure")
	calls := 0
	ops, err := nativeDurableFileOpsWithFind(func(*syscall.LazyProc) error { calls++; return cause })
	if !errors.Is(err, cause) || !errors.Is(err, ErrDurableFileUnsupported) || calls != 1 || ops.openSource != nil || ops.move != nil {
		t.Fatalf("native procedure preflight遗漏cause/call或暴露半成品ops: calls=%d ops=%+v err=%v", calls, ops, err)
	}
}
func TestDurableFileNativeBooleanErrors(t *testing.T) {
	stale := syscall.Errno(5)
	if err := durableWinResult(1, stale); err != nil {
		t.Fatalf("成功BOOL误采纳陈旧LastError: %v", err)
	}
	if err := durableWinResult(0, syscall.Errno(0)); err == nil {
		t.Fatal("失败BOOL+零LastError未转成确定错误")
	}
	cause := errors.New("zero errno伴随真实cause")
	err := durableWinResult(0, errors.Join(syscall.Errno(0), cause))
	if err == nil || !errors.Is(err, cause) {
		t.Fatalf("失败BOOL丢失混合LastError cause: %v", err)
	}
}
func TestDurableFileRejectsReparseAncestor(t *testing.T) {
	dir := t.TempDir()
	durableRequireNTFS(t, dir, "C:")
	realParent := filepath.Join(dir, "real", "child")
	if e := os.MkdirAll(realParent, 0700); e != nil {
		t.Fatal(e)
	}
	link := filepath.Join(dir, "redirect")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "cmd.exe", "/d", "/c", "mklink", "/J", link, filepath.Join(dir, "real"))
	cmd.SysProcAttr = &syscall.SysProcAttr{HideWindow: true}
	if output, e := cmd.CombinedOutput(); e != nil {
		t.Fatalf("自有临时目录 junction 创建失败: %v; output=%s", e, output)
	}
	if info, e := os.Lstat(link); e != nil || !isReparse(info) {
		t.Fatalf("junction fixture 未形成真实 reparse: %v", e)
	}
	parent := filepath.Join(link, "child")
	src, dst := filepath.Join(parent, "source.tmp"), filepath.Join(parent, "target.state")
	body := []byte("reparse ancestor must be rejected")
	if e := os.WriteFile(src, body, 0600); e != nil {
		t.Fatal(e)
	}
	want := SnapshotFile{Name: filepath.Base(dst), Size: uint64(len(body)), Checksum: sha256.Sum256(body)}
	report, e := PublishDurableFile(context.Background(), src, dst, want, DurableFileLimits{MaxFileBytes: uint64(len(body))})
	if e == nil || report.RenameAttempted || report.File != (SnapshotFile{}) {
		t.Fatalf("reparse祖先未拒绝: %+v %v", report, e)
	}
	if got, readErr := os.ReadFile(src); readErr != nil || !bytes.Equal(got, body) {
		t.Fatalf("拒绝reparse时源被破坏: %q %v", got, readErr)
	}
	if _, statErr := os.Lstat(dst); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("reparse目标意外创建: %v", statErr)
	}
}
