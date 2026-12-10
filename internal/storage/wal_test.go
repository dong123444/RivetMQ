package storage

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"go.etcd.io/etcd/server/v3/storage/wal"
	"go.etcd.io/etcd/server/v3/storage/wal/walpb"
	"go.etcd.io/raft/v3/raftpb"
)

type walWriterSpy struct {
	calls            []string
	saveErr, syncErr error
}

func (w *walWriterSpy) Save(raftpb.HardState, []raftpb.Entry) error {
	w.calls = append(w.calls, "save")
	return w.saveErr
}
func (w *walWriterSpy) Sync() error  { w.calls = append(w.calls, "sync"); return w.syncErr }
func (w *walWriterSpy) Close() error { w.calls = append(w.calls, "close"); return nil }

func TestWALPersistCommitOnlyRequiresSync(t *testing.T) {
	failed := errors.New("测试fsync失败")
	writer := &walWriterSpy{syncErr: failed}
	store := &logStore{writer: writer}
	if err := store.Persist(raftpb.HardState{Commit: 1}, nil); !errors.Is(err, failed) {
		t.Fatalf("commit变化的同步错误被吞没: %v", err)
	}
	if !reflect.DeepEqual(writer.calls, []string{"save", "sync"}) {
		t.Fatalf("错误持久化顺序: %v", writer.calls)
	}
}

func TestWALPersistSaveFailureStopsSync(t *testing.T) {
	failed := errors.New("测试save失败")
	writer := &walWriterSpy{saveErr: failed}
	store := &logStore{writer: writer}
	if err := store.Persist(raftpb.HardState{Term: 1}, nil); !errors.Is(err, failed) {
		t.Fatalf("丢失save错误: %v", err)
	}
	if !reflect.DeepEqual(writer.calls, []string{"save"}) {
		t.Fatalf("失败后仍同步: %v", writer.calls)
	}
}

func TestWALOpenRoundTripAndBorrow(t *testing.T) {
	directory, err := OpenDirectory(t.TempDir(), validIdentity())
	if err != nil {
		t.Fatal(err)
	}
	defer directory.Close()
	store, recovered, err := OpenWAL(directory, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !recovered.New {
		t.Fatal("首次目录不是新WAL")
	}
	if err = directory.Close(); err == nil {
		t.Fatal("活跃WAL句柄仍可释放目录锁")
	}
	if _, _, err = OpenWAL(directory, nil); err == nil {
		t.Fatal("同guard允许并行打开WAL")
	}
	if err = store.Close(); err != nil {
		t.Fatal(err)
	}
	store, recovered, err = OpenWAL(directory, nil)
	if err != nil {
		t.Fatal(err)
	}
	if recovered.New {
		t.Fatal("空的既有WAL被误判首次运行")
	}
	if err = store.Persist(raftpb.HardState{Term: 1, Vote: 1, Commit: 1}, []raftpb.Entry{{Index: 1, Term: 1}}); err != nil {
		t.Fatal(err)
	}
	if err = store.Close(); err != nil {
		t.Fatal(err)
	}
	store, recovered, err = OpenWAL(directory, nil)
	if err != nil {
		t.Fatal(err)
	}
	if recovered.HardState.Commit != 1 || len(recovered.Entries) != 1 {
		t.Fatalf("丢失提交事实: %+v", recovered)
	}
	if err = store.Close(); err != nil {
		t.Fatal(err)
	}
	if err = directory.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestWALUncommittedTailReplacement(t *testing.T) {
	d, err := OpenDirectory(t.TempDir(), validIdentity())
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	s, _, err := OpenWAL(d, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err = s.Persist(raftpb.HardState{Term: 1, Vote: 1, Commit: 1}, []raftpb.Entry{{Index: 1, Term: 1}, {Index: 2, Term: 1, Data: []byte("旧未提交内容")}}); err != nil {
		t.Fatal(err)
	}
	if err = s.Persist(raftpb.HardState{Term: 2, Vote: 1, Commit: 2}, []raftpb.Entry{{Index: 2, Term: 2}}); err != nil {
		t.Fatal(err)
	}
	if err = s.Close(); err != nil {
		t.Fatal(err)
	}
	s, r, err := OpenWAL(d, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if r.HardState.Commit != 2 || len(r.Entries) != 2 || r.Entries[1].Term != 2 || len(r.Entries[1].Data) != 0 {
		t.Fatalf("未提交尾部替换错误: %+v", r)
	}
}

func walFilesDigest(t *testing.T, path string) map[string][32]byte {
	t.Helper()
	entries, err := os.ReadDir(path)
	if err != nil {
		t.Fatal(err)
	}
	result := make(map[string][32]byte)
	for _, e := range entries {
		f, err := os.Open(filepath.Join(path, e.Name()))
		if err != nil {
			t.Fatal(err)
		}
		h := sha256.New()
		_, err = io.Copy(h, f)
		closeErr := f.Close()
		if err != nil || closeErr != nil {
			t.Fatal(errors.Join(err, closeErr))
		}
		var sum [32]byte
		copy(sum[:], h.Sum(nil))
		result[e.Name()] = sum
	}
	return result
}

func TestWALPreflightPreservesCorruption(t *testing.T) {
	for _, mode := range []string{"zero_entry_header", "crc", "metadata", "snapshot", "gap", "unknown_file"} {
		t.Run(mode, func(t *testing.T) {
			d, err := OpenDirectory(t.TempDir(), validIdentity())
			if err != nil {
				t.Fatal(err)
			}
			defer d.Close()
			s, _, err := OpenWAL(d, nil)
			if err != nil {
				t.Fatal(err)
			}
			if err = s.Persist(raftpb.HardState{Term: 1, Vote: 1, Commit: 1}, []raftpb.Entry{{Index: 1, Term: 1}}); err != nil {
				t.Fatal(err)
			}
			if mode == "snapshot" {
				err = s.(*logStore).writer.(*wal.WAL).SaveSnapshot(walpb.Snapshot{Index: 1, Term: 1, ConfState: &raftpb.ConfState{Voters: []uint64{1}}})
			} else if mode == "gap" {
				err = s.Persist(raftpb.HardState{Term: 1, Vote: 1, Commit: 3}, []raftpb.Entry{{Index: 3, Term: 1}})
			} else {
				err = s.Persist(raftpb.HardState{Term: 1, Vote: 1, Commit: 2}, []raftpb.Entry{{Index: 2, Term: 1}})
			}
			if err != nil {
				t.Fatal(err)
			}
			if err = s.Close(); err != nil {
				t.Fatal(err)
			}
			path := filepath.Join(d.WALDir(), "0000000000000000-0000000000000000.wal")
			if mode == "zero_entry_header" || mode == "crc" {
				f, err := os.Open(path)
				if err != nil {
					t.Fatal(err)
				}
				decoder := wal.NewDecoder(fileReader{f})
				var offset int64
				for {
					start := decoder.LastOffset()
					rec := &walpb.Record{}
					if err = decoder.Decode(rec); err != nil {
						_ = f.Close()
						t.Fatal(err)
					}
					var e raftpb.Entry
					if rec.Type == wal.EntryType && e.Unmarshal(rec.Data) == nil && e.Index == 2 {
						offset = start
						break
					}
				}
				if err = f.Close(); err != nil {
					t.Fatal(err)
				}
				f, err = os.OpenFile(path, os.O_WRONLY, 0)
				if err != nil {
					t.Fatal(err)
				}
				if mode == "zero_entry_header" {
					_, err = f.WriteAt(make([]byte, 8), offset)
				} else {
					_, err = f.WriteAt([]byte{0xff}, offset+8)
				}
				closeErr := f.Close()
				if err != nil || closeErr != nil {
					t.Fatal(errors.Join(err, closeErr))
				}
			}
			if mode == "unknown_file" {
				if err = os.WriteFile(filepath.Join(d.WALDir(), "user-data"), []byte("保留"), 0600); err != nil {
					t.Fatal(err)
				}
			}
			before := walFilesDigest(t, d.WALDir())
			identity := d.Identity()
			root := d.root
			if err = d.Close(); err != nil {
				t.Fatal(err)
			}
			if mode == "metadata" {
				identity.Scope.QueueUID = "另一个队列"
			}
			d, err = OpenDirectory(root, identity)
			if err != nil {
				t.Fatal(err)
			}
			defer d.Close()
			if opened, _, err := OpenWAL(d, nil); err == nil {
				_ = opened.Close()
				t.Fatal("损坏权威日志仍然重开成功")
			}
			if after := walFilesDigest(t, d.WALDir()); !reflect.DeepEqual(before, after) {
				t.Fatal("损坏预检修改了权威文件")
			}
			if err = d.Close(); err != nil {
				t.Fatalf("已知只读失败仍泄漏guard: %v", err)
			}
		})
	}
}

func TestWALGuardCrossProcess(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	d, err := OpenDirectory(t.TempDir(), validIdentity())
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	s, _, err := OpenWAL(d, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	cmd := walProbeCommand(t, ctx, "guard_locked", d.root)
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("完整入口未挡住另一进程: %v\n%s", err, output)
	}
}

func TestWALClosedHandleProbe(t *testing.T) {
	d, err := OpenDirectory(t.TempDir(), validIdentity())
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	s, _, err := OpenWAL(d, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err = verifyWALClosed(d.WALDir()); err == nil {
		t.Fatal("仍持有真实WAL句柄却确认全部关闭")
	}
	if err = s.Close(); err != nil {
		t.Fatal(err)
	}
	if err = verifyWALClosed(d.WALDir()); err != nil {
		t.Fatalf("关闭后不允许独占只读确认: %v", err)
	}
}

// 每个探针在独立进程中运行，上游全局轮转大小和锁等待不会影响其他测试。
func TestWindowsWALProbe(t *testing.T) {
	for _, mode := range []string{"roundtrip", "rotate"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			cmd := walProbeCommand(t, ctx, mode, t.TempDir())
			output, err := cmd.CombinedOutput()
			if err != nil {
				t.Fatalf("原生WAL探针失败 mode=%s: %v\n%s", mode, err, output)
			}
		})
	}
	for _, scenario := range []string{"kill_reopen", "lock_conflict"} {
		t.Run(scenario, func(t *testing.T) {
			root := t.TempDir()
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			cmd := walProbeCommand(t, ctx, "hold", root)
			stdout, err := cmd.StdoutPipe()
			if err != nil {
				t.Fatal(err)
			}
			var stderr bytes.Buffer
			cmd.Stderr = &stderr
			if err = cmd.Start(); err != nil {
				t.Fatal(err)
			}
			done := false
			defer func() {
				if !done {
					_ = cmd.Process.Kill()
					_ = cmd.Wait()
				}
			}()
			line, err := bufio.NewReader(stdout).ReadString('\n')
			if err != nil || strings.TrimSpace(line) != "SYNCED" {
				t.Fatalf("子进程未完成同步: line=%q err=%v stderr=%s", line, err, stderr.String())
			}
			var locked *exec.Cmd
			var lockedOutput *bufio.Reader
			var lockedStderr bytes.Buffer
			lockedDone := false
			defer func() {
				if locked != nil && locked.Process != nil && !lockedDone {
					_ = locked.Process.Kill()
					_ = locked.Wait()
				}
			}()
			if scenario == "lock_conflict" {
				locked = walProbeCommand(t, ctx, "locked", root)
				lockedStdout, pipeErr := locked.StdoutPipe()
				if pipeErr != nil {
					t.Fatal(pipeErr)
				}
				locked.Stderr = &lockedStderr
				if err = locked.Start(); err != nil {
					t.Fatal(err)
				}
				lockedOutput = bufio.NewReader(lockedStdout)
				line, err = lockedOutput.ReadString('\n')
				if err != nil || (!strings.HasPrefix(line, "LOCKED: ") && !strings.HasPrefix(line, "UPSTREAM_OPEN_FALSE_SUCCESS_READ_REJECTED: ")) {
					t.Fatalf("持锁期间未确认并行读取被拒绝: line=%q err=%v", line, err)
				}
				t.Log(strings.TrimSpace(line))
			}
			// 只终止本测试创建并已确认持久化的进程。
			if err = cmd.Process.Kill(); err != nil {
				t.Fatal(err)
			}
			_ = cmd.Wait()
			done = true
			if locked != nil {
				// 先释放持锁进程，再等待真实Close；不能让双方互等。
				output, readErr := io.ReadAll(lockedOutput)
				waitErr := locked.Wait()
				lockedDone = true
				if readErr != nil || waitErr != nil {
					t.Fatalf("并行WAL探针关闭失败: read=%v wait=%v\n%s\n%s", readErr, waitErr, output, lockedStderr.String())
				}
			}
			probe := walProbeCommand(t, ctx, "reopen", root)
			if output, err := probe.CombinedOutput(); err != nil {
				t.Fatalf("进程终止后重开失败: %v\n%s", err, output)
			}
		})
	}
}

func walProbeCommand(t *testing.T, ctx context.Context, mode, root string) *exec.Cmd {
	t.Helper()
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(ctx, executable, "-test.run=^TestWindowsWALProbeWorker$", "-test.timeout=25s")
	cmd.Env = append(os.Environ(), "RIVETMQ_WAL_PROBE_MODE="+mode, "RIVETMQ_WAL_PROBE_ROOT="+root)
	return cmd
}

func TestWindowsWALProbeWorker(t *testing.T) {
	mode := os.Getenv("RIVETMQ_WAL_PROBE_MODE")
	if mode == "" {
		return
	}
	root := os.Getenv("RIVETMQ_WAL_PROBE_ROOT")
	if !filepath.IsAbs(root) {
		t.Fatal("探针目录必须为绝对路径")
	}
	path := filepath.Join(root, "wal")
	if mode == "guard_locked" {
		d, err := OpenDirectory(root, validIdentity())
		if err == nil {
			defer d.Close()
			t.Fatal("已持有WAL的目录仍允许第二个完整入口取得guard")
		}
		fmt.Printf("GUARD_REJECTED: %v\n", err)
		return
	}
	if mode == "locked" {
		w, err := wal.Open(nil, path, walpb.Snapshot{})
		if err == nil {
			_, _, _, readErr := w.ReadAll()
			if readErr == nil {
				t.Fatal("原始WAL并行打开及读取均成功，必须重新评估完整入口门禁")
			}
			// 锁定依赖在Windows上可能错误报告Open成功，生产安全另由目录guard证明。
			// 先报告实际拒绝，父进程释放持锁者后，预分配线程才能退出。
			fmt.Printf("UPSTREAM_OPEN_FALSE_SUCCESS_READ_REJECTED: %v\n", readErr)
			if closeErr := w.Close(); closeErr != nil {
				t.Fatalf("并行WAL探针真实关闭失败: %v", closeErr)
			}
			return
		}
		fmt.Printf("LOCKED: %v\n", err)
		return
	}
	if mode == "reopen" {
		verifyNativeWAL(t, path, 2)
		return
	}
	if mode != "roundtrip" && mode != "rotate" && mode != "hold" {
		t.Fatal("未知探针模式")
	}
	count := uint64(2)
	if mode == "rotate" {
		wal.SegmentSizeBytes = 64 * 1024
		count = 8
	}
	w, err := wal.Create(nil, path, []byte("rivetmq-windows-probe"))
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	for index := uint64(1); index <= count; index++ {
		data := []byte(fmt.Sprintf("body-%d", index))
		if mode == "rotate" {
			data = bytes.Repeat([]byte{byte(index)}, 32*1024)
		}
		entry := raftpb.Entry{Index: index, Term: 1, Type: raftpb.EntryNormal, Data: data}
		if err = w.Save(raftpb.HardState{Term: 1, Vote: 1, Commit: index}, []raftpb.Entry{entry}); err != nil {
			_ = w.Close()
			t.Fatalf("Save %d: %v", index, err)
		}
		if err = w.Sync(); err != nil {
			_ = w.Close()
			t.Fatalf("Sync %d: %v", index, err)
		}
	}
	if mode == "hold" {
		fmt.Println("SYNCED")
		for {
			time.Sleep(time.Hour)
		}
	}
	if err = w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if mode == "rotate" {
		segments, err := filepath.Glob(filepath.Join(path, "*.wal"))
		if err != nil || len(segments) < 2 {
			t.Fatalf("未触发真实轮转: segments=%v err=%v", segments, err)
		}
	}
	verifyNativeWAL(t, path, count)
}

func verifyNativeWAL(t *testing.T, path string, count uint64) {
	t.Helper()
	w, err := wal.Open(nil, path, walpb.Snapshot{})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer w.Close()
	metadata, hs, entries, err := w.ReadAll()
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	if string(metadata) != "rivetmq-windows-probe" || hs.Commit != count || len(entries) != int(count) {
		t.Fatalf("重开事实错误: metadata=%q hs=%+v entries=%d", metadata, hs, len(entries))
	}
	for index, entry := range entries {
		if entry.Index != uint64(index+1) || entry.Term != 1 {
			t.Fatalf("日志不连续: %+v", entry)
		}
		if count == 2 && string(entry.Data) != fmt.Sprintf("body-%d", index+1) {
			t.Fatal("同步的正文缺失")
		}
		if count == 8 && !bytes.Equal(entry.Data, bytes.Repeat([]byte{byte(index + 1)}, 32*1024)) {
			t.Fatal("轮转正文不完整")
		}
	}
	// 继续写入确认ReadAll已经切换到合法追加模式。
	if err = w.Save(raftpb.HardState{Term: 1, Vote: 1, Commit: count}, nil); err != nil {
		t.Fatal(err)
	}
	if err = w.Sync(); err != nil {
		t.Fatal(err)
	}
}
