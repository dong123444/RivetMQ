package storage

import (
	"bufio"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/logcodec"
)

func validIdentity() Identity {
	return Identity{
		FormatVersion:         1,
		Scope:                 testScope(),
		ReplicaID:             1,
		InitialPeers:          []uint64{1},
		DevelopmentSingleNode: true,
	}
}

// testScope 返回与公共 logcodec.Scope 对齐的测试作用域。
func testScope() logcodec.Scope {
	return logcodec.Scope{ClusterUID: "cluster", QueueUID: "queue", OwnerGroupUID: "group", PartitionUID: "partition"}
}

func TestIdentityValidate(t *testing.T) {
	valid := validIdentity()
	cases := []struct {
		name   string
		mutate func(*Identity)
	}{
		{"wrong format", func(id *Identity) { id.FormatVersion = 2 }},
		{"missing cluster", func(id *Identity) { id.Scope.ClusterUID = "" }},
		{"invalid UTF-8", func(id *Identity) { id.Scope.ClusterUID = string([]byte{0xff}) }},
		{"UID too long", func(id *Identity) { id.Scope.ClusterUID = strings.Repeat("x", 129) }},
		{"zero replica", func(id *Identity) { id.ReplicaID = 0 }},
		{"replica not in peers", func(id *Identity) { id.ReplicaID = 2 }},
		{"zero peer", func(id *Identity) { id.InitialPeers = []uint64{0} }},
		{"duplicate peers", func(id *Identity) {
			id.InitialPeers = []uint64{1, 1, 2}
			id.ReplicaID = 1
			id.DevelopmentSingleNode = false
		}},
		{"unsorted peers", func(id *Identity) {
			id.InitialPeers = []uint64{3, 2, 1}
			id.ReplicaID = 1
			id.DevelopmentSingleNode = false
		}},
		{"unsupported replication factor", func(id *Identity) {
			id.InitialPeers = []uint64{1, 2}
			id.ReplicaID = 1
			id.DevelopmentSingleNode = false
		}},
		{"RF1 flag missing", func(id *Identity) { id.DevelopmentSingleNode = false }},
		{"RF3 flag set", func(id *Identity) {
			id.InitialPeers = []uint64{1, 2, 3}
			id.ReplicaID = 2
			id.DevelopmentSingleNode = true
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			id := cloneIdentity(valid)
			tc.mutate(&id)
			if err := id.Validate(); err == nil {
				t.Fatal("期望身份无效")
			}
		})
	}
	valid.Scope.ClusterUID = strings.Repeat("界", 42) // 126 字节，仍在允许范围内。
	if err := valid.Validate(); err != nil {
		t.Fatalf("合法多字节 UID 被拒绝: %v", err)
	}
	valid.Scope.ClusterUID = strings.Repeat("界", 43)
	if err := valid.Validate(); err == nil {
		t.Fatal("超过 128 字节的 UID 被接受")
	}
	rf3 := validIdentity()
	rf3.InitialPeers = []uint64{1, 2, 3}
	rf3.DevelopmentSingleNode = false
	if err := rf3.Validate(); err != nil {
		t.Fatalf("合法 RF3 身份被拒绝: %v", err)
	}
}

func TestFaultDoesNotExposeSensitiveFields(t *testing.T) {
	cause := errors.New("secret-token-from-cause")
	fault := &Fault{Code: FaultIO, Path: "C:/private/secret-path", ExpectedChecksum: "expected-secret", ActualChecksum: "actual-secret", Cause: cause}
	message := fault.Error()
	for _, secret := range []string{"secret-token", "private", "expected-secret", "actual-secret"} {
		if strings.Contains(message, secret) {
			t.Fatalf("故障文本泄露了敏感字段 %q: %q", secret, message)
		}
	}
	if !errors.Is(fault, cause) {
		t.Fatal("Fault.Unwrap 未保留 cause")
	}
}

func TestDirectoryCreatesUniqueRunAndClonesIdentity(t *testing.T) {
	root := filepath.Join(t.TempDir(), "replica")
	id := validIdentity()
	d1, err := OpenDirectory(root, id)
	if err != nil {
		t.Fatal(err)
	}
	defer d1.Close()
	if _, err := os.Stat(d1.RunDir()); err != nil {
		t.Fatalf("RunDir 未创建: %v", err)
	}
	clone := d1.Identity()
	clone.InitialPeers[0] = 99
	id.InitialPeers[0] = 77
	if got := d1.Identity().InitialPeers[0]; got != 1 {
		t.Fatalf("Identity 未深复制 InitialPeers，得到 %d", got)
	}
	other, err := OpenDirectory(filepath.Join(t.TempDir(), "other"), validIdentity())
	if err != nil {
		t.Fatal(err)
	}
	if err := other.Close(); err != nil {
		t.Fatal(err)
	}
	if err := d1.Close(); err != nil {
		t.Fatal(err)
	}
	d2, err := OpenDirectory(root, validIdentity())
	if err != nil {
		t.Fatal(err)
	}
	defer d2.Close()
	if d1.RunID() == d2.RunID() {
		t.Fatal("新运行复用了 RunID")
	}
	if _, err := os.Stat(d1.RunDir()); err != nil {
		t.Fatalf("关闭后旧派生目录被删除: %v", err)
	}
}

func TestDirectoryDoesNotPrecreateWALDir(t *testing.T) {
	d, err := OpenDirectory(filepath.Join(t.TempDir(), "replica"), validIdentity())
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	if _, err := os.Stat(d.WALDir()); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("OpenDirectory 预创建了 WAL 目录: err=%v", err)
	}
}

func TestDirectoryZeroValueCannotBorrowOrExposeRelativePaths(t *testing.T) {
	var d Directory
	if err := d.acquireWAL(); err == nil {
		t.Fatal("零值 Directory 取得了 WAL 借用资格")
	}
	if got := d.WALDir(); got != "" {
		t.Fatalf("零值 Directory 暴露相对 WAL 路径 %q", got)
	}
	if got := d.RunDir(); got != "" {
		t.Fatalf("零值 Directory 暴露相对派生路径 %q", got)
	}
	if err := d.Close(); err == nil {
		t.Fatal("零值 Directory 被当作已初始化对象关闭")
	}
}

func TestDirectoryCopiedValueCannotBorrowOrCloseOwner(t *testing.T) {
	d, err := OpenDirectory(filepath.Join(t.TempDir(), "original"), validIdentity())
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	copyValue := &Directory{
		root: d.root, identity: cloneIdentity(d.identity), runID: d.runID, lock: d.lock,
		self: d.self,
	}
	if err := copyValue.acquireWAL(); err == nil {
		t.Fatal("复制值 Directory 取得了 WAL 借用资格")
	}
	if err := copyValue.Close(); err == nil {
		t.Fatal("复制值 Directory 关闭了原对象锁")
	}
	if err := d.acquireWAL(); err != nil {
		t.Fatalf("复制值误影响原 Directory 资格: %v", err)
	}
	d.releaseWAL()
}

func TestDirectoryInvalidIdentityCannotBorrowWAL(t *testing.T) {
	d, err := OpenDirectory(filepath.Join(t.TempDir(), "invalid-identity"), validIdentity())
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	d.identity.FormatVersion = 2
	if err := d.acquireWAL(); err == nil {
		t.Fatal("身份失效后仍取得 WAL 借用资格")
	}
}

func TestDirectoryRequiresAbsolutePath(t *testing.T) {
	if _, err := OpenDirectory("relative-directory", validIdentity()); err == nil {
		t.Fatal("相对路径被接受")
	}
}

func TestDirectoryRejectsNonDirectoryRoot(t *testing.T) {
	root := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(root, []byte("keep"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenDirectory(root, validIdentity()); err == nil {
		t.Fatal("普通文件被接受为数据目录")
	}
	if data, err := os.ReadFile(root); err != nil || string(data) != "keep" {
		t.Fatalf("原文件被更改: data=%q err=%v", data, err)
	}
}

func TestDirectoryRejectsUnknownEntryAndPreservesWALTemp(t *testing.T) {
	unknownRoot := filepath.Join(t.TempDir(), "unknown")
	if err := os.MkdirAll(unknownRoot, 0o700); err != nil {
		t.Fatal(err)
	}
	unknown := filepath.Join(unknownRoot, "keep-me.dat")
	if err := os.WriteFile(unknown, []byte("preserve"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenDirectory(unknownRoot, validIdentity()); err == nil {
		t.Fatal("未知既有项被接受")
	}
	if data, err := os.ReadFile(unknown); err != nil || string(data) != "preserve" {
		t.Fatalf("未知文件被更改或删除: data=%q err=%v", data, err)
	}

	tmpRoot := filepath.Join(t.TempDir(), "with-tmp")
	if err := os.MkdirAll(tmpRoot, 0o700); err != nil {
		t.Fatal(err)
	}
	tmp := filepath.Join(tmpRoot, "wal.tmp")
	if err := os.Mkdir(tmp, 0o700); err != nil {
		t.Fatal(err)
	}
	marker := filepath.Join(tmp, "marker")
	if err := os.WriteFile(marker, []byte("keep"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenDirectory(tmpRoot, validIdentity()); err == nil {
		t.Fatal("已有 wal.tmp 被接受")
	}
	if data, err := os.ReadFile(marker); err != nil || string(data) != "keep" {
		t.Fatalf("已有 wal.tmp 被更改或删除: data=%q err=%v", data, err)
	}
}

func TestDirectoryRejectsSymlinkRoot(t *testing.T) {
	base := t.TempDir()
	target := filepath.Join(base, "target")
	if err := os.Mkdir(target, 0o700); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(base, "link")
	if err := os.Symlink(target, link); err != nil {
		t.Skipf("当前环境不能创建符号链接: %v", err)
	}
	if _, err := OpenDirectory(filepath.Join(link, "child"), validIdentity()); err == nil {
		t.Fatal("经过符号链接的路径被接受")
	}
}

func TestDirectoryLockChild(t *testing.T) {
	if os.Getenv("RIVETMQ_DIRECTORY_LOCK_CHILD") != "1" {
		return
	}
	root := os.Getenv("RIVETMQ_DIRECTORY_LOCK_ROOT")
	d, err := OpenDirectory(root, validIdentity())
	if err != nil {
		fmt.Fprintln(os.Stdout, "ERROR", err)
		os.Exit(2)
	}
	if os.Getenv("RIVETMQ_DIRECTORY_LOCK_POISON") == "1" {
		d.poisonWAL(errors.New("测试中的未知 WAL 句柄状态"))
		if err := d.Close(); err == nil {
			fmt.Fprintln(os.Stdout, "ERROR poisoned directory closed")
			os.Exit(3)
		}
	}
	fmt.Fprintln(os.Stdout, "READY")
	_, _ = bufio.NewReader(os.Stdin).ReadString('\n')
	_ = d.Close()
	os.Exit(0)
}

func TestDirectoryLockConflictsAcrossProcessWithinTwoSeconds(t *testing.T) {
	root := filepath.Join(t.TempDir(), "locked")
	cmd := exec.Command(os.Args[0], "-test.run=^TestDirectoryLockChild$")
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	cmd.Stderr = os.Stderr
	cmd.Env = append(os.Environ(), "RIVETMQ_DIRECTORY_LOCK_CHILD=1", "RIVETMQ_DIRECTORY_LOCK_ROOT="+root)
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	finished := make(chan error, 1)
	done := make(chan struct{})
	go func() {
		finished <- cmd.Wait()
		close(done)
	}()
	t.Cleanup(func() {
		select {
		case <-done:
		default:
			_ = cmd.Process.Kill() // 只终止本测试启动的子进程。
			<-done
		}
	})
	ready := make(chan string, 1)
	go func() {
		line, _ := bufio.NewReader(stdout).ReadString('\n')
		ready <- strings.TrimSpace(line)
	}()
	select {
	case line := <-ready:
		if line != "READY" {
			_ = cmd.Process.Kill()
			<-finished
			t.Fatalf("子进程未持有锁: %s", line)
		}
	case <-time.After(30 * time.Second):
		_ = cmd.Process.Kill() // 只终止本测试启动的子进程。
		<-finished
		t.Fatal("子进程启动超过30秒")
	}

	started := time.Now()
	_, openErr := OpenDirectory(root, validIdentity())
	elapsed := time.Since(started)
	if openErr == nil {
		t.Fatal("第二个进程成功取得已占用目录锁")
	}
	if elapsed > 2500*time.Millisecond {
		t.Fatalf("锁冲突耗时 %s，超过2秒锁期限及调度余量", elapsed)
	}
	_, _ = stdin.Write([]byte("close\n"))
	select {
	case err := <-finished:
		if err != nil {
			t.Fatalf("子进程退出失败: %v", err)
		}
	case <-time.After(30 * time.Second):
		_ = cmd.Process.Kill() // 只终止本测试启动的子进程。
		<-finished
		t.Fatal("子进程关闭超过30秒")
	}
	d, err := OpenDirectory(root, validIdentity())
	if err != nil {
		t.Fatalf("关闭子进程锁后仍无法重开: %v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestDirectoryLockConflictsAcrossHandlesWithinTwoSeconds(t *testing.T) {
	root := filepath.Join(t.TempDir(), "same-process")
	first, err := OpenDirectory(root, validIdentity())
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	started := time.Now()
	second, err := OpenDirectory(root, validIdentity())
	if err == nil {
		_ = second.Close()
		t.Fatal("第二个句柄成功取得已占用目录锁")
	}
	if elapsed := time.Since(started); elapsed > 2500*time.Millisecond {
		t.Fatalf("句柄锁冲突耗时 %s，超过2秒锁期限及调度余量", elapsed)
	}
}

func TestDirectoryWALBorrowProtectsLockUntilRelease(t *testing.T) {
	root := filepath.Join(t.TempDir(), "borrowed")
	d, err := OpenDirectory(root, validIdentity())
	if err != nil {
		t.Fatal(err)
	}
	if err := d.acquireWAL(); err != nil {
		t.Fatal(err)
	}
	if err := d.acquireWAL(); err == nil {
		t.Fatal("同一 Directory 允许并行借用 WAL")
	}
	if err := d.Close(); err == nil {
		t.Fatal("WAL 仍占用目录时 Close 成功")
	}
	started := time.Now()
	if _, err := OpenDirectory(root, validIdentity()); err == nil {
		t.Fatal("WAL 仍占用时另一个 Directory 成功打开")
	}
	if elapsed := time.Since(started); elapsed > 2500*time.Millisecond {
		t.Fatalf("借用期间锁冲突耗时 %s，超过2秒锁期限及调度余量", elapsed)
	}
	d.releaseWAL()
	if err := d.Close(); err != nil {
		t.Fatalf("释放 WAL 借用后 Close 失败: %v", err)
	}
	if err := d.acquireWAL(); err == nil {
		t.Fatal("已关闭 Directory 仍可借用 WAL")
	}
	reopened, err := OpenDirectory(root, validIdentity())
	if err != nil {
		t.Fatalf("成功关闭后无法重新打开: %v", err)
	}
	if err := reopened.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestDirectoryPoisonKeepsLockAndRejectsNewWALBorrow(t *testing.T) {
	fake := &Directory{}
	fake.poisonWAL(errors.New("测试中的未知 WAL 句柄状态"))
	if err := fake.acquireWAL(); err == nil {
		t.Fatal("poisoned Directory 仍允许 WAL 借用")
	}
	if err := fake.Close(); err == nil {
		t.Fatal("poisoned Directory 允许关闭")
	}

	root := filepath.Join(t.TempDir(), "poisoned")
	cmd := exec.Command(os.Args[0], "-test.run=^TestDirectoryLockChild$")
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	cmd.Stderr = os.Stderr
	cmd.Env = append(os.Environ(), "RIVETMQ_DIRECTORY_LOCK_CHILD=1", "RIVETMQ_DIRECTORY_LOCK_POISON=1", "RIVETMQ_DIRECTORY_LOCK_ROOT="+root)
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	finished := make(chan error, 1)
	done := make(chan struct{})
	go func() {
		finished <- cmd.Wait()
		close(done)
	}()
	t.Cleanup(func() {
		select {
		case <-done:
		default:
			_ = cmd.Process.Kill() // 只终止本测试启动的子进程。
			<-done
		}
	})
	ready := make(chan string, 1)
	go func() {
		line, _ := bufio.NewReader(stdout).ReadString('\n')
		ready <- strings.TrimSpace(line)
	}()
	select {
	case line := <-ready:
		if line != "READY" {
			t.Fatalf("子进程未持有 poison 锁: %s", line)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("poison 子进程启动超过30秒")
	}
	started := time.Now()
	if _, err := OpenDirectory(root, validIdentity()); err == nil {
		t.Fatal("poisoned Directory 仍占用时另一个 Directory 成功打开")
	}
	if elapsed := time.Since(started); elapsed > 2500*time.Millisecond {
		t.Fatalf("poison 锁冲突耗时 %s，超过2秒锁期限及调度余量", elapsed)
	}
	_, _ = stdin.Write([]byte("close\n"))
	select {
	case err := <-finished:
		if err != nil {
			t.Fatalf("poison 子进程退出失败: %v", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("poison 子进程关闭超过30秒")
	}
}

func TestDirectoryCloseIdempotentAndRetainsError(t *testing.T) {
	d, err := OpenDirectory(filepath.Join(t.TempDir(), "replica"), validIdentity())
	if err != nil {
		t.Fatal(err)
	}
	first := d.Close()
	second := d.Close()
	if !errors.Is(second, first) && (first != nil || second != nil) {
		t.Fatalf("幂等 Close 返回不一致错误: first=%v second=%v", first, second)
	}
}
