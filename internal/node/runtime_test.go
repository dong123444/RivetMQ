package node

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metaraft"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/partition"
	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/raftplane"
	"go.etcd.io/bbolt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	goruntime "runtime"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

func TestRuntimeOpenStartsBeforeMetaReadinessAndCloses(t *testing.T) {
	options := testNodeOptions(t)
	options.DataDir = shortNodeRoot(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	runtime, err := Open(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	if runtime.BootID() == ([16]byte{}) || runtime.server == nil || runtime.meta.Load() == nil || runtime.client == nil {
		t.Fatal("Open did not create local identity, listener, client, and Meta runner")
	}
	if runtime.server.Addr() == nil || runtime.server.Addr().String() != options.ListenAddress {
		t.Fatalf("listener address = %v, want %s", runtime.server.Addr(), options.ListenAddress)
	}
	closeCtx, closeCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer closeCancel()
	if err := runtime.Close(closeCtx); err != nil {
		logRuntimeEarlyCloseCause(t, err)
		t.Fatal(err)
	}
	if runtime.MetaStatus().Enabled {
		t.Fatal("closed Runtime still reports Meta enabled")
	}
}

func TestRuntimeDataOnlyPersistsIdentityAcrossBoots(t *testing.T) {
	network := newProcessNetwork(t, 2)
	options := dataRuntimeOptions(t, network, 1, 1)
	first := openDataRuntimeFixture(t, options)
	boot, public := first.BootID(), first.sessionSigner.PublicKey()
	if err := first.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(options.DataDir, "node-state.db")
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("D关闭后应留下持久节点身份: %v", err)
	}
	second := openDataRuntimeFixture(t, options)
	if second.BootID() == boot || second.sessionSigner.PublicKey() == public || second.registered.Load() || second.authInstalled.Load() || second.dataRenewEnabled.Load() {
		t.Fatal("重启必须新建Boot/会话密钥且不能继承服务确认")
	}
	if err := second.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	after, err := os.ReadFile(path)
	if err != nil || !reflect.DeepEqual(before, after) {
		t.Fatalf("同身份重启不应改写持久身份库: %v", err)
	}
}

func TestRuntimeDataOnlyDirectoryExclusion(t *testing.T) {
	network := newProcessNetwork(t, 2)
	options := dataRuntimeOptions(t, network, 1, 1)
	first := openDataRuntimeFixture(t, options)
	other := cloneOptions(options)
	other.ListenAddress = freeProcessLoopbackAddress(t)
	started := time.Now()
	second, err := Open(context.Background(), other)
	if second != nil {
		_ = second.Close(context.Background())
	}
	if err == nil || second != nil {
		t.Fatal("同根第二个Runtime应在网络监听前因目录独占而拒绝")
	}
	if time.Since(started) > 3*time.Second {
		t.Fatal("目录锁冲突未在2秒等待及调度余量内返回")
	}
	if err := first.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	openDataRuntimeFixture(t, other)
}

func TestRuntimeDataOnlyRejectsReparseAncestorBeforeCreatingRoot(t *testing.T) {
	network := newProcessNetwork(t, 2)
	options := dataRuntimeOptions(t, network, 1, 1)
	base, err := os.MkdirTemp(os.TempDir(), "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if !filepath.IsAbs(base) || filepath.Clean(filepath.Dir(base)) != filepath.Clean(os.TempDir()) {
			t.Error("链接测试目录归属不符，保留")
			return
		}
		if err := os.RemoveAll(base); err != nil {
			t.Error(err)
		}
	})
	target := shortNodeRoot(t)
	if err := os.MkdirAll(target, 0700); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(base, "l")
	if filepath.Separator == '\\' {
		if output, err := exec.Command("cmd.exe", "/c", "mklink", "/J", link, target).CombinedOutput(); err != nil {
			t.Fatalf("无法建立 Windows junction 夹具: %v %s", err, output)
		}
	} else if err := os.Symlink(target, link); err != nil {
		t.Fatalf("无法建立符号链接夹具: %v", err)
	}
	options.DataDir = filepath.Join(link, "x")
	if err := options.Validate(); err != nil {
		t.Fatalf("reparse夹具启动参数必须有效: %v", err)
	}
	if opened, err := Open(context.Background(), options); err == nil || opened != nil {
		if opened != nil {
			_ = opened.Close(context.Background())
		}
		t.Fatal("经过链接祖先的路径应被拒绝")
	}
	if _, err := os.Stat(filepath.Join(target, "x")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("拒绝reparse路径前不应创建实际目标根: %v", err)
	}
}

func TestRuntimeLinuxRejectsUnsupportedFilesystemBeforeCreatingRoot(t *testing.T) {
	if goruntime.GOOS != "linux" {
		t.Skip("验证 Linux 节点数据目录文件系统限制")
	}
	parent, err := os.MkdirTemp("/dev/shm", "rivetmq-fs-")
	if err != nil {
		t.Skipf("测试环境没有可写的 tmpfs 目录: %v", err)
	}
	t.Cleanup(func() {
		if err := os.RemoveAll(parent); err != nil {
			t.Error(err)
		}
	})
	network := newProcessNetwork(t, 2)
	for _, tc := range []struct {
		name string
		node int
	}{{"controller", 0}, {"data-only", 1}} {
		t.Run(tc.name, func(t *testing.T) {
			options := dataRuntimeOptions(t, network, tc.node, 1)
			options.DataDir = filepath.Join(parent, tc.name)
			r, openErr := Open(context.Background(), options)
			if r != nil {
				t.Cleanup(func() {
					if err := r.Close(context.Background()); err != nil {
						t.Error(err)
					}
				})
			}
			if r != nil || openErr == nil {
				t.Errorf("节点不应在 tmpfs 上启动: %v", openErr)
			}
			if _, err := os.Lstat(options.DataDir); !errors.Is(err, os.ErrNotExist) {
				t.Errorf("拒绝平台前不应创建节点根目录: %v", err)
			}
		})
	}
}

func TestRuntimeDataOnlyRejectsDifferentPersistentIdentity(t *testing.T) {
	network := newProcessNetwork(t, 3)
	for _, kind := range []string{"node", "meta-group", "bootstrap", "controller-role"} {
		t.Run(kind, func(t *testing.T) {
			options := dataRuntimeOptions(t, network, 1, 1)
			r := openDataRuntimeFixture(t, options)
			if err := r.Close(context.Background()); err != nil {
				t.Fatal(err)
			}
			other := cloneOptions(options)
			switch kind {
			case "node":
				other = dataRuntimeOptions(t, network, 2, 1)
			case "meta-group":
				other.MetaGroupUID = "other-meta"
			case "bootstrap":
				other.MetaPeers[0].ReplicaID = 2
			case "controller-role":
				other = dataRuntimeOptions(t, network, 0, 1)
			}
			other.DataDir = options.DataDir
			if err := other.Validate(); err != nil {
				t.Fatalf("冲突测试必须使用本身有效的启动参数: %v", err)
			}
			path := filepath.Join(options.DataDir, "node-state.db")
			before, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			if opened, err := Open(context.Background(), other); err == nil || opened != nil {
				if opened != nil {
					_ = opened.Close(context.Background())
				}
				t.Fatal("不匹配身份或角色不能借用已有数据目录")
			}
			after, err := os.ReadFile(path)
			if err != nil || !reflect.DeepEqual(before, after) {
				t.Fatalf("拒绝冲突不应改变身份库字节: %v", err)
			}
			openDataRuntimeFixture(t, options)
		})
	}
}

func TestRuntimeDataOnlyRejectsInvalidStateWithoutMutation(t *testing.T) {
	network := newProcessNetwork(t, 2)
	for _, kind := range []string{"empty-file", "invalid-header", "empty-db", "missing-identity", "unknown-bucket", "unknown-bucket-no-freelist", "unknown-key", "invalid-identity"} {
		t.Run(kind, func(t *testing.T) {
			options := dataRuntimeOptions(t, network, 1, 1)
			path := filepath.Join(options.DataDir, "node-state.db")
			if kind != "empty-db" {
				r := openDataRuntimeFixture(t, options)
				if err := r.Close(context.Background()); err != nil {
					t.Fatal(err)
				}
			} else if err := os.MkdirAll(options.DataDir, 0700); err != nil {
				t.Fatal(err)
			}
			if kind == "empty-file" || kind == "invalid-header" {
				var contents []byte
				if kind == "invalid-header" {
					contents = []byte("invalid-state-preserve")
				}
				if err := os.WriteFile(path, contents, 0600); err != nil {
					t.Fatal(err)
				}
			} else {
				db, err := bbolt.Open(path, 0600, &bbolt.Options{Timeout: time.Second, NoFreelistSync: kind == "unknown-bucket-no-freelist"})
				if err != nil {
					t.Fatal(err)
				}
				err = db.Update(func(tx *bbolt.Tx) error {
					switch kind {
					case "empty-db":
						return nil
					case "missing-identity":
						return tx.Bucket([]byte("node")).Delete([]byte("identity"))
					case "unknown-bucket", "unknown-bucket-no-freelist":
						_, err := tx.CreateBucket([]byte("unknown"))
						return err
					case "unknown-key":
						return tx.Bucket([]byte("node")).Put([]byte("unknown"), []byte("preserve"))
					default:
						return tx.Bucket([]byte("node")).Put([]byte("identity"), []byte("invalid"))
					}
				})
				if err := errors.Join(err, db.Close()); err != nil {
					t.Fatal(err)
				}
			}
			before, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			if opened, err := Open(context.Background(), options); err == nil || opened != nil {
				if opened != nil {
					_ = opened.Close(context.Background())
				}
				t.Fatal("无效或不完整状态库不能被自动修复或覆盖")
			}
			after, err := os.ReadFile(path)
			if err != nil || !reflect.DeepEqual(before, after) {
				t.Fatalf("拒绝损坏改变了原始状态字节: %v", err)
			}
		})
	}
}

func TestRuntimeDataOnlyListenFailureReleasesDirectory(t *testing.T) {
	network := newProcessNetwork(t, 2)
	options := dataRuntimeOptions(t, network, 1, 1)
	listener, err := net.Listen("tcp", options.ListenAddress)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	if opened, err := Open(context.Background(), options); err == nil || opened != nil {
		if opened != nil {
			_ = opened.Close(context.Background())
		}
		t.Fatal("被占用监听器应阻止启动")
	}
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	openDataRuntimeFixture(t, options)
}

func TestRuntimeDataOnlyIncompleteCloseRetainsDirectory(t *testing.T) {
	network := newProcessNetwork(t, 2)
	options := dataRuntimeOptions(t, network, 1, 1)
	r := openDataRuntimeFixture(t, options)
	finish, err := r.beginOperation(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	released := false
	defer func() {
		if !released {
			finish()
		}
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	err = r.Close(ctx)
	cancel()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Close应等待真实本地活动退出: %v", err)
	}
	other := cloneOptions(options)
	other.ListenAddress = freeProcessLoopbackAddress(t)
	if opened, err := Open(context.Background(), other); !errors.Is(err, bbolt.ErrTimeout) || opened != nil {
		if opened != nil {
			_ = opened.Close(context.Background())
		}
		t.Fatalf("未join的Runtime必须保留目录独占: %v", err)
	}
	finish()
	released = true
	if err := r.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	openDataRuntimeFixture(t, other)
}

// 子进程使用真实统一状态入口；Options有意不序列化TLS材料，测试显式传递临时身份。
type nodeStateChildInput struct {
	Options              Options
	CA, Certificate, Key []byte
}

func TestRuntimeDataOnlyStateProcessChild(t *testing.T) {
	path := os.Getenv("RIVETMQ_NODE_STATE_CHILD")
	if path == "" {
		return
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var input nodeStateChildInput
	if err := json.Unmarshal(raw, &input); err != nil {
		t.Fatal(err)
	}
	options := input.Options
	options.CA, options.Certificate, options.Key = input.CA, input.Certificate, input.Key
	db, err := openNodeState(options)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	fmt.Fprintln(os.Stdout, "NODE_STATE_READY")
	_, _ = bufio.NewReader(os.Stdin).ReadByte()
}

func TestRuntimeDataOnlyStateProcessLockAndCrashRelease(t *testing.T) {
	network := newProcessNetwork(t, 2)
	options := dataRuntimeOptions(t, network, 1, 1)
	file := filepath.Join(t.TempDir(), "options.json")
	raw, err := json.Marshal(nodeStateChildInput{Options: options, CA: options.CA, Certificate: options.Certificate, Key: options.Key})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(file, raw, 0600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestRuntimeDataOnlyStateProcessChild$")
	cmd.Env = append(os.Environ(), "RIVETMQ_NODE_STATE_CHILD="+file)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	defer stdin.Close()
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	finished := make(chan error, 1)
	done := make(chan struct{})
	go func() { finished <- cmd.Wait(); close(done) }()
	t.Cleanup(func() {
		select {
		case <-done:
		default:
			_ = cmd.Process.Kill() // 仅清理本测试启动的子进程。
			<-done
		}
	})
	ready := make(chan string, 1)
	go func() { line, _ := bufio.NewReader(stdout).ReadString('\n'); ready <- strings.TrimSpace(line) }()
	select {
	case line := <-ready:
		if line != "NODE_STATE_READY" {
			t.Fatalf("子进程未取得实际状态库锁: %q", line)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	started := time.Now()
	if opened, err := Open(ctx, options); !errors.Is(err, bbolt.ErrTimeout) || opened != nil {
		if opened != nil {
			_ = opened.Close(context.Background())
		}
		t.Fatalf("其他进程持锁时Runtime应有界拒绝: %v", err)
	}
	if time.Since(started) > 3*time.Second {
		t.Fatal("跨进程锁等待超出预算")
	}
	if err := cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-finished:
		if err == nil {
			t.Fatal("应使用进程终止而非正常Close模拟锁持有者退出")
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	openDataRuntimeFixture(t, options)
}

func TestRuntimeOpenStartsDataOnlyWithoutMetaOrServiceReadiness(t *testing.T) {
	network := newProcessNetwork(t, 4)
	start := network.startJSON(3)
	start.MetaPeers = start.MetaPeers[:3]
	start.Peers = start.Peers[:4]
	options, err := start.options()
	if err != nil {
		t.Fatalf("data-only Options 应有效: %v", err)
	}
	options.DataDir = shortNodeRoot(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	runtime, err := Open(ctx, options)
	if err != nil {
		t.Fatalf("启动 data-only Runtime 失败: %v", err)
	}
	if runtime.meta.Load() != nil || runtime.MetaStatus().Enabled || runtime.BootID() == ([16]byte{}) || runtime.client == nil || runtime.server == nil {
		t.Fatalf("data-only Runtime 应有网络身份但无本机 Meta: meta=%v status=%+v boot=%x client=%v server=%v", runtime.meta.Load(), runtime.MetaStatus(), runtime.BootID(), runtime.client, runtime.server)
	}
	if err := runtime.externalReady(); err == nil || runtime.registered.Load() || runtime.authInstalled.Load() {
		t.Fatalf("未登记的 data-only Runtime 不得获得服务资格: err=%v registered=%v auth=%v", err, runtime.registered.Load(), runtime.authInstalled.Load())
	}
	closeCtx, closeCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer closeCancel()
	if err := runtime.Close(closeCtx); err != nil {
		t.Fatalf("关闭 data-only Runtime 失败: %v", err)
	}
	if err := runtime.Close(closeCtx); err != nil {
		t.Fatalf("重复关闭 data-only Runtime 应安全: %v", err)
	}
}

func TestRuntimeDataOnlyRejectsExistingMetaOrDataInventoryWithoutMutation(t *testing.T) {
	network := newProcessNetwork(t, 4)
	makeOptions := func(t *testing.T, root string) Options {
		t.Helper()
		start := network.startJSON(3)
		start.MetaPeers = start.MetaPeers[:3]
		start.Peers = start.Peers[:4]
		options, err := start.options()
		if err != nil {
			t.Fatalf("data-only Options 失败: %v", err)
		}
		options.DataDir = root
		options.ListenAddress = freeProcessLoopbackAddress(t)
		return options
	}
	for _, kind := range []string{"meta", "data"} {
		t.Run(kind, func(t *testing.T) {
			root := shortNodeRoot(t)
			options := makeOptions(t, root)
			inventory := filepath.Join(root, kind)
			if err := os.MkdirAll(inventory, 0700); err != nil {
				t.Fatal(err)
			}
			marker := filepath.Join(inventory, "preserve.bin")
			if kind == "data" {
				inventory = filepath.Join(root, "data", "p-"+strings.Repeat("1", 32))
				if err := os.MkdirAll(inventory, 0700); err != nil {
					t.Fatal(err)
				}
				marker = filepath.Join(inventory, "preserve.bin")
			}
			if err := os.WriteFile(marker, []byte("preserve-data-only-inventory"), 0600); err != nil {
				t.Fatal(err)
			}
			before, err := os.ReadFile(marker)
			if err != nil {
				t.Fatal(err)
			}
			if runtime, err := Open(context.Background(), options); err == nil || runtime != nil {
				if runtime != nil {
					_ = runtime.Close(context.Background())
				}
				t.Fatalf("含有既存 %s 库存的 data-only Runtime 应拒绝启动", kind)
			}
			after, err := os.ReadFile(marker)
			if err != nil || !reflect.DeepEqual(before, after) {
				t.Fatalf("拒绝启动改变了 %s 库存字节: before=%q after=%q err=%v", kind, before, after, err)
			}
		})
	}
	t.Run("empty meta directory", func(t *testing.T) {
		root := shortNodeRoot(t)
		options := makeOptions(t, root)
		if err := os.MkdirAll(filepath.Join(root, "meta"), 0700); err != nil {
			t.Fatal(err)
		}
		if runtime, err := Open(context.Background(), options); err == nil || runtime != nil {
			if runtime != nil {
				_ = runtime.Close(context.Background())
			}
			t.Fatal("即使为空，已有 Meta 目录也应阻止 data-only 启动")
		}
	})
	for _, empty := range []string{"empty root", "empty data"} {
		t.Run(empty, func(t *testing.T) {
			root := shortNodeRoot(t)
			options := makeOptions(t, root)
			if empty == "empty data" {
				if err := os.MkdirAll(filepath.Join(root, "data"), 0700); err != nil {
					t.Fatal(err)
				}
			}
			runtime, err := Open(context.Background(), options)
			if err != nil {
				t.Fatalf("空 data-only 库存应允许启动: %v", err)
			}
			closeCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			if err := runtime.Close(closeCtx); err != nil {
				t.Fatalf("关闭空库存 Runtime 失败: %v", err)
			}
			if _, err := os.Stat(filepath.Join(root, "meta")); !os.IsNotExist(err) {
				t.Fatalf("data-only Runtime 不应创建 Meta 目录: err=%v", err)
			}
		})
	}
}

func TestRuntimeMetaBootstrapDigestGuardsPeerAndControlEntrypoints(t *testing.T) {
	options := testNodeOptions(t)
	options.DataDir = shortNodeRoot(t)
	runtime, err := Open(context.Background(), options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := runtime.Close(closeCtx); err != nil {
			t.Errorf("关闭摘要门禁测试Runtime失败: %v", err)
		}
	})
	prepareCtx, prepareCancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer prepareCancel()
	waitBatchNodeActive(t, prepareCtx, runtime)

	header, err := runtime.controlHeader(string(options.NodeUID), [16]byte{1})
	if err != nil {
		t.Fatal(err)
	}
	request := raftplane.ControlRequest{Kind: raftplane.ControlInitProbe, Nonce: header.Nonce}
	for name, digest := range map[string][32]byte{"zero": {}, "mismatch": {1}} {
		t.Run(name, func(t *testing.T) {
			invalid := header
			invalid.MetaBootstrapDigest = digest
			if err := runtime.ValidatePeer(context.Background(), string(options.NodeUID), invalid); err == nil || !strings.Contains(err.Error(), "启动清单") {
				t.Fatalf("ValidatePeer应以启动清单错误拒绝摘要: %v", err)
			}
			if _, err := runtime.Control(context.Background(), string(options.NodeUID), invalid, request); err == nil || !strings.Contains(err.Error(), "启动清单") {
				t.Fatalf("INIT_PROBE入口应以启动清单错误拒绝摘要: %v", err)
			}
		})
	}
	if err := runtime.ValidatePeer(context.Background(), string(options.NodeUID), header); err != nil {
		t.Fatalf("正确摘要被启动清单门禁拒绝: %v", err)
	}
	if response, err := runtime.Control(context.Background(), string(options.NodeUID), header, request); err != nil || response.Init == nil {
		t.Fatalf("正确摘要被INIT_PROBE启动清单门禁拒绝: %v", err)
	}
}

func TestRuntimeCommittedBootstrapRejectsChangedManifestOnReopen(t *testing.T) {
	options := testNodeOptions(t)
	options.DataDir = shortNodeRoot(t)
	trackRuntime := func(r *Runtime) {
		if r != nil {
			t.Cleanup(func() {
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				if err := r.Close(ctx); err != nil {
					t.Errorf("回收Genesis绑定测试Runtime失败: %v", err)
				}
			})
		}
	}

	runtime, err := Open(context.Background(), options)
	trackRuntime(runtime)
	if err != nil {
		t.Fatal(err)
	}
	activeCtx, activeCancel := context.WithTimeout(context.Background(), 20*time.Second)
	waitBatchNodeActive(t, activeCtx, runtime)
	activeCancel()
	closeCtx, closeCancel := context.WithTimeout(context.Background(), 10*time.Second)
	if err := runtime.Close(closeCtx); err != nil {
		closeCancel()
		t.Fatalf("关闭已提交初始清单的Runtime失败: %v", err)
	}
	closeCancel()

	changed := cloneOptions(options)
	if changed.Peers[0].FaultDomain == "zone-a" {
		changed.Peers[0].FaultDomain = "zone-b"
	} else {
		changed.Peers[0].FaultDomain = "zone-a"
	}
	changedRuntime, changedErr := Open(context.Background(), changed)
	trackRuntime(changedRuntime)
	if changedRuntime != nil {
		closeCtx, closeCancel = context.WithTimeout(context.Background(), 10*time.Second)
		closeErr := changedRuntime.Close(closeCtx)
		closeCancel()
		if closeErr != nil {
			t.Fatalf("关闭错配清单Open返回的Runtime失败: %v", closeErr)
		}
	}
	if changedErr == nil {
		t.Fatal("已提交Genesis后更改故障域，Open应拒绝错配启动清单")
	}
	if !errors.Is(changedErr, metaraft.ErrBootstrapMismatch) {
		t.Fatalf("错配应返回明确的启动清单错误: %v", changedErr)
	}
	var fault *metastore.Fault
	if errors.As(changedErr, &fault) && fault.Code == metastore.FaultCorrupt {
		t.Fatalf("配置错配不应报告为WAL损坏: %v", changedErr)
	}

	reopened, err := Open(context.Background(), options)
	trackRuntime(reopened)
	if err != nil {
		t.Fatalf("拒绝错配清单后原清单无法重开: %v", err)
	}
	activeCtx, activeCancel = context.WithTimeout(context.Background(), 20*time.Second)
	waitBatchNodeActive(t, activeCtx, reopened)
	proof, err := reopened.ReadMeta(activeCtx, metastore.Query{Kind: metastore.QueryInitialCatalog})
	if err != nil || !proof.Value.Found || !reflect.DeepEqual(proof.Value.InitialCatalog, options.initialCatalog()) {
		t.Fatalf("WAL重开未恢复同一完整初始目录: catalog=%+v err=%v", proof.Value.InitialCatalog, err)
	}
	current, err := reopened.ReadMeta(activeCtx, metastore.Query{Kind: metastore.QueryControlCatalog})
	if err != nil || !current.Value.Found || current.Value.Catalog == nil || current.Value.Catalog.State.Revision == 0 || len(current.Value.Catalog.Nodes) != len(options.initialCatalog().Members) {
		t.Fatalf("WAL重开未恢复Genesis当前目录: catalog=%+v err=%v", current.Value.Catalog, err)
	}
	for _, member := range options.initialCatalog().Members {
		found := false
		for _, node := range current.Value.Catalog.Nodes {
			if node.Node.UID == member.NodeUID {
				found = true
				if node.Node.State != meta.NodeActive || node.Attributes.NodeUID != member.NodeUID || node.Attributes.NodeRevision != node.Node.Revision || node.Attributes.Roles != member.Roles || node.Attributes.FaultDomain != member.FaultDomain {
					t.Fatalf("WAL重开后的current目录节点/属性与已激活状态不匹配: %+v", node)
				}
				break
			}
		}
		if !found {
			t.Fatalf("WAL重开后的current目录缺少初始成员: uid=%s", member.NodeUID)
		}
	}
	activeCancel()
	closeCtx, closeCancel = context.WithTimeout(context.Background(), 10*time.Second)
	if err := reopened.Close(closeCtx); err != nil {
		closeCancel()
		t.Fatalf("关闭原清单重开后的Runtime失败: %v", err)
	}
	closeCancel()
}

// logRuntimeEarlyCloseCause 只输出关闭错误的固定类别，不输出错误文本或原生路径。
func logRuntimeEarlyCloseCause(t *testing.T, err error) {
	t.Helper()
	count := 0
	var visit func(error, int)
	visit = func(current error, depth int) {
		if current == nil || count >= 24 || depth >= 8 {
			return
		}
		count++
		var fault *metastore.Fault
		var code metastore.FaultCode
		if errors.As(current, &fault) {
			code = fault.Code
		}
		var errno syscall.Errno
		_ = errors.As(current, &errno)
		fileKind := "unknown"
		text := current.Error()
		switch {
		case strings.Contains(text, ".meta-runtime-lock.db"):
			fileKind = "runtime_lock"
		case strings.Contains(text, "state.db"):
			fileKind = "state"
		case strings.Contains(text, "0.tmp"), strings.Contains(text, "1.tmp"):
			fileKind = "wal_pipeline"
		case strings.Contains(text, "WAL"), strings.Contains(text, ".wal"):
			fileKind = "wal"
		}
		t.Logf("early-close cause depth=%d type=%T fault=%s errno=%d sharingViolation=%t fileKind=%s", depth, current, code, uint64(errno), errors.Is(current, syscall.Errno(32)), fileKind)
		if joined, ok := current.(interface{ Unwrap() []error }); ok {
			for _, child := range joined.Unwrap() {
				visit(child, depth+1)
			}
			return
		}
		visit(errors.Unwrap(current), depth+1)
	}
	visit(err, 0)
}

func TestRuntimeOpenUsesConfiguredSharedConnectionBudget(t *testing.T) {
	options := testNodeOptions(t)
	options.DataDir = shortNodeRoot(t)
	options.Limits.MaxConnections = 8
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	runtime, err := Open(ctx, options)
	if err != nil {
		t.Fatalf("降低连接额度后Open失败: %v", err)
	}
	if runtime.budget == nil {
		t.Fatal("低额度Runtime没有创建共享连接预算")
	}
	closeCtx, closeCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer closeCancel()
	if err = runtime.Close(closeCtx); err != nil {
		t.Fatal(err)
	}
}

func TestRuntimeOpenRejectsUnknownInventoryWithoutDeletingIt(t *testing.T) {
	options := testNodeOptions(t)
	root := shortNodeRoot(t)
	options.DataDir = root
	if err := os.MkdirAll(root, 0700); err != nil {
		t.Fatal(err)
	}
	unknown := filepath.Join(root, "user-data")
	if err := os.WriteFile(unknown, []byte("preserve"), 0600); err != nil {
		t.Fatal(err)
	}
	runtime, err := Open(context.Background(), options)
	if runtime != nil {
		closeCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if closeErr := runtime.Close(closeCtx); closeErr != nil {
			t.Error(closeErr)
		}
	}
	if err == nil || runtime != nil {
		t.Fatal("未知节点根库存被接受")
	}
	if data, err := os.ReadFile(unknown); err != nil || string(data) != "preserve" {
		t.Fatalf("未知库存被删除或修改: %q %v", data, err)
	}
}

func TestRuntimeInventoryRejectsUnknownAndMalformedPartitionLocator(t *testing.T) {
	for _, name := range []string{"untrusted", "p-..-escape", "p-AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"} {
		t.Run(name, func(t *testing.T) {
			root := t.TempDir()
			if err := os.MkdirAll(filepath.Join(root, "data", name), 0700); err != nil {
				t.Fatal(err)
			}
			if err := validateRuntimeInventory(root); err == nil {
				t.Fatal("未知或非canonical分区locator库存被接受")
			}
		})
	}
}

func TestRuntimeOpenRejectsCanonicalInventoryAbsentFromAppliedAssignments(t *testing.T) {
	options := testNodeOptions(t)
	options.DataDir = shortNodeRoot(t)
	unknown := filepath.Join(options.DataDir, "data", "p-"+strings.Repeat("1", 32))
	if err := os.MkdirAll(unknown, 0700); err != nil {
		t.Fatal(err)
	}
	runtime, err := Open(context.Background(), options)
	if runtime != nil {
		_ = runtime.Close(context.Background())
	}
	if err == nil || runtime != nil {
		t.Fatal("规范locator不能替代Meta已应用分配，未知分区库存仍允许节点启动")
	}
	if info, err := os.Stat(unknown); err != nil || !info.IsDir() {
		t.Fatalf("未知库存被删除或修改: %v", err)
	}
}

func TestRuntimeCloseJoinsPartitionOpenBeforeRunnerShutdown(t *testing.T) {
	options := testNodeOptions(t)
	options.DataDir = shortNodeRoot(t)
	runtime, err := Open(context.Background(), options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		if err := runtime.Close(closeCtx); err != nil {
			t.Errorf("关闭生命周期夹具失败: %v", err)
		}
	})
	// Open异步取得当前Claim并发布DATA Gate；生命周期探针必须在真实入场前提满足后阻塞Open。
	prepareCtx, prepareCancel := context.WithTimeout(context.Background(), 20*time.Second)
	waitServiceOwnedForTest(t, prepareCtx, runtime)
	prepareCancel()
	originalOpen := openPartition
	entered, release := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	openPartition = func(options partition.Options) (*partition.Runner, error) {
		runner, openErr := originalOpen(options)
		if openErr != nil {
			return nil, openErr
		}
		close(entered)
		<-release
		return runner, nil
	}
	defer func() { unblock(); openPartition = originalOpen }()
	definition := meta.QueueDefinition{UID: "close-queue", Name: "close-queue", Revision: 1, Policy: queue.DefaultTaskPolicy(1), RF: 1, LifecycleEpoch: 1, Mode: queue.ModeCreating, DevelopmentSingleNode: true, Partitions: []queue.PartitionUID{"close-part"}}
	part := meta.PartitionDefinition{UID: "close-part", QueueUID: definition.UID, OwnerGroupUID: "close-owner", PlacementEpoch: 1, State: meta.PartitionCreating, Replicas: []meta.ReplicaPlacement{{NodeUID: options.NodeUID, ReplicaID: 1}}}
	peer := options.Peers[0]
	topology := metastore.QueueTopology{Definition: definition, Partitions: []meta.PartitionDefinition{part}, Nodes: []meta.NodeRecord{{UID: options.NodeUID, Revision: 1, Endpoints: meta.EndpointSet{Raft: peer.Endpoint}, Binding: meta.CertificateBinding{SAN: peer.SAN, Fingerprint: peer.Fingerprint}, State: meta.NodeActive}}}
	openDone := make(chan error, 1)
	go func() {
		_, openErr := runtime.openLocalPartition(context.Background(), topology, part)
		openDone <- openErr
	}()
	select {
	case <-entered:
	case err := <-openDone:
		t.Fatal("分区Open在阻塞窗口前被拒绝", err)
	case <-time.After(10 * time.Second):
		t.Fatal("分区Open未进入阻塞窗口")
	}
	short, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	if err = runtime.Close(short); !errors.Is(err, context.DeadlineExceeded) {
		cancel()
		unblock()
		t.Fatalf("Close未等待真实Open退出: %v", err)
	}
	cancel()
	unblock()
	if err = <-openDone; err == nil {
		t.Fatal("Close开始后刚完成的分区Open仍被登记")
	}
	closeCtx, closeCancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer closeCancel()
	if err = runtime.Close(closeCtx); err != nil {
		t.Fatalf("二次Close未完成真实清理: %v", err)
	}
}

func TestRuntimeOpenRejectsInvalidOptionsWithoutCreatingRoot(t *testing.T) {
	options := testNodeOptions(t)
	root := t.TempDir() + `\must-not-exist`
	options.DataDir = root
	options.DevelopmentSingleNode = false
	if runtime, err := Open(context.Background(), options); err == nil || runtime != nil {
		t.Fatal("invalid options opened a Runtime")
	}
	if _, err := os.Stat(root); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("invalid Open touched root: %v", err)
	}
}

func TestRuntimeRejectsNilContextWithoutPanickingOrAdmitting(t *testing.T) {
	options := testNodeOptions(t)
	options.DataDir = shortNodeRoot(t)
	runtime, err := Open(context.Background(), options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = runtime.Close(context.Background()) })
	for _, call := range []func() error{
		func() error { _, err := runtime.ReadMeta(nil, metastore.Query{Kind: metastore.QueryMeta}); return err },
		func() error { _, err := runtime.ProposeMeta(nil, meta.Command{}); return err },
		func() error { return runtime.ReconcileQueue(nil, "q") },
		func() error { _, err := runtime.Propose(nil, logcodec.Scope{}, queue.Command{}); return err },
	} {
		if err := call(); err == nil {
			t.Fatal("nil context被接纳")
		}
	}
}
