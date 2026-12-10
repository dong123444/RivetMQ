package metastore

import (
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"testing"

	"github.com/dong123444/RivetMQ/internal/meta"
)

func testMetaIdentity(replica uint64) Identity {
	return Identity{FormatVersion: 1, ClusterUID: "cluster", MetaGroupUID: "meta", NodeUID: meta.NodeUID("node-1"), ReplicaID: replica,
		InitialPeers: []Peer{{NodeUID: "node-1", ReplicaID: 1}}, DevelopmentSingleNode: true}
}

func TestMetaIdentityAndLimits(t *testing.T) {
	id := testMetaIdentity(1)
	if err := id.Validate(); err != nil {
		t.Fatalf("有效RF1身份被拒绝: %v", err)
	}
	clone := id.Clone()
	clone.InitialPeers[0].NodeUID = "changed"
	if id.InitialPeers[0].NodeUID != "node-1" {
		t.Fatal("身份克隆共享了成员切片")
	}
	if got := id.PeerIDs(); !reflect.DeepEqual(got, []uint64{1}) {
		t.Fatalf("成员ID错误: %v", got)
	}
	limits, err := (Limits{}).Normalize()
	if err != nil || limits != DefaultLimits() {
		t.Fatalf("零值限制未填充默认值: %#v, %v", limits, err)
	}
	invalid := DefaultLimits()
	invalid.MaxLogEntries = -1
	if _, err := invalid.Normalize(); err == nil {
		t.Fatal("负资源限制未被拒绝")
	}
}

func TestMetaIdentityValidationMatrix(t *testing.T) {
	validRF3 := func() Identity {
		return Identity{FormatVersion: 1, ClusterUID: "cluster", MetaGroupUID: "meta", NodeUID: "node-2", ReplicaID: 2,
			InitialPeers: []Peer{{NodeUID: "node-1", ReplicaID: 1}, {NodeUID: "node-2", ReplicaID: 2}, {NodeUID: "node-3", ReplicaID: 3}}}
	}
	cases := map[string]func(*Identity){
		"format":            func(id *Identity) { id.FormatVersion = 2 },
		"empty_cluster":     func(id *Identity) { id.ClusterUID = "" },
		"control_character": func(id *Identity) { id.NodeUID = "node\n1" },
		"zero_replica":      func(id *Identity) { id.ReplicaID = 0 },
		"unsorted_peers": func(id *Identity) {
			id.InitialPeers = []Peer{{NodeUID: "node-2", ReplicaID: 2}, {NodeUID: "node-1", ReplicaID: 1}, {NodeUID: "node-3", ReplicaID: 3}}
		},
		"duplicate_node":          func(id *Identity) { id.InitialPeers[2].NodeUID = "node-1" },
		"unbound_local_pair":      func(id *Identity) { id.InitialPeers[1].NodeUID = "node-other" },
		"rf1_without_development": func(id *Identity) { id.InitialPeers = []Peer{{NodeUID: "node-2", ReplicaID: 2}} },
		"rf3_with_development":    func(id *Identity) { id.DevelopmentSingleNode = true },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			id := validRF3()
			mutate(&id)
			if err := id.Validate(); err == nil {
				t.Fatal("无效Identity被接受")
			}
		})
	}
	if err := validRF3().Validate(); err != nil {
		t.Fatalf("有效RF3身份被拒绝: %v", err)
	}
}

func TestMetaDirectoryExclusiveAndWALIdentityCannotBeRebound(t *testing.T) {
	root := filepath.Join(t.TempDir(), "bound-meta")
	id := testMetaIdentity(1)
	dir, err := OpenDirectory(root, id)
	if err != nil {
		t.Fatal(err)
	}
	if other, err := OpenDirectory(root, id); err == nil {
		_ = other.Close()
		t.Fatal("同一 Meta 目录允许两个实例持有资格")
	}
	log, _, err := OpenWAL(dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err = log.Close(); err != nil {
		t.Fatal(err)
	}
	if err = dir.Close(); err != nil {
		t.Fatal(err)
	}
	segment := filepath.Join(root, "wal", "0000000000000000-0000000000000000.wal")
	before := metaTestFileHash(t, segment)
	for _, mode := range []string{"cluster", "group", "node", "replica", "peers"} {
		t.Run(mode, func(t *testing.T) {
			wrong := id.Clone()
			switch mode {
			case "cluster":
				wrong.ClusterUID = "other-cluster"
			case "group":
				wrong.MetaGroupUID = "other-group"
			case "node":
				wrong.NodeUID = "other-node"
				wrong.InitialPeers[0].NodeUID = wrong.NodeUID
			case "replica":
				wrong.ReplicaID = 7
				wrong.InitialPeers[0].ReplicaID = 7
			case "peers":
				wrong.DevelopmentSingleNode = false
				wrong.InitialPeers = append(wrong.InitialPeers, Peer{NodeUID: "node-2", ReplicaID: 2}, Peer{NodeUID: "node-3", ReplicaID: 3})
			}
			dir, err := OpenDirectory(root, wrong)
			if err != nil {
				t.Fatal(err)
			}
			defer dir.Close()
			_, _, err = OpenWAL(dir, nil)
			var fault *Fault
			if !errors.As(err, &fault) || fault.Code != FaultCorrupt {
				t.Fatalf("既有WAL不能重新绑定 %s: %v", mode, err)
			}
			if metaTestFileHash(t, segment) != before {
				t.Fatal("身份拒绝改变了权威日志")
			}
		})
	}
}

func TestMetaDirectorySafeOpenAndIdentityBinding(t *testing.T) {
	root := filepath.Join(t.TempDir(), "meta")
	dir, err := OpenDirectory(root, testMetaIdentity(1))
	if err != nil {
		t.Fatalf("安全空目录打开失败: %v", err)
	}
	if dir.Root() != root || dir.Identity().ReplicaID != 1 || dir.RunDir() == "" || dir.WALDir() == "" {
		t.Fatal("目录返回的身份或路径不完整")
	}
	if err := dir.Close(); err != nil {
		t.Fatalf("目录关闭失败: %v", err)
	}
	if _, err := os.Stat(root); err != nil {
		t.Fatalf("关闭目录时意外移除根目录: %v", err)
	}
}

func TestMetaDirectoryRejectsIdentityMismatchAndKeepsUnknownFiles(t *testing.T) {
	root := t.TempDir()
	unknown := filepath.Join(root, "keep.me")
	if err := os.WriteFile(unknown, []byte("preserve"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenDirectory(root, testMetaIdentity(1)); err == nil {
		t.Fatal("未知目录对象未被拒绝")
	}
	data, err := os.ReadFile(unknown)
	if err != nil || string(data) != "preserve" {
		t.Fatalf("拒绝打开时改动了未知对象: %q, %v", data, err)
	}
	bad := testMetaIdentity(2)
	if err := bad.Validate(); err == nil {
		t.Fatal("本机 ReplicaID 与成员身份不匹配却通过")
	}
	if !errors.Is((&Fault{Code: FaultIO, Cause: os.ErrPermission}), os.ErrPermission) {
		t.Fatal("故障未保留原始 cause")
	}
}

func TestMetaDirectoryResourceGuardAndStateBinding(t *testing.T) {
	root := filepath.Join(t.TempDir(), "meta")
	id := testMetaIdentity(1)
	dir, err := OpenDirectory(root, id)
	if err != nil {
		t.Fatal(err)
	}
	statePath := filepath.Join(dir.RunDir(), "state.db")
	got, err := directoryForState(statePath, id)
	if err != nil || got != dir {
		t.Fatalf("合法状态路径未绑定目录: %p %v", got, err)
	}
	if err := dir.Close(); err == nil {
		t.Fatal("存在活跃状态存储引用时目录锁被释放")
	}
	dir.releaseResource()
	wrong := id.Clone()
	wrong.ReplicaID = 2
	if _, err := directoryForState(statePath, wrong); err == nil {
		t.Fatal("身份不匹配的状态文件绑定被接受")
	}
	if _, err := directoryForState(filepath.Join(root, "wal", "state.db"), id); err == nil {
		t.Fatal("managed root内的错误状态路径被接受")
	}
	if got, err := directoryForState(filepath.Join(t.TempDir(), "external.db"), id); err != nil || got != nil {
		t.Fatalf("独立DB不应错误绑定Meta根: %p %v", got, err)
	}
	if err := dir.Close(); err != nil {
		t.Fatalf("释放目录资格失败: %v", err)
	}
}

func TestMetaNativePathPolicy(t *testing.T) {
	switch runtime.GOOS {
	case "linux":
		if err := validateNativeRoot(t.TempDir()); err != nil {
			t.Fatalf("Linux本地临时目录应支持MetaRaft原生目录: %v", err)
		}
		if err := rejectNativePath("/proc"); err == nil {
			t.Fatal("Linux不支持的proc文件系统路径未被拒绝")
		}
		return
	case "windows":
		for _, path := range []string{`\\server\share\meta`, `\\.\PhysicalDrive0`} {
			if err := rejectNativePath(path); err == nil {
				t.Fatalf("拒绝路径策略接受了设备/UNC路径 %q", path)
			}
		}
		long := `C:\` + strings.Repeat("a", 257)
		if err := rejectNativePath(long); err == nil {
			t.Fatal("260 UTF-16 code unit路径未被拒绝")
		}
	default:
		if err := validateNativeRoot(t.TempDir()); err == nil {
			t.Fatal("未支持平台接受了MetaRaft原生目录")
		}
	}
}
