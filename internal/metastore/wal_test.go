package metastore

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metalog"
	"go.etcd.io/raft/v3/raftpb"
)

type walWriterSpy struct {
	saveErr  error
	syncErr  error
	closeErr error
	saves    int
	syncs    int
	closes   int
}

func (w *walWriterSpy) Save(raftpb.HardState, []raftpb.Entry) error {
	w.saves++
	return w.saveErr
}

func (w *walWriterSpy) Sync() error {
	w.syncs++
	return w.syncErr
}

func (w *walWriterSpy) ReadAll() ([]byte, raftpb.HardState, []raftpb.Entry, error) {
	return nil, raftpb.HardState{}, nil, nil
}

func (w *walWriterSpy) Close() error {
	w.closes++
	return w.closeErr
}

func TestMetaWALPersistCallsExplicitSync(t *testing.T) {
	writer := &walWriterSpy{}
	var points []Point
	directory := &Directory{identity: testMetaIdentity(1), limits: DefaultLimits()}
	store := &walStore{writer: writer, directory: directory, hook: func(point Point) error {
		points = append(points, point)
		return nil
	}}
	if err := store.Persist(raftpb.HardState{Term: 1}, nil); err != nil {
		t.Fatalf("持久化HardState失败: %v", err)
	}
	if writer.saves != 1 || writer.syncs != 1 || !reflect.DeepEqual(points, []Point{AfterWALSave, AfterWALSync}) {
		t.Fatalf("必须真实调用Save和显式Sync并按序触发Hook：save=%d sync=%d points=%v", writer.saves, writer.syncs, points)
	}
}

func TestMetaWALSteadyReadyDoesNotRescanSettledHistory(t *testing.T) {
	measure := func(count int, appendEntry bool) float64 {
		t.Helper()
		id := testMetaIdentity(1)
		store := &walStore{writer: &walWriterSpy{}, directory: &Directory{identity: id, limits: DefaultLimits()}}
		entries := metaWALBootstrapEntries(t, id)
		for i := 0; i < count; i++ {
			index := uint64(len(entries) + 1)
			command := stateTestRegisterNode(meta.ActionID(fmt.Sprintf("wal-history-%d", index)), "node-history")
			payload, err := metalog.Encode(metalog.Frame{Scope: metalog.Scope{ClusterUID: id.ClusterUID, MetaGroupUID: id.MetaGroupUID}, Origin: metalog.Origin{ReplicaID: id.ReplicaID, RunID: [16]byte{1}, Sequence: index}, Command: command})
			if err != nil {
				t.Fatal(err)
			}
			entries = append(entries, raftpb.Entry{Index: index, Term: 2, Type: raftpb.EntryNormal, Data: payload})
		}
		if err := store.Persist(raftpb.HardState{Term: 2, Vote: 1, Commit: uint64(len(entries))}, entries); err != nil {
			t.Fatal("历史前缀没有通过首次持久校验", err)
		}
		return testing.AllocsPerRun(4, func() {
			state := store.state
			var ready []raftpb.Entry
			if appendEntry {
				state.Commit++
				ready = []raftpb.Entry{{Index: state.Commit, Term: state.Term, Type: raftpb.EntryNormal}}
			}
			if err := store.Persist(state, ready); err != nil {
				t.Fatal("稳态Ready失败", err)
			}
		})
	}
	for _, appendEntry := range []bool{false, true} {
		small, large := measure(4, appendEntry), measure(512, appendEntry)
		t.Logf("稳态Ready分配次数: append=%t short=%.0f long=%.0f", appendEntry, small, large)
		if large > small+64 {
			t.Errorf("每个Ready的内存分配随已验证历史增长: append=%t short=%.0f long=%.0f", appendEntry, small, large)
		}
	}
}

func TestMetaWALTailValidationPreservesTheLastSyncedLog(t *testing.T) {
	id := testMetaIdentity(1)
	bootstrap := metaWALBootstrapEntries(t, id)
	writer := &walWriterSpy{}
	limits := DefaultLimits()
	limits.MaxLogBytes = finalLogBytes(bootstrap) + 2*32
	store := &walStore{writer: writer, directory: &Directory{identity: id, limits: limits}}
	state := raftpb.HardState{Term: 2, Vote: 1, Commit: 1}
	entries := append(bootstrap, raftpb.Entry{Index: 2, Term: 2}, raftpb.Entry{Index: 3, Term: 2})
	if err := store.Persist(state, entries); err != nil {
		t.Fatal("边界字节的未提交尾部不能写入", err)
	}
	if store.logBytes != limits.MaxLogBytes {
		t.Fatal("原始持久计数没有达到字节边界", store.logBytes)
	}
	// 保持真实持久前缀与调用方缓冲区隔离。
	entries[0].Data[0] ^= 1
	stable := cloneEntries(store.entries)
	invalid := []raftpb.Entry{{Index: 2, Term: 3}, {Index: 4, Term: 3}}
	if err := store.Persist(raftpb.HardState{Term: 3, Commit: 1}, invalid); err == nil {
		t.Fatal("替换后缀后有索引缺口的批次被接纳")
	}
	if store.state != state || store.logBytes != limits.MaxLogBytes || !reflect.DeepEqual(store.entries, stable) || writer.saves != 1 || writer.syncs != 1 {
		t.Fatal("无效候选改变了持久事实或调用了底层写入")
	}
	if err := store.Persist(raftpb.HardState{Term: 3, Commit: 2}, []raftpb.Entry{{Index: 2, Term: 3}}); err != nil || store.logBytes != limits.MaxLogBytes-32 || len(store.entries) != 2 {
		t.Fatal("有效替换应释放被截断的尾部字节", store.logBytes, err)
	}
	if err := store.Persist(raftpb.HardState{}, []raftpb.Entry{{Index: 3, Term: 3}}); err != nil || store.logBytes != limits.MaxLogBytes {
		t.Fatal("后续追加未复用已释放的字节预算", store.logBytes, err)
	}
	var fault *Fault
	if err := store.Persist(raftpb.HardState{}, []raftpb.Entry{{Index: 4, Term: 3}}); !errors.As(err, &fault) || fault.Code != FaultResource || writer.saves != 3 || writer.syncs != 3 {
		t.Fatal("超过更新后字节预算的追加已到达存储", err)
	}
}

func TestMetaWALPersistFailuresStopAndKeepDirectoryGuard(t *testing.T) {
	for _, stage := range []string{"save", "sync"} {
		t.Run(stage, func(t *testing.T) {
			failure := errors.New("模拟底层写入失败")
			writer := &walWriterSpy{}
			if stage == "save" {
				writer.saveErr = failure
			} else {
				writer.syncErr = failure
			}
			walDir := filepath.Join(t.TempDir(), "wal")
			if err := os.Mkdir(walDir, 0o700); err != nil {
				t.Fatal(err)
			}
			directory := &Directory{identity: testMetaIdentity(1), limits: DefaultLimits(), walDir: walDir, users: 1, walActive: true}
			store := &walStore{writer: writer, directory: directory}
			err := store.Persist(raftpb.HardState{Term: 1}, nil)
			if err == nil {
				t.Fatal("模拟失败必须停止持久化")
			}
			if writer.saves != 1 || (stage == "save" && writer.syncs != 0) || (stage == "sync" && writer.syncs != 1) {
				t.Fatalf("Save/Sync调用顺序不正确：save=%d sync=%d", writer.saves, writer.syncs)
			}
			if closeErr := store.Close(); closeErr == nil {
				t.Fatal("持久化结果不明时必须向调用者返回原始失败")
			}
			if writer.closes != 1 || directory.users != 0 || directory.walActive || directory.poisoned == nil {
				t.Fatalf("确认writer真实退出后应解除资源借用但保留目录guard：close=%d users=%d active=%v poison=%v", writer.closes, directory.users, directory.walActive, directory.poisoned)
			}
		})
	}
}

func TestMetaWALCloseFailureKeepsDirectoryGuard(t *testing.T) {
	writer := &walWriterSpy{closeErr: errors.New("模拟关闭失败")}
	directory := &Directory{identity: testMetaIdentity(1), limits: DefaultLimits(), users: 1, walActive: true}
	store := &walStore{writer: writer, directory: directory, failed: errors.New("此前持久化状态不明")}
	if err := store.Close(); err == nil {
		t.Fatal("底层关闭失败必须返回错误")
	}
	if writer.closes != 1 || directory.users != 1 || !directory.walActive || directory.poisoned == nil {
		t.Fatalf("底层关闭失败时必须保留目录guard：close=%d users=%d active=%v poison=%v", writer.closes, directory.users, directory.walActive, directory.poisoned)
	}
}

func TestMetaWALHardStateOnlyIsSynced(t *testing.T) {
	root := t.TempDir()
	dir, err := OpenDirectory(root, testMetaIdentity(1))
	if err != nil {
		t.Fatalf("打开测试目录失败: %v", err)
	}
	defer dir.Close()
	var points []Point
	log, recovered, err := OpenWAL(dir, func(point Point) error {
		points = append(points, point)
		return nil
	})
	if err != nil {
		t.Fatalf("创建新WAL失败: %v", err)
	}
	if !recovered.New {
		t.Fatal("空目录没有标记为首次日志")
	}
	want := raftpb.HardState{Term: 1, Vote: 1}
	if err := log.Persist(want, nil); err != nil {
		t.Fatalf("只含HardState的Ready持久化失败: %v", err)
	}
	if !reflect.DeepEqual(points, []Point{AfterWALSave, AfterWALSync}) {
		t.Fatalf("HardState Ready未执行Save后显式Sync: %v", points)
	}
	if err := log.Close(); err != nil {
		t.Fatalf("关闭WAL失败: %v", err)
	}
	if err := dir.Close(); err != nil {
		t.Fatalf("关闭目录失败: %v", err)
	}

	dir, err = OpenDirectory(root, testMetaIdentity(1))
	if err != nil {
		t.Fatalf("重开WAL目录失败: %v", err)
	}
	defer dir.Close()
	log, recovered, err = OpenWAL(dir, nil)
	if err != nil {
		t.Fatalf("重开WAL失败: %v", err)
	}
	defer log.Close()
	if recovered.New || recovered.HardState != want {
		t.Fatalf("重开未恢复持久HardState: %#v", recovered)
	}
}

func TestMetaWALRecoveryLimitCountsPreallocatedSegmentBytes(t *testing.T) {
	root := t.TempDir()
	limits := DefaultLimits()
	limits.MaxRecoveryBytes = 1024
	dir, err := OpenDirectory(root, testMetaIdentity(1), limits)
	if err != nil {
		t.Fatalf("打开测试目录失败: %v", err)
	}
	log, _, err := OpenWAL(dir, nil)
	if err != nil {
		t.Fatalf("创建测试WAL失败: %v", err)
	}
	if err := log.Close(); err != nil {
		t.Fatalf("关闭测试WAL失败: %v", err)
	}
	if err := dir.Close(); err != nil {
		t.Fatalf("关闭测试目录失败: %v", err)
	}
	dir, err = OpenDirectory(root, testMetaIdentity(1), limits)
	if err != nil {
		t.Fatalf("重新打开测试目录失败: %v", err)
	}
	defer dir.Close()
	_, _, err = OpenWAL(dir, nil)
	var fault *Fault
	if !errors.As(err, &fault) || fault.Code != FaultResource {
		t.Fatalf("预分配零尾必须计入恢复字节限制并归类RESOURCE_LIMIT：%v", err)
	}
}

func TestMetaWALRecoveryByteLimitTracksHistoricalSuffix(t *testing.T) {
	id := testMetaIdentity(1)
	entries := append(metaWALBootstrapEntries(t, id), raftpb.Entry{Index: 2, Term: 1}, raftpb.Entry{Index: 3, Term: 1})
	limits := DefaultLimits()
	limits.MaxLogBytes = int64(len(entries[0].Data)) + 3*32
	dir, err := OpenDirectory(t.TempDir(), id, limits)
	if err != nil {
		t.Fatal(err)
	}
	defer dir.Close()
	log, _, err := OpenWAL(dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()
	if err := log.Persist(raftpb.HardState{Term: 1, Commit: 1}, entries); err != nil {
		t.Fatal(err)
	}
	// 重复写入末条不增加占用，随后用一条高任期日志替换两条未提交日志。
	if err := log.Persist(raftpb.HardState{}, entries[2:]); err != nil {
		t.Fatal(err)
	}
	replacement := raftpb.Entry{Index: 2, Term: 2}
	if err := log.Persist(raftpb.HardState{Term: 2, Commit: 2}, []raftpb.Entry{replacement}); err != nil {
		t.Fatal(err)
	}
	if err := log.Close(); err != nil {
		t.Fatal(err)
	}
	recovered, err := scanWAL(dir)
	if err != nil || !reflect.DeepEqual(recovered.Entries, []raftpb.Entry{entries[0], replacement}) {
		t.Fatalf("按峰值预算恢复被覆盖的后缀失败: %+v %v", recovered, err)
	}
	// 最终日志较短，仍须在历史峰值首次超限时拒绝恢复。
	limits.MaxLogBytes--
	_, err = scanMetaWAL(dir.WALDir(), id, limits)
	var fault *Fault
	if !errors.As(err, &fault) || fault.Code != FaultResource {
		t.Fatalf("历史日志超过预算 1 字节应拒绝恢复: %v", err)
	}
}

func TestMetaWALAllowsHigherTermUncommittedSuffixAndProtectsCommittedPrefix(t *testing.T) {
	root := t.TempDir()
	dir, err := OpenDirectory(root, testMetaIdentity(1))
	if err != nil {
		t.Fatalf("打开测试目录失败: %v", err)
	}
	defer dir.Close()
	log, _, err := OpenWAL(dir, nil)
	if err != nil {
		t.Fatalf("创建WAL失败: %v", err)
	}
	defer log.Close()
	entries := metaWALBootstrapEntries(t, dir.Identity())
	entries = append(entries, raftpb.Entry{Type: raftpb.EntryNormal, Term: 1, Index: uint64(len(entries) + 1)})
	entries = append(entries, raftpb.Entry{Type: raftpb.EntryNormal, Term: 1, Index: uint64(len(entries) + 1)})
	commit := uint64(len(entries) - 1)
	if err := log.Persist(raftpb.HardState{Term: 1, Vote: 1, Commit: commit}, entries); err != nil {
		t.Fatalf("持久化初始日志失败: %v", err)
	}
	replacement := raftpb.Entry{Type: raftpb.EntryNormal, Term: 2, Index: uint64(len(entries))}
	if err := log.Persist(raftpb.HardState{Term: 2, Commit: commit}, []raftpb.Entry{replacement}); err != nil {
		t.Fatalf("更高term覆盖未提交后缀应成功: %v", err)
	}
	committedReplacement := raftpb.Entry{Type: raftpb.EntryNormal, Term: 3, Index: uint64(len(entries) - 1)}
	if err := log.Persist(raftpb.HardState{Term: 3, Commit: commit}, []raftpb.Entry{committedReplacement}); err == nil {
		t.Fatal("覆盖已提交Bootstrap前缀必须失败")
	}
	if err := log.Close(); err != nil {
		t.Fatalf("关闭WAL失败: %v", err)
	}
	if err := dir.Close(); err != nil {
		t.Fatalf("关闭目录失败: %v", err)
	}
	dir, err = OpenDirectory(root, testMetaIdentity(1))
	if err != nil {
		t.Fatalf("重新打开目录失败: %v", err)
	}
	defer dir.Close()
	recovered, err := scanWAL(dir)
	if err != nil {
		t.Fatalf("恢复日志失败: %v", err)
	}
	if len(recovered.Entries) != len(entries) || recovered.Entries[len(entries)-1].Term != 2 || recovered.HardState.Commit != commit {
		t.Fatalf("恢复的覆盖后缀或commit错误: %+v", recovered)
	}
}

func metaWALBootstrapEntries(t *testing.T, identity Identity) []raftpb.Entry {
	t.Helper()
	entries := make([]raftpb.Entry, 0, len(identity.InitialPeers))
	for _, peer := range identity.InitialPeers {
		change := raftpb.ConfChange{Type: raftpb.ConfChangeAddNode, NodeID: peer.ReplicaID}
		data, err := change.Marshal()
		if err != nil {
			t.Fatalf("编码Bootstrap成员失败: %v", err)
		}
		entries = append(entries, raftpb.Entry{Type: raftpb.EntryConfChange, Term: 1, Index: uint64(len(entries) + 1), Data: data})
	}
	return entries
}
