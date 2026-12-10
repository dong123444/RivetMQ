package metastore

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"go.etcd.io/etcd/server/v3/storage/wal"
	"go.etcd.io/etcd/server/v3/storage/wal/walpb"
	"go.etcd.io/raft/v3/raftpb"
)

func metaTestFileHash(t *testing.T, path string) [32]byte {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	h := sha256.New()
	_, readErr := io.Copy(h, f)
	closeErr := f.Close()
	if readErr != nil || closeErr != nil {
		t.Fatal(errors.Join(readErr, closeErr))
	}
	var sum [32]byte
	copy(sum[:], h.Sum(nil))
	return sum
}

func TestMetaWALPhysicalCorruptionIsRejectedWithoutRepair(t *testing.T) {
	for _, mode := range []string{"nonzero-tail", "truncated-record", "forged-length", "missing-sequence", "wrong-metadata", "commit-overrun", "committed-overwrite", "snapshot-marker"} {
		t.Run(mode, func(t *testing.T) {
			id := testMetaIdentity(1)
			root := filepath.Join(t.TempDir(), "wal-fault")
			dir, err := OpenDirectory(root, id)
			if err != nil {
				t.Fatal(err)
			}
			log, _, err := OpenWAL(dir, nil)
			if err != nil {
				t.Fatal(err)
			}
			entries := metaWALBootstrapEntries(t, id)
			if err = log.Persist(raftpb.HardState{Term: 1, Vote: 1, Commit: 1}, entries); err != nil {
				t.Fatal(err)
			}
			// 使用官方底层 writer 写有效 CRC 的非法事实，绕过仅供生产使用的 Persist 前检。
			writer := log.(*walStore).writer
			switch mode {
			case "commit-overrun":
				err = writer.Save(raftpb.HardState{Term: 1, Vote: 1, Commit: 9}, nil)
			case "committed-overwrite":
				err = writer.Save(raftpb.HardState{Term: 2, Commit: 1}, []raftpb.Entry{{Type: raftpb.EntryNormal, Index: 1, Term: 2}})
			case "snapshot-marker":
				err = writer.(*wal.WAL).SaveSnapshot(walpb.Snapshot{Index: 1, Term: 1, ConfState: &raftpb.ConfState{Voters: []uint64{1}}})
			}
			if err != nil {
				t.Fatal(err)
			}
			if err = writer.Sync(); err != nil {
				t.Fatal(err)
			}
			if err = log.Close(); err != nil {
				t.Fatal(err)
			}
			if err = dir.Close(); err != nil {
				t.Fatal(err)
			}
			segment := filepath.Join(root, "wal", "0000000000000000-0000000000000000.wal")
			if mode == "nonzero-tail" || mode == "truncated-record" || mode == "forged-length" {
				f, err := os.Open(segment)
				if err != nil {
					t.Fatal(err)
				}
				decoder := wal.NewDecoder(walFileReader{f})
				var lastStart int64
				for {
					start := decoder.LastOffset()
					var record walpb.Record
					err = decoder.Decode(&record)
					if errors.Is(err, io.EOF) {
						break
					}
					if err != nil {
						_ = f.Close()
						t.Fatal(err)
					}
					lastStart = start
				}
				end := decoder.LastOffset()
				if err = f.Close(); err != nil {
					t.Fatal(err)
				}
				f, err = os.OpenFile(segment, os.O_RDWR, 0)
				if err != nil {
					t.Fatal(err)
				}
				switch mode {
				case "nonzero-tail":
					_, err = f.WriteAt([]byte{1}, end+24)
				case "truncated-record":
					err = f.Truncate(lastStart + 9)
				case "forged-length":
					var header [8]byte
					binary.LittleEndian.PutUint64(header[:], uint64(maxWALRecordBytes+1))
					_, err = f.WriteAt(header[:], end)
				}
				closeErr := f.Close()
				if err != nil || closeErr != nil {
					t.Fatal(errors.Join(err, closeErr))
				}
			}
			if mode == "missing-sequence" {
				if err = os.WriteFile(filepath.Join(root, "wal", "0000000000000002-0000000000000002.wal"), []byte{0}, 0o600); err != nil {
					t.Fatal(err)
				}
			}
			if mode == "wrong-metadata" {
				id.ClusterUID = "different-cluster"
			}
			dir, err = OpenDirectory(root, id)
			if err != nil {
				t.Fatal(err)
			}
			defer dir.Close()
			before := metaTestFileHash(t, segment)
			_, _, err = OpenWAL(dir, nil)
			var fault *Fault
			want := FaultCorrupt
			if mode == "snapshot-marker" {
				want = FaultUnsupported
			}
			if !errors.As(err, &fault) || fault.Code != want {
				t.Fatalf("物理非法WAL应 %s: %v", want, err)
			}
			if after := metaTestFileHash(t, segment); after != before {
				t.Fatal("预检失败却修改了权威WAL")
			}
		})
	}
}

func TestMetaWALRejectsBootstrapChangeIDBeforeSaving(t *testing.T) {
	dir, err := OpenDirectory(t.TempDir(), testMetaIdentity(1))
	if err != nil {
		t.Fatal(err)
	}
	defer dir.Close()
	var saves int
	log, _, err := OpenWAL(dir, func(p Point) error {
		if p == AfterWALSave {
			saves++
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()
	data, err := (&raftpb.ConfChange{ID: 7, Type: raftpb.ConfChangeAddNode, NodeID: 1}).Marshal()
	if err != nil {
		t.Fatal(err)
	}
	err = log.Persist(raftpb.HardState{Term: 1, Vote: 1, Commit: 1}, []raftpb.Entry{{Index: 1, Term: 1, Type: raftpb.EntryConfChange, Data: data}})
	var fault *Fault
	if !errors.As(err, &fault) || fault.Code != FaultCorrupt || saves != 0 {
		t.Fatalf("非官方 bootstrap ID 应在 Save 前被拒绝: error=%v saves=%d", err, saves)
	}
}

func TestMetaWALReadOnlyRecoveryKeepsUncommittedSuffix(t *testing.T) {
	dir, err := OpenDirectory(t.TempDir(), testMetaIdentity(1))
	if err != nil {
		t.Fatalf("打开测试目录失败: %v", err)
	}
	defer dir.Close()
	log, _, err := OpenWAL(dir, nil)
	if err != nil {
		t.Fatalf("创建WAL失败: %v", err)
	}
	defer log.Close()
	var wantEntries []raftpb.Entry
	for _, peer := range dir.Identity().InitialPeers {
		change := raftpb.ConfChange{Type: raftpb.ConfChangeAddNode, NodeID: peer.ReplicaID}
		data, marshalErr := change.Marshal()
		if marshalErr != nil {
			t.Fatal(marshalErr)
		}
		wantEntries = append(wantEntries, raftpb.Entry{Type: raftpb.EntryConfChange, Term: 1, Index: uint64(len(wantEntries) + 1), Data: data})
	}
	wantEntries = append(wantEntries, raftpb.Entry{Type: raftpb.EntryNormal, Term: 1, Index: uint64(len(wantEntries) + 1)})
	if err := log.Persist(raftpb.HardState{Term: 1, Vote: 1, Commit: uint64(len(wantEntries) - 1)}, wantEntries); err != nil {
		t.Fatalf("持久化日志失败: %v", err)
	}
	if err := log.Close(); err != nil {
		t.Fatalf("关闭WAL失败: %v", err)
	}
	if err := dir.Close(); err != nil {
		t.Fatalf("关闭目录失败: %v", err)
	}
	dir, err = OpenDirectory(dir.Root(), testMetaIdentity(1))
	if err != nil {
		t.Fatalf("重新打开目录失败: %v", err)
	}
	defer dir.Close()
	got, err := scanWAL(dir)
	if err != nil {
		t.Fatalf("只读WAL恢复失败: %v", err)
	}
	if got.HardState.Commit != uint64(len(wantEntries)-1) || len(got.Entries) != len(wantEntries) || got.Entries[len(got.Entries)-1].Type != raftpb.EntryNormal || !bytes.Equal(got.Entries[len(got.Entries)-1].Data, wantEntries[len(wantEntries)-1].Data) {
		t.Fatalf("恢复丢失了未提交后缀: %+v", got)
	}
}

func TestMetaWALReadOnlyRecoveryRejectsCRCFailure(t *testing.T) {
	root := t.TempDir()
	dir, err := OpenDirectory(root, testMetaIdentity(1))
	if err != nil {
		t.Fatalf("打开测试目录失败: %v", err)
	}
	log, _, err := OpenWAL(dir, nil)
	if err != nil {
		t.Fatalf("创建WAL失败: %v", err)
	}
	if err := log.Close(); err != nil {
		t.Fatalf("关闭WAL失败: %v", err)
	}
	if err := dir.Close(); err != nil {
		t.Fatalf("关闭目录失败: %v", err)
	}
	segment := filepath.Join(root, "wal", "0000000000000000-0000000000000000.wal")
	data, err := os.ReadFile(segment)
	if err != nil {
		t.Fatalf("读取测试WAL失败: %v", err)
	}
	marker := []byte("META_RAFT")
	position := bytes.Index(data, marker)
	if position < 0 {
		t.Fatal("测试WAL中缺少元数据标记")
	}
	file, err := os.OpenFile(segment, os.O_RDWR, 0)
	if err != nil {
		t.Fatalf("打开测试WAL失败: %v", err)
	}
	if _, err := file.WriteAt([]byte{data[position] ^ 1}, int64(position)); err != nil {
		_ = file.Close()
		t.Fatalf("修改测试记录失败: %v", err)
	}
	if err := file.Close(); err != nil {
		t.Fatalf("关闭已修改WAL失败: %v", err)
	}
	dir, err = OpenDirectory(root, testMetaIdentity(1))
	if err != nil {
		t.Fatalf("重新打开测试目录失败: %v", err)
	}
	defer dir.Close()
	_, err = scanWAL(dir)
	var fault *Fault
	if !errors.As(err, &fault) || fault.Code != FaultCorrupt || fault.Cause == nil || !strings.Contains(strings.ToLower(fault.Cause.Error()), "crc") {
		t.Fatalf("坏CRC必须被只读预检裁定为CORRUPT：%v", err)
	}
	before, err := os.ReadFile(segment)
	if err != nil {
		t.Fatalf("读取坏WAL快照失败: %v", err)
	}
	_, _, err = OpenWAL(dir, nil)
	if !errors.As(err, &fault) || fault.Code != FaultCorrupt {
		t.Fatalf("OpenWAL必须在写模式之前拒绝坏CRC：%v", err)
	}
	after, err := os.ReadFile(segment)
	if err != nil {
		t.Fatalf("重新读取坏WAL快照失败: %v", err)
	}
	if !bytes.Equal(before, after) {
		t.Fatal("拒绝坏WAL时修改了权威日志文件")
	}
}
