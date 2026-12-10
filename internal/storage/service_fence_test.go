package storage

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"sort"
	"testing"

	"github.com/dong123444/RivetMQ/internal/queue"
	"go.etcd.io/bbolt"
	"go.etcd.io/raft/v3/raftpb"
)

func TestServiceFenceFreshSchema(t *testing.T) {
	s, _ := stateFixture(t)
	if err := s.db.View(func(tx *bbolt.Tx) error {
		if tx.Bucket([]byte("service_fences")) == nil {
			t.Fatal("派生状态缺少强制服务围栏桶")
		}
		count := 0
		if err := tx.ForEach(func(_ []byte, _ *bbolt.Bucket) error { count++; return nil }); err != nil {
			return err
		}
		if count != 16 {
			t.Fatalf("应有16个完整逻辑桶，实际%d", count)
		}
		return nil
	}); err != nil {
	}
}

func serviceFenceInputForTest(s *StateStore, node string, epoch uint64) queue.ServiceFenceInput {
	return queue.ServiceFenceInput{Token: queue.ServiceToken{ClusterUID: s.identity.Scope.ClusterUID, MetaGroupUID: "meta", NodeUID: node, Epoch: epoch, BootID: [16]byte{byte(epoch)}, PublicKey: [32]byte{byte(epoch)}}, ClaimActionID: fmt.Sprintf("claim-%s-%d", node, epoch), ClaimPosition: queue.Position{Index: 1000 + epoch}}
}

func TestServiceFenceAtomicTransitionsAndBusinessIsolation(t *testing.T) {
	s, _ := stateFixture(t)
	before := stateRowsCapture(t, s)
	first := serviceFenceInputForTest(s, "node", 1)
	second := serviceFenceInputForTest(s, "node", 5)
	conflict := second
	conflict.Token.PublicKey[0]++
	invalid := second
	invalid.Token.ClusterUID = "foreign"
	var head queue.ServiceFenceRecord
	for i, tc := range []struct {
		input queue.ServiceFenceInput
		code  queue.ServiceFenceCode
	}{{first, queue.ServiceFenceApplied}, {first, queue.ServiceFenceAlreadyApplied}, {second, queue.ServiceFenceApplied}, {first, queue.ServiceFenceStale}, {conflict, queue.ServiceFenceConflict}, {invalid, queue.ServiceFenceInvalidCommand}} {
		position := uint64(i + 2)
		got, err := s.ApplyServiceFence(raftpb.Entry{Index: position, Term: 1}, tc.input)
		if err != nil || got.Code != tc.code || got.AppliedPosition.Index != position || got.Record == nil {
			t.Fatalf("转移%d: %+v %v", i, got, err)
		}
		if i == 1 && got.Record.InstalledPosition.Index != 2 {
			t.Fatal("幂等重放改写首次位置")
		}
		head = *got.Record
	}
	if head.Token.Epoch != 5 || head.InstalledPosition.Index != 4 {
		t.Fatalf("最高head错误: %+v", head)
	}
	meta, err := s.Meta()
	if err != nil || meta.AppliedIndex != 7 || meta.ServiceFences.Count != 1 {
		t.Fatalf("拒绝未推进真实applied: %+v %v", meta, err)
	}
	stored, found, err := s.ServiceFence("node")
	if err != nil || !found || stored != head {
		t.Fatalf("typed读取错误: %+v %v", stored, err)
	}
	all, err := s.ServiceFences()
	if err != nil || len(all) != 1 {
		t.Fatal(err)
	}
	all[0].Token.Epoch = 99
	stored, _, err = s.ServiceFence("node")
	if err != nil || stored.Token.Epoch != 5 {
		t.Fatal("getter输出共享可变状态")
	}
	after := stateRowsCapture(t, s)
	for i := range before {
		if before[i].Name != BucketMeta && before[i].Name != BucketServiceFences && !reflect.DeepEqual(before[i], after[i]) {
			t.Fatalf("marker改变业务桶%s", before[i].Name)
		}
	}
}

func TestServiceFenceCommitRollbackAndGenesis(t *testing.T) {
	s, _ := stateFixture(t)
	input := serviceFenceInputForTest(s, "node", 1)
	s.hook = func(point Point) error {
		if point == BeforeDBCommit {
			return errors.New("围栏提交前故障")
		}
		return nil
	}
	if got, err := s.ApplyServiceFence(raftpb.Entry{Index: 2, Term: 1}, input); err == nil || !reflect.DeepEqual(got, AppliedServiceFence{}) {
		t.Fatal("故障返回了安装事实", got, err)
	}
	s.hook = nil
	if records, err := s.ServiceFences(); err != nil || len(records) != 0 {
		t.Fatal("提交前故障留下部分记录", err)
	}
	if meta, _ := s.Meta(); meta.AppliedIndex != 1 || meta.ServiceFences != (ServiceFenceSummary{}) {
		t.Fatal("提交前故障留下摘要或applied")
	}
	if _, err := s.ApplyServiceFence(raftpb.Entry{Index: 2, Term: 1}, input); err != nil {
		t.Fatal(err)
	}
	fresh, err := OpenFreshState(filepath.Join(t.TempDir(), "fresh.db"), validIdentity(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer fresh.Close()
	if _, err := fresh.ApplyServiceFence(raftpb.Entry{Index: 1, Term: 1}, input); err == nil {
		t.Fatal("Genesis前marker被安装")
	}
	if meta, _ := fresh.Meta(); meta.AppliedIndex != 0 {
		t.Fatal("Genesis前marker推进applied")
	}
}

// 独立按合同构造摘要，用来证明自洽但不可能的位置仍会被拒绝。
func serviceFenceSummaryForTest(t *testing.T, values map[string][]byte) ServiceFenceSummary {
	t.Helper()
	summary := ServiceFenceSummary{Count: uint64(len(values))}
	if len(values) == 0 {
		return summary
	}
	h := sha256.New()
	h.Write([]byte("rivetmq.partition.service-fences.v1\x00"))
	length := func(n uint64) { var b [8]byte; binary.BigEndian.PutUint64(b[:], n); h.Write(b[:]) }
	length(summary.Count)
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		length(uint64(len(key)))
		h.Write([]byte(key))
		length(uint64(len(values[key])))
		h.Write(values[key])
	}
	copy(summary.Digest[:], h.Sum(nil))
	return summary
}

func TestServiceFenceCorruptionAndSnapshotValidation(t *testing.T) {
	for _, mode := range []string{"missing-bucket", "missing-row", "wrong-key", "summary", "genesis-position", "future-position", "over-row-budget", "wrong-cluster"} {
		t.Run(mode, func(t *testing.T) {
			f := stateRowsFull(t)
			s := f.s
			if err := s.db.Update(func(tx *bbolt.Tx) error {
				if mode == "missing-bucket" {
					return tx.DeleteBucket([]byte(BucketServiceFences))
				}
				b := tx.Bucket([]byte(BucketServiceFences))
				k, v := b.Cursor().First()
				key := bytes.Clone(k)
				raw := bytes.Clone(v)
				meta, err := stateMeta(tx)
				if err != nil {
					return err
				}
				switch mode {
				case "missing-row":
					return b.Delete(key)
				case "wrong-key":
					if err := b.Delete(key); err != nil {
						return err
					}
					return b.Put([]byte("different-node"), raw)
				case "summary":
					meta.ServiceFences.Digest[0]++
				case "over-row-budget":
					return b.Put(key, bytes.Repeat([]byte{'x'}, 4097))
				default:
					record, err := decodeRow[queue.ServiceFenceRecord](raw)
					if err != nil {
						return err
					}
					if mode == "genesis-position" {
						record.InstalledPosition = meta.GenesisPosition
					} else if mode == "future-position" {
						record.InstalledPosition.Index = meta.AppliedIndex + 1
					} else {
						record.Token.ClusterUID = "foreign"
					}
					raw, err = encodeRow(record)
					if err != nil {
						return err
					}
					if err = b.Put(key, raw); err != nil {
						return err
					}
					meta.ServiceFences = serviceFenceSummaryForTest(t, map[string][]byte{string(key): raw})
				}
				return statePut(tx, BucketMeta, metaKeyApplied, meta)
			}); err != nil {
				t.Fatal(err)
			}
			if records, err := s.ServiceFences(); err == nil || records != nil {
				t.Fatalf("损坏被当正常记录: %+v %v", records, err)
			}
			stateRowsReject(t, s)
		})
	}
}

func TestServiceFenceSnapshotFileRoundTripAndFloor(t *testing.T) {
	f := stateRowsFull(t)
	s := f.s
	before, err := s.ServiceFences()
	if err != nil {
		t.Fatal(err)
	}
	rows := sfRows(t, s)
	path := sfPath(t)
	if _, err := WriteStateSnapshotFile(context.Background(), path, s.identity, rows, DefaultStateSnapshotFileLimits()); err != nil {
		t.Fatal(err)
	}
	independent := sfIndependentRows(t, path, s.identity)
	if !reflect.DeepEqual(independent, rows) {
		t.Fatal("独立读取快照未保留围栏及摘要")
	}
	corrupt := cloneStateSnapshotRows(rows)
	sfBucket(&corrupt, BucketServiceFences).Rows = nil
	sfRecount(&corrupt)
	if _, err := WriteStateSnapshotFile(context.Background(), sfPath(t), s.identity, corrupt, DefaultStateSnapshotFileLimits()); err == nil {
		t.Fatal("文件预检遗漏围栏摘要校验")
	}
	if err := ValidateServiceFenceFloor(before, before); err != nil {
		t.Fatal(err)
	}
	for _, mode := range []string{"missing", "epoch", "same-position", "future-with-old-data", "future-with-old-meta"} {
		t.Run(mode, func(t *testing.T) {
			next := append([]queue.ServiceFenceRecord(nil), before...)
			switch mode {
			case "missing":
				next = nil
			case "epoch":
				next[0].Token.Epoch = before[0].Token.Epoch - 1
			case "same-position":
				next[0].InstalledPosition.Index++
			case "future-with-old-data":
				next[0].Token.Epoch++
				next[0].ClaimPosition.Index++
			case "future-with-old-meta":
				next[0].Token.Epoch++
				next[0].InstalledPosition.Index++
			}
			if ValidateServiceFenceFloor(before, next) == nil {
				t.Fatal("floor接受倒退或重写")
			}
		})
	}
	next := append([]queue.ServiceFenceRecord(nil), before...)
	next[0].Token.Epoch += 3
	next[0].ClaimPosition.Index++
	next[0].InstalledPosition.Index++
	if err := ValidateServiceFenceFloor(before, next); err != nil {
		t.Fatal("合法双日志前进被拒绝", err)
	}
}

func TestServiceFenceCapacityAllowsExistingNodeUpgrade(t *testing.T) {
	s, _ := stateFixture(t)
	if err := s.db.Update(func(tx *bbolt.Tx) error {
		rows := make(map[string][]byte, 1024)
		b := tx.Bucket([]byte(BucketServiceFences))
		for i := 0; i < 1024; i++ {
			input := serviceFenceInputForTest(s, fmt.Sprintf("node-%04d", i), 1)
			record := queue.ServiceFenceRecord{Token: input.Token, ClaimActionID: input.ClaimActionID, ClaimPosition: input.ClaimPosition, InstalledPosition: queue.Position{Index: uint64(i + 2)}}
			raw, err := encodeRow(record)
			if err != nil {
				return err
			}
			rows[input.Token.NodeUID] = raw
			if err = b.Put([]byte(input.Token.NodeUID), raw); err != nil {
				return err
			}
		}
		meta, err := stateMeta(tx)
		if err != nil {
			return err
		}
		meta.AppliedIndex = 1025
		meta.ServiceFences = serviceFenceSummaryForTest(t, rows)
		return statePut(tx, BucketMeta, metaKeyApplied, meta)
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.RebuildCommittedView(); err != nil {
		t.Fatal(err)
	}
	result, err := s.ApplyServiceFence(raftpb.Entry{Index: 1026, Term: 1}, serviceFenceInputForTest(s, "new-node", 1))
	if err != nil || result.Code != queue.ServiceFenceResourceLimit {
		t.Fatalf("容量拒绝错误: %+v %v", result, err)
	}
	result, err = s.ApplyServiceFence(raftpb.Entry{Index: 1027, Term: 1}, serviceFenceInputForTest(s, "node-0000", 2))
	if err != nil || result.Code != queue.ServiceFenceApplied {
		t.Fatalf("满容量同节点升级被拒绝: %+v %v", result, err)
	}
	records, err := s.ServiceFences()
	if err != nil || len(records) != 1024 {
		t.Fatal("容量拒绝毒化状态", err)
	}
}

func TestServiceFenceAfterCommitErrorPreservesInstalledFact(t *testing.T) {
	s, _ := stateFixture(t)
	input := serviceFenceInputForTest(s, "node", 1)
	s.hook = func(point Point) error {
		if point == AfterDBCommit {
			return errors.New("围栏真实提交后的响应故障")
		}
		return nil
	}
	result, err := s.ApplyServiceFence(raftpb.Entry{Index: 2, Term: 1}, input)
	if err == nil || !reflect.DeepEqual(result, AppliedServiceFence{}) {
		t.Fatal("提交后错误不应返回完成确认", result, err)
	}
	s.hook = nil
	record, found, err := s.ServiceFence("node")
	if err != nil || !found || record.InstalledPosition.Index != 2 {
		t.Fatal("提交后错误被误当回滚", record, err)
	}
	meta, err := s.Meta()
	if err != nil || meta.AppliedIndex != 2 || meta.ServiceFences.Count != 1 {
		t.Fatal("提交后摘要/applied丢失", err)
	}
	result, err = s.ApplyServiceFence(raftpb.Entry{Index: 3, Term: 1}, input)
	if err != nil || result.Code != queue.ServiceFenceAlreadyApplied || result.Record == nil || *result.Record != record {
		t.Fatal("显式原输入确认改变首次事实", result, err)
	}
}

func TestServiceFenceSnapshotPreflightBeforeCopyBudget(t *testing.T) {
	s, _ := stateFixture(t)
	if err := s.ApplyConfState(raftpb.Entry{Index: 2, Term: 1, Type: raftpb.EntryConfChange}, raftpb.ConfState{Voters: []uint64{1}}); err != nil {
		t.Fatal(err)
	}
	if err := s.db.Update(func(tx *bbolt.Tx) error {
		return tx.Bucket([]byte(BucketServiceFences)).Put([]byte("node"), bytes.Repeat([]byte{'x'}, 4097))
	}); err != nil {
		t.Fatal(err)
	}
	view := stateSnapshotOpen(t, s, DefaultStateSnapshotReadLimits())
	defer view.Close()
	// 三条meta行已用完通用复制预算；专属坏行必须在任何复制循环前被识别。
	_, err := view.Rows(context.Background(), StateSnapshotRowsLimits{MaxRows: 3})
	if !errors.Is(err, ErrStateSnapshotFormat) || errors.Is(err, ErrStateSnapshotLimit) {
		t.Fatalf("围栏预检晚于通用复制预算: %v", err)
	}
}
