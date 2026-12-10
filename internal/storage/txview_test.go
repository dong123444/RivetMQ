package storage

import (
	"bytes"
	"encoding/binary"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/queue"
	"go.etcd.io/bbolt"
)

func txviewTestIdentity() Identity {
	return Identity{FormatVersion: 1, Scope: logcodec.Scope{ClusterUID: "c", QueueUID: "q", OwnerGroupUID: "g", PartitionUID: "p"}, ReplicaID: 1, InitialPeers: []uint64{1}, DevelopmentSingleNode: true}
}

func txviewTestQueue() queue.QueueState {
	return queue.QueueState{QueueUID: "q", PartitionUID: "p", OwnerGroupUID: "g", Fence: queue.QueueFence{Epoch: 1, Mode: queue.ModeActive, Position: queue.Position{Index: 1}}, OwnerState: queue.OwnerActive}
}

func txviewTestRetention() queue.RetentionState {
	return queue.RetentionState{OwnerGroupUID: "g"}
}

func txviewTestTask() queue.TaskRecord {
	return queue.TaskRecord{
		QueueUID: "q", ID: queue.EntryID{PartitionUID: "p", Position: queue.Position{Index: 2}},
		Metadata: queue.EnvelopeMetadata{MessageID: "m", Headers: []queue.Header{{Key: "x", Value: "original"}}},
		State:    queue.StateAvailable, Policy: queue.DefaultTaskPolicy(1), ReadySequence: queue.Position{Index: 2},
	}
}

func txviewTestOpenDB(t *testing.T, populate bool) (*bbolt.DB, Identity) {
	t.Helper()
	identity := txviewTestIdentity()
	db, err := bbolt.Open(filepath.Join(t.TempDir(), "view.db"), 0o600, nil)
	if err != nil {
		t.Fatal(err)
	}
	err = db.Update(func(tx *bbolt.Tx) error {
		for _, name := range []string{BucketMeta, BucketTasks, BucketReady, BucketLeased, BucketRetry, BucketMessage, BucketRenew, BucketCompletion, BucketDisposition, BucketTerminal, BucketAudit, BucketAdminActions, BucketActionSequence, BucketBodyRefs, BucketServiceFences, BucketServiceCapabilities} {
			if _, err := tx.CreateBucket([]byte(name)); err != nil {
				return err
			}
		}
		if !populate {
			return nil
		}
		for key, value := range map[string]any{
			string(metaKeyQueue):     txviewTestQueue(),
			string(metaKeyRetention): txviewTestRetention(),
		} {
			encoded, err := encodeRow(value)
			if err != nil {
				return err
			}
			if err := tx.Bucket([]byte(BucketMeta)).Put([]byte(key), encoded); err != nil {
				return err
			}
		}
		task := txviewTestTask()
		encoded, err := encodeRow(task)
		if err != nil {
			return err
		}
		key, err := keyEntry(task.ID)
		if err != nil {
			return err
		}
		return tx.Bucket([]byte(BucketTasks)).Put(key, encoded)
	})
	if err != nil {
		db.Close()
		t.Fatal(err)
	}
	return db, identity
}

func TestTxViewReadsTypedRowsAndClonesTask(t *testing.T) {
	db, identity := txviewTestOpenDB(t, true)
	defer db.Close()
	id := txviewTestTask().ID
	if err := db.View(func(tx *bbolt.Tx) error {
		view := newTxView(tx, identity)
		if got := view.Queue(); got != txviewTestQueue() {
			t.Fatalf("Queue()=%+v", got)
		}
		if got := view.Retention(); got != txviewTestRetention() {
			t.Fatalf("Retention()=%+v", got)
		}
		task, ok := view.Task(id)
		if !ok || task.ID != id {
			t.Fatalf("Task()=(%+v,%t), err=%v", task, ok, view.Err())
		}
		task.Metadata.Headers[0].Value = "mutated"
		again, ok := view.Task(id)
		if !ok || again.Metadata.Headers[0].Value != "original" {
			t.Fatal("Task getter 返回了与 bbolt 行共享的可变 slice")
		}
		if err := view.Err(); err != nil {
			t.Fatalf("读取有效行却置 sticky error: %v", err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestTxViewMissingIsAbsenceAndCorruptionSticks(t *testing.T) {
	db, identity := txviewTestOpenDB(t, true)
	defer db.Close()
	missingID := queue.EntryID{PartitionUID: "p", Position: queue.Position{Index: 99}}
	if err := db.View(func(tx *bbolt.Tx) error {
		view := newTxView(tx, identity)
		if _, ok := view.Task(missingID); ok || view.Err() != nil {
			t.Fatalf("真实缺失没有保持为absence: ok=%t err=%v", ok, view.Err())
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	id := txviewTestTask().ID
	key, err := keyEntry(id)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Update(func(tx *bbolt.Tx) error {
		bucket := tx.Bucket([]byte(BucketTasks))
		data := append([]byte(nil), bucket.Get(key)...)
		i := bytes.Index(data, []byte(`"MessageID":"m"`))
		if i < 0 {
			return errors.New("测试夹具找不到 MessageID")
		}
		data[i+len(`"MessageID":"`)] = 'n'
		return bucket.Put(key, data)
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.View(func(tx *bbolt.Tx) error {
		view := newTxView(tx, identity)
		if _, ok := view.Task(id); ok || view.Err() == nil {
			t.Fatalf("校验和损坏被降为 missing: ok=%t err=%v", ok, view.Err())
		}
		first := view.Err()
		if _, ok := view.CompletionReceipt(id); ok || !errors.Is(view.Err(), first) {
			t.Fatalf("sticky error 被后续 getter 清除或覆盖: first=%v current=%v", first, view.Err())
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestTxViewRejectsMismatchedKeyAndIdentityValue(t *testing.T) {
	db, identity := txviewTestOpenDB(t, false)
	defer db.Close()
	task := txviewTestTask()
	wrongKeyID := task.ID
	wrongKeyID.Position.Index++
	wrongKey, err := keyEntry(wrongKeyID)
	if err != nil {
		t.Fatal(err)
	}
	encoded, err := encodeRow(task)
	if err != nil {
		t.Fatal(err)
	}
	wrongValue := task
	wrongValue.QueueUID = "other"
	wrongValueData, err := encodeRow(wrongValue)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Update(func(tx *bbolt.Tx) error {
		bucket := tx.Bucket([]byte(BucketTasks))
		if err := bucket.Put(wrongKey, encoded); err != nil {
			return err
		}
		return bucket.Put(mustTxViewKey(t, task.ID), wrongValueData)
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.View(func(tx *bbolt.Tx) error {
		view := newTxView(tx, identity)
		if _, ok := view.Task(wrongKeyID); ok || view.Err() == nil {
			t.Fatalf("记录键与 payload 身份不一致未被拒绝: %v", view.Err())
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.View(func(tx *bbolt.Tx) error {
		view := newTxView(tx, identity)
		if _, ok := view.Task(task.ID); ok || view.Err() == nil {
			t.Fatalf("QueueUID 与 identity 不一致未被拒绝: %v", view.Err())
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func mustTxViewKey(t *testing.T, id queue.EntryID) []byte {
	t.Helper()
	key, err := keyEntry(id)
	if err != nil {
		t.Fatal(err)
	}
	return key
}

func TestTxViewRowCodecAndKeys(t *testing.T) {
	want := txviewTestTask()
	encoded, err := encodeRow(want)
	if err != nil {
		t.Fatal(err)
	}
	got, err := decodeRow[queue.TaskRecord](encoded)
	if err != nil || got.ID != want.ID || got.QueueUID != want.QueueUID {
		t.Fatalf("typed row roundtrip: got=%+v err=%v", got, err)
	}
	for name, data := range map[string][]byte{
		"checksum": func() []byte {
			b := append([]byte(nil), encoded...)
			i := bytes.Index(b, []byte(`"QueueUID":"q"`))
			b[i+len(`"QueueUID":"`)] = 'x'
			return b
		}(),
		"trailing": append(append([]byte(nil), encoded...), ' '),
		"unknown":  bytes.Replace(encoded, []byte(`"Version":1`), []byte(`"Extra":1,"Version":1`), 1),
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := decodeRow[queue.TaskRecord](data); err == nil {
				t.Fatal("损坏或非规范 typed row 被接受")
			}
		})
	}
	idKey, err := keyEntry(want.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(idKey) != 2+1+12 || binary.BigEndian.Uint16(idKey[:2]) != 1 || string(idKey[2:3]) != "p" || !bytes.Equal(idKey[3:], keyPosition(want.ID.Position)) {
		t.Fatalf("EntryID key 编码错误: %x", idKey)
	}
	positionKey := keyPosition(queue.Position{Index: 0x0102030405060708, Ordinal: 0x090a0b0c})
	if !bytes.Equal(positionKey, []byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12}) {
		t.Fatalf("Position key 编码错误: %x", positionKey)
	}
	if got := keySequence(0x0102030405060708); !bytes.Equal(got, []byte{1, 2, 3, 4, 5, 6, 7, 8}) {
		t.Fatalf("Sequence key 编码错误: %x", got)
	}
}

func TestTxViewActionSequenceIsBidirectional(t *testing.T) {
	db, identity := txviewTestOpenDB(t, true)
	defer db.Close()
	pos := queue.Position{Index: 4}
	entryID := txviewTestTask().ID
	result := queue.Result{Code: queue.CodeApplied, EntryID: entryID, Generation: 1, AppliedPosition: pos, ActionID: "a", AuditID: queue.AuditID{OwnerGroupUID: "g", Position: pos}}
	receipt := queue.AdminActionReceipt{OwnerGroupUID: "g", ActionID: "a", Sequence: 1, Fingerprint: [32]byte{1}, AuditID: result.AuditID, AuditSequence: 1, RetainFor: time.Hour, FirstResult: result}
	if err := receipt.Validate(); err != nil {
		t.Fatal(err)
	}
	if err := db.Update(func(tx *bbolt.Tx) error {
		action, err := encodeRow(receipt)
		if err != nil {
			return err
		}
		index, err := encodeRow(queue.ActionID("a"))
		if err != nil {
			return err
		}
		if err := tx.Bucket([]byte(BucketAdminActions)).Put([]byte("a"), action); err != nil {
			return err
		}
		return tx.Bucket([]byte(BucketActionSequence)).Put(keySequence(1), index)
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.View(func(tx *bbolt.Tx) error {
		view := newTxView(tx, identity)
		byID, ok := view.AdminAction("a")
		if !ok || byID != receipt {
			t.Fatalf("按 ID 读取 action 失败: %+v, err=%v", byID, view.Err())
		}
		bySequence, ok := view.AdminActionBySequence(1)
		if !ok || bySequence != receipt || view.Err() != nil {
			t.Fatalf("按 sequence 读取 action 失败: %+v, err=%v", bySequence, view.Err())
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	wrongIndex, err := encodeRow(queue.ActionID("other"))
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Update(func(tx *bbolt.Tx) error {
		return tx.Bucket([]byte(BucketActionSequence)).Put(keySequence(1), wrongIndex)
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.View(func(tx *bbolt.Tx) error {
		view := newTxView(tx, identity)
		if _, ok := view.AdminAction("a"); ok || view.Err() == nil {
			t.Fatalf("action sequence索引错配未触发sticky error: %v", view.Err())
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
