package storage

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/queue"
	"go.etcd.io/bbolt"
	"go.etcd.io/raft/v3/raftpb"
)

func sfPath(t *testing.T) string {
	t.Helper()
	return filepath.Join(t.TempDir(), "candidate.db")
}

func sfRows(t *testing.T, s *StateStore) StateSnapshotRows {
	t.Helper()
	v := stateSnapshotOpen(t, s, DefaultStateSnapshotReadLimits())
	rows, err := v.Rows(context.Background(), DefaultStateSnapshotRowsLimits())
	closeErr := v.Close()
	if err != nil || closeErr != nil {
		t.Fatal(errors.Join(err, closeErr))
	}
	return rows
}

func sfZero(t *testing.T, got StateSnapshotFileCheck, err, want error) {
	t.Helper()
	if err == nil || !errors.Is(err, want) || !reflect.DeepEqual(got, StateSnapshotFileCheck{}) {
		t.Fatalf("失败输出或分类错误: %+v %v 期望%v", got, err, want)
	}
}

func sfAbsent(t *testing.T, path string) {
	t.Helper()
	if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("预检失败创建了文件: %v", err)
	}
}

func sfRetained(t *testing.T, path string) {
	t.Helper()
	if info, err := os.Stat(path); err != nil || !info.Mode().IsRegular() {
		t.Fatalf("已创建目标未保留: %v", err)
	}
}

func sfRecount(r *StateSnapshotRows) {
	r.RowCount, r.LogicalBytes = 0, 0
	for _, b := range r.Buckets {
		for _, kv := range b.Rows {
			r.RowCount++
			r.LogicalBytes += uint64(len(kv.Key) + len(kv.Value))
		}
	}
}

func sfBucket(r *StateSnapshotRows, name string) *StateSnapshotBucket {
	for i := range r.Buckets {
		if r.Buckets[i].Name == name {
			return &r.Buckets[i]
		}
	}
	panic("测试bucket不存在")
}

func sfEncode[T any](t *testing.T, value T) []byte {
	t.Helper()
	out, err := encodeRow(value)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func sfSetMeta(t *testing.T, r *StateSnapshotRows) {
	t.Helper()
	for i := range r.Buckets[0].Rows {
		if bytes.Equal(r.Buckets[0].Rows[i].Key, metaKeyApplied) {
			r.Buckets[0].Rows[i].Value = sfEncode(t, r.Info.Meta)
		}
	}
	sfRecount(r)
}

func sfIndependentRows(t *testing.T, path string, id Identity) StateSnapshotRows {
	t.Helper()
	db, err := bbolt.Open(path, 0, &bbolt.Options{ReadOnly: true, Timeout: 2 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	dbClosed := false
	closeDB := func() error {
		if dbClosed {
			return nil
		}
		dbClosed = true
		return db.Close()
	}
	t.Cleanup(func() {
		if e := closeDB(); e != nil {
			t.Error("独立重开DB清理失败", e)
		}
	})
	s := &StateStore{db: db, identity: cloneIdentity(id)}
	v, err := s.BeginSnapshotRead(DefaultStateSnapshotReadLimits())
	if err != nil {
		closeErr := closeDB()
		t.Fatal(errors.Join(err, closeErr))
	}
	viewClosed := false
	closeView := func() error {
		if viewClosed {
			return nil
		}
		viewClosed = true
		return v.Close()
	}
	t.Cleanup(func() {
		if e := closeView(); e != nil {
			t.Error("独立重开Tx清理失败", e)
		}
	})
	rows, rowsErr := v.Rows(context.Background(), DefaultStateSnapshotRowsLimits())
	viewErr := closeView()
	dbErr := closeDB()
	if rowsErr != nil || viewErr != nil || dbErr != nil {
		t.Fatal(errors.Join(rowsErr, viewErr, dbErr))
	}
	return rows
}

func sfLarge(t *testing.T) (*stateRowsFixture, StateSnapshotRows) {
	t.Helper()
	f := stateRowsFull(t)
	for i := 0; i < 32; i++ {
		cmd := statePublish()
		cmd.Publish.Envelope.Metadata.Headers = []queue.Header{{Key: "size-fixture", Value: string(bytes.Repeat([]byte("x"), 4096))}}
		f.apply(t, cmd, queue.CodeApplied)
	}
	return f, sfRows(t, f.s)
}

func TestStateSnapshotFileRoundTrip(t *testing.T) {
	f := stateRowsFull(t)
	rows := sfRows(t, f.s)
	before := cloneStateSnapshotRows(rows)
	if !reflect.DeepEqual(rows.Buckets, stateRowsCapture(t, f.s)) || len(rows.Buckets) != 16 || len(rows.BodyRefs) != 6 {
		t.Fatal("完整镜像夹具错误")
	}
	for _, b := range rows.Buckets {
		if len(b.Rows) == 0 {
			t.Fatal("夹具未覆盖16桶", b.Name)
		}
	}
	var states []queue.TaskState
	if err := f.s.Read(func(v queue.ReadView) error {
		for _, id := range f.ids {
			task, ok := v.Task(id)
			if !ok {
				return errors.New("夹具任务缺失")
			}
			states = append(states, task.State)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	wantStates := []queue.TaskState{queue.StateAvailable, queue.StateLeased, queue.StateRetryPending, queue.StateDLQ, queue.StateCompleted, queue.StateDiscarded}
	if !reflect.DeepEqual(states, wantStates) {
		t.Fatal("未覆盖六状态", states)
	}
	for _, ids := range [][]uint64{rows.Info.Meta.ConfState.Voters, rows.Info.Meta.ConfState.Learners, rows.Info.Meta.ConfState.VotersOutgoing, rows.Info.Meta.ConfState.LearnersNext} {
		if len(ids) == 0 {
			t.Fatal("未覆盖四成员列表")
		}
	}
	path := sfPath(t)
	check, err := WriteStateSnapshotFile(context.Background(), path, f.s.identity, rows, DefaultStateSnapshotFileLimits())
	if err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	st, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	disk := sfIndependentRows(t, path, f.s.identity)
	if !reflect.DeepEqual(disk, rows) || !reflect.DeepEqual(rows, before) || check.Checksum != sha256.Sum256(data) || check.Size != uint64(st.Size()) ||
		!reflect.DeepEqual(check.Info, rows.Info) || !reflect.DeepEqual(check.BodyRefs, rows.BodyRefs) || check.RowCount != rows.RowCount || check.LogicalBytes != rows.LogicalBytes {
		t.Fatal("文件、镜像或check不一致")
	}
	for _, ids := range [][]uint64{check.Info.Meta.ConfState.Voters, check.Info.Meta.ConfState.Learners, check.Info.Meta.ConfState.VotersOutgoing, check.Info.Meta.ConfState.LearnersNext} {
		ids[0] = 999
	}
	check.BodyRefs[0].Length++
	if !reflect.DeepEqual(rows, before) || !reflect.DeepEqual(sfRows(t, f.s), before) {
		t.Fatal("check别名改变源或输入")
	}
}

func TestStateSnapshotFileEmptyAndArguments(t *testing.T) {
	s, _ := stateFixture(t)
	if err := s.ApplyConfState(raftpb.Entry{Index: 2, Term: 1, Type: raftpb.EntryConfChangeV2}, raftpb.ConfState{Voters: []uint64{1}}); err != nil {
		t.Fatal(err)
	}
	rows := sfRows(t, s)
	if len(rows.Buckets) != 16 || rows.RowCount != 3 {
		t.Fatal("空状态不是三元数据行加15桶")
	}
	// 调用者提供空slice，磁盘Rows输出nil；两者应逻辑等价。
	for i := 1; i < len(rows.Buckets); i++ {
		rows.Buckets[i].Rows = []StateSnapshotKV{}
	}
	p := sfPath(t)
	if _, err := WriteStateSnapshotFile(context.Background(), p, s.identity, rows, DefaultStateSnapshotFileLimits()); err != nil {
		t.Fatal(err)
	}
	disk := sfIndependentRows(t, p, s.identity)
	for _, b := range disk.Buckets[1:] {
		if len(b.Rows) != 0 {
			t.Fatal("空桶出现行")
		}
	}
	for _, name := range []string{"nil_ctx", "relative", "identity", "limits", "small_file_cap", "large_file_cap"} {
		t.Run(name, func(t *testing.T) {
			ctx, id, l, path := context.Context(context.Background()), validIdentity(), DefaultStateSnapshotFileLimits(), sfPath(t)
			switch name {
			case "nil_ctx":
				ctx = nil
			case "relative":
				path = "relative.db"
			case "identity":
				id = Identity{}
			case "limits":
				l = StateSnapshotFileLimits{}
			case "small_file_cap":
				l.MaxFileBytes = stateSnapshotFileMinBytes - 1
			case "large_file_cap":
				l.MaxFileBytes = stateSnapshotFileMaxBytes + 1
			}
			got, err := WriteStateSnapshotFile(ctx, path, id, rows, l)
			sfZero(t, got, err, ErrStateSnapshotFileArgument)
			if filepath.IsAbs(path) {
				sfAbsent(t, path)
			}
		})
	}
}

func TestStateSnapshotFileExisting(t *testing.T) {
	f := stateRowsFull(t)
	rows := sfRows(t, f.s)
	path := sfPath(t)
	original := []byte("已有目标不得覆盖")
	if err := os.WriteFile(path, original, 0o600); err != nil {
		t.Fatal(err)
	}
	got, err := WriteStateSnapshotFile(context.Background(), path, f.s.identity, rows, DefaultStateSnapshotFileLimits())
	sfZero(t, got, err, ErrStateSnapshotFileConflict)
	if !errors.Is(err, os.ErrExist) {
		t.Fatal("丢失os.ErrExist", err)
	}
	data, readErr := os.ReadFile(path)
	if readErr != nil || !bytes.Equal(data, original) {
		t.Fatal("已有文件改变", readErr)
	}
	path = t.TempDir()
	got, err = WriteStateSnapshotFile(context.Background(), path, f.s.identity, rows, DefaultStateSnapshotFileLimits())
	sfZero(t, got, err, ErrStateSnapshotFileConflict)
	if !errors.Is(err, os.ErrExist) {
		t.Fatal("既有目录未保留冲突cause", err)
	}
	if st, e := os.Stat(path); e != nil || !st.IsDir() {
		t.Fatal("已有目录被改变", e)
	}
}

func TestStateSnapshotFileConcurrentExclusive(t *testing.T) {
	f := stateRowsFull(t)
	rows := sfRows(t, f.s)
	path := sfPath(t)
	type outcome struct {
		check StateSnapshotFileCheck
		err   error
	}
	start := make(chan struct{})
	results := make(chan outcome, 2)
	var wg sync.WaitGroup
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			got, err := WriteStateSnapshotFile(context.Background(), path, f.s.identity, rows, DefaultStateSnapshotFileLimits())
			results <- outcome{got, err}
		}()
	}
	close(start)
	wg.Wait()
	close(results)
	success, conflict := 0, 0
	for r := range results {
		if r.err == nil {
			success++
		} else {
			sfZero(t, r.check, r.err, ErrStateSnapshotFileConflict)
			if !errors.Is(r.err, os.ErrExist) {
				t.Fatal(r.err)
			}
			conflict++
		}
	}
	if success != 1 || conflict != 1 {
		t.Fatal("独占创建未恰一成功", success, conflict)
	}
	if !reflect.DeepEqual(sfIndependentRows(t, path, f.s.identity), rows) {
		t.Fatal("胜者文件不完整")
	}
}

func TestStateSnapshotFilePreflightReject(t *testing.T) {
	f := stateRowsFull(t)
	good := sfRows(t, f.s)
	cases := []struct {
		name   string
		change func(*StateSnapshotRows)
		want   error
	}{
		{"scope", func(r *StateSnapshotRows) { r.Info.Scope.QueueUID = "other" }, ErrStateSnapshotFileFormat},
		{"genesis", func(r *StateSnapshotRows) { r.Info.Meta.GenesisPosition.Index = 0 }, ErrStateSnapshotFileFormat},
		{"ordinal", func(r *StateSnapshotRows) { r.Info.Meta.GenesisPosition.Ordinal = 1 }, ErrStateSnapshotFileFormat},
		{"metadata_forged", func(r *StateSnapshotRows) { r.Info.Meta.AppliedIndex++ }, ErrStateSnapshotFileFormat},
		{"schema", func(r *StateSnapshotRows) { r.Buckets[0].Name = "unknown" }, ErrStateSnapshotFileFormat},
		{"order", func(r *StateSnapshotRows) { b := sfBucket(r, BucketTasks); b.Rows[0], b.Rows[1] = b.Rows[1], b.Rows[0] }, ErrStateSnapshotFileFormat},
		{"nil_key", func(r *StateSnapshotRows) { sfBucket(r, BucketTasks).Rows[0].Key = nil; sfRecount(r) }, ErrStateSnapshotFileFormat},
		{"nil_value", func(r *StateSnapshotRows) { sfBucket(r, BucketTasks).Rows[0].Value = nil; sfRecount(r) }, ErrStateSnapshotFileFormat},
		{"row_stat", func(r *StateSnapshotRows) { r.RowCount++ }, ErrStateSnapshotFileFormat},
		{"byte_stat", func(r *StateSnapshotRows) { r.LogicalBytes++ }, ErrStateSnapshotFileFormat},
		{"refs", func(r *StateSnapshotRows) { r.BodyRefs[0].Length++ }, ErrStateSnapshotFileFormat},
		{"refs_missing", func(r *StateSnapshotRows) { r.BodyRefs = r.BodyRefs[:len(r.BodyRefs)-1] }, ErrStateSnapshotFileFormat},
		{"queue_scope", func(r *StateSnapshotRows) {
			b := sfBucket(r, BucketMeta)
			for i := range b.Rows {
				if bytes.Equal(b.Rows[i].Key, metaKeyQueue) {
					q, e := decodeRow[queue.QueueState](b.Rows[i].Value)
					if e != nil {
						t.Fatal(e)
					}
					q.PartitionUID = "other"
					b.Rows[i].Value = sfEncode(t, q)
				}
			}
			sfRecount(r)
		}, ErrStateSnapshotFileFormat},
		{"key_hard_cap", func(r *StateSnapshotRows) {
			b := sfBucket(r, BucketTasks)
			b.Rows[0].Key = bytes.Repeat([]byte{0}, bbolt.MaxKeySize+1)
			sfRecount(r)
		}, ErrStateSnapshotFileLimit},
		{"conf_oversize", func(r *StateSnapshotRows) { r.Info.Meta.ConfState.Voters = make([]uint64, 1025) }, ErrStateSnapshotFileLimit},
		{"ref_oversize", func(r *StateSnapshotRows) {
			r.BodyRefs = make([]BodyRef, DefaultStateSnapshotReadLimits().MaxReferences+1)
		}, ErrStateSnapshotFileLimit},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := cloneStateSnapshotRows(good)
			tc.change(&r)
			p := sfPath(t)
			got, err := WriteStateSnapshotFile(context.Background(), p, f.s.identity, r, DefaultStateSnapshotFileLimits())
			sfZero(t, got, err, tc.want)
			sfAbsent(t, p)
		})
	}
}

func TestStateSnapshotFileTypedAndCrossIndexCorruption(t *testing.T) {
	f := stateRowsFull(t)
	good := sfRows(t, f.s)
	for _, stage := range []string{"typed_task", "ready_index"} {
		t.Run(stage, func(t *testing.T) {
			r := cloneStateSnapshotRows(good)
			if stage == "typed_task" {
				sfBucket(&r, BucketTasks).Rows[0].Value = []byte("非规范JSON")
			} else {
				sfBucket(&r, BucketReady).Rows[0].Value = sfEncode(t, f.ids[1])
			}
			sfRecount(&r)
			p := sfPath(t)
			got, err := WriteStateSnapshotFile(context.Background(), p, f.s.identity, r, DefaultStateSnapshotFileLimits())
			sfZero(t, got, err, ErrStateSnapshotFileFormat)
			sfRetained(t, p)
			if !reflect.DeepEqual(sfRows(t, f.s), good) {
				t.Fatal("目标损坏影响健康源")
			}
		})
	}
}

func TestStateSnapshotFileExactBudgets(t *testing.T) {
	f, rows := sfLarge(t)
	l := DefaultStateSnapshotFileLimits()
	maxRow := 0
	for _, b := range rows.Buckets {
		for _, kv := range b.Rows {
			if n := len(kv.Key) + len(kv.Value); n > maxRow {
				maxRow = n
			}
		}
	}
	l.Rows.MaxRows = int(rows.RowCount)
	l.Read.MaxReferences = len(rows.BodyRefs)
	l.Read.MaxScanBytes = rows.LogicalBytes
	l.Read.MaxRowBytes = maxRow
	base, err := WriteStateSnapshotFile(context.Background(), sfPath(t), f.s.identity, rows, l)
	if err != nil {
		t.Fatal("精确逻辑预算失败", err)
	}
	for _, name := range []string{"rows", "bytes", "refs", "row_bytes", "forged_count"} {
		t.Run(name, func(t *testing.T) {
			limit := l
			r := cloneStateSnapshotRows(rows)
			switch name {
			case "rows":
				limit.Rows.MaxRows--
			case "bytes":
				limit.Read.MaxScanBytes--
			case "refs":
				limit.Read.MaxReferences--
			case "row_bytes":
				limit.Read.MaxRowBytes--
			case "forged_count":
				limit.Rows.MaxRows--
				r.RowCount = 1
			}
			p := sfPath(t)
			got, err := WriteStateSnapshotFile(context.Background(), p, f.s.identity, r, limit)
			sfZero(t, got, err, ErrStateSnapshotFileLimit)
			sfAbsent(t, p)
		})
	}
	if base.Size <= stateSnapshotFileMinBytes {
		t.Fatal("尺寸夹具不足以检验合法cap减一", base.Size)
	}
	l.MaxFileBytes = base.Size
	exact, err := WriteStateSnapshotFile(context.Background(), sfPath(t), f.s.identity, rows, l)
	if err != nil || exact.Size != base.Size {
		t.Fatal("实际文件精确cap失败", exact.Size, base.Size, err)
	}
	l.MaxFileBytes--
	p := sfPath(t)
	got, err := WriteStateSnapshotFile(context.Background(), p, f.s.identity, rows, l)
	sfZero(t, got, err, ErrStateSnapshotFileLimit)
	sfRetained(t, p)
}

func TestStateSnapshotFileConfBudget(t *testing.T) {
	s, _ := stateFixture(t)
	members := make([]uint64, 1024)
	for i := range members {
		members[i] = uint64(i + 1)
	}
	if err := s.ApplyConfState(raftpb.Entry{Index: 2, Term: 1, Type: raftpb.EntryConfChangeV2}, raftpb.ConfState{Voters: members}); err != nil {
		t.Fatal(err)
	}
	r := sfRows(t, s)
	if _, err := WriteStateSnapshotFile(context.Background(), sfPath(t), s.identity, r, DefaultStateSnapshotFileLimits()); err != nil {
		t.Fatal("1024成员边界失败", err)
	}
	r.Info.Meta.ConfState.Voters = append(r.Info.Meta.ConfState.Voters, 1025)
	sfSetMeta(t, &r)
	p := sfPath(t)
	got, err := WriteStateSnapshotFile(context.Background(), p, s.identity, r, DefaultStateSnapshotFileLimits())
	sfZero(t, got, err, ErrStateSnapshotFileLimit)
	sfAbsent(t, p)
}

func TestStateSnapshotFileCompactLogicalImage(t *testing.T) {
	f := stateRowsFull(t)
	const padding = "snapshot_test_padding"
	canary := bytes.Repeat([]byte("已删除源页禁止复制"), (4<<20)/len([]byte("已删除源页禁止复制"))+1)
	// 仅对自有TempDir夹具预留分页空间，非WAL或业务行。
	if err := f.s.db.Update(func(tx *bbolt.Tx) error {
		b, err := tx.CreateBucket([]byte(padding))
		if err != nil {
			return err
		}
		return b.Put([]byte("canary"), canary)
	}); err != nil {
		t.Fatal(err)
	}
	if err := f.s.db.Update(func(tx *bbolt.Tx) error { return tx.DeleteBucket([]byte(padding)) }); err != nil {
		t.Fatal(err)
	}
	sourceInfo, err := os.Stat(f.s.db.Path())
	if err != nil {
		t.Fatal(err)
	}
	rows := sfRows(t, f.s)
	if len(rows.Buckets) != 16 {
		t.Fatal("Rows前未恢复固定15桶")
	}
	p := sfPath(t)
	check, err := WriteStateSnapshotFile(context.Background(), p, f.s.identity, rows, DefaultStateSnapshotFileLimits())
	if err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	if check.Size >= uint64(sourceInfo.Size()) || bytes.Contains(data, canary[:4096]) || !reflect.DeepEqual(sfIndependentRows(t, p, f.s.identity), rows) {
		t.Fatal("新文件未重建为较小完整逻辑镜像")
	}
}

func TestStateSnapshotFileOpenAndIOFailures(t *testing.T) {
	f := stateRowsFull(t)
	rows := sfRows(t, f.s)
	boom := errors.New("真实动作后注入故障")
	for _, stage := range []string{"write_db_object_error", "readonly_db_object_error", "write_file_object_error", "readonly_file_object_error", "sync", "write_close", "read_close", "read_at", "stat"} {
		t.Run(stage, func(t *testing.T) {
			ops := defaultStateSnapshotFileOps()
			realOpen, realFile, realSync, realClose, realRead, realStat := ops.openDB, ops.openFile, ops.syncDB, ops.closeDB, ops.readAt, ops.statFile
			dbs := map[*bbolt.DB]int{}
			var openedFiles []*os.File
			fileCalls, openCalls := 0, 0
			ops.openDB = func(p string, m os.FileMode, o *bbolt.Options) (*bbolt.DB, error) {
				openCalls++
				db, e := realOpen(p, m, o)
				if db != nil {
					dbs[db] = 0
				}
				if e == nil && ((stage == "write_db_object_error" && openCalls == 1) || (stage == "readonly_db_object_error" && o.ReadOnly)) {
					e = boom
				}
				return db, e
			}
			ops.openFile = func(p string, flags int, m os.FileMode) (*os.File, error) {
				fileCalls++
				file, e := realFile(p, flags, m)
				if file != nil {
					openedFiles = append(openedFiles, file)
				}
				if e == nil && ((stage == "write_file_object_error" && fileCalls == 1) || (stage == "readonly_file_object_error" && fileCalls == 2)) {
					e = boom
				}
				return file, e
			}
			ops.syncDB = func(db *bbolt.DB) error {
				e := realSync(db)
				if stage == "sync" {
					e = errors.Join(e, boom)
				}
				return e
			}
			ops.closeDB = func(db *bbolt.DB) error {
				e := realClose(db)
				dbs[db]++
				if (stage == "write_close" && !db.IsReadOnly()) || (stage == "read_close" && db.IsReadOnly()) {
					e = errors.Join(e, boom)
				}
				return e
			}
			ops.readAt = func(file *os.File, p []byte, off int64) (int, error) {
				n, e := realRead(file, p, off)
				if stage == "read_at" {
					e = errors.Join(e, boom)
				}
				return n, e
			}
			ops.statFile = func(file *os.File) (os.FileInfo, error) {
				info, e := realStat(file)
				if stage == "stat" {
					e = errors.Join(e, boom)
				}
				return info, e
			}
			p := sfPath(t)
			got, err := writeStateSnapshotFile(context.Background(), p, f.s.identity, rows, DefaultStateSnapshotFileLimits(), ops)
			sfZero(t, got, err, ErrStateSnapshotFileIO)
			if !errors.Is(err, boom) {
				t.Fatal("故障cause丢失", err)
			}
			sfRetained(t, p)
			for db, n := range dbs {
				if n != 1 || db.IsReadOnly() && openCalls < 2 {
					t.Fatal("已知DB未恰一次关闭", n)
				}
			}
			for _, file := range openedFiles {
				if file.Fd() != ^uintptr(0) {
					t.Fatal("部分文件句柄未关闭")
				}
				// Windows的Stat对已关闭句柄可返回Win32无效句柄错误，不固定为os.ErrClosed。
				if _, e := file.Stat(); e == nil {
					t.Fatal("已关闭文件句柄仍可读取状态")
				}
			}
			if !reflect.DeepEqual(sfRows(t, f.s), rows) {
				t.Fatal("目标I/O故障停用健康源")
			}
		})
	}
}

func TestStateSnapshotFileBeginRowsAndViewClose(t *testing.T) {
	f := stateRowsFull(t)
	rows := sfRows(t, f.s)
	boom := errors.New("只读事务注入故障")
	for _, stage := range []string{"begin_tx_error", "begin_view_error", "rows_limit", "rows_cancel", "view_close"} {
		t.Run(stage, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			ops := defaultStateSnapshotFileOps()
			realBegin := ops.beginRead
			rollbacks := 0
			ops.readOps.rollback = func(tx *bbolt.Tx) error {
				e := tx.Rollback()
				rollbacks++
				if stage == "view_close" {
					e = errors.Join(e, boom)
				}
				return e
			}
			ops.readOps.begin = func(db *bbolt.DB) (*bbolt.Tx, error) {
				tx, e := db.Begin(false)
				if e == nil && stage == "begin_tx_error" {
					e = boom
				}
				return tx, e
			}
			ops.beginRead = func(s *StateStore, l StateSnapshotReadLimits) (*StateSnapshotRead, error) {
				v, e := realBegin(s, l)
				if e == nil && stage == "begin_view_error" {
					e = errors.Join(ErrStateSnapshotIO, boom)
				}
				if v != nil && stage == "rows_limit" {
					v.limits.MaxScanBytes = 1
				}
				return v, e
			}
			ops.readOps.beforeRows = func() {
				if stage == "rows_cancel" {
					cancel()
				}
			}
			p := sfPath(t)
			got, err := writeStateSnapshotFile(ctx, p, f.s.identity, rows, DefaultStateSnapshotFileLimits(), ops)
			want := ErrStateSnapshotFileIO
			if stage == "rows_limit" {
				want = ErrStateSnapshotFileLimit
			}
			if stage == "rows_cancel" {
				want = context.Canceled
			}
			sfZero(t, got, err, want)
			if errors.Is(err, ErrStateSnapshotFileFormat) {
				t.Fatal("无格式故障却新增Format", err)
			}
			if stage == "begin_tx_error" || stage == "begin_view_error" || stage == "view_close" {
				if !errors.Is(err, boom) {
					t.Fatal("事务cause丢失", err)
				}
			}
			if rollbacks != 1 {
				t.Fatal("真实只读事务未恰一次Rollback", rollbacks)
			}
			sfRetained(t, p)
		})
	}
}

func TestStateSnapshotFileCloseOrderingAndCauses(t *testing.T) {
	f := stateRowsFull(t)
	rows := sfRows(t, f.s)
	entered, release := make(chan struct{}), make(chan struct{})
	var releaseOnce, enteredOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(unblock)
	ops := defaultStateSnapshotFileOps()
	realClose := ops.closeDB
	first, second := errors.New("写DB关闭故障"), errors.New("补关文件故障")
	ops.closeDB = func(db *bbolt.DB) error {
		e := realClose(db)
		enteredOnce.Do(func() { close(entered) })
		<-release
		return errors.Join(e, first)
	}
	realFileClose := ops.closeFile
	ops.closeFile = func(file *os.File) error { return errors.Join(realFileClose(file), second) }
	type outcome struct {
		check StateSnapshotFileCheck
		err   error
	}
	done := make(chan outcome, 1)
	p := sfPath(t)
	go func() {
		got, e := writeStateSnapshotFile(context.Background(), p, f.s.identity, rows, DefaultStateSnapshotFileLimits(), ops)
		done <- outcome{got, e}
	}()
	stateSnapshotRecv(t, entered)
	select {
	case r := <-done:
		t.Fatal("关闭未确认就交付", r)
	default:
	}
	unblock()
	r := stateSnapshotRecv(t, done)
	sfZero(t, r.check, r.err, ErrStateSnapshotFileIO)
	if !errors.Is(r.err, first) || !errors.Is(r.err, second) {
		t.Fatal("首错或补关混合cause丢失", r.err)
	}
	sfRetained(t, p)
}

func TestStateSnapshotFileFinalCloseBarrier(t *testing.T) {
	f := stateRowsFull(t)
	rows := sfRows(t, f.s)
	entered, release := make(chan struct{}), make(chan struct{})
	var releaseOnce, enteredOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(unblock)
	ops := defaultStateSnapshotFileOps()
	realClose := ops.closeDB
	calls := 0
	ops.closeDB = func(db *bbolt.DB) error {
		calls++
		e := realClose(db)
		if calls == 2 {
			enteredOnce.Do(func() { close(entered) })
			<-release
		}
		return e
	}
	type outcome struct {
		check StateSnapshotFileCheck
		err   error
	}
	done := make(chan outcome, 1)
	p := sfPath(t)
	go func() {
		got, e := writeStateSnapshotFile(context.Background(), p, f.s.identity, rows, DefaultStateSnapshotFileLimits(), ops)
		done <- outcome{got, e}
	}()
	stateSnapshotRecv(t, entered)
	select {
	case r := <-done:
		t.Fatal("最后Close返回前交付", r)
	default:
	}
	unblock()
	r := stateSnapshotRecv(t, done)
	if r.err != nil || r.check.Size == 0 || calls != 2 {
		t.Fatal("关闭后未正常交付", r, calls)
	}
}

// 只在真实Rows扫描开始后计数；取消发生在15桶清点后的实际行循环中。
type sfScanContext struct {
	context.Context
	scan      bool
	remaining int
	cancel    context.CancelFunc
}

func (c *sfScanContext) Err() error {
	if c.scan {
		c.remaining--
		if c.remaining == 0 {
			c.cancel()
		}
	}
	return c.Context.Err()
}

func TestStateSnapshotFileCancellation(t *testing.T) {
	f, rows := sfLarge(t)
	for _, stage := range []string{"before", "scan", "hash", "final_close"} {
		t.Run(stage, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			ops := defaultStateSnapshotFileOps()
			realRead, realCloseFile := ops.readAt, ops.closeFile
			scanCtx := &sfScanContext{Context: ctx, remaining: 20, cancel: cancel}
			if stage == "scan" {
				ctx = scanCtx
			}
			if stage == "before" {
				cancel()
			}
			ops.readOps.beforeRows = func() {
				if stage == "scan" {
					scanCtx.scan = true
				}
			}
			ops.readAt = func(file *os.File, p []byte, off int64) (int, error) {
				n, e := realRead(file, p, off)
				if stage == "hash" {
					cancel()
				}
				return n, e
			}
			closes := 0
			ops.closeFile = func(file *os.File) error {
				e := realCloseFile(file)
				closes++
				if stage == "final_close" && closes == 2 {
					cancel()
				}
				return e
			}
			p := sfPath(t)
			got, err := writeStateSnapshotFile(ctx, p, f.s.identity, rows, DefaultStateSnapshotFileLimits(), ops)
			sfZero(t, got, err, context.Canceled)
			if stage == "scan" && scanCtx.remaining > 0 {
				t.Fatal("未进入真实扫描取消窗口")
			}
			if stage == "before" {
				sfAbsent(t, p)
			} else {
				sfRetained(t, p)
			}
		})
	}
}

func TestStateSnapshotFileHashReadClassification(t *testing.T) {
	f, rows := sfLarge(t)
	boom := errors.New("读取混合I/O cause")
	for _, stage := range []string{"mixed_eof", "short_tail", "wrapped_eof_full", "short_nil", "bad_count"} {
		t.Run(stage, func(t *testing.T) {
			ops := defaultStateSnapshotFileOps()
			realRead := ops.readAt
			calls := 0
			ops.readAt = func(file *os.File, p []byte, off int64) (int, error) {
				n, e := realRead(file, p, off)
				calls++
				switch stage {
				case "mixed_eof":
					return n, errors.Join(e, io.EOF, boom)
				case "short_tail":
					st, se := file.Stat()
					if se != nil {
						return n, se
					}
					if off+int64(len(p)) == st.Size() {
						return n - 1, io.EOF
					}
				case "wrapped_eof_full":
					return n, fmt.Errorf("单链EOF: %w", io.EOF)
				case "short_nil":
					return n - 1, nil
				case "bad_count":
					return n + 1, errors.Join(e, boom)
				}
				return n, e
			}
			p := sfPath(t)
			got, err := writeStateSnapshotFile(context.Background(), p, f.s.identity, rows, DefaultStateSnapshotFileLimits(), ops)
			if stage == "wrapped_eof_full" {
				if err != nil || got.Size == 0 || calls < 2 {
					t.Fatal("完整读取单链EOF失败或未遍历全文件", got, err, calls)
				}
				return
			}
			want := ErrStateSnapshotFileIO
			if stage == "short_tail" {
				want = ErrStateSnapshotFileFormat
			}
			sfZero(t, got, err, want)
			if stage == "mixed_eof" && (!errors.Is(err, boom) || errors.Is(err, ErrStateSnapshotFileFormat)) {
				t.Fatal("混合EOF掩盖I/O", err)
			}
			if stage == "short_tail" && (!errors.Is(err, io.EOF) || calls < 2) {
				t.Fatal("短尾未保cause或并非完整文件尾", err, calls)
			}
			sfRetained(t, p)
		})
	}
}

func TestStateSnapshotFileStatGuard(t *testing.T) {
	f, rows := sfLarge(t)
	for _, stage := range []string{"pre_hash", "post_hash"} {
		t.Run(stage, func(t *testing.T) {
			ops := defaultStateSnapshotFileOps()
			realBegin, realRead := ops.beginRead, ops.readAt
			scanned, hashed := false, false
			appended := false
			var sizeBefore, sizeAfter int64
			var appendErr error
			pth := sfPath(t)
			appendBytes := func(file *os.File, path string) error {
				before, e := file.Stat()
				if e != nil {
					return e
				}
				appendFile, e := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0)
				if e != nil {
					return e
				}
				written, writeErr := appendFile.Write([]byte("candidate-size-change"))
				closeErr := appendFile.Close()
				after, statErr := file.Stat()
				sizeBefore, sizeAfter = before.Size(), -1
				if statErr == nil {
					sizeAfter = after.Size()
				}
				appended = written == len("candidate-size-change") && writeErr == nil && closeErr == nil && statErr == nil && sizeAfter > sizeBefore
				return errors.Join(writeErr, closeErr, statErr)
			}
			ops.beginRead = func(s *StateStore, l StateSnapshotReadLimits) (*StateSnapshotRead, error) {
				v, e := realBegin(s, l)
				if e == nil {
					scanned = true
				}
				return v, e
			}
			ops.readAt = func(file *os.File, p []byte, off int64) (int, error) {
				n, e := realRead(file, p, off)
				if n > 0 && !hashed {
					hashed = true
					if stage == "post_hash" {
						appendErr = appendBytes(file, pth)
					}
				}
				return n, e
			}
			ops.statFile = func(file *os.File) (os.FileInfo, error) {
				if stage == "pre_hash" && scanned && !appended {
					appendErr = appendBytes(file, pth)
				}
				if appendErr != nil {
					return nil, appendErr
				}
				return file.Stat()
			}
			got, err := writeStateSnapshotFile(context.Background(), pth, f.s.identity, rows, DefaultStateSnapshotFileLimits(), ops)
			if appendErr != nil {
				t.Fatalf("追加目标数据失败，不能伪装尺寸变化: %v", appendErr)
			}
			if !appended || sizeAfter <= sizeBefore {
				t.Fatalf("未证明真实文件尺寸增加: appended=%v before=%d after=%d", appended, sizeBefore, sizeAfter)
			}
			sfZero(t, got, err, ErrStateSnapshotFileConflict)
			sfRetained(t, pth)
			if stage == "post_hash" && !hashed {
				t.Fatal("未进入真实摘要读取窗口")
			}
		})
	}
}

func TestStateSnapshotFilePathReplacement(t *testing.T) {
	f := stateRowsFull(t)
	rows := sfRows(t, f.s)
	p := sfPath(t)
	moved := p + ".owned-original"
	ops := defaultStateSnapshotFileOps()
	realClose := ops.closeDB
	replaced := false
	ops.closeDB = func(db *bbolt.DB) error {
		e := realClose(db)
		if e == nil && !db.IsReadOnly() && !replaced {
			// 写DB真实关闭后，且仅在本测试自有TempDir内替换本次创建的目标。
			data, readErr := os.ReadFile(p)
			if readErr != nil {
				return readErr
			}
			if renameErr := os.Rename(p, moved); renameErr != nil {
				return renameErr
			}
			if writeErr := os.WriteFile(p, data, 0o600); writeErr != nil {
				return writeErr
			}
			replaced = true
		}
		return e
	}
	got, err := writeStateSnapshotFile(context.Background(), p, f.s.identity, rows, DefaultStateSnapshotFileLimits(), ops)
	sfZero(t, got, err, ErrStateSnapshotFileConflict)
	if !replaced {
		t.Fatal("没有真实替换路径")
	}
	sfRetained(t, p)
	sfRetained(t, moved)
	if !reflect.DeepEqual(sfRows(t, f.s), rows) {
		t.Fatal("替换目标影响源")
	}
}

func TestStateSnapshotFileUnsafePath(t *testing.T) {
	f := stateRowsFull(t)
	rows := sfRows(t, f.s)
	root := t.TempDir()
	actual := filepath.Join(root, "actual")
	link := filepath.Join(root, "link")
	if err := os.Mkdir(actual, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(actual, link); err != nil {
		t.Skipf("系统未授予自有目录symlink能力: %v", err)
	}
	p := filepath.Join(link, "candidate.db")
	got, err := WriteStateSnapshotFile(context.Background(), p, f.s.identity, rows, DefaultStateSnapshotFileLimits())
	sfZero(t, got, err, ErrStateSnapshotFileArgument)
	sfAbsent(t, filepath.Join(actual, "candidate.db"))
}
