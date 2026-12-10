package storage

import (
	"bytes"
	"context"
	"errors"
	"math"
	"path/filepath"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/queue"
	"go.etcd.io/bbolt"
	"go.etcd.io/raft/v3/raftpb"
)

func stateRowsNames() []string {
	return []string{BucketMeta, BucketTasks, BucketReady, BucketLeased, BucketRetry, BucketMessage,
		BucketRenew, BucketCompletion, BucketDisposition, BucketTerminal, BucketAudit, BucketAdminActions, BucketActionSequence, BucketBodyRefs, BucketServiceFences, BucketServiceCapabilities}
}

type stateRowsFixture struct {
	s     *StateStore
	body  *BodyStore
	ids   []queue.EntryID
	index uint64
}

func (f *stateRowsFixture) apply(t *testing.T, cmd queue.Command, want queue.ResultCode) queue.Result {
	t.Helper()
	f.index++
	r := stateApply(t, f.s, f.body, f.index, cmd)
	if r.Code != want {
		t.Fatal("真实Apply夹具结果不符", cmd.Kind, r.Code, want)
	}
	return r
}

func (f *stateRowsFixture) command(i int, kind queue.CommandKind) queue.Command {
	return queue.Command{Kind: kind, QueueUID: f.s.identity.Scope.QueueUID,
		PartitionUID: f.s.identity.Scope.PartitionUID, EntryID: f.ids[i]}
}

func (f *stateRowsFixture) admin(i int, action queue.ActionID) queue.Command {
	cmd := f.command(i, queue.CmdDiscard)
	cmd.Admin = &queue.AdminInput{ExpectedState: queue.StateDLQ}
	cmd.Admin.Audit = queue.AuditContext{OwnerGroupUID: f.s.identity.Scope.OwnerGroupUID,
		ActionID: action, Principal: "快照测试", Operation: cmd.Kind, Reason: "检查完整历史",
		Policy: queue.DefaultAuditPolicy(1), Target: queue.AdminTarget{QueueUID: cmd.QueueUID,
			PartitionUID: cmd.PartitionUID, EntryID: cmd.EntryID, ExpectedState: queue.StateDLQ}}
	return cmd
}

func stateRowsFull(t *testing.T) *stateRowsFixture {
	t.Helper()
	s, body := stateFixture(t)
	conf := raftpb.ConfState{Voters: []uint64{1}, Learners: []uint64{2}, VotersOutgoing: []uint64{3, 4}, LearnersNext: []uint64{3}, AutoLeave: true}
	if err := s.ApplyConfState(raftpb.Entry{Index: 2, Term: 1, Type: raftpb.EntryConfChangeV2}, conf); err != nil {
		t.Fatal(err)
	}
	f := &stateRowsFixture{s: s, body: body, index: 2}
	for i := 0; i < 6; i++ {
		cmd := statePublish()
		cmd.Publish.Policy.MaxDeliveryAttempts = 11
		cmd.Publish.Envelope.Metadata.Headers = []queue.Header{{Key: "snapshot", Value: "完整行"}}
		f.ids = append(f.ids, f.apply(t, cmd, queue.CodeApplied).EntryID)
	}
	for i := 1; i < 6; i++ {
		token := queue.TokenHash{byte(i)}
		if i == 1 {
			token = queue.TokenHash{}
		} // 零token仍是合法已激活租约。
		cmd := f.command(i, queue.CmdClaim)
		cmd.Claim = &queue.ClaimInput{ExpectedReadySequence: f.ids[i].Position, TokenHash: token, LeaseDuration: statePublish().Publish.Policy.LeaseDuration}
		f.apply(t, cmd, queue.CodeApplied)
		revision := uint64(1)
		if i == 1 || i == 2 || i == 4 {
			cmd = f.command(i, queue.CmdRenew)
			cmd.Renew = &queue.RenewInput{TokenHash: token, ExpectedRevision: 1, LeaseDuration: statePublish().Publish.Policy.LeaseDuration}
			f.apply(t, cmd, queue.CodeApplied)
			revision = 2
		}
		if i == 1 {
			continue
		}
		if i == 4 {
			cmd = f.command(i, queue.CmdACK)
			cmd.ACK = &queue.ACKInput{TokenHash: token}
		} else {
			kind := queue.CmdPermanentNACK
			if i == 2 {
				kind = queue.CmdRetryableNACK
			}
			cmd = f.command(i, kind)
			cmd.NACK = &queue.NACKInput{TokenHash: token, ExpectedRevision: revision, RetryDelay: time.Second, NextRetryGeneration: 1, Reason: "状态夹具"}
		}
		f.apply(t, cmd, queue.CodeApplied)
		if i == 5 {
			f.apply(t, f.admin(i, "丢弃"), queue.CodeApplied)
		}
	}
	// 被拒绝的跨队列请求可指向尚未存在的高位置，目标不是本地事实来源。
	cmd := f.admin(0, "拒绝")
	cmd.QueueUID = "foreign"
	cmd.EntryID.Position.Index = 9999
	cmd.Admin.Audit.Target.QueueUID = cmd.QueueUID
	cmd.Admin.Audit.Target.EntryID = cmd.EntryID
	f.apply(t, cmd, queue.CodeQueueIDMismatch)
	f.index++
	capability := storageCapabilityInput()
	capability.Fence = serviceFenceInputForTest(s, "snapshot-node", 1)
	capability.Target.MetaGroupUID = capability.Fence.Token.MetaGroupUID
	capability.GrantPosition.Index = capability.Fence.ClaimPosition.Index + 1
	if result, err := s.ApplyServiceCapability(raftpb.Entry{Index: f.index, Term: 1}, capability); err != nil || result.Code != queue.ServiceFenceApplied {
		t.Fatalf("完整快照夹具围栏与授权未原子安装: %+v %v", result, err)
	}
	return f
}

func stateRowsCapture(t *testing.T, s *StateStore) []StateSnapshotBucket {
	t.Helper()
	var out []StateSnapshotBucket
	if err := s.db.View(func(tx *bbolt.Tx) error {
		for _, name := range stateRowsNames() {
			b := StateSnapshotBucket{Name: name}
			c := tx.Bucket([]byte(name)).Cursor()
			for k, v := c.First(); k != nil; k, v = c.Next() {
				b.Rows = append(b.Rows, StateSnapshotKV{bytes.Clone(k), bytes.Clone(v)})
			}
			out = append(out, b)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return out
}

func stateRowsCheckZero(t *testing.T, out StateSnapshotRows, err, want error) {
	t.Helper()
	if !errors.Is(err, want) || !reflect.DeepEqual(out, StateSnapshotRows{}) {
		t.Fatal("错误分类或零输出不符", err, want)
	}
}

func stateRowsReject(t *testing.T, s *StateStore) {
	t.Helper()
	v, err := s.BeginSnapshotRead(DefaultStateSnapshotReadLimits())
	if err != nil {
		if v != nil || !errors.Is(err, ErrStateSnapshotFormat) {
			t.Fatal("Begin未分类损坏", err)
		}
		return
	}
	defer func() {
		if err := v.Close(); err != nil {
			t.Error(err)
		}
	}()
	out, err := v.Rows(context.Background(), DefaultStateSnapshotRowsLimits())
	stateRowsCheckZero(t, out, err, ErrStateSnapshotFormat)
}

func TestStateSnapshotRowsRoundTrip(t *testing.T) {
	f := stateRowsFull(t)
	expected := stateRowsCapture(t, f.s)
	v := stateSnapshotOpen(t, f.s, DefaultStateSnapshotReadLimits())
	info, err := v.Info()
	if err != nil {
		t.Fatal(err)
	}
	out, err := v.Rows(context.Background(), DefaultStateSnapshotRowsLimits())
	if err != nil {
		t.Fatal("没有完整逻辑镜像", err)
	}
	if !reflect.DeepEqual(out.Info, info) || !reflect.DeepEqual(out.Buckets, expected) || len(out.BodyRefs) != 6 {
		t.Fatal("源行、元数据或引用不完整")
	}
	var count, size uint64
	for _, bucket := range expected {
		if len(bucket.Rows) == 0 {
			t.Fatal("真实夹具没有覆盖bucket", bucket.Name)
		}
		for _, row := range bucket.Rows {
			count++
			size += uint64(len(row.Key) + len(row.Value))
		}
	}
	if out.RowCount != count || out.LogicalBytes != size {
		t.Fatal("统计或applied重复计费", out.RowCount, count, out.LogicalBytes, size)
	}
	refs, err := v.BodyRefs()
	if err != nil || !reflect.DeepEqual(refs, out.BodyRefs) {
		t.Fatal("固定引用不一致", err)
	}
	var states []queue.TaskState
	if err := f.s.Read(func(view queue.ReadView) error {
		for _, id := range f.ids {
			task, ok := view.Task(id)
			if !ok {
				return errors.New("真实任务缺失")
			}
			states = append(states, task.State)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(states, []queue.TaskState{queue.StateAvailable, queue.StateLeased, queue.StateRetryPending, queue.StateDLQ, queue.StateCompleted, queue.StateDiscarded}) {
		t.Fatal("夹具未覆盖六种真实状态", states)
	}
	for _, ids := range [][]uint64{out.Info.Meta.ConfState.Voters, out.Info.Meta.ConfState.Learners, out.Info.Meta.ConfState.VotersOutgoing, out.Info.Meta.ConfState.LearnersNext} {
		ids[0] = 999
	}
	out.Buckets[0].Rows[0].Key[0] ^= 1
	out.Buckets[0].Rows[0].Value[0] ^= 1
	out.BodyRefs[0].Length++
	again, err := v.Rows(context.Background(), DefaultStateSnapshotRowsLimits())
	if err != nil || !reflect.DeepEqual(again.Info, info) || !reflect.DeepEqual(again.Buckets, expected) || !reflect.DeepEqual(again.BodyRefs, refs) {
		t.Fatal("输出与源事务存在别名", err)
	}
	if err := v.Close(); err != nil {
		t.Fatal(err)
	}
	closed, err := v.Rows(context.Background(), DefaultStateSnapshotRowsLimits())
	stateRowsCheckZero(t, closed, err, ErrStateSnapshotState)
}

func TestStateSnapshotRowsEmptyAndArguments(t *testing.T) {
	s, _ := stateFixture(t)
	if err := s.ApplyConfState(raftpb.Entry{Index: 2, Term: 1, Type: raftpb.EntryConfChange}, raftpb.ConfState{Voters: []uint64{1}}); err != nil {
		t.Fatal(err)
	}
	v := stateSnapshotOpen(t, s, DefaultStateSnapshotReadLimits())
	out, err := v.Rows(context.Background(), DefaultStateSnapshotRowsLimits())
	if err != nil || len(out.Buckets) != 16 || out.RowCount != 3 || len(out.BodyRefs) != 0 {
		t.Fatal("空初始化镜像遗漏空bucket", err)
	}
	for i, b := range out.Buckets {
		if b.Name != stateRowsNames()[i] || (i > 0 && len(b.Rows) != 0) {
			t.Fatal("空bucket或顺序错误", i)
		}
	}
	for _, limits := range []StateSnapshotRowsLimits{{}, {MaxRows: 1048577}, {MaxRows: -1}} {
		out, err := v.Rows(context.Background(), limits)
		stateRowsCheckZero(t, out, err, ErrStateSnapshotArgument)
	}
	out, err = v.Rows(nil, DefaultStateSnapshotRowsLimits())
	stateRowsCheckZero(t, out, err, ErrStateSnapshotArgument)
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	out, err = v.Rows(canceled, DefaultStateSnapshotRowsLimits())
	stateRowsCheckZero(t, out, err, context.Canceled)
	var nilView *StateSnapshotRead
	out, err = nilView.Rows(context.Background(), DefaultStateSnapshotRowsLimits())
	stateRowsCheckZero(t, out, err, ErrStateSnapshotArgument)
	pre, err := OpenFreshState(filepath.Join(t.TempDir(), "pre.db"), validIdentity(), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := pre.Close(); err != nil {
			t.Error(err)
		}
	})
	preView := stateSnapshotOpen(t, pre, DefaultStateSnapshotReadLimits())
	out, err = preView.Rows(context.Background(), DefaultStateSnapshotRowsLimits())
	stateRowsCheckZero(t, out, err, ErrStateSnapshotState)
	if _, err := preView.Info(); err != nil {
		t.Fatal("改变了旧pre-Genesis Info合同", err)
	}
}

func TestStateSnapshotRowsArchivedAndPrunedAudit(t *testing.T) {
	f := stateRowsFull(t)
	cmd := queue.Command{Kind: queue.CmdPruneAuditRecords, QueueUID: f.s.identity.Scope.QueueUID, PartitionUID: f.s.identity.Scope.PartitionUID, Prune: &queue.PruneInput{Through: 2}}
	f.apply(t, cmd, queue.CodeApplied)
	if err := f.s.db.Update(func(tx *bbolt.Tx) error {
		view := newTxView(tx, f.s.identity)
		q := view.Queue()
		if view.err != nil {
			return view.err
		}
		q.OwnerState, q.Fence.Mode = queue.OwnerArchived, queue.ModeDeleted
		return statePut(tx, BucketMeta, metaKeyQueue, q)
	}); err != nil {
		t.Fatal(err)
	}
	v := stateSnapshotOpen(t, f.s, DefaultStateSnapshotReadLimits())
	out, err := v.Rows(context.Background(), DefaultStateSnapshotRowsLimits())
	if err != nil || len(out.BodyRefs) != 6 {
		t.Fatal("归档或独立audit prune被错误拒绝", err)
	}
	if err := v.Close(); err != nil {
		t.Fatal(err)
	}
	if err := f.s.db.Update(func(tx *bbolt.Tx) error {
		key, err := keyEntry(f.ids[1])
		if err != nil {
			return err
		}
		return tx.Bucket([]byte(BucketRenew)).Delete(key)
	}); err != nil {
		t.Fatal(err)
	}
	stateRowsReject(t, f.s)
}

func TestStateSnapshotRowsSchemaAndEveryBucket(t *testing.T) {
	for _, name := range stateRowsNames() {
		t.Run("canonical/"+name, func(t *testing.T) {
			f := stateRowsFull(t)
			if err := f.s.db.Update(func(tx *bbolt.Tx) error {
				b := tx.Bucket([]byte(name))
				k, v := b.Cursor().First()
				if k == nil {
					return errors.New("夹具bucket空")
				}
				return b.Put(bytes.Clone(k), append(bytes.Clone(v), '\n'))
			}); err != nil {
				t.Fatal(err)
			}
			stateRowsReject(t, f.s)
		})
	}
	for _, tc := range []struct {
		name   string
		mutate func(*bbolt.Tx) error
	}{
		{"unknown", func(tx *bbolt.Tx) error { _, err := tx.CreateBucket([]byte("unknown")); return err }},
		{"missing", func(tx *bbolt.Tx) error { return tx.DeleteBucket([]byte(BucketRetry)) }},
		{"nested", func(tx *bbolt.Tx) error {
			_, err := tx.Bucket([]byte(BucketTasks)).CreateBucket([]byte("nested"))
			return err
		}},
		{"sequence", func(tx *bbolt.Tx) error { return tx.Bucket([]byte(BucketAudit)).SetSequence(1) }},
		{"unknown_meta", func(tx *bbolt.Tx) error { return tx.Bucket([]byte(BucketMeta)).Put([]byte("unknown"), []byte("bad")) }},
		{"missing_queue", func(tx *bbolt.Tx) error { return tx.Bucket([]byte(BucketMeta)).Delete(metaKeyQueue) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := stateRowsFull(t)
			if err := f.s.db.Update(tc.mutate); err != nil {
				t.Fatal(err)
			}
			stateRowsReject(t, f.s)
		})
	}
}

func TestStateSnapshotRowsBidirectionalAndSources(t *testing.T) {
	for _, name := range []string{BucketReady, BucketLeased, BucketRetry, BucketMessage, BucketRenew, BucketCompletion, BucketDisposition, BucketTerminal, BucketAudit, BucketAdminActions, BucketActionSequence, BucketBodyRefs, BucketServiceFences, BucketServiceCapabilities} {
		for _, mode := range []string{"missing", "extra"} {
			t.Run(mode+"/"+name, func(t *testing.T) {
				f := stateRowsFull(t)
				if err := f.s.db.Update(func(tx *bbolt.Tx) error {
					b := tx.Bucket([]byte(name))
					k, v := b.Cursor().First()
					if k == nil {
						return errors.New("夹具bucket空")
					}
					if mode == "missing" {
						return b.Delete(bytes.Clone(k))
					}
					extra := append(bytes.Clone(k), 0)
					return b.Put(extra, bytes.Clone(v))
				}); err != nil {
					t.Fatal(err)
				}
				stateRowsReject(t, f.s)
			})
		}
	}
	for _, mode := range []string{"body_overflow", "receipt_future", "fence_future", "prune_future", "ready_future"} {
		t.Run(mode, func(t *testing.T) {
			f := stateRowsFull(t)
			if err := f.s.db.Update(func(tx *bbolt.Tx) error {
				view := newTxView(tx, f.s.identity)
				switch mode {
				case "body_overflow":
					key, err := keyEntry(f.ids[0])
					if err != nil {
						return err
					}
					ref, err := decodeRow[BodyRef](tx.Bucket([]byte(BucketBodyRefs)).Get(key))
					if err != nil {
						return err
					}
					ref.Offset = math.MaxUint64
					return statePut(tx, BucketBodyRefs, key, ref)
				case "receipt_future":
					key, err := keyEntry(f.ids[1])
					if err != nil {
						return err
					}
					r, err := decodeRow[queue.RenewReceipt](tx.Bucket([]byte(BucketRenew)).Get(key))
					if err != nil {
						return err
					}
					r.FirstResult.AppliedPosition.Index = f.index + 1
					return statePut(tx, BucketRenew, key, r)
				case "fence_future":
					q := view.Queue()
					q.Fence.Position.Index = f.index + 1
					return statePut(tx, BucketMeta, metaKeyQueue, q)
				case "prune_future":
					r := view.Retention()
					r.Audit.PrunedThrough = 1
					r.Audit.PrunedAt = queue.Position{Index: f.index + 1}
					return statePut(tx, BucketMeta, metaKeyRetention, r)
				case "ready_future":
					task, ok := view.Task(f.ids[0])
					if !ok || view.err != nil {
						return errors.Join(view.err, errors.New("任务缺失"))
					}
					old, err := taskIndexKeys(task)
					if err != nil {
						return err
					}
					if err := tx.Bucket([]byte(BucketReady)).Delete(old[BucketReady]); err != nil {
						return err
					}
					task.ReadySequence.Index = f.index + 1
					next, err := taskIndexKeys(task)
					if err != nil {
						return err
					}
					if err := statePut(tx, BucketReady, next[BucketReady], task.ID); err != nil {
						return err
					}
					key, err := keyEntry(task.ID)
					if err != nil {
						return err
					}
					return statePut(tx, BucketTasks, key, task)
				}
				return errors.New("未知损坏夹具")
			}); err != nil {
				t.Fatal(err)
			}
			stateRowsReject(t, f.s)
		})
	}
}

func TestStateSnapshotRowsDenseStreamsAndUintBoundary(t *testing.T) {
	for _, kind := range []queue.RetentionKind{queue.RetentionTerminal, queue.RetentionAudit, queue.RetentionAction} {
		t.Run(string(kind), func(t *testing.T) {
			f := stateRowsFull(t)
			if err := f.s.db.Update(func(tx *bbolt.Tx) error {
				view := newTxView(tx, f.s.identity)
				r := view.Retention()
				if view.err != nil {
					return view.err
				}
				switch kind {
				case queue.RetentionTerminal:
					r.Terminal.LastSequence++
				case queue.RetentionAudit:
					r.Audit.LastSequence++
				case queue.RetentionAction:
					r.Action.LastSequence++
				}
				return statePut(tx, BucketMeta, metaKeyRetention, r)
			}); err != nil {
				t.Fatal(err)
			}
			stateRowsReject(t, f.s)
		})
	}
	// 合法空保留区间的uint64边界夹具，不能触发溢出或按序号逐个循环。
	s, _ := stateFixture(t)
	if err := s.ApplyConfState(raftpb.Entry{Index: 2, Term: 1, Type: raftpb.EntryConfChange}, raftpb.ConfState{Voters: []uint64{1}}); err != nil {
		t.Fatal(err)
	}
	if err := s.db.Update(func(tx *bbolt.Tx) error {
		stream := queue.StreamState{LastSequence: queue.RetentionSequence(math.MaxUint64), PrunedThrough: queue.RetentionSequence(math.MaxUint64), PrunedAt: queue.Position{Index: 1}}
		r := queue.RetentionState{OwnerGroupUID: s.identity.Scope.OwnerGroupUID, Terminal: stream, Audit: stream, Action: stream}
		return statePut(tx, BucketMeta, metaKeyRetention, r)
	}); err != nil {
		t.Fatal(err)
	}
	v := stateSnapshotOpen(t, s, DefaultStateSnapshotReadLimits())
	out, err := v.Rows(context.Background(), DefaultStateSnapshotRowsLimits())
	if err != nil || out.RowCount != 3 {
		t.Fatal("uint64空区间被错误拒绝", err)
	}
}

func TestStateSnapshotRowsBudgets(t *testing.T) {
	f := stateRowsFull(t)
	expected := stateRowsCapture(t, f.s)
	var count, scan, maxRow uint64
	for _, b := range expected {
		for _, row := range b.Rows {
			n := uint64(len(row.Key) + len(row.Value))
			scan += n
			count++
			if n > maxRow {
				maxRow = n
			}
		}
	}
	for _, tc := range []struct {
		name string
		read StateSnapshotReadLimits
		rows StateSnapshotRowsLimits
		pass bool
	}{
		{"exact", StateSnapshotReadLimits{MaxReferences: 6, MaxRowBytes: int(maxRow), MaxScanBytes: scan}, StateSnapshotRowsLimits{MaxRows: int(count)}, true},
		{"row_count", DefaultStateSnapshotReadLimits(), StateSnapshotRowsLimits{MaxRows: int(count) - 1}, false},
		{"refs", StateSnapshotReadLimits{MaxReferences: 5, MaxRowBytes: 1 << 20, MaxScanBytes: 64 << 20}, DefaultStateSnapshotRowsLimits(), false},
		{"scan", StateSnapshotReadLimits{MaxReferences: 6, MaxRowBytes: int(maxRow), MaxScanBytes: scan - 1}, DefaultStateSnapshotRowsLimits(), false},
		{"single", StateSnapshotReadLimits{MaxReferences: 6, MaxRowBytes: int(maxRow) - 1, MaxScanBytes: scan}, DefaultStateSnapshotRowsLimits(), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			v, err := f.s.BeginSnapshotRead(tc.read)
			if err != nil {
				t.Fatal("预算夹具未进入Rows", err)
			}
			defer func() {
				if err := v.Close(); err != nil {
					t.Error(err)
				}
			}()
			out, err := v.Rows(context.Background(), tc.rows)
			if tc.pass {
				if err != nil || out.LogicalBytes != scan || out.RowCount != count {
					t.Fatal("精确预算被重复计费", err)
				}
				again, err := v.Rows(context.Background(), tc.rows)
				if err != nil || !reflect.DeepEqual(out, again) {
					t.Fatal("预算错误累计到句柄生命期", err)
				}
			} else {
				stateRowsCheckZero(t, out, err, ErrStateSnapshotLimit)
				if errors.Is(err, ErrStateSnapshotFormat) {
					t.Fatal("正常预算被分类为损坏", err)
				}
				if _, err := v.Info(); err != nil {
					t.Fatal("预算拒绝改变句柄健康", err)
				}
			}
		})
	}
	// 巨大非法JSON先由字节预算拒绝，证明不是先解码成Format再检查大小。
	if err := f.s.db.Update(func(tx *bbolt.Tx) error {
		return tx.Bucket([]byte(BucketAudit)).Put([]byte("bad"), bytes.Repeat([]byte{'x'}, 1<<20))
	}); err != nil {
		t.Fatal(err)
	}
	v := stateSnapshotOpen(t, f.s, DefaultStateSnapshotReadLimits())
	out, err := v.Rows(context.Background(), DefaultStateSnapshotRowsLimits())
	stateRowsCheckZero(t, out, err, ErrStateSnapshotLimit)
	if errors.Is(err, ErrStateSnapshotFormat) {
		t.Fatal("在预算前解码", err)
	}
}

func TestStateSnapshotRowsCloseWaits(t *testing.T) {
	f := stateRowsFull(t)
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	var rollbacks atomic.Int32
	f.s.snapshotOps.beforeRows = func() { close(entered); <-release }
	f.s.snapshotOps.rollback = func(tx *bbolt.Tx) error { rollbacks.Add(1); return tx.Rollback() }
	v := stateSnapshotOpen(t, f.s, DefaultStateSnapshotReadLimits())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	type answer struct {
		out StateSnapshotRows
		err error
	}
	scans := make(chan answer, 1)
	go func() { out, err := v.Rows(ctx, DefaultStateSnapshotRowsLimits()); scans <- answer{out, err} }()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("真实扫描未开始")
	}
	closes := make(chan error, 1)
	go func() { closes <- v.Close() }()
	stateSnapshotNotReady(t, closes)
	if rollbacks.Load() != 0 {
		t.Fatal("扫描未退出就Rollback")
	}
	cancel()
	unblock()
	got := stateSnapshotRecv(t, scans)
	stateRowsCheckZero(t, got.out, got.err, context.Canceled)
	if err := stateSnapshotRecv(t, closes); err != nil || rollbacks.Load() != 1 {
		t.Fatal("关闭未恰好Rollback一次", err, rollbacks.Load())
	}
	if err := v.Close(); err != nil || rollbacks.Load() != 1 {
		t.Fatal("重复关闭不稳定", err)
	}
}
