package storage

import (
	"bytes"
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

func stateSnapshotOpen(t *testing.T, s *StateStore, limits StateSnapshotReadLimits) *StateSnapshotRead {
	t.Helper()
	v, err := s.BeginSnapshotRead(limits)
	if err != nil || v == nil {
		t.Fatal("固定事务未交付", v, err)
	}
	t.Cleanup(func() { _ = v.Close() })
	return v
}
func stateSnapshotRecv[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case value := <-ch:
		return value
	case <-time.After(5 * time.Second):
		t.Fatal("等待超时")
		var zero T
		return zero
	}
}
func stateSnapshotNotReady[T any](t *testing.T, ch <-chan T) {
	t.Helper()
	select {
	case value := <-ch:
		t.Fatal("句柄退出前提前返回", value)
	case <-time.After(30 * time.Millisecond):
	}
}
func stateSnapshotWaitClosing(t *testing.T, s *StateStore) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		s.snapshotMu.Lock()
		closed := s.snapshotClosed
		s.snapshotMu.Unlock()
		if closed {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("关闭未停止新接纳")
}

// 仅在没有固定读事务时预留映射空间，避免旧视图稳定性用例因remap等待而自锁。
func stateSnapshotReserve(t *testing.T, s *StateStore) {
	t.Helper()
	if err := s.db.Update(func(tx *bbolt.Tx) error {
		b, err := tx.CreateBucket([]byte("test_reserve"))
		if err != nil {
			return err
		}
		return b.Put([]byte("padding"), bytes.Repeat([]byte{1}, 4<<20))
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.db.Update(func(tx *bbolt.Tx) error { return tx.DeleteBucket([]byte("test_reserve")) }); err != nil {
		t.Fatal(err)
	}
}

func TestStateSnapshotReadArgumentsAndEmpty(t *testing.T) {
	limits := DefaultStateSnapshotReadLimits()
	for _, s := range []*StateStore{nil, {}} {
		if v, err := s.BeginSnapshotRead(limits); v != nil || !errors.Is(err, ErrStateSnapshotArgument) {
			t.Fatal(v, err)
		}
	}
	s, err := OpenFreshState(filepath.Join(t.TempDir(), "empty.db"), validIdentity(), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	for _, invalid := range []StateSnapshotReadLimits{{}, {1<<20 + 1, 1 << 20, 64 << 20}, {1, 8<<20 + 1, 64 << 20}, {1, 1, 1<<30 + 1}} {
		if v, err := s.BeginSnapshotRead(invalid); v != nil || !errors.Is(err, ErrStateSnapshotArgument) {
			t.Fatal(v, err)
		}
	}
	v := stateSnapshotOpen(t, s, limits)
	info, err := v.Info()
	if err != nil || info.Scope != validIdentity().Scope || info.Meta.AppliedIndex != 0 || info.Meta.AppliedTerm != 0 {
		t.Fatal(info, err)
	}
	if refs, err := v.BodyRefs(); err != nil || len(refs) != 0 {
		t.Fatal(refs, err)
	}
	if err := v.Close(); err != nil || v.Close() != err {
		t.Fatal(err)
	}
	// 含slice的Info不能直接比较；关闭后的全部输出须为零。
	if info, err := v.Info(); !errors.Is(err, ErrStateSnapshotState) || !reflect.DeepEqual(info, StateSnapshotInfo{}) {
		t.Fatal(info, err)
	}
	if refs, err := v.BodyRefs(); !errors.Is(err, ErrStateSnapshotState) || refs != nil {
		t.Fatal(refs, err)
	}
	var nilView *StateSnapshotRead
	if info, err := nilView.Info(); !errors.Is(err, ErrStateSnapshotArgument) || !reflect.DeepEqual(info, StateSnapshotInfo{}) {
		t.Fatal(info, err)
	}
	if refs, err := nilView.BodyRefs(); !errors.Is(err, ErrStateSnapshotArgument) || refs != nil {
		t.Fatal(refs, err)
	}
	if err := nilView.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestStateSnapshotReadAllStatesAndCopies(t *testing.T) {
	s, b := stateFixture(t)
	conf := raftpb.ConfState{Voters: []uint64{1}, Learners: []uint64{2}, VotersOutgoing: []uint64{3, 4}, LearnersNext: []uint64{3}, AutoLeave: true}
	if err := s.ApplyConfState(raftpb.Entry{Index: 2, Term: 1, Type: raftpb.EntryConfChangeV2}, conf); err != nil {
		t.Fatal(err)
	}
	states := []queue.TaskState{queue.StateAvailable, queue.StateLeased, queue.StateRetryPending, queue.StateDLQ, queue.StateCompleted, queue.StateDiscarded}
	var expected []BodyRef
	var ids []queue.EntryID
	for i := range states {
		result := stateApply(t, s, b, uint64(i+3), statePublish())
		if result.Code != queue.CodeApplied {
			t.Fatal(result)
		}
		ids = append(ids, result.EntryID)
	}
	// 白盒只构造合法任务行；不宣称其余索引/receipt已成为完整有效快照。
	if err := s.db.Update(func(tx *bbolt.Tx) error {
		for _, id := range ids {
			key, err := keyEntry(id)
			if err != nil {
				return err
			}
			task, err := decodeRow[queue.TaskRecord](tx.Bucket([]byte(BucketTasks)).Get(key))
			if err != nil {
				return err
			}
			state := states[int(task.ID.Position.Index)-3]
			task.State = state
			if state != queue.StateAvailable {
				task.ReadySequence = queue.Position{}
				task.DeliveryCount = 1
			}
			switch state {
			case queue.StateLeased:
				task.HasActiveToken = true
				task.ActiveTokenHash = queue.TokenHash{1}
				task.LeaseRevision = 1
				task.LeaseDuration = task.Policy.LeaseDuration
			case queue.StateRetryPending:
				task.RetryGeneration = 1
			case queue.StateDLQ:
				task.DLQPosition = task.ID.Position
			case queue.StateCompleted, queue.StateDiscarded:
				task.TerminalSequence = queue.RetentionSequence(task.ID.Position.Index)
			}
			if err := task.Validate(); err != nil {
				return err
			}
			if err := statePut(tx, BucketTasks, key, task); err != nil {
				return err
			}
			ref, err := stateBodyRef(tx, task)
			if err != nil {
				return err
			}
			expected = append(expected, ref)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	v := stateSnapshotOpen(t, s, DefaultStateSnapshotReadLimits())
	info, err := v.Info()
	if err != nil || info.Scope != s.identity.Scope || info.Meta.AppliedIndex != 8 || !reflect.DeepEqual(info.Meta.ConfState, conf) {
		t.Fatal(info, err)
	}
	for _, ids := range [][]uint64{info.Meta.ConfState.Voters, info.Meta.ConfState.Learners, info.Meta.ConfState.VotersOutgoing, info.Meta.ConfState.LearnersNext} {
		ids[0] = 999
	}
	again, err := v.Info()
	if err != nil || !reflect.DeepEqual(again.Meta.ConfState, conf) {
		t.Fatal("配置slice存在别名", again, err)
	}
	actual, err := v.BodyRefs()
	if err != nil || !reflect.DeepEqual(actual, expected) || len(actual) != len(states) {
		t.Fatal(actual, err)
	}
	actual[0].Length++
	againRefs, err := v.BodyRefs()
	if err != nil || !reflect.DeepEqual(againRefs, expected) {
		t.Fatal("引用返回值存在别名", againRefs, err)
	}
}

func TestStateSnapshotReadPruneAndGrowth(t *testing.T) {
	t.Run("terminal_prune", func(t *testing.T) {
		s, b := stateFixture(t)
		published := stateApply(t, s, b, 2, statePublish())
		cmd := queue.Command{Kind: queue.CmdClaim, QueueUID: s.identity.Scope.QueueUID, PartitionUID: s.identity.Scope.PartitionUID, EntryID: published.EntryID,
			Claim: &queue.ClaimInput{ExpectedReadySequence: published.EntryID.Position, TokenHash: queue.TokenHash{1}, LeaseDuration: statePublish().Publish.Policy.LeaseDuration}}
		if result := stateApply(t, s, b, 3, cmd); result.Code != queue.CodeApplied {
			t.Fatal(result)
		}
		cmd.Kind = queue.CmdACK
		cmd.Claim = nil
		cmd.ACK = &queue.ACKInput{TokenHash: queue.TokenHash{1}}
		if result := stateApply(t, s, b, 4, cmd); result.Code != queue.CodeApplied {
			t.Fatal(result)
		}
		stateSnapshotReserve(t, s)
		old := stateSnapshotOpen(t, s, DefaultStateSnapshotReadLimits())
		before, err := old.BodyRefs()
		if err != nil || len(before) != 1 {
			t.Fatal("ACK提前丢失正文", before, err)
		}
		cmd = queue.Command{Kind: queue.CmdPruneTerminalReceipts, QueueUID: s.identity.Scope.QueueUID, PartitionUID: s.identity.Scope.PartitionUID, Prune: &queue.PruneInput{Through: 1}}
		reply := make(chan error, 1)
		go func() {
			result, err := applyKernelCommand(s, raftpb.Entry{Index: 5, Term: 1}, cmd, b)
			if err == nil && result.Result.Code != queue.CodeApplied {
				err = errors.New("Prune未应用")
			}
			reply <- err
		}()
		if err := stateSnapshotRecv(t, reply); err != nil {
			t.Fatal(err)
		}
		fixed, err := old.BodyRefs()
		info, infoErr := old.Info()
		if err != nil || infoErr != nil || info.Meta.AppliedIndex != 4 || !reflect.DeepEqual(fixed, before) {
			t.Fatal(fixed, info, err, infoErr)
		}
		if err := old.Close(); err != nil {
			t.Fatal(err)
		}
		current := stateSnapshotOpen(t, s, DefaultStateSnapshotReadLimits())
		refs, err := current.BodyRefs()
		info, infoErr = current.Info()
		if err != nil || infoErr != nil || len(refs) != 0 || info.Meta.AppliedIndex != 5 {
			t.Fatal(refs, info, err, infoErr)
		}
	})
	t.Run("growth", func(t *testing.T) {
		s, b := stateFixture(t)
		stateApply(t, s, b, 2, statePublish())
		v := stateSnapshotOpen(t, s, DefaultStateSnapshotReadLimits())
		before, err := v.BodyRefs()
		if err != nil {
			t.Fatal(err)
		}
		entered, reply := make(chan struct{}), make(chan error, 1)
		go func() {
			reply <- s.db.Update(func(tx *bbolt.Tx) error {
				close(entered)
				b, err := tx.CreateBucket([]byte("test_growth"))
				if err != nil {
					return err
				}
				return b.Put([]byte("padding"), bytes.Repeat([]byte{2}, 12<<20))
			})
		}()
		stateSnapshotRecv(t, entered)
		fixed, err := v.BodyRefs()
		if err != nil || !reflect.DeepEqual(fixed, before) {
			t.Fatal(fixed, err)
		}
		// 不要求需要remap的writer在旧read仍开放时完成；先关读，再等写。
		if err := v.Close(); err != nil {
			t.Fatal(err)
		}
		if err := stateSnapshotRecv(t, reply); err != nil {
			t.Fatal(err)
		}
	})
}

func TestStateSnapshotReadCorruptionAndBudgets(t *testing.T) {
	t.Run("meta_capture", func(t *testing.T) {
		for _, mode := range []string{"missing_bucket", "missing_row", "nested", "noncanonical", "invalid_applied", "row_before_decode", "conf_exact", "conf_limit"} {
			t.Run(mode, func(t *testing.T) {
				s, _ := stateFixture(t)
				limits := DefaultStateSnapshotReadLimits()
				want := ErrStateSnapshotFormat
				var expected StateMeta
				if mode == "row_before_decode" {
					limits.MaxRowBytes = 1 << 16
					want = ErrStateSnapshotLimit
				}
				if mode == "conf_limit" {
					want = ErrStateSnapshotLimit
				}
				if err := s.db.Update(func(tx *bbolt.Tx) error {
					metaBucket := tx.Bucket([]byte(BucketMeta))
					meta, err := stateMeta(tx)
					if err != nil {
						return err
					}
					switch mode {
					case "missing_bucket":
						return tx.DeleteBucket([]byte(BucketMeta))
					case "missing_row":
						return metaBucket.Delete(metaKeyApplied)
					case "nested":
						if err := metaBucket.Delete(metaKeyApplied); err != nil {
							return err
						}
						_, err := metaBucket.CreateBucket(metaKeyApplied)
						return err
					case "noncanonical":
						return metaBucket.Put(metaKeyApplied, append(bytes.Clone(metaBucket.Get(metaKeyApplied)), ' '))
					case "invalid_applied":
						meta.AppliedTerm = 0
					case "row_before_decode":
						return metaBucket.Put(metaKeyApplied, bytes.Repeat([]byte{'x'}, 1<<17))
					case "conf_exact", "conf_limit":
						// 四列表分别为256个成员；此处只检验累计预算和原样捕获。
						for i := uint64(1); i <= 256; i++ {
							meta.ConfState.Voters = append(meta.ConfState.Voters, i)
							meta.ConfState.Learners = append(meta.ConfState.Learners, i+512)
							meta.ConfState.VotersOutgoing = append(meta.ConfState.VotersOutgoing, i+256)
							meta.ConfState.LearnersNext = append(meta.ConfState.LearnersNext, i+256)
						}
						meta.ConfState.AutoLeave = true
						if mode == "conf_limit" {
							meta.ConfState.Learners = append(meta.ConfState.Learners, 769)
						}
					}
					expected = meta
					return statePut(tx, BucketMeta, metaKeyApplied, meta)
				}); err != nil {
					t.Fatal(err)
				}
				var rollbacks atomic.Int32
				s.snapshotOps.rollback = func(tx *bbolt.Tx) error {
					rollbacks.Add(1)
					return tx.Rollback()
				}
				v, err := s.BeginSnapshotRead(limits)
				if v != nil {
					t.Cleanup(func() { _ = v.Close() })
				}
				if mode == "conf_exact" {
					if err != nil || v == nil {
						t.Fatal("精确成员预算被拒绝", v, err)
					}
					info, err := v.Info()
					if err != nil || !reflect.DeepEqual(info.Meta, expected) {
						t.Fatal("元数据未原样捕获", info, err)
					}
					if err := v.Close(); err != nil {
						t.Fatal(err)
					}
				} else if v != nil || !errors.Is(err, want) {
					t.Fatal("元数据失败分类错误", v, err, want)
				}
				if rollbacks.Load() != 1 || s.db.Stats().OpenTxN != 0 {
					t.Fatal("元数据读取泄漏事务", rollbacks.Load(), s.db.Stats().OpenTxN)
				}
				// 纯Format/Limit不能成为物理关闭故障或拒绝新读的IO门禁。
				next, nextErr := s.BeginSnapshotRead(DefaultStateSnapshotReadLimits())
				if next != nil {
					if err := next.Close(); err != nil {
						t.Fatal(err)
					}
				}
				if errors.Is(nextErr, ErrStateSnapshotState) || errors.Is(nextErr, ErrStateSnapshotIO) || s.db.Stats().OpenTxN != 0 {
					t.Fatal("纯格式或预算错误关闭了读门禁", nextErr)
				}
				if err := s.Close(); err != nil {
					t.Fatal("纯格式或预算错误成为关闭故障", err)
				}
			})
		}
	})
	for _, mode := range []string{"missing_tasks_bucket", "missing_refs_bucket", "missing_ref", "orphan_ref", "wrong_key", "bad_row", "bad_ref", "nested", "cross_scope", "future", "oversize_length", "overflow_offset", "checksum", "ref_identity", "zero_segment", "offset_header"} {
		t.Run(mode, func(t *testing.T) {
			s, b := stateFixture(t)
			result := stateApply(t, s, b, 2, statePublish())
			key, _ := keyEntry(result.EntryID)
			if err := s.db.Update(func(tx *bbolt.Tx) error {
				tasks, refs := tx.Bucket([]byte(BucketTasks)), tx.Bucket([]byte(BucketBodyRefs))
				task, err := decodeRow[queue.TaskRecord](tasks.Get(key))
				if err != nil {
					return err
				}
				ref, err := decodeRow[BodyRef](refs.Get(key))
				if err != nil {
					return err
				}
				switch mode {
				case "missing_tasks_bucket":
					return tx.DeleteBucket([]byte(BucketTasks))
				case "missing_refs_bucket":
					return tx.DeleteBucket([]byte(BucketBodyRefs))
				case "missing_ref":
					return refs.Delete(key)
				case "orphan_ref":
					ref.EntryID.Position.Index = 9
					extra, _ := keyEntry(ref.EntryID)
					return statePut(tx, BucketBodyRefs, extra, ref)
				case "wrong_key":
					data := bytes.Clone(tasks.Get(key))
					if err := tasks.Delete(key); err != nil {
						return err
					}
					return tasks.Put([]byte("wrong"), data)
				case "bad_row":
					return tasks.Put(key, []byte("{}"))
				case "bad_ref":
					return refs.Put(key, []byte("{}"))
				case "nested":
					_, err := tasks.CreateBucket([]byte("nested"))
					return err
				case "cross_scope":
					task.QueueUID = "other"
					return statePut(tx, BucketTasks, key, task)
				case "future":
					task.ID.Position.Index = 3
					task.ReadySequence = task.ID.Position
					ref.EntryID = task.ID
					extra, _ := keyEntry(task.ID)
					if err := tasks.Delete(key); err != nil {
						return err
					}
					if err := refs.Delete(key); err != nil {
						return err
					}
					if err := statePut(tx, BucketTasks, extra, task); err != nil {
						return err
					}
					return statePut(tx, BucketBodyRefs, extra, ref)
				case "oversize_length":
					ref.Length = maxBodyBytes + 1
					task.Body.SizeBytes = ref.Length
					if err := statePut(tx, BucketTasks, key, task); err != nil {
						return err
					}
				case "overflow_offset":
					ref.Offset = math.MaxUint64
				case "checksum":
					ref.Checksum[0] ^= 1
				case "ref_identity":
					ref.EntryID.Position.Ordinal++
				case "zero_segment":
					ref.SegmentID = [16]byte{}
				case "offset_header":
					ref.Offset = bodyHeaderSize - 1
				}
				return statePut(tx, BucketBodyRefs, key, ref)
			}); err != nil {
				t.Fatal(err)
			}
			v := stateSnapshotOpen(t, s, DefaultStateSnapshotReadLimits())
			if refs, err := v.BodyRefs(); refs != nil || !errors.Is(err, ErrStateSnapshotFormat) {
				t.Fatal("坏集合被当成完整引用", refs, err)
			}
			if err := v.Close(); err != nil {
				t.Fatal(err)
			}
		})
	}
	t.Run("exact_budget", func(t *testing.T) {
		s, b := stateFixture(t)
		stateApply(t, s, b, 2, statePublish())
		stateApply(t, s, b, 3, statePublish())
		limits := DefaultStateSnapshotReadLimits()
		limits.MaxReferences = 2
		limits.MaxRowBytes = 1
		limits.MaxScanBytes = 0
		if err := s.db.View(func(tx *bbolt.Tx) error {
			add := func(key, value []byte) {
				size := len(key) + len(value)
				if size > limits.MaxRowBytes {
					limits.MaxRowBytes = size
				}
				limits.MaxScanBytes += uint64(size)
			}
			add(metaKeyApplied, tx.Bucket([]byte(BucketMeta)).Get(metaKeyApplied))
			for _, name := range []string{BucketTasks, BucketBodyRefs} {
				if err := tx.Bucket([]byte(name)).ForEach(func(key, value []byte) error { add(key, value); return nil }); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		v := stateSnapshotOpen(t, s, limits)
		if refs, err := v.BodyRefs(); err != nil || len(refs) != 2 {
			t.Fatal("精确预算被拒绝", refs, err)
		}
		if err := v.Close(); err != nil {
			t.Fatal(err)
		}
		limits.MaxScanBytes--
		v = stateSnapshotOpen(t, s, limits)
		if refs, err := v.BodyRefs(); refs != nil || !errors.Is(err, ErrStateSnapshotLimit) {
			t.Fatal("越过累计预算", refs, err)
		}
	})
	for _, mode := range []string{"count", "row_before_decode", "scan", "meta"} {
		t.Run(mode, func(t *testing.T) {
			s, b := stateFixture(t)
			stateApply(t, s, b, 2, statePublish())
			stateApply(t, s, b, 3, statePublish())
			limits := DefaultStateSnapshotReadLimits()
			switch mode {
			case "count":
				limits.MaxReferences = 1
			case "row_before_decode":
				limits.MaxRowBytes = 1 << 16
				if err := s.db.Update(func(tx *bbolt.Tx) error {
					c := tx.Bucket([]byte(BucketTasks)).Cursor()
					key, _ := c.First()
					return tx.Bucket([]byte(BucketTasks)).Put(key, bytes.Repeat([]byte{'x'}, 1<<17))
				}); err != nil {
					t.Fatal(err)
				}
			case "scan":
				if err := s.db.View(func(tx *bbolt.Tx) error {
					limits.MaxScanBytes = uint64(len(metaKeyApplied) + len(tx.Bucket([]byte(BucketMeta)).Get(metaKeyApplied)))
					return nil
				}); err != nil {
					t.Fatal(err)
				}
			case "meta":
				limits.MaxRowBytes = 1
			}
			v, err := s.BeginSnapshotRead(limits)
			if mode == "meta" {
				if v != nil || !errors.Is(err, ErrStateSnapshotLimit) {
					t.Fatal(v, err)
				}
				return
			}
			if err != nil || v == nil {
				t.Fatal(v, err)
			}
			t.Cleanup(func() { _ = v.Close() })
			if refs, err := v.BodyRefs(); refs != nil || !errors.Is(err, ErrStateSnapshotLimit) {
				t.Fatal(refs, err)
			}
			if err := v.Close(); err != nil {
				t.Fatal(err)
			}
			// 纯预算失败不关闭新视图门禁，仍可重新取得正常预算的事务。
			next := stateSnapshotOpen(t, s, DefaultStateSnapshotReadLimits())
			if mode != "row_before_decode" {
				if refs, err := next.BodyRefs(); err != nil || len(refs) != 2 {
					t.Fatal(refs, err)
				}
			}
		})
	}
}

func TestStateSnapshotReadBeginFailuresAndCapacity(t *testing.T) {
	for _, mode := range []string{"begin", "owned_begin", "nil", "limit_rollback"} {
		t.Run(mode, func(t *testing.T) {
			s, _ := stateFixture(t)
			fault, rollbackFault := errors.New("Begin故障"), errors.New("Rollback包装故障")
			var rollbacks atomic.Int32
			s.snapshotOps.begin = func(db *bbolt.DB) (*bbolt.Tx, error) {
				if mode == "begin" {
					return nil, fault
				}
				if mode == "nil" {
					return nil, nil
				}
				tx, err := db.Begin(false)
				if err != nil {
					return nil, err
				}
				if mode == "owned_begin" {
					return tx, fault
				}
				return tx, nil
			}
			s.snapshotOps.rollback = func(tx *bbolt.Tx) error {
				rollbacks.Add(1)
				return errors.Join(tx.Rollback(), rollbackFault)
			}
			limits := DefaultStateSnapshotReadLimits()
			if mode == "limit_rollback" {
				limits.MaxScanBytes = 1
			}
			v, err := s.BeginSnapshotRead(limits)
			if v != nil || !errors.Is(err, ErrStateSnapshotIO) {
				t.Fatal(v, err)
			}
			if (mode == "begin" || mode == "owned_begin") && !errors.Is(err, fault) {
				t.Fatal("Begin cause丢失", err)
			}
			if mode == "owned_begin" || mode == "limit_rollback" {
				if !errors.Is(err, rollbackFault) || rollbacks.Load() != 1 {
					t.Fatal("拥有的事务未关闭或cause丢失", err, rollbacks.Load())
				}
			} else if rollbacks.Load() != 0 {
				t.Fatal("关闭了未拥有的事务", rollbacks.Load())
			}
			if mode == "limit_rollback" && !errors.Is(err, ErrStateSnapshotLimit) {
				t.Fatal("预算cause丢失", err)
			}
			if s.db.Stats().OpenTxN != 0 {
				t.Fatal("失败泄漏只读事务")
			}
			if v, err := s.BeginSnapshotRead(DefaultStateSnapshotReadLimits()); v != nil || !errors.Is(err, ErrStateSnapshotState) {
				t.Fatal("IO之后仍接纳新固定读", v, err)
			}
			first := s.Close()
			if !errors.Is(first, ErrStateSnapshotIO) || s.Close() != first {
				t.Fatal("最终关闭未保留IO", first)
			}
			if mode == "owned_begin" && (!errors.Is(first, fault) || !errors.Is(first, rollbackFault)) {
				t.Fatal(first)
			}
			if mode == "limit_rollback" && (!errors.Is(first, ErrStateSnapshotLimit) || !errors.Is(first, rollbackFault)) {
				t.Fatal(first)
			}
		})
	}
	t.Run("inflight_begin", func(t *testing.T) {
		s, _ := stateFixture(t)
		entered, release := make(chan struct{}, stateSnapshotMaxInFlight), make(chan struct{})
		var once sync.Once
		unblock := func() { once.Do(func() { close(release) }) }
		defer unblock()
		var begins, dbCloses atomic.Int32
		s.snapshotOps.begin = func(db *bbolt.DB) (*bbolt.Tx, error) {
			begins.Add(1)
			entered <- struct{}{}
			<-release
			return db.Begin(false)
		}
		s.snapshotOps.closeDB = func(db *bbolt.DB) error { dbCloses.Add(1); return db.Close() }
		type result struct {
			view *StateSnapshotRead
			err  error
		}
		replies := make(chan result)
		abort := make(chan struct{})
		var views []*StateSnapshotRead
		defer func() {
			close(abort)
			unblock()
			for _, v := range views {
				_ = v.Close()
			}
		}()
		for i := 0; i < stateSnapshotMaxInFlight; i++ {
			go func() {
				v, err := s.BeginSnapshotRead(DefaultStateSnapshotReadLimits())
				select {
				case replies <- result{v, err}:
				case <-abort:
					if v != nil {
						_ = v.Close()
					}
				}
			}()
		}
		for i := 0; i < stateSnapshotMaxInFlight; i++ {
			stateSnapshotRecv(t, entered)
		}
		if v, err := s.BeginSnapshotRead(DefaultStateSnapshotReadLimits()); v != nil || !errors.Is(err, ErrStateSnapshotLimit) || begins.Load() != 4 {
			t.Fatal(v, err, begins.Load())
		}
		closes := []chan error{make(chan error, 1), make(chan error, 1)}
		for _, ch := range closes {
			go func(ch chan error) { ch <- s.Close() }(ch)
		}
		stateSnapshotWaitClosing(t, s)
		if v, err := s.BeginSnapshotRead(DefaultStateSnapshotReadLimits()); v != nil || !errors.Is(err, ErrStateSnapshotState) {
			t.Fatal(v, err)
		}
		for _, ch := range closes {
			stateSnapshotNotReady(t, ch)
		}
		if dbCloses.Load() != 0 {
			t.Fatal("Begin退出前关闭了DB")
		}
		unblock()
		for i := 0; i < stateSnapshotMaxInFlight; i++ {
			r := stateSnapshotRecv(t, replies)
			if r.err != nil || r.view == nil {
				t.Fatal(r)
			}
			views = append(views, r.view)
		}
		for _, ch := range closes {
			stateSnapshotNotReady(t, ch)
		}
		for _, v := range views {
			if err := v.Close(); err != nil {
				t.Fatal(err)
			}
		}
		for _, ch := range closes {
			if err := stateSnapshotRecv(t, ch); err != nil {
				t.Fatal(err)
			}
		}
		if dbCloses.Load() != 1 || s.Close() != nil {
			t.Fatal("DB关闭非恰好一次", dbCloses.Load())
		}
	})
}

func TestStateSnapshotReadScanAndRollbackCloseWait(t *testing.T) {
	for _, tc := range []struct {
		name                     string
		scan, readerFail, dbFail bool
	}{
		{name: "scan_success", scan: true}, {name: "rollback_success"}, {name: "rollback_error", readerFail: true},
		{name: "both_errors", readerFail: true, dbFail: true}, {name: "db_error", dbFail: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, b := stateFixture(t)
			stateApply(t, s, b, 2, statePublish())
			scanEntered, scanRelease := make(chan struct{}), make(chan struct{})
			rollbackEntered, rollbackRelease := make(chan struct{}), make(chan struct{})
			var scanOnce, rollbackOnce sync.Once
			unblockScan := func() { scanOnce.Do(func() { close(scanRelease) }) }
			unblockRollback := func() { rollbackOnce.Do(func() { close(rollbackRelease) }) }
			defer unblockScan()
			defer unblockRollback()
			readerFault, dbFault := errors.New("固定读关闭故障"), errors.New("数据库关闭故障")
			var rollbacks, dbCloses atomic.Int32
			if tc.scan {
				s.snapshotOps.beforeRefs = func() { close(scanEntered); <-scanRelease }
			}
			s.snapshotOps.rollback = func(tx *bbolt.Tx) error {
				rollbacks.Add(1)
				err := tx.Rollback()
				// 真实事务已经释放，但包装Close仍未回报，Store必须继续等待。
				close(rollbackEntered)
				<-rollbackRelease
				if tc.readerFail {
					return errors.Join(err, readerFault)
				}
				return err
			}
			s.snapshotOps.closeDB = func(db *bbolt.DB) error {
				dbCloses.Add(1)
				err := db.Close()
				if tc.dbFail {
					return errors.Join(err, dbFault)
				}
				return err
			}
			v := stateSnapshotOpen(t, s, DefaultStateSnapshotReadLimits())
			scanReply := make(chan error, 1)
			if tc.scan {
				go func() {
					refs, err := v.BodyRefs()
					if err == nil && len(refs) != 1 {
						err = errors.New("扫描遗漏正文")
					}
					scanReply <- err
				}()
				stateSnapshotRecv(t, scanEntered)
			}
			viewCloses := []chan error{make(chan error, 1), make(chan error, 1)}
			for _, ch := range viewCloses {
				go func(ch chan error) { ch <- v.Close() }(ch)
			}
			if tc.scan {
				for _, ch := range viewCloses {
					stateSnapshotNotReady(t, ch)
				}
				if rollbacks.Load() != 0 {
					t.Fatal("扫描未停止就Rollback")
				}
			}
			storeCloses := []chan error{make(chan error, 1), make(chan error, 1)}
			for _, ch := range storeCloses {
				go func(ch chan error) { ch <- s.Close() }(ch)
			}
			stateSnapshotWaitClosing(t, s)
			if v, err := s.BeginSnapshotRead(DefaultStateSnapshotReadLimits()); v != nil || !errors.Is(err, ErrStateSnapshotState) {
				t.Fatal(v, err)
			}
			if tc.scan {
				unblockScan()
				if err := stateSnapshotRecv(t, scanReply); err != nil {
					t.Fatal(err)
				}
			}
			stateSnapshotRecv(t, rollbackEntered)
			if s.db.Stats().OpenTxN != 0 || dbCloses.Load() != 0 {
				t.Fatal("包装退出前DB已关闭或真实事务未释放", dbCloses.Load())
			}
			for _, ch := range storeCloses {
				stateSnapshotNotReady(t, ch)
			}
			unblockRollback()
			firstView := stateSnapshotRecv(t, viewCloses[0])
			if tc.readerFail {
				if !errors.Is(firstView, ErrStateSnapshotIO) || !errors.Is(firstView, readerFault) {
					t.Fatal(firstView)
				}
			} else if firstView != nil {
				t.Fatal(firstView)
			}
			if stateSnapshotRecv(t, viewCloses[1]) != firstView || v.Close() != firstView {
				t.Fatal("view.Close结果不稳定")
			}
			firstStore := stateSnapshotRecv(t, storeCloses[0])
			if tc.readerFail && !errors.Is(firstStore, readerFault) {
				t.Fatal("读取句柄cause丢失", firstStore)
			}
			if tc.dbFail && !errors.Is(firstStore, dbFault) {
				t.Fatal("DB cause丢失", firstStore)
			}
			if (tc.readerFail || tc.dbFail) && !errors.Is(firstStore, ErrStateSnapshotIO) {
				t.Fatal(firstStore)
			}
			if !tc.readerFail && !tc.dbFail && firstStore != nil {
				t.Fatal(firstStore)
			}
			if stateSnapshotRecv(t, storeCloses[1]) != firstStore || s.Close() != firstStore || rollbacks.Load() != 1 || dbCloses.Load() != 1 {
				t.Fatal("最终关闭结果或次数不稳定", firstStore)
			}
			if next, err := s.BeginSnapshotRead(DefaultStateSnapshotReadLimits()); next != nil || !errors.Is(err, ErrStateSnapshotState) ||
				(tc.readerFail && !errors.Is(err, readerFault)) || (tc.dbFail && !errors.Is(err, dbFault)) {
				t.Fatal("关闭后cause丢失", next, err)
			}
		})
	}
}
