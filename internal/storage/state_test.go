package storage

import (
	"bytes"
	"errors"
	"github.com/dong123444/RivetMQ/internal/dataquery"
	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/queue"
	"go.etcd.io/bbolt"
	"go.etcd.io/raft/v3/raftpb"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
)

func committedViewForTest(t *testing.T, s *StateStore) (StateMeta, dataquery.PartitionCounts, error) {
	t.Helper()
	reader, ok := any(s).(interface {
		CommittedView() (StateMeta, dataquery.PartitionCounts, error)
	})
	if !ok {
		return StateMeta{}, dataquery.PartitionCounts{}, errors.New("提交事实接口尚未实现")
	}
	return reader.CommittedView()
}

func assertCommittedViewMatchesNative(t *testing.T, s *StateStore) {
	t.Helper()
	m, c, err := s.CommittedView()
	if err != nil {
		t.Fatal(err)
	}
	native, err := s.Meta()
	if err != nil {
		t.Fatal(err)
	}
	var counts dataquery.PartitionCounts
	if err := s.VisitTasks(func(task queue.TaskRecord, _ BodyRef) error {
		switch task.State {
		case queue.StateAvailable:
			counts.Available++
		case queue.StateLeased:
			counts.Leased++
		case queue.StateRetryPending:
			counts.RetryPending++
		case queue.StateDLQ:
			counts.DLQ++
		case queue.StateCompleted:
			counts.Completed++
		case queue.StateDiscarded:
			counts.Discarded++
		default:
			return errors.New("未知任务")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(m, native) || c != counts {
		t.Fatal("提交事实与原生重计不一致", m, native, c, counts)
	}
	q := dataquery.Query{Kind: dataquery.KindPartitionStatus, Consistency: dataquery.ConsistencyLinearizable}
	meta, queueState, status, err := s.ReadCommittedPartitionStatus()
	if err != nil {
		t.Fatal(err)
	}
	wantMeta, wantQueue, wantStatus, err := s.QueryData(q)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(meta, wantMeta) || queueState != wantQueue || !reflect.DeepEqual(status, wantStatus) {
		t.Fatalf("提交状态与同位点事务不一致: index=%d/%d queue=%+v/%+v status=%+v/%+v", meta.AppliedIndex, wantMeta.AppliedIndex, queueState, wantQueue, status, wantStatus)
	}
}

func TestCommittedViewRollbackAndUnknown(t *testing.T) {
	for _, mode := range []string{"rollback", "unknown", "committed_error"} {
		t.Run(mode, func(t *testing.T) {
			stores := liveStoresFixture(t, DefaultBodyCatalogLimits())
			s := stores.State
			failure := errors.New("受控事务错误")
			if mode == "rollback" {
				s.hook = func(p Point) error {
					if p == BeforeDBCommit {
						return failure
					}
					return nil
				}
			} else {
				s.liveRoots.mu.Lock()
				s.liveRoots.update = func(db *bbolt.DB, fn func(*bbolt.Tx) error) error {
					if mode == "unknown" {
						return failure
					}
					if err := db.Update(fn); err != nil {
						return err
					}
					return failure
				}
				s.liveRoots.mu.Unlock()
			}
			err := s.ApplyNoop(raftpb.Entry{Index: 2, Term: 1})
			if !errors.Is(err, failure) {
				t.Fatal(err)
			}
			meta, counts, err := s.CommittedView()
			if mode == "unknown" {
				if !errors.Is(err, ErrCommittedViewUnavailable) {
					t.Fatal("不明提交仍猜测有效事实", err)
				}
				return
			}
			want := uint64(1)
			if mode == "committed_error" {
				want = 2
			}
			if err != nil || meta.AppliedIndex != want || counts != (dataquery.PartitionCounts{}) {
				t.Fatal(meta, counts, err)
			}
		})
	}
}

func TestCommittedViewRebuildAndCopies(t *testing.T) {
	s, b := stateFixture(t)
	stateApply(t, s, b, 2, statePublish())
	if err := s.ApplyConfState(raftpb.Entry{Index: 3, Term: 1, Type: raftpb.EntryConfChangeV2}, raftpb.ConfState{Voters: []uint64{1, 2, 3}, Learners: []uint64{4}}); err != nil {
		t.Fatal(err)
	}
	s.committedView.Store(nil)
	if _, _, err := s.CommittedView(); !errors.Is(err, ErrCommittedViewUnavailable) {
		t.Fatal(err)
	}
	if err := s.RebuildCommittedView(); err != nil {
		t.Fatal(err)
	}
	assertCommittedViewMatchesNative(t, s)
	m, _, _ := s.CommittedView()
	if len(m.ConfState.Voters) > 0 {
		m.ConfState.Voters[0] = 99
	}
	assertCommittedViewMatchesNative(t, s)
	key, _ := keyEntry(queue.EntryID{PartitionUID: s.identity.Scope.PartitionUID, Position: queue.Position{Index: 99}})
	if err := s.db.Update(func(tx *bbolt.Tx) error { return tx.Bucket([]byte(BucketTasks)).Put(key, []byte("invalid")) }); err != nil {
		t.Fatal(err)
	}
	if err := s.RebuildCommittedView(); err == nil {
		t.Fatal("坏任务未拒绝")
	}
	if _, _, err := s.CommittedView(); err == nil {
		t.Fatal("重建失败仍公布旧事实")
	}
}

func TestCommittedViewOverflowAndUninitialized(t *testing.T) {
	s := &StateStore{}
	if _, _, err := s.CommittedView(); !errors.Is(err, ErrCommittedViewUnavailable) {
		t.Fatal(err)
	}
	c := dataquery.PartitionCounts{Available: ^uint64(0)}
	if err := adjustCommittedCount(&c, queue.StateAvailable, true); err == nil {
		t.Fatal("上溢未拒绝")
	}
	c = dataquery.PartitionCounts{}
	if err := adjustCommittedCount(&c, queue.StateLeased, false); err == nil {
		t.Fatal("下溢未拒绝")
	}
	c = dataquery.PartitionCounts{Completed: ^uint64(0), Discarded: 1}
	if err := adjustCommittedCount(&c, queue.StateAvailable, true); err == nil {
		t.Fatal("终态和溢出未拒绝")
	}
}

func TestCommittedViewRebuildClosedDBIsIO(t *testing.T) {
	s, _ := stateFixture(t)
	if err := s.db.Close(); err != nil {
		t.Fatal(err)
	}
	var fault *Fault
	if err := s.RebuildCommittedView(); !errors.As(err, &fault) || fault.Code != FaultIO {
		t.Fatal("数据库不可读被误报损坏", err)
	}
}

func TestCommittedViewSerializesAfterCommit(t *testing.T) {
	s, b := stateFixture(t)
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	var calls int
	s.hook = func(p Point) error {
		if p == AfterDBCommit {
			calls++
			if calls == 1 {
				close(entered)
				<-release
			}
		}
		return nil
	}
	first, second := make(chan error, 1), make(chan error, 1)
	go func() {
		_, err := applyKernelCommand(s, raftpb.Entry{Index: 2, Term: 1}, statePublish(), b)
		first <- err
	}()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("未到提交后边界")
	}
	go func() { second <- s.ApplyNoop(raftpb.Entry{Index: 3, Term: 1}) }()
	select {
	case err := <-second:
		t.Fatal("后继越过串行边界", err)
	case <-time.After(30 * time.Millisecond):
	}
	m, c, err := s.CommittedView()
	if err != nil || m.AppliedIndex != 2 || c.Available != 1 {
		t.Fatal(m, c, err)
	}
	unblock()
	if err := <-first; err != nil {
		t.Fatal(err)
	}
	if err := <-second; err != nil {
		t.Fatal(err)
	}
	assertCommittedViewMatchesNative(t, s)
}

func TestCommittedViewTaskTransitions(t *testing.T) {
	s, b := stateFixture(t)
	published := stateApply(t, s, b, 2, statePublish())
	assertCommittedViewMatchesNative(t, s)
	id := published.EntryID
	index := uint64(3)
	apply := func(cmd queue.Command) queue.Result {
		t.Helper()
		cmd.QueueUID, cmd.PartitionUID, cmd.EntryID = s.identity.Scope.QueueUID, s.identity.Scope.PartitionUID, id
		got := stateApply(t, s, b, index, cmd)
		index++
		assertCommittedViewMatchesNative(t, s)
		return got
	}
	lease := statePublish().Publish.Policy.LeaseDuration
	apply(queue.Command{Kind: queue.CmdClaim, Claim: &queue.ClaimInput{ExpectedReadySequence: id.Position, TokenHash: queue.TokenHash{3}, LeaseDuration: lease}})
	apply(queue.Command{Kind: queue.CmdRenew, Renew: &queue.RenewInput{TokenHash: queue.TokenHash{3}, ExpectedRevision: 1, LeaseDuration: lease}})
	apply(queue.Command{Kind: queue.CmdExpire, Expire: &queue.ExpireInput{TokenHash: queue.TokenHash{3}, ExpectedRevision: 2, RetryDelay: time.Second, NextRetryGeneration: 1}})
	ready := apply(queue.Command{Kind: queue.CmdRetryReady, RetryReady: &queue.RetryReadyInput{ExpectedRetryGeneration: 1}})
	apply(queue.Command{Kind: queue.CmdClaim, Claim: &queue.ClaimInput{ExpectedReadySequence: ready.AppliedPosition, TokenHash: queue.TokenHash{4}, LeaseDuration: lease}})
	apply(queue.Command{Kind: queue.CmdACK, ACK: &queue.ACKInput{TokenHash: queue.TokenHash{4}}})
	apply(queue.Command{Kind: queue.CmdACK, ACK: &queue.ACKInput{TokenHash: queue.TokenHash{4}}})
	if err := s.ApplyNoop(raftpb.Entry{Index: index, Term: 1}); err != nil {
		t.Fatal(err)
	}
	assertCommittedViewMatchesNative(t, s)
}

func TestCommittedViewCommitWindows(t *testing.T) {
	for _, point := range []Point{BeforeDBCommit, AfterDBCommit} {
		t.Run(string(point), func(t *testing.T) {
			s, b := stateFixture(t)
			entered, release := make(chan struct{}), make(chan struct{})
			var once sync.Once
			unblock := func() { once.Do(func() { close(release) }) }
			defer unblock()
			s.hook = func(p Point) error {
				if p == point {
					close(entered)
					<-release
				}
				return nil
			}
			done := make(chan error, 1)
			go func() {
				_, err := applyKernelCommand(s, raftpb.Entry{Index: 2, Term: 1}, statePublish(), b)
				done <- err
			}()
			select {
			case <-entered:
			case <-time.After(time.Second):
				t.Fatal("未到真实事务边界")
			}
			type result struct {
				meta   StateMeta
				counts dataquery.PartitionCounts
				err    error
			}
			read := make(chan result, 1)
			go func() { m, c, e := committedViewForTest(t, s); read <- result{m, c, e} }()
			select {
			case got := <-read:
				wantIndex, wantCount := uint64(1), uint64(0)
				if point == AfterDBCommit {
					wantIndex, wantCount = 2, 1
				}
				if got.err != nil || got.meta.AppliedIndex != wantIndex || got.counts.Available != wantCount {
					t.Fatal("提交水位与计数不符", got.meta.AppliedIndex, got.counts, got.err)
				}
			case <-time.After(100 * time.Millisecond):
				t.Fatal("getter等待提交或hook")
			}
			unblock()
			if err := <-done; err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestCommittedViewNoNativeReadAndClose(t *testing.T) {
	s, b := stateFixture(t)
	stateApply(t, s, b, 2, statePublish())
	if err := s.db.Close(); err != nil {
		t.Fatal(err)
	}
	m, c, err := committedViewForTest(t, s)
	if err != nil || m.AppliedIndex != 2 || c.Available != 1 {
		t.Fatal("getter仍依赖原生读取", err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if _, _, err := committedViewForTest(t, s); err == nil {
		t.Fatal("关闭后仍有有效事实")
	}
}

func TestStateTaskBodyReferenceUsesIndexedRead(t *testing.T) {
	s, b := stateFixture(t)
	result := stateApply(t, s, b, 2, statePublish())
	var expected BodyRef
	if err := s.VisitTasks(func(_ queue.TaskRecord, ref BodyRef) error { expected = ref; return nil }); err != nil {
		t.Fatal(err)
	}
	unrelated, err := keyEntry(queue.EntryID{PartitionUID: s.identity.Scope.PartitionUID, Position: queue.Position{Index: 1}})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.db.Update(func(tx *bbolt.Tx) error {
		return tx.Bucket([]byte(BucketTasks)).Put(unrelated, []byte("invalid-unrelated-row"))
	}); err != nil {
		t.Fatal(err)
	}
	type reader interface {
		TaskBodyReference(queue.EntryID) (BodyRef, bool, error)
	}
	var ref BodyRef
	var found bool
	if lookup, ok := any(s).(reader); ok {
		ref, found, err = lookup.TaskBodyReference(result.EntryID)
	} else {
		// 原正文路径遍历全表；不相关坏行不能影响按EntryID读取的目标。
		err = s.VisitTasks(func(task queue.TaskRecord, body BodyRef) error {
			if task.ID == result.EntryID {
				ref, found = body, true
			}
			return nil
		})
	}
	if err != nil || !found || ref != expected {
		t.Fatal("读取一个正文引用仍遍历无关任务", found, err)
	}
}

func TestStateTaskBodyReferenceBoundaries(t *testing.T) {
	for _, mode := range []string{"missing", "foreign", "oversize", "corrupt_ref", "closed"} {
		t.Run(mode, func(t *testing.T) {
			s, b := stateFixture(t)
			result := stateApply(t, s, b, 2, statePublish())
			id := result.EntryID
			key, err := keyEntry(id)
			if err != nil {
				t.Fatal(err)
			}
			switch mode {
			case "missing":
				id.Position.Index = 999
			case "foreign":
				id.PartitionUID = "foreign"
			case "oversize":
				if err := s.db.Update(func(tx *bbolt.Tx) error {
					return tx.Bucket([]byte(BucketTasks)).Put(key, bytes.Repeat([]byte{'x'}, int(dataQueryMaxRowBytes)+1))
				}); err != nil {
					t.Fatal(err)
				}
			case "corrupt_ref":
				if err := s.db.Update(func(tx *bbolt.Tx) error { return tx.Bucket([]byte(BucketBodyRefs)).Put(key, []byte("bad-ref")) }); err != nil {
					t.Fatal(err)
				}
			case "closed":
				if err := s.Close(); err != nil {
					t.Fatal(err)
				}
			}
			ref, found, err := s.TaskBodyReference(id)
			if found || ref != (BodyRef{}) {
				t.Fatal("失败边界仍返回正文引用", mode)
			}
			var fault *Fault
			switch mode {
			case "missing":
				if err != nil {
					t.Fatal(err)
				}
			case "foreign":
				if !errors.Is(err, dataquery.ErrInvalidQuery) {
					t.Fatal(err)
				}
			case "oversize":
				if !errors.Is(err, dataquery.ErrBudgetExceeded) {
					t.Fatal("超大行未先预算", err)
				}
			case "corrupt_ref":
				if !errors.As(err, &fault) || fault.Code != FaultCorrupt {
					t.Fatal(err)
				}
			case "closed":
				if !errors.As(err, &fault) || fault.Code != FaultIO {
					t.Fatal(err)
				}
			}
		})
	}
}

func TestStateGenesisAndContiguousApply(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.db")
	s, err := OpenFreshState(path, validIdentity(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if other, err := OpenFreshState(path, validIdentity(), nil); err == nil {
		_ = other.Close()
		t.Fatal("既有DB被当成全新创建")
	}
	if err = s.ApplyNoop(raftpb.Entry{Index: 1, Term: 1}); err != nil {
		t.Fatal(err)
	}
	genesis := logcodec.Genesis{Scope: validIdentity().Scope, InitialPeers: []uint64{1}}
	if err = s.ApplyGenesis(raftpb.Entry{Index: 2, Term: 1}, genesis); err != nil {
		t.Fatal(err)
	}
	if err = s.Read(func(v queue.ReadView) error {
		q := v.Queue()
		if q.Fence.Epoch != 1 || q.Fence.Position.Index != 2 || q.OwnerState != queue.OwnerActive {
			return errors.New("Genesis未在实际位置初始化")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err = s.ApplyNoop(raftpb.Entry{Index: 4, Term: 1}); err == nil {
		t.Fatal("跳过实际应用索引")
	}
	if meta, err := s.Meta(); err != nil || meta.AppliedIndex != 2 {
		t.Fatalf("失败仍推进applied: %+v %v", meta, err)
	}
	if err = s.ApplyGenesis(raftpb.Entry{Index: 3, Term: 1}, genesis); err != nil {
		t.Fatal(err)
	}
	if err = s.Read(func(v queue.ReadView) error {
		if v.Queue().Fence.Position.Index != 2 {
			return errors.New("重复Genesis重设栅栏")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestStateMissingInitializedMetadataIsCorrupt(t *testing.T) {
	for _, key := range [][]byte{metaKeyQueue, metaKeyRetention} {
		t.Run(string(key), func(t *testing.T) {
			s, _ := stateFixture(t)
			if err := s.db.Update(func(tx *bbolt.Tx) error { return tx.Bucket([]byte(BucketMeta)).Delete(key) }); err != nil {
				t.Fatal(err)
			}
			err := s.Read(func(v queue.ReadView) error {
				if bytes.Equal(key, metaKeyQueue) {
					_ = v.Queue()
				} else {
					_ = v.Retention()
				}
				return nil
			})
			var fault *Fault
			if !errors.As(err, &fault) || fault.Code != FaultCorrupt {
				t.Fatalf("必需元数据缺失被吞没: %v", err)
			}
		})
	}
}

func stateFixture(t testing.TB) (*StateStore, *BodyStore) {
	t.Helper()
	root := t.TempDir()
	id := validIdentity()
	s, err := OpenFreshState(filepath.Join(root, "state.db"), id, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	b, err := OpenBody(filepath.Join(root, "body"), id.Scope.PartitionUID, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = b.Close() })
	if err = s.ApplyGenesis(raftpb.Entry{Index: 1, Term: 1}, logcodec.Genesis{Scope: id.Scope, InitialPeers: id.InitialPeers}); err != nil {
		t.Fatal(err)
	}
	return s, b
}

// applyKernel* 仅供存储事务内核单测使用，不验证或证明执行来源权限。
func permitKernelAdmission(*bbolt.Tx, StateMeta, queue.CommandKind) (queue.ResultCode, error) {
	return queue.CodeApplied, nil
}

func applyKernelCommand(s *StateStore, entry raftpb.Entry, command queue.Command, body *BodyStore) (AppliedCommand, error) {
	return s.applyCommand(entry, command, body, permitKernelAdmission)
}

func applyKernelBatchCommand(s *StateStore, entry raftpb.Entry, command queue.BatchCommand, body *BodyStore) (AppliedBatchCommand, error) {
	return s.applyBatchCommand(entry, command, body, permitKernelAdmission)
}

func applyKernelClaimBatchCommand(s *StateStore, entry raftpb.Entry, command queue.ClaimBatchCommand, body *BodyStore) (AppliedBatchCommand, error) {
	return s.applyClaimBatchCommand(entry, command, body, permitKernelAdmission)
}

func statePublish() queue.Command {
	id := validIdentity()
	return queue.Command{Kind: queue.CmdPublish, QueueUID: id.Scope.QueueUID, PartitionUID: id.Scope.PartitionUID, Publish: &queue.PublishInput{Envelope: queue.MessageEnvelope{Metadata: queue.EnvelopeMetadata{MessageID: "相同消息ID"}, Body: []byte("完整正文")}, Policy: queue.DefaultTaskPolicy(1)}}
}

func stateApply(t *testing.T, s *StateStore, b *BodyStore, index uint64, cmd queue.Command) queue.Result {
	t.Helper()
	result, err := applyKernelCommand(s, raftpb.Entry{Index: index, Term: 1}, cmd, b)
	if err != nil {
		t.Fatal(err)
	}
	return result.Result
}

func TestStatePublishClaimACKAndPrune(t *testing.T) {
	s, b := stateFixture(t)
	first := stateApply(t, s, b, 2, statePublish())
	second := stateApply(t, s, b, 3, statePublish())
	if first.Code != queue.CodeApplied || second.Code != queue.CodeApplied || first.EntryID == second.EntryID {
		t.Fatalf("Publish身份错误: %+v %+v", first, second)
	}
	var refs []BodyRef
	if err := s.VisitTasks(func(task queue.TaskRecord, ref BodyRef) error {
		refs = append(refs, ref)
		data, err := b.Read(ref)
		if err != nil {
			return err
		}
		if !bytes.Equal(data, statePublish().Publish.Envelope.Body) {
			return errors.New("正文不完整")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(refs) != 2 || refs[0] == refs[1] {
		t.Fatal("正文引用未按entry区分")
	}
	cmd := queue.Command{Kind: queue.CmdClaim, QueueUID: s.identity.Scope.QueueUID, PartitionUID: s.identity.Scope.PartitionUID, EntryID: first.EntryID, Claim: &queue.ClaimInput{ExpectedReadySequence: first.EntryID.Position, TokenHash: queue.TokenHash{1}, LeaseDuration: statePublish().Publish.Policy.LeaseDuration}}
	if result := stateApply(t, s, b, 4, cmd); result.Code != queue.CodeApplied {
		t.Fatalf("Claim=%+v", result)
	}
	cmd.Kind = queue.CmdACK
	cmd.Claim = nil
	cmd.ACK = &queue.ACKInput{TokenHash: queue.TokenHash{1}}
	if result := stateApply(t, s, b, 5, cmd); result.Code != queue.CodeApplied {
		t.Fatalf("ACK=%+v", result)
	}
	if err := s.Read(func(v queue.ReadView) error {
		_, status, err := queue.LookupTerminal(v, 1)
		if err != nil || status != queue.LookupFound {
			return errors.Join(err, errors.New("terminal证明缺失"))
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	window, err := s.RetentionWindow(queue.RetentionTerminal, 0, 4096)
	if err != nil || len(window) != 1 || window[0].Requirement.Duration <= 0 {
		t.Fatalf("保留窗口错误: %+v %v", window, err)
	}
	cmd = queue.Command{Kind: queue.CmdPruneTerminalReceipts, QueueUID: s.identity.Scope.QueueUID, PartitionUID: s.identity.Scope.PartitionUID, Prune: &queue.PruneInput{Through: 1}}
	if result := stateApply(t, s, b, 6, cmd); result.Code != queue.CodeApplied {
		t.Fatalf("Prune=%+v", result)
	}
	if err = s.Read(func(v queue.ReadView) error {
		if _, ok := v.Task(first.EntryID); ok {
			return errors.New("终态Task没有清理")
		}
		if _, ok := v.Task(second.EntryID); !ok {
			return errors.New("Prune错误清除其他任务")
		}
		_, status, err := queue.LookupTerminal(v, 1)
		if err != nil || status != queue.LookupNotRetained {
			return errors.Join(err, errors.New("watermark不正确"))
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err = s.db.View(func(tx *bbolt.Tx) error {
		for bucket, count := range map[string]int{BucketReady: 1, BucketLeased: 0, BucketMessage: 1, BucketBodyRefs: 1} {
			if tx.Bucket([]byte(bucket)).Stats().KeyN != count {
				return errors.New("Task索引或正文引用未原子维护")
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if _, err = b.Read(refs[0]); err != nil {
		t.Fatal("逻辑清理删除了正文", err)
	}
}

func TestStateBodyAndTransactionFailureAtomic(t *testing.T) {
	for _, point := range []Point{BeforeBodyAppend, AfterBodyAppend, BeforeDBCommit, AfterDBCommit} {
		t.Run(string(point), func(t *testing.T) {
			s, b := stateFixture(t)
			failed := errors.New("测试I/O失败")
			hook := func(p Point) error {
				if p == point {
					return failed
				}
				return nil
			}
			b.hook = hook
			s.hook = hook
			if _, err := applyKernelCommand(s, raftpb.Entry{Index: 2, Term: 1}, statePublish(), b); !errors.Is(err, failed) {
				t.Fatalf("错误被吞没: %v", err)
			}
			meta, err := s.Meta()
			if err != nil {
				t.Fatal(err)
			}
			expected := uint64(1)
			if point == AfterDBCommit {
				expected = 2
			}
			if meta.AppliedIndex != expected {
				t.Fatalf("applied=%d expected=%d", meta.AppliedIndex, expected)
			}
			if err = s.Read(func(v queue.ReadView) error {
				_, ok := v.Task(queue.EntryID{PartitionUID: s.identity.Scope.PartitionUID, Position: queue.Position{Index: 2}})
				if ok != (point == AfterDBCommit) {
					return errors.New("任务可见性与真实提交不一致")
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestStateCorruptReadHasPriorityOverNotFound(t *testing.T) {
	s, b := stateFixture(t)
	result := stateApply(t, s, b, 2, statePublish())
	key, _ := keyEntry(result.EntryID)
	if err := s.db.Update(func(tx *bbolt.Tx) error { return tx.Bucket([]byte(BucketTasks)).Put(key, []byte("损坏")) }); err != nil {
		t.Fatal(err)
	}
	if err := s.Read(func(v queue.ReadView) error { _, _ = v.Task(result.EntryID); return nil }); err == nil {
		t.Fatal("callback吞没了sticky损坏")
	}
	cmd := queue.Command{Kind: queue.CmdACK, QueueUID: s.identity.Scope.QueueUID, PartitionUID: s.identity.Scope.PartitionUID, EntryID: result.EntryID, ACK: &queue.ACKInput{TokenHash: queue.TokenHash{1}}}
	if outcome, err := applyKernelCommand(s, raftpb.Entry{Index: 3, Term: 1}, cmd, b); err == nil || outcome.Result.Code != "" {
		t.Fatalf("损坏降为业务结果: %+v %v", outcome, err)
	}
	meta, err := s.Meta()
	if err != nil || meta.AppliedIndex != 2 {
		t.Fatalf("损坏仍推进索引: %+v %v", meta, err)
	}
}

func TestStateAdminRejectedActionIsAtomicAndHistorical(t *testing.T) {
	s, b := stateFixture(t)
	result := stateApply(t, s, b, 2, statePublish())
	id := result.EntryID
	cmd := queue.Command{Kind: queue.CmdDiscard, QueueUID: s.identity.Scope.QueueUID, PartitionUID: s.identity.Scope.PartitionUID, EntryID: id, Admin: &queue.AdminInput{ExpectedState: queue.StateDLQ}}
	cmd.Admin.Audit = queue.AuditContext{OwnerGroupUID: s.identity.Scope.OwnerGroupUID, ActionID: "管理动作", Principal: "测试主体", Operation: cmd.Kind, Reason: "测试拒绝", Policy: queue.AuditPolicySnapshot{PolicyVersion: 1, RetainFor: time.Hour}, Target: queue.AdminTarget{QueueUID: cmd.QueueUID, PartitionUID: cmd.PartitionUID, EntryID: id, ExpectedState: queue.StateDLQ}}
	first := stateApply(t, s, b, 3, cmd)
	if first.Code != queue.CodeInvalidState {
		t.Fatalf("非DLQ管理意外成功: %+v", first)
	}
	second := stateApply(t, s, b, 4, cmd)
	if second != first {
		t.Fatalf("首次拒绝历史改变: %+v %+v", first, second)
	}
	if err := s.Read(func(v queue.ReadView) error {
		r := v.Retention()
		if r.Audit.LastSequence != 1 || r.Action.LastSequence != 1 {
			return errors.New("历史命令重复产生审计")
		}
		_, _, err := queue.LookupAdminAction(v, "管理动作")
		return err
	}); err != nil {
		t.Fatal(err)
	}
}

func TestStateInitialGenerationRenewAndNACK(t *testing.T) {
	for _, kind := range []queue.CommandKind{queue.CmdRetryableNACK, queue.CmdPermanentNACK} {
		t.Run(string(kind), func(t *testing.T) {
			s, b := stateFixture(t)
			published := stateApply(t, s, b, 2, statePublish())
			cmd := queue.Command{Kind: queue.CmdClaim, QueueUID: s.identity.Scope.QueueUID, PartitionUID: s.identity.Scope.PartitionUID, EntryID: published.EntryID, Claim: &queue.ClaimInput{ExpectedReadySequence: published.EntryID.Position, TokenHash: queue.TokenHash{2}, LeaseDuration: statePublish().Publish.Policy.LeaseDuration}}
			if got := stateApply(t, s, b, 3, cmd); got.Code != queue.CodeApplied {
				t.Fatal(got)
			}
			cmd.Kind = queue.CmdRenew
			cmd.Claim = nil
			cmd.Renew = &queue.RenewInput{TokenHash: queue.TokenHash{2}, ExpectedRevision: 1, LeaseDuration: statePublish().Publish.Policy.LeaseDuration}
			if got := stateApply(t, s, b, 4, cmd); got.Code != queue.CodeApplied {
				t.Fatal(got)
			}
			cmd.Kind = kind
			cmd.Renew = nil
			cmd.NACK = &queue.NACKInput{TokenHash: queue.TokenHash{2}, ExpectedRevision: 2, RetryDelay: time.Second, NextRetryGeneration: 1}
			if got := stateApply(t, s, b, 5, cmd); got.Code != queue.CodeApplied {
				t.Fatal(got)
			}
			if err := s.Read(func(v queue.ReadView) error {
				if _, ok := v.RenewReceipt(published.EntryID); !ok {
					return errors.New("generation0 Renew丢失")
				}
				if _, ok := v.DispositionReceipt(published.EntryID); !ok {
					return errors.New("generation0 NACK丢失")
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestStateZeroTokenClaimWhenTerminalSequenceExhausted(t *testing.T) {
	s, b := stateFixture(t)
	published := stateApply(t, s, b, 2, statePublish())
	if err := s.db.Update(func(tx *bbolt.Tx) error {
		r := queue.RetentionState{OwnerGroupUID: s.identity.Scope.OwnerGroupUID, Terminal: queue.StreamState{LastSequence: queue.RetentionSequence(^uint64(0)), PrunedThrough: queue.RetentionSequence(^uint64(0)), PrunedAt: queue.Position{Index: 1}}}
		return statePut(tx, BucketMeta, metaKeyRetention, r)
	}); err != nil {
		t.Fatal(err)
	}
	cmd := queue.Command{Kind: queue.CmdClaim, QueueUID: s.identity.Scope.QueueUID, PartitionUID: s.identity.Scope.PartitionUID, EntryID: published.EntryID, Claim: &queue.ClaimInput{ExpectedReadySequence: published.EntryID.Position, LeaseDuration: statePublish().Publish.Policy.LeaseDuration}}
	if got := stateApply(t, s, b, 3, cmd); got.Code != queue.CodeApplied {
		t.Fatalf("校验探针错误分配terminal: %+v", got)
	}
}

func TestStateQueueMismatchRejectionAuditAndConfState(t *testing.T) {
	s, b := stateFixture(t)
	if err := s.ApplyConfState(raftpb.Entry{Index: 2, Term: 1, Type: raftpb.EntryConfChange}, raftpb.ConfState{Voters: []uint64{1, 2, 3}}); err != nil {
		t.Fatal(err)
	}
	id := queue.EntryID{PartitionUID: s.identity.Scope.PartitionUID, Position: queue.Position{Index: 8}}
	cmd := queue.Command{Kind: queue.CmdDiscard, QueueUID: "错误队列", PartitionUID: s.identity.Scope.PartitionUID, EntryID: id, Admin: &queue.AdminInput{ExpectedState: queue.StateDLQ}}
	cmd.Admin.Audit = queue.AuditContext{OwnerGroupUID: s.identity.Scope.OwnerGroupUID, ActionID: "目标不匹配", Principal: "主体", Operation: cmd.Kind, Reason: "拒绝", Policy: queue.DefaultAuditPolicy(1), Target: queue.AdminTarget{QueueUID: cmd.QueueUID, PartitionUID: cmd.PartitionUID, EntryID: id, ExpectedState: queue.StateDLQ}}
	if got := stateApply(t, s, b, 3, cmd); got.Code != queue.CodeQueueIDMismatch {
		t.Fatal(got)
	}
	if err := s.Read(func(v queue.ReadView) error {
		_, status, err := queue.LookupAudit(v, 1)
		if status != queue.LookupFound {
			return errors.New("拒绝审计未保存")
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	meta, err := s.Meta()
	if err != nil || meta.AppliedIndex != 3 || len(meta.ConfState.Voters) != 3 {
		t.Fatalf("业务提交丢配置事实: %+v %v", meta, err)
	}
}

func TestStateBeforeCommitRollback(t *testing.T) {
	failed := errors.New("测试事务失败")
	s, err := OpenFreshState(filepath.Join(t.TempDir(), "state.db"), validIdentity(), func(p Point) error {
		if p == BeforeDBCommit {
			return failed
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err = s.ApplyNoop(raftpb.Entry{Index: 1, Term: 1}); !errors.Is(err, failed) {
		t.Fatalf("未返回提交前错误: %v", err)
	}
	meta, err := s.Meta()
	if err != nil || meta.AppliedIndex != 0 {
		t.Fatalf("回滚仍留下applied: %+v %v", meta, err)
	}
}

func TestStateRedriveDiscardAndIndependentPruneStreams(t *testing.T) {
	applyCheckedState := func(t *testing.T, s *StateStore, b *BodyStore, index uint64, cmd queue.Command) queue.Result {
		t.Helper()
		got := stateApply(t, s, b, index, cmd)
		assertCommittedViewMatchesNative(t, s)
		return got
	}

	s, b := stateFixture(t)
	id := applyCheckedState(t, s, b, 2, statePublish()).EntryID
	base := queue.Command{QueueUID: s.identity.Scope.QueueUID, PartitionUID: s.identity.Scope.PartitionUID, EntryID: id}
	claim := base
	claim.Kind = queue.CmdClaim
	claim.Claim = &queue.ClaimInput{ExpectedReadySequence: id.Position, TokenHash: queue.TokenHash{3}, LeaseDuration: statePublish().Publish.Policy.LeaseDuration}
	if r := applyCheckedState(t, s, b, 3, claim); r.Code != queue.CodeApplied {
		t.Fatal(r)
	}
	nack := base
	nack.Kind = queue.CmdPermanentNACK
	nack.NACK = &queue.NACKInput{TokenHash: queue.TokenHash{3}, ExpectedRevision: 1}
	if r := applyCheckedState(t, s, b, 4, nack); r.Code != queue.CodeApplied {
		t.Fatal(r)
	}
	var original BodyRef
	if err := s.VisitTasks(func(_ queue.TaskRecord, ref BodyRef) error { original = ref; return nil }); err != nil {
		t.Fatal(err)
	}
	admin := func(kind queue.CommandKind, action queue.ActionID, generation uint64) queue.Command {
		c := base
		c.Kind, c.Generation = kind, generation
		c.Admin = &queue.AdminInput{ExpectedState: queue.StateDLQ}
		if kind != queue.CmdDiscard {
			c.Admin.NewPolicy = queue.DefaultTaskPolicy(2)
		}
		c.Admin.Audit = queue.AuditContext{OwnerGroupUID: s.identity.Scope.OwnerGroupUID, ActionID: action, Principal: "测试主体", Operation: kind, Reason: "测试处理死信", Policy: queue.DefaultAuditPolicy(1), Target: queue.AdminTarget{QueueUID: c.QueueUID, PartitionUID: c.PartitionUID, EntryID: id, Generation: generation, ExpectedState: queue.StateDLQ}}
		return c
	}
	redrive := admin(queue.CmdForceRedrive, "重投", 0)
	if r := applyCheckedState(t, s, b, 5, redrive); r.Code != queue.CodeApplied {
		t.Fatal(r)
	}
	if err := s.VisitTasks(func(task queue.TaskRecord, ref BodyRef) error {
		if ref != original || task.Generation != 1 || task.State != queue.StateAvailable {
			return errors.New("Redrive改变正文身份或未推进generation")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.Read(func(v queue.ReadView) error {
		if _, ok := v.DispositionReceipt(id); ok {
			return errors.New("Redrive保留了旧租约回执")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	claim.Generation = 1
	claim.Claim.ExpectedReadySequence = queue.Position{Index: 5}
	claim.Claim.TokenHash = queue.TokenHash{4}
	if r := applyCheckedState(t, s, b, 6, claim); r.Code != queue.CodeApplied {
		t.Fatal(r)
	}
	nack.Generation, nack.NACK.TokenHash = 1, queue.TokenHash{4}
	if r := applyCheckedState(t, s, b, 7, nack); r.Code != queue.CodeApplied {
		t.Fatal(r)
	}
	if r := applyCheckedState(t, s, b, 8, admin(queue.CmdDiscard, "丢弃", 1)); r.Code != queue.CodeApplied {
		t.Fatal(r)
	}
	prune := base
	prune.EntryID = queue.EntryID{}
	prune.Kind, prune.Prune = queue.CmdPruneAuditRecords, &queue.PruneInput{Through: 2}
	if r := applyCheckedState(t, s, b, 9, prune); r.Code != queue.CodeApplied {
		t.Fatal(r)
	}
	if err := s.Read(func(v queue.ReadView) error {
		_, status, err := queue.LookupAudit(v, 1)
		if err != nil || status != queue.LookupNotRetained {
			return errors.Join(err, errors.New("Audit watermark错误"))
		}
		_, status, err = queue.LookupAdminAction(v, "重投")
		if err != nil || status != queue.LookupFound {
			return errors.Join(err, errors.New("Audit清理影响独立action"))
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	// 用测试夹具注入已归档组。
	if err := s.db.Update(func(tx *bbolt.Tx) error {
		v := newTxView(tx, s.identity)
		q := v.Queue()
		if v.err != nil {
			return v.err
		}
		q.OwnerState, q.Fence.Mode = queue.OwnerArchived, queue.ModeDeleted
		return statePut(tx, BucketMeta, metaKeyQueue, q)
	}); err != nil {
		t.Fatal(err)
	}
	// 夹具直接写入数据库，按恢复路径重建提交视图后再继续应用。
	if err := s.RebuildCommittedView(); err != nil {
		t.Fatal(err)
	}
	prune.Kind = queue.CmdPruneAdminActions
	if r := applyCheckedState(t, s, b, 10, prune); r.Code != queue.CodeApplied {
		t.Fatal(r)
	}
	prune.Kind, prune.Prune.Through = queue.CmdPruneTerminalReceipts, 1
	if r := applyCheckedState(t, s, b, 11, prune); r.Code != queue.CodeApplied {
		t.Fatal(r)
	}
	if err := s.db.View(func(tx *bbolt.Tx) error {
		for _, name := range []string{BucketTasks, BucketBodyRefs, BucketMessage, BucketReady, BucketLeased, BucketRetry, BucketDisposition, BucketAdminActions, BucketActionSequence, BucketAudit, BucketTerminal} {
			if tx.Bucket([]byte(name)).Stats().KeyN != 0 {
				return errors.New("清理残留索引: " + name)
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if body, err := b.Read(original); err != nil || !bytes.Equal(body, statePublish().Publish.Envelope.Body) {
		t.Fatalf("逻辑清理破坏物理正文: %q %v", body, err)
	}
}

func TestStateClaimReleaseBoundsTaskBeforeDecode(t *testing.T) {
	state, body := stateFixture(t)
	id := stateApply(t, state, body, 2, statePublish()).EntryID
	key, _ := keyEntry(id)
	if err := state.db.Update(func(tx *bbolt.Tx) error {
		return tx.Bucket([]byte(BucketTasks)).Put(key, bytes.Repeat([]byte("x"), int(claimCandidateMaxRowBytes)+1))
	}); err != nil {
		t.Fatal(err)
	}
	var err error
	if bounded, ok := any(state).(interface {
		ClaimReleaseState([]queue.Result, []queue.TokenHash) (ReplicaState, bool, error)
	}); ok {
		_, _, err = bounded.ClaimReleaseState([]queue.Result{{EntryID: id, Generation: 0, DeliveryCount: 1, LeaseRevision: 1}}, []queue.TokenHash{{3}})
	} else {
		// 重现旧释放路径：元数据有界，但任务在无行预算的ReadView中解码。
		_, err = state.ClaimState()
		if err == nil {
			err = state.Read(func(view queue.ReadView) error { view.Task(id); return nil })
		}
	}
	var budget dataquery.BudgetError
	if !errors.As(err, &budget) {
		t.Fatal("超大任务未在解码前触发行预算", err)
	}
}

func TestStateClaimReleaseChecksExactLease(t *testing.T) {
	state, body := stateFixture(t)
	id := stateApply(t, state, body, 2, statePublish()).EntryID
	claimed := stateApply(t, state, body, 3, queue.Command{Kind: queue.CmdClaim, QueueUID: state.identity.Scope.QueueUID, PartitionUID: state.identity.Scope.PartitionUID, EntryID: id, Claim: &queue.ClaimInput{ExpectedReadySequence: id.Position, TokenHash: queue.TokenHash{3}, LeaseDuration: statePublish().Publish.Policy.LeaseDuration}})
	if claimed.Code != queue.CodeApplied {
		t.Fatal(claimed)
	}
	for _, change := range []string{"current", "token", "generation", "count", "revision", "missing"} {
		t.Run(change, func(t *testing.T) {
			input, hash := claimed, queue.TokenHash{3}
			switch change {
			case "token":
				hash = queue.TokenHash{4}
			case "generation":
				input.Generation++
			case "count":
				input.DeliveryCount++
			case "revision":
				input.LeaseRevision++
			case "missing":
				input.EntryID.Position.Index = 99
			}
			view, current, err := state.ClaimReleaseState([]queue.Result{input}, []queue.TokenHash{hash})
			if err != nil || current != (change == "current") || view.Meta.AppliedIndex != 3 {
				t.Fatal(current, view.Meta.AppliedIndex, err)
			}
		})
	}
	if _, _, err := state.ClaimReleaseState([]queue.Result{claimed}, nil); !errors.Is(err, dataquery.ErrInvalidQuery) {
		t.Fatal("长度错配未拒绝", err)
	}
	foreign := claimed
	foreign.EntryID.PartitionUID = "foreign"
	if _, _, err := state.ClaimReleaseState([]queue.Result{foreign}, []queue.TokenHash{{3}}); !errors.Is(err, dataquery.ErrInvalidQuery) {
		t.Fatal("跨分区未拒绝", err)
	}
	if _, _, err := state.ClaimReleaseState(make([]queue.Result, 33), make([]queue.TokenHash, 33)); !errors.Is(err, dataquery.ErrInvalidQuery) {
		t.Fatal("超量未拒绝", err)
	}
	stateApply(t, state, body, 4, queue.Command{Kind: queue.CmdACK, QueueUID: state.identity.Scope.QueueUID, PartitionUID: state.identity.Scope.PartitionUID, EntryID: id, ACK: &queue.ACKInput{TokenHash: queue.TokenHash{3}}})
	view, current, err := state.ClaimReleaseState([]queue.Result{claimed}, []queue.TokenHash{{3}})
	if err != nil || current || view.Meta.AppliedIndex != 4 {
		t.Fatal("已结算仍有效", current, err)
	}
}

func TestStateClaimReleaseBoundsCombinedTasks(t *testing.T) {
	state, body := stateFixture(t)
	var results []queue.Result
	var hashes []queue.TokenHash
	for i := 0; i < 3; i++ {
		command := statePublish()
		command.Publish.Envelope.Metadata.MessageID = string(rune('a' + i))
		command.Publish.Envelope.Metadata.CorrelationID = strings.Repeat("x", 700*1024)
		id := stateApply(t, state, body, uint64(2+i*2), command).EntryID
		claimed := stateApply(t, state, body, uint64(3+i*2), queue.Command{Kind: queue.CmdClaim, QueueUID: state.identity.Scope.QueueUID, PartitionUID: state.identity.Scope.PartitionUID, EntryID: id, Claim: &queue.ClaimInput{ExpectedReadySequence: id.Position, TokenHash: queue.TokenHash{3}, LeaseDuration: command.Publish.Policy.LeaseDuration}})
		if claimed.Code != queue.CodeApplied {
			t.Fatal(claimed.Code)
		}
		results = append(results, claimed)
		hashes = append(hashes, queue.TokenHash{3})
	}
	_, _, err := state.ClaimReleaseState(results, hashes)
	var budget dataquery.BudgetError
	if !errors.As(err, &budget) || budget.LimitBytes != claimCandidateMaxTotalBytes {
		t.Fatal("多任务未共享总预算", err)
	}
}

func TestStateAfterCommitKeepsFact(t *testing.T) {
	failed := errors.New("测试提交后错误")
	s, err := OpenFreshState(filepath.Join(t.TempDir(), "state.db"), validIdentity(), func(p Point) error {
		if p == AfterDBCommit {
			return failed
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err = s.ApplyNoop(raftpb.Entry{Index: 1, Term: 1}); !errors.Is(err, failed) {
		t.Fatalf("未返回提交后错误: %v", err)
	}
	meta, err := s.Meta()
	if err != nil || meta.AppliedIndex != 1 {
		t.Fatalf("假回滚提交事实: %+v %v", meta, err)
	}
}
