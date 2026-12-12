package storage

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"github.com/dong123444/RivetMQ/internal/dataquery"
	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/queue"
	"go.etcd.io/bbolt"
	"go.etcd.io/raft/v3/raftpb"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"sync/atomic"
	"time"
)

type AppliedCommand struct {
	Result  queue.Result
	Effects queue.Effects
	LateACK LateACKDisposition
}

// LateACKDisposition仅描述前态含有且token hash匹配的已过期租约凭证。
type LateACKDisposition uint8

const (
	LateACKNone LateACKDisposition = iota
	LateACKAccepted
	LateACKRejected
)

// ErrDBTransaction标记明确来自bbolt事务提交边界或事务边界钩子的失败。
var ErrDBTransaction = errors.New("数据库事务失败")

type StateMeta struct {
	Membership                queue.ReplicaMembershipRecord `json:",omitzero"`
	ServiceFences             ServiceFenceSummary
	ServiceCapabilities       ServiceCapabilitySummary
	AppliedIndex, AppliedTerm uint64
	ConfState                 raftpb.ConfState
	GenesisPosition           queue.Position
}

var ErrCommittedViewUnavailable = errors.New("提交事实不可用")

type committedStateView struct {
	meta      StateMeta
	counts    dataquery.PartitionCounts
	queue     queue.QueueState
	readyHead queue.Position
}

// CommittedView只复制最近已确认提交的同水位事实，不访问数据库或等待应用锁。
func (s *StateStore) CommittedView() (StateMeta, dataquery.PartitionCounts, error) {
	v := s.loadCommittedView()
	if v == nil {
		return StateMeta{}, dataquery.PartitionCounts{}, ErrCommittedViewUnavailable
	}
	return cloneDataQueryMeta(v.meta), v.counts, nil
}

func (s *StateStore) loadCommittedView() *committedStateView {
	if s == nil || s.viewClosed.Load() {
		return nil
	}
	v := s.committedView.Load()
	if s.viewClosed.Load() {
		return nil
	}
	return v
}

func adjustCommittedCount(c *dataquery.PartitionCounts, state queue.TaskState, add bool) error {
	var value *uint64
	switch state {
	case queue.StateAvailable:
		value = &c.Available
	case queue.StateLeased:
		value = &c.Leased
	case queue.StateRetryPending:
		value = &c.RetryPending
	case queue.StateDLQ:
		value = &c.DLQ
	case queue.StateCompleted:
		value = &c.Completed
	case queue.StateDiscarded:
		value = &c.Discarded
	default:
		return errors.New("提交事实遇到未知任务状态")
	}
	if add {
		if *value == ^uint64(0) {
			return errors.New("提交计数溢出")
		}
		*value++
	} else {
		if *value == 0 {
			return errors.New("提交计数下溢")
		}
		*value--
	}
	if c.Completed > ^uint64(0)-c.Discarded {
		return errors.New("终态计数溢出")
	}
	return nil
}

// RebuildCommittedView仅用于受控恢复/候选快照投入服务前，不在在线getter里补扫描。
func (s *StateStore) RebuildCommittedView() error {
	if s == nil {
		return ErrCommittedViewUnavailable
	}
	s.viewApplyMu.Lock()
	defer s.viewApplyMu.Unlock()
	s.committedView.Store(nil)
	if s.viewClosed.Load() || s.db == nil {
		return ErrCommittedViewUnavailable
	}
	view := &committedStateView{}
	err := s.db.View(func(tx *bbolt.Tx) (retErr error) {
		defer func() {
			if retErr != nil {
				var fault *Fault
				if !errors.As(retErr, &fault) {
					retErr = &Fault{Code: FaultCorrupt, Cause: retErr}
				}
			}
		}()

		var err error
		view.meta, err = stateMeta(tx)
		if err != nil {
			return err
		}
		v := newTxView(tx, s.identity)
		if view.meta.GenesisPosition.Index != 0 {
			view.queue = v.Queue()
			retention := v.Retention()
			if err = v.Err(); err != nil {
				return err
			}
			if view.queue.Fence.Position.Index > view.meta.AppliedIndex {
				return errors.New("重建提交事实时 Queue fence 超出应用位点")
			}
			if err = dataQueryValidateAppliedStream(view.meta, retention); err != nil {
				return err
			}
			view.readyHead, err = partitionStatusReadyHead(tx, view.meta.AppliedIndex)
			if err != nil {
				return err
			}
		}
		bucket := tx.Bucket([]byte(BucketTasks))
		if bucket == nil {
			return errors.New("提交事实缺少任务bucket")
		}
		return bucket.ForEach(func(key, raw []byte) error {
			task, err := decodeRow[queue.TaskRecord](raw)
			if err != nil {
				return err
			}
			expected, err := keyEntry(task.ID)
			if err != nil || !bytes.Equal(expected, key) {
				return errors.New("重建任务键与身份不符")
			}
			task, ok := v.Task(task.ID)
			if !ok || v.Err() != nil {
				return errors.Join(errors.New("重建任务无效"), v.Err())
			}
			if view.meta.GenesisPosition.Index == 0 {
				return errors.New("Genesis前存在任务")
			}
			if _, err := stateBodyRef(tx, task); err != nil {
				return err
			}
			return adjustCommittedCount(&view.counts, task.State, true)
		})
	})
	if err != nil {
		var fault *Fault
		if errors.As(err, &fault) {
			return err
		}
		return &Fault{Code: FaultIO, Path: s.db.Path(), Cause: err}
	}
	view.meta = cloneDataQueryMeta(view.meta)
	if s.viewClosed.Load() {
		return ErrCommittedViewUnavailable
	}
	s.committedView.Store(view)
	return nil
}

// StateStore保存派生状态；构造后仅通过原指针使用，不复制锁或关闭通道。
type StateStore struct {
	db            *bbolt.DB
	identity      Identity
	hook          Hook
	liveRoots     *liveBodyRoots
	freshFile     *os.File
	freshCloseErr error

	snapshotMu        sync.Mutex
	snapshotReaders   sync.WaitGroup
	snapshotInFlight  int
	snapshotOps       stateSnapshotReadOps
	snapshotErr       error
	snapshotClosed    bool
	snapshotCloseDone chan struct{}
	snapshotCloseErr  error
	lastTransactionNS atomic.Int64
	transactionCount  atomic.Uint64
	viewApplyMu       sync.Mutex
	committedView     atomic.Pointer[committedStateView]
	viewCandidate     *committedStateView // 仅在viewApplyMu下的应用事务中使用
	viewClosed        atomic.Bool
}

func OpenFreshState(path string, identity Identity, hook Hook) (*StateStore, error) {
	return openFreshState(path, identity, hook, false)
}

func openFreshState(path string, identity Identity, hook Hook, partial bool) (*StateStore, error) {
	if err := identity.Validate(); err != nil {
		return nil, err
	}
	if !filepath.IsAbs(path) {
		return nil, errors.New("派生DB路径必须为绝对路径")
	}
	if err := rejectReparsePath(path); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return nil, &Fault{Code: FaultIO, Path: path, Cause: err}
	}
	if err = f.Close(); err != nil {
		cause := &Fault{Code: FaultIO, Path: path, Cause: err}
		if partial {
			return &StateStore{identity: cloneIdentity(identity), hook: hook, freshFile: f, freshCloseErr: cause}, cause
		}
		return nil, cause
	}
	db, err := bbolt.Open(path, 0600, &bbolt.Options{Timeout: 2 * time.Second, NoSync: false})
	if err != nil {
		return nil, &Fault{Code: FaultIO, Path: path, Cause: err}
	}
	store := &StateStore{db: db, identity: cloneIdentity(identity), hook: hook}
	err = db.Update(func(tx *bbolt.Tx) error {
		for _, name := range []string{BucketMeta, BucketTasks, BucketReady, BucketLeased, BucketRetry, BucketMessage, BucketRenew, BucketCompletion, BucketDisposition, BucketTerminal, BucketAudit, BucketAdminActions, BucketActionSequence, BucketBodyRefs, BucketServiceFences, BucketServiceCapabilities} {
			if _, err := tx.CreateBucket([]byte(name)); err != nil {
				return err
			}
		}
		return statePut(tx, BucketMeta, metaKeyApplied, StateMeta{})
	})
	if err != nil {
		if partial {
			return store, err
		}
		return nil, errors.Join(err, db.Close())
	}
	store.committedView.Store(&committedStateView{})
	return store, nil
}
func (s *StateStore) ApplyGenesis(entry raftpb.Entry, genesis logcodec.Genesis) error {
	if s.identity.Join != nil && entry.Index != s.identity.Join.GenesisIndex {
		return &Fault{Code: FaultCorrupt, Cause: errors.New("Genesis位置不符合副本加入来源")}
	}
	if genesis.Scope != s.identity.Scope || !reflect.DeepEqual(genesis.InitialPeers, s.identity.InitialPeers) || entry.Type != raftpb.EntryNormal {
		return &Fault{Code: FaultCorrupt, Cause: errors.New("Genesis身份或条目类型不一致")}
	}
	return s.update(entry, func(tx *bbolt.Tx, meta *StateMeta) error {
		if meta.GenesisPosition.Index != 0 {
			return nil
		}
		meta.GenesisPosition = queue.Position{Index: entry.Index}
		q := queue.QueueState{QueueUID: s.identity.Scope.QueueUID, PartitionUID: s.identity.Scope.PartitionUID, OwnerGroupUID: s.identity.Scope.OwnerGroupUID, OwnerState: queue.OwnerActive, Fence: queue.QueueFence{Epoch: 1, Mode: queue.ModeActive, Position: meta.GenesisPosition}}
		if err := statePut(tx, BucketMeta, metaKeyQueue, q); err != nil {
			return err
		}
		if candidate := s.viewCandidate; candidate != nil {
			candidate.queue = q
		}
		return statePut(tx, BucketMeta, metaKeyRetention, queue.RetentionState{OwnerGroupUID: s.identity.Scope.OwnerGroupUID})
	})
}
func (s *StateStore) ApplyNoop(entry raftpb.Entry) error {
	if entry.Type != raftpb.EntryNormal || len(entry.Data) != 0 {
		return &Fault{Code: FaultCorrupt, Cause: errors.New("noop条目不是空Normal")}
	}
	return s.update(entry, func(*bbolt.Tx, *StateMeta) error { return nil })
}
func (s *StateStore) ApplyConfState(entry raftpb.Entry, state raftpb.ConfState) error {
	if entry.Type != raftpb.EntryConfChange && entry.Type != raftpb.EntryConfChangeV2 {
		return &Fault{Code: FaultCorrupt, Cause: errors.New("ConfState必须来源于实际配置条目")}
	}
	return s.update(entry, func(tx *bbolt.Tx, meta *StateMeta) error { meta.ConfState = state; return nil })
}
func (s *StateStore) ApplyCommand(entry raftpb.Entry, command queue.Command, body *BodyStore, source queue.DataExecutionSource) (AppliedCommand, error) {
	return s.applyCommand(entry, command, body, s.serviceCommandAdmission(source))
}

// applyCommand是包内事务内核；admission必须在同一事务中执行，公开入口始终提供持久授权检查。
func (s *StateStore) applyCommand(entry raftpb.Entry, command queue.Command, body *BodyStore, admission stateCommandAdmission) (AppliedCommand, error) {
	if entry.Type != raftpb.EntryNormal {
		return AppliedCommand{}, &Fault{Code: FaultCorrupt, Cause: errors.New("业务命令必须为Normal条目")}
	}
	if s.liveRoots != nil || (body != nil && body.liveRoots != nil) {
		if s.liveRoots == nil || body == nil || body.liveRoots != s.liveRoots || s.liveRoots.state != s || s.liveRoots.body != body {
			return AppliedCommand{}, ErrLiveBodyRootsArgument
		}
	}
	var output AppliedCommand
	var plan *liveBodyPlan
	err := s.updateSettled(entry, func(tx *bbolt.Tx, meta *StateMeta) error {
		if meta.GenesisPosition.Index == 0 {
			return errors.New("Genesis之前不能应用业务命令")
		}
		if err := command.Validate(); err != nil {
			return &Fault{Code: FaultCorrupt, Cause: err}
		}
		if admission == nil {
			return &Fault{Code: FaultCorrupt, Cause: errors.New("业务事务缺少接纳检查")}
		}
		code, err := admission(tx, *meta, command.Kind)
		if err != nil {
			return err
		}
		if code != queue.CodeApplied {
			output.Result = queue.Result{Code: code, EntryID: command.EntryID, Generation: command.Generation, AppliedPosition: queue.Position{Index: entry.Index}}
			return nil
		}
		view := newTxView(tx, s.identity)
		lateACKCandidate := false
		if command.Kind == queue.CmdACK && command.ACK != nil {
			before, exists := view.Task(command.EntryID)
			lateACKCandidate = exists && before.HasLateAckToken && before.LateAckTokenHash == command.ACK.TokenHash
		}
		batch, result, effects, err := queue.Reduce(view, command, queue.ApplyContext{QueueUID: s.identity.Scope.QueueUID, PartitionUID: s.identity.Scope.PartitionUID, Position: queue.Position{Index: entry.Index}})
		if view.err != nil {
			return view.err
		}
		if err != nil {
			return err
		}
		var published *BodyRef
		if command.Kind == queue.CmdPublish && result.Code == queue.CodeApplied {
			if body == nil {
				return errors.New("Publish缺少正文存储")
			}
			ref, err := body.Append(result.EntryID, command.Publish.Envelope.Body)
			if err != nil {
				return &Fault{Code: FaultIO, Cause: err}
			}
			published = &ref
		}
		if s.liveRoots != nil {
			plan, err = s.liveRoots.prepare(tx, batch, published)
			if err != nil {
				return &Fault{Code: FaultApply, Cause: err}
			}
		}
		if published != nil {
			key, err := keyEntry(result.EntryID)
			if err != nil {
				return err
			}
			if err = statePut(tx, BucketBodyRefs, key, *published); err != nil {
				return err
			}
		}
		if err = s.applyBatch(tx, batch); err != nil {
			return err
		}
		if err = s.validateBatch(tx, batch); err != nil {
			return err
		}
		output = AppliedCommand{Result: result, Effects: effects, LateACK: lateACKDisposition(lateACKCandidate, result.Code)}
		return nil
	}, func() error {
		if s.liveRoots != nil && plan != nil {
			if err := s.liveRoots.finish(plan); err != nil {
				return &Fault{Code: FaultApply, Cause: err}
			}
		}
		return nil
	})
	if err != nil {
		return AppliedCommand{}, err
	}
	return output, nil
}

func lateACKDisposition(candidate bool, code queue.ResultCode) LateACKDisposition {
	if !candidate {
		return LateACKNone
	}
	switch code {
	case queue.CodeApplied:
		return LateACKAccepted
	case queue.CodeStaleFence:
		return LateACKRejected
	default:
		return LateACKNone
	}
}
func (s *StateStore) Meta() (StateMeta, error) {
	if s.hook != nil {
		if err := s.hook("before_state_meta_read"); err != nil {
			return StateMeta{}, err
		}
	}
	var meta StateMeta
	err := s.db.View(func(tx *bbolt.Tx) error {
		var err error
		meta, err = stateMeta(tx)
		if err != nil {
			return &Fault{Code: FaultCorrupt, Cause: err}
		}
		return nil
	})
	if err != nil {
		var fault *Fault
		if errors.As(err, &fault) {
			return StateMeta{}, err
		}
		return StateMeta{}, &Fault{Code: FaultIO, Path: s.db.Path(), Cause: err}
	}
	return meta, nil
}
func (s *StateStore) Read(fn func(queue.ReadView) error) error {
	if fn == nil {
		return errors.New("读取callback不能为空")
	}
	if s.hook != nil {
		if err := s.hook("before_state_read"); err != nil {
			return err
		}
	}
	return s.db.View(func(tx *bbolt.Tx) error {
		view := newTxView(tx, s.identity)
		err := fn(view)
		if view.err != nil {
			return &Fault{Code: FaultCorrupt, Cause: view.err}
		}
		return err
	})
}

// TaskBodyReference按EntryID有界读取任务及引用，不遍历其他任务。
// 调用者仍须完成授权，并在可能并发回收的场景为返回的segment取得reader pin。
func (s *StateStore) TaskBodyReference(id queue.EntryID) (BodyRef, bool, error) {
	if err := id.Validate(); err != nil {
		return BodyRef{}, false, err
	}
	if s == nil || s.db == nil {
		return BodyRef{}, false, &Fault{Code: FaultIO, Cause: errors.New("StateStore不可用")}
	}
	if id.PartitionUID != s.identity.Scope.PartitionUID {
		return BodyRef{}, false, dataquery.ErrInvalidQuery
	}
	var ref BodyRef
	var found bool
	err := s.db.View(func(tx *bbolt.Tx) error {
		budget := newDataQueryBudget(tx)
		for _, key := range [][]byte{metaKeyApplied, metaKeyQueue} {
			raw, err := budget.row(BucketMeta, key)
			if err != nil {
				return err
			}
			if raw == nil {
				return dataQueryCorrupt(errors.New("正文引用读取缺少必需元数据"))
			}
		}
		meta, err := stateMeta(tx)
		if err != nil {
			return dataQueryCorrupt(err)
		}
		if meta.GenesisPosition.Index == 0 {
			return dataquery.ErrQueryUnavailable
		}
		view := newTxView(tx, s.identity)
		task, ok, err := dataQueryTask(tx, view, budget, id, meta)
		if err != nil || !ok {
			return err
		}
		ref, err = stateBodyRef(tx, task)
		found = err == nil
		return err
	})
	if err != nil {
		var fault *Fault
		var budget dataquery.BudgetError
		if errors.As(err, &fault) || errors.As(err, &budget) || errors.Is(err, dataquery.ErrQueryUnavailable) {
			return BodyRef{}, false, err
		}
		return BodyRef{}, false, dataQueryIO(err, s.db.Path())
	}
	return ref, found, nil
}

// ClaimReleaseState在单个有界只读事务中取得释放水位和原租约是否仍有效。
// 调用者只传令牌哈希；原始令牌与正文不进入读取工作线程。
func (s *StateStore) ClaimReleaseState(results []queue.Result, hashes []queue.TokenHash) (ReplicaState, bool, error) {
	if len(results) != len(hashes) || len(results) > claimCandidateMaxItems {
		return ReplicaState{}, false, dataquery.ErrInvalidQuery
	}
	if s == nil || s.db == nil {
		return ReplicaState{}, false, &Fault{Code: FaultIO, Cause: errors.New("StateStore不可用")}
	}
	for _, result := range results {
		if result.EntryID.Validate() != nil || result.EntryID.PartitionUID != s.identity.Scope.PartitionUID || result.DeliveryCount == 0 || result.LeaseRevision == 0 {
			return ReplicaState{}, false, dataquery.ErrInvalidQuery
		}
	}
	var state ReplicaState
	current := true
	err := s.db.View(func(tx *bbolt.Tx) error {
		var used uint64
		for _, key := range [][]byte{metaKeyApplied, metaKeyQueue} {
			raw, err := claimCandidateReadRow(tx, BucketMeta, key, &used)
			if err != nil {
				return err
			}
			if raw == nil {
				return &Fault{Code: FaultCorrupt, Cause: errors.New("领取释放缺少必需元数据")}
			}
		}
		meta, err := stateMeta(tx)
		if err != nil {
			return &Fault{Code: FaultCorrupt, Cause: err}
		}
		view := newTxView(tx, s.identity)
		q := view.Queue()
		if view.Err() != nil {
			return &Fault{Code: FaultCorrupt, Cause: view.Err()}
		}
		if meta.GenesisPosition.Index == 0 || q.QueueUID != s.identity.Scope.QueueUID || q.PartitionUID != s.identity.Scope.PartitionUID || q.OwnerGroupUID != s.identity.Scope.OwnerGroupUID || q.Fence.Position.Index > meta.AppliedIndex {
			return &Fault{Code: FaultCorrupt, Cause: errors.New("领取释放的队列身份或水位不一致")}
		}
		state = ReplicaState{Meta: meta, Queue: q}
		for i, result := range results {
			key, _ := keyEntry(result.EntryID)
			if _, err := claimCandidateReadRow(tx, BucketTasks, key, &used); err != nil {
				return err
			}
			task, ok := view.Task(result.EntryID)
			if view.Err() != nil {
				return &Fault{Code: FaultCorrupt, Cause: view.Err()}
			}
			if !ok || task.State != queue.StateLeased || !task.HasActiveToken || task.ActiveTokenHash != hashes[i] || task.Generation != result.Generation || task.DeliveryCount != result.DeliveryCount || task.LeaseRevision != result.LeaseRevision {
				current = false
				break
			}
		}
		return nil
	})
	if err != nil {
		var fault *Fault
		var budget dataquery.BudgetError
		if errors.As(err, &fault) || errors.As(err, &budget) {
			return ReplicaState{}, false, err
		}
		return ReplicaState{}, false, &Fault{Code: FaultIO, Path: s.db.Path(), Cause: err}
	}
	state.Meta = cloneDataQueryMeta(state.Meta)
	return state, current, nil
}

func (s *StateStore) VisitTasks(fn func(queue.TaskRecord, BodyRef) error) error {
	if s.hook != nil {
		if err := s.hook("before_state_task_visit"); err != nil {
			return err
		}
	}
	if fn == nil {
		return errors.New("遍历callback不能为空")
	}
	return s.db.View(func(tx *bbolt.Tx) error {
		view := newTxView(tx, s.identity)
		return tx.Bucket([]byte(BucketTasks)).ForEach(func(key, data []byte) error {
			task, err := decodeRow[queue.TaskRecord](data)
			if err != nil {
				return &Fault{Code: FaultCorrupt, Cause: err}
			}
			expected, err := keyEntry(task.ID)
			if err != nil || !bytes.Equal(expected, key) {
				return &Fault{Code: FaultCorrupt, Cause: errors.Join(err, errors.New("任务key与身份不一致"))}
			}
			task, ok := view.Task(task.ID)
			if !ok || view.err != nil {
				return &Fault{Code: FaultCorrupt, Cause: errors.Join(view.err, errors.New("任务不可读取"))}
			}
			ref, err := stateBodyRef(tx, task)
			if err != nil {
				return err
			}
			return fn(task, ref)
		})
	})
}

// RetryWindow 按条目位置倒序读取一页待重试任务。零游标从末尾开始，
// 非零游标严格排除自身，即使它已离开重试索引也不会跳过相邻记录。
func (s *StateStore) RetryWindow(before queue.EntryID, limit int) ([]queue.TimerEffect, bool, error) {
	if limit < 1 || limit > 4096 {
		return nil, false, errors.New("重试窗口限制必须为1至4096")
	}
	var upper []byte
	if before != (queue.EntryID{}) {
		key, err := keyEntry(before)
		if err != nil || before.PartitionUID != s.identity.Scope.PartitionUID {
			return nil, false, errors.New("重试窗口游标无效")
		}
		upper = key
	}
	var page []queue.TimerEffect
	var more bool
	err := s.db.View(func(tx *bbolt.Tx) error {
		index := tx.Bucket([]byte(BucketRetry))
		if index == nil {
			return &Fault{Code: FaultCorrupt, Cause: errors.New("缺少重试索引")}
		}
		view := newTxView(tx, s.identity)
		cursor := index.Cursor()
		var key, value []byte
		if upper != nil {
			key, value = cursor.Seek(upper)
			if key != nil {
				key, value = cursor.Prev()
			} else {
				key, value = cursor.Last()
			}
		} else {
			key, value = cursor.Last()
		}
		for ; key != nil && len(page) < limit; key, value = cursor.Prev() {
			id, err := decodeRow[queue.EntryID](value)
			if err != nil {
				return &Fault{Code: FaultCorrupt, Cause: err}
			}
			expected, err := keyEntry(id)
			if err != nil || !bytes.Equal(expected, key) || id.PartitionUID != s.identity.Scope.PartitionUID {
				return &Fault{Code: FaultCorrupt, Cause: errors.New("重试索引与条目身份不符")}
			}
			task, ok := view.Task(id)
			if !ok || task.State != queue.StateRetryPending || view.err != nil {
				return &Fault{Code: FaultCorrupt, Cause: errors.Join(view.err, errors.New("重试索引与任务状态不符"))}
			}
			page = append(page, queue.TimerEffect{Kind: queue.TimerStartRetry, EntryID: id, Generation: task.Generation, RetryGeneration: task.RetryGeneration, Duration: task.RetryDelay})
		}
		more = key != nil
		return nil
	})
	if err != nil {
		return nil, false, err
	}
	return page, more, nil
}

func (s *StateStore) RetentionWindow(kind queue.RetentionKind, after queue.RetentionSequence, limit uint32) ([]queue.RetentionCandidate, error) {
	if limit == 0 || limit > 4096 {
		return nil, errors.New("保留窗口限制必须为1至4096")
	}
	var output []queue.RetentionCandidate
	err := s.Read(func(view queue.ReadView) error {
		retention := view.Retention()
		if err := retention.Validate(); err != nil {
			return err
		}
		var stream queue.StreamState
		switch kind {
		case queue.RetentionTerminal:
			stream = retention.Terminal
		case queue.RetentionAudit:
			stream = retention.Audit
		case queue.RetentionAction:
			stream = retention.Action
		default:
			return errors.New("未知保留流")
		}
		if after < stream.PrunedThrough {
			after = stream.PrunedThrough
		}
		if after > stream.LastSequence {
			return errors.New("窗口起点超过保留流末尾")
		}
		for count := uint32(0); after < stream.LastSequence && count < limit; count++ {
			after++
			var pos queue.Position
			var duration time.Duration
			switch kind {
			case queue.RetentionTerminal:
				r, status, err := queue.LookupTerminal(view, after)
				if err != nil || status != queue.LookupFound {
					return errors.Join(err, errors.New("终态窗口证明缺失"))
				}
				pos = r.SourcePosition
				duration = r.RetainFor
			case queue.RetentionAudit:
				r, status, err := queue.LookupAudit(view, after)
				if err != nil || status != queue.LookupFound {
					return errors.Join(err, errors.New("审计窗口证明缺失"))
				}
				pos = r.ID.Position
				duration = r.Context.Policy.RetainFor
			case queue.RetentionAction:
				r, status, err := queue.LookupAdminActionSequence(view, after)
				if err != nil || status != queue.LookupFound {
					return errors.Join(err, errors.New("action窗口证明缺失"))
				}
				pos = r.AuditID.Position
				duration = r.RetainFor
			}
			output = append(output, queue.RetentionCandidate{Sequence: after, Requirement: queue.WaitRequirement{Key: queue.WaitKey{Kind: queue.WaitKind(kind), Sequence: after, OriginPosition: pos}, Duration: duration}})
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return output, nil
}

// Close先停止新固定读事务接纳，锁外等待已登记调用及其Rollback回报。
// 既有普通Read/Apply仍按bbolt关闭合同协调；并发/重复Close返回稳定结果。
func (s *StateStore) Close() error {
	if s == nil {
		return nil
	}
	s.viewClosed.Store(true)
	s.committedView.Store(nil)
	s.snapshotMu.Lock()
	if s.snapshotClosed {
		done := s.snapshotCloseDone
		s.snapshotMu.Unlock()
		if done != nil {
			<-done
		}
		s.snapshotMu.Lock()
		err := s.snapshotCloseErr
		s.snapshotMu.Unlock()
		return err
	}
	s.snapshotClosed = true
	s.snapshotCloseDone = make(chan struct{})
	done := s.snapshotCloseDone
	ops := s.snapshotReadOperations()
	s.snapshotMu.Unlock()

	s.snapshotReaders.Wait()
	dbErr := s.freshCloseErr
	if s.freshFile != nil {
		dbErr = errors.Join(dbErr, s.freshFile.Close())
	}
	if s.db != nil {
		if err := ops.closeDB(s.db); err != nil {
			dbErr = errors.Join(dbErr, stateSnapshotIO("关闭状态数据库", err))
		}
	}
	s.snapshotMu.Lock()
	s.snapshotCloseErr = errors.Join(s.snapshotErr, dbErr)
	err := s.snapshotCloseErr
	close(done)
	s.snapshotMu.Unlock()
	return err
}

func statePut[T any](tx *bbolt.Tx, bucket string, key []byte, value T) error {
	data, err := encodeRow(value)
	if err != nil {
		return err
	}
	b := tx.Bucket([]byte(bucket))
	if b == nil {
		return errors.New("缺少派生bucket")
	}
	if err := b.Put(key, data); err != nil {
		return errors.Join(ErrDBTransaction, err)
	}
	return nil
}

func stateMeta(tx *bbolt.Tx) (StateMeta, error) {
	b := tx.Bucket([]byte(BucketMeta))
	if b == nil {
		return StateMeta{}, errors.New("缺少meta bucket")
	}
	meta, err := decodeRow[StateMeta](b.Get(metaKeyApplied))
	if err != nil {
		return StateMeta{}, err
	}
	if (meta.AppliedIndex == 0) != (meta.AppliedTerm == 0) || meta.GenesisPosition.Ordinal != 0 || meta.GenesisPosition.Index > meta.AppliedIndex {
		return StateMeta{}, errors.New("applied/Genesis元数据损坏")
	}
	if err := validateMembershipMeta(meta); err != nil {
		return StateMeta{}, err
	}
	return meta, nil
}

// update 仅在同一次提交中推进真实索引；提交后的故障不得假装回滚事实。
func (s *StateStore) update(entry raftpb.Entry, apply func(*bbolt.Tx, *StateMeta) error) error {
	return s.updateSettled(entry, apply, nil)
}

// 串行范围包含真实提交、AfterDBCommit和根收敛，短Catalog锁不包含这些I/O。
func (s *StateStore) updateSettled(entry raftpb.Entry, apply func(*bbolt.Tx, *StateMeta) error, settle func() error) (err error) {
	s.viewApplyMu.Lock()
	defer s.viewApplyMu.Unlock()
	if old := s.committedView.Load(); old != nil {
		copy := *old
		copy.meta = cloneDataQueryMeta(old.meta)
		s.viewCandidate = &copy
	}
	defer func() { s.viewCandidate = nil }()
	if s.liveRoots != nil {
		s.liveRoots.applyMu.Lock()
		defer s.liveRoots.applyMu.Unlock()
		if fault := s.liveRoots.check(); fault != nil {
			return &Fault{Code: FaultApply, Cause: fault}
		}
		defer func() {
			if err != nil {
				err = s.liveRoots.freeze(err)
			}
		}()
	}
	started := time.Now()
	var transactionCallbackErr error
	committed := false
	err = s.liveUpdate(func(tx *bbolt.Tx) (callbackErr error) {
		defer func() { transactionCallbackErr = callbackErr }()
		meta, err := stateMeta(tx)
		if err != nil {
			return &Fault{Code: FaultCorrupt, Cause: err}
		}
		if candidate := s.viewCandidate; candidate != nil && candidate.meta.AppliedIndex != meta.AppliedIndex {
			return &Fault{Code: FaultCorrupt, Cause: errors.New("提交事实水位与事务不一致")}
		}
		if entry.Index == 0 || meta.AppliedIndex == ^uint64(0) || entry.Index != meta.AppliedIndex+1 || entry.Term == 0 || entry.Term < meta.AppliedTerm {
			return &Fault{Code: FaultCorrupt, Cause: errors.New("应用条目不是连续且合法的index/term")}
		}
		if err = apply(tx, &meta); err != nil {
			var fault *Fault
			if errors.As(err, &fault) {
				return err
			}
			return &Fault{Code: FaultCorrupt, Cause: err}
		}
		meta.AppliedIndex, meta.AppliedTerm = entry.Index, entry.Term
		if err := validateMembershipMeta(meta); err != nil {
			return &Fault{Code: FaultCorrupt, Cause: err}
		}
		if err = statePut(tx, BucketMeta, metaKeyApplied, meta); err != nil {
			return err
		}
		candidate := s.viewCandidate
		if candidate != nil {
			candidate.meta = cloneDataQueryMeta(meta)
		}
		tx.OnCommit(func() {
			committed = true
			if candidate != nil && !s.viewClosed.Load() {
				s.committedView.Store(candidate)
			}
		})
		if s.hook != nil {
			if err := s.hook(BeforeDBCommit); err != nil {
				return &Fault{Code: FaultIO, Cause: errors.Join(ErrDBTransaction, err)}
			}
		}
		return nil
	})
	s.lastTransactionNS.Store(int64(time.Since(started)))
	s.transactionCount.Add(1)
	if err != nil {
		if transactionCallbackErr == nil {
			if !committed {
				s.committedView.Store(nil)
			}
			err = markDBTransaction(err)
		}
		var fault *Fault
		if errors.As(err, &fault) {
			return err
		}
		return &Fault{Code: FaultIO, Path: s.db.Path(), Cause: err}
	}
	if s.hook != nil {
		if err = s.hook(AfterDBCommit); err != nil {
			return &Fault{Code: FaultIO, Path: s.db.Path(), Cause: errors.Join(ErrDBTransaction, err)}
		}
	}
	if settle != nil {
		return settle()
	}
	return nil
}

func markDBTransaction(err error) error {
	var fault *Fault
	if errors.As(err, &fault) {
		copy := *fault
		copy.Cause = errors.Join(ErrDBTransaction, fault.Cause)
		return &copy
	}
	return errors.Join(ErrDBTransaction, err)
}

// LastTransactionDuration返回最近一次真实bbolt liveUpdate事务的耗时。
func (s *StateStore) LastTransactionDuration() time.Duration {
	if s == nil {
		return 0
	}
	return time.Duration(s.lastTransactionNS.Load())
}

// TransactionObservation返回最近一次真实事务耗时与单调序号，用于避免把旧值当成当前条目。
func (s *StateStore) TransactionObservation() (time.Duration, uint64) {
	if s == nil {
		return 0, 0
	}
	return time.Duration(s.lastTransactionNS.Load()), s.transactionCount.Load()
}

func stateBodyRef(tx *bbolt.Tx, task queue.TaskRecord) (BodyRef, error) {
	key, err := keyEntry(task.ID)
	if err != nil {
		return BodyRef{}, err
	}
	ref, err := decodeRow[BodyRef](tx.Bucket([]byte(BucketBodyRefs)).Get(key))
	if err != nil {
		return BodyRef{}, &Fault{Code: FaultCorrupt, Cause: err}
	}
	if ref.EntryID != task.ID || ref.Checksum != task.Body.Checksum || ref.Length != task.Body.SizeBytes || ref.SegmentID == ([16]byte{}) || ref.Offset < bodyHeaderSize {
		return BodyRef{}, &Fault{Code: FaultCorrupt, Cause: errors.New("正文引用与任务身份不一致")}
	}
	return ref, nil
}

func taskIndexKeys(task queue.TaskRecord) (map[string][]byte, error) {
	entry, err := keyEntry(task.ID)
	if err != nil {
		return nil, err
	}
	message := make([]byte, 2+len(task.Metadata.MessageID))
	binary.BigEndian.PutUint16(message[:2], uint16(len(task.Metadata.MessageID)))
	copy(message[2:], task.Metadata.MessageID)
	keys := map[string][]byte{BucketMessage: append(message, entry...)}
	switch task.State {
	case queue.StateAvailable:
		keys[BucketReady] = append(keyPosition(task.ReadySequence), entry...)
	case queue.StateLeased:
		keys[BucketLeased] = entry
	case queue.StateRetryPending:
		keys[BucketRetry] = entry
	}
	return keys, nil
}

func removeTaskIndexes(tx *bbolt.Tx, task queue.TaskRecord) error {
	keys, err := taskIndexKeys(task)
	if err != nil {
		return err
	}
	for bucket, key := range keys {
		if err = tx.Bucket([]byte(bucket)).Delete(key); err != nil {
			return errors.Join(ErrDBTransaction, err)
		}
	}
	return nil
}

func (s *StateStore) applyBatch(tx *bbolt.Tx, batch queue.MutationBatch) error {
	view := newTxView(tx, s.identity)
	candidate := s.viewCandidate
	for _, task := range batch.TaskWrites {
		if err := task.Validate(); err != nil {
			return err
		}
		if task.QueueUID != s.identity.Scope.QueueUID || task.ID.PartitionUID != s.identity.Scope.PartitionUID {
			return errors.New("写入任务跨分区")
		}
		old, ok := view.Task(task.ID)
		if view.err != nil {
			return view.err
		}
		if candidate != nil {
			if ok {
				if err := adjustCommittedCount(&candidate.counts, old.State, false); err != nil {
					return err
				}
			}
			if err := adjustCommittedCount(&candidate.counts, task.State, true); err != nil {
				return err
			}
		}
		if ok {
			if err := removeTaskIndexes(tx, old); err != nil {
				return err
			}
		}
		key, err := keyEntry(task.ID)
		if err != nil {
			return err
		}
		if err = statePut(tx, BucketTasks, key, task); err != nil {
			return err
		}
		keys, err := taskIndexKeys(task)
		if err != nil {
			return err
		}
		for bucket, key := range keys {
			if err = statePut(tx, bucket, key, task.ID); err != nil {
				return err
			}
		}
	}
	if batch.FenceWrite != nil {
		q := view.Queue()
		if view.err != nil {
			return view.err
		}
		q.Fence = *batch.FenceWrite
		if err := q.Validate(); err != nil {
			return err
		}
		if err := statePut(tx, BucketMeta, metaKeyQueue, q); err != nil {
			return err
		}
		if candidate != nil {
			candidate.queue = q
		}
	}
	for _, r := range batch.RenewReceiptWrites {
		key, err := keyEntry(r.EntryID)
		if err != nil {
			return err
		}
		if err = statePut(tx, BucketRenew, key, r); err != nil {
			return err
		}
	}
	for _, r := range batch.CompletionReceiptWrites {
		key, err := keyEntry(r.EntryID)
		if err != nil {
			return err
		}
		if err = statePut(tx, BucketCompletion, key, r); err != nil {
			return err
		}
	}
	for _, r := range batch.DispositionReceiptWrites {
		key, err := keyEntry(r.EntryID)
		if err != nil {
			return err
		}
		if err = statePut(tx, BucketDisposition, key, r); err != nil {
			return err
		}
	}
	if batch.RetentionWrite != nil {
		if err := batch.RetentionWrite.Validate(); err != nil {
			return err
		}
		if err := statePut(tx, BucketMeta, metaKeyRetention, *batch.RetentionWrite); err != nil {
			return err
		}
	}
	for _, r := range batch.TerminalWrites {
		if err := statePut(tx, BucketTerminal, keySequence(uint64(r.Sequence)), r); err != nil {
			return err
		}
	}
	for _, r := range batch.AuditWrites {
		if err := statePut(tx, BucketAudit, keySequence(uint64(r.Sequence)), r); err != nil {
			return err
		}
	}
	for _, r := range batch.AdminActionWrites {
		if err := statePut(tx, BucketAdminActions, []byte(r.ActionID), r); err != nil {
			return err
		}
		if err := statePut(tx, BucketActionSequence, keySequence(uint64(r.Sequence)), r.ActionID); err != nil {
			return err
		}
	}
	for _, id := range batch.LeaseReceiptDeletes {
		key, err := keyEntry(id)
		if err != nil {
			return err
		}
		for _, bucket := range []string{BucketRenew, BucketCompletion, BucketDisposition} {
			if err = tx.Bucket([]byte(bucket)).Delete(key); err != nil {
				return errors.Join(ErrDBTransaction, err)
			}
		}
	}
	for _, id := range batch.TaskDeletes {
		old, ok := view.Task(id)
		if view.err != nil {
			return view.err
		}
		if !ok {
			return errors.New("待删任务缺失")
		}
		if candidate != nil {
			if err := adjustCommittedCount(&candidate.counts, old.State, false); err != nil {
				return err
			}
		}
		if err := removeTaskIndexes(tx, old); err != nil {
			return err
		}
		key, _ := keyEntry(id)
		for _, bucket := range []string{BucketTasks, BucketBodyRefs} {
			if err := tx.Bucket([]byte(bucket)).Delete(key); err != nil {
				return errors.Join(ErrDBTransaction, err)
			}
		}
	}
	for _, seq := range batch.TerminalDeletes {
		if err := tx.Bucket([]byte(BucketTerminal)).Delete(keySequence(uint64(seq))); err != nil {
			return errors.Join(ErrDBTransaction, err)
		}
	}
	for _, seq := range batch.AuditDeletes {
		if err := tx.Bucket([]byte(BucketAudit)).Delete(keySequence(uint64(seq))); err != nil {
			return errors.Join(ErrDBTransaction, err)
		}
	}
	for _, id := range batch.AdminActionDeletes {
		r, ok := view.AdminAction(id)
		if view.err != nil {
			return view.err
		}
		if !ok {
			return errors.New("待删action缺失")
		}
		if err := tx.Bucket([]byte(BucketAdminActions)).Delete([]byte(id)); err != nil {
			return errors.Join(ErrDBTransaction, err)
		}
		if err := tx.Bucket([]byte(BucketActionSequence)).Delete(keySequence(uint64(r.Sequence))); err != nil {
			return errors.Join(ErrDBTransaction, err)
		}
	}
	if candidate != nil && (len(batch.TaskWrites) != 0 || len(batch.TaskDeletes) != 0) {
		head, err := partitionStatusReadyHead(tx, candidate.meta.AppliedIndex+1)
		if err != nil {
			return err
		}
		candidate.readyHead = head
	}
	return nil
}

func (s *StateStore) validateBatch(tx *bbolt.Tx, batch queue.MutationBatch) error {
	view := newTxView(tx, s.identity)
	if err := view.Queue().Validate(); err != nil {
		return err
	}
	retention := view.Retention()
	if err := retention.Validate(); err != nil {
		return err
	}
	for _, task := range batch.TaskWrites {
		stored, ok := view.Task(task.ID)
		if !ok {
			return errors.New("候选任务缺失")
		}
		if _, err := stateBodyRef(tx, stored); err != nil {
			return err
		}
		// 借用纯Reduce对现有租约证明的一致性检查；丢弃其候选批，不安装任何状态。
		var probeToken queue.TokenHash
		if stored.HasActiveToken {
			probeToken = stored.ActiveTokenHash
		} else if stored.HasLateAckToken {
			probeToken = stored.LateAckTokenHash
		}
		probeToken[0] ^= 1
		probe := queue.Command{Kind: queue.CmdACK, QueueUID: stored.QueueUID, PartitionUID: stored.ID.PartitionUID, EntryID: stored.ID, Generation: stored.Generation, ACK: &queue.ACKInput{TokenHash: probeToken}}
		if _, _, _, err := queue.Reduce(view, probe, queue.ApplyContext{QueueUID: stored.QueueUID, PartitionUID: stored.ID.PartitionUID, Position: stored.ID.Position}); err != nil {
			return err
		}
		if stored.TerminalSequence != 0 {
			if _, _, err := queue.LookupTerminal(view, stored.TerminalSequence); err != nil {
				return err
			}
		}
		keys, err := taskIndexKeys(stored)
		if err != nil {
			return err
		}
		for bucket, key := range keys {
			id, err := decodeRow[queue.EntryID](tx.Bucket([]byte(bucket)).Get(key))
			if err != nil || id != stored.ID {
				return errors.Join(err, errors.New("任务索引不一致"))
			}
		}
	}
	for _, r := range batch.TerminalWrites {
		if _, _, err := queue.LookupTerminal(view, r.Sequence); err != nil {
			return err
		}
	}
	for _, r := range batch.AuditWrites {
		if _, _, err := queue.LookupAudit(view, r.Sequence); err != nil {
			return err
		}
	}
	for _, r := range batch.AdminActionWrites {
		if _, _, err := queue.LookupAdminAction(view, r.ActionID); err != nil {
			return err
		}
	}
	if batch.RetentionWrite != nil {
		for _, item := range []struct {
			bucket string
			stream queue.StreamState
		}{{BucketTerminal, retention.Terminal}, {BucketAudit, retention.Audit}, {BucketActionSequence, retention.Action}} {
			var count uint64
			err := tx.Bucket([]byte(item.bucket)).ForEach(func(key, value []byte) error {
				if len(key) != 8 || value == nil {
					return errors.New("保留流key非法")
				}
				seq := binary.BigEndian.Uint64(key)
				if seq != uint64(item.stream.PrunedThrough)+count+1 {
					return errors.New("保留流不是稠密前缀")
				}
				count++
				return nil
			})
			if err != nil {
				return err
			}
			if count != uint64(item.stream.LastSequence-item.stream.PrunedThrough) {
				return fmt.Errorf("保留流计数不一致: %s", item.bucket)
			}
		}
	}
	return view.err
}
