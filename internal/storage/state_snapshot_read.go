package storage

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"slices"
	"sync"

	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/queue"
	"go.etcd.io/bbolt"
)

var (
	ErrStateSnapshotArgument = errors.New("固定状态读取参数无效")
	ErrStateSnapshotLimit    = errors.New("固定状态读取超过预算")
	ErrStateSnapshotFormat   = errors.New("固定状态行或引用不一致")
	ErrStateSnapshotIO       = errors.New("固定状态事务操作失败")
	ErrStateSnapshotState    = errors.New("固定状态读取不可接纳")
)

const stateSnapshotMaxInFlight = 4

type StateSnapshotReadLimits struct {
	MaxReferences, MaxRowBytes int
	MaxScanBytes               uint64
}

type StateSnapshotInfo struct {
	Scope logcodec.Scope
	Meta  StateMeta
}

type stateSnapshotReadOps struct {
	begin      func(*bbolt.DB) (*bbolt.Tx, error)
	rollback   func(*bbolt.Tx) error
	closeDB    func(*bbolt.DB) error
	beforeRefs func()
	// 同步测试接缝；持句柄锁期间执行，不得重入Info、BodyRefs、Rows或Close。
	beforeRows func()
}

// StateSnapshotRead独占一个固定只读事务；不可复制，必须显式Close。
// Info及BodyRefs串行使用该事务，不提供正文文件保护或generation发布资格。
type StateSnapshotRead struct {
	mu        sync.Mutex
	store     *StateStore
	tx        *bbolt.Tx
	ops       stateSnapshotReadOps
	limits    StateSnapshotReadLimits
	info      StateSnapshotInfo
	metaBytes uint64
	closed    bool
	closeErr  error
}

func DefaultStateSnapshotReadLimits() StateSnapshotReadLimits {
	return StateSnapshotReadLimits{65536, 1 << 20, 64 << 20}
}

func validateStateSnapshotReadLimits(l StateSnapshotReadLimits) bool {
	return l.MaxReferences >= 1 && l.MaxReferences <= 1<<20 &&
		l.MaxRowBytes >= 1 && l.MaxRowBytes <= 8<<20 &&
		l.MaxScanBytes >= 1 && l.MaxScanBytes <= 1<<30
}

// 在StateStore生命周期锁内取得接缝；测试在启动并发之前设置。
func (s *StateStore) snapshotReadOperations() stateSnapshotReadOps {
	ops := s.snapshotOps
	if ops.begin == nil {
		ops.begin = func(db *bbolt.DB) (*bbolt.Tx, error) { return db.Begin(false) }
	}
	if ops.rollback == nil {
		ops.rollback = func(tx *bbolt.Tx) error { return tx.Rollback() }
	}
	if ops.closeDB == nil {
		ops.closeDB = func(db *bbolt.DB) error { return db.Close() }
	}
	return ops
}

func stateSnapshotIO(operation string, err error) error {
	return fmt.Errorf("%w: %s: %w", ErrStateSnapshotIO, operation, err)
}
func stateSnapshotState(cause error) error {
	if cause == nil {
		return ErrStateSnapshotState
	}
	return fmt.Errorf("%w: %w", ErrStateSnapshotState, cause)
}

func stateSnapshotCloneInfo(info StateSnapshotInfo) StateSnapshotInfo {
	info.Meta.ConfState.Voters = slices.Clone(info.Meta.ConfState.Voters)
	info.Meta.ConfState.Learners = slices.Clone(info.Meta.ConfState.Learners)
	info.Meta.ConfState.VotersOutgoing = slices.Clone(info.Meta.ConfState.VotersOutgoing)
	info.Meta.ConfState.LearnersNext = slices.Clone(info.Meta.ConfState.LearnersNext)
	return info
}

type stateSnapshotBudget struct {
	limits StateSnapshotReadLimits
	used   uint64
}

// 解码之前限制key+value及累计字节；nil value代表嵌套bucket或缺行。
func (b *stateSnapshotBudget) row(key, value []byte) error {
	if value == nil {
		return ErrStateSnapshotFormat
	}
	if len(key) > b.limits.MaxRowBytes || len(value) > b.limits.MaxRowBytes-len(key) {
		return ErrStateSnapshotLimit
	}
	size := uint64(len(key)) + uint64(len(value))
	if b.used > b.limits.MaxScanBytes || size > b.limits.MaxScanBytes-b.used {
		return ErrStateSnapshotLimit
	}
	b.used += size
	return nil
}

func (s *StateStore) finishSnapshotRead(err error) {
	s.snapshotMu.Lock()
	if errors.Is(err, ErrStateSnapshotIO) {
		s.snapshotErr = errors.Join(s.snapshotErr, err)
	}
	s.snapshotInFlight--
	s.snapshotMu.Unlock()
	s.snapshotReaders.Done()
}

// BeginSnapshotRead只固定事务并捕获同一事务的meta，不遍历任务。
// 在db.Begin之前登记，正在Begin的调用也占用并发槽。
// 调用者须在自己的apply屏障内取得事务和覆盖保护，再释放屏障。
func (s *StateStore) BeginSnapshotRead(limits StateSnapshotReadLimits) (view *StateSnapshotRead, err error) {
	if s == nil || s.db == nil || s.identity.Validate() != nil || !validateStateSnapshotReadLimits(limits) {
		return nil, ErrStateSnapshotArgument
	}
	s.snapshotMu.Lock()
	if s.snapshotClosed || s.snapshotErr != nil {
		err = stateSnapshotState(errors.Join(s.snapshotErr, s.snapshotCloseErr))
		s.snapshotMu.Unlock()
		return nil, err
	}
	if s.snapshotInFlight >= stateSnapshotMaxInFlight {
		s.snapshotMu.Unlock()
		return nil, ErrStateSnapshotLimit
	}
	ops := s.snapshotReadOperations()
	s.snapshotInFlight++
	s.snapshotReaders.Add(1)
	s.snapshotMu.Unlock()

	var tx *bbolt.Tx
	// 失败时先关闭拥有的事务，再注销；成功则把该责任交给view.Close。
	defer func() {
		if view != nil {
			return
		}
		if tx != nil {
			if rollbackErr := ops.rollback(tx); rollbackErr != nil {
				err = errors.Join(err, stateSnapshotIO("关闭未交付事务", rollbackErr))
			}
		}
		s.finishSnapshotRead(err)
	}()
	var beginErr error
	tx, beginErr = ops.begin(s.db)
	if beginErr != nil {
		return nil, stateSnapshotIO("开始只读事务", beginErr)
	}
	if tx == nil {
		return nil, stateSnapshotIO("开始只读事务", errors.New("返回空事务"))
	}
	metaBucket := tx.Bucket([]byte(BucketMeta))
	if metaBucket == nil {
		return nil, ErrStateSnapshotFormat
	}
	budget := stateSnapshotBudget{limits: limits}
	if err = budget.row(metaKeyApplied, metaBucket.Get(metaKeyApplied)); err != nil {
		return nil, err
	}
	meta, metaErr := stateMeta(tx)
	if metaErr != nil {
		return nil, fmt.Errorf("%w: %w", ErrStateSnapshotFormat, metaErr)
	}
	count := 0
	for _, list := range [][]uint64{meta.ConfState.Voters, meta.ConfState.Learners, meta.ConfState.VotersOutgoing, meta.ConfState.LearnersNext} {
		if len(list) > snapshotMaxConfIDs-count {
			return nil, ErrStateSnapshotLimit
		}
		count += len(list)
	}
	info := stateSnapshotCloneInfo(StateSnapshotInfo{Scope: s.identity.Scope, Meta: meta})
	return &StateSnapshotRead{store: s, tx: tx, ops: ops, limits: limits, info: info, metaBytes: budget.used}, nil
}

func (v *StateSnapshotRead) Info() (StateSnapshotInfo, error) {
	if v == nil || v.store == nil {
		return StateSnapshotInfo{}, ErrStateSnapshotArgument
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.closed {
		return StateSnapshotInfo{}, stateSnapshotState(v.closeErr)
	}
	return stateSnapshotCloneInfo(v.info), nil
}

// BodyRefs双向核对全部tasks/bodyrefs，包括未prune的终态任务。
// 按task key顺序返回每个任务的一个引用，失败返回nil而非截断全集。
// 此处不读取正文文件、不验证其他bucket或实际记录边界。
func (v *StateSnapshotRead) BodyRefs() ([]BodyRef, error) {
	if v == nil || v.store == nil {
		return nil, ErrStateSnapshotArgument
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.closed {
		return nil, stateSnapshotState(v.closeErr)
	}
	if v.ops.beforeRefs != nil {
		v.ops.beforeRefs()
	}
	tasks, bodies := v.tx.Bucket([]byte(BucketTasks)), v.tx.Bucket([]byte(BucketBodyRefs))
	if tasks == nil || bodies == nil {
		return nil, ErrStateSnapshotFormat
	}
	taskCursor, bodyCursor := tasks.Cursor(), bodies.Cursor()
	tk, tv := taskCursor.First()
	rk, rv := bodyCursor.First()
	budget := stateSnapshotBudget{limits: v.limits, used: v.metaBytes}
	var output []BodyRef
	for tk != nil || rk != nil {
		if len(output) == v.limits.MaxReferences {
			return nil, ErrStateSnapshotLimit
		}
		if tk == nil || rk == nil {
			return nil, ErrStateSnapshotFormat
		}
		if err := budget.row(tk, tv); err != nil {
			return nil, err
		}
		if err := budget.row(rk, rv); err != nil {
			return nil, err
		}
		if !bytes.Equal(tk, rk) {
			return nil, ErrStateSnapshotFormat
		}
		task, err := decodeRow[queue.TaskRecord](tv)
		if err != nil {
			return nil, fmt.Errorf("%w: %w", ErrStateSnapshotFormat, err)
		}
		if err = task.Validate(); err != nil {
			return nil, fmt.Errorf("%w: %w", ErrStateSnapshotFormat, err)
		}
		expected, err := keyEntry(task.ID)
		if err != nil || !bytes.Equal(expected, tk) || task.QueueUID != v.info.Scope.QueueUID ||
			task.ID.PartitionUID != v.info.Scope.PartitionUID || task.ID.Position.Index > v.info.Meta.AppliedIndex ||
			v.info.Meta.GenesisPosition.Index == 0 {
			return nil, ErrStateSnapshotFormat
		}
		ref, err := decodeRow[BodyRef](rv)
		if err != nil {
			return nil, fmt.Errorf("%w: %w", ErrStateSnapshotFormat, err)
		}
		if ref.EntryID != task.ID || ref.Checksum != task.Body.Checksum || ref.Length != task.Body.SizeBytes ||
			ref.SegmentID == ([16]byte{}) || ref.Length > maxBodyBytes || ref.Offset < bodyHeaderSize ||
			ref.Offset > math.MaxInt64-uint64(bodyRecordOverhead)-ref.Length {
			return nil, ErrStateSnapshotFormat
		}
		output = append(output, ref)
		tk, tv = taskCursor.Next()
		rk, rv = bodyCursor.Next()
	}
	return output, nil
}

// Close等待同句柄的扫描停止，完成Rollback及结果回报后才注销。
// 重复/并发Close返回同一错误；不能在仍使用该句柄的goroutine中互相等待。
func (v *StateSnapshotRead) Close() error {
	if v == nil {
		return nil
	}
	if v.store == nil {
		return ErrStateSnapshotArgument
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.closed {
		return v.closeErr
	}
	v.closed = true
	if err := v.ops.rollback(v.tx); err != nil {
		v.closeErr = stateSnapshotIO("关闭固定只读事务", err)
	}
	v.tx = nil
	v.store.finishSnapshotRead(v.closeErr)
	return v.closeErr
}
