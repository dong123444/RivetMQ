package storage

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"

	"github.com/dong123444/RivetMQ/internal/dataquery"
	"github.com/dong123444/RivetMQ/internal/queue"
	"go.etcd.io/bbolt"
)

type ClaimCandidateReservationLimitError struct {
	Required int
	Limit    int
}

func (e ClaimCandidateReservationLimitError) Error() string {
	return "ClaimCandidates reservation 数量超过上限"
}

const (
	claimCandidateMaxItems        = 32
	claimCandidateMaxReservations = 4096
	claimCandidateMaxScan         = claimCandidateMaxReservations + claimCandidateMaxItems
	claimCandidateMaxRowBytes     = uint64(1 << 20)
	claimCandidateMaxTotalBytes   = uint64(2 << 20)
)

// ErrClaimBodyReference只标识ClaimCandidates实际检查正文引用时发现的格式/缺失错误。
var ErrClaimBodyReference = errors.New("Claim候选正文引用无效")

// ClaimCandidate 将 ready-order 任务与它的正文引用关联。
type ClaimCandidate struct {
	Task    queue.TaskRecord
	BodyRef BodyRef
}

// ClaimState 在有界读取后返回 Claim 判定依赖的同事务副本状态。
func (s *StateStore) ClaimState() (ReplicaState, error) {
	if s == nil || s.db == nil {
		return ReplicaState{}, &Fault{Code: FaultIO, Cause: errors.New("StateStore 不可用")}
	}
	var result ReplicaState
	err := s.db.View(func(tx *bbolt.Tx) error {
		var used uint64
		appliedRaw, err := claimCandidateReadRow(tx, BucketMeta, metaKeyApplied, &used)
		if err != nil {
			return err
		}
		if appliedRaw == nil {
			return &Fault{Code: FaultCorrupt, Cause: errors.New("缺少 applied 元数据")}
		}
		queueRaw, err := claimCandidateReadRow(tx, BucketMeta, metaKeyQueue, &used)
		if err != nil {
			return err
		}
		meta, err := stateMeta(tx)
		if err != nil {
			return &Fault{Code: FaultCorrupt, Cause: err}
		}
		if queueRaw == nil && meta.GenesisPosition.Index == 0 {
			result = ReplicaState{Meta: meta}
			return nil
		}
		if queueRaw == nil {
			return &Fault{Code: FaultCorrupt, Cause: errors.New("Genesis 后缺少 Queue 元数据")}
		}
		view := newTxView(tx, s.identity)
		state := view.Queue()
		if view.Err() != nil {
			return &Fault{Code: FaultCorrupt, Cause: view.Err()}
		}
		if state.QueueUID != s.identity.Scope.QueueUID || state.PartitionUID != s.identity.Scope.PartitionUID || state.OwnerGroupUID != s.identity.Scope.OwnerGroupUID {
			return &Fault{Code: FaultCorrupt, Cause: errors.New("Queue 状态与 Claim identity 不匹配")}
		}
		if state.Fence.Position.Index > meta.AppliedIndex {
			return &Fault{Code: FaultCorrupt, Cause: errors.New("Queue fence 超过同事务 applied index")}
		}
		result = ReplicaState{Meta: meta, Queue: state}
		return nil
	})
	if err != nil {
		var fault *Fault
		if errors.As(err, &fault) {
			return ReplicaState{}, err
		}
		var budgetErr dataquery.BudgetError
		if errors.As(err, &budgetErr) {
			return ReplicaState{}, err
		}
		return ReplicaState{}, &Fault{Code: FaultIO, Path: s.db.Path(), Cause: err}
	}
	result.Meta = cloneDataQueryMeta(result.Meta)
	return result, nil
}

func (s *StateStore) ClaimCandidates(limit int, reserved map[queue.EntryID]struct{}) (StateMeta, queue.QueueState, []ClaimCandidate, error) {
	if s == nil || s.db == nil {
		return StateMeta{}, queue.QueueState{}, nil, &Fault{Code: FaultIO, Cause: errors.New("StateStore 不可用")}
	}
	if limit < 1 || limit > claimCandidateMaxItems {
		return StateMeta{}, queue.QueueState{}, nil, fmt.Errorf("候选数量必须为 1 到 %d", claimCandidateMaxItems)
	}
	if len(reserved) > claimCandidateMaxReservations {
		return StateMeta{}, queue.QueueState{}, nil, ClaimCandidateReservationLimitError{Required: len(reserved), Limit: claimCandidateMaxReservations}
	}
	reservedCopy := make(map[queue.EntryID]struct{}, len(reserved))
	for id := range reserved {
		reservedCopy[id] = struct{}{}
	}

	var meta StateMeta
	var queueState queue.QueueState
	var candidates []ClaimCandidate
	err := s.db.View(func(tx *bbolt.Tx) error {
		var used uint64
		appliedRaw, err := claimCandidateReadRow(tx, BucketMeta, metaKeyApplied, &used)
		if err != nil {
			return err
		}
		if appliedRaw == nil {
			return &Fault{Code: FaultCorrupt, Cause: errors.New("缺少 applied 元数据")}
		}
		queueRaw, err := claimCandidateReadRow(tx, BucketMeta, metaKeyQueue, &used)
		if err != nil {
			return err
		}
		meta, err = stateMeta(tx)
		if err != nil {
			return &Fault{Code: FaultCorrupt, Cause: err}
		}
		if meta.GenesisPosition.Index == 0 {
			return &Fault{Code: FaultCorrupt, Cause: errors.New("Genesis 前不能读取 Claim 候选")}
		}
		if queueRaw == nil {
			return &Fault{Code: FaultCorrupt, Cause: errors.New("Genesis 后缺少 Queue 元数据")}
		}
		view := newTxView(tx, s.identity)
		queueState = view.Queue()
		if view.Err() != nil {
			return &Fault{Code: FaultCorrupt, Cause: view.Err()}
		}
		if queueState.Fence.Position.Index > meta.AppliedIndex {
			return &Fault{Code: FaultCorrupt, Cause: errors.New("Queue fence 超过同事务 applied index")}
		}
		ready := tx.Bucket([]byte(BucketReady))
		if ready == nil {
			return &Fault{Code: FaultCorrupt, Cause: errors.New("缺少 ready bucket")}
		}
		cursor := ready.Cursor()
		var scanned int
		candidates = make([]ClaimCandidate, 0, limit)
		for key, value := cursor.First(); key != nil && len(candidates) < limit && scanned < claimCandidateMaxScan; key, value = cursor.Next() {
			scanned++
			if err := claimCandidateAccount(&used, key, value); err != nil {
				return err
			}
			if len(key) < 13 || len(value) == 0 {
				return &Fault{Code: FaultCorrupt, Cause: errors.New("ready row key/value 无效")}
			}
			readyPosition := queue.Position{Index: binary.BigEndian.Uint64(key[:8]), Ordinal: binary.BigEndian.Uint32(key[8:12])}
			if err := readyPosition.Validate(); err != nil {
				return &Fault{Code: FaultCorrupt, Cause: err}
			}
			id, err := decodeRow[queue.EntryID](value)
			if err != nil {
				return &Fault{Code: FaultCorrupt, Cause: err}
			}
			entryKey, err := keyEntry(id)
			if err != nil || !bytes.Equal(key[12:], entryKey) || id.PartitionUID != queueState.PartitionUID {
				return &Fault{Code: FaultCorrupt, Cause: errors.Join(err, errors.New("ready row key 与 EntryID 不匹配"))}
			}
			if _, skip := reservedCopy[id]; skip {
				continue
			}

			taskKey, err := keyEntry(id)
			if err != nil {
				return &Fault{Code: FaultCorrupt, Cause: err}
			}
			taskRaw, err := claimCandidateReadRow(tx, BucketTasks, taskKey, &used)
			if err != nil {
				return err
			}
			if taskRaw == nil {
				return &Fault{Code: FaultCorrupt, Cause: errors.New("ready row 缺少 task")}
			}
			task, found := view.Task(id)
			if view.Err() != nil || !found {
				return &Fault{Code: FaultCorrupt, Cause: errors.Join(view.Err(), errors.New("ready task 无法读取"))}
			}
			if task.ID != id || task.State != queue.StateAvailable || task.ReadySequence != readyPosition {
				return &Fault{Code: FaultCorrupt, Cause: errors.New("ready row 与 available task 不匹配")}
			}
			indexes, err := taskIndexKeys(task)
			if err != nil || !bytes.Equal(indexes[BucketReady], key) {
				return &Fault{Code: FaultCorrupt, Cause: errors.Join(err, errors.New("task ready index 与 cursor key 不匹配"))}
			}
			if task.ID.Position.Index > meta.AppliedIndex || task.ReadySequence.Index > meta.AppliedIndex {
				return &Fault{Code: FaultCorrupt, Cause: errors.New("task position 超过 applied index")}
			}
			for _, name := range []string{BucketRenew, BucketCompletion, BucketDisposition} {
				if _, err := claimCandidateReadRow(tx, name, taskKey, &used); err != nil {
					return err
				}
			}
			refRaw, err := claimCandidateReadRow(tx, BucketBodyRefs, taskKey, &used)
			if err != nil {
				return err
			}
			if refRaw == nil {
				return &Fault{Code: FaultCorrupt, Cause: errors.Join(ErrClaimBodyReference, errors.New("task 缺少正文引用"))}
			}
			if err := queue.ValidateSnapshotTask(view, task); err != nil {
				return &Fault{Code: FaultCorrupt, Cause: err}
			}
			ref, err := stateBodyRef(tx, task)
			if err != nil {
				return &Fault{Code: FaultCorrupt, Cause: errors.Join(ErrClaimBodyReference, err)}
			}
			if ref.Length > maxBodyBytes || ref.Offset < bodyHeaderSize || ref.Offset > math.MaxUint64-uint64(bodyRecordOverhead)-ref.Length {
				return &Fault{Code: FaultCorrupt, Cause: errors.Join(ErrClaimBodyReference, errors.New("BodyRef 长度或偏移越界"))}
			}
			candidates = append(candidates, ClaimCandidate{Task: task.Clone(), BodyRef: ref})
		}
		if view.Err() != nil {
			return &Fault{Code: FaultCorrupt, Cause: view.Err()}
		}
		return nil
	})
	if err != nil {
		var fault *Fault
		if errors.As(err, &fault) {
			return StateMeta{}, queue.QueueState{}, nil, err
		}
		var budgetErr dataquery.BudgetError
		if errors.As(err, &budgetErr) {
			return StateMeta{}, queue.QueueState{}, nil, err
		}
		return StateMeta{}, queue.QueueState{}, nil, &Fault{Code: FaultIO, Path: s.db.Path(), Cause: err}
	}
	return cloneDataQueryMeta(meta), queueState, candidates, nil
}

func claimCandidateAccount(used *uint64, key, value []byte) error {
	size := uint64(len(key)) + uint64(len(value))
	if size > claimCandidateMaxRowBytes {
		return dataquery.BudgetError{RequiredBytes: size, LimitBytes: claimCandidateMaxRowBytes}
	}
	if *used > claimCandidateMaxTotalBytes || size > claimCandidateMaxTotalBytes-*used {
		return dataquery.BudgetError{RequiredBytes: *used + size, LimitBytes: claimCandidateMaxTotalBytes}
	}
	*used += size
	return nil
}

func claimCandidateReadRow(tx *bbolt.Tx, bucketName string, key []byte, used *uint64) ([]byte, error) {
	bucket := tx.Bucket([]byte(bucketName))
	if bucket == nil {
		return nil, &Fault{Code: FaultCorrupt, Cause: fmt.Errorf("缺少派生 bucket %q", bucketName)}
	}
	value := bucket.Get(key)
	if value == nil {
		return nil, nil
	}
	if err := claimCandidateAccount(used, key, value); err != nil {
		return nil, err
	}
	return value, nil
}
