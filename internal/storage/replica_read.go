package storage

import (
	"errors"

	"github.com/dong123444/RivetMQ/internal/queue"
	"go.etcd.io/bbolt"
)

// ReplicaState在同一bbolt只读事务中读取实际应用元数据与Queue状态。
type ReplicaState struct {
	Meta  StateMeta
	Queue queue.QueueState
}

func (s *StateStore) ReplicaState() (ReplicaState, error) {
	if s == nil || s.db == nil {
		return ReplicaState{}, errors.New("StateStore不可用")
	}
	var result ReplicaState
	err := s.db.View(func(tx *bbolt.Tx) error {
		meta, err := stateMeta(tx)
		if err != nil {
			return err
		}
		bucket := tx.Bucket([]byte(BucketMeta))
		if bucket == nil {
			return errors.New("缺少meta bucket")
		}
		queueRow := bucket.Get(metaKeyQueue)
		// 初始成员可先于Genesis应用，此时没有Queue行属于正常未初始化。
		if len(queueRow) == 0 && meta.GenesisPosition.Index == 0 {
			result = ReplicaState{Meta: meta}
			return nil
		}
		state, err := decodeRow[queue.QueueState](queueRow)
		if err != nil {
			return err
		}
		result = ReplicaState{Meta: meta, Queue: state}
		return nil
	})
	if err != nil {
		var fault *Fault
		if errors.As(err, &fault) {
			return ReplicaState{}, err
		}
		return ReplicaState{}, &Fault{Code: FaultIO, Path: s.db.Path(), Cause: err}
	}
	return result, nil
}
