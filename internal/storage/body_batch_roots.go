package storage

import (
	"errors"

	"github.com/dong123444/RivetMQ/internal/queue"
	"go.etcd.io/bbolt"
)

// prepareMany为已完成Append的前缀准备保护根；每次都从已提交计数重新计算。
func (r *liveBodyRoots) prepareMany(tx *bbolt.Tx, batch queue.MutationBatch, refs []BodyRef) (*liveBodyPlan, error) {
	r.mu.Lock()
	if r.fault != nil {
		err := errors.Join(ErrLiveBodyRootsState, r.fault)
		r.mu.Unlock()
		return nil, err
	}
	counts := make(map[[16]byte]uint64, len(r.counts)+len(refs))
	for id, count := range r.counts {
		counts[id] = count
	}
	oldIDs := liveBodyIDs(r.counts)
	r.mu.Unlock()

	view := newTxView(tx, r.state.identity)
	newTasks := make(map[queue.EntryID]queue.TaskRecord, len(refs))
	seenTasks := make(map[queue.EntryID]struct{}, len(batch.TaskWrites))
	// 更新旧任务必须仍指向旧正文；新任务只能来自已经追加的前缀。
	for _, task := range batch.TaskWrites {
		if _, exists := seenTasks[task.ID]; exists {
			return nil, errors.New("候选任务重复")
		}
		seenTasks[task.ID] = struct{}{}
		old, exists := view.Task(task.ID)
		if view.err != nil {
			return nil, view.err
		}
		if exists {
			ref, err := stateBodyRef(tx, old)
			if err != nil {
				return nil, err
			}
			if counts[ref.SegmentID] == 0 {
				return nil, ErrLiveBodyRootsState
			}
		} else {
			newTasks[task.ID] = task
		}
	}
	seen := make(map[queue.EntryID]struct{}, len(refs))
	seenOffsets := make(map[struct {
		segment [16]byte
		offset  uint64
	}]struct{}, len(refs))
	for _, ref := range refs {
		if err := ref.EntryID.Validate(); err != nil || ref.EntryID.PartitionUID != r.state.identity.Scope.PartitionUID || ref.SegmentID == ([16]byte{}) || ref.Offset < bodyHeaderSize || ref.Length > maxBodyBytes || ref.Length > ^uint64(0)-uint64(bodyRecordOverhead) || ref.Offset > ^uint64(0)-uint64(bodyRecordOverhead)-ref.Length {
			return nil, errors.Join(err, errors.New("正文前缀引用身份或范围无效"))
		}
		if _, duplicate := seen[ref.EntryID]; duplicate {
			return nil, errors.New("正文前缀包含重复EntryID")
		}
		seen[ref.EntryID] = struct{}{}
		offsetKey := struct {
			segment [16]byte
			offset  uint64
		}{segment: ref.SegmentID, offset: ref.Offset}
		if _, duplicate := seenOffsets[offsetKey]; duplicate {
			return nil, errors.New("正文前缀包含重复物理引用")
		}
		seenOffsets[offsetKey] = struct{}{}
		task, exists := newTasks[ref.EntryID]
		if !exists {
			return nil, errors.New("正文前缀引用没有对应的新任务")
		}
		if ref.Checksum != task.Body.Checksum || ref.Length != task.Body.SizeBytes {
			return nil, errors.New("正文前缀引用与新任务校验和或长度不一致")
		}
		count := counts[ref.SegmentID]
		if count == ^uint64(0) {
			return nil, ErrBodyCatalogLimit
		}
		counts[ref.SegmentID] = count + 1
	}
	if len(seen) != len(newTasks) {
		return nil, errors.New("新任务与已追加正文前缀数量不一致")
	}
	if len(refs) == 0 && len(batch.TaskDeletes) == 0 {
		return nil, nil
	}
	for _, id := range batch.TaskDeletes {
		task, exists := view.Task(id)
		if view.err != nil {
			return nil, view.err
		}
		if !exists {
			return nil, ErrLiveBodyRootsState
		}
		ref, err := stateBodyRef(tx, task)
		if err != nil {
			return nil, err
		}
		count := counts[ref.SegmentID]
		if count == 0 {
			return nil, ErrLiveBodyRootsState
		}
		if count == 1 {
			delete(counts, ref.SegmentID)
		} else {
			counts[ref.SegmentID] = count - 1
		}
	}
	// 不使用prune后集合提前撤根；准备集合必须保留全部旧成员。
	prepared := append([][16]byte(nil), oldIDs...)
	for _, ref := range refs {
		if !catalogContains(prepared, ref.SegmentID) {
			prepared = append(prepared, ref.SegmentID)
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.fault != nil {
		return nil, errors.Join(ErrLiveBodyRootsState, r.fault)
	}
	if err := r.catalog.ReplaceActive(r.active, prepared); err != nil {
		return nil, err
	}
	return &liveBodyPlan{counts: counts}, nil
}
