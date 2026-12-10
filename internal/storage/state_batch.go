package storage

import (
	"errors"

	"github.com/dong123444/RivetMQ/internal/queue"
	"go.etcd.io/bbolt"
	"go.etcd.io/raft/v3/raftpb"
)

// AppliedBatchCommand 是一次批量状态应用产生的结果与副作用。
type AppliedBatchCommand struct {
	Result  queue.BatchResult
	Effects queue.Effects
	LateACK []LateACKDisposition
}

// ApplyBatchCommand 在一次事务中应用一条已提交的批量命令。
func (s *StateStore) ApplyBatchCommand(entry raftpb.Entry, command queue.BatchCommand, body *BodyStore, source queue.DataExecutionSource) (AppliedBatchCommand, error) {
	return s.applyBatchCommand(entry, command, body, s.serviceCommandAdmission(source))
}

func (s *StateStore) applyBatchCommand(entry raftpb.Entry, command queue.BatchCommand, body *BodyStore, admission stateCommandAdmission) (AppliedBatchCommand, error) {
	if entry.Type != raftpb.EntryNormal {
		return AppliedBatchCommand{}, &Fault{Code: FaultCorrupt, Cause: errors.New("批量业务命令必须为Normal条目")}
	}
	if s.liveRoots != nil || (body != nil && body.liveRoots != nil) {
		if s.liveRoots == nil || body == nil || body.liveRoots != s.liveRoots || s.liveRoots.state != s || s.liveRoots.body != body {
			return AppliedBatchCommand{}, ErrLiveBodyRootsArgument
		}
	}

	var output AppliedBatchCommand
	var plan *liveBodyPlan
	err := s.updateSettled(entry, func(tx *bbolt.Tx, meta *StateMeta) error {
		if meta.GenesisPosition.Index == 0 {
			return errors.New("Genesis之前不能应用批量业务命令")
		}
		if err := command.Validate(); err != nil {
			return &Fault{Code: FaultCorrupt, Cause: err}
		}
		if admission == nil {
			return &Fault{Code: FaultCorrupt, Cause: errors.New("批量事务缺少接纳检查")}
		}
		code, err := admission(tx, *meta, command.Kind)
		if err != nil {
			return err
		}
		if code != queue.CodeApplied {
			output.Result = rejectedServiceBatch(entry.Index, batchInputCount(command), code)
			return nil
		}
		view := newTxView(tx, s.identity)
		lateACKCandidates := make([]bool, 0)
		if command.Kind == queue.CmdACKBatch && command.ACK != nil {
			lateACKCandidates = make([]bool, len(command.ACK.Items))
			for i, item := range command.ACK.Items {
				before, exists := view.Task(item.EntryID)
				lateACKCandidates[i] = exists && before.HasLateAckToken && before.LateAckTokenHash == item.TokenHash
			}
		}
		batch, result, effects, err := queue.ReduceBatch(view, command, queue.ApplyContext{
			QueueUID:     s.identity.Scope.QueueUID,
			PartitionUID: s.identity.Scope.PartitionUID,
			Position:     queue.Position{Index: entry.Index},
		})
		if view.err != nil {
			return &Fault{Code: FaultCorrupt, Cause: view.err}
		}
		if err != nil {
			return &Fault{Code: FaultCorrupt, Cause: err}
		}
		if len(result.Items) != batchInputCount(command) {
			return &Fault{Code: FaultCorrupt, Cause: errors.New("批量 reducer 返回的结果项数量不匹配")}
		}

		var refs []BodyRef
		if command.Kind == queue.CmdPublishBatch {
			applied := len(result.Items) != 0 && result.Items[0].Code == queue.CodeApplied
			for _, item := range result.Items {
				if (item.Code == queue.CodeApplied) != applied {
					return &Fault{Code: FaultCorrupt, Cause: errors.New("PublishBatch返回混合接受与拒绝结果")}
				}
			}
			if !applied {
				if len(batch.TaskWrites) != 0 || len(batch.TaskDeletes) != 0 {
					return &Fault{Code: FaultCorrupt, Cause: errors.New("被拒绝的PublishBatch仍包含任务候选")}
				}
			} else {
				if body == nil {
					return &Fault{Code: FaultCorrupt, Cause: errors.New("PublishBatch缺少正文存储")}
				}
				if len(batch.TaskWrites) != len(result.Items) || command.Publish == nil || len(command.Publish.Envelopes) != len(result.Items) {
					return &Fault{Code: FaultCorrupt, Cause: errors.New("PublishBatch候选任务与结果数量不匹配")}
				}
				tasks := make(map[queue.EntryID]queue.TaskRecord, len(batch.TaskWrites))
				for _, task := range batch.TaskWrites {
					if _, exists := tasks[task.ID]; exists {
						return &Fault{Code: FaultCorrupt, Cause: errors.New("PublishBatch候选包含重复任务")}
					}
					tasks[task.ID] = task
				}
				prefixTasks := make([]queue.TaskRecord, 0, len(batch.TaskWrites))
				refs = make([]BodyRef, 0, len(batch.TaskWrites))
				for i, resultItem := range result.Items {
					task, ok := tasks[resultItem.EntryID]
					if !ok || resultItem.Code != queue.CodeApplied {
						return &Fault{Code: FaultCorrupt, Cause: errors.New("PublishBatch结果与候选任务不匹配")}
					}
					delete(tasks, resultItem.EntryID)
					ref, appendErr := body.Append(resultItem.EntryID, command.Publish.Envelopes[i].Body)
					if appendErr != nil {
						return &Fault{Code: FaultIO, Cause: appendErr}
					}
					prefixTasks = append(prefixTasks, task)
					refs = append(refs, ref)
					if s.liveRoots != nil {
						plan, err = s.liveRoots.prepareMany(tx, queue.MutationBatch{TaskWrites: prefixTasks}, refs)
						if err != nil {
							return &Fault{Code: FaultApply, Cause: err}
						}
					}
				}
				if len(tasks) != 0 {
					return &Fault{Code: FaultCorrupt, Cause: errors.New("PublishBatch含未匹配结果的候选任务")}
				}
			}
		}

		if s.liveRoots != nil && len(refs) == 0 {
			plan, err = s.liveRoots.prepareMany(tx, batch, nil)
			if err != nil {
				return &Fault{Code: FaultApply, Cause: err}
			}
		}
		for _, ref := range refs {
			key, keyErr := keyEntry(ref.EntryID)
			if keyErr != nil {
				return &Fault{Code: FaultCorrupt, Cause: keyErr}
			}
			if putErr := statePut(tx, BucketBodyRefs, key, ref); putErr != nil {
				return putErr
			}
		}
		if err = s.applyBatch(tx, batch); err != nil {
			return err
		}
		if err = s.validateBatch(tx, batch); err != nil {
			return err
		}
		var lateACK []LateACKDisposition
		if len(lateACKCandidates) != 0 {
			lateACK = make([]LateACKDisposition, len(result.Items))
			for i, item := range result.Items {
				if i < len(lateACKCandidates) {
					lateACK[i] = lateACKDisposition(lateACKCandidates[i], item.Code)
				}
			}
		}
		output = AppliedBatchCommand{Result: result, Effects: effects, LateACK: lateACK}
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
		return AppliedBatchCommand{}, err
	}
	return output, nil
}

func batchInputCount(command queue.BatchCommand) int {
	switch command.Kind {
	case queue.CmdPublishBatch:
		if command.Publish != nil {
			return len(command.Publish.Envelopes)
		}
	case queue.CmdACKBatch:
		if command.ACK != nil {
			return len(command.ACK.Items)
		}
	case queue.CmdRenewBatch:
		if command.Renew != nil {
			return len(command.Renew.Items)
		}
	case queue.CmdNACKBatch:
		if command.NACK != nil {
			return len(command.NACK.Items)
		}
	}
	return 0
}
