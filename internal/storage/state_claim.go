package storage

import (
	"errors"

	"github.com/dong123444/RivetMQ/internal/queue"
	"go.etcd.io/bbolt"
	"go.etcd.io/raft/v3/raftpb"
)

func (s *StateStore) ApplyClaimBatchCommand(entry raftpb.Entry, command queue.ClaimBatchCommand, body *BodyStore, source queue.DataExecutionSource) (AppliedBatchCommand, error) {
	return s.applyClaimBatchCommand(entry, command, body, s.serviceCommandAdmission(source))
}

func (s *StateStore) applyClaimBatchCommand(entry raftpb.Entry, command queue.ClaimBatchCommand, body *BodyStore, admission stateCommandAdmission) (AppliedBatchCommand, error) {
	if entry.Type != raftpb.EntryNormal {
		return AppliedBatchCommand{}, &Fault{Code: FaultCorrupt, Cause: errors.New("ClaimBatch 业务命令必须为Normal条目")}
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
			return errors.New("Genesis之前不能应用ClaimBatch")
		}
		if err := command.Validate(); err != nil {
			return &Fault{Code: FaultCorrupt, Cause: err}
		}
		if admission == nil {
			return &Fault{Code: FaultCorrupt, Cause: errors.New("Claim事务缺少接纳检查")}
		}
		code, err := admission(tx, *meta, queue.CmdClaim)
		if err != nil {
			return err
		}
		if code != queue.CodeApplied {
			output.Result = rejectedServiceBatch(entry.Index, len(command.Items), code)
			return nil
		}
		view := newTxView(tx, s.identity)
		batch, result, effects, err := queue.ReduceClaimBatch(view, command, queue.ApplyContext{
			QueueUID: s.identity.Scope.QueueUID, PartitionUID: s.identity.Scope.PartitionUID,
			Position: queue.Position{Index: entry.Index},
		})
		if view.Err() != nil {
			return &Fault{Code: FaultCorrupt, Cause: view.Err()}
		}
		if err != nil {
			return &Fault{Code: FaultCorrupt, Cause: err}
		}
		if len(result.Items) != len(command.Items) {
			return &Fault{Code: FaultCorrupt, Cause: errors.New("ClaimBatch reducer 返回的结果项数量不匹配")}
		}
		if s.liveRoots != nil {
			plan, err = s.liveRoots.prepareMany(tx, batch, nil)
			if err != nil {
				return &Fault{Code: FaultApply, Cause: err}
			}
		}
		if err := s.applyBatch(tx, batch); err != nil {
			return err
		}
		if err := s.validateBatch(tx, batch); err != nil {
			return err
		}
		output = AppliedBatchCommand{Result: result, Effects: effects}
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
