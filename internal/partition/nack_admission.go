package partition

import (
	"context"
	"crypto/sha256"
	"errors"
	"math"
	"time"

	"github.com/dong123444/RivetMQ/internal/apicontract"
	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/queue"
)

// ProposeNACKBatchAuthorized 将规范化的客户端 NACK settlement 交给分区 owner。
func (r *Runner) ProposeNACKBatchAuthorized(ctx context.Context, session auth.Session, settlements []apicontract.Settlement) (BatchProposal, error) {
	return r.proposeSettlementBatchAuthorized(ctx, session, settlements, apicontract.SettlementNACKRetryable, apicontract.SettlementNACKPermanent)
}

// ProposeRenewBatchAuthorized 将规范化的客户端续租 settlement 交给分区 owner。
func (r *Runner) ProposeRenewBatchAuthorized(ctx context.Context, session auth.Session, settlements []apicontract.Settlement) (BatchProposal, error) {
	return r.proposeSettlementBatchAuthorized(ctx, session, settlements, apicontract.SettlementRenew)
}

func (r *Runner) proposeSettlementBatchAuthorized(ctx context.Context, session auth.Session, settlements []apicontract.Settlement, kinds ...apicontract.SettlementKind) (BatchProposal, error) {
	if r == nil || ctx == nil || ctx.Err() != nil || r.options.AuthGate == nil || len(settlements) < 1 || len(settlements) > apicontract.MaxBatchMessages {
		return BatchProposal{}, ErrNotAdmitted
	}
	var target apicontract.Target
	for i, settlement := range settlements {
		allowed := false
		for _, kind := range kinds {
			allowed = allowed || settlement.Kind() == kind
		}
		if !allowed {
			return BatchProposal{}, ErrNotAdmitted
		}
		if i == 0 {
			target = settlement.Target()
		} else if settlement.Target() != target {
			return BatchProposal{}, ErrNotAdmitted
		}
	}
	// 当前布局会随副本替换更新，只在分区 owner 内读取。
	if string(target.ClusterUID) != r.identity.Scope.ClusterUID || target.QueueUID != r.identity.Scope.QueueUID || target.PartitionUID != r.identity.Scope.PartitionUID || target.PlacementEpoch == 0 {
		return BatchProposal{}, auth.ErrPermissionDenied
	}
	owned := append([]apicontract.Settlement(nil), settlements...)
	reply, err := r.callSynchronous(ownerRequest{kind: requestProposeSettlementBatch, ctx: ctx, session: session, settlements: owned})
	return reply.batchProposal, err
}

func (r *Runner) proposeSettlementBatchOwner(request ownerRequest) ownerReply {
	if r == nil || request.ctx == nil || request.ctx.Err() != nil || r.options.AuthGate == nil || len(request.settlements) < 1 || len(request.settlements) > apicontract.MaxBatchMessages {
		return ownerReply{err: ErrNotAdmitted}
	}
	if !r.runtime.enabled.Load() || request.epoch != r.runtime.epoch() {
		return ownerReply{err: ErrStopped}
	}

	first := request.settlements[0]
	if string(first.Target().ClusterUID) != r.identity.Scope.ClusterUID || first.Target().QueueUID != r.identity.Scope.QueueUID || first.Target().PartitionUID != r.identity.Scope.PartitionUID || first.Target().PlacementEpoch != r.claimPlacementEpoch() {
		return ownerReply{err: auth.ErrPermissionDenied}
	}
	isNACK := first.Kind() == apicontract.SettlementNACKRetryable || first.Kind() == apicontract.SettlementNACKPermanent
	if !isNACK && first.Kind() != apicontract.SettlementRenew {
		return ownerReply{err: ErrNotAdmitted}
	}
	commandKind := queue.CmdRenewBatch
	if isNACK {
		commandKind = queue.CmdNACKBatch
	}

	// 先完成 QueueConsume 检查，再读取任何任务、租约或回执字段。
	facts, err := r.state.ReplicaState()
	if err != nil {
		return ownerReply{err: err}
	}
	if facts.Queue.QueueUID != r.identity.Scope.QueueUID || facts.Queue.PartitionUID != r.identity.Scope.PartitionUID || facts.Queue.OwnerGroupUID != r.identity.Scope.OwnerGroupUID {
		return ownerReply{err: auth.ErrPermissionDenied}
	}
	// 替换副本只推进布局版本，队列生命周期由本地围栏独立证明。
	if _, err := r.dataServiceTarget(uint64(facts.Queue.Fence.Epoch), first.Target().PlacementEpoch); err != nil {
		return ownerReply{err: err}
	}
	permissions, err := auth.PermissionsForQueueCommand(commandKind)
	if err != nil {
		return ownerReply{err: err}
	}
	authAdmission := auth.Admission{Scope: auth.ScopeData, QueueUID: facts.Queue.QueueUID, PartitionUID: facts.Queue.PartitionUID, OwnerGroupUID: facts.Queue.OwnerGroupUID, LifecycleEpoch: uint64(facts.Queue.Fence.Epoch), Operation: commandKind, Permissions: permissions}
	if err := r.options.AuthGate.Admit(request.session, authAdmission, func() error { return nil }); err != nil {
		return ownerReply{err: err}
	}

	items := make([]settlementRead, len(request.settlements))
	for i, settlement := range request.settlements {
		target := settlement.Target()
		kindValid := settlement.Kind() == apicontract.SettlementRenew
		if isNACK {
			kindValid = settlement.Kind() == apicontract.SettlementNACKRetryable || settlement.Kind() == apicontract.SettlementNACKPermanent
		}
		if target != first.Target() || !kindValid {
			return ownerReply{err: ErrNotAdmitted}
		}
		id := settlement.EntryID()
		if id.PartitionUID != r.identity.Scope.PartitionUID || id.Validate() != nil {
			return ownerReply{err: ErrNotAdmitted}
		}
		rawToken := settlement.Token()
		if len(rawToken) != 32 {
			clear(rawToken)
			return ownerReply{err: ErrNotAdmitted}
		}
		items[i] = settlementRead{settlement: settlement, tokenHash: queue.TokenHash(sha256.Sum256(rawToken))}
		clear(rawToken)
	}
	if request.ctx.Err() != nil || !r.runtime.enabled.Load() || request.epoch != r.runtime.epoch() {
		return ownerReply{err: errors.Join(ErrNotAdmitted, request.ctx.Err(), ErrStopped)}
	}
	if err := r.state.Read(func(view queue.ReadView) error {
		for i := range items {
			id := items[i].settlement.EntryID()
			items[i].task, items[i].taskFound = view.Task(id)
			items[i].renewReceipt, items[i].renewReceiptFound = view.RenewReceipt(id)
		}
		return nil
	}); err != nil {
		return ownerReply{err: err}
	}
	if request.ctx.Err() != nil || !r.runtime.enabled.Load() || request.epoch != r.runtime.epoch() {
		return ownerReply{err: errors.Join(ErrNotAdmitted, request.ctx.Err(), ErrStopped)}
	}

	command := queue.BatchCommand{Kind: commandKind, QueueUID: r.identity.Scope.QueueUID, PartitionUID: r.identity.Scope.PartitionUID}
	if isNACK {
		input := &queue.NACKBatchInput{Items: make([]queue.NACKBatchItem, len(items))}
		for i, item := range items {
			settlement := item.settlement
			permanent := settlement.Kind() == apicontract.SettlementNACKPermanent
			nack := queue.NACKInput{TokenHash: item.tokenHash, ExpectedRevision: settlement.ExpectedRevision(), Reason: settlement.Reason()}
			if !permanent && item.taskFound && item.task.ID == settlement.EntryID() && item.task.Generation == settlement.Generation() && item.task.State == queue.StateLeased && item.task.HasActiveToken && item.task.ActiveTokenHash == item.tokenHash && item.task.LeaseRevision == settlement.ExpectedRevision() && item.task.DeliveryCount < item.task.Policy.MaxDeliveryAttempts && item.task.RetryGeneration < math.MaxUint64 {
				delay, delayErr := randomRetryDelay(item.task.Policy, item.task.DeliveryCount)
				if delayErr != nil {
					return ownerReply{err: delayErr}
				}
				nack.RetryDelay = delay
				nack.NextRetryGeneration = item.task.RetryGeneration + 1
			}
			input.Items[i] = queue.NACKBatchItem{EntryID: settlement.EntryID(), Generation: settlement.Generation(), Permanent: permanent, Input: nack}
		}
		command.NACK = input
	} else {
		input := &queue.RenewBatchInput{Items: make([]queue.RenewBatchItem, len(items))}
		for i, item := range items {
			settlement := item.settlement
			duration := 5 * time.Second
			if item.renewReceiptFound && item.renewReceipt.Generation == settlement.Generation() && item.renewReceipt.TokenHash == item.tokenHash && item.renewReceipt.FromRevision == settlement.ExpectedRevision() {
				duration = item.renewReceipt.Duration
			} else if item.taskFound && item.task.ID == settlement.EntryID() {
				duration = item.task.Policy.LeaseDuration
			}
			input.Items[i] = queue.RenewBatchItem{EntryID: settlement.EntryID(), Generation: settlement.Generation(), Input: queue.RenewInput{TokenHash: item.tokenHash, ExpectedRevision: settlement.ExpectedRevision(), LeaseDuration: duration}}
		}
		command.Renew = input
	}
	if err := logcodec.CheckBatchCommandBudget(command); err != nil {
		return ownerReply{err: errors.Join(ErrNotAdmitted, err)}
	}
	sequence := r.sequence.Add(1)
	if sequence == 0 {
		r.fail(ErrStopped)
		return ownerReply{err: ErrStopped}
	}
	origin := logcodec.Origin{ReplicaID: r.identity.ReplicaID, RunID: r.directory.RunID(), Sequence: sequence}
	frame, err := logcodec.Encode(logcodec.Frame{Kind: logcodec.KindBatch, Scope: r.identity.Scope, Origin: origin, Batch: &command})
	if err != nil {
		return ownerReply{err: errors.Join(ErrNotAdmitted, err)}
	}
	proposal, err := r.admitBatch(frame, request.ctx, request.epoch, request.session, true, 0)
	return ownerReply{batchProposal: proposal, err: err}
}

type settlementRead struct {
	settlement        apicontract.Settlement
	tokenHash         queue.TokenHash
	task              queue.TaskRecord
	taskFound         bool
	renewReceipt      queue.RenewReceipt
	renewReceiptFound bool
}
