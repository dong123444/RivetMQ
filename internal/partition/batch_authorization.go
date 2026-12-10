package partition

import (
	"context"
	"errors"

	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/queue"
)

// ProposeBatchAuthorized 通过已安装权限快照提交一条批次命令。
func (r *Runner) ProposeBatchAuthorized(ctx context.Context, session auth.Session, command queue.BatchCommand) (BatchProposal, error) {
	if r == nil || r.options.AuthGate == nil || ctx == nil || ctx.Err() != nil {
		return BatchProposal{}, ErrNotAdmitted
	}
	if command.QueueUID != r.identity.Scope.QueueUID || command.PartitionUID != r.identity.Scope.PartitionUID {
		return BatchProposal{}, auth.ErrPermissionDenied
	}
	if _, err := auth.PermissionsForQueueCommand(command.Kind); err != nil {
		return BatchProposal{}, err
	}
	var policyGeneration uint64
	if command.Kind == queue.CmdPublishBatch {
		if command.Publish == nil {
			return BatchProposal{}, ErrNotAdmitted
		}
		proof, generation, err := r.policyGate.candidate(r.Status())
		if err != nil {
			return BatchProposal{}, err
		}
		// 仅浅复制固定结构以覆盖调用方策略，正文仍在预算检查后深复制。
		publish := *command.Publish
		publish.Policy = proof.Policy
		command.Publish = &publish
		policyGeneration = generation
	}
	if err := logcodec.CheckBatchCommandBudget(command); err != nil {
		return BatchProposal{}, errors.Join(ErrNotAdmitted, err)
	}
	return r.proposeBatchOwned(ctx, command, session, true, policyGeneration)
}
