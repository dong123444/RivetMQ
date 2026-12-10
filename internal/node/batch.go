package node

import (
	"context"

	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/partition"
	"github.com/dong123444/RivetMQ/internal/queue"
)

// ProposeBatchAuthorized 将真实作用域内的批次交给分区 owner 完成同步授权与追加。
func (r *Runtime) ProposeBatchAuthorized(ctx context.Context, session auth.Session, scope logcodec.Scope, command queue.BatchCommand) (partition.BatchProposal, error) {
	if err := r.externalReadyForUse(meta.AuthorityData); err != nil {
		return partition.BatchProposal{}, err
	}
	done, opCtx, err := r.beginDataOperation(ctx)
	if err != nil {
		return partition.BatchProposal{}, err
	}
	group, err := r.dataGroup(scope)
	if err != nil {
		done()
		return partition.BatchProposal{}, err
	}
	if err = r.ensureDataGroupAuthority(opCtx, group); err != nil {
		done()
		return partition.BatchProposal{}, err
	}
	proposal, proposeErr := group.runner.ProposeBatchAuthorized(opCtx, session, command)
	if proposal.Done == nil {
		// 没有真实 owner completion 时，调用没有占用 owner 侧的异步生命周期。
		// 同步的接纳前拒绝立即释放外部登记；未知结果必须携带真实 Done 才可保留。
		if proposeErr == nil {
			proposeErr = partition.ErrNotAdmitted
		}
		done()
		return partition.BatchProposal{}, proposeErr
	}
	// 有些接纳后失败会同时返回 ErrUnknown 和真实 Done。保留这两者，
	// 让调用方仍可观察 owner 的最终结果；外部操作登记只在 Done 到达后释放。
	return forwardBatchProposal(done, proposal), proposeErr
}

// forwardBatchProposal 只有读到 owner 的真实 Done 才释放 Runtime 外部操作登记。
func forwardBatchProposal(done func(), proposal partition.BatchProposal) partition.BatchProposal {
	result := make(chan partition.BatchOutcome, 1)
	go func() {
		defer done()
		outcome, ok := <-proposal.Done
		if !ok {
			outcome = partition.BatchOutcome{Err: partition.ErrUnknown}
		} else {
			outcome.Result = outcome.Result.Clone()
		}
		result <- outcome
		close(result)
	}()
	return partition.BatchProposal{Origin: proposal.Origin, Done: result}
}
