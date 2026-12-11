package partition

import (
	"context"
	"errors"

	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/dataquery"
	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/queue"
)

// DataReadProof 绑定Data查询结果及产生该结果的副本状态。
type DataReadProof struct {
	Scope         logcodec.Scope
	ReplicaID     uint64
	RunID         [16]byte
	RequestID     [16]byte
	LeaderSession uint64
	RuntimeEpoch  uint64
	ObservedTerm  uint64
	CommitIndex   uint64
	AppliedIndex  uint64
	ReadIndex     uint64
	Consistency   dataquery.Consistency
	Value         dataquery.Value
}

// ReadData 通过owner安全点执行读取；取消后等待owner确认reply收敛。
func (r *Runner) ReadData(ctx context.Context, q dataquery.Query) (DataReadProof, error) {
	return r.readData(ctx, auth.Session{}, q, false)
}

func (r *Runner) readData(ctx context.Context, session auth.Session, q dataquery.Query, authorized bool) (DataReadProof, error) {
	return r.readDataWithLifecycle(ctx, session, q, authorized, 0)
}

// ReadPartitionSummary只读取六态计数，调用节点负责管理权限的前置和最终复检。
// 固定查询不接收任意kind或消息标识，且释放前核对真实持久队列生命周期。
func (r *Runner) ReadPartitionSummary(ctx context.Context, consistency dataquery.Consistency, lifecycle uint64) (DataReadProof, error) {
	if lifecycle == 0 {
		return DataReadProof{}, auth.ErrPermissionDenied
	}
	proof, err := r.readDataWithLifecycle(ctx, auth.Session{}, dataquery.Query{Kind: dataquery.KindPartitionStatus, Consistency: consistency}, false, lifecycle)
	// 队首位置供 Broker 内部观测使用，管理摘要只释放六态计数。
	proof.Value.ReadyHead = queue.Position{}
	proof.Value.ReadyHeadKnown = false
	return proof, err
}

func (r *Runner) readDataWithLifecycle(ctx context.Context, session auth.Session, q dataquery.Query, authorized bool, lifecycle uint64) (DataReadProof, error) {
	if ctx == nil {
		return DataReadProof{}, errors.New("读取context不能为空")
	}
	if err := q.Validate(); err != nil {
		return DataReadProof{}, err
	}
	if err := ctx.Err(); err != nil {
		return DataReadProof{}, err
	}
	startedAt := r.options.Clock.Now()
	request := ownerRequest{kind: requestDataRead, ctx: ctx, epoch: r.runtime.epoch(), startedAt: startedAt, query: q.Clone(), session: session, dataReadAuthorized: authorized, statusLifecycleEpoch: lifecycle, reply: make(chan ownerReply, 1)}
	stop := context.AfterFunc(ctx, r.notifyDataReadOwner)
	defer stop()
	select {
	case r.inbox <- request:
	case <-r.ownerQuiesced:
		return DataReadProof{}, ErrStopped
	case <-r.done:
		return DataReadProof{}, ErrStopped
	default:
		return DataReadProof{}, ErrNotAdmitted
	}
	for {
		select {
		case reply := <-request.reply:
			return reply.dataRead, reply.err
		case <-r.ownerQuiesced:
			select {
			case reply := <-request.reply:
				return reply.dataRead, reply.err
			default:
				return DataReadProof{}, ErrStopped
			}
		case <-r.done:
			select {
			case reply := <-request.reply:
				return reply.dataRead, reply.err
			default:
				return DataReadProof{}, ErrStopped
			}
		}
	}
}
