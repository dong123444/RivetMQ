package partition

import (
	"context"
	"errors"

	"github.com/dong123444/RivetMQ/internal/dataquery"
	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/storage"
	"go.etcd.io/raft/v3"
)

type serviceCapabilityOutcome struct {
	result storage.AppliedServiceCapability
	err    error
}

type serviceCapabilityProposal struct {
	origin logcodec.Origin
	done   <-chan serviceCapabilityOutcome
}

type pendingServiceCapability struct {
	ctx             context.Context
	done            chan serviceCapabilityOutcome
	stopCancel      func() bool
	unknownNotified bool
}

// ServiceCapabilityObservation是内部控制事实，不是业务READY或签名多数派证书。
type ServiceCapabilityObservation struct {
	Nonce      [16]byte
	Input      queue.ServiceCapabilityInput
	Proof      DataReadProof
	State      storage.ReplicaState
	Fence      *queue.ServiceFenceRecord
	Capability *queue.ServiceCapabilityRecord
	Current    bool
}

type serviceCapabilityRead struct {
	input queue.ServiceCapabilityInput
	nonce [16]byte
}

// ObserveServiceCapability每次建立新的ReadIndex；不复用安装完成或缓存quorum。
func (r *Runner) ObserveServiceCapability(ctx context.Context, input queue.ServiceCapabilityInput, nonce [16]byte) (ServiceCapabilityObservation, error) {
	if r == nil || ctx == nil || nonce == ([16]byte{}) || input.Validate() != nil {
		return ServiceCapabilityObservation{}, ErrNotAdmitted
	}
	stop := context.AfterFunc(ctx, r.notifyDataReadOwner)
	defer stop()
	reply, err := r.call(ownerRequest{kind: requestServiceCapabilityObservation, ctx: ctx, startedAt: r.options.Clock.Now(), query: dataquery.Query{Consistency: dataquery.ConsistencyLinearizable}, capabilityRead: &serviceCapabilityRead{input: input, nonce: nonce}})
	return reply.serviceCapabilityObservation, err
}

func (r *Runner) beginServiceCapabilityObservation(request ownerRequest) ownerReply {
	read := request.capabilityRead
	if read == nil || read.nonce == ([16]byte{}) || read.input.Validate() != nil || !r.capabilityTargetMatches(read.input.Target) {
		return ownerReply{err: ErrNotAdmitted}
	}
	return r.registerDataRead(&pendingDataRead{request: request})
}

func (r *Runner) releaseServiceCapabilityObservation(read *serviceReadIO) ownerReply {
	query := read.query
	pending := query.pending
	observed := query.capability
	status := r.node.Status()
	if observed == nil || !r.capabilityTargetMatches(observed.Input.Target) || query.state != r.state || !r.serviceReadStampCurrent(read.stamp) || pending.read == 0 || observed.State.Meta.AppliedIndex < pending.read || observed.State.Meta.AppliedIndex > status.Commit || observed.State.Queue.QueueUID != r.identity.Scope.QueueUID || observed.State.Queue.PartitionUID != r.identity.Scope.PartitionUID || observed.State.Queue.OwnerGroupUID != r.identity.Scope.OwnerGroupUID || uint64(observed.State.Queue.Fence.Epoch) != observed.Input.Target.LifecycleEpoch {
		return ownerReply{err: ErrNotReady}
	}
	proof := pending.proof
	proof.ReadIndex, proof.AppliedIndex, proof.CommitIndex = pending.read, observed.State.Meta.AppliedIndex, status.Commit
	observed.Proof = proof
	in := observed.Input
	execution := queue.ServiceExecution{Token: in.Fence.Token, ClaimActionID: in.Fence.ClaimActionID, ClaimPosition: in.Fence.ClaimPosition, GrantActionID: in.GrantActionID, GrantPosition: in.GrantPosition, Target: in.Target}
	observed.Current = queue.ValidateServiceExecution(observed.Fence, observed.Capability, execution)
	return ownerReply{serviceCapabilityObservation: *observed}
}

// InstallServiceCapability仅供已核验Meta来源的内部控制面调用，不接受普通业务来源。
// 等待发生在调用者；owner只接纳、提议和完成，UNKNOWN不自动重发。
func (r *Runner) InstallServiceCapability(ctx context.Context, input queue.ServiceCapabilityInput) (storage.AppliedServiceCapability, error) {
	if r == nil || ctx == nil || input.Validate() != nil || !r.capabilityTargetScopeMatches(input.Target) {
		return storage.AppliedServiceCapability{}, ErrNotAdmitted
	}
	if err := ctx.Err(); err != nil {
		return storage.AppliedServiceCapability{}, errors.Join(ErrNotAdmitted, err)
	}
	sequence := r.sequence.Add(1)
	if sequence == 0 {
		r.fail(&storage.Fault{Code: storage.FaultStopped})
		return storage.AppliedServiceCapability{}, ErrStopped
	}
	frame, err := logcodec.Encode(logcodec.Frame{Kind: logcodec.KindServiceCapability, Scope: r.identity.Scope, Origin: logcodec.Origin{ReplicaID: r.identity.ReplicaID, RunID: r.directory.RunID(), Sequence: sequence}, ServiceCapability: &input})
	if err != nil {
		return storage.AppliedServiceCapability{}, errors.Join(ErrNotAdmitted, err)
	}
	reply, err := r.call(ownerRequest{kind: requestServiceCapability, ctx: ctx, frame: frame})
	if err != nil {
		return storage.AppliedServiceCapability{}, err
	}
	select {
	case out := <-reply.serviceCapabilityProposal.done:
		return out.result, out.err
	case <-ctx.Done():
		return storage.AppliedServiceCapability{}, errors.Join(ErrUnknown, ctx.Err())
	case <-r.done:
		return storage.AppliedServiceCapability{}, errors.Join(ErrUnknown, ErrStopped)
	}
}

func (r *Runner) admitServiceCapability(request ownerRequest) (serviceCapabilityProposal, error) {
	frame, err := logcodec.Decode(request.frame)
	if err != nil || frame.Kind != logcodec.KindServiceCapability || frame.Scope != r.identity.Scope || frame.Origin.ReplicaID != r.identity.ReplicaID || frame.Origin.RunID != r.directory.RunID() || frame.Origin.Sequence == 0 || !r.capabilityTargetMatches(frame.ServiceCapability.Target) {
		return serviceCapabilityProposal{}, errors.Join(ErrNotAdmitted, err)
	}
	if len(r.serviceFencePending)+len(r.serviceCapabilityPending) >= maxPendingServiceFences {
		return serviceCapabilityProposal{}, ErrNotAdmitted
	}
	status := r.node.Status()
	if status.RaftState != raft.StateLeader {
		return serviceCapabilityProposal{}, ErrNotLeader
	}
	meta, _, err := r.state.CommittedView()
	if err != nil {
		return serviceCapabilityProposal{}, err
	}
	term, err := r.memory.Term(status.Commit)
	if err != nil || !r.timerReady || meta.GenesisPosition.Index == 0 || meta.AppliedIndex != status.Commit || term != status.Term {
		return serviceCapabilityProposal{}, ErrNotReady
	}
	done := make(chan serviceCapabilityOutcome, 1)
	err = r.runtime.run(request.epoch, func() error {
		if err := request.ctx.Err(); err != nil {
			return errors.Join(ErrNotAdmitted, err)
		}
		if err := r.node.Propose(request.frame); err != nil {
			return errors.Join(ErrNotAdmitted, err)
		}
		if r.serviceCapabilityPending == nil {
			r.serviceCapabilityPending = make(map[logcodec.Origin]pendingServiceCapability)
		}
		r.serviceCapabilityPending[frame.Origin] = pendingServiceCapability{ctx: request.ctx, done: done, stopCancel: context.AfterFunc(request.ctx, r.signalBatchCancel)}
		return nil
	})
	if err != nil {
		return serviceCapabilityProposal{}, err
	}
	return serviceCapabilityProposal{origin: frame.Origin, done: done}, nil
}

func (r *Runner) capabilityTargetScopeMatches(t queue.ServiceTarget) bool {
	s := r.identity.Scope
	return t.ClusterUID == s.ClusterUID && t.QueueUID == s.QueueUID && t.PartitionUID == s.PartitionUID && t.OwnerGroupUID == s.OwnerGroupUID
}

// 由 owner 复核最新 Meta 绑定与原生放置 floor，不能用启动时的静态代次挡住切换后的授权。
func (r *Runner) capabilityTargetMatches(target queue.ServiceTarget) bool {
	if !r.capabilityTargetScopeMatches(target) {
		return false
	}
	if r.dataTarget.Validate() != nil {
		return target.PlacementEpoch == r.options.PlacementEpoch
	}
	if target != r.dataTarget {
		return false
	}
	m, _, err := r.state.CommittedView()
	return err == nil && (m.Membership.Phase == 0 || m.Membership.Floor == target)
}

func (r *Runner) completeServiceCapability(origin logcodec.Origin, result storage.AppliedServiceCapability) {
	p, found := r.serviceCapabilityPending[origin]
	if !found {
		return
	}
	delete(r.serviceCapabilityPending, origin)
	if p.stopCancel != nil {
		p.stopCancel()
	}
	if p.unknownNotified {
		return
	}
	out := serviceCapabilityOutcome{result: result}
	if err := p.ctx.Err(); err != nil {
		out = serviceCapabilityOutcome{err: errors.Join(ErrUnknown, err)}
	}
	p.done <- out
}

func (r *Runner) completeCanceledServiceCapabilities() {
	for origin, p := range r.serviceCapabilityPending {
		if p.unknownNotified || p.ctx.Err() == nil {
			continue
		}
		p.done <- serviceCapabilityOutcome{err: errors.Join(ErrUnknown, p.ctx.Err())}
		p.unknownNotified = true
		r.serviceCapabilityPending[origin] = p
	}
}

func (r *Runner) abandonServiceCapabilityPending() {
	for origin, p := range r.serviceCapabilityPending {
		if p.stopCancel != nil {
			p.stopCancel()
		}
		if !p.unknownNotified {
			p.done <- serviceCapabilityOutcome{err: ErrUnknown}
		}
		delete(r.serviceCapabilityPending, origin)
	}
}

// dataExecutionSource用于在线和恢复同一分派边界；缺来源的旧业务日志不能被当成拒绝后静默丢弃。
func dataExecutionSource(frame logcodec.Frame) (queue.DataExecutionSource, error) {
	var kind queue.CommandKind
	switch frame.Kind {
	case logcodec.KindCommand:
		if frame.Command == nil {
			return queue.DataExecutionSource{}, &storage.Fault{Code: storage.FaultCorrupt}
		}
		kind = frame.Command.Kind
	case logcodec.KindBatch:
		if frame.Batch == nil {
			return queue.DataExecutionSource{}, &storage.Fault{Code: storage.FaultCorrupt}
		}
		kind = frame.Batch.Kind
	case logcodec.KindClaimBatch:
		kind = queue.CmdClaim
	default:
		return queue.DataExecutionSource{}, &storage.Fault{Code: storage.FaultCorrupt}
	}
	if frame.ExecutionSource != nil {
		source := *frame.ExecutionSource
		if source.Service != nil {
			execution := *source.Service
			source.Service = &execution
		}
		if err := source.Validate(kind); err != nil {
			return queue.DataExecutionSource{}, &storage.Fault{Code: storage.FaultCorrupt, Cause: err}
		}
		return source, nil
	}
	// 既有系统帧只按固定内部kind识别；Publish/Claim/settlement不会由此获得豁免。
	source := queue.DataExecutionSource{SystemOperation: kind}
	if frame.Kind == logcodec.KindCommand && source.Validate(kind) == nil {
		return source, nil
	}
	return queue.DataExecutionSource{}, &storage.Fault{Code: storage.FaultUnsupported, Cause: errors.New("业务日志缺少服务授权来源")}
}
