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

const maxPendingServiceFences = 16

var ErrServiceRetirementFenceMissing = errors.New("退休围栏marker尚未安装")
var ErrServiceRetirementFenceBelowMinimum = errors.New("退休围栏marker低于挑战代次")

// serviceFenceProposal 仅属于分区内部控制路径，不是普通业务提议。
type serviceFenceProposal struct {
	Origin logcodec.Origin
	Done   <-chan serviceFenceOutcome
}

type serviceFenceOutcome struct {
	Result storage.AppliedServiceFence
	Err    error
}

// ServiceRetirementFenceObservation 是 Data owner 对退休marker的真实quorum观察。
type ServiceRetirementFenceObservation struct {
	Target queue.ServiceTarget
	Nonce  [16]byte
	Proof  DataReadProof
	State  storage.ReplicaState
	Fence  *queue.ServiceFenceRecord
}

type serviceRetirementFenceRead struct {
	target   queue.ServiceTarget
	node     string
	minEpoch uint64
	nonce    [16]byte
}

type pendingServiceFence struct {
	ctx             context.Context
	done            chan serviceFenceOutcome
	stopCancel      func() bool
	unknownNotified bool
}

// proposeServiceFence 尚未接到node或RPC，只接受本包受控的内部调用。
func (r *Runner) proposeServiceFence(ctx context.Context, input queue.ServiceFenceInput) (serviceFenceProposal, error) {
	if r == nil || ctx == nil {
		return serviceFenceProposal{}, ErrNotAdmitted
	}
	if err := ctx.Err(); err != nil {
		return serviceFenceProposal{}, errors.Join(ErrNotAdmitted, err)
	}
	if input.Validate() != nil || input.Token.ClusterUID != r.identity.Scope.ClusterUID {
		return serviceFenceProposal{}, ErrNotAdmitted
	}
	sequence := r.sequence.Add(1)
	if sequence == 0 {
		r.fail(&storage.Fault{Code: storage.FaultStopped})
		return serviceFenceProposal{}, ErrStopped
	}
	data, err := logcodec.Encode(logcodec.Frame{Kind: logcodec.KindServiceFence, Scope: r.identity.Scope, Origin: logcodec.Origin{ReplicaID: r.identity.ReplicaID, RunID: r.directory.RunID(), Sequence: sequence}, ServiceFence: &input})
	if err != nil {
		return serviceFenceProposal{}, errors.Join(ErrNotAdmitted, err)
	}
	reply, err := r.call(ownerRequest{kind: requestServiceFence, ctx: ctx, frame: data})
	return reply.serviceFenceProposal, err
}

func (r *Runner) admitServiceFence(request ownerRequest) (serviceFenceProposal, error) {
	frame, err := logcodec.Decode(request.frame)
	if err != nil || frame.Kind != logcodec.KindServiceFence || frame.Scope != r.identity.Scope || frame.Origin.ReplicaID != r.identity.ReplicaID || frame.Origin.RunID != r.directory.RunID() || frame.Origin.Sequence == 0 {
		return serviceFenceProposal{}, errors.Join(ErrNotAdmitted, err)
	}
	if request.retirementFenceTarget != nil {
		target := *request.retirementFenceTarget
		if target.Validate() != nil || !r.capabilityTargetMatches(target) || frame.ServiceFence == nil || target.ClusterUID != frame.ServiceFence.Token.ClusterUID || target.MetaGroupUID != frame.ServiceFence.Token.MetaGroupUID {
			return serviceFenceProposal{}, ErrNotAdmitted
		}
	}
	if len(r.serviceFencePending)+len(r.serviceCapabilityPending) >= maxPendingServiceFences {
		return serviceFenceProposal{}, ErrNotAdmitted
	}
	status := r.node.Status()
	if status.RaftState != raft.StateLeader {
		return serviceFenceProposal{}, ErrNotLeader
	}
	meta, err := r.state.Meta()
	if err != nil {
		r.fail(err)
		return serviceFenceProposal{}, err
	}
	term, err := r.memory.Term(status.Commit)
	if err != nil || !r.timerReady || meta.GenesisPosition.Index == 0 || meta.AppliedIndex != status.Commit || term != status.Term {
		return serviceFenceProposal{}, ErrNotReady
	}
	done := make(chan serviceFenceOutcome, 1)
	err = r.runtime.run(request.epoch, func() error {
		if err := request.ctx.Err(); err != nil {
			return errors.Join(ErrNotAdmitted, err)
		}
		if err := r.node.Propose(request.frame); err != nil {
			return errors.Join(ErrNotAdmitted, err)
		}
		if r.serviceFencePending == nil {
			r.serviceFencePending = make(map[logcodec.Origin]pendingServiceFence)
		}
		r.serviceFencePending[frame.Origin] = pendingServiceFence{ctx: request.ctx, done: done, stopCancel: context.AfterFunc(request.ctx, r.signalBatchCancel)}
		return nil
	})
	if err != nil {
		return serviceFenceProposal{}, err
	}
	return serviceFenceProposal{Origin: frame.Origin, Done: done}, nil
}

func serviceFenceUnknown(p pendingServiceFence) error {
	if p.ctx != nil && p.ctx.Err() != nil {
		return errors.Join(ErrUnknown, p.ctx.Err())
	}
	return ErrUnknown
}

func (r *Runner) completeServiceFence(origin logcodec.Origin, result storage.AppliedServiceFence) {
	p, found := r.serviceFencePending[origin]
	if !found {
		return
	}
	delete(r.serviceFencePending, origin)
	if p.stopCancel != nil {
		p.stopCancel()
	}
	if p.unknownNotified {
		return
	}
	outcome := serviceFenceOutcome{Result: result}
	if p.ctx != nil && p.ctx.Err() != nil {
		outcome = serviceFenceOutcome{Err: serviceFenceUnknown(p)}
	}
	select {
	case p.done <- outcome:
	default:
	}
}

// 取消后仍保留已接纳的容量，直到实际应用或owner确认失去领导/退出。
func (r *Runner) completeCanceledServiceFences() {
	r.completeCanceledServiceCapabilities()
	for origin, p := range r.serviceFencePending {
		if p.unknownNotified || p.ctx == nil || p.ctx.Err() == nil {
			continue
		}
		select {
		case p.done <- serviceFenceOutcome{Err: serviceFenceUnknown(p)}:
		default:
		}
		p.unknownNotified = true
		r.serviceFencePending[origin] = p
	}
}

// 只能由owner清理；已禁用的runtime也必须能收敛pending，不能再进入其guard。
func (r *Runner) abandonServiceFencePending() {
	r.abandonServiceCapabilityPending()
	for origin, p := range r.serviceFencePending {
		if p.stopCancel != nil {
			p.stopCancel()
		}
		if !p.unknownNotified {
			select {
			case p.done <- serviceFenceOutcome{Err: serviceFenceUnknown(p)}:
			default:
			}
		}
		delete(r.serviceFencePending, origin)
	}
}

func serviceFenceObservation(code queue.ServiceFenceCode) ObservationResult {
	if code == queue.ServiceFenceApplied || code == queue.ServiceFenceAlreadyApplied {
		return ObserveApplied
	}
	return ObserveRejected
}

// InstallServiceRetirementFence 只追加不产生DATA capability的身份marker。
func (r *Runner) InstallServiceRetirementFence(ctx context.Context, target queue.ServiceTarget, input queue.ServiceFenceInput) (storage.AppliedServiceFence, error) {
	if r == nil || ctx == nil || target.Validate() != nil || input.Validate() != nil ||
		!r.capabilityTargetMatches(target) ||
		target.ClusterUID != input.Token.ClusterUID || target.MetaGroupUID != input.Token.MetaGroupUID {
		return storage.AppliedServiceFence{}, ErrNotAdmitted
	}
	if err := ctx.Err(); err != nil {
		return storage.AppliedServiceFence{}, errors.Join(ErrNotAdmitted, err)
	}
	sequence := r.sequence.Add(1)
	if sequence == 0 {
		r.fail(&storage.Fault{Code: storage.FaultStopped})
		return storage.AppliedServiceFence{}, ErrStopped
	}
	frame, err := logcodec.Encode(logcodec.Frame{Kind: logcodec.KindServiceFence, Scope: r.identity.Scope, Origin: logcodec.Origin{ReplicaID: r.identity.ReplicaID, RunID: r.directory.RunID(), Sequence: sequence}, ServiceFence: &input})
	if err != nil {
		return storage.AppliedServiceFence{}, errors.Join(ErrNotAdmitted, err)
	}
	targetCopy := target
	reply, err := r.call(ownerRequest{kind: requestServiceFence, ctx: ctx, frame: frame, retirementFenceTarget: &targetCopy})
	if err != nil {
		return storage.AppliedServiceFence{}, err
	}
	p := reply.serviceFenceProposal
	select {
	case out := <-p.Done:
		return out.Result, out.Err
	case <-ctx.Done():
		return storage.AppliedServiceFence{}, errors.Join(ErrUnknown, ctx.Err())
	case <-r.done:
		return storage.AppliedServiceFence{}, errors.Join(ErrUnknown, ErrStopped)
	}
}

// ObserveServiceRetirementFence 每次都通过新的Raft ReadIndex读取marker。
func (r *Runner) ObserveServiceRetirementFence(ctx context.Context, target queue.ServiceTarget, node string, minEpoch uint64, nonce [16]byte) (ServiceRetirementFenceObservation, error) {
	if r == nil || ctx == nil || target.Validate() != nil || node == "" || minEpoch == 0 || nonce == ([16]byte{}) || !r.capabilityTargetMatches(target) {
		return ServiceRetirementFenceObservation{}, ErrNotAdmitted
	}
	stop := context.AfterFunc(ctx, r.notifyDataReadOwner)
	defer stop()
	reply, err := r.call(ownerRequest{kind: requestServiceRetirementFenceObservation, ctx: ctx, startedAt: r.options.Clock.Now(), query: dataquery.Query{Consistency: dataquery.ConsistencyLinearizable}, retirementRead: &serviceRetirementFenceRead{target: target, node: node, minEpoch: minEpoch, nonce: nonce}})
	return reply.serviceRetirementObservation, err
}

func (r *Runner) beginServiceRetirementFenceObservation(request ownerRequest) ownerReply {
	read := request.retirementRead
	if read == nil || read.node == "" || read.target.Validate() != nil || read.minEpoch == 0 || read.nonce == ([16]byte{}) || !r.capabilityTargetMatches(read.target) {
		return ownerReply{err: ErrNotAdmitted}
	}
	return r.registerDataRead(&pendingDataRead{request: request})
}

func (r *Runner) releaseServiceRetirementFenceObservation(read *serviceReadIO) ownerReply {
	query, req := read.query, read.request.retirementRead
	status := r.node.Status()
	if req == nil || !r.capabilityTargetMatches(req.target) || query.state != r.state || !r.serviceReadStampCurrent(read.stamp) || query.pending.read == 0 ||
		query.meta.AppliedIndex < query.pending.read || query.meta.AppliedIndex > status.Commit || status.RaftState != raft.StateLeader || status.Term != read.term || status.Term != r.leaderTerm || r.session != read.session {
		return ownerReply{err: ErrNotReady}
	}
	conf := query.meta.ConfState
	if storage.ValidateRaftConfState(conf) != nil || !peerConfMember(conf, r.identity.ReplicaID) {
		return ownerReply{err: ErrNotReady}
	}
	if query.queue.QueueUID != req.target.QueueUID || query.queue.PartitionUID != req.target.PartitionUID || query.queue.OwnerGroupUID != req.target.OwnerGroupUID || uint64(query.queue.Fence.Epoch) != req.target.LifecycleEpoch || query.meta.Membership.LastPosition().Index > query.pending.read {
		return ownerReply{err: ErrNotReady}
	}
	if query.retirementFence == nil {
		return ownerReply{err: ErrServiceRetirementFenceMissing}
	}
	if query.retirementFence.Token.NodeUID != req.node || query.retirementFence.Token.ClusterUID != req.target.ClusterUID || query.retirementFence.Token.MetaGroupUID != req.target.MetaGroupUID || query.retirementFence.InstalledPosition.Index > query.pending.read || query.retirementFence.Validate() != nil {
		return ownerReply{err: ErrNotReady}
	}
	if query.retirementFence.Token.Epoch < req.minEpoch {
		return ownerReply{err: ErrServiceRetirementFenceBelowMinimum}
	}
	proof := query.pending.proof
	proof.ReadIndex, proof.AppliedIndex, proof.CommitIndex = query.pending.read, query.meta.AppliedIndex, status.Commit
	return ownerReply{serviceRetirementObservation: ServiceRetirementFenceObservation{Target: req.target, Nonce: req.nonce, Proof: proof, State: storage.ReplicaState{Meta: query.meta, Queue: query.queue}, Fence: query.retirementFence}}
}
