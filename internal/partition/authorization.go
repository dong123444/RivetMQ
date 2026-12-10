package partition

import (
	"context"
	"errors"

	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/storage"
)

// ProposeAuthorized 将 API Key session 与实际队列命令一起提交到分区 owner。
func (r *Runner) ProposeAuthorized(ctx context.Context, session auth.Session, command queue.Command) (Proposal, error) {
	if r == nil || r.options.AuthGate == nil || ctx == nil || ctx.Err() != nil {
		return Proposal{}, ErrNotAdmitted
	}
	if command.QueueUID != r.identity.Scope.QueueUID || command.PartitionUID != r.identity.Scope.PartitionUID {
		return Proposal{}, auth.ErrPermissionDenied
	}
	if _, err := auth.PermissionsForQueueCommand(command.Kind); err != nil {
		return Proposal{}, err
	}
	var policyGeneration uint64
	if command.Kind == queue.CmdPublish || command.Kind == queue.CmdRedrive || command.Kind == queue.CmdForceRedrive {
		proof, generation, err := r.policyGate.candidate(r.Status())
		if err != nil {
			return Proposal{}, err
		}
		policyGeneration = generation
		switch command.Kind {
		case queue.CmdPublish:
			if command.Publish == nil {
				return Proposal{}, ErrNotAdmitted
			}
			input := *command.Publish
			input.Envelope = cloneAuthorizedEnvelope(input.Envelope)
			input.Policy = proof.Policy
			command.Publish = &input
		case queue.CmdRedrive, queue.CmdForceRedrive:
			if command.Admin == nil {
				return Proposal{}, ErrNotAdmitted
			}
			input := *command.Admin
			input.NewPolicy = proof.Policy
			input.Audit.Principal = session.Principal()
			command.Admin = &input
		}
	} else if command.Admin != nil {
		input := *command.Admin
		input.Audit.Principal = session.Principal()
		command.Admin = &input
	}
	if err := command.Validate(); err != nil {
		return Proposal{}, errors.Join(ErrNotAdmitted, err)
	}
	seq := r.sequence.Add(1)
	if seq == 0 {
		r.runtime.disable(storage.FaultStopped)
		return Proposal{}, ErrStopped
	}
	frame, err := logcodec.Encode(logcodec.Frame{Kind: logcodec.KindCommand, Scope: r.identity.Scope, Origin: logcodec.Origin{ReplicaID: r.identity.ReplicaID, RunID: r.directory.RunID(), Sequence: seq}, Command: &command})
	if err != nil {
		return Proposal{}, errors.Join(ErrNotAdmitted, err)
	}
	reply, err := r.call(ownerRequest{kind: requestPropose, ctx: ctx, frame: frame, session: session, authorized: true, policyGeneration: policyGeneration})
	return reply.proposal, err
}

func cloneAuthorizedEnvelope(envelope queue.MessageEnvelope) queue.MessageEnvelope {
	envelope.Body = append([]byte(nil), envelope.Body...)
	envelope.Metadata.Headers = append([]queue.Header(nil), envelope.Metadata.Headers...)
	return envelope
}

// ReadBodyAuthorized 在 owner 内以实际队列状态完成读取授权和释放前复检。
func (r *Runner) ReadBodyAuthorized(ctx context.Context, session auth.Session, id queue.EntryID) ([]byte, error) {
	if r == nil || r.options.AuthGate == nil || ctx == nil || ctx.Err() != nil {
		return nil, ErrNotAdmitted
	}
	if id.PartitionUID != r.identity.Scope.PartitionUID {
		return nil, auth.ErrPermissionDenied
	}
	stop := context.AfterFunc(ctx, r.notifyDataReadOwner)
	defer stop()
	reply, err := r.call(ownerRequest{kind: requestReadBodyAuthorized, ctx: ctx, entryID: id, session: session})
	if err != nil {
		return nil, err
	}
	return append([]byte(nil), reply.body...), nil
}
