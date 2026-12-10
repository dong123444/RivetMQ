package logcodec

import "github.com/dong123444/RivetMQ/internal/queue"

// v1FrameDTO 固定旧帧的字段顺序和空 payload 表示，不随 Frame 扩展而变化。
type v1FrameDTO struct {
	Kind    FrameKind
	Scope   Scope
	Origin  Origin
	Genesis *Genesis
	Command *v1CommandDTO
}

// v1CommandDTO 固定旧 Command 的字段顺序与全部 nil payload 字段。
type v1CommandDTO struct {
	Kind         queue.CommandKind
	QueueUID     queue.QueueUID
	PartitionUID queue.PartitionUID
	EntryID      queue.EntryID
	Generation   uint64
	Publish      *queue.PublishInput
	Claim        *queue.ClaimInput
	Renew        *queue.RenewInput
	ACK          *queue.ACKInput
	Expire       *queue.ExpireInput
	NACK         *queue.NACKInput
	RetryReady   *queue.RetryReadyInput
	Fence        *queue.QueueFenceInput
	Admin        *queue.AdminInput
	Eligible     *queue.MarkRedriveEligibleInput
	Prune        *queue.PruneInput
}

func toV1FrameDTO(frame Frame) v1FrameDTO {
	dto := v1FrameDTO{Kind: frame.Kind, Scope: frame.Scope, Origin: frame.Origin, Genesis: frame.Genesis}
	if frame.Command != nil {
		command := frame.Command
		dto.Command = &v1CommandDTO{
			Kind: command.Kind, QueueUID: command.QueueUID, PartitionUID: command.PartitionUID,
			EntryID: command.EntryID, Generation: command.Generation,
			Publish: command.Publish, Claim: command.Claim, Renew: command.Renew, ACK: command.ACK,
			Expire: command.Expire, NACK: command.NACK, RetryReady: command.RetryReady,
			Fence: command.Fence, Admin: command.Admin, Eligible: command.Eligible, Prune: command.Prune,
		}
	}
	return dto
}

func fromV1FrameDTO(dto v1FrameDTO) Frame {
	frame := Frame{Kind: dto.Kind, Scope: dto.Scope, Origin: dto.Origin, Genesis: dto.Genesis}
	if dto.Command != nil {
		command := dto.Command
		frame.Command = &queue.Command{
			Kind: command.Kind, QueueUID: command.QueueUID, PartitionUID: command.PartitionUID,
			EntryID: command.EntryID, Generation: command.Generation,
			Publish: command.Publish, Claim: command.Claim, Renew: command.Renew, ACK: command.ACK,
			Expire: command.Expire, NACK: command.NACK, RetryReady: command.RetryReady,
			Fence: command.Fence, Admin: command.Admin, Eligible: command.Eligible, Prune: command.Prune,
		}
	}
	return frame
}
