package logcodec

import (
	"time"

	"github.com/dong123444/RivetMQ/internal/queue"
)

// v2 DTO 独立冻结旧 BATCH 的 frame 与命令字段顺序。
type v2FrameDTO struct {
	Kind    FrameKind
	Scope   v2ScopeDTO
	Origin  v2OriginDTO
	Genesis *v2GenesisDTO
	Command *v1CommandDTO
	Batch   *v2BatchCommandDTO
}

type v2ScopeDTO struct {
	ClusterUID    string
	QueueUID      queue.QueueUID
	OwnerGroupUID queue.OwnerGroupUID
	PartitionUID  queue.PartitionUID
}

type v2OriginDTO struct {
	ReplicaID uint64
	RunID     [16]byte
	Sequence  uint64
}

type v2GenesisDTO struct {
	Scope        v2ScopeDTO
	InitialPeers []uint64
}

type v2BatchCommandDTO struct {
	Kind         queue.CommandKind
	QueueUID     queue.QueueUID
	PartitionUID queue.PartitionUID
	Publish      *v2PublishBatchInputDTO
	ACK          *v2ACKBatchInputDTO
	Renew        *v2RenewBatchInputDTO
	NACK         *v2NACKBatchInputDTO
}

type v2PublishBatchInputDTO struct {
	Envelopes []v2MessageEnvelopeDTO
	Policy    v2TaskPolicyDTO
}

type v2MessageEnvelopeDTO struct {
	Metadata v2EnvelopeMetadataDTO
	Body     []byte
}

type v2EnvelopeMetadataDTO struct {
	MessageID       string
	RoutingKey      string
	ContentType     string
	CorrelationID   string
	BusinessVersion uint64
	Headers         []queue.Header
	ProducedAt      string
	TraceParent     string
	TraceState      string
}

type v2TaskPolicyDTO struct {
	PolicyVersion           uint64
	MaxDeliveryAttempts     uint32
	LeaseDuration           time.Duration
	RetryAlgorithm          string
	RetryBaseDelay          time.Duration
	RetryMultiplier         uint32
	RetryMaxDelay           time.Duration
	TerminalResultRetention time.Duration
	RedriveCooldown         time.Duration
	MaxMessageBytes         uint32
}

type v2ACKBatchInputDTO struct{ Items []v2ACKBatchItemDTO }
type v2ACKBatchItemDTO struct {
	EntryID    queue.EntryID
	Generation uint64
	TokenHash  queue.TokenHash
}
type v2RenewBatchInputDTO struct{ Items []v2RenewBatchItemDTO }
type v2RenewBatchItemDTO struct {
	EntryID    queue.EntryID
	Generation uint64
	Input      v2RenewInputDTO
}
type v2RenewInputDTO struct {
	TokenHash        queue.TokenHash
	ExpectedRevision uint64
	LeaseDuration    time.Duration
}
type v2NACKBatchInputDTO struct{ Items []v2NACKBatchItemDTO }
type v2NACKBatchItemDTO struct {
	EntryID    queue.EntryID
	Generation uint64
	Permanent  bool
	Input      v2NACKInputDTO
}
type v2NACKInputDTO struct {
	TokenHash           queue.TokenHash
	ExpectedRevision    uint64
	RetryDelay          time.Duration
	NextRetryGeneration uint64
	Reason              string
}

func toV2FrameDTO(frame Frame) v2FrameDTO {
	dto := v2FrameDTO{Kind: frame.Kind, Scope: toV2Scope(frame.Scope), Origin: v2OriginDTO{ReplicaID: frame.Origin.ReplicaID, RunID: frame.Origin.RunID, Sequence: frame.Origin.Sequence}}
	if frame.Genesis != nil {
		dto.Genesis = &v2GenesisDTO{Scope: toV2Scope(frame.Genesis.Scope), InitialPeers: frame.Genesis.InitialPeers}
	}
	if frame.Command != nil {
		base := toV1FrameDTO(Frame{Command: frame.Command})
		dto.Command = base.Command
	}
	if frame.Batch != nil {
		batch := frame.Batch
		dto.Batch = &v2BatchCommandDTO{Kind: batch.Kind, QueueUID: batch.QueueUID, PartitionUID: batch.PartitionUID,
			Publish: toV2PublishDTO(batch.Publish), ACK: toV2ACKDTO(batch.ACK), Renew: toV2RenewDTO(batch.Renew), NACK: toV2NACKDTO(batch.NACK)}
	}
	return dto
}

func fromV2FrameDTO(dto v2FrameDTO) Frame {
	frame := Frame{Kind: dto.Kind, Scope: dto.Scope.scope(), Origin: Origin{ReplicaID: dto.Origin.ReplicaID, RunID: dto.Origin.RunID, Sequence: dto.Origin.Sequence}}
	if dto.Genesis != nil {
		frame.Genesis = &Genesis{Scope: dto.Genesis.Scope.scope(), InitialPeers: dto.Genesis.InitialPeers}
	}
	if dto.Command != nil {
		frame = fromV1FrameDTO(v1FrameDTO{Command: dto.Command})
		frame.Kind, frame.Scope, frame.Origin = dto.Kind, dto.Scope.scope(), Origin{ReplicaID: dto.Origin.ReplicaID, RunID: dto.Origin.RunID, Sequence: dto.Origin.Sequence}
		if dto.Genesis != nil {
			frame.Genesis = &Genesis{Scope: dto.Genesis.Scope.scope(), InitialPeers: dto.Genesis.InitialPeers}
		}
	}
	if dto.Batch != nil {
		batch := dto.Batch
		frame.Batch = &queue.BatchCommand{Kind: batch.Kind, QueueUID: batch.QueueUID, PartitionUID: batch.PartitionUID,
			Publish: fromV2PublishDTO(batch.Publish), ACK: fromV2ACKDTO(batch.ACK), Renew: fromV2RenewDTO(batch.Renew), NACK: fromV2NACKDTO(batch.NACK)}
	}
	return frame
}

func toV2Scope(scope Scope) v2ScopeDTO {
	return v2ScopeDTO{ClusterUID: scope.ClusterUID, QueueUID: scope.QueueUID, OwnerGroupUID: scope.OwnerGroupUID, PartitionUID: scope.PartitionUID}
}

func (scope v2ScopeDTO) scope() Scope {
	return Scope{ClusterUID: scope.ClusterUID, QueueUID: scope.QueueUID, OwnerGroupUID: scope.OwnerGroupUID, PartitionUID: scope.PartitionUID}
}

func toV2PublishDTO(input *queue.PublishBatchInput) *v2PublishBatchInputDTO {
	if input == nil {
		return nil
	}
	dto := &v2PublishBatchInputDTO{Policy: v2TaskPolicyDTO(input.Policy)}
	if input.Envelopes != nil {
		dto.Envelopes = make([]v2MessageEnvelopeDTO, len(input.Envelopes))
		for i, envelope := range input.Envelopes {
			dto.Envelopes[i] = v2MessageEnvelopeDTO{Metadata: v2EnvelopeMetadataDTO(envelope.Metadata), Body: envelope.Body}
		}
	}
	return dto
}

func fromV2PublishDTO(input *v2PublishBatchInputDTO) *queue.PublishBatchInput {
	if input == nil {
		return nil
	}
	result := &queue.PublishBatchInput{Policy: queue.TaskPolicySnapshot(input.Policy)}
	if input.Envelopes != nil {
		result.Envelopes = make([]queue.MessageEnvelope, len(input.Envelopes))
		for i, envelope := range input.Envelopes {
			result.Envelopes[i] = queue.MessageEnvelope{Metadata: queue.EnvelopeMetadata(envelope.Metadata), Body: envelope.Body}
		}
	}
	return result
}

func toV2ACKDTO(input *queue.ACKBatchInput) *v2ACKBatchInputDTO {
	if input == nil {
		return nil
	}
	result := &v2ACKBatchInputDTO{}
	if input.Items != nil {
		result.Items = make([]v2ACKBatchItemDTO, len(input.Items))
		for i, item := range input.Items {
			result.Items[i] = v2ACKBatchItemDTO(item)
		}
	}
	return result
}

func fromV2ACKDTO(input *v2ACKBatchInputDTO) *queue.ACKBatchInput {
	if input == nil {
		return nil
	}
	result := &queue.ACKBatchInput{}
	if input.Items != nil {
		result.Items = make([]queue.ACKBatchItem, len(input.Items))
		for i, item := range input.Items {
			result.Items[i] = queue.ACKBatchItem(item)
		}
	}
	return result
}

func toV2RenewDTO(input *queue.RenewBatchInput) *v2RenewBatchInputDTO {
	if input == nil {
		return nil
	}
	result := &v2RenewBatchInputDTO{}
	if input.Items != nil {
		result.Items = make([]v2RenewBatchItemDTO, len(input.Items))
		for i, item := range input.Items {
			result.Items[i] = v2RenewBatchItemDTO{EntryID: item.EntryID, Generation: item.Generation,
				Input: v2RenewInputDTO{TokenHash: item.Input.TokenHash, ExpectedRevision: item.Input.ExpectedRevision, LeaseDuration: item.Input.LeaseDuration}}
		}
	}
	return result
}

func fromV2RenewDTO(input *v2RenewBatchInputDTO) *queue.RenewBatchInput {
	if input == nil {
		return nil
	}
	result := &queue.RenewBatchInput{}
	if input.Items != nil {
		result.Items = make([]queue.RenewBatchItem, len(input.Items))
		for i, item := range input.Items {
			result.Items[i] = queue.RenewBatchItem{EntryID: item.EntryID, Generation: item.Generation,
				Input: queue.RenewInput{TokenHash: item.Input.TokenHash, ExpectedRevision: item.Input.ExpectedRevision, LeaseDuration: item.Input.LeaseDuration}}
		}
	}
	return result
}

func toV2NACKDTO(input *queue.NACKBatchInput) *v2NACKBatchInputDTO {
	if input == nil {
		return nil
	}
	result := &v2NACKBatchInputDTO{}
	if input.Items != nil {
		result.Items = make([]v2NACKBatchItemDTO, len(input.Items))
		for i, item := range input.Items {
			result.Items[i] = v2NACKBatchItemDTO{EntryID: item.EntryID, Generation: item.Generation, Permanent: item.Permanent,
				Input: v2NACKInputDTO{TokenHash: item.Input.TokenHash, ExpectedRevision: item.Input.ExpectedRevision,
					RetryDelay: item.Input.RetryDelay, NextRetryGeneration: item.Input.NextRetryGeneration, Reason: item.Input.Reason}}
		}
	}
	return result
}

func fromV2NACKDTO(input *v2NACKBatchInputDTO) *queue.NACKBatchInput {
	if input == nil {
		return nil
	}
	result := &queue.NACKBatchInput{}
	if input.Items != nil {
		result.Items = make([]queue.NACKBatchItem, len(input.Items))
		for i, item := range input.Items {
			result.Items[i] = queue.NACKBatchItem{EntryID: item.EntryID, Generation: item.Generation, Permanent: item.Permanent,
				Input: queue.NACKInput{TokenHash: item.Input.TokenHash, ExpectedRevision: item.Input.ExpectedRevision,
					RetryDelay: item.Input.RetryDelay, NextRetryGeneration: item.Input.NextRetryGeneration, Reason: item.Input.Reason}}
		}
	}
	return result
}
