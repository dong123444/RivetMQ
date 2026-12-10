package logcodec

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"time"

	"github.com/dong123444/RivetMQ/internal/queue"
)

const frameV3Version = uint16(3)

const maxClaimCommandJSONBytes = 1 << 20

type v3FrameDTO struct {
	Kind   FrameKind
	Scope  v3ScopeDTO
	Origin v3OriginDTO
	Claim  *claimBatchDTO
}

type v3ScopeDTO struct {
	ClusterUID    string
	QueueUID      queue.QueueUID
	OwnerGroupUID queue.OwnerGroupUID
	PartitionUID  queue.PartitionUID
}

type v3OriginDTO struct {
	ReplicaID uint64
	RunID     [16]byte
	Sequence  uint64
}

type v3PositionDTO struct {
	Index   uint64
	Ordinal uint32
}

type v3EntryIDDTO struct {
	PartitionUID queue.PartitionUID
	Position     v3PositionDTO
}

type claimBatchDTO struct {
	QueueUID       queue.QueueUID
	PartitionUID   queue.PartitionUID
	LifecycleEpoch uint64
	Items          []claimBatchItemDTO
}

type claimBatchItemDTO struct {
	EntryID    v3EntryIDDTO
	Generation uint64
	Input      claimInputDTO
}

type claimInputDTO struct {
	ExpectedReadySequence v3PositionDTO
	TokenHash             queue.TokenHash
	LeaseDuration         int64
}

func toV3Scope(scope Scope) v3ScopeDTO {
	return v3ScopeDTO{ClusterUID: scope.ClusterUID, QueueUID: scope.QueueUID, OwnerGroupUID: scope.OwnerGroupUID, PartitionUID: scope.PartitionUID}
}

func (scope v3ScopeDTO) scope() Scope {
	return Scope{ClusterUID: scope.ClusterUID, QueueUID: scope.QueueUID, OwnerGroupUID: scope.OwnerGroupUID, PartitionUID: scope.PartitionUID}
}

func toV3Origin(origin Origin) v3OriginDTO {
	return v3OriginDTO{ReplicaID: origin.ReplicaID, RunID: origin.RunID, Sequence: origin.Sequence}
}

func (origin v3OriginDTO) origin() Origin {
	return Origin{ReplicaID: origin.ReplicaID, RunID: origin.RunID, Sequence: origin.Sequence}
}

func toV3Position(position queue.Position) v3PositionDTO {
	return v3PositionDTO{Index: position.Index, Ordinal: position.Ordinal}
}

func (position v3PositionDTO) position() queue.Position {
	return queue.Position{Index: position.Index, Ordinal: position.Ordinal}
}

func toClaimBatchDTO(command *queue.ClaimBatchCommand) *claimBatchDTO {
	dto := &claimBatchDTO{QueueUID: command.QueueUID, PartitionUID: command.PartitionUID, LifecycleEpoch: command.LifecycleEpoch,
		Items: make([]claimBatchItemDTO, len(command.Items))}
	for i, item := range command.Items {
		dto.Items[i] = claimBatchItemDTO{EntryID: v3EntryIDDTO{PartitionUID: item.EntryID.PartitionUID, Position: toV3Position(item.EntryID.Position)}, Generation: item.Generation,
			Input: claimInputDTO{ExpectedReadySequence: toV3Position(item.Input.ExpectedReadySequence), TokenHash: item.Input.TokenHash, LeaseDuration: int64(item.Input.LeaseDuration)}}
	}
	return dto
}

func (dto *claimBatchDTO) command() *queue.ClaimBatchCommand {
	if dto == nil {
		return nil
	}
	command := &queue.ClaimBatchCommand{QueueUID: dto.QueueUID, PartitionUID: dto.PartitionUID, LifecycleEpoch: dto.LifecycleEpoch,
		Items: make([]queue.ClaimBatchItem, len(dto.Items))}
	for i, item := range dto.Items {
		command.Items[i] = queue.ClaimBatchItem{EntryID: queue.EntryID{PartitionUID: item.EntryID.PartitionUID, Position: item.EntryID.Position.position()}, Generation: item.Generation,
			Input: queue.ClaimInput{ExpectedReadySequence: item.Input.ExpectedReadySequence.position(), TokenHash: item.Input.TokenHash, LeaseDuration: time.Duration(item.Input.LeaseDuration)}}
	}
	return command
}

func encodeClaimBatchFrame(frame Frame) ([]byte, error) {
	if err := validateFrame(frame); err != nil {
		return nil, err
	}
	dto := v3FrameDTO{Kind: frame.Kind, Scope: toV3Scope(frame.Scope), Origin: toV3Origin(frame.Origin), Claim: toClaimBatchDTO(frame.Claim)}
	commandSize, err := claimCommandJSONSize(dto.Claim)
	if err != nil {
		return nil, err
	}
	commandJSON, err := json.Marshal(dto.Claim)
	if err != nil {
		return nil, fmt.Errorf("编码 ClaimBatch JSON: %w", err)
	}
	if len(commandJSON) != commandSize {
		return nil, errors.New("ClaimBatch JSON 大小预估不匹配")
	}
	payloadSize, err := estimateFramePayloadBytes(dto)
	if err != nil {
		return nil, fmt.Errorf("预检 CLAIM_BATCH 日志 payload: %w", err)
	}
	payload, err := json.Marshal(dto)
	if err != nil {
		return nil, fmt.Errorf("编码 CLAIM_BATCH 日志 payload: %w", err)
	}
	if len(payload) != payloadSize {
		return nil, errors.New("CLAIM_BATCH payload 大小预估不匹配")
	}
	return makeFrame(frameV3Version, payload), nil
}

func decodeClaimBatchFrame(payload []byte) (Frame, error) {
	decoder := json.NewDecoder(bytes.NewReader(payload))
	decoder.DisallowUnknownFields()
	var dto v3FrameDTO
	if err := decoder.Decode(&dto); err != nil {
		return Frame{}, fmt.Errorf("解码 CLAIM_BATCH payload: %w", err)
	}
	if err := requireJSONEOF(decoder); err != nil {
		return Frame{}, err
	}
	if dto.Kind != KindClaimBatch || dto.Claim == nil {
		return Frame{}, errors.New("版本 3 帧必须且只能包含 CLAIM_BATCH")
	}
	if _, err := claimCommandJSONSize(dto.Claim); err != nil {
		return Frame{}, err
	}
	canonical, err := json.Marshal(dto)
	if err != nil {
		return Frame{}, fmt.Errorf("规范化 CLAIM_BATCH payload: %w", err)
	}
	if !bytes.Equal(payload, canonical) {
		return Frame{}, errors.New("CLAIM_BATCH payload 不是唯一规范 JSON 表示")
	}
	frame := Frame{Kind: dto.Kind, Scope: dto.Scope.scope(), Origin: dto.Origin.origin(), Claim: dto.Claim.command()}
	if err := validateFrame(frame); err != nil {
		return Frame{}, err
	}
	return cloneFrame(frame), nil
}

func claimCommandJSONSize(command *claimBatchDTO) (int, error) {
	counter := jsonSizeCounter{limit: maxClaimCommandJSONBytes}
	if err := counter.value(reflect.ValueOf(command)); err != nil {
		return 0, fmt.Errorf("ClaimBatch 规范 JSON 超过或无法满足 %d 字节预算: %w", maxClaimCommandJSONBytes, err)
	}
	return counter.size, nil
}
