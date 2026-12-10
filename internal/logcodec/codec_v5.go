package logcodec

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"

	"github.com/dong123444/RivetMQ/internal/queue"
)

const maxCapabilityFramePayloadBytes = MaxPayloadBytes

// v5 union使用固定DTO，服务模型不直接参与JSON布局。
type v5FrameDTO struct {
	Kind              FrameKind
	Scope             v4ServiceFenceScopeDTO
	Origin            v4ServiceFenceOriginDTO
	ExecutionSource   *v5ExecutionSourceDTO
	Command           *v1CommandDTO
	Batch             *v2BatchCommandDTO
	Claim             *claimBatchDTO
	ServiceCapability *v5ServiceCapabilityDTO
}

type v5ServiceCapabilityDTO struct {
	Fence         v4ServiceFenceInputDTO
	GrantActionID string
	GrantPosition v4ServiceFencePositionDTO
	Target        v5ServiceTargetDTO
}
type v5ServiceTargetDTO struct {
	ClusterUID, MetaGroupUID, QueueUID, PartitionUID, OwnerGroupUID string
	LifecycleEpoch, PlacementEpoch                                  uint64
	PlacementDigest                                                 [32]byte
}
type v5ExecutionSourceDTO struct {
	Service         *v5ServiceExecutionDTO
	SystemOperation queue.CommandKind
}
type v5ServiceExecutionDTO struct {
	Token         v4ServiceFenceTokenDTO
	ClaimActionID string
	ClaimPosition v4ServiceFencePositionDTO
	GrantActionID string
	GrantPosition v4ServiceFencePositionDTO
	Target        v5ServiceTargetDTO
}

func encodeV5Frame(frame Frame) ([]byte, error) {
	if frame.Batch != nil {
		if _, err := batchCommandJSONSize(*frame.Batch); err != nil {
			return nil, err
		}
	}
	if frame.Claim != nil {
		if _, err := claimCommandJSONSize(toClaimBatchDTO(frame.Claim)); err != nil {
			return nil, err
		}
	}
	dto := toV5FrameDTO(frame)
	payloadSize, err := estimateFramePayloadBytes(dto)
	if err != nil {
		return nil, fmt.Errorf("预检v5日志payload: %w", err)
	}
	payload, err := json.Marshal(dto)
	if err != nil {
		return nil, fmt.Errorf("编码v5日志payload: %w", err)
	}
	if len(payload) != payloadSize {
		return nil, errors.New("v5日志payload预算不一致")
	}
	return makeFrame(frameV5Version, payload), nil
}

func decodeV5Frame(payload []byte) (Frame, error) {
	if len(payload) > maxCapabilityFramePayloadBytes {
		return Frame{}, errors.New("v5日志payload超限")
	}
	decoder := json.NewDecoder(bytes.NewReader(payload))
	decoder.DisallowUnknownFields()
	var dto v5FrameDTO
	if err := decoder.Decode(&dto); err != nil {
		return Frame{}, fmt.Errorf("解码v5日志payload: %w", err)
	}
	if err := requireJSONEOF(decoder); err != nil {
		return Frame{}, err
	}
	if dto.Kind != KindServiceCapability && dto.ExecutionSource == nil {
		return Frame{}, errors.New("v5业务帧必须携带执行来源")
	}
	// 在规范化和转换复制之前，对固定DTO执行项数和字节预检。
	if dto.Batch != nil {
		b := dto.Batch
		if (b.Publish != nil && len(b.Publish.Envelopes) > 32) ||
			(b.ACK != nil && len(b.ACK.Items) > 32) ||
			(b.Renew != nil && len(b.Renew.Items) > 32) ||
			(b.NACK != nil && len(b.NACK.Items) > 32) {
			return Frame{}, errors.New("v5批次项数超过32")
		}
		counter := jsonSizeCounter{limit: maxBatchCommandJSONBytes}
		if err := counter.value(reflect.ValueOf(b)); err != nil {
			return Frame{}, fmt.Errorf("v5批次命令JSON超出预算: %w", err)
		}
	}
	if dto.Claim != nil {
		if len(dto.Claim.Items) > 32 {
			return Frame{}, errors.New("v5领取项数超过32")
		}
		if _, err := claimCommandJSONSize(dto.Claim); err != nil {
			return Frame{}, err
		}
	}
	canonical, err := json.Marshal(dto)
	if err != nil {
		return Frame{}, err
	}
	if !bytes.Equal(payload, canonical) {
		return Frame{}, errors.New("v5日志payload不是唯一规范JSON表示")
	}
	frame := fromV5FrameDTO(dto)
	if frame.Batch != nil {
		if _, err := batchCommandJSONSize(*frame.Batch); err != nil {
			return Frame{}, err
		}
	}
	if frame.Claim != nil {
		if _, err := claimCommandJSONSize(dto.Claim); err != nil {
			return Frame{}, err
		}
	}
	if err := validateFrame(frame); err != nil {
		return Frame{}, err
	}
	return cloneFrame(frame), nil
}

func toV5FrameDTO(frame Frame) v5FrameDTO {
	dto := v5FrameDTO{Kind: frame.Kind, Scope: v4ServiceFenceScopeDTO{frame.Scope.ClusterUID, string(frame.Scope.QueueUID), string(frame.Scope.OwnerGroupUID), string(frame.Scope.PartitionUID)}, Origin: v4ServiceFenceOriginDTO{frame.Origin.ReplicaID, frame.Origin.RunID, frame.Origin.Sequence}}
	if frame.ExecutionSource != nil {
		s := frame.ExecutionSource
		out := &v5ExecutionSourceDTO{SystemOperation: s.SystemOperation}
		if s.Service != nil {
			x := s.Service
			out.Service = &v5ServiceExecutionDTO{Token: tokenToV5(x.Token), ClaimActionID: x.ClaimActionID, ClaimPosition: posToV5(x.ClaimPosition), GrantActionID: x.GrantActionID, GrantPosition: posToV5(x.GrantPosition), Target: targetToV5(x.Target)}
		}
		dto.ExecutionSource = &v5ExecutionSourceDTO{Service: out.Service, SystemOperation: out.SystemOperation}
	}
	if frame.Command != nil {
		dto.Command = toV1FrameDTO(Frame{Command: frame.Command}).Command
	}
	if frame.Batch != nil {
		dto.Batch = toV2FrameDTO(Frame{Kind: KindBatch, Batch: frame.Batch}).Batch
	}
	if frame.Claim != nil {
		dto.Claim = toClaimBatchDTO(frame.Claim)
	}
	if frame.ServiceCapability != nil {
		c := frame.ServiceCapability
		t := c.Fence.Token
		dto.ServiceCapability = &v5ServiceCapabilityDTO{Fence: v4ServiceFenceInputDTO{Token: tokenToV5(t), ClaimActionID: c.Fence.ClaimActionID, ClaimPosition: posToV5(c.Fence.ClaimPosition)}, GrantActionID: c.GrantActionID, GrantPosition: posToV5(c.GrantPosition), Target: targetToV5(c.Target)}
	}
	return dto
}

func fromV5FrameDTO(dto v5FrameDTO) Frame {
	f := Frame{Kind: dto.Kind, Scope: Scope{ClusterUID: dto.Scope.ClusterUID, QueueUID: queue.QueueUID(dto.Scope.QueueUID), OwnerGroupUID: queue.OwnerGroupUID(dto.Scope.OwnerGroupUID), PartitionUID: queue.PartitionUID(dto.Scope.PartitionUID)}, Origin: Origin{ReplicaID: dto.Origin.ReplicaID, RunID: dto.Origin.RunID, Sequence: dto.Origin.Sequence}}
	if dto.Command != nil {
		f.Command = fromV1FrameDTO(v1FrameDTO{Command: dto.Command}).Command
	}
	if dto.Batch != nil {
		f.Batch = fromV2FrameDTO(v2FrameDTO{Kind: KindBatch, Batch: dto.Batch}).Batch
	}
	if dto.Claim != nil {
		f.Claim = dto.Claim.command()
	}
	if dto.ExecutionSource != nil {
		s := dto.ExecutionSource
		x := &queue.DataExecutionSource{SystemOperation: s.SystemOperation}
		if s.Service != nil {
			v := s.Service
			x.Service = &queue.ServiceExecution{Token: tokenFromV5(v.Token), ClaimActionID: v.ClaimActionID, ClaimPosition: posFromV5(v.ClaimPosition), GrantActionID: v.GrantActionID, GrantPosition: posFromV5(v.GrantPosition), Target: targetFromV5(v.Target)}
		}
		f.ExecutionSource = x
	}
	if dto.ServiceCapability != nil {
		c := dto.ServiceCapability
		f.ServiceCapability = &queue.ServiceCapabilityInput{Fence: queue.ServiceFenceInput{Token: tokenFromV5(c.Fence.Token), ClaimActionID: c.Fence.ClaimActionID, ClaimPosition: posFromV5(c.Fence.ClaimPosition)}, GrantActionID: c.GrantActionID, GrantPosition: posFromV5(c.GrantPosition), Target: targetFromV5(c.Target)}
	}
	return f
}

func tokenToV5(t queue.ServiceToken) v4ServiceFenceTokenDTO {
	return v4ServiceFenceTokenDTO{t.ClusterUID, t.MetaGroupUID, t.NodeUID, t.Epoch, t.BootID, t.PublicKey}
}
func tokenFromV5(t v4ServiceFenceTokenDTO) queue.ServiceToken {
	return queue.ServiceToken{ClusterUID: t.ClusterUID, MetaGroupUID: t.MetaGroupUID, NodeUID: t.NodeUID, Epoch: t.Epoch, BootID: t.BootID, PublicKey: t.PublicKey}
}
func posToV5(p queue.Position) v4ServiceFencePositionDTO {
	return v4ServiceFencePositionDTO{p.Index, p.Ordinal}
}
func posFromV5(p v4ServiceFencePositionDTO) queue.Position {
	return queue.Position{Index: p.Index, Ordinal: p.Ordinal}
}
func targetToV5(t queue.ServiceTarget) v5ServiceTargetDTO {
	return v5ServiceTargetDTO{string(t.ClusterUID), t.MetaGroupUID, string(t.QueueUID), string(t.PartitionUID), string(t.OwnerGroupUID), t.LifecycleEpoch, t.PlacementEpoch, t.PlacementDigest}
}
func targetFromV5(t v5ServiceTargetDTO) queue.ServiceTarget {
	return queue.ServiceTarget{ClusterUID: t.ClusterUID, MetaGroupUID: t.MetaGroupUID, QueueUID: queue.QueueUID(t.QueueUID), PartitionUID: queue.PartitionUID(t.PartitionUID), OwnerGroupUID: queue.OwnerGroupUID(t.OwnerGroupUID), LifecycleEpoch: t.LifecycleEpoch, PlacementEpoch: t.PlacementEpoch, PlacementDigest: t.PlacementDigest}
}
