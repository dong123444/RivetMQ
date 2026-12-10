package logcodec

import (
	"bytes"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"unicode/utf8"

	"github.com/dong123444/RivetMQ/internal/queue"
)

const frameV4Version = uint16(4)
const MaxServiceFencePayloadBytes = 16 << 10

// v4 DTO独立固定围栏字段，不继承业务帧或会继续演进的领域结构。
type v4ServiceFenceFrameDTO struct {
	Kind         FrameKind
	Scope        v4ServiceFenceScopeDTO
	Origin       v4ServiceFenceOriginDTO
	ServiceFence *v4ServiceFenceInputDTO
}
type v4ServiceFenceScopeDTO struct{ ClusterUID, QueueUID, OwnerGroupUID, PartitionUID string }
type v4ServiceFenceOriginDTO struct {
	ReplicaID uint64
	RunID     [16]byte
	Sequence  uint64
}
type v4ServiceFenceTokenDTO struct {
	ClusterUID, MetaGroupUID, NodeUID string
	Epoch                             uint64
	BootID                            [16]byte
	PublicKey                         [32]byte
}
type v4ServiceFencePositionDTO struct {
	Index   uint64
	Ordinal uint32
}
type v4ServiceFenceInputDTO struct {
	Token         v4ServiceFenceTokenDTO
	ClaimActionID string
	ClaimPosition v4ServiceFencePositionDTO
}

func validateServiceFenceScope(s Scope) error {
	for _, v := range []string{s.ClusterUID, string(s.QueueUID), string(s.OwnerGroupUID), string(s.PartitionUID)} {
		if len(v) < 1 || len(v) > 128 || !utf8.ValidString(v) || strings.TrimSpace(v) != v {
			return errors.New("围栏scope文本不规范")
		}
	}
	return nil
}

func encodeServiceFenceFrame(frame Frame) ([]byte, error) {
	in := frame.ServiceFence
	t := in.Token
	s := frame.Scope
	o := frame.Origin
	dto := v4ServiceFenceFrameDTO{Kind: KindServiceFence, Scope: v4ServiceFenceScopeDTO{s.ClusterUID, string(s.QueueUID), string(s.OwnerGroupUID), string(s.PartitionUID)}, Origin: v4ServiceFenceOriginDTO{o.ReplicaID, o.RunID, o.Sequence}, ServiceFence: &v4ServiceFenceInputDTO{Token: v4ServiceFenceTokenDTO{t.ClusterUID, t.MetaGroupUID, t.NodeUID, t.Epoch, t.BootID, t.PublicKey}, ClaimActionID: in.ClaimActionID, ClaimPosition: v4ServiceFencePositionDTO{in.ClaimPosition.Index, in.ClaimPosition.Ordinal}}}
	counter := jsonSizeCounter{limit: MaxServiceFencePayloadBytes}
	if err := counter.value(reflect.ValueOf(dto)); err != nil {
		return nil, err
	}
	payload, err := json.Marshal(dto)
	if err != nil {
		return nil, err
	}
	if len(payload) != counter.size {
		return nil, errors.New("围栏payload编码预算不一致")
	}
	return makeFrame(frameV4Version, payload), nil
}

func decodeServiceFenceFrame(payload []byte) (Frame, error) {
	if len(payload) > MaxServiceFencePayloadBytes {
		return Frame{}, errors.New("围栏payload超过16KiB")
	}
	decoder := json.NewDecoder(bytes.NewReader(payload))
	decoder.DisallowUnknownFields()
	var dto v4ServiceFenceFrameDTO
	if err := decoder.Decode(&dto); err != nil {
		return Frame{}, err
	}
	if err := requireJSONEOF(decoder); err != nil {
		return Frame{}, err
	}
	if dto.Kind != KindServiceFence || dto.ServiceFence == nil {
		return Frame{}, errors.New("版本4只允许服务围栏帧")
	}
	canonical, err := json.Marshal(dto)
	if err != nil {
		return Frame{}, err
	}
	if !bytes.Equal(payload, canonical) {
		return Frame{}, errors.New("围栏payload不是唯一规范JSON")
	}
	in := dto.ServiceFence
	t := in.Token
	s := dto.Scope
	o := dto.Origin
	frame := Frame{Kind: KindServiceFence, Scope: Scope{ClusterUID: s.ClusterUID, QueueUID: queue.QueueUID(s.QueueUID), OwnerGroupUID: queue.OwnerGroupUID(s.OwnerGroupUID), PartitionUID: queue.PartitionUID(s.PartitionUID)}, Origin: Origin{ReplicaID: o.ReplicaID, RunID: o.RunID, Sequence: o.Sequence}, ServiceFence: &queue.ServiceFenceInput{Token: queue.ServiceToken{ClusterUID: t.ClusterUID, MetaGroupUID: t.MetaGroupUID, NodeUID: t.NodeUID, Epoch: t.Epoch, BootID: t.BootID, PublicKey: t.PublicKey}, ClaimActionID: in.ClaimActionID, ClaimPosition: queue.Position{Index: in.ClaimPosition.Index, Ordinal: in.ClaimPosition.Ordinal}}}
	if err := validateFrame(frame); err != nil {
		return Frame{}, err
	}
	return cloneFrame(frame), nil
}
