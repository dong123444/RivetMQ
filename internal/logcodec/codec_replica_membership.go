package logcodec

import (
	"bytes"
	"encoding/json"
	"errors"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/dong123444/RivetMQ/internal/queue"
	"go.etcd.io/raft/v3/raftpb"
)

const frameV6Version = uint16(6)
const MaxMembershipPayloadBytes = 32 << 10

type ReplicaMembershipStep struct {
	OperationID string
	PlanDigest  [32]byte
	Phase       queue.ReplicaMembershipPhase
}

type membershipStepDTO struct {
	Domain      string
	OperationID string
	PlanDigest  [32]byte
	Phase       queue.ReplicaMembershipPhase
}

func DecodeReplicaMembershipStep(data []byte) (ReplicaMembershipStep, error) {
	if len(data) == 0 || len(data) > 1024 {
		return ReplicaMembershipStep{}, errors.New("成员步骤context为空或超预算")
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	var dto membershipStepDTO
	if err := decoder.Decode(&dto); err != nil {
		return ReplicaMembershipStep{}, err
	}
	if err := requireJSONEOF(decoder); err != nil {
		return ReplicaMembershipStep{}, err
	}
	canonical, err := json.Marshal(dto)
	if err != nil || !bytes.Equal(canonical, data) || dto.Domain != "rivetmq.data.membership-step.v1" || dto.PlanDigest == ([32]byte{}) || dto.Phase < queue.ReplicaMembershipLearner || dto.Phase > queue.ReplicaMembershipSwitched || len(dto.OperationID) == 0 || len(dto.OperationID) > 128 || !utf8.ValidString(dto.OperationID) || strings.TrimSpace(dto.OperationID) != dto.OperationID {
		return ReplicaMembershipStep{}, errors.New("成员步骤context不是固定规范来源")
	}
	for _, r := range dto.OperationID {
		if unicode.IsControl(r) {
			return ReplicaMembershipStep{}, errors.New("成员步骤动作含控制字符")
		}
	}
	return ReplicaMembershipStep{OperationID: dto.OperationID, PlanDigest: dto.PlanDigest, Phase: dto.Phase}, nil
}

// ReplicaMembershipChange只构造三个固定步骤，不提供任意ConfChange载荷入口。
func ReplicaMembershipChange(plan queue.ReplicaMembershipPlan, phase queue.ReplicaMembershipPhase) (raftpb.ConfChangeV2, error) {
	digest, err := plan.Digest()
	if err != nil {
		return raftpb.ConfChangeV2{}, err
	}
	if phase < queue.ReplicaMembershipLearner || phase > queue.ReplicaMembershipSwitched {
		return raftpb.ConfChangeV2{}, errors.New("未知固定成员步骤")
	}
	context, err := json.Marshal(membershipStepDTO{Domain: "rivetmq.data.membership-step.v1", OperationID: plan.OperationID, PlanDigest: digest, Phase: phase})
	if err != nil {
		return raftpb.ConfChangeV2{}, err
	}
	change := raftpb.ConfChangeV2{Context: context}
	switch phase {
	case queue.ReplicaMembershipLearner:
		change.Changes = []raftpb.ConfChangeSingle{{Type: raftpb.ConfChangeAddLearnerNode, NodeID: plan.NewReplicaID}}
	case queue.ReplicaMembershipJoint:
		change.Transition = raftpb.ConfChangeTransitionJointExplicit
		change.Changes = []raftpb.ConfChangeSingle{{Type: raftpb.ConfChangeAddNode, NodeID: plan.NewReplicaID}, {Type: raftpb.ConfChangeRemoveNode, NodeID: plan.OldReplicaID}}
	}
	return change, nil
}

// v6固定DTO与业务、服务能力帧分开；领域结构增补不会隐式进入持久格式。
type v6MemberDTO struct {
	NodeUID   string
	ReplicaID uint64
}
type v6MembershipPlanDTO struct {
	OperationID                string
	AttemptID                  [16]byte
	MetaPlanDigest             [32]byte
	MetaPosition               v4ServiceFencePositionDTO
	SourceTarget, TargetTarget v5ServiceTargetDTO
	Source, Target             []v6MemberDTO
	OldReplicaID, NewReplicaID uint64
	GenesisPosition            v4ServiceFencePositionDTO
	GenesisPeers               []uint64
}
type v6MembershipFrameDTO struct {
	Kind       FrameKind
	Scope      v4ServiceFenceScopeDTO
	Origin     v4ServiceFenceOriginDTO
	Membership *v6MembershipPlanDTO
}

func membershipToV6(p queue.ReplicaMembershipPlan) v6MembershipPlanDTO {
	d := v6MembershipPlanDTO{OperationID: p.OperationID, AttemptID: p.AttemptID, MetaPlanDigest: p.MetaPlanDigest, MetaPosition: posToV5(p.MetaPosition), SourceTarget: targetToV5(p.SourceTarget), TargetTarget: targetToV5(p.TargetTarget), OldReplicaID: p.OldReplicaID, NewReplicaID: p.NewReplicaID, GenesisPosition: posToV5(p.GenesisPosition), GenesisPeers: append([]uint64(nil), p.GenesisPeers[:]...), Source: make([]v6MemberDTO, len(p.Source)), Target: make([]v6MemberDTO, len(p.Target))}
	for i, m := range p.Source {
		d.Source[i] = v6MemberDTO{m.NodeUID, m.ReplicaID}
	}
	for i, m := range p.Target {
		d.Target[i] = v6MemberDTO{m.NodeUID, m.ReplicaID}
	}
	return d
}

func membershipFromV6(d v6MembershipPlanDTO) (queue.ReplicaMembershipPlan, error) {
	if len(d.Source) != 3 || len(d.Target) != 3 || len(d.GenesisPeers) != 3 {
		return queue.ReplicaMembershipPlan{}, errors.New("成员帧必须完整覆盖三个源、目标及原Genesis")
	}
	p := queue.ReplicaMembershipPlan{OperationID: d.OperationID, AttemptID: d.AttemptID, MetaPlanDigest: d.MetaPlanDigest, MetaPosition: posFromV5(d.MetaPosition), SourceTarget: targetFromV5(d.SourceTarget), TargetTarget: targetFromV5(d.TargetTarget), OldReplicaID: d.OldReplicaID, NewReplicaID: d.NewReplicaID, GenesisPosition: posFromV5(d.GenesisPosition), GenesisPeers: [3]uint64(d.GenesisPeers)}
	for i, m := range d.Source {
		p.Source[i] = queue.ReplicaMember{NodeUID: m.NodeUID, ReplicaID: m.ReplicaID}
	}
	for i, m := range d.Target {
		p.Target[i] = queue.ReplicaMember{NodeUID: m.NodeUID, ReplicaID: m.ReplicaID}
	}
	return p, nil
}

func encodeReplicaMembershipFrame(frame Frame) ([]byte, error) {
	plan := membershipToV6(*frame.Membership)
	dto := v6MembershipFrameDTO{Kind: frame.Kind, Scope: v4ServiceFenceScopeDTO{frame.Scope.ClusterUID, string(frame.Scope.QueueUID), string(frame.Scope.OwnerGroupUID), string(frame.Scope.PartitionUID)}, Origin: v4ServiceFenceOriginDTO{frame.Origin.ReplicaID, frame.Origin.RunID, frame.Origin.Sequence}, Membership: &plan}
	data, err := json.Marshal(dto)
	if err != nil || len(data) > MaxMembershipPayloadBytes {
		return nil, errors.New("成员帧超过32KiB预算")
	}
	return makeFrame(frameV6Version, data), nil
}

func decodeReplicaMembershipFrame(payload []byte) (Frame, error) {
	if len(payload) > MaxMembershipPayloadBytes {
		return Frame{}, errors.New("成员帧超过32KiB预算")
	}
	decoder := json.NewDecoder(bytes.NewReader(payload))
	decoder.DisallowUnknownFields()
	var dto v6MembershipFrameDTO
	if err := decoder.Decode(&dto); err != nil {
		return Frame{}, err
	}
	if err := requireJSONEOF(decoder); err != nil {
		return Frame{}, err
	}
	canonical, err := json.Marshal(dto)
	if err != nil || !bytes.Equal(canonical, payload) || dto.Kind != KindReplicaMembership || dto.Membership == nil {
		return Frame{}, errors.New("成员帧不是固定唯一规范JSON")
	}
	plan, err := membershipFromV6(*dto.Membership)
	if err != nil {
		return Frame{}, err
	}
	frame := Frame{Kind: dto.Kind, Scope: Scope{ClusterUID: dto.Scope.ClusterUID, QueueUID: queue.QueueUID(dto.Scope.QueueUID), OwnerGroupUID: queue.OwnerGroupUID(dto.Scope.OwnerGroupUID), PartitionUID: queue.PartitionUID(dto.Scope.PartitionUID)}, Origin: Origin{ReplicaID: dto.Origin.ReplicaID, RunID: dto.Origin.RunID, Sequence: dto.Origin.Sequence}, Membership: &plan}
	if err := validateFrame(frame); err != nil {
		return Frame{}, err
	}
	return cloneFrame(frame), nil
}
