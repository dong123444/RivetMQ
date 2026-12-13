package metalog

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"

	"github.com/dong123444/RivetMQ/internal/meta"
)

const (
	// MaxPayloadBytes 是 MetaRaft 命令帧的最大载荷。
	MaxPayloadBytes = 8 * 1024 * 1024
	frameHeaderSize = 46
	frameVersionV1  = 1
	frameVersionV2  = 2
	frameVersionV8  = 8
)

var frameMagic = [8]byte{'R', 'V', 'M', 'Q', 'M', 'T', 'A', '1'}

// Scope 标识一个独立 MetaRaft 群组。
type Scope struct {
	ClusterUID   meta.ClusterUID
	MetaGroupUID meta.MetaGroupUID
}

// Origin 标识一次运行中的命令提案。
type Origin struct {
	ReplicaID uint64
	RunID     [16]byte
	Sequence  uint64
}

// Frame 是提交到 MetaRaft 的规范命令帧。
type Frame struct {
	Scope        Scope
	Origin       Origin
	InitialPeers []uint64
	Command      meta.Command
}

// 该固定信封只携带一次完整签名的成员观察。
type replacementFrameV10 struct {
	Scope    Scope
	Origin   Origin
	Evidence meta.AdvanceReplicaReplacementInput
}

const frameVersionV10 = 10
const maxReplacementFrameBytes = 128 << 10

type serviceRetirementFrameV11 struct {
	Scope    Scope
	Origin   Origin
	Evidence meta.ServiceRetirementEvidence
}

const frameVersionV11 = 11
const maxRetirementFrameBytes = 32 << 10

type wireFrame struct {
	Scope        Scope        `json:"Scope"`
	Origin       Origin       `json:"Origin"`
	InitialPeers []uint64     `json:"InitialPeers"`
	Command      meta.Command `json:"Command"`
}

func v2Command(kind meta.CommandKind) bool {
	switch kind {
	case meta.CmdActivateNode, meta.CmdBeginQueueCreation, meta.CmdRecordReplicaReady, meta.CmdActivateQueueCreation:
		return true
	default:
		return false
	}
}

// Encode 编码 MetaRaft 命令帧。
func Encode(frame Frame) ([]byte, error) {
	if err := estimateFrame(frame); err != nil {
		return nil, err
	}
	if err := validateFrame(frame); err != nil {
		return nil, err
	}
	if frame.Command.ExecutionOrigin != nil && !publicOriginV9Command(frame.Command.Kind) {
		return nil, errors.New("此固定命令格式尚不支持ExecutionOrigin，拒绝静默丢弃来源")
	}
	if v9FrameCommand(frame) {
		if err := validateServiceV9Binding(frame); err != nil {
			return nil, err
		}
	}
	version := uint16(frameVersionV1)
	var payload []byte
	var err error
	if frame.Command.Kind == meta.CmdRecordServiceRetirement {
		version = frameVersionV11
		payload, err = json.Marshal(serviceRetirementFrameV11{Scope: frame.Scope, Origin: frame.Origin, Evidence: *frame.Command.RecordServiceRetirement})
		if len(payload) > maxRetirementFrameBytes {
			return nil, errors.New("退休证据超出帧预算")
		}
	} else if frame.Command.Kind == meta.CmdAdvanceReplicaReplacement {
		version = frameVersionV10
		payload, err = json.Marshal(replacementFrameV10{Scope: frame.Scope, Origin: frame.Origin, Evidence: *frame.Command.AdvanceReplicaReplacement})
		if len(payload) > maxReplacementFrameBytes {
			return nil, errors.New("替换执行记录超出帧预算")
		}
	} else if v9FrameCommand(frame) {
		version = frameVersionV9
		payload, err = json.Marshal(wireFrameV9{Scope: freezeScopeV6(frame.Scope), Origin: freezeOriginV6(frame.Origin), InitialPeers: frame.InitialPeers, Command: freezeServiceCommandV9(frame.Command)})
	} else if frame.Command.Kind == meta.CmdBeginServiceTakeover {
		version = frameVersionV8
		payload, err = json.Marshal(freezeServiceStartFrameV8(frame))
	} else if v2Command(frame.Command.Kind) {
		version = frameVersionV2
		payload, err = json.Marshal(wireFrameV2{Scope: frame.Scope, Origin: frame.Origin, InitialPeers: frame.InitialPeers, Command: freezeV2(frame.Command)})
	} else if v6Command(frame.Command.Kind) {
		version = frameVersionV6
		payload, err = json.Marshal(wireFrameV6{Scope: freezeScopeV6(frame.Scope), Origin: freezeOriginV6(frame.Origin), InitialPeers: frame.InitialPeers, Command: freezeV6(frame.Command)})
	} else if v5Command(frame.Command.Kind) {
		version = frameVersionV5
		payload, err = json.Marshal(wireFrameV5{Scope: frame.Scope, Origin: frame.Origin, InitialPeers: frame.InitialPeers, Command: freezeV5(frame.Command)})
	} else if v4Command(frame.Command.Kind) {
		version = frameVersionV4
		payload, err = json.Marshal(wireFrameV4{Scope: frame.Scope, Origin: frame.Origin, InitialPeers: frame.InitialPeers, Command: freezeV4(frame.Command)})
	} else if v3Command(frame.Command.Kind) {
		version = frameVersionV3
		payload, err = json.Marshal(wireFrameV3{Scope: frame.Scope, Origin: frame.Origin, InitialPeers: frame.InitialPeers, Command: freezeV3(frame.Command)})
	} else {
		payload, err = json.Marshal(wireFrameV1{Scope: frame.Scope, Origin: frame.Origin, InitialPeers: frame.InitialPeers, Command: freezeV1(frame.Command)})
	}
	if err != nil {
		return nil, fmt.Errorf("编码MetaRaft命令帧: %w", err)
	}
	if len(payload) == 0 || len(payload) > MaxPayloadBytes {
		return nil, errors.New("MetaRaft命令帧载荷超过上限")
	}
	result := make([]byte, frameHeaderSize+len(payload))
	copy(result[:8], frameMagic[:])
	binary.BigEndian.PutUint16(result[8:10], version)
	binary.BigEndian.PutUint32(result[10:14], uint32(len(payload)))
	digest := sha256.Sum256(payload)
	copy(result[14:46], digest[:])
	copy(result[frameHeaderSize:], payload)
	return result, nil
}

// Decode 解码并验证 MetaRaft 命令帧。
func Decode(data []byte) (Frame, error) {
	if len(data) < frameHeaderSize || len(data) > frameHeaderSize+MaxPayloadBytes {
		return Frame{}, errors.New("MetaRaft命令帧长度无效")
	}
	if !bytes.Equal(data[:8], frameMagic[:]) {
		return Frame{}, errors.New("MetaRaft命令帧magic无效")
	}
	version := binary.BigEndian.Uint16(data[8:10])
	if version != frameVersionV1 && version != frameVersionV2 && version != frameVersionV3 && version != frameVersionV4 && version != frameVersionV5 && version != frameVersionV6 && version != frameVersionV8 && version != frameVersionV9 && version != frameVersionV10 && version != frameVersionV11 {
		return Frame{}, errors.New("MetaRaft命令帧版本不支持")
	}
	payloadLength := binary.BigEndian.Uint32(data[10:14])
	if payloadLength == 0 || payloadLength > MaxPayloadBytes || uint64(payloadLength)+frameHeaderSize != uint64(len(data)) {
		return Frame{}, errors.New("MetaRaft命令帧载荷长度无效")
	}
	payload := data[frameHeaderSize:]
	digest := sha256.Sum256(payload)
	if !bytes.Equal(data[14:46], digest[:]) {
		return Frame{}, errors.New("MetaRaft命令帧摘要不匹配")
	}
	decoder := json.NewDecoder(bytes.NewReader(payload))
	decoder.DisallowUnknownFields()
	var wire wireFrame
	var canonical []byte
	var err error
	if version == frameVersionV5 {
		if err := preflightV5AttributeCount(payload); err != nil {
			return Frame{}, err
		}
	}
	if version == frameVersionV11 {
		if len(payload) > maxRetirementFrameBytes {
			return Frame{}, errors.New("退休证据超出帧预算")
		}
		var fixed serviceRetirementFrameV11
		if err := decoder.Decode(&fixed); err != nil {
			return Frame{}, err
		}
		wire = wireFrame{Scope: fixed.Scope, Origin: fixed.Origin, Command: meta.Command{Kind: meta.CmdRecordServiceRetirement, ClusterUID: fixed.Scope.ClusterUID, MetaGroupUID: fixed.Scope.MetaGroupUID, RecordServiceRetirement: &fixed.Evidence}}
		canonical, err = json.Marshal(fixed)
	} else if version == frameVersionV10 {
		if len(payload) > maxReplacementFrameBytes {
			return Frame{}, errors.New("替换执行记录超出帧预算")
		}
		var fixed replacementFrameV10
		if err := decoder.Decode(&fixed); err != nil {
			return Frame{}, err
		}
		wire = wireFrame{Scope: fixed.Scope, Origin: fixed.Origin, Command: meta.Command{Kind: meta.CmdAdvanceReplicaReplacement, ClusterUID: fixed.Scope.ClusterUID, MetaGroupUID: fixed.Scope.MetaGroupUID, AdvanceReplicaReplacement: &fixed.Evidence}}
		canonical, err = json.Marshal(fixed)
	} else if version == frameVersionV9 {
		if err := preflightV9Targets(payload); err != nil {
			return Frame{}, err
		}
		var frozen wireFrameV9
		if err := decoder.Decode(&frozen); err != nil {
			return Frame{}, fmt.Errorf("解码固定v9服务命令帧: %w", err)
		}
		cmd, commandErr := frozen.Command.command()
		if commandErr != nil {
			return Frame{}, commandErr
		}
		wire = wireFrame{Scope: frozen.Scope.scope(), Origin: frozen.Origin.origin(), InitialPeers: frozen.InitialPeers, Command: cmd}
		canonical, err = json.Marshal(wireFrameV9{Scope: freezeScopeV6(wire.Scope), Origin: freezeOriginV6(wire.Origin), InitialPeers: wire.InitialPeers, Command: freezeServiceCommandV9(wire.Command)})
	} else if version == frameVersionV8 {
		var frozen serviceStartFrameV8
		if err := decoder.Decode(&frozen); err != nil {
			return Frame{}, fmt.Errorf("解码服务启动命令帧: %w", err)
		}
		frame := frozen.frame()
		wire = wireFrame{Scope: frame.Scope, Origin: frame.Origin, InitialPeers: frame.InitialPeers, Command: frame.Command}
		canonical, err = json.Marshal(freezeServiceStartFrameV8(frame))
	} else if version == frameVersionV1 {
		var frozen wireFrameV1
		if err := decoder.Decode(&frozen); err != nil {
			return Frame{}, fmt.Errorf("解码MetaRaft命令帧: %w", err)
		}
		wire = wireFrame{Scope: frozen.Scope, Origin: frozen.Origin, InitialPeers: frozen.InitialPeers, Command: frozen.Command.command()}
		canonical, err = json.Marshal(wireFrameV1{Scope: wire.Scope, Origin: wire.Origin, InitialPeers: wire.InitialPeers, Command: freezeV1(wire.Command)})
	} else if version == frameVersionV2 {
		var frozen wireFrameV2
		if err := decoder.Decode(&frozen); err != nil {
			return Frame{}, fmt.Errorf("解码MetaRaft命令帧: %w", err)
		}
		wire = wireFrame{Scope: frozen.Scope, Origin: frozen.Origin, InitialPeers: frozen.InitialPeers, Command: frozen.Command.command()}
		canonical, err = json.Marshal(wireFrameV2{Scope: wire.Scope, Origin: wire.Origin, InitialPeers: wire.InitialPeers, Command: freezeV2(wire.Command)})
	} else if version == frameVersionV5 {
		var frozen wireFrameV5
		if err := decoder.Decode(&frozen); err != nil {
			return Frame{}, fmt.Errorf("解码MetaRaft命令帧: %w", err)
		}
		wire = wireFrame{Scope: frozen.Scope, Origin: frozen.Origin, InitialPeers: frozen.InitialPeers, Command: frozen.Command.command()}
		canonical, err = json.Marshal(wireFrameV5{Scope: wire.Scope, Origin: wire.Origin, InitialPeers: wire.InitialPeers, Command: freezeV5(wire.Command)})
	} else if version == frameVersionV6 {
		var frozen wireFrameV6
		if err := decoder.Decode(&frozen); err != nil {
			return Frame{}, fmt.Errorf("解码MetaRaft命令帧: %w", err)
		}
		wire = wireFrame{Scope: frozen.Scope.scope(), Origin: frozen.Origin.origin(), InitialPeers: frozen.InitialPeers, Command: frozen.Command.command()}
		canonical, err = json.Marshal(wireFrameV6{Scope: freezeScopeV6(wire.Scope), Origin: freezeOriginV6(wire.Origin), InitialPeers: wire.InitialPeers, Command: freezeV6(wire.Command)})
	} else if version == frameVersionV4 {
		var frozen wireFrameV4
		if err := decoder.Decode(&frozen); err != nil {
			return Frame{}, fmt.Errorf("解码MetaRaft命令帧: %w", err)
		}
		wire = wireFrame{Scope: frozen.Scope, Origin: frozen.Origin, InitialPeers: frozen.InitialPeers, Command: frozen.Command.command()}
		canonical, err = json.Marshal(wireFrameV4{Scope: wire.Scope, Origin: wire.Origin, InitialPeers: wire.InitialPeers, Command: freezeV4(wire.Command)})
	} else {
		var frozen wireFrameV3
		if err := decoder.Decode(&frozen); err != nil {
			return Frame{}, fmt.Errorf("解码MetaRaft命令帧: %w", err)
		}
		if v9Command(frozen.Command.Kind) {
			return Frame{}, errors.New("旧v3服务帧不支持完整claim；要求固定v9帧")
		}
		wire = wireFrame{Scope: frozen.Scope, Origin: frozen.Origin, InitialPeers: frozen.InitialPeers, Command: frozen.Command.command()}
		canonical, err = json.Marshal(wireFrameV3{Scope: wire.Scope, Origin: wire.Origin, InitialPeers: wire.InitialPeers, Command: freezeV3(wire.Command)})
	}
	if err != nil {
		return Frame{}, fmt.Errorf("规范化MetaRaft命令帧: %w", err)
	}
	var extra any
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		if err == nil {
			return Frame{}, errors.New("MetaRaft命令帧含有额外JSON值")
		}
		return Frame{}, fmt.Errorf("检查MetaRaft命令帧尾部: %w", err)
	}
	frame := Frame{Scope: wire.Scope, Origin: wire.Origin, InitialPeers: wire.InitialPeers, Command: wire.Command}
	if err := estimateFrame(frame); err != nil {
		return Frame{}, err
	}
	if version == frameVersionV9 {
		if err := validateServiceV9Binding(frame); err != nil {
			return Frame{}, err
		}
	}
	if err := validateFrame(frame); err != nil {
		return Frame{}, err
	}
	if (version == frameVersionV11) != (frame.Command.Kind == meta.CmdRecordServiceRetirement) || (version == frameVersionV10) != (frame.Command.Kind == meta.CmdAdvanceReplicaReplacement) || (version == frameVersionV8) != (frame.Command.Kind == meta.CmdBeginServiceTakeover) || (version == frameVersionV9) != v9FrameCommand(frame) {
		return Frame{}, errors.New("会话命令与wire版本不匹配")
	}
	if version == frameVersionV1 && (v2Command(frame.Command.Kind) || v3Command(frame.Command.Kind) || v4Command(frame.Command.Kind) || v5Command(frame.Command.Kind) || v6Command(frame.Command.Kind) || v9Command(frame.Command.Kind)) || version == frameVersionV2 && (!v2Command(frame.Command.Kind) || v3Command(frame.Command.Kind) || v4Command(frame.Command.Kind) || v5Command(frame.Command.Kind) || v6Command(frame.Command.Kind) || v9Command(frame.Command.Kind)) || version == frameVersionV3 && (!v3Command(frame.Command.Kind) || v4Command(frame.Command.Kind) || v5Command(frame.Command.Kind) || v6Command(frame.Command.Kind) || v9Command(frame.Command.Kind)) || version == frameVersionV4 && (v5Command(frame.Command.Kind) || v6Command(frame.Command.Kind) || v9Command(frame.Command.Kind) || !v4Command(frame.Command.Kind)) || version == frameVersionV5 && (v6Command(frame.Command.Kind) || v9Command(frame.Command.Kind) || !v5Command(frame.Command.Kind)) || version == frameVersionV6 && (v9Command(frame.Command.Kind) || !v6Command(frame.Command.Kind)) {
		return Frame{}, errors.New("MetaRaft命令与wire版本不匹配")
	}
	if !bytes.Equal(canonical, payload) {
		return Frame{}, errors.New("MetaRaft命令帧JSON不是规范编码")
	}
	return frame, nil
}

// requiresServiceClaimV9防止新域结构通过旧v3的指针DTO静默改变持久格式。
func requiresServiceClaimV9(kind meta.CommandKind) bool {
	switch kind {
	case meta.CmdRegisterService, meta.CmdRecordServiceInstall, meta.CmdRecordServiceStop, meta.CmdRecordPolicyObservation:
		return true
	default:
		return false
	}
}

func validateFrame(frame Frame) error {
	if err := frame.Command.Validate(); err != nil {
		return fmt.Errorf("MetaRaft命令无效: %w", err)
	}
	if frame.Scope.ClusterUID != frame.Command.ClusterUID || frame.Scope.MetaGroupUID != frame.Command.MetaGroupUID {
		return errors.New("MetaRaft帧作用域与命令作用域不匹配")
	}
	if frame.Command.Kind == meta.CmdGenesis {
		if !originZero(frame.Origin) {
			return errors.New("Genesis帧Origin必须为零")
		}
		if (len(frame.InitialPeers) != 1 && len(frame.InitialPeers) != 3) || !strictlyIncreasing(frame.InitialPeers) {
			return errors.New("Genesis帧必须携带升序的初始成员ID")
		}
		return nil
	}
	if len(frame.InitialPeers) != 0 {
		return errors.New("非Genesis帧不能携带初始成员")
	}
	if frame.Origin.ReplicaID == 0 || frame.Origin.RunID == ([16]byte{}) || frame.Origin.Sequence == 0 {
		return errors.New("非Genesis帧Origin必须完整非零")
	}
	return nil
}

func originZero(origin Origin) bool {
	return origin.ReplicaID == 0 && origin.RunID == ([16]byte{}) && origin.Sequence == 0
}

func strictlyIncreasing(values []uint64) bool {
	for i, value := range values {
		if value == 0 || (i > 0 && values[i-1] >= value) {
			return false
		}
	}
	return true
}

// estimateFrame 在JSON分配和命令克隆之前限制所有可变输入。
func estimateFrame(frame Frame) error {
	if len(frame.InitialPeers) > 3 {
		return errors.New("MetaRaft初始成员数超过上限")
	}
	budget := uint64(4096)
	addText := func(value string) bool {
		if uint64(len(value)) > math.MaxUint64/6 {
			return false
		}
		return addBudget(&budget, uint64(len(value))*6)
	}
	for _, value := range []string{string(frame.Scope.ClusterUID), string(frame.Scope.MetaGroupUID), string(frame.Command.ClusterUID), string(frame.Command.MetaGroupUID), string(frame.Command.Kind)} {
		if !addText(value) {
			return errors.New("MetaRaft命令帧估算超过载荷上限")
		}
	}
	command := frame.Command
	if command.ExecutionOrigin != nil {
		if command.ExecutionOrigin.Claim != nil && !estimateClaimV9(&budget, addText, *command.ExecutionOrigin.Claim) || !addText(command.ExecutionOrigin.SystemOperation) {
			return errors.New("ExecutionOrigin估算超过载荷上限")
		}
	}
	if command.Admin != nil {
		for _, value := range []string{string(command.Admin.ActionID), command.Admin.Principal, command.Admin.Reason, command.Admin.RequestID, command.Admin.Source, command.Admin.ObservedWallTime} {
			if !addText(value) {
				return errors.New("MetaRaft命令帧估算超过载荷上限")
			}
		}
	}
	if command.RegisterNode != nil {
		node := command.RegisterNode.Node
		for _, value := range []string{string(node.UID), node.Endpoints.Client, node.Endpoints.Admin, node.Endpoints.Raft, node.Binding.SAN, string(node.State)} {
			if !addText(value) {
				return errors.New("MetaRaft命令帧估算超过载荷上限")
			}
		}
	}
	if command.UpdateNodeEndpoints != nil {
		input := command.UpdateNodeEndpoints
		for _, value := range []string{string(input.NodeUID), input.Endpoints.Client, input.Endpoints.Admin, input.Endpoints.Raft, input.Binding.SAN} {
			if !addText(value) {
				return errors.New("MetaRaft命令帧估算超过载荷上限")
			}
		}
	}
	if command.CreateQueue != nil {
		input := command.CreateQueue
		for _, value := range []string{string(input.Definition.UID), input.Definition.Name, string(input.Definition.Mode)} {
			if !addText(value) {
				return errors.New("MetaRaft命令帧估算超过载荷上限")
			}
		}
		if !estimateTaskPolicy(&budget, addText, input.Definition.Policy.RetryAlgorithm) {
			return errors.New("MetaRaft命令策略估算超过载荷上限")
		}
		if len(input.Definition.Partitions) > 1024 || len(input.Partitions) > 1024 {
			return errors.New("MetaRaft命令分区数超过上限")
		}
		if !addBudget(&budget, uint64(len(input.Definition.Partitions))*8) || !addBudget(&budget, uint64(len(input.Partitions))*128) {
			return errors.New("MetaRaft命令帧估算超过载荷上限")
		}
		for i := range input.Definition.Partitions {
			if !addText(string(input.Definition.Partitions[i])) {
				return errors.New("MetaRaft命令帧估算超过载荷上限")
			}
		}
		for i := range input.Partitions {
			p := input.Partitions[i]
			for _, value := range []string{string(p.UID), string(p.QueueUID), string(p.OwnerGroupUID), string(p.State)} {
				if !addText(value) {
					return errors.New("MetaRaft命令帧估算超过载荷上限")
				}
			}
			if len(p.Replicas) > 3 || !addBudget(&budget, uint64(len(p.Replicas))*32) {
				return errors.New("MetaRaft命令副本数或帧估算超过上限")
			}
			for _, replica := range p.Replicas {
				if !addText(string(replica.NodeUID)) {
					return errors.New("MetaRaft命令帧估算超过载荷上限")
				}
			}
		}
	}
	if command.UpdateQueuePolicy != nil {
		if !addText(string(command.UpdateQueuePolicy.QueueUID)) || !estimateTaskPolicy(&budget, addText, command.UpdateQueuePolicy.Policy.RetryAlgorithm) {
			return errors.New("MetaRaft命令帧估算超过载荷上限")
		}
	}
	if command.ActivateNode != nil {
		r := command.ActivateNode.Receipt
		for _, value := range []string{string(command.ActivateNode.NodeUID), string(r.NodeUID), r.Endpoints.Client, r.Endpoints.Admin, r.Endpoints.Raft, r.Binding.SAN} {
			if !addText(value) {
				return errors.New("MetaRaft readiness命令估算超过载荷上限")
			}
		}
	}
	if command.BeginQueueCreation != nil && !addText(string(command.BeginQueueCreation.QueueUID)) {
		return errors.New("MetaRaft readiness命令估算超过载荷上限")
	}
	if command.RecordReplicaReady != nil {
		r := command.RecordReplicaReady.Receipt
		for _, value := range []string{r.Scope.ClusterUID, string(r.Scope.QueueUID), string(r.Scope.PartitionUID), string(r.Scope.OwnerGroupUID), string(r.NodeUID)} {
			if !addText(value) {
				return errors.New("MetaRaft readiness命令估算超过载荷上限")
			}
		}
		confCount := len(r.ConfState.Voters) + len(r.ConfState.Learners) + len(r.ConfState.VotersOutgoing) + len(r.ConfState.LearnersNext)
		if confCount > 256 || !addBudget(&budget, uint64(confCount)*8) {
			return errors.New("MetaRaft readiness ConfState 估算超过载荷上限")
		}
	}
	if command.ActivateQueueCreation != nil && !addText(string(command.ActivateQueueCreation.QueueUID)) {
		return errors.New("MetaRaft readiness命令估算超过载荷上限")
	}
	if command.BootstrapSecurity != nil {
		if !estimateCredential(&budget, addText, command.BootstrapSecurity.Credential) || !estimateRole(&budget, addText, command.BootstrapSecurity.Role) {
			return errors.New("BootstrapSecurity 估算超过载荷上限")
		}
	}
	if command.CreateCredential != nil && !estimateCredential(&budget, addText, command.CreateCredential.Credential) {
		return errors.New("CreateCredential 估算超过载荷上限")
	}
	if command.RevokeCredential != nil && !addText(string(command.RevokeCredential.KeyID)) {
		return errors.New("RevokeCredential 估算超过载荷上限")
	}
	if command.ReplaceCredentialRoles != nil {
		if len(command.ReplaceCredentialRoles.Roles) > 32 || !addText(string(command.ReplaceCredentialRoles.KeyID)) || !addBudget(&budget, uint64(len(command.ReplaceCredentialRoles.Roles))*160) {
			return errors.New("ReplaceCredentialRoles 估算超过载荷上限")
		}
		for _, id := range command.ReplaceCredentialRoles.Roles {
			if !addText(string(id)) {
				return errors.New("ReplaceCredentialRoles 估算超过载荷上限")
			}
		}
	}
	if command.UpsertRole != nil && !estimateRole(&budget, addText, command.UpsertRole.Role) {
		return errors.New("UpsertRole 估算超过载荷上限")
	}
	if command.RegisterService != nil {
		if !estimateClaimV9(&budget, addText, command.RegisterService.Claim) || !addText(string(command.RegisterService.Instance.NodeUID)) || !addBudget(&budget, uint64(len(command.RegisterService.ProofSignature))+96) {
			return errors.New("RegisterService 估算超过载荷上限")
		}
	}
	if command.RecordServiceInstall != nil {
		r := command.RecordServiceInstall.Receipt
		if !estimateClaimV9(&budget, addText, r.Claim) || !addText(string(r.ClusterUID)) || !addText(string(r.Instance.NodeUID)) || !addBudget(&budget, uint64(len(r.Signature))+256) {
			return errors.New("RecordServiceInstall 估算超过载荷上限")
		}
	}
	if command.RecordServiceStop != nil {
		r := command.RecordServiceStop.Receipt
		if !estimateClaimV9(&budget, addText, r.Claim) || !addText(string(r.ClusterUID)) || !addText(string(r.Instance.NodeUID)) || !addBudget(&budget, uint64(len(r.Signature))+128) {
			return errors.New("RecordServiceStop 估算超过载荷上限")
		}
	}
	if command.UpdateQueuePolicyRollout != nil {
		if !addText(string(command.UpdateQueuePolicyRollout.QueueUID)) || !estimateTaskPolicy(&budget, addText, command.UpdateQueuePolicyRollout.Policy.RetryAlgorithm) {
			return errors.New("UpdateQueuePolicyRollout 估算超过载荷上限")
		}
	}
	if command.RecordPolicyObservation != nil {
		o := command.RecordPolicyObservation.Observation
		if !estimateClaimV9(&budget, addText, o.Claim) {
			return errors.New("RecordPolicyObservation claim估算超过载荷上限")
		}
		for _, value := range []string{string(command.RecordPolicyObservation.ActionID), string(o.ClusterUID), string(o.QueueUID), string(o.PartitionUID), string(o.OwnerGroupUID), string(o.NodeUID)} {
			if !addText(value) {
				return errors.New("RecordPolicyObservation 估算超过载荷上限")
			}
		}
		if !addBudget(&budget, uint64(len(o.Signature))+256) {
			return errors.New("RecordPolicyObservation 估算超过载荷上限")
		}
	}
	if command.GrantServiceData != nil {
		in := command.GrantServiceData
		if len(in.Targets) > 1024 || !estimateClaimV9(&budget, addText, in.Claim) || !addBudget(&budget, uint64(len(in.Targets))*256) || !addBudget(&budget, uint64(len(in.Signature))+128) {
			return errors.New("GrantServiceData数量或帧估算超过上限")
		}
		// 先检查目标数量，再遍历全部文本，避免对失控切片做额外分配。
		for i := range in.Targets {
			t := in.Targets[i]
			for _, value := range []string{t.ClusterUID, t.MetaGroupUID, string(t.QueueUID), string(t.PartitionUID), string(t.OwnerGroupUID)} {
				if !addText(value) {
					return errors.New("GrantServiceData目标帧估算超过载荷上限")
				}
			}
		}
	}
	if command.BeginReplicaReplacement != nil {
		in := command.BeginReplicaReplacement
		for _, value := range []string{string(in.QueueUID), string(in.PartitionUID), string(in.OwnerGroupUID), string(in.OldNodeUID), string(in.TargetNodeUID)} {
			if !addText(value) {
				return errors.New("BeginReplicaReplacement 估算超过载荷上限")
			}
		}
		if !addBudget(&budget, 512) {
			return errors.New("BeginReplicaReplacement 估算超过载荷上限")
		}
	}
	if command.EnableControlCatalog != nil {
		input := command.EnableControlCatalog
		if len(input.Attributes) > 1024 {
			return errors.New("MetaRaft目录属性数超过上限")
		}
		if !addBudget(&budget, uint64(len(input.Attributes))*128) {
			return errors.New("MetaRaft目录属性估算超过载荷上限")
		}
		for _, attribute := range input.Attributes {
			for _, value := range []string{string(attribute.NodeUID), attribute.FaultDomain} {
				if !addText(value) {
					return errors.New("MetaRaft目录属性估算超过载荷上限")
				}
			}
		}
	}
	if command.EnrollDataNode != nil {
		input := command.EnrollDataNode
		for _, value := range []string{string(input.NodeUID), input.Endpoints.Client, input.Endpoints.Admin, input.Endpoints.Raft, input.Binding.SAN, input.FaultDomain} {
			if !addText(value) {
				return errors.New("MetaRaft数据节点登记帧估算超过载荷上限")
			}
		}
		if !addBudget(&budget, 32) {
			return errors.New("MetaRaft数据节点登记帧估算超过载荷上限")
		}
	}
	if in := command.BeginServiceTakeover; in != nil {
		for _, value := range []string{string(in.NodeUID), string(in.Start.Identity.NodeUID), string(in.Receipt.NodeUID), in.Receipt.Endpoints.Client, in.Receipt.Endpoints.Admin, in.Receipt.Endpoints.Raft, in.Receipt.Binding.SAN} {
			if !addText(value) {
				return errors.New("服务启动接管帧估算超限")
			}
		}
		if !addBudget(&budget, uint64(len(in.Start.Signature))+512) {
			return errors.New("服务启动接管帧估算超限")
		}
	}
	if budget > MaxPayloadBytes {
		return errors.New("MetaRaft命令帧估算超过载荷上限")
	}
	return nil
}

func estimateClaimV9(budget *uint64, addText func(string) bool, c meta.ServiceClaim) bool {
	return addText(string(c.ClusterUID)) && addText(string(c.MetaGroupUID)) && addText(string(c.Instance.NodeUID)) && addText(string(c.ActionID)) && addBudget(budget, 8+16+32+8+4)
}

func estimateTaskPolicy(budget *uint64, addText func(string) bool, retryAlgorithm string) bool {
	return addText(retryAlgorithm) && addBudget(budget, 128)
}

func estimateCredential(budget *uint64, addText func(string) bool, c meta.CredentialRecord) bool {
	if len(c.Roles) > 32 || !addText(string(c.ID)) || !addText(c.Principal) || !addBudget(budget, uint64(len(c.Roles))*160) {
		return false
	}
	for _, role := range c.Roles {
		if !addText(string(role)) {
			return false
		}
	}
	return true
}

func estimateRole(budget *uint64, addText func(string) bool, r meta.RoleRecord) bool {
	if len(r.Grants) > 256 || !addText(string(r.ID)) || !addBudget(budget, uint64(len(r.Grants))*256) {
		return false
	}
	for _, grant := range r.Grants {
		if !addText(string(grant.Permission)) || !addText(string(grant.Resource.Kind)) || !addText(string(grant.Resource.ClusterUID)) || !addText(string(grant.Resource.QueueUID)) {
			return false
		}
	}
	return true
}

func addBudget(total *uint64, amount uint64) bool {
	if amount > math.MaxUint64-*total || *total+amount > MaxPayloadBytes {
		return false
	}
	*total += amount
	return true
}
