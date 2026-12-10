package logcodec

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"reflect"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/dong123444/RivetMQ/internal/queue"
)

const (
	frameHeaderBytes = 46
	frameVersion     = uint16(1)
	frameV2Version   = uint16(2)
	frameV5Version   = uint16(5)
)

var frameMagic = [8]byte{'R', 'V', 'M', 'Q', 'L', 'O', 'G', '1'}

type Scope struct {
	ClusterUID    string
	QueueUID      queue.QueueUID
	OwnerGroupUID queue.OwnerGroupUID
	PartitionUID  queue.PartitionUID
}

type Origin struct {
	ReplicaID uint64
	RunID     [16]byte
	Sequence  uint64
}

type Genesis struct {
	Scope        Scope
	InitialPeers []uint64
}

type FrameKind string

const (
	KindGenesis           FrameKind = "GENESIS"
	KindCommand           FrameKind = "COMMAND"
	KindBatch             FrameKind = "BATCH"
	KindClaimBatch        FrameKind = "CLAIM_BATCH"
	KindServiceFence      FrameKind = "SERVICE_FENCE"
	KindServiceCapability FrameKind = "CAPABILITY"
	KindReplicaMembership FrameKind = "REPLICA_MEMBERSHIP"
)

const MaxPayloadBytes = 8 * 1024 * 1024

type Frame struct {
	Membership        *queue.ReplicaMembershipPlan `json:",omitempty"`
	Kind              FrameKind
	Scope             Scope
	Origin            Origin
	Genesis           *Genesis
	Command           *queue.Command
	Batch             *queue.BatchCommand           `json:",omitempty"`
	Claim             *queue.ClaimBatchCommand      `json:",omitempty"`
	ServiceFence      *queue.ServiceFenceInput      `json:",omitempty"`
	ExecutionSource   *queue.DataExecutionSource    `json:",omitempty"`
	ServiceCapability *queue.ServiceCapabilityInput `json:",omitempty"`
}

// Encode 将帧编码为版本化、带 SHA-256 校验的日志记录。
func Encode(frame Frame) ([]byte, error) {
	if err := validateFrame(frame); err != nil {
		return nil, err
	}
	if frame.Kind == KindReplicaMembership {
		return encodeReplicaMembershipFrame(frame)
	}
	if frame.ExecutionSource != nil || frame.ServiceCapability != nil {
		return encodeV5Frame(frame)
	}
	if frame.Kind == KindServiceFence {
		return encodeServiceFenceFrame(frame)
	}
	if frame.Kind == KindBatch {
		return encodeBatchFrame(frame)
	}
	if frame.Kind == KindClaimBatch {
		return encodeClaimBatchFrame(frame)
	}
	dto := toV1FrameDTO(frame)
	payloadSize, err := estimateFramePayloadBytes(dto)
	if err != nil {
		return nil, fmt.Errorf("预检日志 payload: %w", err)
	}
	payload, err := json.Marshal(dto)
	if err != nil {
		return nil, fmt.Errorf("编码日志 payload: %w", err)
	}
	if len(payload) != payloadSize {
		return nil, fmt.Errorf("日志 payload 大小预估不匹配: 预估=%d 实际=%d", payloadSize, len(payload))
	}

	return makeFrame(frameVersion, payload), nil
}

// Decode 验证帧头、校验和及规范 JSON 后返回独立的帧对象。
func Decode(data []byte) (Frame, error) {
	if len(data) < frameHeaderBytes {
		return Frame{}, errors.New("日志帧头被截断")
	}
	if !bytes.Equal(data[:8], frameMagic[:]) {
		return Frame{}, errors.New("日志帧 magic 无效")
	}
	version := binary.BigEndian.Uint16(data[8:10])
	if version != frameVersion && version != frameV2Version && version != frameV3Version && version != frameV4Version && version != frameV5Version && version != frameV6Version {
		return Frame{}, errors.New("不支持的日志帧版本")
	}
	payloadLength := binary.BigEndian.Uint32(data[10:14])
	if version == frameV6Version && payloadLength > MaxMembershipPayloadBytes {
		return Frame{}, errors.New("成员payload超过32KiB")
	}
	if version == frameV4Version && payloadLength > MaxServiceFencePayloadBytes {
		return Frame{}, errors.New("围栏payload超过16KiB")
	}
	if payloadLength > MaxPayloadBytes {
		return Frame{}, fmt.Errorf("日志 payload 长度超过 %d 字节", MaxPayloadBytes)
	}
	if uint64(len(data)-frameHeaderBytes) != uint64(payloadLength) {
		return Frame{}, errors.New("日志 payload 长度与帧头不一致")
	}
	payload := data[frameHeaderBytes:]
	expected := data[14:frameHeaderBytes]
	actual := sha256.Sum256(payload)
	if !bytes.Equal(expected, actual[:]) {
		return Frame{}, errors.New("日志 payload SHA-256 校验失败")
	}
	if version == frameV4Version {
		return decodeServiceFenceFrame(payload)
	}
	if version == frameV5Version {
		return decodeV5Frame(payload)
	}
	if version == frameV6Version {
		return decodeReplicaMembershipFrame(payload)
	}
	if version == frameV2Version {
		return decodeBatchFrame(payload)
	}
	if version == frameV3Version {
		return decodeClaimBatchFrame(payload)
	}

	decoder := json.NewDecoder(bytes.NewReader(payload))
	decoder.DisallowUnknownFields()
	var dto v1FrameDTO
	if err := decoder.Decode(&dto); err != nil {
		return Frame{}, fmt.Errorf("解码日志 payload: %w", err)
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		if err == nil {
			return Frame{}, errors.New("日志 payload 含多个 JSON 值")
		}
		return Frame{}, fmt.Errorf("日志 payload 含尾随数据: %w", err)
	}
	canonical, err := json.Marshal(dto)
	if err != nil {
		return Frame{}, fmt.Errorf("规范化日志 payload: %w", err)
	}
	if !bytes.Equal(payload, canonical) {
		return Frame{}, errors.New("日志 payload 不是唯一规范 JSON 表示")
	}
	frame := fromV1FrameDTO(dto)
	if err := validateFrame(frame); err != nil {
		return Frame{}, err
	}
	return cloneFrame(frame), nil
}

func validateFrame(frame Frame) error {
	if frame.Membership != nil && frame.Kind != KindReplicaMembership {
		return errors.New("成员合同不能混入其他日志帧")
	}
	if err := validateScope(frame.Scope); err != nil {
		return fmt.Errorf("无效日志 scope: %w", err)
	}
	switch frame.Kind {
	case KindReplicaMembership:
		if frame.Membership == nil || frame.Genesis != nil || frame.Command != nil || frame.Batch != nil || frame.Claim != nil || frame.ServiceFence != nil || frame.ServiceCapability != nil || frame.ExecutionSource != nil || frame.Origin.ReplicaID == 0 || frame.Origin.RunID == ([16]byte{}) || frame.Origin.Sequence == 0 {
			return errors.New("成员帧必须仅包含固定合同及非零来源")
		}
		if err := frame.Membership.Validate(); err != nil {
			return err
		}
		if !capabilityScopeMatches(frame.Scope, frame.Membership.SourceTarget) {
			return errors.New("成员合同与日志scope不一致")
		}
	case KindGenesis:
		if frame.Genesis == nil || frame.ServiceFence != nil || frame.ExecutionSource != nil || frame.ServiceCapability != nil || frame.Command != nil || frame.Batch != nil || frame.Claim != nil {
			return errors.New("GENESIS 帧必须且只能包含 Genesis")
		}
		if frame.Origin != (Origin{}) {
			return errors.New("GENESIS 帧的 Origin 必须为零值")
		}
		if frame.Genesis.Scope != frame.Scope {
			return errors.New("GENESIS scope 与外层 scope 不一致")
		}
		if err := validatePeers(frame.Genesis.InitialPeers); err != nil {
			return err
		}
	case KindCommand:
		if frame.Command == nil || frame.ServiceFence != nil || frame.ServiceCapability != nil || frame.Genesis != nil || frame.Batch != nil || frame.Claim != nil {
			return errors.New("COMMAND 帧必须且只能包含 Command")
		}
		if frame.Origin.ReplicaID == 0 || frame.Origin.Sequence == 0 || frame.Origin.RunID == ([16]byte{}) {
			return errors.New("COMMAND 帧 Origin 的 ReplicaID、RunID 和 Sequence 必须非零")
		}
		if err := frame.Command.Validate(); err != nil {
			return fmt.Errorf("无效日志命令: %w", err)
		}
		if frame.Command.Admin != nil && frame.Command.Admin.Audit.OwnerGroupUID != frame.Scope.OwnerGroupUID {
			return errors.New("命令审计 OwnerGroupUID 与日志 scope 不一致")
		}
		if frame.Command.QueueUID != frame.Scope.QueueUID || frame.Command.PartitionUID != frame.Scope.PartitionUID {
			return errors.New("命令 Queue/Partition UID 与日志 scope 不一致")
		}
		if frame.ExecutionSource != nil {
			if err := frame.ExecutionSource.Validate(frame.Command.Kind); err != nil {
				return err
			}
			if frame.ExecutionSource.Service != nil && !executionScopeMatches(frame.Scope, frame.ExecutionSource.Service.Target) {
				return errors.New("命令执行来源与日志scope不匹配")
			}
		}
	case KindBatch:
		if frame.Batch == nil || frame.ServiceFence != nil || frame.ServiceCapability != nil || frame.Genesis != nil || frame.Command != nil || frame.Claim != nil {
			return errors.New("BATCH 帧必须且只能包含 Batch")
		}
		if frame.Origin.ReplicaID == 0 || frame.Origin.Sequence == 0 || frame.Origin.RunID == ([16]byte{}) {
			return errors.New("BATCH 帧 Origin 的 ReplicaID、RunID 和 Sequence 必须非零")
		}
		if err := frame.Batch.Validate(); err != nil {
			return fmt.Errorf("无效日志批次命令: %w", err)
		}
		if frame.Batch.QueueUID != frame.Scope.QueueUID || frame.Batch.PartitionUID != frame.Scope.PartitionUID {
			return errors.New("批次 Queue/Partition UID 与日志 scope 不一致")
		}
		if frame.ExecutionSource != nil {
			if err := frame.ExecutionSource.Validate(frame.Batch.Kind); err != nil {
				return err
			}
			if frame.ExecutionSource.Service != nil && !executionScopeMatches(frame.Scope, frame.ExecutionSource.Service.Target) {
				return errors.New("批次执行来源与日志scope不匹配")
			}
		}
	case KindClaimBatch:
		if frame.Claim == nil || frame.ServiceFence != nil || frame.ServiceCapability != nil || frame.Genesis != nil || frame.Command != nil || frame.Batch != nil {
			return errors.New("CLAIM_BATCH 帧必须且只能包含 Claim")
		}
		if frame.Origin.ReplicaID == 0 || frame.Origin.Sequence == 0 || frame.Origin.RunID == ([16]byte{}) {
			return errors.New("CLAIM_BATCH 帧 Origin 的 ReplicaID、RunID 和 Sequence 必须非零")
		}
		if err := frame.Claim.Validate(); err != nil {
			return fmt.Errorf("无效 ClaimBatch 日志命令: %w", err)
		}
		if frame.Claim.QueueUID != frame.Scope.QueueUID || frame.Claim.PartitionUID != frame.Scope.PartitionUID {
			return errors.New("ClaimBatch Queue/Partition UID 与日志 scope 不一致")
		}
		if frame.ExecutionSource != nil {
			if err := frame.ExecutionSource.Validate(queue.CmdClaim); err != nil {
				return err
			}
			if frame.ExecutionSource.Service != nil && !executionScopeMatches(frame.Scope, frame.ExecutionSource.Service.Target) {
				return errors.New("Claim执行来源与日志scope不匹配")
			}
		}
	case KindServiceFence:
		if frame.ServiceFence == nil || frame.ExecutionSource != nil || frame.ServiceCapability != nil || frame.Genesis != nil || frame.Command != nil || frame.Batch != nil || frame.Claim != nil {
			return errors.New("SERVICE_FENCE帧必须且只能包含ServiceFence")
		}
		if frame.Origin.ReplicaID == 0 || frame.Origin.Sequence == 0 || frame.Origin.RunID == ([16]byte{}) {
			return errors.New("围栏帧Origin必须非零")
		}
		if err := validateServiceFenceScope(frame.Scope); err != nil {
			return err
		}
		if err := frame.ServiceFence.Validate(); err != nil {
			return err
		}
		if frame.ServiceFence.Token.ClusterUID != frame.Scope.ClusterUID {
			return errors.New("围栏token与scope不属于同一cluster")
		}
	case KindServiceCapability:
		if frame.ServiceCapability == nil || frame.ExecutionSource != nil || frame.Genesis != nil || frame.ServiceFence != nil || frame.Command != nil || frame.Batch != nil || frame.Claim != nil {
			return errors.New("CAPABILITY帧必须且只能包含ServiceCapability")
		}
		if err := frame.ServiceCapability.Validate(); err != nil {
			return err
		}
		if frame.Origin.ReplicaID == 0 || frame.Origin.Sequence == 0 || frame.Origin.RunID == ([16]byte{}) {
			return errors.New("CAPABILITY帧Origin必须非零")
		}
		if !capabilityScopeMatches(frame.Scope, frame.ServiceCapability.Target) {
			return errors.New("能力目标与日志scope不匹配")
		}
	default:
		return fmt.Errorf("未知日志帧类型 %q", frame.Kind)
	}
	return nil
}

// estimateFramePayloadBytes 在 Marshal 前遍历当前帧结构，限制编码大小并拒绝非法 UTF-8。
func estimateFramePayloadBytes(payload any) (int, error) {
	counter := jsonSizeCounter{limit: MaxPayloadBytes}
	if err := counter.value(reflect.ValueOf(payload)); err != nil {
		return 0, err
	}
	return counter.size, nil
}

type jsonSizeCounter struct {
	size  int
	limit int
}

func (c *jsonSizeCounter) add(n int) error {
	if n < 0 || n > c.limit-c.size {
		return fmt.Errorf("日志 payload 超过 %d 字节", c.limit)
	}
	c.size += n
	return nil
}

func (c *jsonSizeCounter) quotedString(value string) error {
	if err := c.add(1); err != nil {
		return err
	}
	for i := 0; i < len(value); {
		r, width := utf8.DecodeRuneInString(value[i:])
		if r == utf8.RuneError && width == 1 {
			return errors.New("文本字段包含非法 UTF-8")
		}
		switch {
		case r == '"' || r == '\\' || r == '\b' || r == '\f' || r == '\n' || r == '\r' || r == '\t':
			if err := c.add(2); err != nil {
				return err
			}
		case r < 0x20 || r == '<' || r == '>' || r == '&' || r == '\u2028' || r == '\u2029':
			if err := c.add(6); err != nil {
				return err
			}
		default:
			if err := c.add(width); err != nil {
				return err
			}
		}
		i += width
	}
	return c.add(1)
}

func (c *jsonSizeCounter) value(value reflect.Value) error {
	if !value.IsValid() {
		return c.add(4) // null
	}
	switch value.Kind() {
	case reflect.Interface, reflect.Pointer:
		if value.IsNil() {
			return c.add(4)
		}
		return c.value(value.Elem())
	case reflect.String:
		return c.quotedString(value.String())
	case reflect.Bool:
		if value.Bool() {
			return c.add(4)
		}
		return c.add(5)
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return c.add(len(strconv.FormatInt(value.Int(), 10)))
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		return c.add(len(strconv.FormatUint(value.Uint(), 10)))
	case reflect.Slice:
		if value.IsNil() {
			return c.add(4)
		}
		if value.Type().Elem().Kind() == reflect.Uint8 {
			length := uint64(value.Len())
			encodedLength := length/3*4 + map[uint64]uint64{0: 0, 1: 4, 2: 4}[length%3]
			if err := c.add(2); err != nil {
				return err
			}
			if encodedLength > uint64(c.limit-c.size) {
				return fmt.Errorf("日志 payload 超过 %d 字节", c.limit)
			}
			return c.add(int(encodedLength))
		}
		return c.sequence(value)
	case reflect.Array:
		return c.sequence(value)
	case reflect.Struct:
		return c.object(value)
	default:
		return fmt.Errorf("无法预估 JSON 类型 %s", value.Type())
	}
}

func (c *jsonSizeCounter) sequence(value reflect.Value) error {
	if err := c.add(1); err != nil { // [
		return err
	}
	for i := 0; i < value.Len(); i++ {
		if i != 0 {
			if err := c.add(1); err != nil {
				return err
			}
		}
		if err := c.value(value.Index(i)); err != nil {
			return err
		}
	}
	return c.add(1) // ]
}

func (c *jsonSizeCounter) object(value reflect.Value) error {
	if err := c.add(1); err != nil { // {
		return err
	}
	written := 0
	for i := 0; i < value.NumField(); i++ {
		field := value.Type().Field(i)
		if field.PkgPath != "" {
			continue
		}
		name, options, _ := strings.Cut(field.Tag.Get("json"), ",")
		if name == "-" {
			continue
		}
		fieldValue := value.Field(i)
		if options == "omitempty" && emptyJSONValue(fieldValue) {
			continue
		}
		if written != 0 {
			if err := c.add(1); err != nil {
				return err
			}
		}
		if name == "" {
			name = field.Name
		}
		if err := c.quotedString(name); err != nil {
			return err
		}
		if err := c.add(1); err != nil { // :
			return err
		}
		if options == "string" {
			return fmt.Errorf("尚不支持 JSON string 标签: %s.%s", value.Type(), field.Name)
		}
		if err := c.value(fieldValue); err != nil {
			return err
		}
		written++
	}
	return c.add(1) // }
}

func emptyJSONValue(value reflect.Value) bool {
	switch value.Kind() {
	case reflect.Array, reflect.Map, reflect.Slice, reflect.String:
		return value.Len() == 0
	case reflect.Bool:
		return !value.Bool()
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return value.Int() == 0
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		return value.Uint() == 0
	case reflect.Interface, reflect.Pointer:
		return value.IsNil()
	default:
		return false
	}
}

func validateScope(scope Scope) error {
	for name, value := range map[string]string{
		"ClusterUID":    scope.ClusterUID,
		"QueueUID":      string(scope.QueueUID),
		"OwnerGroupUID": string(scope.OwnerGroupUID),
		"PartitionUID":  string(scope.PartitionUID),
	} {
		if len(value) < 1 || len(value) > 128 || !utf8.ValidString(value) {
			return fmt.Errorf("%s 必须为 1 到 128 字节的有效 UTF-8", name)
		}
	}
	return nil
}

func capabilityScopeMatches(scope Scope, target queue.ServiceTarget) bool {
	return scope.ClusterUID == target.ClusterUID && string(scope.QueueUID) == string(target.QueueUID) && string(scope.PartitionUID) == string(target.PartitionUID) && string(scope.OwnerGroupUID) == string(target.OwnerGroupUID)
}

func executionScopeMatches(scope Scope, target queue.ServiceTarget) bool {
	return capabilityScopeMatches(scope, target)
}

func validatePeers(peers []uint64) error {
	if len(peers) != 1 && len(peers) != 3 {
		return errors.New("Genesis InitialPeers 必须恰有 1 或 3 个成员")
	}
	for i, peer := range peers {
		if peer == 0 || (i > 0 && peers[i-1] >= peer) {
			return errors.New("Genesis InitialPeers 必须为非零、严格升序且唯一")
		}
	}
	return nil
}

func cloneFrame(frame Frame) Frame {
	if frame.Membership != nil {
		copy := frame.Membership.Clone()
		frame.Membership = &copy
	}
	if frame.ServiceFence != nil {
		input := *frame.ServiceFence
		frame.ServiceFence = &input
	}
	if frame.ServiceCapability != nil {
		input := *frame.ServiceCapability
		frame.ServiceCapability = &input
	}
	if frame.ExecutionSource != nil {
		source := *frame.ExecutionSource
		if source.Service != nil {
			svc := *source.Service
			source.Service = &svc
		}
		frame.ExecutionSource = &source
	}
	if frame.Claim != nil {
		claim := frame.Claim.Clone()
		frame.Claim = &claim
	}
	if frame.Genesis != nil {
		genesis := *frame.Genesis
		genesis.InitialPeers = append([]uint64(nil), frame.Genesis.InitialPeers...)
		frame.Genesis = &genesis
	}
	if frame.Command != nil {
		command := *frame.Command
		if command.Publish != nil {
			publish := *command.Publish
			publish.Envelope.Metadata = command.Publish.Envelope.Metadata
			if command.Publish.Envelope.Metadata.Headers != nil {
				publish.Envelope.Metadata.Headers = make([]queue.Header, len(command.Publish.Envelope.Metadata.Headers))
				copy(publish.Envelope.Metadata.Headers, command.Publish.Envelope.Metadata.Headers)
			}
			if command.Publish.Envelope.Body != nil {
				publish.Envelope.Body = make([]byte, len(command.Publish.Envelope.Body))
				copy(publish.Envelope.Body, command.Publish.Envelope.Body)
			}
			command.Publish = &publish
		}
		frame.Command = &command
	}
	if frame.Batch != nil {
		batch := frame.Batch.Clone()
		frame.Batch = &batch
	}
	if frame.Claim != nil {
		claim := frame.Claim.Clone()
		frame.Claim = &claim
	}
	return frame
}
