package logcodec

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"reflect"
	"time"

	"github.com/dong123444/RivetMQ/internal/queue"
)

const maxBatchCommandJSONBytes = 1 << 20

// PublishBatchEnvelopeBudget 按最大策略编码开销预留固定字段，返回可用于消息数组内容的字节数。
func PublishBatchEnvelopeBudget(queueUID queue.QueueUID, partitionUID queue.PartitionUID) (int, error) {
	policy := queue.DefaultTaskPolicy(math.MaxUint64)
	policy.MaxDeliveryAttempts = math.MaxUint32
	policy.RetryMultiplier = math.MaxUint32
	policy.MaxMessageBytes = math.MaxUint32
	policy.LeaseDuration = time.Hour
	policy.RetryBaseDelay = math.MaxInt64
	policy.RetryMaxDelay = math.MaxInt64
	policy.TerminalResultRetention = math.MaxInt64
	policy.RedriveCooldown = 24 * time.Hour
	command := queue.BatchCommand{Kind: queue.CmdPublishBatch, QueueUID: queueUID, PartitionUID: partitionUID,
		Publish: &queue.PublishBatchInput{Policy: policy, Envelopes: []queue.MessageEnvelope{}}}
	size, err := batchCommandJSONSize(command)
	if err != nil {
		return 0, err
	}
	return maxBatchCommandJSONBytes - size, nil
}

// PublishEnvelopeJSONSize 用日志编码器的规则计入转义字符和 Base64 正文，不生成 JSON 或复制正文。
func PublishEnvelopeJSONSize(envelope queue.MessageEnvelope) (int, error) {
	counter := jsonSizeCounter{limit: maxBatchCommandJSONBytes}
	if err := counter.value(reflect.ValueOf(envelope)); err != nil {
		return 0, err
	}
	return counter.size, nil
}

// CheckBatchCommandBudget 在编码前以有界遍历计算规范批次命令 JSON 大小，不复制正文。
func CheckBatchCommandBudget(command queue.BatchCommand) error {
	if err := command.Validate(); err != nil {
		return fmt.Errorf("无效批次命令: %w", err)
	}
	if _, err := batchCommandJSONSize(command); err != nil {
		return err
	}
	return nil
}

func batchCommandJSONSize(command queue.BatchCommand) (int, error) {
	counter := jsonSizeCounter{limit: maxBatchCommandJSONBytes}
	if err := counter.value(reflect.ValueOf(command)); err != nil {
		return 0, fmt.Errorf("批次命令规范 JSON 超过或无法满足 %d 字节预算: %w", maxBatchCommandJSONBytes, err)
	}
	return counter.size, nil
}

func encodeBatchFrame(frame Frame) ([]byte, error) {
	commandSize, err := batchCommandJSONSize(*frame.Batch)
	if err != nil {
		return nil, err
	}
	dto := toV2FrameDTO(frame)
	payloadSize, err := estimateFramePayloadBytes(dto)
	if err != nil {
		return nil, fmt.Errorf("预检 BATCH 日志 payload: %w", err)
	}
	commandJSON, err := json.Marshal(dto.Batch)
	if err != nil {
		return nil, fmt.Errorf("编码批次命令 JSON: %w", err)
	}
	if len(commandJSON) != commandSize {
		return nil, fmt.Errorf("批次命令 JSON 大小预估不匹配: 预估=%d 实际=%d", commandSize, len(commandJSON))
	}
	payload, err := json.Marshal(dto)
	if err != nil {
		return nil, fmt.Errorf("编码 BATCH 日志 payload: %w", err)
	}
	if len(payload) != payloadSize {
		return nil, fmt.Errorf("BATCH 日志 payload 大小预估不匹配: 预估=%d 实际=%d", payloadSize, len(payload))
	}
	return makeFrame(frameV2Version, payload), nil
}

func decodeBatchFrame(payload []byte) (Frame, error) {
	decoder := json.NewDecoder(bytes.NewReader(payload))
	decoder.DisallowUnknownFields()
	var dto v2FrameDTO
	if err := decoder.Decode(&dto); err != nil {
		return Frame{}, fmt.Errorf("解码 BATCH 日志 payload: %w", err)
	}
	if err := requireJSONEOF(decoder); err != nil {
		return Frame{}, err
	}
	if dto.Kind != KindBatch {
		return Frame{}, errors.New("版本 2 日志帧只允许 BATCH")
	}
	if dto.Batch == nil {
		return Frame{}, errors.New("BATCH 帧缺少 Batch payload")
	}
	frame := fromV2FrameDTO(dto)
	if _, err := batchCommandJSONSize(*frame.Batch); err != nil {
		return Frame{}, err
	}
	canonical, err := json.Marshal(dto)
	if err != nil {
		return Frame{}, fmt.Errorf("规范化 BATCH 日志 payload: %w", err)
	}
	if !bytes.Equal(payload, canonical) {
		return Frame{}, errors.New("BATCH 日志 payload 不是唯一规范 JSON 表示")
	}
	if err := validateFrame(frame); err != nil {
		return Frame{}, err
	}
	return cloneFrame(frame), nil
}

func makeFrame(version uint16, payload []byte) []byte {
	out := make([]byte, frameHeaderBytes+len(payload))
	copy(out[:8], frameMagic[:])
	binary.BigEndian.PutUint16(out[8:10], version)
	binary.BigEndian.PutUint32(out[10:14], uint32(len(payload)))
	digest := sha256.Sum256(payload)
	copy(out[14:frameHeaderBytes], digest[:])
	copy(out[frameHeaderBytes:], payload)
	return out
}

func requireJSONEOF(decoder *json.Decoder) error {
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		if err == nil {
			return errors.New("日志 payload 含多个 JSON 值")
		}
		return fmt.Errorf("日志 payload 含尾随数据: %w", err)
	}
	return nil
}
