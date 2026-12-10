package storage

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"reflect"
	"slices"

	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/queue"
)

var (
	ErrBodyVerifyArgument = errors.New("正文校验参数无效")
	ErrBodyVerifyLimit    = errors.New("正文校验超过实现预算")
	ErrBodyVerifyFormat   = errors.New("正文内容或引用不一致")
	ErrBodyVerifyIO       = errors.New("正文校验读取失败")
)

// BodySegmentSource由调用者提供，Reader须在整次校验中保持稳定。
// Scope须来自已验证的目录身份；这个字段本身不认证文件身份。
// 本接口借用Reader，不打开、关闭、Sync或修改它；不得在Catalog锁内等待读取。
type BodySegmentSource struct {
	Reader io.ReaderAt
	Scope  logcodec.Scope
	Size   uint64
}

type BodyVerifyLimits struct {
	MaxSegmentBytes           uint64
	MaxRecords, MaxReferences int
}

// BodySegmentCheck只描述本次读取的内容校验，不提供sealed或回收资格。
type BodySegmentCheck struct {
	Scope               logcodec.Scope
	Descriptor          SnapshotBody
	Records, References int
}

func DefaultBodyVerifyLimits() BodyVerifyLimits {
	return BodyVerifyLimits{bodySegmentTarget, 1 << 21, 65536}
}

func validateBodyVerifyLimits(limits BodyVerifyLimits) bool {
	return limits.MaxSegmentBytes >= bodyHeaderSize &&
		limits.MaxSegmentBytes <= 1<<30 &&
		limits.MaxRecords >= 1 && limits.MaxRecords <= 1<<25 &&
		limits.MaxReferences >= 1 && limits.MaxReferences <= 1<<20
}

func bodyVerifyNilReader(reader io.ReaderAt) bool {
	if reader == nil {
		return true
	}
	value := reflect.ValueOf(reader)
	switch value.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return value.IsNil()
	default:
		return false
	}
}

// bodyVerifyOnlyError接受单链包装的目标错误，但拒绝errors.Join等多重cause。
func bodyVerifyOnlyError(err, target error) bool {
	for err != nil {
		if err == target {
			return true
		}
		if _, ok := err.(interface{ Unwrap() []error }); ok {
			return false
		}
		next := errors.Unwrap(err)
		if next == nil {
			return errors.Is(err, target)
		}
		err = next
	}
	return false
}

// bodyVerifyRead要求一次完整ReadAt；已声明范围内的EOF属于内容截断。
func bodyVerifyRead(reader io.ReaderAt, data []byte, offset uint64) error {
	n, err := reader.ReadAt(data, int64(offset))
	if n < 0 || n > len(data) {
		if err == nil {
			err = io.ErrNoProgress
		}
		return fmt.Errorf("%w: offset=%d，ReaderAt返回非法长度: %w", ErrBodyVerifyIO, offset, err)
	}
	if n == len(data) && (err == nil || bodyVerifyOnlyError(err, io.EOF)) {
		return nil
	}
	if bodyVerifyOnlyError(err, io.EOF) || bodyVerifyOnlyError(err, io.ErrUnexpectedEOF) {
		return fmt.Errorf("%w: offset=%d，正文被截断: %w", ErrBodyVerifyFormat, offset, err)
	}
	if err == nil {
		err = io.ErrNoProgress
	}
	return fmt.Errorf("%w: offset=%d: %w", ErrBodyVerifyIO, offset, err)
}

func bodyVerifyRefs(input []BodyRef, scope logcodec.Scope, body SnapshotBody) ([]BodyRef, error) {
	refs := append([]BodyRef(nil), input...)
	for _, ref := range refs {
		if ref.SegmentID != body.SegmentID || ref.EntryID.Validate() != nil ||
			ref.EntryID.PartitionUID != scope.PartitionUID || ref.Length > maxBodyBytes ||
			ref.Offset < bodyHeaderSize || ref.Offset > body.Size ||
			body.Size-ref.Offset < bodyRecordOverhead ||
			ref.Length > body.Size-ref.Offset-bodyRecordOverhead {
			return nil, fmt.Errorf("%w: BodyRef字段或范围", ErrBodyVerifyFormat)
		}
	}
	slices.SortFunc(refs, func(a, b BodyRef) int {
		if a.Offset < b.Offset {
			return -1
		}
		if a.Offset > b.Offset {
			return 1
		}
		return 0
	})
	for i := 1; i < len(refs); i++ {
		if refs[i].Offset == refs[i-1].Offset && refs[i] != refs[i-1] {
			return nil, fmt.Errorf("%w: 同一物理位置引用冲突", ErrBodyVerifyFormat)
		}
	}
	return slices.Compact(refs), nil
}

// VerifyBodySegment完整顺序扫描v1段，并把给定引用绑定到真实记录边界。
// expectedScope来自manifest；source.Scope来自可信目录，二者必须完整一致。
// 成功仅证明传入集合；漏传引用、不可变性、Sync和事务一致性仍由接入层证明。
// 任一失败均返回零Check，不输出可误用的部分成功证据。
func VerifyBodySegment(source BodySegmentSource, expectedScope logcodec.Scope, expected SnapshotBody, input []BodyRef, limits BodyVerifyLimits) (BodySegmentCheck, error) {
	zero := BodySegmentCheck{}
	if bodyVerifyNilReader(source.Reader) || !validateBodyVerifyLimits(limits) ||
		validateSnapshotScope(source.Scope) != nil || validateSnapshotScope(expectedScope) != nil ||
		source.Size > math.MaxInt64 || expected.SegmentID == ([16]byte{}) ||
		expected.Size < bodyHeaderSize || expected.Size > math.MaxInt64 {
		return zero, ErrBodyVerifyArgument
	}
	// 在克隆输入或执行ReaderAt之前限制全部预算。
	if source.Size > limits.MaxSegmentBytes || expected.Size > limits.MaxSegmentBytes ||
		len(input) > limits.MaxReferences {
		return zero, ErrBodyVerifyLimit
	}
	if source.Scope != expectedScope || source.Size != expected.Size {
		return zero, fmt.Errorf("%w: 完整Scope或段大小不匹配", ErrBodyVerifyFormat)
	}
	refs, err := bodyVerifyRefs(input, expectedScope, expected)
	if err != nil {
		return zero, err
	}
	header := make([]byte, bodyHeaderSize)
	if err := bodyVerifyRead(source.Reader, header, 0); err != nil {
		return zero, err
	}
	if !bytes.Equal(header, makeBodyHeader(expectedScope.PartitionUID, expected.SegmentID)) {
		return zero, fmt.Errorf("%w: 段头身份、版本或checksum", ErrBodyVerifyFormat)
	}

	segmentHash := sha256.New()
	_, _ = segmentHash.Write(header)
	bodyHash := sha256.New()
	recordCRC := crc32.New(bodyCRCTable)
	buffer := make([]byte, 64*1024)
	var fixed [52]byte
	var trailer [4]byte
	var bodySum [32]byte
	offset := uint64(bodyHeaderSize)
	records, nextRef := 0, 0
	for offset < source.Size {
		if records == limits.MaxRecords {
			return zero, ErrBodyVerifyLimit
		}
		if source.Size-offset < bodyRecordOverhead {
			return zero, fmt.Errorf("%w: offset=%d，记录尾部不足", ErrBodyVerifyFormat, offset)
		}
		if nextRef < len(refs) && refs[nextRef].Offset < offset {
			return zero, fmt.Errorf("%w: BodyRef不在真实记录边界", ErrBodyVerifyFormat)
		}
		if err := bodyVerifyRead(source.Reader, fixed[:], offset); err != nil {
			return zero, err
		}
		length := binary.BigEndian.Uint64(fixed[:8])
		index := binary.BigEndian.Uint64(fixed[8:16])
		ordinal := binary.BigEndian.Uint32(fixed[16:20])
		if length > maxBodyBytes || length > source.Size-offset-bodyRecordOverhead || index == 0 {
			return zero, fmt.Errorf("%w: offset=%d，记录长度或应用位置", ErrBodyVerifyFormat, offset)
		}
		var storedSum [32]byte
		copy(storedSum[:], fixed[20:52])
		bodyHash.Reset()
		recordCRC.Reset()
		_, _ = segmentHash.Write(fixed[:])
		_, _ = recordCRC.Write(fixed[:])
		for consumed := uint64(0); consumed < length; {
			chunk := uint64(len(buffer))
			if length-consumed < chunk {
				chunk = length - consumed
			}
			data := buffer[:int(chunk)]
			if err := bodyVerifyRead(source.Reader, data, offset+52+consumed); err != nil {
				return zero, err
			}
			_, _ = segmentHash.Write(data)
			_, _ = bodyHash.Write(data)
			_, _ = recordCRC.Write(data)
			consumed += chunk
		}
		// 复用摘要空间，不保存全部物理记录或整个payload。
		copy(bodySum[:], bodyHash.Sum(bodySum[:0]))
		if bodySum != storedSum {
			return zero, fmt.Errorf("%w: offset=%d，正文SHA expected=%x actual=%x", ErrBodyVerifyFormat, offset, storedSum, bodySum)
		}
		if err := bodyVerifyRead(source.Reader, trailer[:], offset+52+length); err != nil {
			return zero, err
		}
		_, _ = segmentHash.Write(trailer[:])
		if binary.BigEndian.Uint32(trailer[:]) != recordCRC.Sum32() {
			return zero, fmt.Errorf("%w: offset=%d，记录CRC32C", ErrBodyVerifyFormat, offset)
		}
		if nextRef < len(refs) && refs[nextRef].Offset == offset {
			ref := refs[nextRef]
			if ref.Length != length || ref.Checksum != storedSum ||
				ref.EntryID.Position != (queue.Position{Index: index, Ordinal: ordinal}) {
				return zero, fmt.Errorf("%w: offset=%d，BodyRef与记录不匹配", ErrBodyVerifyFormat, offset)
			}
			nextRef++
		}
		offset += bodyRecordOverhead + length
		records++
	}
	if nextRef != len(refs) {
		return zero, fmt.Errorf("%w: BodyRef不在真实记录边界", ErrBodyVerifyFormat)
	}
	// 额外单字节探测确保Reader也没有声明Size之外的尾部。
	var extra [1]byte
	n, probeErr := source.Reader.ReadAt(extra[:], int64(source.Size))
	if n < 0 || n > 1 {
		if probeErr == nil {
			probeErr = io.ErrNoProgress
		}
		return zero, fmt.Errorf("%w: 尾部探测长度: %w", ErrBodyVerifyIO, probeErr)
	}
	// 先保留真实读取故障，避免额外字节或混合EOF掩盖其cause。
	if probeErr != nil && !bodyVerifyOnlyError(probeErr, io.EOF) {
		return zero, fmt.Errorf("%w: 尾部探测: %w", ErrBodyVerifyIO, probeErr)
	}
	if n != 0 {
		return zero, fmt.Errorf("%w: 段大小之外存在内容", ErrBodyVerifyFormat)
	}
	if probeErr == nil {
		return zero, fmt.Errorf("%w: 尾部探测: %w", ErrBodyVerifyIO, io.ErrNoProgress)
	}
	var actual [32]byte
	copy(actual[:], segmentHash.Sum(actual[:0]))
	if actual != expected.Checksum {
		return zero, fmt.Errorf("%w: 整段SHA expected=%x actual=%x", ErrBodyVerifyFormat, expected.Checksum, actual)
	}
	return BodySegmentCheck{Scope: expectedScope, Descriptor: SnapshotBody{SegmentID: expected.SegmentID, Size: source.Size, Checksum: actual}, Records: records, References: len(refs)}, nil
}
