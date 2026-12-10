package dataquery

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"unicode/utf8"

	"github.com/dong123444/RivetMQ/internal/queue"
)

var (
	ErrInvalidQuery     = errors.New("查询无效")
	ErrBudgetExceeded   = errors.New("查询预算超限")
	ErrQueryUnavailable = errors.New("查询暂不可用")
)

const (
	maxUIDBytes       = 128
	maxActionIDBytes  = 128
	maxCursorBytes    = 512
	minPageLimit      = 1
	maxPageLimit      = 32
	cursorVersion     = 1
	cursorFamilyEntry = 1
	cursorFamilySeq   = 2
)

type BudgetError struct {
	RequiredBytes uint64
	LimitBytes    uint64
}

func (e BudgetError) Error() string { return ErrBudgetExceeded.Error() }

func (e BudgetError) Is(target error) bool { return target == ErrBudgetExceeded }

func (q Query) Validate() error {
	if q.Consistency != ConsistencyEventual && q.Consistency != ConsistencyLinearizable {
		return invalidQuery("一致性类型无效")
	}
	if len(q.Cursor) > maxCursorBytes {
		return invalidQuery("cursor超长")
	}
	if !q.hasDeliveryHash && q.deliveryHash != (queue.TokenHash{}) {
		return invalidQuery("能力摘要标记无效")
	}

	switch q.Kind {
	case KindTask:
		if err := validateEntryID(q.EntryID); err != nil {
			return invalidQuery("EntryID无效")
		}
		if q.Generation != 0 || q.MessageID != "" || q.ActionID != "" || q.AfterSequence != 0 || q.Limit != 0 || len(q.Cursor) != 0 || q.hasDeliveryHash {
			return invalidQuery("Task查询包含其他分支字段")
		}
	case KindMessageIDs:
		if err := queue.ValidateMessageID(q.MessageID); err != nil {
			return invalidQuery("MessageID无效")
		}
		if err := validatePageLimit(q.Limit); err != nil {
			return err
		}
		if q.EntryID != (queue.EntryID{}) || q.Generation != 0 || q.ActionID != "" || q.AfterSequence != 0 || q.hasDeliveryHash {
			return invalidQuery("MessageIDs查询包含其他分支字段")
		}
	case KindTerminal, KindAudit:
		if err := validatePageLimit(q.Limit); err != nil {
			return err
		}
		if q.EntryID != (queue.EntryID{}) || q.Generation != 0 || q.MessageID != "" || q.ActionID != "" || q.hasDeliveryHash {
			return invalidQuery("流查询包含其他分支字段")
		}
	case KindAdminAction:
		if !validBoundedString(string(q.ActionID), maxActionIDBytes) {
			return invalidQuery("ActionID无效")
		}
		if q.EntryID != (queue.EntryID{}) || q.Generation != 0 || q.MessageID != "" || q.AfterSequence != 0 || q.Limit != 0 || len(q.Cursor) != 0 || q.hasDeliveryHash {
			return invalidQuery("Action查询包含其他分支字段")
		}
	case KindDeliveryStatus:
		if q.Consistency != ConsistencyLinearizable {
			return invalidQuery("Delivery查询必须线性一致")
		}
		if err := validateEntryID(q.EntryID); err != nil {
			return invalidQuery("EntryID无效")
		}
		if !q.hasDeliveryHash || q.MessageID != "" || q.ActionID != "" || q.AfterSequence != 0 || q.Limit != 0 || len(q.Cursor) != 0 {
			return invalidQuery("Delivery查询能力字段无效")
		}
	case KindPartitionStatus:
		if q.EntryID != (queue.EntryID{}) || q.Generation != 0 || q.MessageID != "" || q.ActionID != "" || q.AfterSequence != 0 || q.Limit != 0 || len(q.Cursor) != 0 || q.hasDeliveryHash || q.deliveryHash != (queue.TokenHash{}) {
			return invalidQuery("PartitionStatus查询包含其他分支字段")
		}
	default:
		return invalidQuery("查询类型无效")
	}
	return nil
}

func (q Query) Clone() Query {
	if q.Cursor != nil {
		q.Cursor = append([]byte{}, q.Cursor...)
	}
	return q
}

func (q Query) TokenHash() (queue.TokenHash, bool) {
	if q.Validate() != nil || q.Kind != KindDeliveryStatus || !q.hasDeliveryHash {
		return queue.TokenHash{}, false
	}
	return q.deliveryHash, true
}

func EncodeCursor(binding Binding, q Query, position CursorPosition) ([]byte, error) {
	if err := q.Validate(); err != nil {
		return nil, err
	}
	if err := validateBinding(binding); err != nil {
		return nil, err
	}
	digest, err := cursorBindingDigest(binding, q)
	if err != nil {
		return nil, err
	}
	var payload []byte
	payload = append(payload, cursorVersion)
	payload = append(payload, digest[:]...)
	switch q.Kind {
	case KindMessageIDs:
		if err := position.EntryPosition.Validate(); err != nil || position.Sequence != 0 {
			return nil, invalidQuery("MessageIDs cursor位置无效")
		}
		payload = append(payload, cursorFamilyEntry)
		payload = appendUvarint(payload, position.EntryPosition.Index)
		payload = appendUvarint(payload, uint64(position.EntryPosition.Ordinal))
	case KindTerminal, KindAudit:
		if position.Sequence == 0 || position.EntryPosition != (queue.Position{}) {
			return nil, invalidQuery("流cursor位置无效")
		}
		payload = append(payload, cursorFamilySeq)
		payload = appendUvarint(payload, uint64(position.Sequence))
	default:
		return nil, invalidQuery("该查询不支持cursor")
	}
	cursor := []byte(base64.RawURLEncoding.EncodeToString(payload))
	if len(cursor) > maxCursorBytes {
		return nil, invalidQuery("cursor超长")
	}
	return cursor, nil
}

func DecodeCursor(binding Binding, q Query) (CursorPosition, error) {
	if err := q.Validate(); err != nil {
		return CursorPosition{}, err
	}
	if q.Kind != KindMessageIDs && q.Kind != KindTerminal && q.Kind != KindAudit {
		return CursorPosition{}, invalidQuery("该查询不支持cursor")
	}
	if err := validateBinding(binding); err != nil {
		return CursorPosition{}, err
	}
	if len(q.Cursor) == 0 {
		return CursorPosition{}, nil
	}
	if len(q.Cursor) > maxCursorBytes {
		return CursorPosition{}, invalidQuery("cursor超长")
	}
	encoded := string(q.Cursor)
	payload, err := base64.RawURLEncoding.Strict().DecodeString(encoded)
	if err != nil || base64.RawURLEncoding.EncodeToString(payload) != encoded {
		return CursorPosition{}, invalidQuery("cursor编码非规范")
	}
	if len(payload) < 34 || payload[0] != cursorVersion {
		return CursorPosition{}, invalidQuery("cursor版本或长度无效")
	}
	digest, err := cursorBindingDigest(binding, q)
	if err != nil || !equalBytes(payload[1:33], digest[:]) {
		return CursorPosition{}, invalidQuery("cursor绑定不匹配")
	}
	index := 33
	family := payload[index]
	index++
	position := CursorPosition{}
	switch q.Kind {
	case KindMessageIDs:
		if family != cursorFamilyEntry {
			return CursorPosition{}, invalidQuery("cursor位置类型不匹配")
		}
		entryIndex, next, ok := readCanonicalUvarint(payload, index)
		if !ok {
			return CursorPosition{}, invalidQuery("cursor位置无效")
		}
		ordinal, next, ok := readCanonicalUvarint(payload, next)
		if !ok || ordinal > uint64(^uint32(0)) || next != len(payload) {
			return CursorPosition{}, invalidQuery("cursor位置无效")
		}
		position.EntryPosition = queue.Position{Index: entryIndex, Ordinal: uint32(ordinal)}
		if err := position.EntryPosition.Validate(); err != nil {
			return CursorPosition{}, invalidQuery("cursor位置无效")
		}
	case KindTerminal, KindAudit:
		if family != cursorFamilySeq {
			return CursorPosition{}, invalidQuery("cursor位置类型不匹配")
		}
		sequence, next, ok := readCanonicalUvarint(payload, index)
		if !ok || sequence == 0 || next != len(payload) {
			return CursorPosition{}, invalidQuery("cursor位置无效")
		}
		position.Sequence = queue.RetentionSequence(sequence)
	default:
		return CursorPosition{}, invalidQuery("该查询不支持cursor")
	}
	return position, nil
}

func validatePageLimit(limit uint32) error {
	if limit < minPageLimit || limit > maxPageLimit {
		return invalidQuery("分页limit必须为1到32")
	}
	return nil
}

func validBoundedString(value string, maxBytes int) bool {
	return len(value) > 0 && len(value) <= maxBytes && utf8.ValidString(value)
}

func validateEntryID(id queue.EntryID) error {
	if !validBoundedString(string(id.PartitionUID), maxUIDBytes) {
		return invalidQuery("PartitionUID必须为1到128字节的合法UTF-8")
	}
	if err := id.Position.Validate(); err != nil {
		return invalidQuery("EntryID位置无效")
	}
	return nil
}

func invalidQuery(reason string) error { return fmt.Errorf("%w：%s", ErrInvalidQuery, reason) }

func validateBinding(binding Binding) error {
	if !validBoundedString(binding.ClusterUID, maxUIDBytes) ||
		!validBoundedString(string(binding.QueueUID), maxUIDBytes) ||
		!validBoundedString(string(binding.PartitionUID), maxUIDBytes) ||
		!validBoundedString(string(binding.OwnerGroupUID), maxUIDBytes) {
		return invalidQuery("cursor绑定身份无效")
	}
	return nil
}

func cursorBindingDigest(binding Binding, q Query) ([32]byte, error) {
	if err := validateBinding(binding); err != nil {
		return [32]byte{}, err
	}
	if q.Kind != KindMessageIDs && q.Kind != KindTerminal && q.Kind != KindAudit {
		return [32]byte{}, invalidQuery("该查询不支持cursor")
	}
	encoded := []byte{'R', 'M', 'Q', 'C', cursorVersion}
	for _, value := range []string{binding.ClusterUID, string(binding.QueueUID), string(binding.PartitionUID), string(binding.OwnerGroupUID)} {
		encoded = appendLengthPrefixed(encoded, []byte(value))
	}
	encoded = append(encoded, byte(q.Kind), byte(q.Consistency))
	encoded = appendLengthPrefixed(encoded, []byte(q.MessageID))
	encoded = appendUvarint(encoded, uint64(q.AfterSequence))
	return sha256.Sum256(encoded), nil
}

func appendLengthPrefixed(dst, value []byte) []byte {
	var length [2]byte
	binary.BigEndian.PutUint16(length[:], uint16(len(value)))
	dst = append(dst, length[:]...)
	return append(dst, value...)
}

func appendUvarint(dst []byte, value uint64) []byte {
	var scratch [binary.MaxVarintLen64]byte
	count := binary.PutUvarint(scratch[:], value)
	return append(dst, scratch[:count]...)
}

func readCanonicalUvarint(src []byte, offset int) (uint64, int, bool) {
	if offset < 0 || offset >= len(src) {
		return 0, offset, false
	}
	value, count := binary.Uvarint(src[offset:])
	if count <= 0 {
		return 0, offset, false
	}
	var scratch [binary.MaxVarintLen64]byte
	canonicalCount := binary.PutUvarint(scratch[:], value)
	if canonicalCount != count {
		return 0, offset, false
	}
	for index := 0; index < count; index++ {
		if src[offset+index] != scratch[index] {
			return 0, offset, false
		}
	}
	return value, offset + count, true
}

func equalBytes(left, right []byte) bool {
	if len(left) != len(right) {
		return false
	}
	var difference byte
	for index := range left {
		difference |= left[index] ^ right[index]
	}
	return difference == 0
}
