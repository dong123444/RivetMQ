package storage

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"unicode/utf8"

	"github.com/dong123444/RivetMQ/internal/queue"
	"go.etcd.io/bbolt"
)

const (
	BucketMeta                = "meta"
	BucketTasks               = "tasks"
	BucketReady               = "ready"
	BucketLeased              = "leased"
	BucketRetry               = "retry"
	BucketMessage             = "message"
	BucketRenew               = "renew"
	BucketCompletion          = "completion"
	BucketDisposition         = "disposition"
	BucketTerminal            = "terminal"
	BucketAudit               = "audit"
	BucketAdminActions        = "admin_actions"
	BucketActionSequence      = "action_sequence"
	BucketBodyRefs            = "bodyrefs"
	BucketServiceFences       = "service_fences"
	BucketServiceCapabilities = "service_capabilities"
)

var (
	metaKeyQueue     = []byte("queue")
	metaKeyRetention = []byte("retention")
	metaKeyApplied   = []byte("applied")
)

type row[T any] struct {
	Version  uint16
	Payload  T
	Checksum [32]byte
}

func encodeRow[T any](value T) ([]byte, error) {
	payload, err := json.Marshal(value)
	if err != nil {
		return nil, fmt.Errorf("编码派生行 payload: %w", err)
	}
	wrapped := row[T]{Version: 1, Payload: value, Checksum: sha256.Sum256(payload)}
	encoded, err := json.Marshal(wrapped)
	if err != nil {
		return nil, fmt.Errorf("编码派生行: %w", err)
	}
	return encoded, nil
}

func decodeRow[T any](data []byte) (T, error) {
	var zero T
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	var wrapped row[T]
	if err := decoder.Decode(&wrapped); err != nil {
		return zero, fmt.Errorf("解码派生行: %w", err)
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		if err == nil {
			return zero, errors.New("派生行包含多个 JSON 值")
		}
		return zero, fmt.Errorf("派生行包含尾随数据: %w", err)
	}
	canonical, err := json.Marshal(wrapped)
	if err != nil {
		return zero, fmt.Errorf("规范化派生行: %w", err)
	}
	if !bytes.Equal(data, canonical) {
		return zero, errors.New("派生行不是唯一规范 JSON 表示")
	}
	if wrapped.Version != 1 {
		return zero, fmt.Errorf("不支持的派生行版本 %d", wrapped.Version)
	}
	payload, err := json.Marshal(wrapped.Payload)
	if err != nil {
		return zero, fmt.Errorf("重新编码派生行 payload: %w", err)
	}
	if sha256.Sum256(payload) != wrapped.Checksum {
		return zero, errors.New("派生行 SHA-256 校验失败")
	}
	return wrapped.Payload, nil
}

// keyPosition 要求调用方先验证位置，再编码为 index8+ordinal4 的大端序键。
func keyPosition(position queue.Position) []byte {
	key := make([]byte, 12)
	binary.BigEndian.PutUint64(key[:8], position.Index)
	binary.BigEndian.PutUint32(key[8:], position.Ordinal)
	return key
}

// keySequence 将 uint64 序号编码为固定宽度大端序键。
func keySequence(sequence uint64) []byte {
	key := make([]byte, 8)
	binary.BigEndian.PutUint64(key, sequence)
	return key
}

// keyEntry 将已限定到单分区的 EntryID 编码为长度前缀 UID 加位置键。
func keyEntry(id queue.EntryID) ([]byte, error) {
	if err := id.Validate(); err != nil {
		return nil, fmt.Errorf("EntryID 无效: %w", err)
	}
	partitionUID := string(id.PartitionUID)
	if len(partitionUID) > 128 || !utf8.ValidString(partitionUID) {
		return nil, errors.New("EntryID PartitionUID 必须是 1 到 128 字节的有效 UTF-8")
	}
	key := make([]byte, 2+len(partitionUID)+12)
	binary.BigEndian.PutUint16(key[:2], uint16(len(partitionUID)))
	copy(key[2:], partitionUID)
	copy(key[2+len(partitionUID):], keyPosition(id.Position))
	return key, nil
}

type txView struct {
	tx       *bbolt.Tx
	identity Identity
	err      error
}

func newTxView(tx *bbolt.Tx, identity Identity) *txView {
	view := &txView{tx: tx, identity: identity}
	if tx == nil {
		view.setError(errors.New("ReadView 缺少 bbolt transaction"))
	} else if err := identity.Validate(); err != nil {
		view.setError(fmt.Errorf("ReadView identity 无效: %w", err))
	}
	return view
}

func (v *txView) Err() error {
	if v == nil {
		return errors.New("ReadView 缺失")
	}
	return v.err
}

func (v *txView) setError(err error) {
	if v != nil && v.err == nil && err != nil {
		v.err = err
	}
}

func readTxRow[T any](view *txView, bucketName string, key []byte) (T, bool) {
	var zero T
	if view == nil || view.err != nil {
		return zero, false
	}
	if view.tx == nil {
		view.setError(errors.New("ReadView 缺少 bbolt transaction"))
		return zero, false
	}
	bucket := view.tx.Bucket([]byte(bucketName))
	if bucket == nil {
		view.setError(fmt.Errorf("缺少派生 bucket %q", bucketName))
		return zero, false
	}
	data := bucket.Get(key)
	if data == nil {
		return zero, false
	}
	value, err := decodeRow[T](data)
	if err != nil {
		view.setError(fmt.Errorf("bucket %q key %x 损坏: %w", bucketName, key, err))
		return zero, false
	}
	return value, true
}

func (v *txView) Queue() queue.QueueState {
	value, ok := readTxRow[queue.QueueState](v, BucketMeta, metaKeyQueue)
	if !ok {
		v.requireInitializedMetadata("queue")
		return queue.QueueState{}
	}
	if err := value.Validate(); err != nil {
		v.setError(fmt.Errorf("queue state 损坏: %w", err))
		return queue.QueueState{}
	}
	if value.QueueUID != v.identity.Scope.QueueUID || value.PartitionUID != v.identity.Scope.PartitionUID || value.OwnerGroupUID != v.identity.Scope.OwnerGroupUID {
		v.setError(errors.New("queue state 与 ReadView identity 不匹配"))
		return queue.QueueState{}
	}
	return value
}

func (v *txView) Task(id queue.EntryID) (queue.TaskRecord, bool) {
	key, err := keyEntry(id)
	if err != nil {
		v.setError(err)
		return queue.TaskRecord{}, false
	}
	value, ok := readTxRow[queue.TaskRecord](v, BucketTasks, key)
	if !ok {
		return queue.TaskRecord{}, false
	}
	if value.ID != id {
		v.setError(errors.New("任务记录 EntryID 与查询键不一致"))
		return queue.TaskRecord{}, false
	}
	if value.QueueUID != v.identity.Scope.QueueUID || value.ID.PartitionUID != v.identity.Scope.PartitionUID {
		v.setError(errors.New("任务记录 Queue/Partition UID 与 ReadView identity 不匹配"))
		return queue.TaskRecord{}, false
	}
	if err := value.Validate(); err != nil {
		v.setError(fmt.Errorf("任务记录损坏: %w", err))
		return queue.TaskRecord{}, false
	}
	return value.Clone(), true
}

func (v *txView) RenewReceipt(id queue.EntryID) (queue.RenewReceipt, bool) {
	key, err := keyEntry(id)
	if err != nil {
		v.setError(err)
		return queue.RenewReceipt{}, false
	}
	value, ok := readTxRow[queue.RenewReceipt](v, BucketRenew, key)
	if !ok {
		return queue.RenewReceipt{}, false
	}
	if value.EntryID != id || value.EntryID.PartitionUID != v.identity.Scope.PartitionUID || value.FromRevision == 0 || value.ToRevision <= value.FromRevision || value.Duration <= 0 || value.FirstResult.Code != queue.CodeApplied || value.FirstResult.EntryID != id || value.FirstResult.Generation != value.Generation || value.FirstResult.LeaseRevision != value.ToRevision || value.FirstResult.LeaseDuration != value.Duration || value.FirstResult.AppliedPosition.Validate() != nil {
		v.setError(errors.New("renew receipt 身份或字段关联无效"))
		return queue.RenewReceipt{}, false
	}
	return value, true
}

func (v *txView) CompletionReceipt(id queue.EntryID) (queue.CompletionReceipt, bool) {
	key, err := keyEntry(id)
	if err != nil {
		v.setError(err)
		return queue.CompletionReceipt{}, false
	}
	value, ok := readTxRow[queue.CompletionReceipt](v, BucketCompletion, key)
	if !ok {
		return queue.CompletionReceipt{}, false
	}
	if value.EntryID != id || value.EntryID.PartitionUID != v.identity.Scope.PartitionUID || value.FirstResult.Code != queue.CodeApplied || value.FirstResult.EntryID != id || value.FirstResult.Generation != value.Generation || value.FirstResult.AppliedPosition.Validate() != nil {
		v.setError(errors.New("completion receipt 身份或字段关联无效"))
		return queue.CompletionReceipt{}, false
	}
	return value, true
}

func (v *txView) DispositionReceipt(id queue.EntryID) (queue.DispositionReceipt, bool) {
	key, err := keyEntry(id)
	if err != nil {
		v.setError(err)
		return queue.DispositionReceipt{}, false
	}
	value, ok := readTxRow[queue.DispositionReceipt](v, BucketDisposition, key)
	if !ok {
		return queue.DispositionReceipt{}, false
	}
	if value.EntryID != id || value.EntryID.PartitionUID != v.identity.Scope.PartitionUID || value.FromRevision == 0 || value.FirstResult.Code != queue.CodeApplied || value.FirstResult.EntryID != id || value.FirstResult.Generation != value.Generation || value.FirstResult.AppliedPosition.Validate() != nil || (value.Kind != queue.CmdRetryableNACK && value.Kind != queue.CmdPermanentNACK) {
		v.setError(errors.New("disposition receipt 身份或字段关联无效"))
		return queue.DispositionReceipt{}, false
	}
	return value, true
}

func (v *txView) Retention() queue.RetentionState {
	value, ok := readTxRow[queue.RetentionState](v, BucketMeta, metaKeyRetention)
	if !ok {
		v.requireInitializedMetadata("retention")
		return queue.RetentionState{}
	}
	if err := value.Validate(); err != nil {
		v.setError(fmt.Errorf("retention state 损坏: %w", err))
		return queue.RetentionState{}
	}
	if value.OwnerGroupUID != v.identity.Scope.OwnerGroupUID {
		v.setError(errors.New("retention state OwnerGroupUID 与 ReadView identity 不匹配"))
		return queue.RetentionState{}
	}
	return value
}

// Genesis之前两行尚未创建；初始化之后缺行必须保持sticky损坏错误。
func (v *txView) requireInitializedMetadata(name string) {
	if v.err != nil || v.tx == nil {
		return
	}
	meta, err := stateMeta(v.tx)
	if err != nil {
		v.setError(err)
		return
	}
	if meta.GenesisPosition.Index != 0 {
		v.setError(fmt.Errorf("已初始化状态缺少%s元数据", name))
	}
}

func (v *txView) TerminalReceipt(sequence queue.RetentionSequence) (queue.TerminalReceipt, bool) {
	value, ok := readTxRow[queue.TerminalReceipt](v, BucketTerminal, keySequence(uint64(sequence)))
	if !ok {
		return queue.TerminalReceipt{}, false
	}
	if value.Sequence != sequence || value.OwnerGroupUID != v.identity.Scope.OwnerGroupUID || value.EntryID.PartitionUID != v.identity.Scope.PartitionUID {
		v.setError(errors.New("terminal receipt 身份或序号与查询键不一致"))
		return queue.TerminalReceipt{}, false
	}
	if err := value.Validate(); err != nil {
		v.setError(fmt.Errorf("terminal receipt 损坏: %w", err))
		return queue.TerminalReceipt{}, false
	}
	return value, true
}

func (v *txView) AuditRecord(sequence queue.RetentionSequence) (queue.AuditRecord, bool) {
	value, ok := readTxRow[queue.AuditRecord](v, BucketAudit, keySequence(uint64(sequence)))
	if !ok {
		return queue.AuditRecord{}, false
	}
	if value.Sequence != sequence || value.ID.OwnerGroupUID != v.identity.Scope.OwnerGroupUID || value.Context.OwnerGroupUID != v.identity.Scope.OwnerGroupUID || ((value.Context.Target.QueueUID != v.identity.Scope.QueueUID || value.Context.Target.PartitionUID != v.identity.Scope.PartitionUID) && value.Result.Code != queue.CodeQueueIDMismatch) {
		v.setError(errors.New("audit record 身份或序号与查询键不一致"))
		return queue.AuditRecord{}, false
	}
	if err := value.Validate(); err != nil {
		v.setError(fmt.Errorf("audit record 损坏: %w", err))
		return queue.AuditRecord{}, false
	}
	return value, true
}

func (v *txView) AdminAction(id queue.ActionID) (queue.AdminActionReceipt, bool) {
	key := []byte(string(id))
	value, ok := readTxRow[queue.AdminActionReceipt](v, BucketAdminActions, key)
	if !ok {
		return queue.AdminActionReceipt{}, false
	}
	if value.ActionID != id || value.OwnerGroupUID != v.identity.Scope.OwnerGroupUID {
		v.setError(errors.New("admin action 身份与查询键不一致"))
		return queue.AdminActionReceipt{}, false
	}
	if err := value.Validate(); err != nil {
		v.setError(fmt.Errorf("admin action 损坏: %w", err))
		return queue.AdminActionReceipt{}, false
	}
	bySequence, exists := readTxRow[queue.ActionID](v, BucketActionSequence, keySequence(uint64(value.Sequence)))
	if !exists {
		if v.err == nil {
			v.setError(errors.New("admin action 缺少序号反向索引"))
		}
		return queue.AdminActionReceipt{}, false
	}
	if bySequence != id {
		v.setError(errors.New("admin action 序号反向索引指向不同 action"))
		return queue.AdminActionReceipt{}, false
	}
	return value, true
}

func (v *txView) AdminActionBySequence(sequence queue.RetentionSequence) (queue.AdminActionReceipt, bool) {
	id, ok := readTxRow[queue.ActionID](v, BucketActionSequence, keySequence(uint64(sequence)))
	if !ok {
		return queue.AdminActionReceipt{}, false
	}
	value, ok := readTxRow[queue.AdminActionReceipt](v, BucketAdminActions, []byte(string(id)))
	if !ok {
		if v.err == nil {
			v.setError(errors.New("action 序号索引指向缺失记录"))
		}
		return queue.AdminActionReceipt{}, false
	}
	if value.ActionID != id || value.Sequence != sequence || value.OwnerGroupUID != v.identity.Scope.OwnerGroupUID {
		v.setError(errors.New("admin action 序号索引与记录不一致"))
		return queue.AdminActionReceipt{}, false
	}
	if err := value.Validate(); err != nil {
		v.setError(fmt.Errorf("admin action 损坏: %w", err))
		return queue.AdminActionReceipt{}, false
	}
	return value, true
}
