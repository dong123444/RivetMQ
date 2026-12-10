package storage

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"math"
	"reflect"

	"github.com/dong123444/RivetMQ/internal/queue"
	"go.etcd.io/bbolt"
)

type StateSnapshotKV struct{ Key, Value []byte }
type StateSnapshotBucket struct {
	Name string
	Rows []StateSnapshotKV
}
type StateSnapshotRows struct {
	Info         StateSnapshotInfo
	Buckets      []StateSnapshotBucket
	BodyRefs     []BodyRef
	LogicalBytes uint64
	RowCount     uint64
}
type StateSnapshotRowsLimits struct{ MaxRows int }

func DefaultStateSnapshotRowsLimits() StateSnapshotRowsLimits {
	return StateSnapshotRowsLimits{MaxRows: 262144}
}

var snapshotRowBuckets = [...]string{
	BucketMeta, BucketTasks, BucketReady, BucketLeased, BucketRetry,
	BucketMessage, BucketRenew, BucketCompletion, BucketDisposition,
	BucketTerminal, BucketAudit, BucketAdminActions, BucketActionSequence, BucketBodyRefs, BucketServiceFences, BucketServiceCapabilities,
}

func snapshotRowsFormat(cause error) error {
	if cause == nil {
		cause = errors.New("完整状态行或关联不一致")
	}
	return errors.Join(ErrStateSnapshotFormat, cause)
}

// Rows不开放源事务；调用者拥有输出副本，仍须另行完成文件与正文发布证明。
func (v *StateSnapshotRead) Rows(ctx context.Context, l StateSnapshotRowsLimits) (out StateSnapshotRows, err error) {
	if v == nil || v.store == nil || ctx == nil || l.MaxRows < 1 || l.MaxRows > 1048576 {
		return out, ErrStateSnapshotArgument
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	defer func() {
		if err != nil {
			out = StateSnapshotRows{}
		}
	}()
	if v.closed {
		return out, stateSnapshotState(v.closeErr)
	}
	if err = ctx.Err(); err != nil {
		return out, err
	}
	if v.info.Meta.GenesisPosition.Index == 0 {
		return out, ErrStateSnapshotState
	}
	if v.ops.beforeRows != nil {
		v.ops.beforeRows()
	}
	if err = ctx.Err(); err != nil {
		return out, err
	}
	expected := make(map[string]bool, len(snapshotRowBuckets))
	for _, name := range snapshotRowBuckets {
		expected[name] = true
	}
	count := 0
	err = v.tx.ForEach(func(name []byte, bucket *bbolt.Bucket) error {
		if !expected[string(name)] || bucket.Sequence() != 0 {
			return snapshotRowsFormat(nil)
		}
		count++
		return ctx.Err()
	})
	if err != nil {
		return out, err
	}
	if count != len(snapshotRowBuckets) {
		return out, snapshotRowsFormat(nil)
	}
	// 围栏有比通用行预算更小的上限，必须在复制任何行之前检查。
	if _, _, _, err = serviceFenceRowsInTx(v.tx, v.info.Meta, v.store.identity.Scope.ClusterUID, true); err != nil {
		return out, snapshotRowsFormat(err)
	}
	if _, _, _, err = serviceCapabilityRowsInTx(v.tx, v.info.Meta, v.store.identity, true); err != nil {
		return out, snapshotRowsFormat(err)
	}
	// 完整唯一行预算从零开始，包含一次applied，不重用旧BodyRefs的局部计费。
	budget := stateSnapshotBudget{limits: v.limits}
	for _, name := range snapshotRowBuckets {
		b := v.tx.Bucket([]byte(name))
		dst := StateSnapshotBucket{Name: name}
		c := b.Cursor()
		for k, value := c.First(); k != nil; k, value = c.Next() {
			if err = ctx.Err(); err != nil {
				return out, err
			}
			if out.RowCount >= uint64(l.MaxRows) {
				return out, ErrStateSnapshotLimit
			}
			if err = budget.row(k, value); err != nil {
				return out, err
			}
			dst.Rows = append(dst.Rows, StateSnapshotKV{Key: bytes.Clone(k), Value: bytes.Clone(value)})
			out.RowCount++
		}
		out.Buckets = append(out.Buckets, dst)
	}
	// 所有行已先受限，关联Get只借用同一事务，不突破单行解码预算。
	out.BodyRefs, err = snapshotRowsValidate(ctx, v)
	if err != nil {
		return out, err
	}
	if err = ctx.Err(); err != nil {
		return out, err
	}
	out.Info = stateSnapshotCloneInfo(v.info)
	out.LogicalBytes = budget.used
	return out, nil
}

func snapshotRowsValidate(ctx context.Context, v *StateSnapshotRead) ([]BodyRef, error) {
	meta, err := stateMeta(v.tx)
	if err != nil || !reflect.DeepEqual(meta, v.info.Meta) || v.info.Scope != v.store.identity.Scope {
		return nil, snapshotRowsFormat(err)
	}
	if _, err = canonicalSnapshotConf(meta.ConfState); err != nil {
		if errors.Is(err, ErrSnapshotLimit) {
			return nil, errors.Join(ErrStateSnapshotLimit, err)
		}
		return nil, snapshotRowsFormat(err)
	}
	if v.tx.Bucket([]byte(BucketMeta)).Stats().KeyN != 3 {
		return nil, snapshotRowsFormat(nil)
	}
	view := newTxView(v.tx, v.store.identity)
	if _, _, _, err := scanServiceFenceRows(meta, v.store.identity.Scope.ClusterUID, func(yield func([]byte, []byte) error) error {
		bucket := v.tx.Bucket([]byte(BucketServiceFences))
		if bucket == nil || bucket.Sequence() != 0 {
			return errors.New("服务围栏强制桶缺失或序列无效")
		}
		return bucket.ForEach(func(key, value []byte) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			return yield(key, value)
		})
	}, true); err != nil {
		if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
			return nil, err
		}
		return nil, snapshotRowsFormat(err)
	}
	q, retention := view.Queue(), view.Retention()
	if _, _, _, err := serviceCapabilityRowsInTx(v.tx, meta, v.store.identity, true); err != nil {
		return nil, snapshotRowsFormat(err)
	}
	s := meta.AppliedIndex
	if view.err != nil || q.Fence.Position.Index > s {
		return nil, snapshotRowsFormat(view.err)
	}
	for _, stream := range []queue.StreamState{retention.Terminal, retention.Audit, retention.Action} {
		if stream.PrunedAt.Index > s {
			return nil, snapshotRowsFormat(nil)
		}
	}
	var refs []BodyRef
	for _, name := range snapshotRowBuckets {
		c := v.tx.Bucket([]byte(name)).Cursor()
		for k, value := c.First(); k != nil; k, value = c.Next() {
			if err = ctx.Err(); err != nil {
				return nil, err
			}
			if err = snapshotRowsValidateRow(view, name, k, value, s, &refs, v.limits.MaxReferences); err != nil {
				if errors.Is(err, ErrStateSnapshotLimit) {
					return nil, err
				}
				return nil, snapshotRowsFormat(err)
			}
			if view.err != nil {
				return nil, snapshotRowsFormat(view.err)
			}
		}
	}
	for _, item := range []struct {
		name   string
		stream queue.StreamState
	}{
		{BucketTerminal, retention.Terminal}, {BucketAudit, retention.Audit}, {BucketActionSequence, retention.Action},
	} {
		var n uint64
		c := v.tx.Bucket([]byte(item.name)).Cursor()
		length := uint64(item.stream.LastSequence - item.stream.PrunedThrough)
		for k, _ := c.First(); k != nil; k, _ = c.Next() {
			if err = ctx.Err(); err != nil {
				return nil, err
			}
			if len(k) != 8 || n >= length || binary.BigEndian.Uint64(k) != uint64(item.stream.PrunedThrough)+n+1 {
				return nil, snapshotRowsFormat(nil)
			}
			n++
		}
		if n != length {
			return nil, snapshotRowsFormat(nil)
		}
	}
	return refs, nil
}

func snapshotRowsTask(view *txView, task queue.TaskRecord, key []byte, s uint64) error {
	expected, err := keyEntry(task.ID)
	if err != nil || !bytes.Equal(expected, key) || task.QueueUID != view.identity.Scope.QueueUID || task.ID.PartitionUID != view.identity.Scope.PartitionUID {
		return errors.Join(err, errors.New("任务物理key或作用域不一致"))
	}
	for _, pos := range []queue.Position{task.ID.Position, task.ReadySequence, task.DLQPosition, task.RedriveEligiblePosition} {
		if pos.Index > s {
			return errors.New("任务来源超过固定S")
		}
	}
	if err = queue.ValidateSnapshotTask(view, task); err != nil {
		return err
	}
	keys, err := taskIndexKeys(task)
	if err != nil {
		return err
	}
	for name, k := range keys {
		id, readErr := decodeRow[queue.EntryID](view.tx.Bucket([]byte(name)).Get(k))
		if readErr != nil || id != task.ID {
			return errors.Join(readErr, errors.New("任务正向索引不一致"))
		}
	}
	return nil
}

func snapshotRowsRef(view *txView, task queue.TaskRecord) (BodyRef, error) {
	ref, err := stateBodyRef(view.tx, task)
	if err != nil {
		return BodyRef{}, err
	}
	if ref.Length > maxBodyBytes || ref.Offset > math.MaxInt64-uint64(bodyRecordOverhead)-ref.Length {
		return BodyRef{}, errors.New("正文引用长度或偏移溢出")
	}
	return ref, nil
}

func snapshotRowsValidateRow(view *txView, name string, key, value []byte, s uint64, refs *[]BodyRef, maxRefs int) error {
	bad := func() error { return errors.New("快照物理行不一致") }
	sequence := func() (queue.RetentionSequence, error) {
		if len(key) != 8 {
			return 0, bad()
		}
		return queue.RetentionSequence(binary.BigEndian.Uint64(key)), nil
	}
	taskFor := func(id queue.EntryID) (queue.TaskRecord, error) {
		task, ok := view.Task(id)
		if !ok || view.err != nil {
			return queue.TaskRecord{}, errors.Join(view.err, bad())
		}
		return task, nil
	}
	receiptKey := func(id queue.EntryID, result queue.Result) error {
		expected, err := keyEntry(id)
		if err != nil || !bytes.Equal(expected, key) || result.AppliedPosition.Index > s {
			return errors.Join(err, bad())
		}
		_, err = taskFor(id)
		return err
	}
	switch name {
	case BucketServiceFences:
		// 全表已统一校验摘要、scope及Data位置；此处保留逐行严格解码。
		_, err := decodeRow[queue.ServiceFenceRecord](value)
		return err
	case BucketServiceCapabilities:
		_, err := decodeRow[queue.ServiceCapabilityRecord](value)
		return err
	case BucketMeta:
		switch {
		case bytes.Equal(key, metaKeyApplied):
			_, err := stateMeta(view.tx)
			return err
		case bytes.Equal(key, metaKeyQueue):
			_ = view.Queue()
			return view.err
		case bytes.Equal(key, metaKeyRetention):
			_ = view.Retention()
			return view.err
		default:
			return bad()
		}
	case BucketTasks:
		task, err := decodeRow[queue.TaskRecord](value)
		if err != nil {
			return err
		}
		if err = snapshotRowsTask(view, task, key, s); err != nil {
			return err
		}
		if len(*refs) >= maxRefs {
			return ErrStateSnapshotLimit
		}
		ref, err := snapshotRowsRef(view, task)
		if err != nil {
			return err
		}
		*refs = append(*refs, ref)
		return nil
	case BucketReady, BucketLeased, BucketRetry, BucketMessage:
		id, err := decodeRow[queue.EntryID](value)
		if err != nil {
			return err
		}
		task, err := taskFor(id)
		if err != nil {
			return err
		}
		keys, err := taskIndexKeys(task)
		if err != nil {
			return err
		}
		expected, ok := keys[name]
		if !ok || !bytes.Equal(expected, key) {
			return bad()
		}
		return nil
	case BucketRenew:
		r, err := decodeRow[queue.RenewReceipt](value)
		if err != nil {
			return err
		}
		if err = receiptKey(r.EntryID, r.FirstResult); err != nil {
			return err
		}
		_, ok := view.RenewReceipt(r.EntryID)
		if !ok {
			return bad()
		}
		return view.err
	case BucketCompletion:
		r, err := decodeRow[queue.CompletionReceipt](value)
		if err != nil {
			return err
		}
		if err = receiptKey(r.EntryID, r.FirstResult); err != nil {
			return err
		}
		_, ok := view.CompletionReceipt(r.EntryID)
		if !ok {
			return bad()
		}
		return view.err
	case BucketDisposition:
		r, err := decodeRow[queue.DispositionReceipt](value)
		if err != nil {
			return err
		}
		if err = receiptKey(r.EntryID, r.FirstResult); err != nil {
			return err
		}
		_, ok := view.DispositionReceipt(r.EntryID)
		if !ok {
			return bad()
		}
		return view.err
	case BucketTerminal:
		seq, err := sequence()
		if err != nil {
			return err
		}
		r, status, err := queue.LookupTerminal(view, seq)
		if err != nil || status != queue.LookupFound || r.SourcePosition.Index > s {
			return errors.Join(err, bad())
		}
		return view.err
	case BucketAudit:
		seq, err := sequence()
		if err != nil {
			return err
		}
		r, status, err := queue.LookupAudit(view, seq)
		if err != nil || status != queue.LookupFound || r.ID.Position.Index > s || r.Result.AppliedPosition.Index > s {
			return errors.Join(err, bad())
		}
		return view.err
	case BucketAdminActions:
		r, status, err := queue.LookupAdminAction(view, queue.ActionID(string(key)))
		if err != nil || status != queue.LookupFound || r.AuditID.Position.Index > s || r.FirstResult.AppliedPosition.Index > s {
			return errors.Join(err, bad())
		}
		return view.err
	case BucketActionSequence:
		seq, err := sequence()
		if err != nil {
			return err
		}
		_, status, err := queue.LookupAdminActionSequence(view, seq)
		if err != nil || status != queue.LookupFound {
			return errors.Join(err, bad())
		}
		return view.err
	case BucketBodyRefs:
		ref, err := decodeRow[BodyRef](value)
		if err != nil {
			return err
		}
		task, err := taskFor(ref.EntryID)
		if err != nil {
			return err
		}
		expected, err := keyEntry(task.ID)
		if err != nil || !bytes.Equal(expected, key) {
			return errors.Join(err, bad())
		}
		actual, err := snapshotRowsRef(view, task)
		if err != nil || actual != ref {
			return errors.Join(err, bad())
		}
		return nil
	default:
		return bad()
	}
}
