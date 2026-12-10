package storage

import (
	"errors"
	"fmt"
	"slices"

	"github.com/dong123444/RivetMQ/internal/dataquery"
	"github.com/dong123444/RivetMQ/internal/queue"
	"go.etcd.io/bbolt"
)

const (
	dataQueryMaxRowBytes    = uint64(1 << 20)
	dataQueryMaxScanBytes   = uint64(2 << 20)
	dataQueryStatusMaxTasks = 1 << 16
	dataQueryStatusMaxBytes = uint64(64 << 20)
)

type dataQueryBudget struct {
	tx      *bbolt.Tx
	used    uint64
	maxScan uint64
	rows    map[string][]byte
}

func newDataQueryBudget(tx *bbolt.Tx) *dataQueryBudget {
	return &dataQueryBudget{tx: tx, maxScan: dataQueryMaxScanBytes, rows: make(map[string][]byte)}
}

func (b *dataQueryBudget) row(bucketName string, key []byte) ([]byte, error) {
	cacheKey := bucketName + "\x00" + string(key)
	if value, exists := b.rows[cacheKey]; exists {
		return value, nil
	}
	bucket := b.tx.Bucket([]byte(bucketName))
	if bucket == nil {
		return nil, dataQueryCorrupt(fmt.Errorf("缺少派生 bucket %q", bucketName))
	}
	value := bucket.Get(key)
	if value == nil {
		b.rows[cacheKey] = nil
		return nil, nil
	}
	if err := b.account(key, value); err != nil {
		return nil, err
	}
	b.rows[cacheKey] = value
	return value, nil
}

func (b *dataQueryBudget) account(key, value []byte) error {
	size := uint64(len(key)) + uint64(len(value))
	if size > dataQueryMaxRowBytes {
		return dataquery.BudgetError{RequiredBytes: size, LimitBytes: dataQueryMaxRowBytes}
	}
	if b.used > b.maxScan || size > b.maxScan-b.used {
		return dataquery.BudgetError{RequiredBytes: b.used + size, LimitBytes: b.maxScan}
	}
	b.used += size
	return nil
}

func (b *dataQueryBudget) cursorRow(bucket string, key, value []byte) error {
	cacheKey := bucket + "\x00" + string(key)
	if _, exists := b.rows[cacheKey]; exists {
		return nil
	}
	if err := b.account(key, value); err != nil {
		return err
	}
	b.rows[cacheKey] = value
	return nil
}

func dataQueryCorrupt(err error) error {
	if err == nil {
		err = errors.New("查询行或关联索引不一致")
	}
	var fault *Fault
	if errors.As(err, &fault) && fault.Code == FaultCorrupt {
		return err
	}
	return &Fault{Code: FaultCorrupt, Cause: err}
}

func dataQueryIO(err error, path string) error {
	if err == nil {
		err = errors.New("查询 bbolt transaction 失败")
	}
	return &Fault{Code: FaultIO, Path: path, Cause: err}
}

type deliveryQueryUnavailable struct {
	cause error
}

func (deliveryQueryUnavailable) Error() string {
	return "Delivery 查询不可用"
}

func (deliveryQueryUnavailable) Is(target error) bool {
	return target == dataquery.ErrQueryUnavailable
}

func (e deliveryQueryUnavailable) Unwrap() error {
	return e.cause
}

func dataQueryUnavailableForDelivery(q dataquery.Query, err error) error {
	if q.Kind != dataquery.KindDeliveryStatus {
		return err
	}
	if errors.Is(err, dataquery.ErrBudgetExceeded) || errors.Is(err, dataquery.ErrQueryUnavailable) {
		return dataquery.ErrQueryUnavailable
	}
	var fault *Fault
	if errors.As(err, &fault) && fault.Code == FaultIO {
		return deliveryQueryUnavailable{cause: err}
	}
	return err
}

// QueryData 从一个 bbolt 只读事务中返回应用元数据、Queue 状态和白名单投影。
func (s *StateStore) QueryData(q dataquery.Query) (StateMeta, queue.QueueState, dataquery.Value, error) {
	if err := q.Validate(); err != nil {
		return StateMeta{}, queue.QueueState{}, dataquery.Value{}, err
	}
	if s == nil || s.db == nil {
		err := dataQueryIO(errors.New("StateStore 不可用"), "")
		return StateMeta{}, queue.QueueState{}, dataquery.Value{}, dataQueryUnavailableForDelivery(q, err)
	}
	if err := s.identity.Validate(); err != nil {
		err = dataQueryCorrupt(err)
		return StateMeta{}, queue.QueueState{}, dataquery.Value{}, dataQueryUnavailableForDelivery(q, err)
	}

	binding := dataquery.Binding{
		ClusterUID:    s.identity.Scope.ClusterUID,
		QueueUID:      s.identity.Scope.QueueUID,
		PartitionUID:  s.identity.Scope.PartitionUID,
		OwnerGroupUID: s.identity.Scope.OwnerGroupUID,
	}
	var position dataquery.CursorPosition
	var err error
	switch q.Kind {
	case dataquery.KindMessageIDs, dataquery.KindTerminal, dataquery.KindAudit:
		position, err = dataquery.DecodeCursor(binding, q)
		if err != nil {
			return StateMeta{}, queue.QueueState{}, dataquery.Value{}, err
		}
	}

	var meta StateMeta
	var queueState queue.QueueState
	var value dataquery.Value
	err = s.db.View(func(tx *bbolt.Tx) error {
		budget := newDataQueryBudget(tx)
		metaRaw, err := budget.row(BucketMeta, metaKeyApplied)
		if err != nil {
			return err
		}
		if metaRaw == nil {
			return dataQueryCorrupt(errors.New("缺少 applied 元数据"))
		}
		meta, err = stateMeta(tx)
		if err != nil {
			return dataQueryCorrupt(err)
		}
		if meta.GenesisPosition.Index == 0 {
			return dataquery.ErrQueryUnavailable
		}

		queueRaw, err := budget.row(BucketMeta, metaKeyQueue)
		if err != nil {
			return err
		}
		if queueRaw == nil {
			return dataQueryCorrupt(errors.New("Genesis 后缺少 Queue 元数据"))
		}
		view := newTxView(tx, s.identity)
		queueState = view.Queue()
		if err := view.Err(); err != nil {
			return dataQueryCorrupt(err)
		}
		if queueState.Fence.Position.Index > meta.AppliedIndex {
			return dataQueryCorrupt(errors.New("Queue fence 超过同事务 applied index"))
		}

		retentionRaw, err := budget.row(BucketMeta, metaKeyRetention)
		if err != nil {
			return err
		}
		if retentionRaw == nil {
			return dataQueryCorrupt(errors.New("Genesis 后缺少 retention 元数据"))
		}
		retention := view.Retention()
		if err := view.Err(); err != nil {
			return dataQueryCorrupt(err)
		}
		if err := dataQueryValidateAppliedStream(meta, retention); err != nil {
			return dataQueryCorrupt(err)
		}

		value, err = dataQueryValue(tx, view, budget, binding, q, position, meta, retention)
		return err
	})
	if err != nil {
		var budgetErr dataquery.BudgetError
		if errors.As(err, &budgetErr) {
			return StateMeta{}, queue.QueueState{}, dataquery.Value{}, dataQueryUnavailableForDelivery(q, err)
		}
		var fault *Fault
		if errors.As(err, &fault) {
			return StateMeta{}, queue.QueueState{}, dataquery.Value{}, dataQueryUnavailableForDelivery(q, err)
		}
		if errors.Is(err, dataquery.ErrInvalidQuery) || errors.Is(err, dataquery.ErrQueryUnavailable) {
			return StateMeta{}, queue.QueueState{}, dataquery.Value{}, dataQueryUnavailableForDelivery(q, err)
		}
		return StateMeta{}, queue.QueueState{}, dataquery.Value{}, dataQueryUnavailableForDelivery(q, dataQueryIO(err, s.db.Path()))
	}
	meta = cloneDataQueryMeta(meta)
	return meta, queueState, value.Clone(), nil
}

func cloneDataQueryMeta(meta StateMeta) StateMeta {
	meta.ConfState.Voters = slices.Clone(meta.ConfState.Voters)
	meta.ConfState.Learners = slices.Clone(meta.ConfState.Learners)
	meta.ConfState.VotersOutgoing = slices.Clone(meta.ConfState.VotersOutgoing)
	meta.ConfState.LearnersNext = slices.Clone(meta.ConfState.LearnersNext)
	return meta
}

func dataQueryValidateAppliedStream(meta StateMeta, retention queue.RetentionState) error {
	for _, stream := range []queue.StreamState{retention.Terminal, retention.Audit, retention.Action} {
		if stream.PrunedAt.Index > meta.AppliedIndex {
			return errors.New("保留流 waterline 超过 applied index")
		}
	}
	return nil
}

func dataQueryValue(tx *bbolt.Tx, view *txView, budget *dataQueryBudget, binding dataquery.Binding, q dataquery.Query, position dataquery.CursorPosition, meta StateMeta, retention queue.RetentionState) (dataquery.Value, error) {
	switch q.Kind {
	case dataquery.KindTask:
		if q.EntryID.PartitionUID != view.identity.Scope.PartitionUID {
			return dataquery.Value{Outcome: dataquery.OutcomeNotFound}, nil
		}
		task, found, err := dataQueryTask(tx, view, budget, q.EntryID, meta)
		if err != nil {
			return dataquery.Value{}, err
		}
		if !found {
			return dataquery.Value{Outcome: dataquery.OutcomeNotFound}, nil
		}
		summary := dataquery.ProjectTask(task)
		return dataquery.Value{Outcome: dataquery.OutcomeOK, Task: &summary}, nil
	case dataquery.KindMessageIDs:
		return dataQueryMessagePage(tx, view, budget, binding, q, position, meta)
	case dataquery.KindTerminal, dataquery.KindAudit:
		return dataQueryStreamPage(tx, view, budget, binding, q, position, meta, retention)
	case dataquery.KindAdminAction:
		return dataQueryAction(view, budget, q, meta)
	case dataquery.KindDeliveryStatus:
		if q.EntryID.PartitionUID != view.identity.Scope.PartitionUID {
			projected := dataquery.ProjectDelivery(q, nil, nil, nil, nil)
			return dataquery.Value{Outcome: dataquery.OutcomeOK, Delivery: &projected}, nil
		}
		loaded, found, err := dataQueryTask(tx, view, budget, q.EntryID, meta)
		if err != nil {
			return dataquery.Value{}, err
		}
		var task *queue.TaskRecord
		if found {
			task = &loaded
		}
		renew, completion, disposition, err := dataQueryDeliveryReceipts(view, budget, q.EntryID)
		if err != nil {
			return dataquery.Value{}, err
		}
		if task == nil && (renew != nil || completion != nil || disposition != nil) {
			return dataquery.Value{}, dataQueryCorrupt(errors.New("缺失任务存在孤立 Delivery receipt"))
		}
		projected := dataquery.ProjectDelivery(q, task, renew, completion, disposition)
		if err := view.Err(); err != nil {
			return dataquery.Value{}, dataQueryCorrupt(err)
		}
		return dataquery.Value{Outcome: dataquery.OutcomeOK, Delivery: &projected}, nil
	case dataquery.KindPartitionStatus:
		return dataQueryPartitionStatus(tx, view, budget, meta)
	default:
		return dataquery.Value{}, dataQueryCorrupt(errors.New("已验证查询种类无法分派"))
	}
}

func dataQueryTask(tx *bbolt.Tx, view *txView, budget *dataQueryBudget, id queue.EntryID, meta StateMeta) (queue.TaskRecord, bool, error) {
	key, err := keyEntry(id)
	if err != nil {
		return queue.TaskRecord{}, false, dataQueryCorrupt(err)
	}
	raw, err := budget.row(BucketTasks, key)
	if err != nil {
		return queue.TaskRecord{}, false, err
	}
	if raw == nil {
		return queue.TaskRecord{}, false, nil
	}
	task, found := view.Task(id)
	if err := view.Err(); err != nil {
		return queue.TaskRecord{}, false, dataQueryCorrupt(err)
	}
	if !found {
		return queue.TaskRecord{}, false, dataQueryCorrupt(errors.New("任务行在读取时消失"))
	}
	if task.QueueUID != view.identity.Scope.QueueUID || task.ID.PartitionUID != view.identity.Scope.PartitionUID {
		return queue.TaskRecord{}, false, dataQueryCorrupt(errors.New("任务跨越 storage scope"))
	}
	for _, source := range []queue.Position{task.ID.Position, task.ReadySequence, task.DLQPosition, task.RedriveEligiblePosition} {
		if source.Index > meta.AppliedIndex {
			return queue.TaskRecord{}, false, dataQueryCorrupt(errors.New("任务来源位置超过 applied index"))
		}
	}
	indexes, err := taskIndexKeys(task)
	if err != nil {
		return queue.TaskRecord{}, false, dataQueryCorrupt(err)
	}
	for _, name := range []string{BucketMessage, BucketReady, BucketLeased, BucketRetry} {
		indexKey, exists := indexes[name]
		if !exists {
			continue
		}
		indexRaw, err := budget.row(name, indexKey)
		if err != nil {
			return queue.TaskRecord{}, false, err
		}
		if indexRaw == nil {
			return queue.TaskRecord{}, false, dataQueryCorrupt(fmt.Errorf("任务缺少 %s 索引", name))
		}
		indexedID, err := decodeRow[queue.EntryID](indexRaw)
		if err != nil || indexedID != id {
			return queue.TaskRecord{}, false, dataQueryCorrupt(errors.Join(err, fmt.Errorf("%s 索引指向不匹配任务", name)))
		}
	}
	bodyKey, err := keyEntry(id)
	if err != nil {
		return queue.TaskRecord{}, false, dataQueryCorrupt(err)
	}
	bodyRaw, err := budget.row(BucketBodyRefs, bodyKey)
	if err != nil {
		return queue.TaskRecord{}, false, err
	}
	if bodyRaw == nil {
		return queue.TaskRecord{}, false, dataQueryCorrupt(errors.New("任务缺少正文引用"))
	}
	if _, err = stateBodyRef(tx, task); err != nil {
		return queue.TaskRecord{}, false, dataQueryCorrupt(err)
	}
	for _, name := range []string{BucketRenew, BucketCompletion, BucketDisposition} {
		if _, err := budget.row(name, key); err != nil {
			return queue.TaskRecord{}, false, err
		}
	}
	retentionRaw, err := budget.row(BucketMeta, metaKeyRetention)
	if err != nil {
		return queue.TaskRecord{}, false, err
	}
	if retentionRaw == nil {
		return queue.TaskRecord{}, false, dataQueryCorrupt(errors.New("任务校验缺少 retention 元数据"))
	}
	if task.State == queue.StateCompleted || task.State == queue.StateDiscarded {
		if _, err := budget.row(BucketTerminal, keySequence(uint64(task.TerminalSequence))); err != nil {
			return queue.TaskRecord{}, false, err
		}
	}
	if err := queue.ValidateSnapshotTask(view, task); err != nil {
		return queue.TaskRecord{}, false, dataQueryCorrupt(errors.Join(err, view.Err()))
	}
	if err := view.Err(); err != nil {
		return queue.TaskRecord{}, false, dataQueryCorrupt(err)
	}
	return task, true, nil
}

func dataQueryDeliveryReceipts(view *txView, budget *dataQueryBudget, id queue.EntryID) (*queue.RenewReceipt, *queue.CompletionReceipt, *queue.DispositionReceipt, error) {
	key, err := keyEntry(id)
	if err != nil {
		return nil, nil, nil, dataQueryCorrupt(err)
	}
	for _, name := range []string{BucketRenew, BucketCompletion, BucketDisposition} {
		if _, err := budget.row(name, key); err != nil {
			return nil, nil, nil, err
		}
	}
	var renew *queue.RenewReceipt
	if value, ok := view.RenewReceipt(id); ok {
		renew = &value
	}
	if err := view.Err(); err != nil {
		return nil, nil, nil, dataQueryCorrupt(err)
	}
	var completion *queue.CompletionReceipt
	if value, ok := view.CompletionReceipt(id); ok {
		completion = &value
	}
	if err := view.Err(); err != nil {
		return nil, nil, nil, dataQueryCorrupt(err)
	}
	var disposition *queue.DispositionReceipt
	if value, ok := view.DispositionReceipt(id); ok {
		disposition = &value
	}
	if err := view.Err(); err != nil {
		return nil, nil, nil, dataQueryCorrupt(err)
	}
	return renew, completion, disposition, nil
}

func dataQueryAction(view *txView, budget *dataQueryBudget, q dataquery.Query, meta StateMeta) (dataquery.Value, error) {
	retentionRaw, err := budget.row(BucketMeta, metaKeyRetention)
	if err != nil {
		return dataquery.Value{}, err
	}
	if retentionRaw == nil {
		return dataquery.Value{}, dataQueryCorrupt(errors.New("Action 查询缺少 retention 元数据"))
	}
	key := []byte(string(q.ActionID))
	raw, err := budget.row(BucketAdminActions, key)
	if err != nil {
		return dataquery.Value{}, err
	}
	if raw == nil {
		_, status, lookupErr := queue.LookupAdminAction(view, q.ActionID)
		if view.Err() != nil || lookupErr != nil {
			return dataquery.Value{}, dataQueryCorrupt(errors.Join(lookupErr, view.Err()))
		}
		if status != queue.LookupNotFound {
			return dataquery.Value{}, dataQueryCorrupt(errors.New("缺失 action 行返回非 NOT_FOUND"))
		}
		return dataquery.Value{Outcome: dataquery.OutcomeNotFound}, nil
	}
	receipt, err := decodeRow[queue.AdminActionReceipt](raw)
	if err != nil || receipt.ActionID != q.ActionID || receipt.OwnerGroupUID != view.identity.Scope.OwnerGroupUID {
		return dataquery.Value{}, dataQueryCorrupt(errors.Join(err, errors.New("action 主键或作用域不匹配")))
	}
	if receipt.AuditID.Position.Index > meta.AppliedIndex || receipt.FirstResult.AppliedPosition.Index > meta.AppliedIndex {
		return dataquery.Value{}, dataQueryCorrupt(errors.New("action 来源位置超过 applied index"))
	}
	if _, err := budget.row(BucketActionSequence, keySequence(uint64(receipt.Sequence))); err != nil {
		return dataquery.Value{}, err
	}
	_ = view.Retention()
	if err := view.Err(); err != nil {
		return dataquery.Value{}, dataQueryCorrupt(err)
	}
	if _, err := budget.row(BucketAudit, keySequence(uint64(receipt.AuditSequence))); err != nil {
		return dataquery.Value{}, err
	}
	result, status, err := queue.LookupAdminAction(view, q.ActionID)
	if err != nil || view.Err() != nil {
		return dataquery.Value{}, dataQueryCorrupt(errors.Join(err, view.Err()))
	}
	if status != queue.LookupFound || result != receipt {
		return dataquery.Value{}, dataQueryCorrupt(errors.New("action 索引与 receipt 不一致"))
	}
	summary := dataquery.ProjectAction(result)
	return dataquery.Value{Outcome: dataquery.OutcomeOK, Action: &summary}, nil
}
