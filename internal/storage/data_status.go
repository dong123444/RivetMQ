package storage

import (
	"errors"
	"fmt"

	"github.com/dong123444/RivetMQ/internal/dataquery"
	"github.com/dong123444/RivetMQ/internal/queue"
	"go.etcd.io/bbolt"
)

// dataQueryPartitionStatus 在当前 ReadData storage 事务中返回六类状态的精确计数。
// 超过资源预算时返回全未知预算结果，不暴露已经累计的部分计数。
func dataQueryPartitionStatus(tx *bbolt.Tx, view *txView, budget *dataQueryBudget, meta StateMeta) (dataquery.Value, error) {
	return dataQueryPartitionStatusWithLimits(tx, view, budget, meta, dataQueryStatusMaxTasks, dataQueryStatusMaxBytes)
}

func dataQueryPartitionStatusWithLimits(tx *bbolt.Tx, view *txView, budget *dataQueryBudget, meta StateMeta, maxTasks int, maxBytes uint64) (dataquery.Value, error) {
	if tx == nil || view == nil || budget == nil || tx.Bucket([]byte(BucketTasks)) == nil {
		return dataquery.Value{}, dataQueryCorrupt(errors.New("PartitionStatus 查询缺少任务 bucket 或事务视图"))
	}
	budget.maxScan = maxBytes
	counts := dataquery.PartitionCounts{}
	cursor := tx.Bucket([]byte(BucketTasks)).Cursor()
	var scanned int
	for key, raw := cursor.First(); key != nil; key, raw = cursor.Next() {
		if scanned >= maxTasks {
			return dataquery.Value{Outcome: dataquery.OutcomeBudgetExceeded}, nil
		}
		if err := budget.cursorRow(BucketTasks, key, raw); err != nil {
			var limit dataquery.BudgetError
			if errors.As(err, &limit) {
				return dataquery.Value{Outcome: dataquery.OutcomeBudgetExceeded}, nil
			}
			return dataquery.Value{}, err
		}
		task, err := decodeRow[queue.TaskRecord](raw)
		if err != nil {
			return dataquery.Value{}, dataQueryCorrupt(fmt.Errorf("任务状态记录无法解码: %w", err))
		}
		canonicalKey, err := keyEntry(task.ID)
		if err != nil || string(canonicalKey) != string(key) {
			return dataquery.Value{}, dataQueryCorrupt(errors.Join(err, errors.New("任务状态键与 EntryID 不匹配")))
		}
		loaded, found, err := dataQueryTask(tx, view, budget, task.ID, meta)
		if err != nil {
			var limit dataquery.BudgetError
			if errors.As(err, &limit) {
				return dataquery.Value{Outcome: dataquery.OutcomeBudgetExceeded}, nil
			}
			return dataquery.Value{}, err
		}
		if !found {
			return dataquery.Value{}, dataQueryCorrupt(errors.New("任务状态扫描行在同一事务内缺失"))
		}
		if loaded.QueueUID != view.identity.Scope.QueueUID || loaded.ID.PartitionUID != view.identity.Scope.PartitionUID {
			return dataquery.Value{}, dataQueryCorrupt(errors.New("任务状态扫描跨越 storage scope"))
		}
		switch loaded.State {
		case queue.StateAvailable:
			counts.Available++
		case queue.StateLeased:
			counts.Leased++
		case queue.StateRetryPending:
			counts.RetryPending++
		case queue.StateDLQ:
			counts.DLQ++
		case queue.StateCompleted:
			counts.Completed++
		case queue.StateDiscarded:
			counts.Discarded++
		default:
			return dataquery.Value{}, dataQueryCorrupt(fmt.Errorf("未知任务状态 %q", loaded.State))
		}
		scanned++
	}
	if err := view.Err(); err != nil {
		return dataquery.Value{}, dataQueryCorrupt(err)
	}
	return dataquery.Value{Outcome: dataquery.OutcomeOK, PartitionCounts: counts}, nil
}
