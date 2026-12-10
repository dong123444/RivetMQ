package queue

import "errors"

// ValidateSnapshotTask检查已有任务及其证明，不执行业务接纳或产生候选写入。
// 调用方还须核对全部物理行、索引和保留流，不能用本函数替代全库验证。
func ValidateSnapshotTask(view ReadView, task TaskRecord) error {
	if view == nil {
		return errors.New("快照逻辑视图缺失")
	}
	if err := task.Validate(); err != nil {
		return err
	}
	q := view.Queue()
	if err := q.Validate(); err != nil {
		return err
	}
	if task.QueueUID != q.QueueUID || task.ID.PartitionUID != q.PartitionUID {
		return errors.New("快照任务与队列作用域不一致")
	}
	err := reduceValidateReceipts(view, task)
	// storage的类型化视图用sticky错误区分损坏与正常缺失。
	if checked, ok := view.(interface{ Err() error }); ok {
		return errors.Join(err, checked.Err())
	}
	return err
}
