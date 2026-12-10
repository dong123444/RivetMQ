package partition

import (
	"errors"

	"github.com/dong123444/RivetMQ/internal/storage"
)

// Rows导出同一固定事务的完整逻辑行；成功交付前重新检查当前Run的资格。
// 不在持有b.mu时重入Info、BodyRefs或Close。
func (b *SnapshotBuild) Rows(l storage.StateSnapshotRowsLimits) (storage.StateSnapshotRows, error) {
	if b == nil || b.runner == nil {
		return storage.StateSnapshotRows{}, ErrSnapshotBuildArgument
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if err := b.checkLocked(); err != nil {
		return storage.StateSnapshotRows{}, err
	}
	rows, err := b.ops.rows(b.view, b.ctx, l)
	if err != nil {
		if errors.Is(err, storage.ErrStateSnapshotFormat) || errors.Is(err, storage.ErrStateSnapshotIO) {
			_ = b.runner.catalog.BlockGC()
			code := storage.FaultIO
			if errors.Is(err, storage.ErrStateSnapshotFormat) {
				code = storage.FaultCorrupt
			}
			b.runner.fail(&storage.Fault{Code: code, Cause: err})
		}
		return storage.StateSnapshotRows{}, err
	}
	if err := b.checkLocked(); err != nil {
		return storage.StateSnapshotRows{}, err
	}
	return rows, nil
}
