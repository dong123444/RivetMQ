package partition

import (
	"errors"
	"path/filepath"
	"reflect"
	"slices"

	"github.com/dong123444/RivetMQ/internal/storage"
)

type SnapshotStateFileCheck struct {
	Build SnapshotBuildInfo
	File  storage.StateSnapshotFileCheck
}

func cloneSnapshotStateFileCheck(check SnapshotStateFileCheck) SnapshotStateFileCheck {
	check.Build = cloneSnapshotBuildInfo(check.Build)
	check.File.Info = cloneSnapshotBuildInfo(SnapshotBuildInfo{State: check.File.Info}).State
	check.File.BodyRefs = slices.Clone(check.File.BodyRefs)
	return check
}

// 仅源读取路径调用；目标writer的错误树不能进入源故障策略。
func (b *SnapshotBuild) stateFileSourceError(err error) error {
	if errors.Is(err, storage.ErrStateSnapshotFormat) || errors.Is(err, storage.ErrStateSnapshotIO) {
		_ = b.runner.catalog.BlockGC()
		code := storage.FaultIO
		if errors.Is(err, storage.ErrStateSnapshotFormat) {
			code = storage.FaultCorrupt
		}
		b.runner.fail(&storage.Fault{Code: code, Cause: err})
	}
	return err
}

func validSnapshotStateFileLimits(b *SnapshotBuild, path string, l storage.StateSnapshotFileLimits) bool {
	return filepath.IsAbs(path) && validSnapshotBuildLimits(l.Read) && l.Read == b.readLimits &&
		l.Rows.MaxRows >= 1 && l.Rows.MaxRows <= 1<<20 && l.MaxFileBytes >= 32<<10 && l.MaxFileBytes <= 1<<30
}

// 调用者持有b.mu；Rows只读取固定事务，不重入build方法。
func (b *SnapshotBuild) stateRowsLocked(l storage.StateSnapshotRowsLimits) (storage.StateSnapshotRows, error) {
	if b.view == nil {
		return storage.StateSnapshotRows{}, ErrSnapshotBuildState
	}
	rows, err := b.ops.rows(b.view, b.ctx, l)
	if err != nil {
		return storage.StateSnapshotRows{}, b.stateFileSourceError(err)
	}
	if !reflect.DeepEqual(rows.Info, b.info.State) {
		err = errors.Join(storage.ErrStateSnapshotFormat, errors.New("固定Rows元数据与捕获State不一致"))
		return storage.StateSnapshotRows{}, b.stateFileSourceError(err)
	}
	return rows, nil
}

// 调用者持有b.mu；writer的任意错误原样返回，不归入源故障分类。
func (b *SnapshotBuild) stateFileWriteLocked(path string, l storage.StateSnapshotFileLimits, rows storage.StateSnapshotRows) (SnapshotStateFileCheck, error) {
	if err := b.checkLocked(); err != nil {
		return SnapshotStateFileCheck{}, err
	}
	file, err := b.ops.writeStateFile(b.ctx, path, b.runner.identity, rows, l)
	if err != nil {
		return SnapshotStateFileCheck{}, err
	}
	if !reflect.DeepEqual(file.Info, rows.Info) || !slices.Equal(file.BodyRefs, rows.BodyRefs) ||
		file.RowCount != rows.RowCount || file.LogicalBytes != rows.LogicalBytes {
		return SnapshotStateFileCheck{}, errors.Join(storage.ErrStateSnapshotFileConflict, errors.New("候选文件Check与固定Rows不一致"))
	}
	check := cloneSnapshotStateFileCheck(SnapshotStateFileCheck{Build: b.info, File: file})
	if err := b.checkLocked(); err != nil {
		return SnapshotStateFileCheck{}, err
	}
	return check, nil
}

// WriteStateFile保持固定源事务和build保护，直到native writer及全部目标关闭完成。
// 不重入同句柄方法，不自动Close，不授予候选发布资格。
func (b *SnapshotBuild) WriteStateFile(path string, l storage.StateSnapshotFileLimits) (SnapshotStateFileCheck, error) {
	if b == nil || b.runner == nil {
		return SnapshotStateFileCheck{}, ErrSnapshotBuildArgument
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if err := b.checkLocked(); err != nil {
		return SnapshotStateFileCheck{}, err
	}
	if !validSnapshotStateFileLimits(b, path, l) {
		return SnapshotStateFileCheck{}, ErrSnapshotBuildArgument
	}
	rows, err := b.stateRowsLocked(l.Rows)
	if err != nil {
		return SnapshotStateFileCheck{}, err
	}
	return b.stateFileWriteLocked(path, l, rows)
}
