package storage

import (
	"context"
	"errors"

	"go.etcd.io/etcd/server/v3/storage/wal/walpb"
)

var (
	ErrSnapshotRetirementArgument    = errors.New("快照退休参数无效")
	ErrSnapshotRetirementCurrent     = errors.New("当前或更高快照恢复锚点不得退休")
	ErrSnapshotRetirementUnsupported = errors.New("快照manifest耐久移除资格尚未证明")
)

// RetireGeneration不以普通unlink成功代替Windows耐久移除证明。
func (r *SnapshotRepository) RetireGeneration(ctx context.Context, manifest SnapshotManifest, current walpb.Snapshot) error {
	if r == nil || r.directory == nil || ctx == nil {
		return ErrSnapshotRetirementArgument
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	canonical, err := canonicalSnapshotManifest(manifest)
	if err != nil {
		return errors.Join(ErrSnapshotRetirementArgument, err)
	}
	anchor, err := canonicalSnapshotMarker(current)
	if err != nil || anchor.Index == 0 || canonical.Scope != r.directory.Identity().Scope {
		return errors.Join(ErrSnapshotRetirementArgument, err)
	}
	if canonical.Index >= anchor.Index {
		return ErrSnapshotRetirementCurrent
	}
	if canonical.Term > anchor.Term {
		return ErrSnapshotRetirementArgument
	}
	// 两代文件均完整验证；纯marker或manifest结构不能替代当前恢复锚点事实。
	if _, err := r.ReadGeneration(ctx, canonical); err != nil {
		return err
	}
	latest, err := r.Lookup(ctx, anchor.Index, anchor.Term, *anchor.ConfState)
	if err != nil {
		return err
	}
	if latest == nil {
		return ErrSnapshotMissing
	}
	if latest.Scope != canonical.Scope || latest.Index != anchor.Index || latest.Term != anchor.Term || latest.ConfState.Equivalent(*anchor.ConfState) != nil {
		return ErrSnapshotConflict
	}
	if _, err := r.ReadGeneration(ctx, *latest); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// 不具备完整后缀/临时pin/耐久移除证明，继续保留manifest及根。
	return ErrSnapshotRetirementUnsupported
}
