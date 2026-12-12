package storage

import (
	"context"
	"errors"
	"path/filepath"
	"strconv"

	"go.etcd.io/etcd/server/v3/storage/wal/walpb"
)

// WALPrefix 是 owner 在同步快照并确认释放文件锁之后交给维护线程的只读边界。
// 最早一个仍持锁的段及其前一段总是保留，后续轮转不能扩大本次回收范围。
type WALPrefix struct {
	directory *Directory
	held      uint64
	anchor    walpb.Snapshot
}

// ReleasedWALPrefix 只能在独占操作日志的 goroutine 中取样。
func ReleasedWALPrefix(log RaftLogStore) WALPrefix {
	s, ok := log.(*logStore)
	if !ok || s == nil || s.directory == nil || s.closed || s.failed || s.heldSequence < 2 ||
		s.snapshotAnchor == 0 || s.snapshotAnchor != s.snapshotHigh.Index || s.snapshotAnchor > s.lastHardState.Commit {
		return WALPrefix{}
	}
	m, err := canonicalSnapshotMarker(s.snapshotHigh)
	if err != nil || m.ConfState == nil {
		return WALPrefix{}
	}
	return WALPrefix{directory: s.directory, held: s.heldSequence, anchor: m}
}

// Reclaim 验证当前代的清单、状态与正文，再逐个移除连续前缀。中断后可由下次维护继续。
func (p WALPrefix) Reclaim(ctx context.Context, repo *SnapshotRepository) error {
	return p.reclaim(ctx, repo, durableRemoveFile)
}

func (p WALPrefix) reclaim(ctx context.Context, repo *SnapshotRepository, remove func(string) error) (err error) {
	d := p.directory
	if d == nil {
		return nil
	}
	if ctx == nil || repo == nil || repo.directory != d || p.held < 2 || p.anchor.ConfState == nil {
		return ErrSnapshotRepositoryArgument
	}
	lease, err := d.AcquireOperation()
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, lease.Close()) }()
	d.snapshotMu.Lock()
	defer d.snapshotMu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	d.walPrefixMu.Lock()
	names, err := p.candidates()
	d.walPrefixMu.Unlock()
	if err != nil || len(names) == 0 {
		return err
	}
	manifest, err := repo.Lookup(ctx, p.anchor.Index, p.anchor.Term, *p.anchor.ConfState)
	if err != nil {
		return err
	}
	if manifest == nil {
		return ErrSnapshotMissing
	}
	if _, err = repo.ReadGeneration(ctx, *manifest); err != nil {
		return err
	}
	// 目录写锁隔离了清单退役。校验期间可能已有更新的段，只采用第一次观察到的前缀。
	d.walPrefixMu.Lock()
	defer d.walPrefixMu.Unlock()
	candidates, err := p.candidates()
	if err != nil {
		return err
	}
	if len(candidates) < len(names) {
		return ErrSnapshotConflict
	}
	for i, name := range names {
		if candidates[i] != name {
			return ErrSnapshotConflict
		}
		if err := verifyWALFileReleased(filepath.Join(d.WALDir(), name)); err != nil {
			return err
		}
	}
	if err = snapshotFsyncDir(d.WALDir()); err != nil {
		return err
	}
	for _, name := range names {
		if err = ctx.Err(); err != nil {
			return err
		}
		// 每段删除后同步目录，下一段只能在前一段确定持久移除后才允许删除。
		if err = remove(filepath.Join(d.WALDir(), name)); err != nil {
			return errors.Join(ErrWALSnapshotUnknown, err)
		}
	}
	return nil
}

func (p WALPrefix) candidates() ([]string, error) {
	path := p.directory.WALDir()
	if err := rejectReparsePath(path); err != nil {
		return nil, err
	}
	names, err := walNamesMode(path, true)
	if err != nil {
		return nil, err
	}
	start := snapshotWALStart(names, p.anchor.Index)
	if start < 0 {
		return nil, ErrSnapshotConflict
	}
	first, _ := strconv.ParseUint(names[0][:16], 16, 64)
	// 独立遵守官方重开的起始段与已确认的锁边界。过期任务不得越过任一边界。
	if start < 2 || first >= p.held-1 {
		return nil, nil
	}
	if p.held-first >= uint64(len(names)) {
		return nil, ErrSnapshotConflict
	}
	count := min(4, start-1, int(p.held-first)-1)
	return names[:count], nil
}
