package storage

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"strings"

	"go.etcd.io/etcd/server/v3/storage/wal/walpb"
)

var (
	ErrSnapshotRetirementArgument = errors.New("快照退休参数无效")
	ErrSnapshotRetirementCurrent  = errors.New("当前或更高快照恢复锚点不得退休")
	// retiredManifestPrefix 退休提交点：把候选manifest原子rename到同目录该前缀，
	// inventory/candidates 已跳过此命名，因此rename即令该代从索引中消失（提交）。
	retiredManifestPrefix = ".retired-"
)

// ResumeRetirements 仅供启动恢复使用。调用方已验证 WAL 锚点并重放至提交位置，
// 尚未对外开放读者。只续做已提交的退休，不从文件名或时间推断无主文件。
func (r *SnapshotRepository) ResumeRetirements(ctx context.Context, current walpb.Snapshot) (retErr error) {
	if r == nil || r.directory == nil || ctx == nil {
		return ErrSnapshotRetirementArgument
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	anchor, err := canonicalSnapshotMarker(current)
	if err != nil || anchor.Index == 0 {
		return errors.Join(ErrSnapshotRetirementArgument, err)
	}
	d := r.directory
	d.snapshotMu.Lock()
	defer d.snapshotMu.Unlock()
	lease, err := d.AcquireOperation()
	if err != nil {
		return err
	}
	defer func() {
		if snapshotRepositoryUnknown(retErr) {
			retErr = errors.Join(retErr, lease.Freeze(retErr))
		} else {
			retErr = errors.Join(retErr, lease.Close())
		}
	}()
	entries, err := readSnapshotDir(r.manifests, r.snapshotDirLimit(r.manifests), r.closeFile)
	if err != nil {
		return err
	}
	var markers []string
	for _, entry := range entries {
		name := entry.Name()
		if strings.HasPrefix(name, retiredManifestPrefix) && strings.HasSuffix(name, ".manifest") {
			markers = append(markers, name)
		}
	}
	if len(markers) == 0 {
		return ctx.Err()
	}
	if err := r.verifyRetirementAnchor(ctx, anchor); err != nil {
		return err
	}
	files, err := r.retiredFiles(ctx, anchor, markers)
	if err != nil {
		return err
	}
	// 已打开的导出持有目录操作租约。即使调用方误在运行期调用，也不能回收其文件。
	d.mu.Lock()
	held := d.operations != 1
	d.mu.Unlock()
	if held {
		return ErrBodyCatalogHeld
	}
	// 先确认改名耐久。上次若在删除文件后、同步父目录前失败，仍须补齐屏障才能撤掉标记。
	if err := retireError(snapshotFsyncDir(r.manifests)); err != nil {
		return err
	}
	for _, path := range files {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := retireError(durableRemoveFile(path)); err != nil {
			return err
		}
	}
	if err := retireError(errors.Join(snapshotFsyncDir(r.states), snapshotFsyncDir(r.bodies))); err != nil {
		return err
	}
	for _, name := range markers {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := retireError(durableRemoveFile(filepath.Join(r.manifests, name))); err != nil {
			return err
		}
	}
	return ctx.Err()
}

// retiredFiles 在第一次删除前核对所有存活引用和待续清单。先列状态再列正文，
// 保证任何中断后，只要旧状态仍存在，其整代就仍可完整校验。
func (r *SnapshotRepository) retiredFiles(ctx context.Context, anchor walpb.Snapshot, markers []string) ([]string, error) {
	candidates, err := r.candidates(ctx)
	if err != nil {
		return nil, err
	}
	inventory, err := r.InventoryBodies(ctx)
	if err != nil {
		return nil, err
	}
	bodies := make(map[[16]byte]SnapshotBody, len(inventory))
	for _, b := range inventory {
		bodies[b.SegmentID] = b
	}
	live := make(map[[16]byte]bool)
	keys := make(map[string]bool)
	generations := make(map[[16]byte]bool)
	for _, candidate := range candidates {
		m, err := DecodeSnapshotManifest(candidate.Manifest)
		if err != nil {
			return nil, err
		}
		if generations[m.Generation] {
			return nil, ErrSnapshotConflict
		}
		generations[m.Generation] = true
		keys[candidate.LookupKey] = true
		for _, b := range m.Bodies {
			if bodies[b.SegmentID] != b {
				return nil, ErrSnapshotConflict
			}
			live[b.SegmentID] = true
		}
	}
	var files []string
	orphan := make(map[[16]byte]bool)
	for _, name := range markers {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		data, err := readSnapshotBounded(filepath.Join(r.manifests, name), snapshotHeaderBytes+snapshotMaxPayload, r.closeFile)
		if err != nil {
			return nil, err
		}
		m, err := DecodeSnapshotManifest(data)
		if err != nil {
			return nil, errors.Join(ErrSnapshotRepositoryFormat, err)
		}
		key, err := SnapshotLookupKey(m.Scope, m.Index, m.Term, m.ConfState)
		if err != nil || name != retiredManifestPrefix+key+".manifest" || m.Scope != r.directory.Identity().Scope ||
			keys[key] || generations[m.Generation] || m.Term > anchor.Term {
			return nil, errors.Join(ErrSnapshotConflict, err)
		}
		if m.Index >= anchor.Index {
			return nil, ErrSnapshotRetirementCurrent
		}
		generations[m.Generation] = true
		state := r.StatePath(m.Generation)
		exists, err := snapshotPathExists(state)
		if err != nil {
			return nil, err
		}
		if exists {
			if _, err := r.readGenerationWithLease(ctx, m); err != nil {
				return nil, err
			}
			files = append(files, state)
		}
		// 状态已删时可能只剩部分正文。仅处理描述符逐字节匹配且无存活引用的段。
		for _, b := range m.Bodies {
			actual, ok := bodies[b.SegmentID]
			if !ok {
				continue
			}
			if actual != b {
				return nil, ErrSnapshotConflict
			}
			if !live[b.SegmentID] {
				orphan[b.SegmentID] = true
			}
		}
	}
	for id := range orphan {
		files = append(files, r.BodyPath(id))
	}
	return files, nil
}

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
	// 计算候选manifest命名，用于幂等重放与退休提交（rename到.retired-前缀即令该代从索引消失）。
	oldKey, err := SnapshotLookupKey(canonical.Scope, canonical.Index, canonical.Term, canonical.ConfState)
	if err != nil {
		return errors.Join(ErrSnapshotRetirementArgument, err)
	}
	liveManifest := filepath.Join(r.manifests, oldKey+".manifest")
	retiredManifest := filepath.Join(r.manifests, retiredManifestPrefix+oldKey+".manifest")
	// 从读取清单到执行删除使用同一把锁，避免并发发布或重放替换校验过的文件。
	r.directory.snapshotMu.Lock()
	defer r.directory.snapshotMu.Unlock()
	liveExists, err := snapshotPathExists(liveManifest)
	if err != nil {
		return retireError(err)
	}
	retiredExists, err := snapshotPathExists(retiredManifest)
	if err != nil {
		return retireError(err)
	}
	// 即使旧清单已消失，清理遗留文件前也要验证当前恢复锚点。
	if err := r.verifyRetirementAnchor(ctx, anchor); err != nil {
		return err
	}
	// 索引与任期并不包含代号。重放时只能依据磁盘上的清单选择待删除的状态文件。
	if retiredExists {
		data, err := readSnapshotBounded(retiredManifest, snapshotHeaderBytes+snapshotMaxPayload, r.closeFile)
		if err != nil {
			return retireError(err)
		}
		stored, err := DecodeSnapshotManifest(data)
		if err != nil || !snapshotManifestsEqual(stored, canonical) {
			return errors.Join(ErrSnapshotConflict, err)
		}
	} else if !liveExists {
		// 正常完成时先删除状态，最后撤销退休标记。无清单的遗留状态不能推断归属。
		exists, err := snapshotPathExists(r.StatePath(canonical.Generation))
		if err != nil {
			return retireError(err)
		}
		if exists {
			return ErrSnapshotConflict
		}
		return ctx.Err()
	}
	if liveExists {
		if _, err := r.ReadGeneration(ctx, canonical); err != nil {
			return err
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return r.retireGenerationFiles(ctx, defaultSnapshotRetirementOps(r), canonical, liveManifest, retiredManifest, liveExists, retiredExists)
}

func (r *SnapshotRepository) verifyRetirementAnchor(ctx context.Context, anchor walpb.Snapshot) error {
	latest, err := r.Lookup(ctx, anchor.Index, anchor.Term, *anchor.ConfState)
	if err != nil {
		return err
	}
	if latest == nil {
		return ErrSnapshotMissing
	}
	if latest.Scope != r.directory.Identity().Scope || latest.Index != anchor.Index || latest.Term != anchor.Term || latest.ConfState.Equivalent(*anchor.ConfState) != nil {
		return ErrSnapshotConflict
	}
	_, err = r.ReadGeneration(ctx, *latest)
	return err
}

// snapshotRetirementOps抽象退休管线的耐久原语，供真实实现与测试崩溃注入复用同一控制流。
type snapshotRetirementOps struct {
	rename func(ctx context.Context, src, dst string) error
	remove func(path string) error
	fsync  func(dir string) error
}

// defaultSnapshotRetirementOps把每个钩子绑定到仓库的真实耐久删除/rename/fsync。
func defaultSnapshotRetirementOps(r *SnapshotRepository) snapshotRetirementOps {
	return snapshotRetirementOps{rename: r.durableRetireManifest, remove: durableRemoveFile, fsync: snapshotFsyncDir}
}

// retireGenerationFiles执行真实退休管线：survivor耐久屏障→候选manifest原子rename到.retired→
// 耐久删除候选state→按存活manifest集合删除孤儿body→清理.retired残留→目录fsync。
// 调用方持有directory.snapshotMu与publish/receive串行；仅当候选live存在时执行rename提交。
func (r *SnapshotRepository) retireGenerationFiles(ctx context.Context, ops snapshotRetirementOps, canonical SnapshotManifest, liveManifest, retiredManifest string, liveExists, retiredExists bool) error {
	if r.directory == nil {
		return ErrSnapshotRetirementArgument
	}
	// 在改名前完成可能耗时的盘点，改名提交后紧接着删除旧状态。
	survivors, err := r.survivingBodySegments(ctx, liveManifest, canonical.Generation)
	if err != nil {
		return err
	}
	if liveExists {
		// 提交点前对survivor所在目录做耐久屏障，确保锚点manifest/state在删除旧代前已落盘。
		if err := retireError(ops.fsync(r.manifests)); err != nil {
			return err
		}
		if err := retireError(ops.fsync(r.states)); err != nil {
			return err
		}
		if err := retireError(ops.rename(ctx, liveManifest, retiredManifest)); err != nil {
			return err
		}
		retiredExists = true
	}

	if err := retireError(ops.remove(r.StatePath(canonical.Generation))); err != nil {
		return err
	}

	// 删除不在存活集合的body段（幂等：ENOENT视为成功）。
	if err := r.removeOrphanBodies(ctx, ops.remove, survivors); err != nil {
		return err
	}

	// 清理本代.retired-残留manifest。
	if retiredExists {
		if err := retireError(ops.remove(retiredManifest)); err != nil {
			return err
		}
	}

	// 最终对三个内容目录做耐久屏障。
	if err := retireError(errors.Join(ops.fsync(r.manifests), ops.fsync(r.states), ops.fsync(r.bodies))); err != nil {
		return err
	}
	return ctx.Err()
}

// durableRetireManifest用耐久rename把候选manifest原子移入.retired-命名空间。
// 读源以精确匹配PublishDurableFile要求的身份；若源已消失则视为已完成退休。
func (r *SnapshotRepository) durableRetireManifest(ctx context.Context, src, dst string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	data, err := readSnapshotBounded(src, 46+8*1024*1024, r.closeFile)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil // 已被此前rename走，幂等成功。
		}
		return err
	}
	entry := SnapshotFile{Name: filepath.Base(dst), Size: uint64(len(data)), Checksum: sha256.Sum256(data)}
	_, pubErr := PublishDurableFile(ctx, src, dst, entry, DefaultDurableFileLimits())
	if pubErr == nil {
		return nil
	}
	// 目标已存在但源也在：清理残留后重试一次（崩溃遗留的.retired-）。
	if errors.Is(pubErr, ErrDurableFileConflict) {
		if _, e := os.Lstat(dst); e == nil {
			if rmErr := durableRemoveFile(dst); rmErr != nil {
				return errors.Join(pubErr, rmErr)
			}
			if _, e2 := PublishDurableFile(ctx, src, dst, entry, DefaultDurableFileLimits()); e2 == nil {
				return nil
			} else {
				return e2
			}
		}
	}
	// 源消失而目标在：rename已在别处完成，确认目标存在即视为成功。
	if _, e := os.Lstat(src); errors.Is(e, os.ErrNotExist) {
		if _, e2 := os.Lstat(dst); e2 == nil {
			return nil
		}
	}
	return pubErr
}

// survivingBodySegments读取全部存活manifest，汇总其引用的正文段集合。
// 复用candidates的规范语义（跳过.retired-/.tmp-、校验key/scope）但不逐段打开正文。
func (r *SnapshotRepository) survivingBodySegments(ctx context.Context, liveManifest string, retiring [16]byte) (map[[16]byte]struct{}, error) {
	candidates, err := r.candidates(ctx)
	if err != nil {
		return nil, retireError(err)
	}
	set := make(map[[16]byte]struct{})
	for _, candidate := range candidates {
		if filepath.Join(r.manifests, candidate.LookupKey+".manifest") == liveManifest {
			continue
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		m, decodeErr := DecodeSnapshotManifest(candidate.Manifest)
		if decodeErr != nil {
			return nil, retireError(errors.Join(ErrSnapshotRepositoryFormat, decodeErr))
		}
		if m.Generation == retiring {
			return nil, retireError(ErrSnapshotConflict)
		}
		for _, body := range m.Bodies {
			set[body.SegmentID] = struct{}{}
		}
	}
	return set, nil
}

// removeOrphanBodies删除仓库正文目录中不被任何存活manifest引用的段；非法命名一律保留。
func (r *SnapshotRepository) removeOrphanBodies(ctx context.Context, remove func(string) error, survivors map[[16]byte]struct{}) error {
	entries, err := readSnapshotDir(r.bodies, r.snapshotDirLimit(r.bodies), r.closeFile)
	if err != nil {
		return retireError(err)
	}
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		name := entry.Name()
		if strings.HasPrefix(name, ".tmp-") || strings.HasPrefix(name, ".retired-") || strings.HasSuffix(name, ".retired") {
			continue
		}
		if len(name) != 36 || !strings.HasSuffix(name, ".seg") || !lowerHex(name[:32]) {
			continue
		}
		var id [16]byte
		raw, _ := hex.DecodeString(name[:32])
		copy(id[:], raw)
		if _, ok := survivors[id]; ok {
			continue
		}
		if err := retireError(remove(filepath.Join(r.bodies, name))); err != nil {
			return err
		}
	}
	return nil
}

// retireError对真实I/O失败统一包装ErrWALSnapshotUnknown，令调用方停止本分区维护；
// context取消与平台不支持（ErrDurableFileUnsupported/ErrSnapshotRepositoryUnsupported）原样透传不包装。
func retireError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	if errors.Is(err, ErrDurableFileUnsupported) || errors.Is(err, ErrSnapshotRepositoryUnsupported) {
		return err
	}
	if errors.Is(err, ErrWALSnapshotUnknown) {
		return err
	}
	return errors.Join(ErrWALSnapshotUnknown, err)
}

// snapshotPathExists判断路径是否存在（仅用于退休控制流的幂等判定）。
func snapshotPathExists(path string) (bool, error) {
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if !info.Mode().IsRegular() {
		return false, ErrSnapshotRepositoryFormat
	}
	return true, nil
}

// durableRemoveFile删除文件并对父目录fsync；ENOENT视为成功，其余错误原样返回交由调用方保守处理。
func durableRemoveFile(path string) error {
	if path == "" {
		return ErrSnapshotRepositoryArgument
	}
	if err := os.Remove(path); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	return snapshotFsyncDir(filepath.Dir(path))
}

// snapshotFsyncDir用平台耐久目录句柄fsync指定目录，跨Linux/Windows复用durableFileOps.openDir。
func snapshotFsyncDir(dir string) error {
	if dir == "" {
		return ErrSnapshotRepositoryArgument
	}
	ops, err := nativeDurableFileOps()
	if err != nil {
		return err
	}
	handle, err := ops.openDir(dir)
	if err != nil {
		if handle != nil {
			return errors.Join(err, handle.Close())
		}
		return err
	}
	if handle == nil {
		return ErrSnapshotRepositoryIO
	}
	return errors.Join(handle.Sync(), handle.Close())
}
