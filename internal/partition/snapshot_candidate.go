package partition

import (
	"bytes"
	"context"
	"errors"
	"math"
	"path/filepath"
	"slices"

	"github.com/dong123444/RivetMQ/internal/storage"
)

const (
	snapshotCandidateBodyHeaderBytes    = uint64(92)
	snapshotCandidateBodyRecordOverhead = uint64(56)
	snapshotCandidateMaxRecordBytes     = uint64(8 << 20)
)

var (
	ErrSnapshotCandidateArgument = errors.New("快照候选参数无效")
	ErrSnapshotCandidateLimit    = errors.New("快照候选超过调用预算")
	ErrSnapshotCandidateConflict = errors.New("快照候选正文检查冲突")
)

type SnapshotCandidateLimits struct {
	State           storage.StateSnapshotFileLimits
	Body            storage.BodyVerifyLimits
	MaxBodySegments int
	MaxBodyBytes    uint64
}

func DefaultSnapshotCandidateLimits() SnapshotCandidateLimits {
	return SnapshotCandidateLimits{
		State: storage.DefaultStateSnapshotFileLimits(), Body: storage.DefaultBodyVerifyLimits(),
		MaxBodySegments: 1024, MaxBodyBytes: 1 << 30,
	}
}

type SnapshotCandidateCheck struct {
	State     SnapshotStateFileCheck
	Bodies    []storage.BodySegmentCheck
	BodyBytes uint64
}

type snapshotCandidateGroup struct {
	id   [16]byte
	refs []storage.BodyRef
}

func validSnapshotCandidateLimits(b *SnapshotBuild, path string, l SnapshotCandidateLimits) bool {
	return validSnapshotStateFileLimits(b, path, l.State) &&
		l.Body.MaxSegmentBytes >= snapshotCandidateBodyHeaderBytes && l.Body.MaxSegmentBytes <= 1<<30 &&
		l.Body.MaxRecords >= 1 && l.Body.MaxRecords <= 1<<25 &&
		l.Body.MaxReferences >= 1 && l.Body.MaxReferences <= 1<<20 &&
		l.MaxBodySegments >= 1 && l.MaxBodySegments <= 16384 &&
		l.MaxBodyBytes >= snapshotCandidateBodyHeaderBytes && l.MaxBodyBytes <= 1<<40
}

func snapshotCandidateGroups(refs []storage.BodyRef, scope storage.StateSnapshotInfo, maxRefs int) ([]snapshotCandidateGroup, error) {
	// 必须在排序、分组和合并完全相同引用之前按原始输入计每段预算。
	counts := make(map[[16]byte]int)
	for _, ref := range refs {
		counts[ref.SegmentID]++
		if counts[ref.SegmentID] > maxRefs {
			return nil, storage.ErrBodyVerifyLimit
		}
	}
	ordered := slices.Clone(refs)
	slices.SortFunc(ordered, func(a, b storage.BodyRef) int {
		if bytes.Compare(a.SegmentID[:], b.SegmentID[:]) < 0 {
			return -1
		}
		if bytes.Compare(a.SegmentID[:], b.SegmentID[:]) > 0 {
			return 1
		}
		if a.Offset < b.Offset {
			return -1
		}
		if a.Offset > b.Offset {
			return 1
		}
		return 0
	})
	groups := make([]snapshotCandidateGroup, 0)
	for _, ref := range ordered {
		if ref.SegmentID == ([16]byte{}) || ref.EntryID.Validate() != nil ||
			ref.EntryID.PartitionUID != scope.Scope.PartitionUID || ref.Length > snapshotCandidateMaxRecordBytes ||
			ref.EntryID.Position.Index > scope.Meta.AppliedIndex ||
			ref.Offset < snapshotCandidateBodyHeaderBytes ||
			ref.Offset > uint64(math.MaxInt64)-snapshotCandidateBodyRecordOverhead-ref.Length {
			return nil, errors.Join(storage.ErrStateSnapshotFormat, errors.New("Rows含非法正文引用"))
		}
		if len(groups) == 0 || groups[len(groups)-1].id != ref.SegmentID {
			groups = append(groups, snapshotCandidateGroup{id: ref.SegmentID})
		}
		group := &groups[len(groups)-1]
		if len(group.refs) > 0 && group.refs[len(group.refs)-1].Offset == ref.Offset {
			if group.refs[len(group.refs)-1] != ref {
				return nil, errors.Join(storage.ErrStateSnapshotFormat, errors.New("Rows含同位置冲突正文引用"))
			}
			continue
		}
		group.refs = append(group.refs, ref)
	}
	return groups, nil
}

func snapshotCandidateLeavesOnly(err error, allowed ...error) bool {
	if err == nil {
		return false
	}
	if many, ok := err.(interface{ Unwrap() []error }); ok {
		children := many.Unwrap()
		if len(children) == 0 {
			return false
		}
		for _, child := range children {
			if !snapshotCandidateLeavesOnly(child, allowed...) {
				return false
			}
		}
		return true
	}
	if one := errors.Unwrap(err); one != nil {
		return snapshotCandidateLeavesOnly(one, allowed...)
	}
	for _, target := range allowed {
		if err == target {
			return true
		}
	}
	return false
}

func snapshotCandidateRecoverable(err error) bool {
	var fault *storage.Fault
	if errors.As(err, &fault) {
		return false
	}
	return snapshotCandidateLeavesOnly(err,
		storage.ErrBodyVerifyArgument, storage.ErrBodyVerifyLimit,
		storage.ErrBodyCatalogLimit, context.Canceled, context.DeadlineExceeded, ErrStopped)
}

func snapshotCandidateFailureCode(err error) storage.FaultCode {
	if errors.Is(err, storage.ErrBodyVerifyFormat) {
		return storage.FaultCorrupt
	}
	var fault *storage.Fault
	if errors.As(err, &fault) {
		return fault.Code
	}
	if errors.Is(err, storage.ErrBodyVerifyIO) {
		return storage.FaultIO
	}
	if errors.Is(err, storage.ErrBodySealState) {
		return storage.FaultApply
	}
	return storage.FaultIO
}

// 调用时b.mu已持有；保留正文原cause，冻结当前Build保护并阻止本Catalog实例GC。
func (b *SnapshotBuild) snapshotCandidateFreeze(err error, code storage.FaultCode) error {
	freezeErr := b.runner.catalog.Freeze(b.pin)
	blockErr := b.runner.catalog.BlockGC()
	cause := errors.Join(err, freezeErr, blockErr)
	b.runner.fail(&storage.Fault{Code: code, Cause: cause})
	return cause
}

func snapshotCandidateCheckValid(check storage.BodySegmentCheck, scope storage.StateSnapshotInfo, group snapshotCandidateGroup, maxSize uint64, maxRecords int) bool {
	return check.Scope == scope.Scope && check.Descriptor.SegmentID == group.id &&
		check.Descriptor.Size >= snapshotCandidateBodyHeaderBytes && check.Descriptor.Size <= maxSize &&
		check.References == len(group.refs) && check.Records >= len(group.refs) && check.Records <= maxRecords
}

// WriteCandidate生成未发布State+正文候选。b.mu在Rows、每个真实Seal、Catalog升级、State写入和最终克隆期间保持。
// 不自动Close；不可恢复正文错误冻结build pin，Close只负责等RollBack后报告Held并注销槽。
func (b *SnapshotBuild) WriteCandidate(path string, l SnapshotCandidateLimits) (SnapshotCandidateCheck, error) {
	if b == nil || b.runner == nil {
		return SnapshotCandidateCheck{}, ErrSnapshotBuildArgument
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if err := b.checkLocked(); err != nil {
		return SnapshotCandidateCheck{}, err
	}
	if !filepath.IsAbs(path) {
		return SnapshotCandidateCheck{}, ErrSnapshotCandidateArgument
	}
	if !validSnapshotCandidateLimits(b, path, l) {
		return SnapshotCandidateCheck{}, ErrSnapshotCandidateArgument
	}
	rows, err := b.stateRowsLocked(l.State.Rows)
	if err != nil {
		return SnapshotCandidateCheck{}, err
	}
	return b.writeSnapshotCandidateLocked(path, l, rows)
}

// 调用者持有 b.mu，rows 已从固定事务完整复制，正文仍由本次构建保护。
func (b *SnapshotBuild) writeSnapshotCandidateLocked(path string, l SnapshotCandidateLimits, rows storage.StateSnapshotRows) (SnapshotCandidateCheck, error) {
	if len(rows.BodyRefs) > l.State.Read.MaxReferences {
		return SnapshotCandidateCheck{}, storage.ErrStateSnapshotLimit
	}
	groups, err := snapshotCandidateGroups(rows.BodyRefs, rows.Info, l.Body.MaxReferences)
	if err != nil {
		if errors.Is(err, storage.ErrStateSnapshotFormat) {
			return SnapshotCandidateCheck{}, b.stateFileSourceError(err)
		}
		return SnapshotCandidateCheck{}, err
	}
	if len(groups) > l.MaxBodySegments {
		return SnapshotCandidateCheck{}, ErrSnapshotCandidateLimit
	}
	// 在首个Seal前确认当前build pin确实保护每个待读SID；Members只克隆目录成员。
	members, memberErr := b.runner.catalog.Members(b.pin)
	if memberErr != nil {
		conflict := errors.Join(ErrSnapshotCandidateConflict, memberErr)
		return SnapshotCandidateCheck{}, b.snapshotCandidateFreeze(conflict, storage.FaultApply)
	}
	for _, group := range groups {
		_, found := slices.BinarySearchFunc(members, group.id, func(a, target [16]byte) int { return bytes.Compare(a[:], target[:]) })
		if !found {
			conflict := errors.Join(ErrSnapshotCandidateConflict, errors.New("候选正文段不属于当前build pin"))
			return SnapshotCandidateCheck{}, b.snapshotCandidateFreeze(conflict, storage.FaultApply)
		}
	}
	if err := b.checkLocked(); err != nil {
		return SnapshotCandidateCheck{}, err
	}
	var checks []storage.BodySegmentCheck
	remaining, total := l.MaxBodyBytes, uint64(0)
	for _, group := range groups {
		if err := b.checkLocked(); err != nil {
			return SnapshotCandidateCheck{}, err
		}
		if remaining < snapshotCandidateBodyHeaderBytes {
			return SnapshotCandidateCheck{}, storage.ErrBodyVerifyLimit
		}
		segmentLimit := l.Body.MaxSegmentBytes
		if segmentLimit > remaining {
			segmentLimit = remaining
		}
		bodyLimits := l.Body
		bodyLimits.MaxSegmentBytes = segmentLimit
		check, sealErr := b.ops.sealBody(b.runner.body, rows.Info.Scope, group.id, slices.Clone(group.refs), bodyLimits)
		if sealErr != nil {
			if snapshotCandidateRecoverable(sealErr) {
				return SnapshotCandidateCheck{}, sealErr
			}
			return SnapshotCandidateCheck{}, b.snapshotCandidateFreeze(sealErr, snapshotCandidateFailureCode(sealErr))
		}
		if !snapshotCandidateCheckValid(check, rows.Info, group, segmentLimit, l.Body.MaxRecords) {
			conflict := errors.Join(ErrSnapshotCandidateConflict, errors.New("Seal检查与预期Scope、段、预算或引用数不一致"))
			return SnapshotCandidateCheck{}, b.snapshotCandidateFreeze(conflict, storage.FaultApply)
		}
		if check.Descriptor.Size > remaining || total > l.MaxBodyBytes-check.Descriptor.Size {
			return SnapshotCandidateCheck{}, errors.Join(storage.ErrBodyVerifyLimit, errors.New("完整正文段大小超过剩余总预算"))
		}
		if err := b.checkLocked(); err != nil {
			return SnapshotCandidateCheck{}, err
		}
		if sealErr := b.ops.catalogSeal(b.runner.catalog, check.Descriptor); sealErr != nil {
			if snapshotCandidateRecoverable(sealErr) {
				return SnapshotCandidateCheck{}, sealErr
			}
			return SnapshotCandidateCheck{}, b.snapshotCandidateFreeze(sealErr, storage.FaultApply)
		}
		if err := b.checkLocked(); err != nil {
			return SnapshotCandidateCheck{}, err
		}
		checks = append(checks, check)
		remaining -= check.Descriptor.Size
		total += check.Descriptor.Size
	}
	state, err := b.stateFileWriteLocked(path, l.State, rows)
	if err != nil {
		return SnapshotCandidateCheck{}, err
	}
	result := SnapshotCandidateCheck{State: state, Bodies: slices.Clone(checks), BodyBytes: total}
	if err := b.checkLocked(); err != nil {
		return SnapshotCandidateCheck{}, err
	}
	return result, nil
}
