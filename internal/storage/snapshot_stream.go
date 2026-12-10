package storage

import (
	"context"
	"errors"
	"io"
	"math"
	"os"
	"path/filepath"
	"slices"
	"sync"
)

const (
	SnapshotFileState       uint8 = 1
	SnapshotFileBody        uint8 = 2
	snapshotStreamChunkMax        = 1 << 20
	snapshotStreamMaxBytes        = uint64(2 << 30)
	snapshotStreamMaxActive       = 2
)

type SnapshotFileID struct {
	Kind uint8
	ID   [16]byte
}

type SnapshotExport interface {
	Manifest() SnapshotManifest
	ReadAt(context.Context, SnapshotFileID, []byte, uint64) (int, error)
	Close(context.Context) error
}

// ReportSnapshotProgress检查当前快照操作的真实阶段回调。
func ReportSnapshotProgress(ctx context.Context, phase string) error {
	if ctx == nil || phase == "" {
		return ErrSnapshotRepositoryArgument
	}
	return snapshotRepositoryProgress(ctx, phase)
}

type snapshotExportFile struct {
	id   SnapshotFileID
	path string
	size uint64
}

type snapshotExport struct {
	mu        sync.Mutex
	repo      *SnapshotRepository
	manifest  SnapshotManifest
	files     map[SnapshotFileID]snapshotExportFile
	lease     *DirectoryOperation
	readGate  chan struct{}
	active    int
	closing   bool
	closed    bool
	guarded   bool
	closeDone chan struct{}
	closeErr  error
}

func (r *SnapshotRepository) OpenExport(ctx context.Context, input SnapshotManifest) (SnapshotExport, error) {
	if r == nil || ctx == nil || r.directory == nil {
		return nil, ErrSnapshotRepositoryArgument
	}
	m, err := canonicalSnapshotManifest(input)
	if err != nil {
		return nil, errors.Join(ErrSnapshotRepositoryFormat, err)
	}
	if m.Scope != r.directory.Identity().Scope {
		return nil, ErrSnapshotRepositoryConflict
	}
	if _, err = r.ReadGeneration(ctx, m); err != nil {
		return nil, err
	}
	lease, err := r.directory.AcquireOperation()
	if err != nil {
		return nil, err
	}
	export := &snapshotExport{repo: r, manifest: cloneSnapshotManifest(m), files: make(map[SnapshotFileID]snapshotExportFile, len(m.Bodies)+1), lease: lease, readGate: make(chan struct{}, 1), closeDone: make(chan struct{})}
	export.files[SnapshotFileID{Kind: SnapshotFileState, ID: m.Generation}] = snapshotExportFile{id: SnapshotFileID{Kind: SnapshotFileState, ID: m.Generation}, path: filepath.Join(r.states, m.State.Name), size: m.State.Size}
	for _, body := range m.Bodies {
		id := SnapshotFileID{Kind: SnapshotFileBody, ID: body.SegmentID}
		export.files[id] = snapshotExportFile{id: id, path: r.BodyPath(body.SegmentID), size: body.Size}
	}
	return export, nil
}

func (e *snapshotExport) Manifest() SnapshotManifest {
	if e == nil {
		return SnapshotManifest{}
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	return cloneSnapshotManifest(e.manifest)
}

func (e *snapshotExport) ReadAt(ctx context.Context, id SnapshotFileID, p []byte, offset uint64) (int, error) {
	if e == nil || ctx == nil || len(p) > snapshotStreamChunkMax || offset > math.MaxInt64 {
		return 0, ErrSnapshotRepositoryArgument
	}
	e.mu.Lock()
	if e.guarded || e.closing || e.closed {
		err := e.closeErr
		if err == nil {
			err = ErrSnapshotRepositoryUnknown
		}
		e.mu.Unlock()
		return 0, err
	}
	file, ok := e.files[id]
	if !ok || offset > file.size || uint64(len(p)) > file.size-offset {
		e.mu.Unlock()
		return 0, ErrSnapshotRepositoryConflict
	}
	if len(p) == 0 {
		e.mu.Unlock()
		return 0, nil
	}
	if err := ctx.Err(); err != nil {
		e.mu.Unlock()
		return 0, err
	}
	e.active++
	e.mu.Unlock()
	select {
	case e.readGate <- struct{}{}:
		defer func() { <-e.readGate; e.readDone() }()
	case <-ctx.Done():
		e.readDone()
		return 0, ctx.Err()
	}
	if err := rejectReparsePath(file.path); err != nil {
		return 0, e.guardRead(errors.Join(ErrSnapshotRepositoryConflict, err))
	}
	f, err := os.Open(file.path)
	if err != nil {
		return 0, e.guardRead(errors.Join(ErrSnapshotRepositoryIO, err))
	}
	before, statErr := f.Stat()
	pathBefore, pathErr := os.Lstat(file.path)
	if statErr != nil || pathErr != nil || !before.Mode().IsRegular() || isReparse(before) || !os.SameFile(before, pathBefore) || uint64(before.Size()) != file.size {
		closeErr := snapshotCloseError(e.repo.closeFile(f))
		return 0, e.guardRead(errors.Join(ErrSnapshotRepositoryConflict, statErr, pathErr, closeErr))
	}
	n, readErr := f.ReadAt(p, int64(offset))
	after, afterErr := f.Stat()
	pathAfter, pathAfterErr := os.Lstat(file.path)
	closeErr := snapshotCloseError(e.repo.closeFile(f))
	if readErr == io.EOF && n == len(p) {
		readErr = nil
	}
	if afterErr != nil || pathAfterErr != nil || !os.SameFile(before, after) || !os.SameFile(after, pathAfter) || uint64(after.Size()) != file.size || closeErr != nil {
		cause := errors.Join(ErrSnapshotRepositoryIO, afterErr, pathAfterErr, closeErr)
		return n, errors.Join(e.guardRead(cause), readErr)
	}
	if readErr != nil && !errors.Is(readErr, io.EOF) {
		return n, e.guardRead(errors.Join(ErrSnapshotRepositoryIO, readErr))
	}
	if err := snapshotRepositoryProgress(ctx, "stream-read"); err != nil {
		return n, err
	}
	return n, readErr
}

func (e *snapshotExport) guardRead(cause error) error {
	unknown := errors.Join(ErrSnapshotRepositoryUnknown, cause)
	e.mu.Lock()
	if !e.guarded {
		e.guarded = true
		e.closeErr = unknown
	}
	if e.closing && e.active == 0 && !e.closed {
		e.finishCloseLocked()
	}
	e.mu.Unlock()
	_ = e.lease.Freeze(unknown)
	return unknown
}

func (e *snapshotExport) readDone() {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.active--
	if e.active == 0 && e.closing && !e.closed {
		e.finishCloseLocked()
	}
}

func (e *snapshotExport) finishCloseLocked() {
	if e.closed {
		return
	}
	if e.guarded {
		if e.closeErr == nil {
			e.closeErr = ErrSnapshotRepositoryUnknown
		}
		e.closed = true
		close(e.closeDone)
		return
	}
	if err := e.lease.Close(); err != nil {
		e.guarded = true
		e.closeErr = errors.Join(ErrSnapshotRepositoryUnknown, err)
		_ = e.lease.Freeze(e.closeErr)
	} else {
		e.closeErr = nil
	}
	e.closed = true
	close(e.closeDone)
}

func (e *snapshotExport) Close(ctx context.Context) error {
	if e == nil || ctx == nil {
		return ErrSnapshotRepositoryArgument
	}
	e.mu.Lock()
	if e.closed {
		err := e.closeErr
		e.mu.Unlock()
		return err
	}
	if !e.closing {
		e.closing = true
	}
	if e.active == 0 {
		e.finishCloseLocked()
	}
	done := e.closeDone
	e.mu.Unlock()
	select {
	case <-done:
		e.mu.Lock()
		err := e.closeErr
		e.mu.Unlock()
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func cloneSnapshotManifest(m SnapshotManifest) SnapshotManifest {
	m.ConfState.Voters = slices.Clone(m.ConfState.Voters)
	m.ConfState.Learners = slices.Clone(m.ConfState.Learners)
	m.ConfState.VotersOutgoing = slices.Clone(m.ConfState.VotersOutgoing)
	m.ConfState.LearnersNext = slices.Clone(m.ConfState.LearnersNext)
	m.Bodies = append([]SnapshotBody(nil), m.Bodies...)
	return m
}

// snapshotStreamBudget在仓库实例间共享活动流数和临时字节预留。
type snapshotStreamBudget struct {
	mu       sync.Mutex
	active   int
	reserved uint64
}

var snapshotStreamBudgets sync.Map // map[string]*snapshotStreamBudget

func streamBudgetFor(root string) *snapshotStreamBudget {
	value, _ := snapshotStreamBudgets.LoadOrStore(root, &snapshotStreamBudget{})
	return value.(*snapshotStreamBudget)
}
