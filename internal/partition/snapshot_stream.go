package partition

import (
	"context"
	"errors"
	"sync"

	"github.com/dong123444/RivetMQ/internal/storage"
)

// OpenSnapshotExport为一个已验证的generation建立runner级生命周期保护。
func (r *Runner) OpenSnapshotExport(ctx context.Context, manifest storage.SnapshotManifest) (storage.SnapshotExport, error) {
	if r == nil || ctx == nil || !r.beginSnapshotWorker() {
		return nil, ErrStopped
	}
	epoch := r.runtime.epoch()
	if err := r.runtime.snapshotBegin(epoch); err != nil {
		r.endSnapshotWorker()
		return nil, err
	}
	workCtx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(r.snapshotOpsContext, cancel)
	defer func() { stop(); cancel() }()
	workCtx = storage.WithSnapshotProgress(workCtx, func(string) error { return r.runtime.snapshotProgress(epoch) })
	operation, err := r.directory.AcquireOperation()
	if err != nil {
		r.runtime.snapshotDone(epoch)
		r.endSnapshotWorker()
		return nil, err
	}
	r.bodyStoreMu.RLock()
	catalog := r.catalog
	repo, err := storage.OpenSnapshotRepository(r.directory, storage.DefaultSnapshotRepositoryLimits())
	if err != nil {
		r.bodyStoreMu.RUnlock()
		return nil, r.finishSnapshotExportSetup(epoch, operation, catalog, manifest.Generation, false, err)
	}
	if !r.pinSnapshotGeneration(manifest.Generation) {
		r.bodyStoreMu.RUnlock()
		return nil, r.finishSnapshotExportSetup(epoch, operation, catalog, manifest.Generation, false, storage.ErrBodyCatalogHeld)
	}
	generation, err := repo.ReadGeneration(workCtx, manifest)
	if err != nil {
		r.bodyStoreMu.RUnlock()
		return nil, r.finishSnapshotExportSetup(epoch, operation, catalog, manifest.Generation, true, err)
	}
	pin, err := catalog.Protect(storage.BodyPinTransfer, snapshotRootIDs(generation.Manifest))
	if err != nil {
		r.bodyStoreMu.RUnlock()
		return nil, r.finishSnapshotExportSetup(epoch, operation, catalog, manifest.Generation, true, err)
	}
	export, err := repo.OpenExport(workCtx, generation.Manifest)
	r.bodyStoreMu.RUnlock()
	if err != nil {
		cleanupErr := errors.Join(err, catalog.Release(pin))
		return nil, r.finishSnapshotExportSetup(epoch, operation, catalog, manifest.Generation, true, cleanupErr)
	}
	return &runnerSnapshotExport{runner: r, export: export, operation: operation, catalog: catalog, pin: pin, generation: manifest.Generation, epoch: epoch, done: make(chan struct{})}, nil
}

func (r *Runner) finishSnapshotExportSetup(epoch uint64, operation *storage.DirectoryOperation, catalog *storage.BodyCatalog, generation [16]byte, pinned bool, cause error) error {
	if snapshotOperationUnknown(cause) {
		unknown := errors.Join(storage.ErrSnapshotRepositoryUnknown, cause)
		_ = operation.Freeze(unknown)
		_ = catalog.BlockGC()
		r.fail(&storage.Fault{Code: storage.FaultIO, Cause: unknown})
		// 未知I/O的资源仍可能被真实worker使用，保留pin、operation和worker计数。
		return unknown
	}
	closeErr := operation.Close()
	if snapshotOperationUnknown(closeErr) {
		_ = operation.Freeze(closeErr)
		_ = catalog.BlockGC()
		r.fail(&storage.Fault{Code: storage.FaultIO, Cause: closeErr})
		return errors.Join(cause, closeErr)
	}
	if pinned {
		r.unpinSnapshotGeneration(generation)
	}
	r.runtime.snapshotDone(epoch)
	r.endSnapshotWorker()
	return errors.Join(cause, closeErr)
}

type runnerSnapshotExport struct {
	runner     *Runner
	export     storage.SnapshotExport
	operation  *storage.DirectoryOperation
	catalog    *storage.BodyCatalog
	pin        storage.BodyProtection
	generation [16]byte
	epoch      uint64
	mu         sync.Mutex
	active     int
	closing    bool
	closed     bool
	closeErr   error
	done       chan struct{}
	finishOnce sync.Once
}

func (e *runnerSnapshotExport) Manifest() storage.SnapshotManifest {
	if e == nil {
		return storage.SnapshotManifest{}
	}
	return e.export.Manifest()
}

func (e *runnerSnapshotExport) ReadAt(ctx context.Context, id storage.SnapshotFileID, p []byte, offset uint64) (int, error) {
	if e == nil || ctx == nil {
		return 0, storage.ErrSnapshotRepositoryArgument
	}
	e.mu.Lock()
	if e.closing || e.closed {
		err := e.closeErr
		if err == nil {
			err = storage.ErrSnapshotRepositoryConflict
		}
		e.mu.Unlock()
		return 0, err
	}
	e.active++
	e.mu.Unlock()
	defer func() {
		e.mu.Lock()
		e.active--
		finish := e.closing && e.active == 0
		e.mu.Unlock()
		if finish {
			e.startFinish()
		}
	}()
	readCtx := storage.WithSnapshotProgress(ctx, func(string) error { return e.runner.runtime.snapshotProgress(e.epoch) })
	n, err := e.export.ReadAt(readCtx, id, p, offset)
	if snapshotOperationUnknown(err) {
		e.guard(err)
	}
	return n, err
}

func (e *runnerSnapshotExport) guard(cause error) {
	unknown := errors.Join(storage.ErrSnapshotRepositoryUnknown, cause)
	e.mu.Lock()
	if e.closeErr == nil {
		e.closeErr = unknown
	}
	e.mu.Unlock()
	_ = e.catalog.Freeze(e.pin)
	_ = e.catalog.BlockGC()
	_ = e.operation.Freeze(unknown)
	e.runner.fail(&storage.Fault{Code: storage.FaultIO, Cause: unknown})
}

func (e *runnerSnapshotExport) Close(ctx context.Context) error {
	if e == nil || ctx == nil {
		return storage.ErrSnapshotRepositoryArgument
	}
	e.mu.Lock()
	if e.closed {
		err := e.closeErr
		e.mu.Unlock()
		return err
	}
	e.closing = true
	finish := e.active == 0
	done := e.done
	e.mu.Unlock()
	if finish {
		e.startFinish()
	}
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

func (e *runnerSnapshotExport) startFinish() { e.finishOnce.Do(func() { go e.finish() }) }

func (e *runnerSnapshotExport) finish() {
	err := e.export.Close(context.Background())
	if snapshotOperationUnknown(err) {
		e.guard(err)
	} else if err == nil {
		err = e.catalog.Release(e.pin)
		if err != nil {
			e.guard(err)
		}
	}
	if !snapshotOperationUnknown(err) {
		closeErr := e.operation.Close()
		err = errors.Join(err, closeErr)
		if snapshotOperationUnknown(closeErr) {
			e.guard(closeErr)
		}
	}
	e.mu.Lock()
	if e.closeErr != nil {
		err = errors.Join(e.closeErr, err)
	}
	if snapshotOperationUnknown(err) {
		e.closeErr = errors.Join(storage.ErrSnapshotRepositoryUnknown, err)
		e.closed = true
		e.mu.Unlock()
		close(e.done)
		return
	}
	e.closeErr = err
	e.closed = true
	e.mu.Unlock()
	e.runner.unpinSnapshotGeneration(e.generation)
	e.runner.runtime.snapshotDone(e.epoch)
	e.runner.endSnapshotWorker()
	close(e.done)
}
