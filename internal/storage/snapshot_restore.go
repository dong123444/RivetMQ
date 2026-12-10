package storage

import (
	"context"
	"errors"
	"math"
	"os"
	"path/filepath"
	"strings"
	"time"

	"go.etcd.io/bbolt"
)

func (r *SnapshotRepository) Restore(ctx context.Context, statePath, bodyDir string, manifest SnapshotManifest, hook Hook) (out CatalogStores, retErr error) {
	if r == nil || ctx == nil || r.directory == nil || !filepath.IsAbs(statePath) || !filepath.IsAbs(bodyDir) {
		return out, ErrSnapshotRepositoryArgument
	}
	if err := ctx.Err(); err != nil {
		return out, err
	}
	lease, err := r.directory.AcquireOperation()
	if err != nil {
		return out, err
	}
	defer func() {
		if retErr != nil && snapshotRepositoryUnknown(retErr) {
			retErr = errors.Join(retErr, lease.Freeze(retErr))
		} else {
			retErr = errors.Join(retErr, lease.Close())
		}
		if retErr != nil && out.Catalog != nil {
			retErr = errors.Join(retErr, out.Catalog.BlockGC())
		}
	}()
	run := filepath.Clean(r.directory.RunDir())
	statePath = filepath.Clean(statePath)
	bodyDir = filepath.Clean(bodyDir)
	if !insideRun(run, statePath) || !insideRun(run, bodyDir) || statePath == bodyDir {
		return out, ErrSnapshotRepositoryArgument
	}
	if err = rejectReparsePath(statePath); err != nil {
		return out, errors.Join(ErrSnapshotRepositoryArgument, err)
	}
	if err = rejectReparsePath(bodyDir); err != nil && !errors.Is(err, os.ErrNotExist) {
		return out, errors.Join(ErrSnapshotRepositoryArgument, err)
	}
	if _, err = os.Lstat(statePath); err == nil {
		return out, errors.Join(ErrSnapshotRepositoryConflict, os.ErrExist)
	} else if !errors.Is(err, os.ErrNotExist) {
		return out, errors.Join(ErrSnapshotRepositoryIO, err)
	}
	if _, err = os.Lstat(bodyDir); err == nil {
		return out, errors.Join(ErrSnapshotRepositoryConflict, os.ErrExist)
	} else if !errors.Is(err, os.ErrNotExist) {
		return out, errors.Join(ErrSnapshotRepositoryIO, err)
	}
	gen, err := r.ReadGeneration(ctx, manifest)
	if err != nil {
		return out, err
	}
	if err = ensureSnapshotDir(bodyDir); err != nil {
		return out, err
	}
	id := r.directory.Identity()
	for _, body := range gen.Manifest.Bodies {
		if err := ctx.Err(); err != nil {
			return out, err
		}
		src := r.BodyPath(body.SegmentID)
		dst := filepath.Join(bodyDir, segmentFilename(body.SegmentID))
		staged, e := copyExclusiveTemp(ctx, src, bodyDir, "restore-"+segmentFilename(body.SegmentID), body.Size)
		if e != nil {
			return out, e
		}
		if _, err = PublishDurableFile(ctx, staged, dst, SnapshotFile{Name: segmentFilename(body.SegmentID), Size: body.Size, Checksum: body.Checksum}, DurableFileLimits{MaxFileBytes: r.limits.Body.MaxSegmentBytes}); err != nil {
			return out, errors.Join(ErrSnapshotRepositoryIO, err)
		}
	}
	if err = ctx.Err(); err != nil {
		return out, err
	}
	if _, err = WriteStateSnapshotFile(ctx, statePath, id, gen.Rows, r.limits.State); err != nil {
		if errors.Is(err, ErrStateSnapshotFileIO) {
			err = errors.Join(err, ErrSnapshotRepositoryUnknown)
		}
		return out, errors.Join(ErrSnapshotRepositoryIO, err)
	}
	out, err = openRecoveredCatalogStores(statePath, bodyDir, id, DefaultBodyCatalogLimits(), gen.Rows, gen.Manifest.Bodies, hook)
	if err != nil {
		return out, err
	}
	return out, nil
}

func insideRun(run, path string) bool {
	rel, err := filepath.Rel(run, path)
	return err == nil && rel != "." && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) && !filepath.IsAbs(rel)
}

func openRecoveredCatalogStores(statePath, bodyDir string, id Identity, limits BodyCatalogLimits, rows StateSnapshotRows, bodies []SnapshotBody, hook Hook) (out CatalogStores, retErr error) {
	out.Catalog, retErr = NewBodyCatalog(id.Scope, limits)
	if retErr != nil {
		return out, retErr
	}
	defer func() {
		if retErr != nil {
			retErr = errors.Join(retErr, out.Catalog.BlockGC())
		}
	}()
	for _, descriptor := range bodies {
		if retErr = out.Catalog.RegisterSealed(descriptor); retErr != nil {
			return out, retErr
		}
	}
	for _, ref := range rows.BodyRefs {
		if _, e := out.Catalog.View(ref.SegmentID); e != nil {
			return out, ErrSnapshotRepositoryConflict
		}
	}
	for _, descriptor := range bodies {
		var count uint64
		for _, ref := range rows.BodyRefs {
			if ref.SegmentID == descriptor.SegmentID {
				if count == math.MaxUint64 {
					return out, ErrSnapshotRepositoryLimit
				}
				count++
			}
		}
		if count == 0 {
			return out, ErrSnapshotRepositoryConflict
		}
	}
	out.Body, retErr = OpenBody(bodyDir, id.Scope.PartitionUID, hook)
	if retErr != nil {
		return out, retErr
	}
	r := &liveBodyRoots{catalog: out.Catalog, body: out.Body, counts: make(map[[16]byte]uint64)}
	for _, ref := range rows.BodyRefs {
		r.counts[ref.SegmentID]++
	}
	r.writer, retErr = out.Catalog.Protect(BodyRootActiveState, nil)
	if retErr != nil {
		return out, retErr
	}
	r.active, retErr = out.Catalog.Protect(BodyRootActiveState, liveBodyIDs(r.counts))
	if retErr != nil {
		return out, retErr
	}
	var opened *os.File
	db, err := bbolt.Open(statePath, 0600, &bbolt.Options{Timeout: 2 * time.Second, OpenFile: func(path string, flag int, mode os.FileMode) (*os.File, error) {
		f, e := os.OpenFile(path, flag, mode)
		if f != nil {
			opened = f
		}
		return f, e
	}})
	if err != nil {
		if opened != nil {
			return out, errors.Join(ErrSnapshotRepositoryIO, ErrSnapshotRepositoryUnknown, err, closePartialSnapshotFile(opened))
		}
		return out, errors.Join(ErrSnapshotRepositoryIO, err)
	}
	out.State = &StateStore{db: db, identity: cloneIdentity(id), hook: hook}
	r.state = out.State
	out.State.liveRoots = r
	out.Body.liveRoots = r
	return out, nil
}
