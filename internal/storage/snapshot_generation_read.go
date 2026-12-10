package storage

import (
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"time"

	"go.etcd.io/bbolt"
)

type SnapshotGeneration struct {
	Manifest SnapshotManifest
	Rows     StateSnapshotRows
}

type snapshotProgressReaderAt struct {
	ctx   context.Context
	file  *os.File
	phase string
}

func (r snapshotProgressReaderAt) ReadAt(p []byte, off int64) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	n, err := r.file.ReadAt(p, off)
	if n > 0 {
		if e := snapshotRepositoryProgress(r.ctx, r.phase); e != nil {
			return n, e
		}
	}
	return n, err
}

func (r *SnapshotRepository) ReadGeneration(ctx context.Context, input SnapshotManifest) (out SnapshotGeneration, retErr error) {
	if r == nil || ctx == nil || r.directory == nil {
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
		if retErr != nil {
			out = SnapshotGeneration{}
		}
	}()
	m, err := canonicalSnapshotManifest(input)
	if err != nil {
		return out, errors.Join(ErrSnapshotRepositoryFormat, err)
	}
	if m.Scope != r.directory.Identity().Scope {
		return out, ErrSnapshotRepositoryConflict
	}
	key, err := SnapshotLookupKey(m.Scope, m.Index, m.Term, m.ConfState)
	if err != nil {
		return out, err
	}
	data, err := readSnapshotBounded(filepath.Join(r.manifests, key+".manifest"), 46+8*1024*1024, r.closeFile)
	if err != nil {
		return out, err
	}
	stored, err := DecodeSnapshotManifest(data)
	if err != nil || !reflect.DeepEqual(stored, m) {
		return out, errors.Join(ErrSnapshotRepositoryConflict, err)
	}
	return r.readGenerationWithLease(ctx, m)
}

func (r *SnapshotRepository) readGenerationWithLease(ctx context.Context, m SnapshotManifest) (out SnapshotGeneration, retErr error) {
	var db *bbolt.DB
	dbClosed := false
	defer func() {
		if db != nil && !dbClosed {
			if e := db.Close(); e != nil {
				retErr = errors.Join(retErr, ErrSnapshotRepositoryIO, ErrSnapshotRepositoryUnknown, e)
			}
		}
		if retErr != nil {
			out = SnapshotGeneration{}
		}
	}()
	if err := r.inventory(ctx, false); err != nil {
		return out, err
	}
	statePath := filepath.Join(r.states, m.State.Name)
	if err := rejectReparsePath(statePath); err != nil {
		return out, errors.Join(ErrSnapshotRepositoryConflict, err)
	}
	preInfo, e := os.Lstat(statePath)
	if e != nil || !preInfo.Mode().IsRegular() || isReparse(preInfo) || preInfo.Size() < stateSnapshotFileMinBytes || uint64(preInfo.Size()) != m.State.Size || uint64(preInfo.Size()) > r.limits.State.MaxFileBytes {
		return out, errors.Join(ErrSnapshotRepositoryConflict, e)
	}
	var file *os.File
	var before os.FileInfo
	opts := &bbolt.Options{Timeout: 2 * time.Second, ReadOnly: true, OpenFile: func(name string, flag int, mode os.FileMode) (*os.File, error) {
		f, e := os.OpenFile(name, flag, mode)
		if f != nil {
			file = f
			before, e = errorsJoinInfo(e, f)
			if e == nil && (!os.SameFile(preInfo, before) || uint64(before.Size()) != m.State.Size) {
				e = ErrSnapshotRepositoryConflict
			}
		}
		return f, e
	}}
	db, e = bbolt.Open(statePath, 0, opts)
	if e != nil {
		if file != nil {
			return out, errors.Join(ErrSnapshotRepositoryIO, ErrSnapshotRepositoryUnknown, e, closePartialSnapshotFile(file))
		}
		return out, errors.Join(ErrSnapshotRepositoryIO, e)
	}
	if file == nil || before == nil {
		return out, errors.Join(ErrSnapshotRepositoryIO, ErrSnapshotRepositoryUnknown)
	}
	pathInfo, e := os.Lstat(statePath)
	if e != nil || !pathInfo.Mode().IsRegular() || isReparse(pathInfo) || !os.SameFile(before, pathInfo) || !os.SameFile(preInfo, pathInfo) || uint64(pathInfo.Size()) != m.State.Size {
		return out, errors.Join(ErrSnapshotRepositoryConflict, e)
	}
	if uint64(pathInfo.Size()) > r.limits.State.MaxFileBytes {
		return out, ErrSnapshotRepositoryLimit
	}
	if err := ctx.Err(); err != nil {
		return out, err
	}
	h := sha256.New()
	buf := make([]byte, stateSnapshotFileReadSize)
	for off := int64(0); off < pathInfo.Size(); {
		if err := ctx.Err(); err != nil {
			return out, err
		}
		nwant := len(buf)
		if int64(nwant) > pathInfo.Size()-off {
			nwant = int(pathInfo.Size() - off)
		}
		n, re := file.ReadAt(buf[:nwant], off)
		if n > 0 {
			_, _ = h.Write(buf[:n])
			if e := snapshotRepositoryProgress(ctx, "state-read"); e != nil {
				return out, e
			}
		}
		if n != nwant {
			return out, errors.Join(ErrSnapshotRepositoryFormat, re, io.ErrUnexpectedEOF)
		}
		off += int64(n)
	}
	var sum [32]byte
	copy(sum[:], h.Sum(nil))
	if sum != m.State.Checksum {
		return out, ErrSnapshotRepositoryFormat
	}
	store := &StateStore{db: db, identity: r.directory.Identity()}
	view, e := store.BeginSnapshotRead(r.limits.State.Read)
	if e != nil {
		return out, errors.Join(ErrSnapshotRepositoryFormat, e)
	}
	rows, rowsErr := view.Rows(ctx, r.limits.State.Rows)
	viewErr := view.Close()
	if rowsErr != nil || viewErr != nil {
		return out, errors.Join(rowsErr, snapshotCloseError(viewErr))
	}
	if rows.Info.Scope != m.Scope || rows.Info.Meta.AppliedIndex != m.Index || rows.Info.Meta.AppliedTerm != m.Term || rows.Info.Meta.ConfState.Equivalent(m.ConfState) != nil {
		return out, ErrSnapshotRepositoryConflict
	}
	if err := snapshotRowsMatchManifest(rows, m); err != nil {
		return out, err
	}
	var errs error
	for _, body := range m.Bodies {
		if err := ctx.Err(); err != nil {
			errs = errors.Join(errs, err)
			break
		}
		bodyPath := r.BodyPath(body.SegmentID)
		if err := rejectReparsePath(bodyPath); err != nil {
			errs = errors.Join(errs, ErrSnapshotRepositoryConflict, err)
			break
		}
		bf, e := os.Open(bodyPath)
		if e != nil {
			errs = errors.Join(errs, ErrSnapshotRepositoryIO, e)
			break
		}
		bi, e := bf.Stat()
		if e != nil || !bi.Mode().IsRegular() || isReparse(bi) || uint64(bi.Size()) != body.Size {
			errs = errors.Join(errs, ErrSnapshotRepositoryConflict, e, snapshotCloseError(closeSnapshotFile(bf, []func(*os.File) error{r.closeFile})))
			break
		}
		pathInfo, e := os.Lstat(bodyPath)
		if e != nil || !os.SameFile(bi, pathInfo) {
			errs = errors.Join(errs, ErrSnapshotRepositoryConflict, e, snapshotCloseError(closeSnapshotFile(bf, []func(*os.File) error{r.closeFile})))
			break
		}
		refs := refsForSegment(rows.BodyRefs, body.SegmentID)
		_, ve := VerifyBodySegment(BodySegmentSource{Reader: snapshotProgressReaderAt{ctx: ctx, file: bf, phase: "body-read"}, Scope: m.Scope, Size: body.Size}, m.Scope, body, refs, r.limits.Body)
		after, statErr := bf.Stat()
		if statErr != nil || !after.Mode().IsRegular() || isReparse(after) || !os.SameFile(bi, after) || uint64(after.Size()) != body.Size {
			ve = errors.Join(ve, ErrSnapshotRepositoryConflict, statErr)
		}
		ci := closeSnapshotFile(bf, []func(*os.File) error{r.closeFile})
		pathAfter, pathErr := os.Lstat(bodyPath)
		if pathErr != nil || !pathAfter.Mode().IsRegular() || isReparse(pathAfter) || !os.SameFile(bi, pathAfter) || uint64(pathAfter.Size()) != body.Size {
			ve = errors.Join(ve, ErrSnapshotRepositoryConflict, pathErr)
		}
		if ve != nil || ci != nil {
			errs = errors.Join(errs, ve, ci)
			if ci != nil {
				errs = errors.Join(errs, ErrSnapshotRepositoryIO, ErrSnapshotRepositoryUnknown)
			}
			break
		}
		if e := snapshotRepositoryProgress(ctx, "body-verified"); e != nil {
			errs = errors.Join(errs, e)
			break
		}
	}
	pathAfter, e := os.Lstat(statePath)
	if e != nil || !os.SameFile(before, pathAfter) || pathAfter.Size() != pathInfo.Size() {
		errs = errors.Join(errs, ErrSnapshotRepositoryConflict, e)
	}
	if e = db.Close(); e != nil {
		errs = errors.Join(errs, ErrSnapshotRepositoryIO, ErrSnapshotRepositoryUnknown, e)
	}
	dbClosed = true
	if errs != nil {
		return out, errs
	}
	if err := ctx.Err(); err != nil {
		return out, err
	}
	return SnapshotGeneration{Manifest: m, Rows: cloneStateSnapshotRows(rows)}, nil
}

func closePartialSnapshotFile(file *os.File) error {
	// bbolt.Open 内部可能已 Close；仍实际尝试关闭已捕获的文件并保留其它失败。
	// 文件关闭成功也不能证明部分 Open 的映射资源全部退出，调用者继续按 Unknown 保 guard。
	err := file.Close()
	if errors.Is(err, os.ErrClosed) {
		return nil
	}
	return err
}

func errorsJoinInfo(err error, f *os.File) (os.FileInfo, error) {
	info, e := f.Stat()
	return info, errors.Join(err, e)
}
func refsForSegment(refs []BodyRef, id [16]byte) []BodyRef {
	out := make([]BodyRef, 0)
	for _, r := range refs {
		if r.SegmentID == id {
			out = append(out, r)
		}
	}
	return out
}
func snapshotRowsMatchManifest(rows StateSnapshotRows, m SnapshotManifest) error {
	if rows.Info.Scope != m.Scope || rows.Info.Meta.AppliedIndex != m.Index || rows.Info.Meta.AppliedTerm != m.Term || rows.Info.Meta.ConfState.Equivalent(m.ConfState) != nil {
		return ErrSnapshotRepositoryConflict
	}
	seen := map[[16]byte]bool{}
	for _, ref := range rows.BodyRefs {
		seen[ref.SegmentID] = true
	}
	if len(seen) != len(m.Bodies) {
		return ErrSnapshotRepositoryConflict
	}
	for _, body := range m.Bodies {
		if !seen[body.SegmentID] {
			return ErrSnapshotRepositoryConflict
		}
	}
	return nil
}
