package storage

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"math"
	"os"
	"path/filepath"
	"strings"
)

type SnapshotChunk struct {
	File     SnapshotFileID
	Offset   uint64
	Sequence uint64
	Data     []byte
	End      bool
}

type SnapshotChunkSource interface {
	Next(context.Context) (SnapshotChunk, error)
}

type streamReceiveFile struct {
	id   SnapshotFileID
	path string
	size uint64
}

func (r *SnapshotRepository) ReceiveStream(ctx context.Context, input SnapshotManifest, source SnapshotChunkSource) (result SnapshotManifest, retErr error) {
	if r == nil || ctx == nil || source == nil || r.directory == nil {
		return SnapshotManifest{}, ErrSnapshotRepositoryArgument
	}
	m, err := canonicalSnapshotManifest(input)
	if err != nil {
		return SnapshotManifest{}, errors.Join(ErrSnapshotRepositoryFormat, err)
	}
	if m.Scope != r.directory.Identity().Scope {
		return SnapshotManifest{}, ErrSnapshotRepositoryConflict
	}
	if len(m.Bodies) > snapshotMaxBodies || m.State.Size > 128<<20 {
		return SnapshotManifest{}, ErrSnapshotRepositoryLimit
	}
	if err = validateStreamManifestBounds(r, m); err != nil {
		return SnapshotManifest{}, err
	}
	total, err := streamManifestBytes(m)
	if err != nil {
		return SnapshotManifest{}, err
	}
	budget := streamBudgetFor(r.root)
	reservation, err := reserveSnapshotStream(r, budget, total)
	if err != nil {
		return SnapshotManifest{}, err
	}
	defer func() {
		if !reservation.retain {
			reservation.release()
		}
	}()
	lease, err := r.directory.AcquireOperation()
	if err != nil {
		return SnapshotManifest{}, err
	}
	leaseDone := false
	defer func() {
		if leaseDone {
			return
		}
		if e := lease.Close(); e != nil {
			freezeErr := lease.Freeze(e)
			leaseDone = true
			reservation.retain = true
			retErr = errors.Join(retErr, ErrSnapshotRepositoryUnknown, e, freezeErr)
		}
	}()
	files, err := createStreamTempFiles(ctx, r, m)
	if err != nil {
		if snapshotRepositoryUnknown(err) {
			_ = lease.Freeze(err)
			leaseDone = true
			reservation.retain = true
		}
		return SnapshotManifest{}, err
	}
	stateValidated := false
	stateCheck := func() error {
		if stateValidated {
			return nil
		}
		rows, check, checkErr := inspectSnapshotState(ctx, files[0].path, r.directory.Identity(), r.limits.State)
		if checkErr != nil {
			return checkErr
		}
		if check.Size != m.State.Size || check.Checksum != m.State.Checksum {
			return ErrSnapshotRepositoryConflict
		}
		if checkErr = validateReceivedStateMetadata(m, rows.Info); checkErr != nil {
			return checkErr
		}
		if checkErr = snapshotRowsMatchManifest(rows, m); checkErr != nil {
			return checkErr
		}
		if r.checkReceive != nil {
			if err := r.checkReceive(rows.Info); err != nil {
				return err
			}
		}
		stateValidated = true
		return nil
	}
	if err = receiveSnapshotChunks(ctx, source, files, stateCheck); err != nil {
		if snapshotRepositoryUnknown(err) {
			_ = lease.Freeze(err)
			leaseDone = true
			reservation.retain = true
		}
		return SnapshotManifest{}, err
	}
	rows, err := validateReceivedSnapshot(ctx, r, m, files)
	if err != nil {
		if snapshotRepositoryUnknown(err) {
			_ = lease.Freeze(err)
			leaseDone = true
			reservation.retain = true
		}
		return SnapshotManifest{}, err
	}
	r.directory.snapshotMu.Lock()
	defer r.directory.snapshotMu.Unlock()
	if r.checkReceive != nil {
		if err := r.checkReceive(rows.Info); err != nil {
			return SnapshotManifest{}, err
		}
	}
	if existing, lookupErr := r.Lookup(ctx, m.Index, m.Term, m.ConfState); lookupErr != nil {
		return SnapshotManifest{}, lookupErr
	} else if existing != nil {
		if !snapshotManifestsEqual(*existing, m) {
			return SnapshotManifest{}, ErrSnapshotRepositoryConflict
		}
		if _, err = r.ReadGeneration(ctx, m); err != nil {
			return SnapshotManifest{}, err
		}
		if err = cleanupStreamTemps(files); err != nil {
			return SnapshotManifest{}, err
		}
		if err = lease.Close(); err != nil {
			_ = lease.Freeze(err)
			leaseDone = true
			reservation.retain = true
			return SnapshotManifest{}, errors.Join(ErrSnapshotRepositoryUnknown, err)
		}
		leaseDone = true
		return cloneSnapshotManifest(m), nil
	}
	if err = r.validateAdditionalGenerationBudget(ctx); err != nil {
		return SnapshotManifest{}, err
	}
	if err = r.validateAdditionalBodyBudget(ctx, m.Bodies); err != nil {
		return SnapshotManifest{}, err
	}
	if err = publishReceivedBodies(ctx, r, m, rows, files); err != nil {
		if snapshotRepositoryUnknown(err) {
			_ = lease.Freeze(err)
			leaseDone = true
			reservation.retain = true
		}
		return SnapshotManifest{}, err
	}
	if err = publishReceivedState(ctx, r, m, files[0]); err != nil {
		if snapshotRepositoryUnknown(err) {
			_ = lease.Freeze(err)
			leaseDone = true
			reservation.retain = true
		}
		return SnapshotManifest{}, err
	}
	if err = publishReceivedManifest(ctx, r, m); err != nil {
		if snapshotRepositoryUnknown(err) {
			_ = lease.Freeze(err)
			leaseDone = true
			reservation.retain = true
		}
		return SnapshotManifest{}, err
	}
	if err = snapshotRepositoryProgress(ctx, "stream-manifest-published"); err != nil {
		return SnapshotManifest{}, err
	}
	if _, err = r.ReadGeneration(ctx, m); err != nil {
		if snapshotRepositoryUnknown(err) {
			_ = lease.Freeze(err)
			leaseDone = true
		}
		return SnapshotManifest{}, err
	}
	if err = cleanupStreamTemps(files); err != nil {
		return SnapshotManifest{}, err
	}
	if err = lease.Close(); err != nil {
		_ = lease.Freeze(err)
		leaseDone = true
		reservation.retain = true
		return SnapshotManifest{}, errors.Join(ErrSnapshotRepositoryUnknown, err)
	}
	leaseDone = true
	return cloneSnapshotManifest(m), nil
}

type streamReservation struct {
	budget *snapshotStreamBudget
	bytes  uint64
	retain bool
}

func (r *streamReservation) release() {
	if r == nil || r.budget == nil {
		return
	}
	r.budget.mu.Lock()
	if r.budget.active > 0 {
		r.budget.active--
	}
	if r.budget.reserved >= r.bytes {
		r.budget.reserved -= r.bytes
	} else {
		r.budget.reserved = 0
	}
	r.budget.mu.Unlock()
}

func reserveSnapshotStream(repo *SnapshotRepository, budget *snapshotStreamBudget, bytes uint64) (*streamReservation, error) {
	budget.mu.Lock()
	defer budget.mu.Unlock()
	if budget.active >= snapshotStreamMaxActive {
		return nil, ErrSnapshotRepositoryLimit
	}
	retained, err := retainedSnapshotTemps(repo)
	if err != nil {
		return nil, err
	}
	if bytes > snapshotStreamMaxBytes || retained > snapshotStreamMaxBytes-bytes || budget.reserved > snapshotStreamMaxBytes-retained-bytes {
		return nil, ErrSnapshotRepositoryLimit
	}
	budget.active++
	budget.reserved += bytes
	return &streamReservation{budget: budget, bytes: bytes}, nil
}

func retainedSnapshotTemps(repo *SnapshotRepository) (uint64, error) {
	var total uint64
	for _, dir := range []string{repo.states, repo.manifests, repo.bodies, repo.staging} {
		entries, err := readSnapshotDir(dir, repo.snapshotDirLimit(dir), repo.closeFile)
		if err != nil {
			return 0, err
		}
		for _, entry := range entries {
			if !strings.HasPrefix(entry.Name(), ".tmp-") {
				continue
			}
			info, err := os.Lstat(filepath.Join(dir, entry.Name()))
			if err != nil || !info.Mode().IsRegular() || isReparse(info) || info.Size() < 0 {
				return 0, errors.Join(ErrSnapshotRepositoryConflict, err)
			}
			size := uint64(info.Size())
			if size > math.MaxUint64-total {
				return 0, ErrSnapshotRepositoryLimit
			}
			total += size
		}
	}
	return total, nil
}

func streamManifestBytes(m SnapshotManifest) (uint64, error) {
	total := m.State.Size
	var largestBody uint64
	if m.State.Size == 0 || m.State.Size > 128<<20 || len(m.Bodies) > snapshotMaxBodies {
		return 0, ErrSnapshotRepositoryLimit
	}
	for _, body := range m.Bodies {
		if body.Size == 0 || body.Size > 1<<30 || body.Size > math.MaxUint64-total {
			return 0, ErrSnapshotRepositoryLimit
		}
		total += body.Size
		if body.Size > largestBody {
			largestBody = body.Size
		}
	}
	// 接收阶段保留完整私有流文件；发布正文时另需同目录durable候选，最多再占一个最大正文段。
	// manifest候选也先纳入8MiB协议上界，保守覆盖最后一次耐久发布窗口。
	if total-m.State.Size > 1<<30 || largestBody > math.MaxUint64-total || total+largestBody > math.MaxUint64-(8<<20) {
		return 0, ErrSnapshotRepositoryLimit
	}
	total += largestBody + (8 << 20)
	if total > snapshotStreamMaxBytes {
		return 0, ErrSnapshotRepositoryLimit
	}
	return total, nil
}

func validateStreamManifestBounds(r *SnapshotRepository, m SnapshotManifest) error {
	if err := validateSnapshotRepositoryLimits(r.limits); err != nil {
		return err
	}
	if m.State.Size > r.limits.State.MaxFileBytes || len(m.Bodies) > snapshotMaxBodies {
		return ErrSnapshotRepositoryLimit
	}
	if _, err := snapshotRepositoryBodyBudget(r.limits, m.Bodies); err != nil {
		return err
	}
	for _, body := range m.Bodies {
		if body.Size > r.limits.Body.MaxSegmentBytes {
			return ErrSnapshotRepositoryLimit
		}
	}
	return nil
}

func createStreamTempFiles(ctx context.Context, repo *SnapshotRepository, m SnapshotManifest) ([]streamReceiveFile, error) {
	// 并发流不能同时使用同一批剩余目录项。只串行化建档，不在接收数据时持锁。
	repo.directory.snapshotMu.Lock()
	defer repo.directory.snapshotMu.Unlock()
	for dir, needed := range map[string]int{repo.states: 1, repo.staging: len(m.Bodies)} {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		limit := repo.snapshotDirLimit(dir)
		entries, err := readSnapshotDir(dir, limit, repo.closeFile)
		if err != nil {
			return nil, err
		}
		if needed > limit-len(entries) {
			return nil, ErrSnapshotRepositoryLimit
		}
	}
	var streamID [16]byte
	if _, err := rand.Read(streamID[:]); err != nil {
		return nil, err
	}
	prefix := ".tmp-stream-" + hex.EncodeToString(streamID[:])
	files := make([]streamReceiveFile, 0, len(m.Bodies)+1)
	stateID := SnapshotFileID{Kind: SnapshotFileState, ID: m.Generation}
	statePath := filepath.Join(repo.states, prefix+".state")
	files = append(files, streamReceiveFile{id: stateID, path: statePath, size: m.State.Size})
	for _, body := range m.Bodies {
		files = append(files, streamReceiveFile{id: SnapshotFileID{Kind: SnapshotFileBody, ID: body.SegmentID}, path: filepath.Join(repo.staging, prefix+"-"+hex.EncodeToString(body.SegmentID[:])+".seg"), size: body.Size})
	}
	for _, file := range files {
		if err := ctx.Err(); err != nil {
			return files, err
		}
		f, err := os.OpenFile(file.path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
		if err != nil {
			return files, errors.Join(ErrSnapshotRepositoryIO, err)
		}
		if err = f.Close(); err != nil {
			return files, snapshotCloseError(err)
		}
	}
	return files, nil
}

func receiveSnapshotChunks(ctx context.Context, source SnapshotChunkSource, files []streamReceiveFile, stateValidated func() error) (retErr error) {
	if len(files) == 0 {
		return ErrSnapshotRepositoryFormat
	}
	var sequence uint64
	fileIndex := 0
	var offset uint64
	var current *os.File
	closeCurrent := func(syncFile bool) error {
		if current == nil {
			return nil
		}
		var err error
		if syncFile {
			err = current.Sync()
		}
		err = errors.Join(err, current.Close())
		current = nil
		if err != nil {
			return snapshotCloseError(err)
		}
		return nil
	}
	defer func() { retErr = errors.Join(retErr, closeCurrent(false)) }()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		chunk, err := source.Next(ctx)
		if err != nil {
			return errors.Join(ErrSnapshotRepositoryIO, err)
		}
		if sequence == math.MaxUint64 || chunk.Sequence != sequence+1 {
			return ErrSnapshotRepositoryFormat
		}
		sequence++
		if chunk.End {
			if fileIndex != len(files) || len(chunk.Data) != 0 || chunk.File != (SnapshotFileID{}) || chunk.Offset != 0 {
				return ErrSnapshotRepositoryFormat
			}
			return closeCurrent(true)
		}
		if fileIndex >= len(files) || chunk.File != files[fileIndex].id || chunk.Offset != offset || len(chunk.Data) == 0 || len(chunk.Data) > snapshotStreamChunkMax || uint64(len(chunk.Data)) > math.MaxUint64-offset || offset+uint64(len(chunk.Data)) > files[fileIndex].size {
			return ErrSnapshotRepositoryFormat
		}
		if current == nil {
			f, openErr := os.OpenFile(files[fileIndex].path, os.O_WRONLY, 0600)
			if openErr != nil {
				return errors.Join(ErrSnapshotRepositoryIO, openErr)
			}
			current = f
		}
		n, writeErr := current.Write(chunk.Data)
		if writeErr != nil || n != len(chunk.Data) {
			return errors.Join(ErrSnapshotRepositoryIO, writeErr, io.ErrShortWrite)
		}
		offset += uint64(n)
		if err = snapshotRepositoryProgress(ctx, "stream-receive"); err != nil {
			return err
		}
		if offset == files[fileIndex].size {
			if err := closeCurrent(true); err != nil {
				return err
			}
			if fileIndex == 0 {
				if err := stateValidated(); err != nil {
					return err
				}
			}
			fileIndex++
			offset = 0
		}
	}
}

func validateReceivedStateMetadata(m SnapshotManifest, info StateSnapshotInfo) error {
	if info.Scope != m.Scope || info.Meta.AppliedIndex != m.Index || info.Meta.AppliedTerm != m.Term || info.Meta.ConfState.Equivalent(m.ConfState) != nil {
		return ErrSnapshotRepositoryConflict
	}
	return nil
}

func validateReceivedSnapshot(ctx context.Context, repo *SnapshotRepository, m SnapshotManifest, files []streamReceiveFile) (StateSnapshotRows, error) {
	if len(files) != len(m.Bodies)+1 || files[0].id.Kind != SnapshotFileState {
		return StateSnapshotRows{}, ErrSnapshotRepositoryFormat
	}
	rows, check, err := inspectSnapshotState(ctx, files[0].path, repo.directory.Identity(), repo.limits.State)
	if err != nil {
		return StateSnapshotRows{}, err
	}
	if check.Size != m.State.Size || check.Checksum != m.State.Checksum || rows.Info.Scope != m.Scope || rows.Info.Meta.AppliedIndex != m.Index || rows.Info.Meta.AppliedTerm != m.Term || rows.Info.Meta.ConfState.Equivalent(m.ConfState) != nil {
		return StateSnapshotRows{}, ErrSnapshotRepositoryConflict
	}
	if err := snapshotRowsMatchManifest(rows, m); err != nil {
		return StateSnapshotRows{}, err
	}
	for i, body := range m.Bodies {
		file := files[i+1]
		if file.id != (SnapshotFileID{Kind: SnapshotFileBody, ID: body.SegmentID}) || file.size != body.Size {
			return StateSnapshotRows{}, ErrSnapshotRepositoryFormat
		}
		f, err := os.Open(file.path)
		if err != nil {
			return StateSnapshotRows{}, errors.Join(ErrSnapshotRepositoryIO, err)
		}
		before, statErr := f.Stat()
		if statErr != nil || !before.Mode().IsRegular() || uint64(before.Size()) != body.Size {
			return StateSnapshotRows{}, errors.Join(ErrSnapshotRepositoryConflict, statErr, snapshotCloseError(f.Close()))
		}
		_, verifyErr := VerifyBodySegment(BodySegmentSource{Reader: f, Scope: m.Scope, Size: body.Size}, m.Scope, body, refsForSegment(rows.BodyRefs, body.SegmentID), repo.limits.Body)
		after, afterErr := f.Stat()
		closeErr := snapshotCloseError(repo.closeFile(f))
		if verifyErr != nil || afterErr != nil || !os.SameFile(before, after) || uint64(after.Size()) != body.Size || closeErr != nil {
			return StateSnapshotRows{}, errors.Join(verifyErr, afterErr, closeErr, ErrSnapshotRepositoryConflict)
		}
	}
	return rows, nil
}

func publishReceivedBodies(ctx context.Context, repo *SnapshotRepository, m SnapshotManifest, rows StateSnapshotRows, files []streamReceiveFile) error {
	for i, body := range m.Bodies {
		file := files[i+1]
		dst := repo.BodyPath(body.SegmentID)
		if _, err := os.Lstat(dst); err == nil {
			f, openErr := os.Open(dst)
			if openErr != nil {
				return errors.Join(ErrSnapshotRepositoryIO, openErr)
			}
			_, verifyErr := VerifyBodySegment(BodySegmentSource{Reader: f, Scope: m.Scope, Size: body.Size}, m.Scope, body, refsForSegment(rows.BodyRefs, body.SegmentID), repo.limits.Body)
			closeErr := snapshotCloseError(repo.closeFile(f))
			if verifyErr != nil || closeErr != nil {
				return errors.Join(ErrSnapshotRepositoryConflict, verifyErr, closeErr)
			}
			if err := os.Remove(file.path); err != nil {
				return errors.Join(ErrSnapshotRepositoryIO, err)
			}
			continue
		} else if !errors.Is(err, os.ErrNotExist) {
			return errors.Join(ErrSnapshotRepositoryIO, err)
		}
		tmp, err := copyExclusiveTemp(ctx, file.path, repo.bodies, "stream-body", body.Size)
		if err != nil {
			return err
		}
		if _, err = PublishDurableFile(ctx, tmp, dst, SnapshotFile{Name: segmentFilename(body.SegmentID), Size: body.Size, Checksum: body.Checksum}, DurableFileLimits{MaxFileBytes: repo.limits.Body.MaxSegmentBytes}); err != nil {
			return errors.Join(ErrSnapshotRepositoryIO, err)
		}
		if err = os.Remove(file.path); err != nil {
			return errors.Join(ErrSnapshotRepositoryIO, err)
		}
	}
	return nil
}

func publishReceivedState(ctx context.Context, repo *SnapshotRepository, m SnapshotManifest, file streamReceiveFile) error {
	dst := repo.StatePath(m.Generation)
	if _, err := os.Lstat(dst); err == nil {
		rows, check, verifyErr := inspectSnapshotState(ctx, dst, repo.directory.Identity(), repo.limits.State)
		if verifyErr != nil || check.Size != m.State.Size || check.Checksum != m.State.Checksum || rows.Info.Scope != m.Scope || rows.Info.Meta.AppliedIndex != m.Index || rows.Info.Meta.AppliedTerm != m.Term || rows.Info.Meta.ConfState.Equivalent(m.ConfState) != nil {
			return errors.Join(ErrSnapshotRepositoryConflict, verifyErr)
		}
		return errors.Join(os.Remove(file.path))
	} else if !errors.Is(err, os.ErrNotExist) {
		return errors.Join(ErrSnapshotRepositoryIO, err)
	}
	if _, err := PublishDurableFile(ctx, file.path, dst, m.State, DurableFileLimits{MaxFileBytes: repo.limits.State.MaxFileBytes}); err != nil {
		return errors.Join(ErrSnapshotRepositoryIO, err)
	}
	return nil
}

func publishReceivedManifest(ctx context.Context, repo *SnapshotRepository, m SnapshotManifest) error {
	key, err := SnapshotLookupKey(m.Scope, m.Index, m.Term, m.ConfState)
	if err != nil {
		return err
	}
	data, err := EncodeSnapshotManifest(m)
	if err != nil {
		return err
	}
	dst := filepath.Join(repo.manifests, key+".manifest")
	if _, statErr := os.Lstat(dst); statErr == nil {
		existing, readErr := readSnapshotBounded(dst, 46+8*1024*1024, repo.closeFile)
		if readErr != nil {
			return readErr
		}
		if string(existing) != string(data) {
			return ErrSnapshotRepositoryConflict
		}
		return nil
	} else if !errors.Is(statErr, os.ErrNotExist) {
		return errors.Join(ErrSnapshotRepositoryIO, statErr)
	}
	tmp, err := writeExclusiveTemp(ctx, data, repo.manifests, "stream-manifest")
	if err != nil {
		return err
	}
	if _, err = PublishDurableFile(ctx, tmp, dst, SnapshotFile{Name: key + ".manifest", Size: uint64(len(data)), Checksum: sha256.Sum256(data)}, DefaultDurableFileLimits()); err != nil {
		return errors.Join(ErrSnapshotRepositoryIO, err)
	}
	return nil
}

func snapshotManifestsEqual(a, b SnapshotManifest) bool {
	aa, errA := EncodeSnapshotManifest(a)
	bb, errB := EncodeSnapshotManifest(b)
	return errA == nil && errB == nil && string(aa) == string(bb)
}

func cleanupStreamTemps(files []streamReceiveFile) error {
	var errs []error
	for _, file := range files {
		if err := os.Remove(file.path); err != nil && !errors.Is(err, os.ErrNotExist) {
			errs = append(errs, errors.Join(ErrSnapshotRepositoryIO, err))
		}
	}
	return errors.Join(errs...)
}
