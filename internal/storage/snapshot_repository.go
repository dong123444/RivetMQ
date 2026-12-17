package storage

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"go.etcd.io/bbolt"
	"go.etcd.io/raft/v3/raftpb"
)

var (
	ErrSnapshotRepositoryArgument    = errors.New("快照仓库参数无效")
	ErrSnapshotRepositoryLimit       = errors.New("快照仓库超过预算")
	ErrSnapshotRepositoryConflict    = errors.New("快照仓库内容冲突")
	ErrSnapshotRepositoryFormat      = errors.New("快照仓库内容无效")
	ErrSnapshotRepositoryIO          = errors.New("快照仓库 I/O 失败")
	ErrSnapshotRepositoryUnsupported = errors.New("快照仓库功能尚未实现")
	ErrSnapshotRepositoryUnknown     = errors.New("快照仓库操作结果不明")
)

const (
	snapshotRepositoryMinBodyBytes   = uint64(92)
	snapshotRepositoryMaxBodyBytes   = uint64(1 << 40)
	snapshotRepositoryMaxGenerations = 1024
	snapshotSegmentDirLimit          = 65536
)

type SnapshotRepositoryLimits struct {
	State          StateSnapshotFileLimits
	Body           BodyVerifyLimits
	MaxGenerations int
	MaxBodyBytes   uint64
}

type SnapshotRepository struct {
	directory    *Directory
	limits       SnapshotRepositoryLimits
	root         string
	states       string
	manifests    string
	bodies       string
	staging      string
	closeFile    func(*os.File) error
	checkReceive func(StateSnapshotInfo) error
}

// CheckingReceive返回本次复制专用的仓库视图，候选状态在任何规范文件发布前先经调用方核验。
func (r *SnapshotRepository) CheckingReceive(check func(StateSnapshotInfo) error) *SnapshotRepository {
	view := *r
	view.checkReceive = check
	return &view
}

type snapshotProgressContextKey struct{}

// WithSnapshotProgress在复制或读取确有进展时接收阶段通知。
func WithSnapshotProgress(ctx context.Context, progress func(string) error) context.Context {
	if ctx == nil {
		return nil
	}
	parent, _ := ctx.Value(snapshotProgressContextKey{}).(func(string) error)
	if parent != nil {
		if progress == nil {
			return ctx
		}
		current := progress
		progress = func(phase string) error {
			return errors.Join(parent(phase), current(phase))
		}
	}
	return context.WithValue(ctx, snapshotProgressContextKey{}, progress)
}

func snapshotRepositoryProgress(ctx context.Context, phase string) error {
	if ctx == nil {
		return ErrSnapshotRepositoryArgument
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	progress, _ := ctx.Value(snapshotProgressContextKey{}).(func(string) error)
	if progress == nil {
		return nil
	}
	return progress(phase)
}

func snapshotGenerationHex(generation [16]byte) string {
	return hex.EncodeToString(generation[:])
}

func DefaultSnapshotRepositoryLimits() SnapshotRepositoryLimits {
	return SnapshotRepositoryLimits{
		State:          DefaultStateSnapshotFileLimits(),
		Body:           DefaultBodyVerifyLimits(),
		MaxGenerations: 64,
		MaxBodyBytes:   1 << 30,
	}
}

func validateSnapshotRepositoryLimits(l SnapshotRepositoryLimits) error {
	if !validateStateSnapshotFileLimits(l.State) || !validateBodyVerifyLimits(l.Body) {
		return ErrSnapshotRepositoryArgument
	}
	if l.MaxGenerations < 1 || l.MaxGenerations > snapshotRepositoryMaxGenerations ||
		l.MaxBodyBytes < snapshotRepositoryMinBodyBytes || l.MaxBodyBytes > snapshotRepositoryMaxBodyBytes {
		return ErrSnapshotRepositoryLimit
	}
	return nil
}

func OpenSnapshotRepository(d *Directory, l SnapshotRepositoryLimits) (result *SnapshotRepository, retErr error) {
	if d == nil {
		return nil, ErrSnapshotRepositoryArgument
	}
	if err := validateSnapshotRepositoryLimits(l); err != nil {
		return nil, err
	}
	root := d.SnapshotDir()
	if root == "" {
		return nil, ErrSnapshotRepositoryArgument
	}
	op, err := d.AcquireOperation()
	if err != nil {
		return nil, err
	}
	defer func() {
		if retErr != nil && errors.Is(retErr, ErrSnapshotRepositoryUnknown) {
			retErr = errors.Join(retErr, op.Freeze(retErr))
		} else {
			retErr = errors.Join(retErr, op.Close())
		}
		if retErr != nil {
			result = nil
		}
	}()
	r := &SnapshotRepository{
		directory: d,
		limits:    l,
		root:      root,
		states:    filepath.Join(root, "states"),
		manifests: filepath.Join(root, "manifests"),
		bodies:    filepath.Join(root, "bodies"),
		staging:   filepath.Join(root, "staging"),
		closeFile: func(f *os.File) error { return f.Close() },
	}
	for _, dir := range []string{root, r.states, r.manifests, r.bodies, r.staging} {
		if err := ensureSnapshotDir(dir); err != nil {
			return nil, err
		}
	}
	if err := r.inventory(ctxBackground(), true); err != nil {
		return nil, err
	}
	return r, nil
}

func (r *SnapshotRepository) StateCandidatePath(generation [16]byte) (string, error) {
	if r == nil || r.directory == nil || generation == ([16]byte{}) {
		return "", ErrSnapshotRepositoryArgument
	}
	return filepath.Join(r.states, ".tmp-"+snapshotGenerationHex(generation)+".state"), nil
}

func (r *SnapshotRepository) StatePath(generation [16]byte) string {
	if r == nil || r.directory == nil || generation == ([16]byte{}) {
		return ""
	}
	return filepath.Join(r.states, SnapshotStateName(generation))
}

func (r *SnapshotRepository) BodyPath(segment [16]byte) string {
	if r == nil || r.directory == nil || segment == ([16]byte{}) {
		return ""
	}
	return filepath.Join(r.bodies, segmentFilename(segment))
}

func (r *SnapshotRepository) Lookup(ctx context.Context, index, term uint64, cs raftpb.ConfState) (out *SnapshotManifest, retErr error) {
	if r == nil || ctx == nil {
		return nil, ErrSnapshotRepositoryArgument
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	lease, err := r.directory.AcquireOperation()
	if err != nil {
		return nil, err
	}
	defer func() {
		if retErr != nil && snapshotRepositoryUnknown(retErr) {
			retErr = errors.Join(retErr, lease.Freeze(retErr))
		} else {
			retErr = errors.Join(retErr, lease.Close())
		}
		if retErr != nil {
			out = nil
		}
	}()
	key, err := SnapshotLookupKey(r.directory.Identity().Scope, index, term, cs)
	if err != nil {
		return nil, errors.Join(ErrSnapshotRepositoryArgument, err)
	}
	data, err := readSnapshotBounded(filepath.Join(r.manifests, key+".manifest"), 46+8*1024*1024, r.closeFile)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, errors.Join(ErrSnapshotRepositoryIO, err)
	}
	m, err := DecodeSnapshotManifest(data)
	if err != nil {
		return nil, errors.Join(ErrSnapshotRepositoryFormat, err)
	}
	got, err := SnapshotLookupKey(m.Scope, m.Index, m.Term, m.ConfState)
	if err != nil || got != key || m.Scope != r.directory.Identity().Scope {
		return nil, errors.Join(ErrSnapshotRepositoryConflict, err)
	}
	return &m, nil
}

func (r *SnapshotRepository) Candidates(ctx context.Context) (out []SnapshotCandidate, retErr error) {
	if r == nil || ctx == nil {
		return nil, ErrSnapshotRepositoryArgument
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	lease, err := r.directory.AcquireOperation()
	if err != nil {
		return nil, err
	}
	defer func() {
		if retErr != nil && snapshotRepositoryUnknown(retErr) {
			retErr = errors.Join(retErr, lease.Freeze(retErr))
		} else {
			retErr = errors.Join(retErr, lease.Close())
		}
		if retErr != nil {
			out = nil
		}
	}()
	out, retErr = r.candidates(ctx)
	return out, retErr
}

func (r *SnapshotRepository) Publish(ctx context.Context, manifest SnapshotManifest, candidateState, sourceBodyDir string) (SnapshotManifest, error) {
	if r == nil || ctx == nil {
		return SnapshotManifest{}, ErrSnapshotRepositoryArgument
	}
	if err := ctx.Err(); err != nil {
		return SnapshotManifest{}, err
	}
	return r.publish(ctx, manifest, candidateState, sourceBodyDir)
}

func (r *SnapshotRepository) Receive(ctx context.Context, source *SnapshotRepository, manifest SnapshotManifest) (SnapshotManifest, error) {
	if r == nil || source == nil || ctx == nil {
		return SnapshotManifest{}, ErrSnapshotRepositoryArgument
	}
	if err := ctx.Err(); err != nil {
		return SnapshotManifest{}, err
	}
	return r.receive(ctx, source, manifest)
}

func ctxBackground() context.Context { return context.Background() }

func ensureSnapshotDir(path string) error {
	if err := rejectReparsePath(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return errors.Join(ErrSnapshotRepositoryConflict, err)
	}
	created := false
	if err := os.Mkdir(path, 0o700); err != nil && !errors.Is(err, os.ErrExist) {
		return errors.Join(ErrSnapshotRepositoryIO, err)
	} else if err == nil {
		created = true
	}
	info, err := os.Lstat(path)
	if err != nil || !info.IsDir() || isReparse(info) {
		return errors.Join(ErrSnapshotRepositoryConflict, err)
	}
	if err := rejectReparsePath(path); err != nil {
		return errors.Join(ErrSnapshotRepositoryConflict, err)
	}
	ops, err := nativeDurableFileOps()
	if err != nil {
		return errors.Join(ErrSnapshotRepositoryIO, err)
	}
	dir, err := ops.openDir(path)
	if err != nil {
		if dir != nil {
			return errors.Join(ErrSnapshotRepositoryIO, ErrSnapshotRepositoryUnknown, err, snapshotCloseError(dir.Close()))
		}
		return errors.Join(ErrSnapshotRepositoryIO, err)
	}
	syncErr := dir.Sync()
	closeErr := snapshotCloseError(dir.Close())
	if created {
		parent, pe := ops.openDir(filepath.Dir(path))
		if pe != nil {
			if parent != nil {
				return errors.Join(ErrSnapshotRepositoryIO, ErrSnapshotRepositoryUnknown, syncErr, closeErr, pe, snapshotCloseError(parent.Close()))
			}
			return errors.Join(syncErr, closeErr, pe)
		}
		syncErr = errors.Join(syncErr, parent.Sync())
		closeErr = errors.Join(closeErr, snapshotCloseError(parent.Close()))
	}
	if syncErr != nil {
		return errors.Join(ErrSnapshotRepositoryIO, ErrSnapshotRepositoryUnknown, syncErr, closeErr)
	}
	return errors.Join(syncErr, closeErr)
}

func (r *SnapshotRepository) snapshotDirLimit(dir string) int {
	// 流接收会为每个正文段保留一个暂存文件，断流后仍需能够盘点并重开仓库。
	if dir == r.bodies || dir == r.staging {
		return snapshotSegmentDirLimit
	}
	return r.limits.MaxGenerations*2 + 32
}

func (r *SnapshotRepository) inventory(ctx context.Context, opening bool) error {
	manifestCount, stateCount := 0, 0
	var bodyBytes uint64
	for dir, kind := range map[string]string{r.states: "state", r.manifests: "manifest", r.bodies: "body", r.staging: "staging"} {
		entries, err := readSnapshotDir(dir, r.snapshotDirLimit(dir), r.closeFile)
		if err != nil {
			return err
		}
		for _, entry := range entries {
			if err := ctx.Err(); err != nil {
				return err
			}
			name := entry.Name()
			info, err := os.Lstat(filepath.Join(dir, name))
			if err != nil {
				return errors.Join(ErrSnapshotRepositoryIO, err)
			}
			if isReparse(info) {
				return errors.Join(ErrSnapshotRepositoryConflict, fmt.Errorf("重解析项 %s", name))
			}
			if strings.HasPrefix(name, ".tmp-") || strings.HasPrefix(name, ".retired-") || strings.HasSuffix(name, ".retired") {
				if !info.Mode().IsRegular() {
					return ErrSnapshotRepositoryConflict
				}
				continue
			}
			if kind == "staging" {
				return ErrSnapshotRepositoryFormat
			}
			if !info.Mode().IsRegular() {
				return ErrSnapshotRepositoryConflict
			}
			switch kind {
			case "manifest":
				if len(name) != 73 || !strings.HasSuffix(name, ".manifest") || !lowerHex(name[:64]) {
					return ErrSnapshotRepositoryFormat
				}
				manifestCount++
				if info.Size() < 46 {
					return ErrSnapshotRepositoryFormat
				}
				if info.Size() > 46+8*1024*1024 {
					return ErrSnapshotRepositoryLimit
				}
			case "state":
				if len(name) != 40 || !strings.HasPrefix(name, "g-") || !strings.HasSuffix(name, ".state") || !lowerHex(name[2:34]) {
					return ErrSnapshotRepositoryFormat
				}
				stateCount++
				if info.Size() < stateSnapshotFileMinBytes || uint64(info.Size()) > r.limits.State.MaxFileBytes {
					return ErrSnapshotRepositoryLimit
				}
			case "body":
				if len(name) != 36 || !strings.HasSuffix(name, ".seg") || !lowerHex(name[:32]) {
					return ErrSnapshotRepositoryConflict
				}
				if info.Size() < bodyHeaderSize || uint64(info.Size()) > r.limits.Body.MaxSegmentBytes {
					return ErrSnapshotRepositoryLimit
				}
				if uint64(info.Size()) > ^uint64(0)-bodyBytes {
					return ErrSnapshotRepositoryLimit
				}
				bodyBytes += uint64(info.Size())
			}
		}
	}
	if manifestCount > r.limits.MaxGenerations || stateCount > r.limits.MaxGenerations || bodyBytes > r.limits.MaxBodyBytes {
		return ErrSnapshotRepositoryLimit
	}
	return nil
}

func lowerHex(s string) bool {
	if s == "" {
		return false
	}
	for _, c := range s {
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return false
		}
	}
	return true
}

func closeSnapshotFile(f *os.File, fns []func(*os.File) error) error {
	if len(fns) > 0 && fns[0] != nil {
		return fns[0](f)
	}
	return f.Close()
}
func snapshotCloseFile(f *os.File, fns []func(*os.File) error) error {
	return snapshotCloseError(closeSnapshotFile(f, fns))
}

func readSnapshotDir(path string, limit int, fns ...func(*os.File) error) (entries []os.DirEntry, retErr error) {
	if limit < 1 {
		return nil, ErrSnapshotRepositoryLimit
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, errors.Join(ErrSnapshotRepositoryIO, err)
	}
	entries, err = f.ReadDir(limit + 1)
	closeErr := closeSnapshotFile(f, fns)
	if len(entries) > limit {
		return nil, errors.Join(ErrSnapshotRepositoryLimit, snapshotCloseError(closeErr))
	}
	if err != nil && err != io.EOF {
		return nil, errors.Join(ErrSnapshotRepositoryIO, err, snapshotCloseError(closeErr))
	}
	if closeErr != nil {
		return nil, snapshotCloseError(closeErr)
	}
	return entries, nil
}
func readSnapshotBounded(path string, limit int64, fns ...func(*os.File) error) (data []byte, retErr error) {
	if limit < 1 {
		return nil, ErrSnapshotRepositoryLimit
	}
	if err := rejectReparsePath(path); err != nil {
		return nil, errors.Join(ErrSnapshotRepositoryConflict, err)
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, errors.Join(ErrSnapshotRepositoryIO, err)
	}
	before, err := f.Stat()
	if err != nil || !before.Mode().IsRegular() || isReparse(before) {
		return nil, errors.Join(ErrSnapshotRepositoryConflict, err, snapshotCloseFile(f, fns))
	}
	if before.Size() > limit {
		return nil, errors.Join(ErrSnapshotRepositoryLimit, snapshotCloseFile(f, fns))
	}
	data, err = io.ReadAll(io.LimitReader(f, limit+1))
	if int64(len(data)) > limit {
		err = errors.Join(err, ErrSnapshotRepositoryLimit)
	}
	after, statErr := f.Stat()
	pathInfo, pathErr := os.Lstat(path)
	if statErr == nil && pathErr == nil && (!os.SameFile(before, after) || !os.SameFile(after, pathInfo)) {
		statErr = ErrSnapshotRepositoryConflict
	}
	closeErr := closeSnapshotFile(f, fns)
	if err != nil || statErr != nil || pathErr != nil || closeErr != nil {
		return nil, errors.Join(ErrSnapshotRepositoryIO, err, statErr, pathErr, snapshotCloseError(closeErr))
	}
	return data, nil
}
func (r *SnapshotRepository) candidates(ctx context.Context) ([]SnapshotCandidate, error) {
	if err := r.inventory(ctx, false); err != nil {
		return nil, err
	}
	entries, err := readSnapshotDir(r.manifests, r.snapshotDirLimit(r.manifests), r.closeFile)
	if err != nil {
		return nil, err
	}
	out := make([]SnapshotCandidate, 0, len(entries))
	for _, e := range entries {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		n := e.Name()
		if strings.HasPrefix(n, ".tmp-") || strings.HasPrefix(n, ".retired-") || strings.HasSuffix(n, ".retired") {
			continue
		}
		if len(n) != 73 || !strings.HasSuffix(n, ".manifest") || !lowerHex(n[:64]) {
			return nil, ErrSnapshotRepositoryFormat
		}
		b, err := readSnapshotBounded(filepath.Join(r.manifests, n), 46+8*1024*1024, r.closeFile)
		if err != nil {
			return nil, err
		}
		m, err := DecodeSnapshotManifest(b)
		if err != nil {
			return nil, errors.Join(ErrSnapshotRepositoryFormat, err)
		}
		key, err := SnapshotLookupKey(m.Scope, m.Index, m.Term, m.ConfState)
		if err != nil || key+".manifest" != n || m.Scope != r.directory.Identity().Scope {
			return nil, errors.Join(ErrSnapshotRepositoryConflict, err)
		}
		out = append(out, SnapshotCandidate{LookupKey: key, Manifest: b})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].LookupKey < out[j].LookupKey })
	return out, nil
}

// InventoryBodies仅描述仓库中实际存在且完整校验通过的canonical正文段。
func (r *SnapshotRepository) InventoryBodies(ctx context.Context) (out []SnapshotBody, retErr error) {
	if r == nil || ctx == nil || r.directory == nil {
		return nil, ErrSnapshotRepositoryArgument
	}
	lease, err := r.directory.AcquireOperation()
	if err != nil {
		return nil, err
	}
	defer func() {
		if retErr != nil && snapshotRepositoryUnknown(retErr) {
			retErr = errors.Join(retErr, lease.Freeze(retErr))
		} else {
			retErr = errors.Join(retErr, lease.Close())
		}
		if retErr != nil {
			out = nil
		}
	}()
	if err = r.inventory(ctx, false); err != nil {
		return nil, err
	}
	entries, err := readSnapshotDir(r.bodies, r.snapshotDirLimit(r.bodies), r.closeFile)
	if err != nil {
		return nil, err
	}
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		name := entry.Name()
		if strings.HasPrefix(name, ".tmp-") || strings.HasPrefix(name, ".retired-") {
			continue
		}
		if len(name) != 36 || !strings.HasSuffix(name, ".seg") || !lowerHex(name[:32]) {
			return nil, ErrSnapshotRepositoryFormat
		}
		var id [16]byte
		raw, _ := hex.DecodeString(name[:32])
		copy(id[:], raw)
		path := filepath.Join(r.bodies, name)
		info, err := os.Lstat(path)
		if err != nil || !info.Mode().IsRegular() || isReparse(info) {
			return nil, errors.Join(ErrSnapshotRepositoryConflict, err)
		}
		f, err := os.Open(path)
		if err != nil {
			return nil, errors.Join(ErrSnapshotRepositoryIO, err)
		}
		before, err := f.Stat()
		if err != nil || !os.SameFile(info, before) || before.Size() < bodyHeaderSize || uint64(before.Size()) > r.limits.Body.MaxSegmentBytes {
			ce := snapshotCloseError(closeSnapshotFile(f, []func(*os.File) error{r.closeFile}))
			return nil, errors.Join(ErrSnapshotRepositoryConflict, err, ce)
		}
		size := uint64(before.Size())
		h := sha256.New()
		buf := make([]byte, 64<<10)
		for off := int64(0); off < before.Size(); {
			if e := ctx.Err(); e != nil {
				return nil, errors.Join(e, snapshotCloseError(closeSnapshotFile(f, []func(*os.File) error{r.closeFile})))
			}
			nwant := len(buf)
			if int64(nwant) > before.Size()-off {
				nwant = int(before.Size() - off)
			}
			n, e := f.ReadAt(buf[:nwant], off)
			if n > 0 {
				_, _ = h.Write(buf[:n])
				if e = snapshotRepositoryProgress(ctx, "body-inventory"); e != nil {
					return nil, errors.Join(e, snapshotCloseError(closeSnapshotFile(f, []func(*os.File) error{r.closeFile})))
				}
			}
			if n != nwant {
				ce := snapshotCloseError(closeSnapshotFile(f, []func(*os.File) error{r.closeFile}))
				return nil, errors.Join(ErrSnapshotRepositoryIO, e, io.ErrUnexpectedEOF, ce)
			}
			off += int64(n)
		}
		var sum [32]byte
		copy(sum[:], h.Sum(nil))
		descriptor := SnapshotBody{SegmentID: id, Size: size, Checksum: sum}
		_, verifyErr := VerifyBodySegment(BodySegmentSource{Reader: snapshotProgressReaderAt{ctx: ctx, file: f, phase: "body-inventory-verify"}, Scope: r.directory.Identity().Scope, Size: size}, r.directory.Identity().Scope, descriptor, nil, r.limits.Body)
		after, statErr := f.Stat()
		pathAfter, pathErr := os.Lstat(path)
		closeErr := closeSnapshotFile(f, []func(*os.File) error{r.closeFile})
		if verifyErr != nil || statErr != nil || pathErr != nil || !os.SameFile(before, after) || !os.SameFile(after, pathAfter) || before.Size() != after.Size() || after.Size() != pathAfter.Size() {
			return nil, errors.Join(verifyErr, statErr, pathErr, ErrSnapshotRepositoryConflict, snapshotCloseError(closeErr))
		}
		if closeErr != nil {
			return nil, snapshotCloseError(closeErr)
		}
		out = append(out, descriptor)
	}
	sort.Slice(out, func(i, j int) bool { return bytes.Compare(out[i].SegmentID[:], out[j].SegmentID[:]) < 0 })
	return out, nil
}

func (r *SnapshotRepository) publish(ctx context.Context, input SnapshotManifest, candidateState, sourceBodyDir string) (result SnapshotManifest, retErr error) {
	if err := ctx.Err(); err != nil {
		return SnapshotManifest{}, err
	}
	r.directory.snapshotMu.Lock()
	defer r.directory.snapshotMu.Unlock()
	lease, err := r.directory.AcquireOperation()
	if err != nil {
		return SnapshotManifest{}, err
	}
	defer func() {
		if retErr != nil && snapshotRepositoryUnknown(retErr) {
			retErr = errors.Join(retErr, lease.Freeze(retErr))
		} else {
			retErr = errors.Join(retErr, lease.Close())
		}
		if retErr != nil {
			result = SnapshotManifest{}
		}
	}()
	m, err := canonicalSnapshotManifest(input)
	if err != nil {
		return SnapshotManifest{}, errors.Join(ErrSnapshotRepositoryFormat, err)
	}
	if m.Scope != r.directory.Identity().Scope || !filepath.IsAbs(candidateState) || !filepath.IsAbs(sourceBodyDir) {
		return SnapshotManifest{}, ErrSnapshotRepositoryArgument
	}
	if err := rejectReparsePath(sourceBodyDir); err != nil {
		return SnapshotManifest{}, errors.Join(ErrSnapshotRepositoryConflict, err)
	}
	key, err := SnapshotLookupKey(m.Scope, m.Index, m.Term, m.ConfState)
	if err != nil {
		return SnapshotManifest{}, err
	}
	if existing, err := r.Lookup(ctx, m.Index, m.Term, m.ConfState); err != nil {
		return SnapshotManifest{}, err
	} else if existing != nil {
		old, _ := EncodeSnapshotManifest(*existing)
		now, _ := EncodeSnapshotManifest(m)
		if !bytes.Equal(old, now) {
			return SnapshotManifest{}, ErrSnapshotRepositoryConflict
		}
		if _, err = r.ReadGeneration(ctx, m); err != nil {
			return SnapshotManifest{}, err
		}
		return m, nil
	}
	stateDst := r.StatePath(m.Generation)
	if _, e := os.Lstat(stateDst); e == nil {
		return SnapshotManifest{}, ErrSnapshotRepositoryConflict
	} else if !errors.Is(e, os.ErrNotExist) {
		return SnapshotManifest{}, errors.Join(ErrSnapshotRepositoryIO, e)
	}
	if err = r.inventory(ctx, false); err != nil {
		return SnapshotManifest{}, err
	}
	if err = r.validateAdditionalGenerationBudget(ctx); err != nil {
		return SnapshotManifest{}, err
	}
	if _, err = snapshotRepositoryBodyBudget(r.limits, m.Bodies); err != nil {
		return SnapshotManifest{}, err
	}
	if err = r.validateAdditionalBodyBudget(ctx, m.Bodies); err != nil {
		return SnapshotManifest{}, err
	}
	rows, check, err := inspectSnapshotState(ctx, candidateState, r.directory.Identity(), r.limits.State)
	if err != nil {
		return SnapshotManifest{}, err
	}
	if check.Size != m.State.Size || check.Checksum != m.State.Checksum || rows.Info.Scope != m.Scope || rows.Info.Meta.AppliedIndex != m.Index || rows.Info.Meta.AppliedTerm != m.Term || rows.Info.Meta.ConfState.Equivalent(m.ConfState) != nil {
		return SnapshotManifest{}, ErrSnapshotRepositoryConflict
	}
	if err := snapshotRowsMatchManifest(rows, m); err != nil {
		return SnapshotManifest{}, err
	}
	if r.checkReceive != nil {
		if err := r.checkReceive(rows.Info); err != nil {
			return SnapshotManifest{}, err
		}
	}
	// 在首次写入前逐段验证完整source，确保后续只发布经校验的内容。
	for _, body := range m.Bodies {
		if err := ctx.Err(); err != nil {
			return SnapshotManifest{}, err
		}
		src := filepath.Join(sourceBodyDir, segmentFilename(body.SegmentID))
		if err := rejectReparsePath(src); err != nil {
			return SnapshotManifest{}, errors.Join(ErrSnapshotRepositoryConflict, err)
		}
		f, e := os.Open(src)
		if e != nil {
			return SnapshotManifest{}, errors.Join(ErrSnapshotRepositoryIO, e)
		}
		fi, e := f.Stat()
		if e != nil || !fi.Mode().IsRegular() || uint64(fi.Size()) != body.Size {
			ce := snapshotCloseError(f.Close())
			return SnapshotManifest{}, errors.Join(ErrSnapshotRepositoryConflict, e, ce)
		}
		pathInfo, e := os.Lstat(src)
		if e != nil || !os.SameFile(fi, pathInfo) {
			return SnapshotManifest{}, errors.Join(ErrSnapshotRepositoryConflict, e, snapshotCloseError(f.Close()))
		}
		_, ve := VerifyBodySegment(BodySegmentSource{Reader: snapshotProgressReaderAt{ctx: ctx, file: f, phase: "body-source-verified"}, Scope: m.Scope, Size: body.Size}, m.Scope, body, refsForSegment(rows.BodyRefs, body.SegmentID), r.limits.Body)
		after, statErr := f.Stat()
		pathAfter, pathErr := os.Lstat(src)
		ce := snapshotCloseError(f.Close())
		if ve != nil || statErr != nil || pathErr != nil || !os.SameFile(fi, after) || !os.SameFile(after, pathAfter) || fi.Size() != after.Size() || ce != nil {
			return SnapshotManifest{}, errors.Join(ve, statErr, pathErr, ErrSnapshotRepositoryConflict, ce)
		}
	}
	for _, body := range m.Bodies {
		dst := r.BodyPath(body.SegmentID)
		if _, e := os.Lstat(dst); e == nil {
			f, er := os.Open(dst)
			if er != nil {
				return SnapshotManifest{}, er
			}
			fi, er := f.Stat()
			if er != nil || !fi.Mode().IsRegular() || uint64(fi.Size()) != body.Size {
				return SnapshotManifest{}, errors.Join(ErrSnapshotRepositoryConflict, er, snapshotCloseError(f.Close()))
			}
			pathBefore, er := os.Lstat(dst)
			if er != nil || !os.SameFile(fi, pathBefore) {
				return SnapshotManifest{}, errors.Join(ErrSnapshotRepositoryConflict, er, snapshotCloseError(f.Close()))
			}
			_, er = VerifyBodySegment(BodySegmentSource{Reader: f, Scope: m.Scope, Size: body.Size}, m.Scope, body, refsForSegment(rows.BodyRefs, body.SegmentID), r.limits.Body)
			after, statErr := f.Stat()
			pathAfter, pathErr := os.Lstat(dst)
			closeErr := snapshotCloseError(f.Close())
			if er != nil || statErr != nil || pathErr != nil || !os.SameFile(fi, after) || !os.SameFile(after, pathAfter) || fi.Size() != after.Size() || closeErr != nil {
				return SnapshotManifest{}, errors.Join(ErrSnapshotRepositoryConflict, er, statErr, pathErr, closeErr)
			}
			continue
		} else if !errors.Is(e, os.ErrNotExist) {
			return SnapshotManifest{}, e
		}
		src := filepath.Join(sourceBodyDir, segmentFilename(body.SegmentID))
		tmp, ce := copyExclusiveTemp(ctx, src, r.bodies, "body-copy", body.Size)
		if ce != nil {
			return SnapshotManifest{}, ce
		}
		if _, ce = PublishDurableFile(ctx, tmp, dst, SnapshotFile{Name: segmentFilename(body.SegmentID), Size: body.Size, Checksum: body.Checksum}, DurableFileLimits{MaxFileBytes: r.limits.Body.MaxSegmentBytes}); ce != nil {
			return SnapshotManifest{}, ce
		}
	}
	if _, err = PublishDurableFile(ctx, candidateState, stateDst, m.State, DurableFileLimits{MaxFileBytes: r.limits.State.MaxFileBytes}); err != nil {
		return SnapshotManifest{}, errors.Join(ErrSnapshotRepositoryIO, err)
	}
	data, err := EncodeSnapshotManifest(m)
	if err != nil {
		return SnapshotManifest{}, err
	}
	manifestPath := filepath.Join(r.manifests, key+".manifest")
	tmp, err := writeExclusiveTemp(ctx, data, r.manifests, "manifest")
	if err != nil {
		return SnapshotManifest{}, err
	}
	if err = snapshotRepositoryProgress(ctx, "manifest-staged"); err != nil {
		return SnapshotManifest{}, err
	}
	if _, err = PublishDurableFile(ctx, tmp, manifestPath, SnapshotFile{Name: key + ".manifest", Size: uint64(len(data)), Checksum: sha256.Sum256(data)}, DefaultDurableFileLimits()); err != nil {
		return SnapshotManifest{}, errors.Join(ErrSnapshotRepositoryIO, err)
	}
	if err := r.inventory(ctx, false); err != nil {
		return SnapshotManifest{}, err
	}
	return m, nil
}

func inspectSnapshotState(ctx context.Context, path string, id Identity, l StateSnapshotFileLimits) (rows StateSnapshotRows, check StateSnapshotFileCheck, retErr error) {
	if !filepath.IsAbs(path) || !validateStateSnapshotFileLimits(l) {
		return rows, check, ErrSnapshotRepositoryArgument
	}
	if err := rejectReparsePath(path); err != nil {
		return rows, check, errors.Join(ErrSnapshotRepositoryConflict, err)
	}
	preInfo, err := os.Lstat(path)
	if err != nil || !preInfo.Mode().IsRegular() || isReparse(preInfo) || preInfo.Size() < stateSnapshotFileMinBytes || uint64(preInfo.Size()) > l.MaxFileBytes {
		return rows, check, errors.Join(ErrSnapshotRepositoryConflict, err)
	}
	var f *os.File
	var before os.FileInfo
	db, e := bbolt.Open(path, 0, &bbolt.Options{Timeout: 2 * time.Second, ReadOnly: true, OpenFile: func(n string, flags int, mode os.FileMode) (*os.File, error) {
		x, er := os.OpenFile(n, flags, mode)
		if x != nil {
			f = x
			before, er = errorsJoinInfo(er, x)
			if er == nil && (!os.SameFile(preInfo, before) || before.Size() != preInfo.Size()) {
				er = ErrSnapshotRepositoryConflict
			}
		}
		return x, er
	}})
	if e != nil {
		if f != nil {
			return rows, check, errors.Join(ErrSnapshotRepositoryIO, ErrSnapshotRepositoryUnknown, e, closePartialSnapshotFile(f))
		}
		return rows, check, errors.Join(ErrSnapshotRepositoryIO, e)
	}
	defer func() {
		if e := db.Close(); e != nil {
			retErr = errors.Join(retErr, snapshotCloseError(e))
		}
		if retErr != nil {
			rows = StateSnapshotRows{}
			check = StateSnapshotFileCheck{}
		}
	}()
	if f == nil || before == nil {
		return rows, check, ErrSnapshotRepositoryUnknown
	}
	pi, e := os.Lstat(path)
	if e != nil || !os.SameFile(before, pi) || !os.SameFile(preInfo, pi) || pi.Size() != preInfo.Size() || !pi.Mode().IsRegular() || isReparse(pi) {
		return rows, check, errors.Join(ErrSnapshotRepositoryConflict, e)
	}
	if pi.Size() < stateSnapshotFileMinBytes || uint64(pi.Size()) > l.MaxFileBytes {
		return rows, check, ErrSnapshotRepositoryLimit
	}
	h := sha256.New()
	buf := make([]byte, stateSnapshotFileReadSize)
	for off := int64(0); off < pi.Size(); {
		if e := ctx.Err(); e != nil {
			return rows, check, e
		}
		nwant := len(buf)
		if int64(nwant) > pi.Size()-off {
			nwant = int(pi.Size() - off)
		}
		n, e := f.ReadAt(buf[:nwant], off)
		if n > 0 {
			_, _ = h.Write(buf[:n])
			if er := snapshotRepositoryProgress(ctx, "state-verified"); er != nil {
				return rows, check, er
			}
		}
		if n != nwant {
			return rows, check, errors.Join(ErrSnapshotRepositoryIO, e, io.ErrUnexpectedEOF)
		}
		off += int64(n)
	}
	store := &StateStore{db: db, identity: id}
	view, e := store.BeginSnapshotRead(l.Read)
	if e != nil {
		return rows, check, errors.Join(ErrSnapshotRepositoryFormat, e)
	}
	rows, e = view.Rows(ctx, l.Rows)
	ce := view.Close()
	if e != nil || ce != nil {
		return rows, check, errors.Join(e, snapshotCloseError(ce))
	}
	var sum [32]byte
	copy(sum[:], h.Sum(nil))
	return rows, StateSnapshotFileCheck{Info: rows.Info, Size: uint64(pi.Size()), Checksum: sum, BodyRefs: rows.BodyRefs, LogicalBytes: rows.LogicalBytes, RowCount: rows.RowCount}, nil
}

func copyExclusiveTemp(ctx context.Context, src, dir, prefix string, expectedSize uint64) (string, error) {
	if err := rejectReparsePath(src); err != nil {
		return "", errors.Join(ErrSnapshotRepositoryConflict, err)
	}
	in, e := os.Open(src)
	if e != nil {
		return "", errors.Join(ErrSnapshotRepositoryIO, e)
	}
	si, e := in.Stat()
	if e != nil || !si.Mode().IsRegular() || si.Size() < 0 || uint64(si.Size()) != expectedSize {
		return "", errors.Join(ErrSnapshotRepositoryConflict, e, snapshotCloseError(in.Close()))
	}
	pathBefore, e := os.Lstat(src)
	if e != nil || !os.SameFile(si, pathBefore) {
		return "", errors.Join(ErrSnapshotRepositoryConflict, e, snapshotCloseError(in.Close()))
	}
	outPath, e := newSnapshotTempPath(dir, prefix)
	if e != nil {
		return "", errors.Join(e, snapshotCloseError(in.Close()))
	}
	out, e := os.OpenFile(outPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if e != nil {
		return "", errors.Join(ErrSnapshotRepositoryIO, e, snapshotCloseError(in.Close()))
	}
	buf := make([]byte, 64<<10)
	var errs error
	var copied uint64
	for {
		if e := ctx.Err(); e != nil {
			errs = errors.Join(errs, e)
			break
		}
		if copied == expectedSize {
			var extra [1]byte
			n, re := in.Read(extra[:])
			if n != 0 || re == nil {
				errs = errors.Join(errs, ErrSnapshotRepositoryConflict)
			} else if re != io.EOF {
				errs = errors.Join(errs, ErrSnapshotRepositoryIO, re)
			}
			break
		}
		want := uint64(len(buf))
		if expectedSize-copied < want {
			want = expectedSize - copied
		}
		n, re := in.Read(buf[:int(want)])
		if n > 0 {
			copied += uint64(n)
			wn, we := out.Write(buf[:n])
			if we != nil {
				errs = errors.Join(errs, we)
				break
			}
			if wn != n || we != nil {
				errs = errors.Join(errs, we, io.ErrShortWrite)
				break
			}
			if e := snapshotRepositoryProgress(ctx, prefix+"-copy"); e != nil {
				errs = errors.Join(errs, e)
				break
			}
		}
		if re == io.EOF {
			if copied != expectedSize {
				errs = errors.Join(errs, ErrSnapshotRepositoryConflict, io.ErrUnexpectedEOF)
			}
			break
		}
		if re != nil {
			errs = errors.Join(errs, re)
			break
		}
		if n == 0 {
			errs = errors.Join(errs, io.ErrNoProgress)
			break
		}
	}
	if errs == nil {
		errs = out.Sync()
	}
	after, statErr := in.Stat()
	pathAfter, pathErr := os.Lstat(src)
	if statErr != nil || pathErr != nil || !os.SameFile(si, after) || !os.SameFile(after, pathAfter) || uint64(after.Size()) != expectedSize {
		errs = errors.Join(errs, ErrSnapshotRepositoryConflict, statErr, pathErr)
	}
	errs = errors.Join(errs, snapshotCloseError(out.Close()), snapshotCloseError(in.Close()))
	if errs != nil {
		return "", errors.Join(ErrSnapshotRepositoryIO, errs)
	}
	return outPath, nil
}

func snapshotCloseError(err error) error {
	if err == nil {
		return nil
	}
	return errors.Join(ErrSnapshotRepositoryIO, ErrSnapshotRepositoryUnknown, err)
}
func snapshotRepositoryUnknown(err error) bool {
	return errors.Is(err, ErrSnapshotRepositoryUnknown) || errors.Is(err, ErrDurableFileUnknown) || errors.Is(err, ErrStateSnapshotFileIO)
}
func newSnapshotTempPath(dir, prefix string) (string, error) {
	var id [16]byte
	if _, e := rand.Read(id[:]); e != nil {
		return "", e
	}
	return filepath.Join(dir, ".tmp-"+prefix+"-"+hex.EncodeToString(id[:])), nil
}
func writeExclusiveTemp(ctx context.Context, data []byte, dir, prefix string) (string, error) {
	p, e := newSnapshotTempPath(dir, prefix)
	if e != nil {
		return "", e
	}
	f, e := os.OpenFile(p, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if e != nil {
		return "", e
	}
	if err := ctx.Err(); err != nil {
		ce := snapshotCloseError(f.Close())
		return "", errors.Join(err, ce)
	}
	n, we := f.Write(data)
	if n != len(data) {
		we = errors.Join(we, io.ErrShortWrite)
	}
	se := f.Sync()
	ce := f.Close()
	if err := errors.Join(we, se, snapshotCloseError(ce)); err != nil {
		return "", errors.Join(ErrSnapshotRepositoryIO, err)
	}
	return p, nil
}

func (r *SnapshotRepository) receive(ctx context.Context, source *SnapshotRepository, m SnapshotManifest) (result SnapshotManifest, retErr error) {
	if source == r {
		return SnapshotManifest{}, ErrSnapshotRepositoryArgument
	}
	lease, err := source.directory.AcquireOperation()
	if err != nil {
		return SnapshotManifest{}, err
	}
	targetLease, err := r.directory.AcquireOperation()
	if err != nil {
		return result, errors.Join(err, lease.Close())
	}
	defer func() {
		if retErr != nil && snapshotRepositoryUnknown(retErr) {
			retErr = errors.Join(retErr, targetLease.Freeze(retErr), lease.Freeze(retErr))
		} else {
			retErr = errors.Join(retErr, targetLease.Close(), lease.Close())
		}
		if retErr != nil {
			result = SnapshotManifest{}
		}
	}()
	gen, err := source.ReadGeneration(ctx, m)
	if err != nil {
		return SnapshotManifest{}, err
	}
	tmp, err := copyExclusiveTemp(ctx, source.StatePath(gen.Manifest.Generation), r.states, "state-transfer", gen.Manifest.State.Size)
	if err != nil {
		return SnapshotManifest{}, err
	}
	return r.Publish(ctx, gen.Manifest, tmp, source.bodies)
}

func snapshotRepositoryBodyBudget(l SnapshotRepositoryLimits, bodies []SnapshotBody) (uint64, error) {
	var total uint64
	for _, body := range bodies {
		if body.Size > ^uint64(0)-total {
			return 0, ErrSnapshotRepositoryLimit
		}
		total += body.Size
	}
	if total > l.MaxBodyBytes {
		return 0, ErrSnapshotRepositoryLimit
	}
	return total, nil
}

// 仓库共享写锁内为本次新增state/manifest预留预算，拒绝必须发生在任何规范文件写入前。
func (r *SnapshotRepository) validateAdditionalGenerationBudget(ctx context.Context) error {
	for _, dir := range []string{r.states, r.manifests} {
		entries, err := readSnapshotDir(dir, r.snapshotDirLimit(dir), r.closeFile)
		if err != nil {
			return err
		}
		// 状态候选在原目录改名，清单则需新建一个目录项，临时文件也占用名额。
		if dir == r.manifests && len(entries) >= r.snapshotDirLimit(dir) {
			return ErrSnapshotRepositoryLimit
		}
		count := 0
		for _, entry := range entries {
			if err := ctx.Err(); err != nil {
				return err
			}
			name := entry.Name()
			if strings.HasPrefix(name, ".tmp-") || strings.HasPrefix(name, ".retired-") || strings.HasSuffix(name, ".retired") {
				continue
			}
			count++
		}
		if count >= r.limits.MaxGenerations {
			return ErrSnapshotRepositoryLimit
		}
	}
	return nil
}

func (r *SnapshotRepository) validateAdditionalBodyBudget(ctx context.Context, bodies []SnapshotBody) error {
	entries, err := readSnapshotDir(r.bodies, r.snapshotDirLimit(r.bodies), r.closeFile)
	if err != nil {
		return err
	}
	var total uint64
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		name := entry.Name()
		if strings.HasPrefix(name, ".tmp-") || strings.HasPrefix(name, ".retired-") {
			continue
		}
		info, err := os.Lstat(filepath.Join(r.bodies, name))
		if err != nil {
			return errors.Join(ErrSnapshotRepositoryIO, err)
		}
		if info.Size() < 0 || uint64(info.Size()) > ^uint64(0)-total {
			return ErrSnapshotRepositoryLimit
		}
		total += uint64(info.Size())
	}
	remaining := r.snapshotDirLimit(r.bodies) - len(entries)
	for _, body := range bodies {
		path := r.BodyPath(body.SegmentID)
		if _, err := os.Lstat(path); err == nil {
			continue
		} else if !errors.Is(err, os.ErrNotExist) {
			return errors.Join(ErrSnapshotRepositoryIO, err)
		}
		if remaining <= 0 || total > r.limits.MaxBodyBytes || body.Size > r.limits.MaxBodyBytes-total {
			return ErrSnapshotRepositoryLimit
		}
		remaining--
		total += body.Size
	}
	return nil
}
