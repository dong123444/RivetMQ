package storage

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"time"

	"github.com/dong123444/RivetMQ/internal/queue"
	"go.etcd.io/bbolt"
)

var (
	ErrStateSnapshotFileArgument = errors.New("快照文件参数无效")
	ErrStateSnapshotFileLimit    = errors.New("快照文件超过预算")
	ErrStateSnapshotFileFormat   = errors.New("快照文件内容无效")
	ErrStateSnapshotFileIO       = errors.New("快照文件 I/O 失败")
	ErrStateSnapshotFileConflict = errors.New("快照文件目标或镜像冲突")
)

const (
	stateSnapshotFileMinBytes = 32 << 10
	stateSnapshotFileMaxBytes = 1 << 30
	stateSnapshotFileReadSize = 64 << 10
)

type StateSnapshotFileLimits struct {
	Read         StateSnapshotReadLimits
	Rows         StateSnapshotRowsLimits
	MaxFileBytes uint64
}

type StateSnapshotFileCheck struct {
	Info         StateSnapshotInfo
	Size         uint64
	Checksum     [32]byte
	BodyRefs     []BodyRef
	LogicalBytes uint64
	RowCount     uint64
}

// 接缝只在调用前配置；测试须执行真实动作后再附加故障。
type stateSnapshotFileOps struct {
	openDB    func(string, os.FileMode, *bbolt.Options) (*bbolt.DB, error)
	syncDB    func(*bbolt.DB) error
	closeDB   func(*bbolt.DB) error
	openFile  func(string, int, os.FileMode) (*os.File, error)
	closeFile func(*os.File) error
	statFile  func(*os.File) (os.FileInfo, error)
	readAt    func(*os.File, []byte, int64) (int, error)
	beginRead func(*StateStore, StateSnapshotReadLimits) (*StateSnapshotRead, error)
	readOps   stateSnapshotReadOps
}

func defaultStateSnapshotFileOps() stateSnapshotFileOps {
	return stateSnapshotFileOps{
		openDB:    bbolt.Open,
		syncDB:    func(db *bbolt.DB) error { return db.Sync() },
		closeDB:   func(db *bbolt.DB) error { return db.Close() },
		openFile:  os.OpenFile,
		closeFile: func(f *os.File) error { return f.Close() },
		statFile:  func(f *os.File) (os.FileInfo, error) { return f.Stat() },
		readAt:    func(f *os.File, p []byte, off int64) (int, error) { return f.ReadAt(p, off) },
		beginRead: func(s *StateStore, l StateSnapshotReadLimits) (*StateSnapshotRead, error) {
			return s.BeginSnapshotRead(l)
		},
	}
}

func DefaultStateSnapshotFileLimits() StateSnapshotFileLimits {
	return StateSnapshotFileLimits{Read: DefaultStateSnapshotReadLimits(), Rows: DefaultStateSnapshotRowsLimits(), MaxFileBytes: 128 << 20}
}

func validateStateSnapshotFileLimits(l StateSnapshotFileLimits) bool {
	return validateStateSnapshotReadLimits(l.Read) && l.Rows.MaxRows >= 1 && l.Rows.MaxRows <= 1<<20 &&
		l.MaxFileBytes >= stateSnapshotFileMinBytes && l.MaxFileBytes <= stateSnapshotFileMaxBytes
}

func stateSnapshotFileError(class error, op string, cause error) error {
	if cause == nil {
		cause = errors.New("条件不满足")
	}
	return errors.Join(class, fmt.Errorf("%s: %w", op, cause))
}

// 不把取消、预算或事务I/O一律改报为格式；混合原因可以带多个独立类别。
func stateSnapshotFileReadError(op string, err error) error {
	if err == nil {
		return nil
	}
	var class error
	if errors.Is(err, ErrStateSnapshotArgument) {
		class = errors.Join(class, ErrStateSnapshotFileArgument)
	}
	if errors.Is(err, ErrStateSnapshotLimit) || errors.Is(err, ErrSnapshotLimit) {
		class = errors.Join(class, ErrStateSnapshotFileLimit)
	}
	if errors.Is(err, ErrStateSnapshotIO) {
		class = errors.Join(class, ErrStateSnapshotFileIO)
	}
	if errors.Is(err, ErrStateSnapshotFormat) || errors.Is(err, ErrSnapshotFormat) || errors.Is(err, ErrStateSnapshotState) {
		class = errors.Join(class, ErrStateSnapshotFileFormat)
	}
	if class == nil && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
		class = ErrStateSnapshotFileIO
	}
	return errors.Join(class, fmt.Errorf("%s: %w", op, err))
}

func cloneStateSnapshotRows(in StateSnapshotRows) StateSnapshotRows {
	out := in
	out.Info = stateSnapshotCloneInfo(in.Info)
	out.BodyRefs = append([]BodyRef(nil), in.BodyRefs...)
	out.Buckets = make([]StateSnapshotBucket, len(in.Buckets))
	for i, b := range in.Buckets {
		out.Buckets[i].Name = b.Name
		if b.Rows != nil {
			out.Buckets[i].Rows = make([]StateSnapshotKV, len(b.Rows))
		}
		for j, r := range b.Rows {
			out.Buckets[i].Rows[j] = StateSnapshotKV{Key: bytes.Clone(r.Key), Value: bytes.Clone(r.Value)}
		}
	}
	return out
}

func stateSnapshotFileRowsEqual(a, b StateSnapshotRows) bool {
	if !reflect.DeepEqual(a.Info, b.Info) || a.LogicalBytes != b.LogicalBytes || a.RowCount != b.RowCount ||
		len(a.BodyRefs) != len(b.BodyRefs) || len(a.Buckets) != len(b.Buckets) {
		return false
	}
	for i := range a.BodyRefs {
		if a.BodyRefs[i] != b.BodyRefs[i] {
			return false
		}
	}
	for i, x := range a.Buckets {
		y := b.Buckets[i]
		if x.Name != y.Name || len(x.Rows) != len(y.Rows) {
			return false
		}
		for j, r := range x.Rows {
			if !bytes.Equal(r.Key, y.Rows[j].Key) || !bytes.Equal(r.Value, y.Rows[j].Value) {
				return false
			}
		}
	}
	return true
}

// 所有尺寸预算先于复制或行解码；唯一字节按固定14桶每行仅计一次。
func validateStateSnapshotFileRows(ctx context.Context, identity Identity, in StateSnapshotRows, l StateSnapshotFileLimits) (StateSnapshotRows, error) {
	if len(in.BodyRefs) > l.Read.MaxReferences || in.RowCount > uint64(l.Rows.MaxRows) || in.LogicalBytes > l.Read.MaxScanBytes {
		return StateSnapshotRows{}, ErrStateSnapshotFileLimit
	}
	nconf := 0
	for _, ids := range [][]uint64{in.Info.Meta.ConfState.Voters, in.Info.Meta.ConfState.Learners, in.Info.Meta.ConfState.VotersOutgoing, in.Info.Meta.ConfState.LearnersNext} {
		if len(ids) > snapshotMaxConfIDs-nconf {
			return StateSnapshotRows{}, ErrStateSnapshotFileLimit
		}
		nconf += len(ids)
	}
	if len(in.Buckets) != len(snapshotRowBuckets) {
		return StateSnapshotRows{}, ErrStateSnapshotFileFormat
	}
	var count, logical uint64
	for i, b := range in.Buckets {
		if b.Name != snapshotRowBuckets[i] {
			return StateSnapshotRows{}, ErrStateSnapshotFileFormat
		}
		if uint64(len(b.Rows)) > uint64(l.Rows.MaxRows)-count {
			return StateSnapshotRows{}, ErrStateSnapshotFileLimit
		}
		if (b.Name == BucketTasks || b.Name == BucketBodyRefs) && len(b.Rows) > l.Read.MaxReferences {
			return StateSnapshotRows{}, ErrStateSnapshotFileLimit
		}
		var previous []byte
		for _, r := range b.Rows {
			if err := ctx.Err(); err != nil {
				return StateSnapshotRows{}, err
			}
			if count >= uint64(l.Rows.MaxRows) {
				return StateSnapshotRows{}, ErrStateSnapshotFileLimit
			}
			if len(r.Key) > bbolt.MaxKeySize || len(r.Key) > l.Read.MaxRowBytes || len(r.Value) > l.Read.MaxRowBytes-len(r.Key) {
				return StateSnapshotRows{}, ErrStateSnapshotFileLimit
			}
			n := uint64(len(r.Key)) + uint64(len(r.Value))
			if n > l.Read.MaxScanBytes-logical {
				return StateSnapshotRows{}, ErrStateSnapshotFileLimit
			}
			logical += n
			count++
			if len(r.Key) == 0 || r.Value == nil || (previous != nil && bytes.Compare(previous, r.Key) >= 0) {
				return StateSnapshotRows{}, ErrStateSnapshotFileFormat
			}
			previous = r.Key
		}
	}
	if count != in.RowCount || logical != in.LogicalBytes {
		return StateSnapshotRows{}, ErrStateSnapshotFileFormat
	}
	meta := in.Info.Meta
	if err := validateMembershipIdentity(meta, identity); err != nil {
		return StateSnapshotRows{}, stateSnapshotFileError(ErrStateSnapshotFileFormat, "预检持久成员合同", err)
	}
	if identity.Join != nil && meta.GenesisPosition.Index != identity.Join.GenesisIndex {
		return StateSnapshotRows{}, ErrStateSnapshotFileFormat
	}
	if in.Info.Scope != identity.Scope || meta.AppliedIndex == 0 || meta.AppliedTerm == 0 ||
		meta.GenesisPosition.Index == 0 || meta.GenesisPosition.Ordinal != 0 || meta.GenesisPosition.Index > meta.AppliedIndex {
		return StateSnapshotRows{}, ErrStateSnapshotFileFormat
	}
	if _, err := canonicalSnapshotConf(meta.ConfState); err != nil {
		return StateSnapshotRows{}, stateSnapshotFileReadError("预检成员配置", err)
	}
	if len(in.Buckets[0].Rows) != 3 {
		return StateSnapshotRows{}, ErrStateSnapshotFileFormat
	}
	seen := map[string]bool{}
	for _, r := range in.Buckets[0].Rows {
		seen[string(r.Key)] = true
		switch {
		case bytes.Equal(r.Key, metaKeyApplied):
			got, err := decodeRow[StateMeta](r.Value)
			if err != nil || !reflect.DeepEqual(got, meta) {
				return StateSnapshotRows{}, stateSnapshotFileError(ErrStateSnapshotFileFormat, "预检applied元数据", err)
			}
		case bytes.Equal(r.Key, metaKeyQueue):
			got, err := decodeRow[queue.QueueState](r.Value)
			if err != nil || got.Validate() != nil || got.QueueUID != identity.Scope.QueueUID ||
				got.PartitionUID != identity.Scope.PartitionUID || got.OwnerGroupUID != identity.Scope.OwnerGroupUID {
				return StateSnapshotRows{}, stateSnapshotFileError(ErrStateSnapshotFileFormat, "预检队列作用域", err)
			}
		case bytes.Equal(r.Key, metaKeyRetention):
			got, err := decodeRow[queue.RetentionState](r.Value)
			if err != nil || got.Validate() != nil || got.OwnerGroupUID != identity.Scope.OwnerGroupUID {
				return StateSnapshotRows{}, stateSnapshotFileError(ErrStateSnapshotFileFormat, "预检保留元数据", err)
			}
		default:
			return StateSnapshotRows{}, ErrStateSnapshotFileFormat
		}
	}
	if !seen[string(metaKeyApplied)] || !seen[string(metaKeyQueue)] || !seen[string(metaKeyRetention)] {
		return StateSnapshotRows{}, ErrStateSnapshotFileFormat
	}
	var tasks, refs, fences, capabilities []StateSnapshotKV
	for _, bucket := range in.Buckets {
		switch bucket.Name {
		case BucketTasks:
			tasks = bucket.Rows
		case BucketBodyRefs:
			refs = bucket.Rows
		case BucketServiceFences:
			fences = bucket.Rows
		case BucketServiceCapabilities:
			capabilities = bucket.Rows
		}
	}
	if _, _, _, err := scanServiceFenceRows(meta, identity.Scope.ClusterUID, func(yield func([]byte, []byte) error) error {
		for _, row := range fences {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := yield(row.Key, row.Value); err != nil {
				return err
			}
		}
		return nil
	}, true); err != nil {
		if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
			return StateSnapshotRows{}, err
		}
		return StateSnapshotRows{}, stateSnapshotFileError(ErrStateSnapshotFileFormat, "预检服务围栏完整性", err)
	}
	capRecords, _, _, capErr := scanServiceCapabilityRows(meta, identity, func(yield func([]byte, []byte) error) error {
		for _, row := range capabilities {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := yield(row.Key, row.Value); err != nil {
				return err
			}
		}
		return nil
	}, true)
	if capErr != nil {
		if ctx.Err() != nil && errors.Is(capErr, ctx.Err()) {
			return StateSnapshotRows{}, capErr
		}
		return StateSnapshotRows{}, stateSnapshotFileError(ErrStateSnapshotFileFormat, "预检服务授权完整性", capErr)
	}
	fenceByNode := make(map[string]queue.ServiceFenceRecord, len(fences))
	for _, row := range fences {
		f, err := decodeRow[queue.ServiceFenceRecord](row.Value)
		if err != nil {
			return StateSnapshotRows{}, stateSnapshotFileError(ErrStateSnapshotFileFormat, "预检授权关联围栏", err)
		}
		fenceByNode[f.Token.NodeUID] = f
	}
	for _, cap := range capRecords {
		f, exists := fenceByNode[cap.Input.Fence.Token.NodeUID]
		if !exists || !capabilityHasConsistentFence(cap, &f) {
			return StateSnapshotRows{}, stateSnapshotFileError(ErrStateSnapshotFileFormat, "预检授权围栏关联", nil)
		}
	}
	if len(tasks) != len(refs) || len(refs) != len(in.BodyRefs) {
		return StateSnapshotRows{}, ErrStateSnapshotFileFormat
	}
	for i, r := range refs {
		if err := ctx.Err(); err != nil {
			return StateSnapshotRows{}, err
		}
		got, err := decodeRow[BodyRef](r.Value)
		key, keyErr := keyEntry(got.EntryID)
		if err != nil || keyErr != nil || !bytes.Equal(tasks[i].Key, r.Key) || !bytes.Equal(key, r.Key) || got != in.BodyRefs[i] ||
			got.EntryID.PartitionUID != identity.Scope.PartitionUID {
			return StateSnapshotRows{}, stateSnapshotFileError(ErrStateSnapshotFileFormat, "预检引用镜像", errors.Join(err, keyErr))
		}
	}
	if err := ctx.Err(); err != nil {
		return StateSnapshotRows{}, err
	}
	return cloneStateSnapshotRows(in), nil
}

// 路径和句柄都须为同一个普通文件，禁止reparse路径。
func stateSnapshotFileGuard(path string, f *os.File, expected os.FileInfo, ops stateSnapshotFileOps) (os.FileInfo, error) {
	if err := rejectReparsePath(path); err != nil {
		return nil, stateSnapshotFileError(ErrStateSnapshotFileConflict, "检查路径守卫", err)
	}
	p, err := os.Lstat(path)
	if err != nil {
		return nil, stateSnapshotFileError(ErrStateSnapshotFileIO, "读取路径身份", err)
	}
	got, err := ops.statFile(f)
	if err != nil {
		return nil, stateSnapshotFileError(ErrStateSnapshotFileIO, "读取文件身份", err)
	}
	if got == nil || p == nil || !got.Mode().IsRegular() || !p.Mode().IsRegular() || isReparse(p) ||
		expected == nil || !os.SameFile(expected, got) || !os.SameFile(got, p) || got.Size() != p.Size() {
		return nil, stateSnapshotFileError(ErrStateSnapshotFileConflict, "路径或文件身份改变", nil)
	}
	return got, nil
}

// WriteStateSnapshotFile只生成独占候选；输入在调用期间不得并发变更。
func WriteStateSnapshotFile(ctx context.Context, path string, identity Identity, rows StateSnapshotRows, l StateSnapshotFileLimits) (StateSnapshotFileCheck, error) {
	return writeStateSnapshotFile(ctx, path, identity, rows, l, defaultStateSnapshotFileOps())
}

func writeStateSnapshotFile(ctx context.Context, path string, identity Identity, rows StateSnapshotRows, l StateSnapshotFileLimits, ops stateSnapshotFileOps) (out StateSnapshotFileCheck, retErr error) {
	if ctx == nil || !filepath.IsAbs(path) || identity.Validate() != nil || !validateStateSnapshotFileLimits(l) ||
		ops.openDB == nil || ops.syncDB == nil || ops.closeDB == nil || ops.openFile == nil || ops.closeFile == nil ||
		ops.statFile == nil || ops.readAt == nil || ops.beginRead == nil {
		return out, ErrStateSnapshotFileArgument
	}
	path = filepath.Clean(path)
	if err := ctx.Err(); err != nil {
		return out, err
	}
	frozen, err := validateStateSnapshotFileRows(ctx, identity, rows, l)
	if err != nil {
		return out, err
	}
	if _, e := os.Lstat(path); e == nil {
		return out, stateSnapshotFileError(ErrStateSnapshotFileConflict, "目标已存在", os.ErrExist)
	} else if !errors.Is(e, os.ErrNotExist) {
		return out, stateSnapshotFileError(ErrStateSnapshotFileIO, "检查目标存在性", e)
	}
	if err := rejectReparsePath(path); err != nil {
		return out, stateSnapshotFileError(ErrStateSnapshotFileArgument, "目标路径不安全", err)
	}

	var files []*os.File
	var dbs []*bbolt.DB
	fileDone := map[*os.File]bool{}
	dbDone := map[*bbolt.DB]bool{}
	var view *StateSnapshotRead
	closeView := func() error {
		if view == nil {
			return nil
		}
		owned := view
		view = nil
		return stateSnapshotFileReadError("关闭完整状态只读事务", owned.Close())
	}
	closeDB := func(db *bbolt.DB) error {
		if db == nil || dbDone[db] {
			return nil
		}
		dbDone[db] = true
		if e := ops.closeDB(db); e != nil {
			return stateSnapshotFileError(ErrStateSnapshotFileIO, "关闭bbolt数据库", e)
		}
		return nil
	}
	closeFile := func(f *os.File) error {
		if f == nil || fileDone[f] {
			return nil
		}
		fileDone[f] = true
		if e := ops.closeFile(f); e != nil && !bodyVerifyOnlyError(e, os.ErrClosed) {
			return stateSnapshotFileError(ErrStateSnapshotFileIO, "关闭自有文件句柄", e)
		}
		return nil
	}
	cleanup := func() error {
		e := closeView()
		for i := len(dbs) - 1; i >= 0; i-- {
			e = errors.Join(e, closeDB(dbs[i]))
		}
		for i := len(files) - 1; i >= 0; i-- {
			e = errors.Join(e, closeFile(files[i]))
		}
		return e
	}
	defer func() {
		retErr = errors.Join(retErr, cleanup())
		if retErr != nil {
			out = StateSnapshotFileCheck{}
		}
	}()

	var original os.FileInfo
	options := func(readOnly bool) *bbolt.Options {
		return &bbolt.Options{Timeout: 2 * time.Second, ReadOnly: readOnly, OpenFile: func(name string, _ int, _ os.FileMode) (*os.File, error) {
			flags, mode := os.O_RDWR|os.O_CREATE|os.O_EXCL, os.FileMode(0o600)
			if readOnly {
				flags, mode = os.O_RDONLY, 0
			}
			f, openErr := ops.openFile(name, flags, mode)
			if f != nil {
				// 先接管，再检查；file+error同样必须补关。
				files = append(files, f)
				info, statErr := ops.statFile(f)
				if statErr != nil {
					openErr = errors.Join(openErr, statErr)
				}
				if info == nil || (info != nil && !info.Mode().IsRegular()) {
					openErr = errors.Join(openErr, ErrStateSnapshotFileConflict)
				}
				if !readOnly && original == nil {
					original = info
				}
				if readOnly && info != nil && (original == nil || !os.SameFile(original, info)) {
					openErr = errors.Join(openErr, ErrStateSnapshotFileConflict)
				}
			}
			return f, openErr
		}}
	}
	rememberDB := func(db *bbolt.DB) {
		if db != nil {
			dbs = append(dbs, db)
		}
	}
	openError := func(op string, e error) error {
		if errors.Is(e, os.ErrExist) || errors.Is(e, ErrStateSnapshotFileConflict) {
			return stateSnapshotFileError(ErrStateSnapshotFileConflict, op, e)
		}
		return stateSnapshotFileError(ErrStateSnapshotFileIO, op, e)
	}
	writeDB, e := ops.openDB(path, 0o600, options(false))
	rememberDB(writeDB)
	if e != nil {
		return out, openError("独占创建候选数据库", e)
	}
	if writeDB == nil || original == nil || len(files) != 1 {
		return out, openError("创建返回资源不完整", nil)
	}
	if _, e := stateSnapshotFileGuard(path, files[0], original, ops); e != nil {
		return out, e
	}
	if e := writeDB.Update(func(tx *bbolt.Tx) error {
		for _, b := range frozen.Buckets {
			if e := ctx.Err(); e != nil {
				return e
			}
			dst, e := tx.CreateBucket([]byte(b.Name))
			if e != nil {
				return e
			}
			dst.FillPercent = 1
			for _, r := range b.Rows {
				if e := ctx.Err(); e != nil {
					return e
				}
				if e := dst.Put(r.Key, r.Value); e != nil {
					return e
				}
			}
		}
		return ctx.Err()
	}); e != nil {
		if errors.Is(e, context.Canceled) || errors.Is(e, context.DeadlineExceeded) {
			return out, e
		}
		return out, stateSnapshotFileError(ErrStateSnapshotFileIO, "一次事务写入原字节", e)
	}
	if e := ctx.Err(); e != nil {
		return out, e
	}
	if e := ops.syncDB(writeDB); e != nil {
		return out, stateSnapshotFileError(ErrStateSnapshotFileIO, "同步候选数据库", e)
	}
	if e := closeDB(writeDB); e != nil {
		return out, e
	}
	if e := closeFile(files[0]); e != nil {
		return out, e
	}
	if e := ctx.Err(); e != nil {
		return out, e
	}

	readDB, e := ops.openDB(path, 0, options(true))
	rememberDB(readDB)
	if e != nil {
		return out, openError("同身份只读重开", e)
	}
	if readDB == nil || len(files) != 2 {
		return out, openError("只读重开资源不完整", nil)
	}
	readFile := files[1]
	before, e := stateSnapshotFileGuard(path, readFile, original, ops)
	if e != nil {
		return out, e
	}
	if before.Size() < stateSnapshotFileMinBytes {
		return out, ErrStateSnapshotFileFormat
	}
	size := uint64(before.Size())
	if size > l.MaxFileBytes {
		return out, ErrStateSnapshotFileLimit
	}
	if e := ctx.Err(); e != nil {
		return out, e
	}
	store := &StateStore{db: readDB, identity: cloneIdentity(identity), snapshotOps: ops.readOps}
	view, e = ops.beginRead(store, l.Read)
	if e != nil {
		return out, stateSnapshotFileReadError("开始候选固定事务", e)
	}
	if view == nil {
		return out, openError("固定事务返回空句柄", nil)
	}
	verified, rowsErr := view.Rows(ctx, l.Rows)
	viewErr := closeView()
	if rowsErr != nil || viewErr != nil {
		return out, errors.Join(stateSnapshotFileReadError("完整回读候选", rowsErr), viewErr)
	}
	if !stateSnapshotFileRowsEqual(verified, frozen) {
		return out, stateSnapshotFileError(ErrStateSnapshotFileConflict, "回读与输入不一致", nil)
	}

	hashBefore, e := stateSnapshotFileGuard(path, readFile, original, ops)
	if e != nil {
		return out, e
	}
	if hashBefore.Size() != before.Size() {
		return out, ErrStateSnapshotFileConflict
	}
	h := sha256.New()
	buffer := make([]byte, stateSnapshotFileReadSize)
	for offset := uint64(0); offset < size; {
		if e := ctx.Err(); e != nil {
			return out, e
		}
		want := uint64(len(buffer))
		if size-offset < want {
			want = size - offset
		}
		n, readErr := ops.readAt(readFile, buffer[:int(want)], int64(offset))
		if n < 0 || n > int(want) {
			return out, stateSnapshotFileError(ErrStateSnapshotFileIO, "摘要读取返回非法长度", errors.Join(readErr, io.ErrNoProgress))
		}
		pureEOF := bodyVerifyOnlyError(readErr, io.EOF)
		pureShort := bodyVerifyOnlyError(readErr, io.ErrUnexpectedEOF)
		if readErr != nil && !pureEOF && !pureShort {
			return out, stateSnapshotFileError(ErrStateSnapshotFileIO, "摘要读取失败", readErr)
		}
		if n != int(want) {
			if pureEOF || pureShort {
				return out, stateSnapshotFileError(ErrStateSnapshotFileFormat, "摘要范围被截短", readErr)
			}
			return out, stateSnapshotFileError(ErrStateSnapshotFileIO, "摘要读取不完整", io.ErrNoProgress)
		}
		if pureShort {
			return out, stateSnapshotFileError(ErrStateSnapshotFileFormat, "摘要读取意外终止", readErr)
		}
		_, _ = h.Write(buffer[:n])
		offset += uint64(n)
	}
	after, e := stateSnapshotFileGuard(path, readFile, original, ops)
	if e != nil {
		return out, e
	}
	if after.Size() != hashBefore.Size() || !os.SameFile(hashBefore, after) {
		return out, ErrStateSnapshotFileConflict
	}
	var checksum [32]byte
	copy(checksum[:], h.Sum(nil))
	if e := cleanup(); e != nil {
		return out, e
	}
	// 所有真实Close结束后才作最后取消检查，不能先交付再清理。
	if e := ctx.Err(); e != nil {
		return out, e
	}
	return StateSnapshotFileCheck{Info: stateSnapshotCloneInfo(verified.Info), Size: size, Checksum: checksum,
		BodyRefs: append([]BodyRef(nil), verified.BodyRefs...), LogicalBytes: verified.LogicalBytes, RowCount: verified.RowCount}, nil
}
