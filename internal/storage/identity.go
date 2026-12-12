package storage

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/dong123444/RivetMQ/internal/logcodec"
	"go.etcd.io/bbolt"
)

// Identity 标识一个副本所持有的 WAL 元数据。
type Identity struct {
	FormatVersion         uint16
	Scope                 logcodec.Scope
	ReplicaID             uint64
	InitialPeers          []uint64
	DevelopmentSingleNode bool
	Join                  *ReplicaJoinOrigin `json:",omitempty"`
}

// ReplicaJoinOrigin绑定后来副本的出生来源；它不授予传输或业务权限。
type ReplicaJoinOrigin struct {
	OperationID          string
	AttemptID            [16]byte
	PlanDigest           [32]byte
	NodeUID              string
	SourcePlacementEpoch uint64
	GenesisIndex         uint64
}

// Validate 检查格式版本、作用域和初始成员集合。
func (id Identity) Validate() error {
	if id.FormatVersion != 1 {
		return errors.New("identity format version must be 1")
	}
	for name, value := range map[string]string{
		"ClusterUID":    id.Scope.ClusterUID,
		"QueueUID":      string(id.Scope.QueueUID),
		"OwnerGroupUID": string(id.Scope.OwnerGroupUID),
		"PartitionUID":  string(id.Scope.PartitionUID),
	} {
		if len(value) == 0 || len(value) > 128 || !utf8.ValidString(value) {
			return fmt.Errorf("identity %s must be 1-128 bytes of UTF-8", name)
		}
	}
	if id.ReplicaID == 0 {
		return errors.New("identity replica ID must be positive")
	}
	if len(id.InitialPeers) != 1 && len(id.InitialPeers) != 3 {
		return errors.New("identity initial peers must contain one or three members")
	}
	if !sort.SliceIsSorted(id.InitialPeers, func(i, j int) bool { return id.InitialPeers[i] < id.InitialPeers[j] }) {
		return errors.New("identity initial peers must be sorted")
	}
	found := false
	for i, peer := range id.InitialPeers {
		if peer == 0 || (i > 0 && peer == id.InitialPeers[i-1]) {
			return errors.New("identity initial peers must be unique and positive")
		}
		if peer == id.ReplicaID {
			found = true
		}
	}
	if id.Join != nil {
		j := id.Join
		if found || len(id.InitialPeers) != 3 || id.DevelopmentSingleNode || len(j.OperationID) == 0 || len(j.OperationID) > 128 || !utf8.ValidString(j.OperationID) || j.AttemptID == ([16]byte{}) || j.PlanDigest == ([32]byte{}) || len(j.NodeUID) == 0 || len(j.NodeUID) > 128 || !utf8.ValidString(j.NodeUID) || j.SourcePlacementEpoch == 0 || j.SourcePlacementEpoch == ^uint64(0) || j.GenesisIndex == 0 {
			return errors.New("identity replica join origin is invalid")
		}
	} else if !found {
		return errors.New("identity replica ID is not an initial peer")
	}
	if len(id.InitialPeers) == 1 && !id.DevelopmentSingleNode {
		return errors.New("RF1 identity requires explicit development single-node mode")
	}
	if len(id.InitialPeers) == 3 && id.DevelopmentSingleNode {
		return errors.New("RF3 identity cannot use development single-node mode")
	}
	return nil
}

// Point 标识运行链中的故障注入位置。
type Point string

const (
	AfterWALSave     Point = "AFTER_WAL_SAVE"
	AfterWALSync     Point = "AFTER_WAL_SYNC"
	BeforeBodyAppend Point = "BEFORE_BODY_APPEND"
	AfterBodyAppend  Point = "AFTER_BODY_APPEND"
	BeforeDBCommit   Point = "BEFORE_DB_COMMIT"
	AfterDBCommit    Point = "AFTER_DB_COMMIT"
	BeforeCompletion Point = "BEFORE_COMPLETION"
	BeforeAdvance    Point = "BEFORE_ADVANCE"
)

// Hook 在指定故障点执行调用者提供的检查。
type Hook func(Point) error

// FaultCode 是对运行故障的低基数分类。
type FaultCode string

const (
	FaultIO          FaultCode = "IO_FAULT"
	FaultApply       FaultCode = "APPLY_STALLED"
	FaultCorrupt     FaultCode = "CORRUPT"
	FaultStopped     FaultCode = "STOPPED"
	FaultUnsupported FaultCode = "UNSUPPORTED_SNAPSHOT"
)

// Fault 保留内部原因供 errors.Is/As 使用；Error 不输出路径或原因文本。
type Fault struct {
	Code                             FaultCode
	Path                             string
	LastTrustedIndex                 uint64
	ExpectedChecksum, ActualChecksum string
	Cause                            error
}

func (f *Fault) Error() string {
	if f == nil {
		return "storage fault"
	}
	switch f.Code {
	case FaultIO, FaultApply, FaultCorrupt, FaultStopped, FaultUnsupported:
		return "storage fault: " + string(f.Code)
	default:
		return "storage fault"
	}
}

func (f *Fault) Unwrap() error {
	if f == nil {
		return nil
	}
	return f.Cause
}

// Directory 持有副本目录的独占运行锁及本次运行路径。
type Directory struct {
	self     *Directory
	root     string
	identity Identity
	runID    [16]byte
	lock     *bbolt.DB
	mu       sync.Mutex
	// 独立仓库写锁跨多个Repository实例共享；不参与目录Close或资源计数短锁。
	snapshotMu sync.Mutex
	// 只串行化 WAL 前缀枚举、释放和回收，不跨快照内容校验持有。
	walPrefixMu sync.Mutex
	users       uint32
	operations  uint32
	closed      bool
	poisonErr   error
	closeErr    error
}

// OpenDirectory 验证目录内容并取得独占锁，再创建本次运行的派生目录。
func OpenDirectory(root string, identity Identity) (*Directory, error) {
	if err := identity.Validate(); err != nil {
		return nil, err
	}
	if !filepath.IsAbs(root) {
		return nil, errors.New("data directory must be an absolute path")
	}
	root = filepath.Clean(root)
	if err := rejectReparsePath(root); err != nil {
		return nil, err
	}
	if err := ValidateDataFilesystem(root); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(root, 0o700); err != nil {
		return nil, fmt.Errorf("create data directory: %w", err)
	}
	info, err := os.Lstat(root)
	if err != nil {
		return nil, fmt.Errorf("inspect data directory: %w", err)
	}
	if !info.IsDir() || isReparse(info) {
		return nil, errors.New("data directory must be a safe directory")
	}
	if err := checkWALTemp(root); err != nil {
		return nil, err
	}
	if err := validateRootEntries(root); err != nil {
		return nil, err
	}
	if err := validateExistingKnownDirectories(root); err != nil {
		return nil, err
	}
	lock, err := bbolt.Open(filepath.Join(root, ".runtime-lock.db"), 0o600, &bbolt.Options{Timeout: 2 * time.Second})
	if err != nil {
		return nil, fmt.Errorf("acquire runtime directory lock: %w", err)
	}
	closeLockOnError := func(openErr error) (*Directory, error) {
		if closeErr := lock.Close(); closeErr != nil {
			return nil, fmt.Errorf("%v; release runtime directory lock: %w", openErr, closeErr)
		}
		return nil, openErr
	}
	// 锁内再次检查，避免预检后目录内容被替换。
	if err := rejectReparsePath(root); err != nil {
		return closeLockOnError(err)
	}
	info, err = os.Lstat(root)
	if err != nil || !info.IsDir() || isReparse(info) {
		return closeLockOnError(errors.New("data directory must remain a safe directory"))
	}
	if err := checkWALTemp(root); err != nil {
		return closeLockOnError(err)
	}
	if err := validateRootEntries(root); err != nil {
		return closeLockOnError(err)
	}
	if err := validateExistingKnownDirectories(root); err != nil {
		return closeLockOnError(err)
	}
	derived := filepath.Join(root, "derived")
	if err := os.Mkdir(derived, 0o700); err != nil && !errors.Is(err, fs.ErrExist) {
		return closeLockOnError(fmt.Errorf("create derived directory: %w", err))
	}
	if err := validateDerivedDirectory(derived); err != nil {
		return closeLockOnError(err)
	}
	var runID [16]byte
	if _, err := rand.Read(runID[:]); err != nil {
		return closeLockOnError(fmt.Errorf("generate run ID: %w", err))
	}
	runDir := filepath.Join(derived, hex.EncodeToString(runID[:]))
	if err := os.Mkdir(runDir, 0o700); err != nil {
		return closeLockOnError(fmt.Errorf("create run directory: %w", err))
	}
	directory := &Directory{root: root, identity: cloneIdentity(identity), runID: runID, lock: lock}
	directory.self = directory
	return directory, nil
}

func checkWALTemp(root string) error {
	if _, err := os.Lstat(filepath.Join(root, "wal.tmp")); err == nil {
		return errors.New("existing wal.tmp requires operator diagnosis")
	} else if !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("inspect wal.tmp: %w", err)
	}
	return nil
}

func validateExistingKnownDirectories(root string) error {
	walPath := filepath.Join(root, "wal")
	if info, err := os.Lstat(walPath); err == nil {
		if !info.IsDir() || isReparse(info) {
			return errors.New("wal must be a safe directory")
		}
	} else if !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("inspect wal directory: %w", err)
	}
	return validateExistingDerivedDirectory(filepath.Join(root, "derived"))
}

func validateExistingDerivedDirectory(derived string) error {
	info, err := os.Lstat(derived)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("inspect derived directory: %w", err)
	}
	if !info.IsDir() || isReparse(info) {
		return errors.New("derived must be a safe directory")
	}
	return validateDerivedEntries(derived)
}

func validateDerivedDirectory(derived string) error {
	info, err := os.Lstat(derived)
	if err != nil || !info.IsDir() || isReparse(info) {
		return errors.New("derived must be a safe directory")
	}
	return validateDerivedEntries(derived)
}

// Identity 返回身份的深复制，避免调用者修改内部成员列表。
func (d *Directory) Identity() Identity {
	if d == nil {
		return Identity{}
	}
	return cloneIdentity(d.identity)
}

// RunID 返回本次运行的随机标识。
func (d *Directory) RunID() [16]byte {
	if d == nil {
		return [16]byte{}
	}
	return d.runID
}

// RunDir 返回本次运行独有的派生目录。
func (d *Directory) RunDir() string {
	if !d.isInitializedOwner() {
		return ""
	}
	return filepath.Join(d.root, "derived", hex.EncodeToString(d.runID[:]))
}

// WALDir 返回副本 WAL 目录。
func (d *Directory) WALDir() string {
	if !d.isInitializedOwner() {
		return ""
	}
	return filepath.Join(d.root, "wal")
}

// Close 释放独占锁；重复调用返回首次关闭结果。
func (d *Directory) Close() error {
	if d == nil {
		return nil
	}
	if !d.isInitializedOwner() {
		return errors.New("cannot close an uninitialized or copied directory")
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closeErr != nil {
		return d.closeErr
	}
	if d.poisonErr != nil {
		return fmt.Errorf("cannot close poisoned directory: %w", d.poisonErr)
	}
	if d.users != 0 {
		return fmt.Errorf("cannot close directory while %d WAL handle is active", d.users)
	}
	if d.operations != 0 {
		return fmt.Errorf("目录仍有%d个未退出文件操作", d.operations)
	}
	if d.closed {
		return d.closeErr
	}
	if d.lock != nil {
		d.closeErr = d.lock.Close()
	}
	if d.closeErr != nil {
		d.poisonErr = d.closeErr
		return d.closeErr
	}
	d.closed = true
	return d.closeErr
}

func (d *Directory) acquireWAL() error {
	if !d.isInitializedOwner() {
		return errors.New("cannot acquire WAL for an uninitialized or copied directory")
	}
	if err := d.identity.Validate(); err != nil {
		return fmt.Errorf("cannot acquire WAL for an invalid identity: %w", err)
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return errors.New("directory is closed")
	}
	if d.poisonErr != nil {
		return fmt.Errorf("directory is poisoned: %w", d.poisonErr)
	}
	if d.users != 0 {
		return errors.New("directory already has an active WAL handle")
	}
	d.users = 1
	return nil
}

func (d *Directory) releaseWAL() {
	if !d.isInitializedOwner() {
		return
	}
	d.mu.Lock()
	d.users = 0
	d.mu.Unlock()
}

func (d *Directory) poisonWAL(err error) {
	if !d.isInitializedOwner() {
		return
	}
	if err == nil {
		err = errors.New("WAL handle exit state is unknown")
	}
	d.mu.Lock()
	if d.poisonErr == nil {
		d.poisonErr = err
	}
	d.mu.Unlock()
}

func (d *Directory) isInitializedOwner() bool {
	return d != nil && d.self == d && d.lock != nil && filepath.IsAbs(d.root)
}

func cloneIdentity(id Identity) Identity {
	id.InitialPeers = append([]uint64(nil), id.InitialPeers...)
	if id.Join != nil {
		origin := *id.Join
		id.Join = &origin
	}
	return id
}

func validateRootEntries(root string) error {
	entries, err := os.ReadDir(root)
	if err != nil {
		return fmt.Errorf("read data directory: %w", err)
	}
	for _, entry := range entries {
		name := entry.Name()
		if name != ".runtime-lock.db" && name != "wal" && name != "derived" && name != "snapshots" {
			return fmt.Errorf("unknown data directory entry %q", name)
		}
		info, err := os.Lstat(filepath.Join(root, name))
		if err != nil {
			return fmt.Errorf("inspect data directory entry: %w", err)
		}
		if isReparse(info) {
			return fmt.Errorf("data directory entry %q is a reparse point", name)
		}
		if (name == "wal" || name == "derived" || name == "snapshots") && !info.IsDir() {
			return fmt.Errorf("data directory entry %q must be a directory", name)
		}
		if name == ".runtime-lock.db" && !info.Mode().IsRegular() {
			return errors.New("runtime lock entry must be a regular file")
		}
	}
	return nil
}

func validateDerivedEntries(derived string) error {
	entries, err := os.ReadDir(derived)
	if err != nil {
		return fmt.Errorf("read derived directory: %w", err)
	}
	for _, entry := range entries {
		name := entry.Name()
		if len(name) != 32 {
			return fmt.Errorf("unknown derived entry %q", name)
		}
		if _, err := hex.DecodeString(name); err != nil || name != strings.ToLower(name) {
			return fmt.Errorf("invalid derived RunID directory %q", name)
		}
		info, err := os.Lstat(filepath.Join(derived, name))
		if err != nil || !info.IsDir() || isReparse(info) {
			return fmt.Errorf("derived RunID %q must be a safe directory", name)
		}
	}
	return nil
}

func rejectReparsePath(path string) error {
	volume := filepath.VolumeName(path)
	current := volume + string(filepath.Separator)
	rest := filepath.ToSlash(strings.TrimPrefix(path, volume))
	for _, part := range strings.Split(rest, "/") {
		if part == "" {
			continue
		}
		current = filepath.Join(current, part)
		info, err := os.Lstat(current)
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return fmt.Errorf("inspect data path: %w", err)
		}
		if isReparse(info) {
			return errors.New("data path contains a reparse point")
		}
	}
	return nil
}

func isReparse(info os.FileInfo) bool {
	if info.Mode()&os.ModeSymlink != 0 {
		return true
	}
	return isReparsePlatform(info)
}
