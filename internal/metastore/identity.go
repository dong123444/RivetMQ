package metastore

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/dong123444/RivetMQ/internal/meta"
	bolt "go.etcd.io/bbolt"
)

// Peer 是 MetaRaft 初始投票成员及其节点身份绑定。
type Peer struct {
	NodeUID   meta.NodeUID
	ReplicaID uint64
}

// Identity 将 MetaRaft WAL 与群组、本机及初始成员绑定。
type Identity struct {
	FormatVersion         uint16
	ClusterUID            meta.ClusterUID
	MetaGroupUID          meta.MetaGroupUID
	NodeUID               meta.NodeUID
	ReplicaID             uint64
	InitialPeers          []Peer
	DevelopmentSingleNode bool
}

// Point 标识 MetaRaft 持久化链中的故障注入位置。
type Point string

const (
	AfterWALSave     Point = "AFTER_WAL_SAVE"
	AfterWALSync     Point = "AFTER_WAL_SYNC"
	BeforeDBCommit   Point = "BEFORE_DB_COMMIT"
	AfterDBCommit    Point = "AFTER_DB_COMMIT"
	BeforeCompletion Point = "BEFORE_COMPLETION"
	BeforeAdvance    Point = "BEFORE_ADVANCE"
	AfterReadState   Point = "AFTER_READ_STATE"
	BeforeReadQuery  Point = "BEFORE_READ_QUERY"
)

// Hook 在指定故障点执行调用者提供的检查。
type Hook func(Point) error

// FaultCode 是对 MetaRaft 故障的低基数分类。
type FaultCode string

const (
	FaultIO          FaultCode = "IO_FAULT"
	FaultApply       FaultCode = "APPLY_STALLED"
	FaultCorrupt     FaultCode = "CORRUPT"
	FaultStopped     FaultCode = "STOPPED"
	FaultUnsupported FaultCode = "UNSUPPORTED"
	FaultResource    FaultCode = "RESOURCE_LIMIT"
)

// Fault 保留 cause 供 errors.Is/As 使用，但 Error 不暴露路径或命令内容。
type Fault struct {
	Code             FaultCode
	Path             string
	LastTrustedIndex uint64
	Cause            error
}

func (f *Fault) Error() string {
	if f == nil {
		return "MetaRaft故障"
	}
	return "MetaRaft故障: " + string(f.Code)
}

func (f *Fault) Unwrap() error {
	if f == nil {
		return nil
	}
	return f.Cause
}

// Limits 限制 MetaRaft WAL 的恢复资源。
type Limits struct {
	MaxLogEntries    int
	MaxLogBytes      int64
	MaxRecoveryBytes int64
	MaxWALSegments   int
	MaxRuns          int
}

// DefaultLimits 返回 MetaRaft WAL 默认资源门禁。
func DefaultLimits() Limits {
	return Limits{MaxLogEntries: 65536, MaxLogBytes: 64 << 20, MaxRecoveryBytes: 512 << 20, MaxWALSegments: 32, MaxRuns: 1024}
}

// Normalize 填充零值并拒绝无效资源门禁。
func (l Limits) Normalize() (Limits, error) {
	defaults := DefaultLimits()
	values := []*int{&l.MaxLogEntries, &l.MaxWALSegments, &l.MaxRuns}
	defaultValues := []int{defaults.MaxLogEntries, defaults.MaxWALSegments, defaults.MaxRuns}
	for i, value := range values {
		if *value < 0 {
			return Limits{}, errors.New("MetaRaft整数资源限制不能为负数")
		}
		if *value == 0 {
			*value = defaultValues[i]
		}
	}
	byteValues := []*int64{&l.MaxLogBytes, &l.MaxRecoveryBytes}
	defaultByteValues := []int64{defaults.MaxLogBytes, defaults.MaxRecoveryBytes}
	for i, value := range byteValues {
		if *value < 0 {
			return Limits{}, errors.New("MetaRaft字节资源限制不能为负数")
		}
		if *value == 0 {
			*value = defaultByteValues[i]
		}
	}
	return l, nil
}

// Validate 校验 MetaRaft 身份及初始成员绑定。
func (id Identity) Validate() error {
	if id.FormatVersion != 1 {
		return errors.New("MetaRaft identity格式版本必须为1")
	}
	for name, value := range map[string]string{
		"ClusterUID": string(id.ClusterUID), "MetaGroupUID": string(id.MetaGroupUID), "NodeUID": string(id.NodeUID),
	} {
		if err := validateIdentityText(value); err != nil {
			return fmt.Errorf("MetaRaft identity %s无效: %w", name, err)
		}
	}
	if id.ReplicaID == 0 {
		return errors.New("MetaRaft ReplicaID必须非零")
	}
	if len(id.InitialPeers) != 1 && len(id.InitialPeers) != 3 {
		return errors.New("MetaRaft初始成员必须恰为1或3个")
	}
	seenNodes := make(map[meta.NodeUID]struct{}, len(id.InitialPeers))
	localFound := false
	for i, peer := range id.InitialPeers {
		if peer.ReplicaID == 0 || (i > 0 && id.InitialPeers[i-1].ReplicaID >= peer.ReplicaID) {
			return errors.New("MetaRaft初始成员ReplicaID必须非零且严格升序")
		}
		if err := validateIdentityText(string(peer.NodeUID)); err != nil {
			return fmt.Errorf("MetaRaft初始成员NodeUID无效: %w", err)
		}
		if _, exists := seenNodes[peer.NodeUID]; exists {
			return errors.New("MetaRaft初始成员NodeUID不能重复")
		}
		seenNodes[peer.NodeUID] = struct{}{}
		if peer.ReplicaID == id.ReplicaID && peer.NodeUID == id.NodeUID {
			localFound = true
		}
	}
	if !localFound {
		return errors.New("MetaRaft初始成员不包含本机身份配对")
	}
	if len(id.InitialPeers) == 1 && !id.DevelopmentSingleNode {
		return errors.New("RF1 MetaRaft身份必须显式标记开发单节点")
	}
	if len(id.InitialPeers) == 3 && id.DevelopmentSingleNode {
		return errors.New("RF3 MetaRaft身份不能标记开发单节点")
	}
	return nil
}

func validateIdentityText(value string) error {
	if len(value) == 0 || len(value) > 128 || !utf8.ValidString(value) || strings.TrimSpace(value) != value {
		return errors.New("必须是1到128字节的规范UTF-8文本")
	}
	for _, r := range value {
		if unicode.IsControl(r) {
			return errors.New("不能包含控制字符")
		}
	}
	return nil
}

// Clone 深复制身份中的成员列表。
func (id Identity) Clone() Identity {
	id.InitialPeers = append([]Peer(nil), id.InitialPeers...)
	return id
}

// PeerIDs 返回按 ReplicaID 排序的初始成员ID。
func (id Identity) PeerIDs() []uint64 {
	result := make([]uint64, len(id.InitialPeers))
	for i, peer := range id.InitialPeers {
		result[i] = peer.ReplicaID
	}
	return result
}

// Directory 表示当前进程持有独占资格的 Meta 副本根目录。
type Directory struct {
	self       *Directory
	identity   Identity
	root       string
	runID      [16]byte
	runDir     string
	walDir     string
	limits     Limits
	hadHistory bool
	lock       *bolt.DB
	mu         sync.Mutex
	users      uint32
	walActive  bool
	operations uint32
	closed     bool
	poisoned   error
	closeErr   error
}

var directoryRegistry = struct {
	sync.Mutex
	values map[string]*Directory
}{values: make(map[string]*Directory)}

// OpenDirectory 验证目录身份并取得独占运行资格。
func OpenDirectory(root string, identity Identity, limits ...Limits) (*Directory, error) {
	if len(limits) > 1 {
		return nil, errors.New("MetaRaft目录只接受一组资源限制")
	}
	if err := identity.Validate(); err != nil {
		return nil, err
	}
	resourceLimits := DefaultLimits()
	if len(limits) == 1 {
		var err error
		resourceLimits, err = limits[0].Normalize()
		if err != nil {
			return nil, err
		}
	}
	if resourceLimits.MaxRuns < 1 {
		return nil, errors.New("MetaRaft运行目录上限必须至少为1")
	}
	if !filepath.IsAbs(root) {
		return nil, errors.New("MetaRaft根目录必须是绝对路径")
	}
	root = filepath.Clean(root)
	if err := validateNativeRoot(root); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(root, 0o700); err != nil {
		return nil, &Fault{Code: FaultIO, Cause: err}
	}
	if err := validateNativeRoot(root); err != nil {
		return nil, err
	}
	if err := inspectMetaRoot(root); err != nil {
		return nil, err
	}
	lockPath := filepath.Join(root, ".meta-runtime-lock.db")
	lock, err := bolt.Open(lockPath, 0o600, &bolt.Options{Timeout: 2 * time.Second})
	if err != nil {
		return nil, &Fault{Code: FaultIO, Cause: err}
	}
	closeLockOnError := func(openErr error) (*Directory, error) {
		if closeErr := lock.Close(); closeErr != nil {
			return nil, errors.Join(openErr, &Fault{Code: FaultIO, Cause: closeErr})
		}
		return nil, openErr
	}
	if err = validateNativeRoot(root); err != nil {
		return closeLockOnError(err)
	}
	if err = inspectMetaRoot(root); err != nil {
		return closeLockOnError(err)
	}
	for _, name := range []string{"derived", "preserved"} {
		path := filepath.Join(root, name)
		if err = os.Mkdir(path, 0o700); err != nil && !errors.Is(err, fs.ErrExist) {
			return closeLockOnError(&Fault{Code: FaultIO, Cause: err})
		}
	}
	if err = inspectMetaRoot(root); err != nil {
		return closeLockOnError(err)
	}
	derived := filepath.Join(root, "derived")
	preserved := filepath.Join(root, "preserved")
	derivedRuns, err := runDirectoryNames(derived)
	if err != nil {
		return closeLockOnError(err)
	}
	preservedRuns, err := runDirectoryNames(preserved)
	if err != nil {
		return closeLockOnError(err)
	}
	knownRuns := make(map[string]struct{}, len(derivedRuns)+len(preservedRuns))
	for _, name := range derivedRuns {
		knownRuns[name] = struct{}{}
	}
	for _, name := range preservedRuns {
		knownRuns[name] = struct{}{}
	}
	if len(knownRuns) >= resourceLimits.MaxRuns {
		return closeLockOnError(&Fault{Code: FaultResource, Cause: errors.New("MetaRaft运行目录达到上限")})
	}
	if len(knownRuns)+1 >= resourceLimits.MaxRuns-resourceLimits.MaxRuns/5 {
		fmt.Fprintf(os.Stderr, "MetaRaft 运行目录容量预警 runs=%d/%d\n", len(knownRuns)+1, resourceLimits.MaxRuns)
	}
	hadHistory := len(knownRuns) != 0
	var runID [16]byte
	var runDir string
	for attempts := 0; attempts < 4; attempts++ {
		if _, err = rand.Read(runID[:]); err != nil {
			return closeLockOnError(&Fault{Code: FaultIO, Cause: err})
		}
		runName := hex.EncodeToString(runID[:])
		runDir = filepath.Join(derived, runName)
		if err = os.Mkdir(runDir, 0o700); err == nil {
			break
		}
		if !errors.Is(err, fs.ErrExist) {
			return closeLockOnError(&Fault{Code: FaultIO, Cause: err})
		}
	}
	if err != nil {
		return closeLockOnError(&Fault{Code: FaultIO, Cause: err})
	}
	preservedRun := filepath.Join(preserved, hex.EncodeToString(runID[:]))
	if err = os.Mkdir(preservedRun, 0o700); err != nil {
		return closeLockOnError(&Fault{Code: FaultIO, Cause: err})
	}
	directory := &Directory{identity: identity.Clone(), root: root, runID: runID, runDir: runDir,
		walDir: filepath.Join(root, "wal"), limits: resourceLimits, hadHistory: hadHistory, lock: lock}
	directory.self = directory
	directoryRegistry.Lock()
	directoryRegistry.values[filepath.Join(runDir, "state.db")] = directory
	directoryRegistry.Unlock()
	return directory, nil
}

// Identity 返回目录绑定身份的副本。
func (d *Directory) Identity() Identity {
	if d == nil {
		return Identity{}
	}
	return d.identity.Clone()
}

// Root 返回副本根目录。
func (d *Directory) Root() string {
	if d == nil {
		return ""
	}
	return d.root
}

// RunID 返回本次派生运行标识。
func (d *Directory) RunID() [16]byte {
	if d == nil {
		return [16]byte{}
	}
	return d.runID
}

// RunDir 返回本次派生状态目录。
func (d *Directory) RunDir() string {
	if d == nil {
		return ""
	}
	return d.runDir
}

// WALDir 返回权威 MetaRaft WAL 目录。
func (d *Directory) WALDir() string {
	if d == nil {
		return ""
	}
	return d.walDir
}

// Close 在目录资源已退出后释放独占运行资格。
func (d *Directory) Close() error {
	if d == nil {
		return nil
	}
	if d.self != d || d.lock == nil || !filepath.IsAbs(d.root) {
		return errors.New("不能关闭未初始化或复制的MetaRaft目录")
	}
	d.mu.Lock()
	if d.closeErr != nil {
		err := d.closeErr
		d.mu.Unlock()
		return err
	}
	if d.poisoned != nil {
		err := &Fault{Code: FaultIO, Cause: d.poisoned}
		d.mu.Unlock()
		return err
	}
	if d.users != 0 || d.operations != 0 {
		err := fmt.Errorf("MetaRaft目录仍有%d个资源和%d个原生操作", d.users, d.operations)
		d.mu.Unlock()
		return err
	}
	if d.closed {
		d.mu.Unlock()
		return nil
	}
	if err := verifyMetaResourcesClosed(d); err != nil {
		d.poisoned = err
		d.mu.Unlock()
		return &Fault{Code: FaultIO, Cause: err}
	}
	d.closeErr = d.lock.Close()
	if d.closeErr != nil {
		d.poisoned = d.closeErr
		err := &Fault{Code: FaultIO, Cause: d.closeErr}
		d.mu.Unlock()
		return err
	}
	d.closed = true
	d.mu.Unlock()
	directoryRegistry.Lock()
	if directoryRegistry.values[filepath.Join(d.runDir, "state.db")] == d {
		delete(directoryRegistry.values, filepath.Join(d.runDir, "state.db"))
	}
	directoryRegistry.Unlock()
	return nil
}

// retainResource 在目录关闭前登记一个需要真实退出的本地资源。
func (d *Directory) retainResource() error {
	if d == nil {
		return errors.New("MetaRaft目录为空")
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed || d.poisoned != nil {
		return errors.New("MetaRaft目录已关闭或停用")
	}
	d.users++
	return nil
}

func (d *Directory) acquireWAL() error {
	if d == nil || d.self != d || d.lock == nil {
		return errors.New("MetaRaft目录未初始化")
	}
	if err := d.identity.Validate(); err != nil {
		return err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed || d.poisoned != nil {
		return errors.New("MetaRaft目录已关闭或停用")
	}
	if d.walActive {
		return errors.New("MetaRaft目录已有活跃WAL")
	}
	d.walActive = true
	d.users++
	return nil
}

func (d *Directory) releaseWAL() {
	if d == nil {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.walActive {
		d.walActive = false
		if d.users > 0 {
			d.users--
		}
	}
}

func (d *Directory) poisonWAL(err error) {
	if d == nil {
		return
	}
	if err == nil {
		err = errors.New("MetaRaft WAL关闭状态不明")
	}
	d.mu.Lock()
	d.poisoned = errors.Join(d.poisoned, err)
	d.mu.Unlock()
}

// releaseResource 在本地资源真实退出后解除目录占用。
func (d *Directory) releaseResource() {
	if d == nil {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.users > 0 {
		d.users--
	}
}

// poisonResource 保留状态不明资源的目录资格，阻止同进程重开。
func (d *Directory) poisonResource(err error) {
	if d == nil || err == nil {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	d.poisoned = errors.Join(d.poisoned, err)
}

// directoryForState 绑定StateStore到当前持有资格的目录实例。
func directoryForState(path string, identity Identity) (*Directory, error) {
	if !filepath.IsAbs(path) || filepath.Clean(path) != path {
		return nil, errors.New("MetaRaft状态路径必须是规范绝对路径")
	}
	directoryRegistry.Lock()
	defer directoryRegistry.Unlock()
	directory := directoryRegistry.values[path]
	if directory == nil {
		for _, current := range directoryRegistry.values {
			relative, err := filepath.Rel(current.root, path)
			if err == nil && relative != ".." && !strings.HasPrefix(relative, ".."+string(filepath.Separator)) && !filepath.IsAbs(relative) {
				return nil, errors.New("MetaRaft状态路径不属于当前Run")
			}
		}
		return nil, nil
	}
	if !reflect.DeepEqual(directory.Identity(), identity) {
		return nil, errors.New("MetaRaft状态路径与当前目录身份不匹配")
	}
	if err := directory.retainResource(); err != nil {
		return nil, err
	}
	return directory, nil
}

func inspectMetaRoot(root string) error {
	entries, err := os.ReadDir(root)
	if err != nil {
		return &Fault{Code: FaultIO, Cause: err}
	}
	for _, entry := range entries {
		name := entry.Name()
		path := filepath.Join(root, name)
		info, inspectErr := os.Lstat(path)
		if inspectErr != nil || isReparsePoint(info) {
			return errors.Join(inspectErr, errors.New("MetaRaft目录包含不安全对象"))
		}
		switch name {
		case ".meta-runtime-lock.db":
			if !info.Mode().IsRegular() {
				return errors.New("MetaRaft目录锁必须是普通文件")
			}
		case "wal", "derived", "preserved":
			if !info.IsDir() {
				return errors.New("MetaRaft运行目录组件必须是目录")
			}
			if err := inspectMetaSubtree(path, name); err != nil {
				return err
			}
		default:
			return errors.New("MetaRaft根目录包含未知对象")
		}
	}
	return nil
}

func inspectMetaSubtree(path, kind string) error {
	entries, err := os.ReadDir(path)
	if err != nil {
		return &Fault{Code: FaultIO, Cause: err}
	}
	for _, entry := range entries {
		child := filepath.Join(path, entry.Name())
		info, inspectErr := os.Lstat(child)
		if inspectErr != nil || isReparsePoint(info) {
			return errors.Join(inspectErr, errors.New("MetaRaft库存包含不安全对象"))
		}
		switch kind {
		case "wal":
			if !info.Mode().IsRegular() || (!isWALSegmentName(entry.Name()) && entry.Name() != "0.tmp" && entry.Name() != "1.tmp") {
				return errors.New("MetaRaft WAL目录包含未知对象")
			}
		case "derived", "preserved":
			if len(entry.Name()) != 32 || entry.Name() != strings.ToLower(entry.Name()) {
				return errors.New("MetaRaft派生目录RunID无效")
			}
			if _, err := hex.DecodeString(entry.Name()); err != nil || !info.IsDir() {
				return errors.New("MetaRaft派生RunID必须是安全目录")
			}
			if err := inspectMetaRun(child, kind); err != nil {
				return err
			}
		}
	}
	return nil
}

func inspectMetaRun(path, kind string) error {
	entries, err := os.ReadDir(path)
	if err != nil {
		return &Fault{Code: FaultIO, Cause: err}
	}
	for _, entry := range entries {
		child := filepath.Join(path, entry.Name())
		info, inspectErr := os.Lstat(child)
		if inspectErr != nil || isReparsePoint(info) || !info.Mode().IsRegular() {
			return errors.Join(inspectErr, errors.New("MetaRaft运行记录必须是普通文件"))
		}
		if kind == "derived" && entry.Name() != "state.db" {
			return errors.New("MetaRaft派生Run包含未知文件")
		}
		if kind == "preserved" && entry.Name() != "0.tmp" && entry.Name() != "1.tmp" {
			return errors.New("MetaRaft保留Run包含未知文件")
		}
	}
	return nil
}

func runDirectoryNames(path string) ([]string, error) {
	entries, err := os.ReadDir(path)
	if err != nil {
		return nil, &Fault{Code: FaultIO, Cause: err}
	}
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	return names, nil
}

func verifyMetaResourcesClosed(directory *Directory) error {
	for _, child := range []string{directory.walDir, filepath.Join(directory.root, "derived"), filepath.Join(directory.root, "preserved")} {
		if _, err := os.Lstat(child); errors.Is(err, fs.ErrNotExist) {
			continue
		} else if err != nil {
			return err
		}
		if err := verifyNativeClosed(child); err != nil {
			return err
		}
	}
	for _, base := range []string{directory.walDir, filepath.Join(directory.root, "derived"), filepath.Join(directory.root, "preserved")} {
		entries, err := os.ReadDir(base)
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return err
		}
		for _, entry := range entries {
			path := filepath.Join(base, entry.Name())
			info, err := os.Lstat(path)
			if err != nil {
				return err
			}
			if info.IsDir() {
				if err := verifyNativeClosed(path); err != nil {
					return err
				}
				files, err := os.ReadDir(path)
				if err != nil {
					return err
				}
				for _, file := range files {
					if err := verifyNativeClosed(filepath.Join(path, file.Name())); err != nil {
						return err
					}
				}
				continue
			}
			if err := verifyNativeClosed(path); err != nil {
				return err
			}
		}
	}
	return nil
}

func isWALSegmentName(name string) bool {
	if len(name) != 37 || name[16] != '-' || name[33:] != ".wal" || name != strings.ToLower(name) {
		return false
	}
	for i, r := range name {
		if i == 16 || i >= 33 {
			continue
		}
		if !((r >= '0' && r <= '9') || (r >= 'a' && r <= 'f')) {
			return false
		}
	}
	return true
}
