package storage

import (
	"errors"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"

	"github.com/dong123444/RivetMQ/internal/queue"
	"go.etcd.io/bbolt"
)

var (
	ErrLiveBodyRootsArgument = errors.New("运行正文根参数或实例不一致")
	ErrLiveBodyRootsState    = errors.New("运行正文根已经停用")
)

// CatalogStores只保存原指针；error非nil时caller仍须关闭部分State/Body。
// Catalog 无法证明 Directory 所有权，因此需要在重建后检查引用，且不能据此回收正文。
type CatalogStores struct {
	State   *StateStore
	Body    *BodyStore
	Catalog *BodyCatalog
}
type liveBodyPlan struct{ counts map[[16]byte]uint64 }

// 构造后只使用原指针；applyMu覆盖整个State update，mu只保护短内存操作。
// 固定顺序：applyMu→DB写事务→Body.mu→roots.mu→Catalog.mu；不逆序等待。
type liveBodyRoots struct {
	applyMu        sync.Mutex
	mu             sync.Mutex
	catalog        *BodyCatalog
	state          *StateStore
	body           *BodyStore
	writer, active BodyProtection
	counts         map[[16]byte]uint64
	fault          error
	// 两接缝仅在开始并发前设置，默认保持真实native操作。
	writeHeader func(*os.File, []byte) error
	update      func(*bbolt.DB, func(*bbolt.Tx) error) error
}

// OpenFreshCatalogStores限定空新Run目录；不导入历史段、覆盖文件或自动关闭部分资源。
func OpenFreshCatalogStores(statePath, bodyDir string, id Identity, limits BodyCatalogLimits, hook Hook) (out CatalogStores, err error) {
	if err = id.Validate(); err != nil {
		return out, err
	}
	if !filepath.IsAbs(statePath) || !filepath.IsAbs(bodyDir) {
		return out, ErrLiveBodyRootsArgument
	}
	statePath, bodyDir = filepath.Clean(statePath), filepath.Clean(bodyDir)
	rel, relErr := filepath.Rel(bodyDir, statePath)
	if relErr != nil || rel == "." || (!filepath.IsAbs(rel) && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))) {
		return out, ErrLiveBodyRootsArgument
	}
	if err = rejectReparsePath(statePath); err != nil {
		return out, err
	}
	if err = rejectReparsePath(bodyDir); err != nil {
		return out, err
	}
	out.Catalog, err = NewBodyCatalog(id.Scope, limits)
	if err != nil {
		return out, err
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, out.Catalog.BlockGC())
		}
	}()
	// OpenBody保持安全路径/header检查。可信生产调用者提供独占空新Run。
	out.Body, err = OpenBody(bodyDir, id.Scope.PartitionUID, hook)
	if err != nil {
		return out, err
	}
	entries, readErr := os.ReadDir(bodyDir)
	if readErr != nil {
		return out, &Fault{Code: FaultIO, Path: bodyDir, Cause: readErr}
	}
	if len(entries) != 0 {
		return out, ErrLiveBodyRootsArgument
	}
	out.State, err = openFreshState(statePath, id, hook, true)
	if err != nil {
		return out, err
	}
	r := &liveBodyRoots{catalog: out.Catalog, state: out.State, body: out.Body, counts: make(map[[16]byte]uint64)}
	r.writer, err = out.Catalog.Protect(BodyRootActiveState, nil)
	if err != nil {
		return out, err
	}
	r.active, err = out.Catalog.Protect(BodyRootActiveState, nil)
	if err != nil {
		return out, err
	}
	out.State.liveRoots, out.Body.liveRoots = r, r
	return out, nil
}

func (r *liveBodyRoots) check() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.fault != nil {
		return errors.Join(ErrLiveBodyRootsState, r.fault)
	}
	return nil
}

// 一次冻结并缓存；之后拒绝新的受管副作用，不累计无限错误链。
func (r *liveBodyRoots) freeze(cause error) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.fault != nil {
		return errors.Join(cause, r.fault)
	}
	r.fault = errors.Join(cause, r.catalog.Freeze(r.writer), r.catalog.Freeze(r.active), r.catalog.BlockGC())
	return r.fault
}

// caller已实际创建并写header，尚未写第一条记录；此前写句柄已关闭。
func (r *liveBodyRoots) newWriter(id [16]byte) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.fault != nil {
		return errors.Join(ErrLiveBodyRootsState, r.fault)
	}
	if err := r.catalog.RegisterActive(id); err != nil {
		return err
	}
	return r.catalog.ReplaceActive(r.writer, [][16]byte{id})
}

func liveBodyIDs(counts map[[16]byte]uint64) [][16]byte {
	ids := make([][16]byte, 0, len(counts))
	for id, count := range counts {
		if count != 0 {
			ids = append(ids, id)
		}
	}
	sort.Slice(ids, func(i, j int) bool { return catalogIDCompare(ids[i], ids[j]) < 0 })
	return ids
}

// applyMu保证counts不会由另一State更新改变；DB读取在roots/Catalog锁外。
func (r *liveBodyRoots) prepare(tx *bbolt.Tx, batch queue.MutationBatch, published *BodyRef) (*liveBodyPlan, error) {
	var refs []BodyRef
	if published != nil {
		refs = []BodyRef{*published}
	}
	return r.prepareMany(tx, batch, refs)
}

// 必须在native提交及AfterDBCommit全部成功之后，仍持applyMu时调用。
func (r *liveBodyRoots) finish(plan *liveBodyPlan) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.fault != nil {
		return errors.Join(ErrLiveBodyRootsState, r.fault)
	}
	if plan == nil {
		return nil
	}
	if err := r.catalog.ReplaceActive(r.active, liveBodyIDs(plan.counts)); err != nil {
		return err
	}
	r.counts = plan.counts
	return nil
}

func (s *StateStore) liveUpdate(fn func(*bbolt.Tx) error) error {
	if s.liveRoots == nil {
		return s.db.Update(fn)
	}
	s.liveRoots.mu.Lock()
	update := s.liveRoots.update
	s.liveRoots.mu.Unlock()
	if update != nil {
		return update(s.db, fn)
	}
	return s.db.Update(fn)
}

// caller持Body.mu，测试接缝在首次并发前固定，不在Catalog锁中执行native写。
func (s *BodyStore) writeSegmentHeader(file *os.File, data []byte) error {
	if s.liveRoots != nil && s.liveRoots.writeHeader != nil {
		return s.liveRoots.writeHeader(file, data)
	}
	return writeAll(file, data)
}

// 创建失败仍保留物理文件。Close不明时保留句柄对象和cause，Body.Close不得报成功。
func (s *BodyStore) closeFailedSegment(file *os.File, id [16]byte, cause error) error {
	closeErr := s.bodySealOperations().closeCurrent(file)
	if closeErr != nil {
		s.current, s.segmentID, s.offset = file, id, 0
		s.closeErr = errors.Join(s.closeErr, closeErr)
	}
	return errors.Join(cause, closeErr)
}
