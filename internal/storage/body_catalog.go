package storage

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"slices"
	"sync"

	"github.com/dong123444/RivetMQ/internal/logcodec"
)

var (
	ErrBodyCatalogArgument    = errors.New("正文目录协调参数无效")
	ErrBodyCatalogLimit       = errors.New("正文目录协调容量不足")
	ErrBodyCatalogConflict    = errors.New("正文段身份冲突")
	ErrBodyCatalogUnavailable = errors.New("正文段不可取得")
	ErrBodyCatalogHandle      = errors.New("正文保护句柄无效")
	ErrBodyCatalogHeld        = errors.New("正文保护不能解除")
	ErrBodyCatalogGCBlocked   = errors.New("正文回收协调已阻止")
)

type BodyCatalogLimits struct{ SegmentRecords, Protections, MembersPerProtection, ReferenceEdges int }
type BodyProtectionKind uint8

const (
	BodyRootActiveState BodyProtectionKind = iota + 1
	BodyRootGeneration
	BodyPinBuild
	BodyPinReader
	BodyPinTransfer
	BodyPinCompaction
	BodyPinClose
)

type BodyDeleteOutcome uint8

const (
	BodyDeletePending BodyDeleteOutcome = iota
	BodyDeleteSucceeded
	BodyDeleteFailed
	BodyDeleteUnknown
)

type BodyProtection struct {
	catalog  *BodyCatalog
	sequence uint64
}
type BodySegmentView struct {
	Descriptor                        SnapshotBody
	Active, Sealed, Deleting, Deleted bool
	References                        uint64
	DeleteOutcome                     BodyDeleteOutcome
}
type BodyCatalogStats struct {
	SegmentRecords, Mutable, Sealed, Deleting, Deleted, Protections, ReferenceEdges int
	Rebuilding, Blocked                                                             bool
}
type bodyCatalogSegment struct {
	body                      SnapshotBody
	sealed, deleting, deleted bool
	references                uint64
	deleteSequence            uint64
	outcome                   BodyDeleteOutcome
}
type bodyCatalogProtection struct {
	kind   BodyProtectionKind
	ids    [][16]byte
	frozen bool
}

// BodyCatalog协调一个Scope内的正文段与保护关系。
// 构造后必须通过指针使用，不能复制；其中包含互斥锁及共享映射。
type BodyCatalog struct {
	mu                  sync.Mutex
	scope               logcodec.Scope
	limits              BodyCatalogLimits
	segments            map[[16]byte]*bodyCatalogSegment
	protections         map[uint64]bodyCatalogProtection
	next                uint64
	edges               int
	rebuilding, blocked bool
}

func (c *BodyCatalog) usable() bool { return c != nil && c.segments != nil && c.protections != nil }
func DefaultBodyCatalogLimits() BodyCatalogLimits {
	return BodyCatalogLimits{65536, 4096, 16384, 262144}
}

// NewBodyCatalog创建绑定完整Scope的新内存目录；库存由受信任调用者提供。
func NewBodyCatalog(scope logcodec.Scope, limits BodyCatalogLimits) (*BodyCatalog, error) {
	if err := validateSnapshotScope(scope); err != nil {
		return nil, fmt.Errorf("%w: scope: %v", ErrBodyCatalogArgument, err)
	}
	if limits.SegmentRecords < 1 || limits.SegmentRecords > 65536 || limits.Protections < 1 || limits.Protections > 65536 || limits.MembersPerProtection < 1 || limits.MembersPerProtection > 16384 || limits.ReferenceEdges < 1 || limits.ReferenceEdges > 1048576 {
		return nil, ErrBodyCatalogArgument
	}
	return &BodyCatalog{scope: scope, limits: limits, segments: make(map[[16]byte]*bodyCatalogSegment), protections: make(map[uint64]bodyCatalogProtection), rebuilding: true}, nil
}
func validateCatalogBody(body SnapshotBody) error {
	if body.SegmentID == ([16]byte{}) || body.Size < bodyHeaderSize || body.Size > math.MaxInt64 {
		return ErrBodyCatalogArgument
	}
	return nil
}
func (c *BodyCatalog) RegisterActive(id [16]byte) error {
	if !c.usable() || id == ([16]byte{}) {
		return ErrBodyCatalogArgument
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.segments[id]; ok {
		return ErrBodyCatalogConflict
	}
	if len(c.segments) == c.limits.SegmentRecords {
		return ErrBodyCatalogLimit
	}
	c.segments[id] = &bodyCatalogSegment{body: SnapshotBody{SegmentID: id}}
	return nil
}

// RegisterSealed登记受信任调用者提供的sealed正文描述符。
func (c *BodyCatalog) RegisterSealed(body SnapshotBody) error {
	if !c.usable() {
		return ErrBodyCatalogArgument
	}
	if err := validateCatalogBody(body); err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if old, ok := c.segments[body.SegmentID]; ok {
		if old.sealed && !old.deleting && !old.deleted && old.body == body {
			return nil
		}
		return ErrBodyCatalogConflict
	}
	if len(c.segments) == c.limits.SegmentRecords {
		return ErrBodyCatalogLimit
	}
	c.segments[body.SegmentID] = &bodyCatalogSegment{body: body, sealed: true}
	return nil
}

// Seal登记受信任调用者已验证的描述符，不执行或证明文件Sync。
func (c *BodyCatalog) Seal(body SnapshotBody) error {
	if !c.usable() {
		return ErrBodyCatalogArgument
	}
	if err := validateCatalogBody(body); err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	old, ok := c.segments[body.SegmentID]
	if !ok || old.deleting || old.deleted {
		return ErrBodyCatalogUnavailable
	}
	if old.sealed {
		if old.body == body {
			return nil
		}
		return ErrBodyCatalogConflict
	}
	old.body = body
	old.sealed = true
	return nil
}
func catalogIDCompare(a, b [16]byte) int { return bytes.Compare(a[:], b[:]) }
func catalogContains(ids [][16]byte, id [16]byte) bool {
	_, ok := slices.BinarySearchFunc(ids, id, catalogIDCompare)
	return ok
}
func (c *BodyCatalog) canonicalIDs(input [][16]byte) ([][16]byte, error) {
	if !c.usable() {
		return nil, ErrBodyCatalogArgument
	}
	if len(input) > c.limits.MembersPerProtection {
		return nil, ErrBodyCatalogLimit
	}
	ids := append([][16]byte(nil), input...)
	slices.SortFunc(ids, catalogIDCompare)
	ids = slices.Compact(ids)
	if len(ids) > 0 && ids[0] == ([16]byte{}) {
		return nil, ErrBodyCatalogArgument
	}
	return ids, nil
}
func (c *BodyCatalog) availableLocked(kind BodyProtectionKind, ids [][16]byte) error {
	for _, id := range ids {
		segment, ok := c.segments[id]
		if !ok || segment.deleting || segment.deleted {
			return ErrBodyCatalogUnavailable
		}
		if (kind == BodyRootGeneration || kind == BodyPinClose) && !segment.sealed {
			return ErrBodyCatalogUnavailable
		}
	}
	return nil
}
func (c *BodyCatalog) nextLocked() (uint64, error) {
	if c.next == math.MaxUint64 {
		return 0, ErrBodyCatalogLimit
	}
	c.next++
	return c.next, nil
}
func (c *BodyCatalog) protectLocked(kind BodyProtectionKind, ids [][16]byte) (BodyProtection, error) {
	if kind < BodyRootActiveState || kind > BodyPinClose {
		return BodyProtection{}, ErrBodyCatalogArgument
	}
	if err := c.availableLocked(kind, ids); err != nil {
		return BodyProtection{}, err
	}
	if len(c.protections) == c.limits.Protections || len(ids) > c.limits.ReferenceEdges-c.edges {
		return BodyProtection{}, ErrBodyCatalogLimit
	}
	sequence, err := c.nextLocked()
	if err != nil {
		return BodyProtection{}, err
	}
	for _, id := range ids {
		c.segments[id].references++
	}
	c.edges += len(ids)
	c.protections[sequence] = bodyCatalogProtection{kind: kind, ids: ids}
	return BodyProtection{c, sequence}, nil
}
func (c *BodyCatalog) Protect(kind BodyProtectionKind, input [][16]byte) (BodyProtection, error) {
	ids, err := c.canonicalIDs(input)
	if err != nil {
		return BodyProtection{}, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.protectLocked(kind, ids)
}

// PinAllBuild须由未来接入层在固定读事务的同一barrier中调用。
func (c *BodyCatalog) PinAllBuild() (BodyProtection, error) {
	if !c.usable() {
		return BodyProtection{}, ErrBodyCatalogArgument
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	var all [][16]byte
	for id, segment := range c.segments {
		if segment.deleted {
			continue
		}
		if segment.deleting {
			return BodyProtection{}, ErrBodyCatalogUnavailable
		}
		if len(all) == c.limits.MembersPerProtection {
			return BodyProtection{}, ErrBodyCatalogLimit
		}
		all = append(all, id)
	}
	slices.SortFunc(all, catalogIDCompare)
	return c.protectLocked(BodyPinBuild, all)
}
func (c *BodyCatalog) protectionLocked(h BodyProtection) (bodyCatalogProtection, error) {
	if h.catalog != c || h.sequence == 0 {
		return bodyCatalogProtection{}, ErrBodyCatalogHandle
	}
	p, ok := c.protections[h.sequence]
	if !ok {
		return bodyCatalogProtection{}, ErrBodyCatalogHandle
	}
	return p, nil
}
func (c *BodyCatalog) ReplaceActive(h BodyProtection, input [][16]byte) error {
	ids, err := c.canonicalIDs(input)
	if err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	old, err := c.protectionLocked(h)
	if err != nil {
		return err
	}
	if old.frozen || old.kind != BodyRootActiveState {
		return ErrBodyCatalogHeld
	}
	if err := c.availableLocked(old.kind, ids); err != nil {
		return err
	}
	if len(ids) > c.limits.ReferenceEdges-(c.edges-len(old.ids)) {
		return ErrBodyCatalogLimit
	}
	// 完整预检后先增加新引用，再撤销不再使用的旧引用；临界区内无I/O。
	for _, id := range ids {
		if !catalogContains(old.ids, id) {
			c.segments[id].references++
		}
	}
	for _, id := range old.ids {
		if !catalogContains(ids, id) {
			c.segments[id].references--
		}
	}
	c.edges += len(ids) - len(old.ids)
	old.ids = ids
	c.protections[h.sequence] = old
	return nil
}
func (c *BodyCatalog) HandoffBuild(h BodyProtection, input [][16]byte) (BodyProtection, error) {
	ids, err := c.canonicalIDs(input)
	if err != nil {
		return BodyProtection{}, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	old, err := c.protectionLocked(h)
	if err != nil {
		return BodyProtection{}, err
	}
	if old.frozen || old.kind != BodyPinBuild {
		return BodyProtection{}, ErrBodyCatalogHeld
	}
	if err := c.availableLocked(BodyRootGeneration, ids); err != nil {
		return BodyProtection{}, err
	}
	for _, id := range ids {
		if !catalogContains(old.ids, id) {
			return BodyProtection{}, ErrBodyCatalogUnavailable
		}
	}
	if len(ids) > c.limits.ReferenceEdges-(c.edges-len(old.ids)) {
		return BodyProtection{}, ErrBodyCatalogLimit
	}
	sequence, err := c.nextLocked()
	if err != nil {
		return BodyProtection{}, err
	}
	for _, id := range ids {
		c.segments[id].references++
	}
	for _, id := range old.ids {
		c.segments[id].references--
	}
	delete(c.protections, h.sequence)
	c.protections[sequence] = bodyCatalogProtection{kind: BodyRootGeneration, ids: ids}
	c.edges += len(ids) - len(old.ids)
	return BodyProtection{c, sequence}, nil
}

// Release撤销临时保护；调用者须先停止相关I/O并关闭事务，build还须确认未成为发布锚点。
func (c *BodyCatalog) Release(h BodyProtection) error {
	if !c.usable() {
		return ErrBodyCatalogArgument
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	p, err := c.protectionLocked(h)
	if err != nil {
		return err
	}
	if p.frozen || p.kind == BodyRootGeneration || p.kind == BodyPinClose {
		return ErrBodyCatalogHeld
	}
	for _, id := range p.ids {
		c.segments[id].references--
	}
	c.edges -= len(p.ids)
	delete(c.protections, h.sequence)
	return nil
}

// Freeze保留该保护并永久阻止本Catalog实例的GC；本实例没有解冻入口。
func (c *BodyCatalog) Freeze(h BodyProtection) error {
	if !c.usable() {
		return ErrBodyCatalogArgument
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	p, err := c.protectionLocked(h)
	if err != nil {
		return err
	}
	p.frozen = true
	c.protections[h.sequence] = p
	c.blocked = true
	return nil
}
func (c *BodyCatalog) Members(h BodyProtection) ([][16]byte, error) {
	if !c.usable() {
		return nil, ErrBodyCatalogArgument
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	p, err := c.protectionLocked(h)
	if err != nil {
		return nil, err
	}
	return append([][16]byte(nil), p.ids...), nil
}
func (c *BodyCatalog) View(id [16]byte) (BodySegmentView, error) {
	if !c.usable() {
		return BodySegmentView{}, ErrBodyCatalogArgument
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	s, ok := c.segments[id]
	if !ok {
		return BodySegmentView{}, ErrBodyCatalogUnavailable
	}
	return BodySegmentView{Descriptor: s.body, Active: !s.sealed && !s.deleting && !s.deleted, Sealed: s.sealed && !s.deleting && !s.deleted, Deleting: s.deleting, Deleted: s.deleted, References: s.references, DeleteOutcome: s.outcome}, nil
}
func (c *BodyCatalog) Stats() BodyCatalogStats {
	if !c.usable() {
		return BodyCatalogStats{Rebuilding: true, Blocked: true}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	stats := BodyCatalogStats{SegmentRecords: len(c.segments), Protections: len(c.protections), ReferenceEdges: c.edges, Rebuilding: c.rebuilding, Blocked: c.blocked}
	for _, s := range c.segments {
		switch {
		case s.deleted:
			stats.Deleted++
		case s.deleting:
			stats.Deleting++
		case s.sealed:
			stats.Sealed++
		default:
			stats.Mutable++
		}
	}
	return stats
}
