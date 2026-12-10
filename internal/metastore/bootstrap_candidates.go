package metastore

import (
	"errors"

	"github.com/dong123444/RivetMQ/internal/meta"
	bolt "go.etcd.io/bbolt"
)

var ErrBootstrapCandidateUnavailable = errors.New("已提交引导目录候选尚不可用")

// BootstrapCandidate仅供握手候选pin，不能替代端点后的线性读取、当前Claim或业务授权。
// 不包含原操作、凭据、角色清单或一般Meta读能力。
type BootstrapCandidate struct {
	Meta       meta.StateMeta
	Node       meta.NodeRecord
	Attributes meta.NodeDirectoryAttributes
}

type bootstrapCandidateEntry struct {
	node       meta.NodeRecord
	attributes meta.NodeDirectoryAttributes
}
type bootstrapCandidateSnapshot struct {
	applied uint64
	meta    meta.StateMeta
	entries map[meta.NodeUID]bootstrapCandidateEntry
	err     error
}

// buildBootstrapCandidates只在真实提交事务内构造完整有界候选；调用者在commit成功后发布。
func (s *StateStore) buildBootstrapCandidates(tx *bolt.Tx) *bootstrapCandidateSnapshot {
	next := &bootstrapCandidateSnapshot{entries: make(map[meta.NodeUID]bootstrapCandidateEntry)}
	header, err := loadStoreHeader(tx)
	if err != nil {
		next.err = err
		return next
	}
	next.applied = header.AppliedIndex
	logical, err := loadLogicalMeta(tx)
	if err != nil {
		next.err = err
		return next
	}
	next.meta = logical
	if logical == (meta.StateMeta{}) {
		return next
	}
	nodes, _, err := readClusterNodesWithBytes(tx)
	if err != nil {
		next.err = err
		return next
	}
	view := newBoltReadView(tx, s.identity)
	view.meta = logical
	for _, node := range nodes {
		candidate, found, err := readNodeBootstrap(view, node.UID)
		if err != nil {
			next.err = err
			next.entries = nil
			return next
		}
		if found {
			next.entries[node.UID] = bootstrapCandidateEntry{node: candidate.Node.Clone(), attributes: candidate.Attributes}
		}
	}
	return next
}

func (s *StateStore) publishBootstrapCandidates(next *bootstrapCandidateSnapshot) {
	if next == nil {
		return
	}
	for {
		previous := s.bootstrapCandidates.Load()
		if previous != nil && previous.applied >= next.applied {
			return
		}
		if s.bootstrapCandidates.CompareAndSwap(previous, next) {
			return
		}
	}
}

// ReadBootstrapCandidate只读不可变的已提交内存快照，不进入DB、Meta owner或网络。
// 未知节点与候选快照不可用明确区分；读取不产生quorum或任何授权资格。
func (s *StateStore) ReadBootstrapCandidate(uid meta.NodeUID) (BootstrapCandidate, bool, error) {
	if err := (Query{Kind: QueryNodeBootstrap, NodeUID: uid}).Validate(); err != nil {
		return BootstrapCandidate{}, false, err
	}
	if s == nil || s.bootstrapCandidatesClosed.Load() {
		return BootstrapCandidate{}, false, ErrBootstrapCandidateUnavailable
	}
	snapshot := s.bootstrapCandidates.Load()
	if snapshot == nil || snapshot.meta == (meta.StateMeta{}) {
		return BootstrapCandidate{}, false, ErrBootstrapCandidateUnavailable
	}
	if snapshot.err != nil {
		return BootstrapCandidate{}, false, errors.Join(ErrBootstrapCandidateUnavailable, snapshot.err)
	}
	entry, found := snapshot.entries[uid]
	if s.bootstrapCandidatesClosed.Load() {
		return BootstrapCandidate{}, false, ErrBootstrapCandidateUnavailable
	}
	if !found {
		return BootstrapCandidate{}, false, nil
	}
	return BootstrapCandidate{Meta: snapshot.meta, Node: entry.node.Clone(), Attributes: entry.attributes}, true, nil
}
