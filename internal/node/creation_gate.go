package node

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metaraft"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/partition"
	"github.com/dong123444/RivetMQ/internal/queue"
)

var ErrCreationProof = errors.New("创建证明尚不可用或已过期")

const creationProofTTL = 5 * time.Second

// creationGate只在证明安装和实际同步append之间持有短锁。
type creationGate struct {
	mu                                           sync.Mutex
	scope                                        logcodec.Scope
	metaGroup                                    meta.MetaGroupUID
	nodeUID                                      meta.NodeUID
	replicaID                                    uint64
	bootID                                       [16]byte
	now                                          func() time.Time
	closed                                       bool
	nonce, runID                                 [16]byte
	epoch                                        uint64
	started                                      time.Time
	pendingRunID                                 [16]byte
	pendingEpoch                                 uint64
	pendingStarted                               time.Time
	valid                                        bool
	lifecycle, revision, readIndex, observedTerm uint64
	digest                                       [32]byte
	viewDigest                                   [32]byte
}

func newCreationGate(scope logcodec.Scope, group meta.MetaGroupUID, node meta.NodeUID, replica uint64, boot [16]byte, now func() time.Time) *creationGate {
	if now == nil {
		now = time.Now
	}
	return &creationGate{scope: scope, metaGroup: group, nodeUID: node, replicaID: replica, bootID: boot, now: now}
}

func (g *creationGate) beginProof(nonce, run [16]byte, epoch uint64, started time.Time) error {
	if g == nil || nonce == ([16]byte{}) || run == ([16]byte{}) || epoch == 0 || started.IsZero() {
		return ErrCreationProof
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed || nonce == g.nonce {
		return ErrCreationProof
	}
	g.nonce, g.pendingRunID, g.pendingEpoch, g.pendingStarted = nonce, run, epoch, started
	// 同一运行世代的刷新不影响已安装证明及其原TTL；换世代立即撤销旧证明。
	if !g.valid || g.runID != run || g.epoch != epoch {
		g.valid = false
	}
	return nil
}

func (g *creationGate) installProof(boot, run [16]byte, epoch uint64, started time.Time, proof metaraft.ReadProof) error {
	if g == nil || boot != g.bootID || proof.RequestID == ([16]byte{}) || proof.ClusterUID != meta.ClusterUID(g.scope.ClusterUID) || proof.MetaGroupUID != g.metaGroup || proof.ReplicaID == 0 || proof.RunID == ([16]byte{}) || proof.ObservedTerm == 0 || proof.ReadIndex == 0 || proof.CommitIndex < proof.ReadIndex || proof.AppliedIndex < proof.ReadIndex || proof.AppliedIndex > proof.CommitIndex || !proof.Value.Found || proof.Value.Topology == nil {
		return ErrCreationProof
	}
	// 完整集合校验及编码均在短锁外进行，锁内只比较已计算的不可变值。
	topology := proof.Value.Topology.Clone()
	if err := g.validateTopology(topology); err != nil {
		return errors.Join(ErrCreationProof, err)
	}
	data, err := json.Marshal(struct {
		Domain     string
		Definition meta.QueueDefinition
		Creation   *meta.CreationRecord
		Receipts   []meta.ReplicaReadiness
	}{"RivetMQ/creation-gate/v2", topology.Definition, topology.Creation, topology.Receipts})
	if err != nil || len(data) > 8<<20 {
		return errors.Join(ErrCreationProof, err)
	}
	digest := sha256.Sum256(data)
	viewData, err := json.Marshal(topology)
	if err != nil || len(viewData) > 8<<20 {
		return errors.Join(ErrCreationProof, err)
	}
	viewDigest := sha256.Sum256(viewData)
	g.mu.Lock()
	defer g.mu.Unlock()
	age := g.now().Sub(started)
	if g.closed || g.nonce != proof.RequestID || g.pendingRunID != run || g.pendingEpoch != epoch || !g.pendingStarted.Equal(started) || age < 0 || age >= creationProofTTL || proof.ReadIndex < g.readIndex || proof.ObservedTerm < g.observedTerm || topology.Definition.Revision < g.revision || (g.revision == topology.Definition.Revision && g.digest != ([32]byte{}) && g.digest != digest) {
		return ErrCreationProof
	}
	if proof.ReadIndex == g.readIndex && g.viewDigest != ([32]byte{}) && g.viewDigest != viewDigest {
		return ErrCreationProof
	}
	g.valid = true
	g.runID, g.epoch, g.started = run, epoch, started
	g.lifecycle, g.revision, g.readIndex, g.observedTerm = topology.Definition.LifecycleEpoch, topology.Definition.Revision, proof.ReadIndex, proof.ObservedTerm
	g.digest = digest
	g.viewDigest = viewDigest
	return nil
}

func (g *creationGate) Admit(admission partition.CreationAdmission, appendEntry func() error) error {
	if g == nil || appendEntry == nil {
		return ErrCreationProof
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	now := g.now()
	age := now.Sub(g.started)
	if g.closed || !g.valid || admission.Scope != g.scope || admission.RunID != g.runID || admission.RuntimeEpoch != g.epoch || admission.LifecycleEpoch != g.lifecycle || now.Before(g.pendingStarted) || age < 0 || age >= creationProofTTL {
		return ErrCreationProof
	}
	return appendEntry()
}

func (g *creationGate) validateTopology(t metastore.QueueTopology) error {
	q := t.Definition
	if err := q.Validate(); err != nil {
		return err
	}
	if q.UID != g.scope.QueueUID || q.Mode != queue.ModeActive || q.LifecycleEpoch != 1 || len(t.Partitions) != len(q.Partitions) || len(t.Partitions) > 1024 || len(t.Nodes) > 64 || t.Creation == nil || t.Creation.Validate() != nil || t.Creation.QueueUID != q.UID || q.Revision <= t.Creation.DefinitionRevision {
		return ErrCreationProof
	}
	nodes := make(map[meta.NodeUID]struct{}, len(t.Nodes))
	for _, n := range t.Nodes {
		if n.Validate() != nil || n.State != meta.NodeActive {
			return ErrCreationProof
		}
		if _, exists := nodes[n.UID]; exists {
			return ErrCreationProof
		}
		nodes[n.UID] = struct{}{}
	}
	receipts := make(map[queue.PartitionUID][]meta.ReplicaReadiness, len(t.Partitions))
	if len(t.Receipts) > 3072 {
		return ErrCreationProof
	}
	for _, r := range t.Receipts {
		if r.Validate() != nil || r.AttemptID != t.Creation.AttemptID {
			return ErrCreationProof
		}
		receipts[r.Scope.PartitionUID] = append(receipts[r.Scope.PartitionUID], r)
	}
	cuts := make(map[queue.PartitionUID]metastore.ReplicaCutoverView, len(t.Cutovers))
	for _, cut := range t.Cutovers {
		id := cut.Intent.PartitionUID
		if _, exists := cuts[id]; exists {
			return ErrCreationProof
		}
		cuts[id] = cut
	}
	neededNodes := make(map[meta.NodeUID]struct{}, len(nodes))
	count, foundLocal := 0, false
	for i, p := range t.Partitions {
		if p.ValidateFor(q) != nil || p.UID != q.Partitions[i] || p.State != meta.PartitionActive {
			return ErrCreationProof
		}
		scope := logcodec.Scope{ClusterUID: g.scope.ClusterUID, QueueUID: q.UID, PartitionUID: p.UID, OwnerGroupUID: p.OwnerGroupUID}
		original := receipts[p.UID]
		genesis, err := meta.DataGenesisFromReadiness(scope, t.Creation.AttemptID, original)
		if err != nil || len(genesis.Replicas) != int(q.RF) {
			return ErrCreationProof
		}
		if cut, changed := cuts[p.UID]; changed {
			if cut.Validate(p, genesis) != nil {
				return ErrCreationProof
			}
			delete(cuts, p.UID)
		} else if p.PlacementEpoch != genesis.PlacementEpoch || !slices.Equal(p.Replicas, genesis.Replicas) {
			return ErrCreationProof
		}
		for _, placement := range p.Replicas {
			if _, exists := nodes[placement.NodeUID]; !exists {
				return ErrCreationProof
			}
			neededNodes[placement.NodeUID] = struct{}{}
			if scope == g.scope && placement.NodeUID == g.nodeUID && placement.ReplicaID == g.replicaID {
				foundLocal = true
			}
			count++
		}
	}
	if !foundLocal || count != len(t.Receipts) || uint32(count) != t.Creation.TargetCount || len(neededNodes) != len(nodes) || len(cuts) != 0 {
		return fmt.Errorf("%w: topology目标集合不完整", ErrCreationProof)
	}
	return nil
}

func (g *creationGate) stop() {
	if g == nil {
		return
	}
	g.mu.Lock()
	g.closed = true
	g.valid = false
	g.mu.Unlock()
}
