package node

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/partition"
	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/raftplane"
	"github.com/dong123444/RivetMQ/internal/storage"
	"go.etcd.io/raft/v3/raftpb"
)

// replicaJoinGate只开放经过新鲜原动作证明约束的同步打开，不授予业务权限。
type replicaJoinGate struct {
	plan     queue.ReplicaMembershipPlan
	mu       sync.Mutex
	expected partition.ReplicaJoinAdmission
	claim    meta.ServiceClaim
	started  time.Time
	now      func() time.Time
	current  func(meta.ServiceClaim) bool
	closed   bool
}

func (g *replicaJoinGate) fresh() bool {
	if g.closed || g.now == nil || g.current == nil || g.started.IsZero() || !g.current(g.claim) {
		return false
	}
	age := g.now().Sub(g.started)
	return age >= 0 && age < creationProofTTL
}

func (g *replicaJoinGate) AdmitReplicaJoin(a partition.ReplicaJoinAdmission, open func() error) error {
	if g == nil || open == nil {
		return partition.ErrPeerRejected
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	e := g.expected
	if !g.fresh() || a.Scope != e.Scope || a.ReplicaID != e.ReplicaID || a.Origin != e.Origin || !slices.Equal(a.InitialPeers, e.InitialPeers) || !slices.Equal(a.SourceBindings, e.SourceBindings) {
		return partition.ErrPeerRejected
	}
	if err := open(); err != nil {
		return err
	}
	// 打开期间可能过期或发生封口；调用者负责关闭已创建的owner并join退出。
	if !g.fresh() {
		return partition.ErrPeerRejected
	}
	return nil
}

func (g *replicaJoinGate) stop() {
	if g == nil {
		return
	}
	g.mu.Lock()
	g.closed = true
	g.mu.Unlock()
}

// AdmitReplicaCatchUp把当前出生来源绑定到实际复制Step；它不允许投票、快照或业务操作。
func (g *replicaJoinGate) AdmitReplicaCatchUp(a partition.ReplicaJoinAdmission, peer partition.PeerContext, kind raftpb.MessageType, step func() error) error {
	if g == nil || step == nil || (kind != raftpb.MsgApp && kind != raftpb.MsgHeartbeat) {
		return partition.ErrPeerRejected
	}
	return g.admitSource(a, peer, step)
}

func (g *replicaJoinGate) AdmitReplicaJoinSnapshot(a partition.ReplicaJoinAdmission, peer partition.PeerContext, check func(queue.ReplicaMembershipPlan) error) error {
	if g == nil || check == nil {
		return partition.ErrPeerRejected
	}
	return g.admitSource(a, peer, func() error { return check(g.plan) })
}

func (g *replicaJoinGate) admitSource(a partition.ReplicaJoinAdmission, peer partition.PeerContext, step func() error) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	e := g.expected
	if !g.fresh() || a.Scope != e.Scope || a.ReplicaID != e.ReplicaID || a.Origin != e.Origin || !slices.Equal(a.InitialPeers, e.InitialPeers) || !slices.Equal(a.SourceBindings, e.SourceBindings) || peer.Scope != e.Scope {
		return partition.ErrPeerRejected
	}
	for _, binding := range e.SourceBindings {
		if binding.NodeUID == peer.NodeUID {
			return step()
		}
	}
	return partition.ErrPeerRejected
}

// loadReplicaJoinPlan沿实际签名Session取原动作证明，绑定请求开始时间和当前完整Claim。
// 返回计划尚未发布route，也不改变正式placement或DATA资格。
func (r *Runtime) loadReplicaJoinPlan(ctx context.Context, action meta.ActionID) (partitionPlan, *replicaJoinGate, error) {
	if r == nil || ctx == nil || action == "" {
		return partitionPlan{}, nil, partition.ErrPeerRejected
	}
	done, err := r.beginOperation(ctx)
	if err != nil {
		return partitionPlan{}, nil, err
	}
	defer done()
	ctx, cancel := r.runtimeContext(ctx)
	defer cancel()
	ctx, stop := context.WithTimeout(ctx, creationProofTTL)
	defer stop()
	claim := r.serviceClaim.Load()
	if claim == nil || !r.registered.Load() || !r.authInstalled.Load() {
		return partitionPlan{}, nil, errors.Join(partition.ErrPeerRejected, errors.New("加入计划缺少当前服务登记或认证"))
	}
	started := time.Now()
	proof, err := r.readOwnDataProof(ctx, metastore.Query{Kind: metastore.QueryOwnReplicaReplacement, ActionID: action}, randomNonce())
	if err != nil {
		return partitionPlan{}, nil, err
	}
	v := proof.Value
	if v.ReplicaJoin == nil || v.Topology == nil || v.Node == nil || v.ServiceSession == nil {
		return partitionPlan{}, nil, errors.Join(partition.ErrPeerRejected, errors.New("加入计划证明缺少必要投影"))
	}
	j := v.ReplicaJoin.Clone()
	record := j.Replacement
	if record.ActionID != action || record.TargetNodeUID != claim.Instance.NodeUID || *v.Node != j.Target || j.Validate(*v.Topology, claim.Instance.NodeUID) != nil || v.ServiceSession.Instance != claim.Instance || v.ServiceSession.PublicKey != claim.PublicKey || v.ServiceSession.ClaimActionID != claim.ActionID || v.ServiceSession.ClaimPosition != claim.Position {
		return partitionPlan{}, nil, errors.Join(partition.ErrPeerRejected, errors.New("加入计划来源与本机当前Claim不匹配"))
	}
	id := storage.Identity{FormatVersion: 1, Scope: j.Genesis.Scope, ReplicaID: record.TargetReplicaID, InitialPeers: make([]uint64, len(j.Genesis.Replicas)), Join: &storage.ReplicaJoinOrigin{OperationID: string(action), AttemptID: [16]byte(record.AttemptID), PlanDigest: record.PlanDigest, NodeUID: string(record.TargetNodeUID), SourcePlacementEpoch: record.SourcePlacementEpoch, GenesisIndex: j.Genesis.Position.Index}}
	for i, replica := range j.Genesis.Replicas {
		id.InitialPeers[i] = replica.ReplicaID
	}
	if err := id.Validate(); err != nil {
		return partitionPlan{}, nil, err
	}
	byNode := make(map[meta.NodeUID]meta.NodeRecord, len(v.Topology.Nodes))
	for _, node := range v.Topology.Nodes {
		byNode[node.UID] = node
	}
	plan := partitionPlan{scope: id.Scope, identity: id, bindings: make([]partition.PeerBinding, len(record.SourceReplicas)), peers: make([]raftplane.Peer, len(record.SourceReplicas))}
	plan.joinContract, err = replicaMembershipPlanFromProjection(j, *v.Topology, claim.Instance.NodeUID)
	if err != nil {
		return partitionPlan{}, nil, fmt.Errorf("加入计划的成员合同无效: %w", err)
	}
	plan.joinPeer, err = r.trustedTopologyPeer(j.Target)
	if err != nil {
		return partitionPlan{}, nil, fmt.Errorf("加入目标目录peer不可信: %w", err)
	}
	for i, replica := range record.SourceReplicas {
		node, ok := byNode[replica.NodeUID]
		if !ok {
			return partitionPlan{}, nil, errors.New("加入源缺少当前目录")
		}
		plan.bindings[i] = partition.PeerBinding{NodeUID: string(replica.NodeUID), ReplicaID: replica.ReplicaID}
		plan.peers[i] = raftplane.Peer{NodeUID: string(node.UID), Endpoint: node.Endpoints.Raft, SAN: node.Binding.SAN, Fingerprint: node.Binding.Fingerprint}
	}
	gate := &replicaJoinGate{plan: plan.joinContract, expected: partition.ReplicaJoinAdmission{Scope: id.Scope, ReplicaID: id.ReplicaID, InitialPeers: slices.Clone(id.InitialPeers), SourceBindings: slices.Clone(plan.bindings), Origin: *id.Join}, claim: *claim, started: started, now: time.Now, current: func(expected meta.ServiceClaim) bool {
		current := r.serviceClaim.Load()
		return !r.closing.Load() && !r.externalSealed.Load() && r.registered.Load() && r.authInstalled.Load() && current != nil && *current == expected && expected.Instance.BootID == r.bootID
	}}
	if !gate.fresh() {
		return partitionPlan{}, nil, errors.Join(partition.ErrPeerRejected, errors.New("加入计划Gate已过期或当前Claim变化"))
	}
	return plan, gate, nil
}

func (g *replicaJoinGate) routeFresh() bool {
	if g == nil {
		return false
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.fresh()
}

// refreshBirth只刷新同一个原出生来源，不能以新的Claim或计划覆盖本机身份。
func (g *replicaJoinGate) refreshBirth(next *replicaJoinGate) error {
	if g == nil || next == nil || g == next {
		return partition.ErrPeerRejected
	}
	next.mu.Lock()
	defer next.mu.Unlock()
	g.mu.Lock()
	defer g.mu.Unlock()
	a, b := g.expected, next.expected
	if g.closed || !next.fresh() || next.started.Before(g.started) || g.claim != next.claim || g.plan != next.plan || a.Scope != b.Scope || a.ReplicaID != b.ReplicaID || a.Origin != b.Origin || !slices.Equal(a.InitialPeers, b.InitialPeers) || !slices.Equal(a.SourceBindings, b.SourceBindings) {
		return partition.ErrPeerRejected
	}
	g.started = next.started
	return nil
}
