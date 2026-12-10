package node

import (
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/partition"
	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/raftplane"
	"github.com/dong123444/RivetMQ/internal/storage"
	"go.etcd.io/raft/v3/raftpb"
)

// replicaMembershipRouting保存原意图证明确认的pin并集；发布时仍严格按实际配置过滤。
// 对象构造后不可修改，由managedGroup原子发布，不能原地改共享的初始plan。
type replicaMembershipRouting struct {
	plan     queue.ReplicaMembershipPlan
	bindings []partition.PeerBinding
	peers    []raftplane.Peer
}

func (p *replicaMembershipRouting) forConfiguration(conf raftpb.ConfState) (map[uint64]string, []raftplane.Peer, error) {
	if p == nil || storage.ValidateRaftConfState(conf) != nil {
		return nil, nil, partition.ErrPeerRejected
	}
	ids := slices.Clone(conf.Voters)
	for _, members := range [][]uint64{conf.Learners, conf.VotersOutgoing, conf.LearnersNext} {
		ids = append(ids, members...)
	}
	slices.Sort(ids)
	ids = slices.Compact(ids)
	bindings := make(map[uint64]string, len(ids))
	peers := make([]raftplane.Peer, 0, len(ids))
	for _, id := range ids {
		var node string
		for _, binding := range p.bindings {
			if binding.ReplicaID == id {
				if node != "" {
					return nil, nil, partition.ErrPeerRejected
				}
				node = binding.NodeUID
			}
		}
		if node == "" {
			return nil, nil, partition.ErrPeerRejected
		}
		found := false
		for _, peer := range p.peers {
			if peer.NodeUID == node {
				if found {
					return nil, nil, partition.ErrPeerRejected
				}
				peers = append(peers, peer)
				found = true
			}
		}
		if !found {
			return nil, nil, partition.ErrPeerRejected
		}
		bindings[id] = node
	}
	return bindings, peers, nil
}

// replicaMembershipPreparationGate只授予准备和加learner；晋升必须另有目标签名持久追平证明。
type replicaMembershipPreparationGate struct {
	mu      sync.Mutex
	plan    queue.ReplicaMembershipPlan
	scope   logcodec.Scope
	run     [16]byte
	epoch   uint64
	claim   meta.ServiceClaim
	started time.Time
	now     func() time.Time
	current func(meta.ServiceClaim) bool
	closed  bool
}

func (g *replicaMembershipPreparationGate) AdmitReplicaMembership(a partition.ReplicaMembershipAdmission, appendEntry func() error) error {
	if g == nil || appendEntry == nil {
		return partition.ErrPeerRejected
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed || g.now == nil || g.current == nil || g.started.IsZero() {
		return partition.ErrPeerRejected
	}
	age := g.now().Sub(g.started)
	if age < 0 || age >= creationProofTTL || !g.current(g.claim) || a.Plan != g.plan || a.Scope != g.scope || a.RunID != g.run || a.RuntimeEpoch != g.epoch || a.Term == 0 || a.RequiredCatchUpIndex == 0 || (a.Phase != queue.ReplicaMembershipPrepared && a.Phase != queue.ReplicaMembershipLearner) {
		return partition.ErrPeerRejected
	}
	return appendEntry()
}

func (g *replicaMembershipPreparationGate) stop() {
	if g != nil {
		g.mu.Lock()
		g.closed = true
		g.mu.Unlock()
	}
}

func replicaMembershipPlanFromProjection(j metastore.ReplicaJoinView, t metastore.QueueTopology, subject meta.NodeUID) (queue.ReplicaMembershipPlan, error) {
	if j.Validate(t, subject) != nil {
		return queue.ReplicaMembershipPlan{}, partition.ErrPeerRejected
	}
	r := j.Replacement
	p := queue.ReplicaMembershipPlan{OperationID: string(r.ActionID), AttemptID: [16]byte(r.AttemptID), MetaPlanDigest: r.PlanDigest, MetaPosition: r.CommitPosition, GenesisPosition: j.Genesis.Position, OldReplicaID: r.OldReplicaID, NewReplicaID: r.TargetReplicaID}
	for i := 0; i < 3; i++ {
		p.Source[i] = queue.ReplicaMember{NodeUID: string(r.SourceReplicas[i].NodeUID), ReplicaID: r.SourceReplicas[i].ReplicaID}
		p.Target[i] = queue.ReplicaMember{NodeUID: string(r.TargetReplicas[i].NodeUID), ReplicaID: r.TargetReplicas[i].ReplicaID}
		p.GenesisPeers[i] = j.Genesis.Replicas[i].ReplicaID
	}
	p.SourceTarget = queue.ServiceTarget{ClusterUID: string(r.ClusterUID), MetaGroupUID: string(r.MetaGroupUID), QueueUID: r.QueueUID, PartitionUID: r.PartitionUID, OwnerGroupUID: r.OwnerGroupUID, LifecycleEpoch: r.LifecycleEpoch, PlacementEpoch: r.SourcePlacementEpoch}
	p.TargetTarget = p.SourceTarget
	p.TargetTarget.PlacementEpoch = r.TargetPlacementEpoch
	var err error
	p.SourceTarget.PlacementDigest, err = queue.ReplicaPlacementDigest(r.QueueUID, r.PartitionUID, r.OwnerGroupUID, r.SourcePlacementEpoch, "ACTIVE", p.Source[:])
	if err != nil {
		return queue.ReplicaMembershipPlan{}, err
	}
	p.TargetTarget.PlacementDigest, err = queue.ReplicaPlacementDigest(r.QueueUID, r.PartitionUID, r.OwnerGroupUID, r.TargetPlacementEpoch, "ACTIVE", p.Target[:])
	if err != nil {
		return queue.ReplicaMembershipPlan{}, err
	}
	return p, p.Validate()
}

// loadReplicaMembershipPreparation在生命周期跟踪内取新鲜自身来源，准备完整pin并集。
// 不联系全部三个源节点，不以故障旧C在线为准备条件；也不修改正式Meta placement或发布D为成员。
func (r *Runtime) loadReplicaMembershipPreparation(ctx context.Context, action meta.ActionID, group *managedGroup) (queue.ReplicaMembershipPlan, *replicaMembershipPreparationGate, error) {
	if r == nil || ctx == nil || action == "" || group == nil || !r.isGroupOpen(group) {
		return queue.ReplicaMembershipPlan{}, nil, partition.ErrPeerRejected
	}
	done, err := r.beginOperation(ctx)
	if err != nil {
		return queue.ReplicaMembershipPlan{}, nil, err
	}
	defer done()
	ctx, cancel := r.runtimeContext(ctx)
	defer cancel()
	ctx, stop := context.WithTimeout(ctx, creationProofTTL)
	defer stop()
	claim := r.serviceClaim.Load()
	// 内部复制控制不依赖本机公共API的懒登记或凭据安装；当前Claim/角色/Stop由原生同事务核验。
	if claim == nil || claim.Instance.BootID != r.bootID {
		return queue.ReplicaMembershipPlan{}, nil, errors.Join(auth.ErrAuthorityUnavailable, errors.New("成员准备本机当前Claim尚不可用"))
	}
	started := time.Now()
	proof, err := r.readOwnDataProof(ctx, metastore.Query{Kind: metastore.QueryOwnReplicaReplacement, ActionID: action}, randomNonce())
	if err != nil {
		return queue.ReplicaMembershipPlan{}, nil, err
	}
	v := proof.Value
	if v.ReplicaJoin == nil || v.Topology == nil || v.Node == nil || v.Node.UID != claim.Instance.NodeUID || v.ServiceSession == nil || v.ServiceSession.Instance != claim.Instance || v.ServiceSession.PublicKey != claim.PublicKey || v.ServiceSession.ClaimActionID != claim.ActionID || v.ServiceSession.ClaimPosition != claim.Position {
		return queue.ReplicaMembershipPlan{}, nil, errors.Join(auth.ErrAuthorityUnavailable, errors.New("成员准备来源缺少本机当前完整Claim"))
	}
	j := v.ReplicaJoin
	plan, err := replicaMembershipPlanFromProjection(*j, *v.Topology, claim.Instance.NodeUID)
	if err != nil {
		return queue.ReplicaMembershipPlan{}, nil, err
	}
	if plan.OperationID != string(action) || j.Genesis.Scope != group.plan.scope || !slices.Equal(group.plan.identity.InitialPeers, plan.GenesisPeers[:]) {
		return queue.ReplicaMembershipPlan{}, nil, partition.ErrPeerRejected
	}
	local := false
	for _, member := range plan.Source {
		local = local || member.NodeUID == string(r.options.NodeUID) && member.ReplicaID == group.plan.identity.ReplicaID
	}
	if !local {
		return queue.ReplicaMembershipPlan{}, nil, partition.ErrPeerRejected
	}
	nodes := make(map[string]meta.NodeRecord, len(v.Topology.Nodes)+1)
	for _, node := range v.Topology.Nodes {
		nodes[string(node.UID)] = node
	}
	nodes[string(j.Target.UID)] = j.Target
	routing := &replicaMembershipRouting{plan: plan}
	members := slices.Clone(plan.Source[:])
	members = append(members, queue.ReplicaMember{NodeUID: string(j.Target.UID), ReplicaID: plan.NewReplicaID})
	for _, member := range members {
		node, ok := nodes[member.NodeUID]
		if !ok {
			return queue.ReplicaMembershipPlan{}, nil, partition.ErrPeerRejected
		}
		peer, err := r.trustedTopologyPeer(node)
		if err != nil {
			return queue.ReplicaMembershipPlan{}, nil, errors.Join(err, errors.New("成员准备目录pin与固定信任不符"))
		}
		routing.bindings = append(routing.bindings, partition.PeerBinding{NodeUID: member.NodeUID, ReplicaID: member.ReplicaID})
		routing.peers = append(routing.peers, peer)
	}
	if old := group.membershipRouting.Load(); old != nil && old.plan != plan {
		// 新动作必须精确接续旧动作的正式目标放置，且不能复用操作身份。
		// 否则旧pin不可被新的Meta projection覆盖。
		if old.plan.OperationID == plan.OperationID || old.plan.TargetTarget != plan.SourceTarget {
			return queue.ReplicaMembershipPlan{}, nil, partition.ErrNotReady
		}
		_, oldRecord, oldErr := group.runner.ObserveReplicaMembership(ctx, old.plan)
		if oldErr == nil && oldRecord.Phase == queue.ReplicaMembershipSwitched && oldRecord.Floor == plan.SourceTarget {
			// 旧Switched记录仍在本地持久状态中，允许按新原动作刷新pin。
		} else {
			// 其他源可能已把新Prepared复制并应用，覆盖了旧Switched记录。
			// 只接受本机owner观察到的完整新合同及其持久阶段；存储层应用
			// Prepared时已强制旧Floor精确等于新SourceTarget。
			_, currentRecord, currentErr := group.runner.ObserveReplicaMembership(ctx, plan)
			if currentErr != nil || currentRecord.Plan != plan || currentRecord.Phase < queue.ReplicaMembershipPrepared || currentRecord.Validate() != nil {
				return queue.ReplicaMembershipPlan{}, nil, errors.Join(partition.ErrNotReady, oldErr, currentErr)
			}
		}
	}
	status := group.runner.Status()
	gate := &replicaMembershipPreparationGate{plan: plan, scope: group.plan.scope, run: status.RunID, epoch: status.Epoch, claim: *claim, started: started, now: time.Now, current: func(expected meta.ServiceClaim) bool {
		current := r.serviceClaim.Load()
		actual := group.runner.Status()
		return !r.closing.Load() && !r.externalSealed.Load() && current != nil && *current == expected && expected.Instance.BootID == r.bootID && r.isGroupOpen(group) && actual.Enabled && actual.RunID == status.RunID && actual.Epoch == status.Epoch
	}}
	if err := gate.AdmitReplicaMembership(partition.ReplicaMembershipAdmission{Plan: plan, Scope: group.plan.scope, RunID: status.RunID, RuntimeEpoch: status.Epoch, Term: status.Term, RequiredCatchUpIndex: status.Commit, Phase: queue.ReplicaMembershipPrepared}, func() error { return nil }); err != nil {
		return queue.ReplicaMembershipPlan{}, nil, err
	}
	group.membershipRouting.Store(routing)
	r.refreshRoutes()
	return plan, gate, nil
}
