package node

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"time"

	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/partition"
	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/raftplane"
)

type replicaObservationAuthority struct {
	plan                     queue.ReplicaMembershipPlan
	target                   raftplane.Peer
	source                   raftplane.Peer
	sourceClaim, targetClaim meta.ServiceClaim
}

// replicaObservationAuthority 在同一线性查询内核对当前两端身份、原意图和目录绑定。
func (r *Runtime) replicaObservationAuthority(ctx context.Context, action meta.ActionID, source meta.NodeUID) (replicaObservationAuthority, error) {
	var a replicaObservationAuthority
	local := r.serviceClaim.Load()
	if local == nil || local.Instance.BootID != r.bootID {
		return a, partition.ErrNotReady
	}
	proof, err := r.readOwnDataProof(ctx, metastore.Query{Kind: metastore.QueryOwnReplicaReplacement, ActionID: action}, randomNonce())
	if err != nil {
		return a, err
	}
	join, t := proof.Value.ReplicaJoin, proof.Value.Topology
	if join == nil || t == nil || join.Replacement.ActionID != action || !slices.Contains(join.CurrentClaims, *local) {
		return a, partition.ErrNotReady
	}
	a.plan, err = replicaMembershipPlanFromProjection(*join, *t, local.Instance.NodeUID)
	if err != nil {
		return a, err
	}
	for _, claim := range join.CurrentClaims {
		if claim.Instance.NodeUID == source {
			a.sourceClaim = claim
		}
		if claim.Instance.NodeUID == join.Target.UID {
			a.targetClaim = claim
		}
	}
	if a.sourceClaim.Validate() != nil || a.targetClaim.Validate() != nil {
		return a, partition.ErrNotReady
	}
	a.target, err = r.trustedTopologyPeer(join.Target)
	if err != nil {
		return a, err
	}
	if source == join.Target.UID {
		a.source = a.target
		return a, nil
	}
	for _, node := range t.Nodes {
		if node.UID == source {
			a.source, err = r.trustedTopologyPeer(node)
			return a, err
		}
	}
	return a, partition.ErrPeerRejected
}

func (r *Runtime) liveReplicaObservation(claim meta.ServiceClaim, g *managedGroup, run [16]byte, epoch uint64) bool {
	current := r.serviceClaim.Load()
	if current == nil || *current != claim || claim.Instance.BootID != r.bootID || r.closing.Load() || r.externalSealed.Load() || !r.isGroupOpen(g) {
		return false
	}
	status := g.runner.Status()
	return status.Enabled && status.RunID == run && status.Epoch == epoch
}

// HandleReplicaCatchUp 只签署本机 owner 在同一次观察中取得的持久数据和已完成的正文重建。
func (r *Runtime) HandleReplicaCatchUp(ctx context.Context, peer raftplane.Peer, q meta.ReplicaCatchUpRequest) (meta.ReplicaCatchUpReport, error) {
	var empty meta.ReplicaCatchUpReport
	if ctx == nil || meta.VerifyReplicaCatchUpRequest(q) != nil || q.Target.Instance.NodeUID != r.options.NodeUID || peer.NodeUID != string(q.Source.Instance.NodeUID) {
		return empty, partition.ErrPeerRejected
	}
	done, err := r.beginOperation(ctx)
	if err != nil {
		return empty, err
	}
	defer done()
	ctx, cancel := r.runtimeContext(ctx)
	defer cancel()
	a, err := r.replicaObservationAuthority(ctx, meta.ActionID(q.Plan.OperationID), q.Source.Instance.NodeUID)
	if err != nil {
		return empty, err
	}
	if q.Plan != a.plan || q.Source != a.sourceClaim || q.Target != a.targetClaim || peer.SAN != a.source.SAN || peer.Endpoint != a.source.Endpoint || peer.Fingerprint != a.source.Fingerprint {
		return empty, partition.ErrPeerRejected
	}
	group := r.groupForQueuePart(q.Plan.SourceTarget.QueueUID, q.Plan.SourceTarget.PartitionUID)
	if group == nil || group.plan.identity.ReplicaID != q.Plan.NewReplicaID {
		return empty, partition.ErrNotReady
	}
	f, record, err := group.runner.ObserveReplicaMembership(ctx, q.Plan)
	if err != nil {
		return empty, err
	}
	if !f.Enabled || f.Scope != group.plan.scope || f.GenesisPosition != q.Plan.GenesisPosition || !r.liveReplicaObservation(q.Target, group, f.RunID, f.RuntimeEpoch) {
		return empty, partition.ErrNotReady
	}
	report := meta.ReplicaCatchUpReport{Reporter: q.Target, RunID: f.RunID, RuntimeEpoch: f.RuntimeEpoch, ReplicaID: f.ReplicaID, AppliedIndex: f.AppliedIndex, CommitIndex: f.CommitIndex, PersistedIndex: f.PersistedIndex, AppliedTerm: f.AppliedTerm, GenesisDigest: f.GenesisDigest, Record: record, Configuration: f.ConfState, RebuildComplete: f.RebuildComplete}
	return r.sessionSigner.SignReplicaCatchUpReport(q, report)
}

// readReplicaCatchUp 通过持久合同和新鲜的两端身份获取指定阶段的签名证明。
func (r *Runtime) readReplicaCatchUp(ctx context.Context, action meta.ActionID, group *managedGroup, phase queue.ReplicaMembershipPhase) (meta.ReplicaCatchUpRequest, meta.ReplicaCatchUpReport, error) {
	var q meta.ReplicaCatchUpRequest
	var report meta.ReplicaCatchUpReport
	if ctx == nil || group == nil || !r.isGroupOpen(group) {
		return q, report, partition.ErrNotReady
	}
	done, err := r.beginOperation(ctx)
	if err != nil {
		return q, report, err
	}
	defer done()
	ctx, cancel := r.runtimeContext(ctx)
	defer cancel()
	ctx, stop := context.WithTimeout(ctx, creationProofTTL)
	defer stop()
	a, err := r.replicaObservationAuthority(ctx, action, r.options.NodeUID)
	if err != nil {
		return q, report, err
	}
	s := group.runner.Status()
	f, record, err := group.runner.ObserveReplicaMembership(ctx, a.plan)
	if err != nil || record.Phase != phase || f.RunID != s.RunID || f.RuntimeEpoch != s.Epoch {
		return q, report, errors.Join(partition.ErrNotReady, err)
	}
	q, err = r.sessionSigner.SignReplicaCatchUpRequest(meta.ReplicaCatchUpRequest{Plan: a.plan, Source: a.sourceClaim, Target: a.targetClaim, Nonce: randomNonce(), Phase: phase, SourceRun: f.RunID, SourceEpoch: f.RuntimeEpoch, SourceTerm: s.Term, MinimumIndex: record.LastPosition().Index})
	if err != nil {
		return q, report, err
	}
	if q.Source == q.Target {
		report, err = r.HandleReplicaCatchUp(ctx, a.source, q)
	} else {
		report, err = r.client.ObserveReplicaCatchUp(ctx, a.target, q)
	}
	if err != nil {
		return q, report, err
	}
	if report.Record != record || !r.liveReplicaObservation(q.Source, group, f.RunID, f.RuntimeEpoch) {
		return q, report, partition.ErrNotReady
	}
	fresh, err := r.replicaObservationAuthority(ctx, action, r.options.NodeUID)
	if err != nil || fresh != a {
		return q, report, errors.Join(partition.ErrPeerRejected, err)
	}
	return q, report, nil
}

type replicaPromotionGate struct {
	r      *Runtime
	group  *managedGroup
	q      meta.ReplicaCatchUpRequest
	report meta.ReplicaCatchUpReport
	start  time.Time
	used   atomic.Bool
}

func (g *replicaPromotionGate) AdmitReplicaMembership(a partition.ReplicaMembershipAdmission, appendEntry func() error) error {
	if g == nil || appendEntry == nil || time.Since(g.start) >= creationProofTTL || a.Scope != g.group.plan.scope || a.Plan != g.q.Plan || a.Phase != g.q.Phase+1 || a.RunID != g.q.SourceRun || a.RuntimeEpoch != g.q.SourceEpoch || a.Term != g.q.SourceTerm || a.RequiredCatchUpIndex > g.report.AppliedIndex || !g.r.liveReplicaObservation(g.q.Source, g.group, a.RunID, a.RuntimeEpoch) || !g.used.CompareAndSwap(false, true) {
		return partition.ErrPeerRejected
	}
	return appendEntry()
}

func (r *Runtime) loadReplicaPromotionGate(ctx context.Context, action meta.ActionID, group *managedGroup, phase queue.ReplicaMembershipPhase) (queue.ReplicaMembershipPlan, partition.ReplicaMembershipGate, error) {
	if phase != queue.ReplicaMembershipJoint && phase != queue.ReplicaMembershipSwitched {
		return queue.ReplicaMembershipPlan{}, nil, partition.ErrPeerRejected
	}
	start := time.Now()
	q, report, err := r.readReplicaCatchUp(ctx, action, group, phase-1)
	if err != nil {
		return queue.ReplicaMembershipPlan{}, nil, err
	}
	if err := meta.VerifyReplicaCatchUpReport(q, report); err != nil {
		return queue.ReplicaMembershipPlan{}, nil, err
	}
	return q.Plan, &replicaPromotionGate{r: r, group: group, q: q, report: report, start: start}, nil
}
