package node

import (
	"context"
	"errors"
	"testing"
	"time"

	sdkclient "github.com/dong123444/RivetMQ/client"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/queue"
)

func waitReplacementFence(t *testing.T, ctx context.Context, old *Runtime, sdk *sdkclient.Client, action meta.ActionID, uid queue.QueueUID, part meta.PartitionDefinition) {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, 25*time.Second)
	defer cancel()
	scope := partitionScope(string(old.options.ClusterUID), part)
	for {
		q, err := sdk.Admin().GetOperation(ctx, string(action))
		retired, e := old.nodeState.isReplicaRetired(scope)
		if err == nil && q.Operation != nil && q.Operation.Execution != nil && q.Operation.Execution.Phase == "COMPLETED" && q.Operation.Execution.Completed && retired && e == nil && old.groupForQueuePart(uid, part.UID) == nil && old.MetaStatus().Enabled {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatal("旧副本未通过真实本机封口推进公开操作", q, err, retired, e)
		case <-time.After(75 * time.Millisecond):
		}
	}
}

func waitReplacementPublicRoute(t *testing.T, ctx context.Context, sdk *sdkclient.Client, nodes []*Runtime, uid queue.QueueUID, part queue.PartitionUID) {
	t.Helper()
	parent := ctx
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	for {
		q, err := sdk.Admin().DescribeQueue(ctx, sdkclient.QueueRef{UID: string(uid)})
		if err == nil && len(q.Partitions) == 1 && q.Partitions[0].Ready && q.Partitions[0].PlacementEpoch == 2 {
			return
		}
		select {
		case <-ctx.Done():
			diag, stop := context.WithTimeout(parent, 8*time.Second)
			defer stop()
			var controller *Runtime
			for _, n := range nodes[:3] {
				m := n.MetaStatus()
				t.Logf("META_ROUTE_DIAG node=%s enabled=%t ready=%t leader=%t leader_id=%d term=%d commit=%d applied=%d persisted=%d pending_proposals=%d pending_reads=%d", n.options.NodeUID, m.Enabled, m.Ready, m.Leader, m.LeaderID, m.Term, m.CommitIndex, m.AppliedIndex, m.PersistedIndex, m.PendingProposals, m.PendingReads)
				if m.Fault != nil {
					for cause := error(m.Fault); cause != nil; cause = errors.Unwrap(cause) {
						t.Logf("META_ROUTE_FAULT node=%s cause=%v", n.options.NodeUID, cause)
					}
				}
				if m.Leader && m.Ready {
					controller = n
				}
			}
			if controller != nil {
				topology, topologyErr := controller.readMetaWithID(diag, metastore.Query{Kind: metastore.QueryQueueTopology, QueueUID: uid}, randomNonce())
				if topologyErr == nil && topology.Value.Topology != nil {
					var placement *meta.PartitionDefinition
					for i := range topology.Value.Topology.Partitions {
						if topology.Value.Topology.Partitions[i].UID == part {
							placement = &topology.Value.Topology.Partitions[i]
							break
						}
					}
					t.Logf("META_ROUTE_TOPOLOGY_DIAG queue=%s read_index=%d partition=%+v", uid, topology.ReadIndex, placement)
				} else {
					t.Logf("META_ROUTE_TOPOLOGY_DIAG queue=%s topology_missing=%t err=%v", uid, topology.Value.Topology == nil, topologyErr)
				}
			}
			for _, n := range nodes {
				var unresolved meta.ActionID
				select {
				case n.ownDataGrantSlot <- struct{}{}:
					if pending := n.pendingOwnDataGrant; pending != nil {
						unresolved = pending.Admin.ActionID
					}
					<-n.ownDataGrantSlot
				default:
				}
				g := n.groupForQueuePart(uid, part)
				if g == nil {
					t.Logf("DATA_ROUTE_DIAG node=%s group=absent data_authority=%t registered=%t auth_installed=%t unresolved_grant=%s", n.options.NodeUID, n.dataAuthorityInstalled.Load(), n.registered.Load(), n.authInstalled.Load(), unresolved)
					continue
				}
				s := g.runner.Status()
				t.Logf("DATA_ROUTE_DIAG node=%s replica=%d run=%x enabled=%t leader=%t ready=%t term=%d commit=%d applied=%d persisted=%d completed=%d phase=%d floor_epoch=%d conf=%+v data_authority=%t policy=%t unresolved_grant=%s", n.options.NodeUID, g.plan.identity.ReplicaID, s.RunID, s.Enabled, s.Leader, s.Ready, s.Term, s.Commit, s.Applied, s.PersistedIndex, s.Completed, s.Membership.Phase, s.Membership.Floor.PlacementEpoch, s.ConfState, n.dataAuthorityInstalled.Load(), g.runner.PolicyReady(), unresolved)
				if controller != nil && n.serviceClaim.Load() != nil {
					p, e := controller.readMetaWithID(diag, metastore.Query{Kind: metastore.QueryServiceDataPlan, Instance: n.serviceClaim.Load().Instance}, randomNonce())
					if e != nil || p.Value.ServiceDataPlan == nil || p.Value.ServiceDataPlan.Grant == nil {
						t.Logf("node=%s grant unavailable err=%v", n.options.NodeUID, e)
						continue
					}
					plan := p.Value.ServiceDataPlan
					for _, target := range plan.Grant.Targets {
						if target.PartitionUID != part {
							continue
						}
						t.Logf("node=%s grant placement=%d ledger targets=%d observed=%v", n.options.NodeUID, target.PlacementEpoch, len(plan.Ledger.Targets), plan.Ledger.ObservedPositions)
						if s.Leader && target.PlacementEpoch == 2 {
							resp, e := controller.callTargetCapabilityControl(diag, n.options.NodeUID, *plan.Grant, target, meta.ServiceTargetProbeKind)
							t.Logf("leader probe matched=%t err=%v", resp.TargetProbe != nil, e)
						}
					}
				}
			}
			t.Fatal("SDK 未获得新放置的可用路由", q, err)
		case <-time.After(75 * time.Millisecond):
		}
	}
}

func waitReplacementReplicaReopened(t *testing.T, ctx context.Context, r *Runtime, uid queue.QueueUID, part queue.PartitionUID, old [16]byte) *managedGroup {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	for {
		if g := r.groupForQueuePart(uid, part); g != nil {
			s := g.runner.Status()
			if s.Enabled && s.RunID != old && s.Membership.Phase == queue.ReplicaMembershipSwitched && s.Completed >= 4 {
				return g
			}
		}
		select {
		case <-ctx.Done():
			t.Fatal("D 同目录重开未恢复原消息和实际成员", ctx.Err())
		case <-time.After(75 * time.Millisecond):
		}
	}
}

func waitAutomaticReplicaLearner(t *testing.T, ctx context.Context, nodes []*Runtime, action meta.ActionID, uid queue.QueueUID, part queue.PartitionUID) {
	t.Helper()
	var diagnosticAt <-chan time.Time
	var diagnosticTimer *time.Timer
	if deadline, ok := ctx.Deadline(); ok {
		delay := time.Until(deadline) - 8*time.Second
		if delay < 0 {
			delay = 0
		}
		diagnosticTimer = time.NewTimer(delay)
		diagnosticAt = diagnosticTimer.C
		defer diagnosticTimer.Stop()
	}
	for {
		g := nodes[3].groupForQueuePart(uid, part)
		if g != nil && g.plan.identity.Join != nil && g.plan.identity.Join.OperationID == string(action) {
			f, record, err := g.runner.ObserveReplicaMembership(ctx, g.plan.joinContract)
			if err == nil && record.Phase == queue.ReplicaMembershipSwitched && record.Floor == record.Plan.TargetTarget && f.RebuildComplete && f.PersistedIndex >= f.AppliedIndex && g.runner.Status().Completed >= 3 {
				for _, n := range nodes[:3] {
					if !n.MetaStatus().Leader {
						continue
					}
					proof, e := n.readMetaWithID(ctx, metastore.Query{Kind: metastore.QueryQueueTopology, QueueUID: uid}, randomNonce())
					if e == nil && proof.Value.Topology != nil {
						p := findPartition(proof.Value.Topology.Partitions, part)
						if p != nil && p.PlacementEpoch == record.Floor.PlacementEpoch && hasPlacement(p.Replicas, nodes[3].options.NodeUID) && !hasPlacement(p.Replicas, nodes[2].options.NodeUID) {
							return
						}
					}
				}
			}
		}
		select {
		case <-diagnosticAt:
			diag, cancel := context.WithTimeout(ctx, 6*time.Second)
			dumpAutomaticReplicaLearnerState(t, diag, nodes, action, uid, part)
			cancel()
			diagnosticAt = nil
		case <-ctx.Done():
			for _, n := range nodes {
				if source := n.groupForQueuePart(uid, part); source != nil {
					t.Log(n.options.NodeUID, source.runner.Status())
				}
			}
			t.Fatal("自动替换没有让新副本持久追平已有消息", ctx.Err())
		case <-time.After(50 * time.Millisecond):
		}
	}
}

func dumpAutomaticReplicaLearnerState(t *testing.T, ctx context.Context, nodes []*Runtime, action meta.ActionID, uid queue.QueueUID, part queue.PartitionUID) {
	t.Helper()
	for _, n := range nodes[:3] {
		s := n.MetaStatus()
		t.Logf("RF3_REPLACEMENT_DIAG_META node=%s enabled=%t leader=%t leader_id=%d term=%d ready=%t commit=%d applied=%d persisted=%d pending_reads=%d pending_proposals=%d",
			n.options.NodeUID, s.Enabled, s.Leader, s.LeaderID, s.Term, s.Ready, s.CommitIndex, s.AppliedIndex, s.PersistedIndex, s.PendingReads, s.PendingProposals)
	}
	var controller *Runtime
	for _, n := range nodes[:3] {
		if s := n.MetaStatus(); s.Enabled && s.Leader && s.Ready {
			controller = n
			break
		}
	}
	if controller == nil {
		t.Log("RF3_REPLACEMENT_DIAG_META no active ready leader observed")
	} else {
		operation, err := controller.readMetaWithID(ctx, metastore.Query{Kind: metastore.QueryOperation, ActionID: action}, randomNonce())
		if err != nil || !operation.Value.Found || operation.Value.Operation == nil {
			t.Logf("RF3_REPLACEMENT_DIAG_OPERATION found=%t operation=%+v err=%v", operation.Value.Found, operation.Value.Operation, err)
		} else {
			view := operation.Value.Operation
			if view.Execution == nil {
				t.Logf("RF3_REPLACEMENT_DIAG_OPERATION phase=<nil> operation=%+v", view)
			} else {
				t.Logf("RF3_REPLACEMENT_DIAG_OPERATION revision=%d phase=%s completed=%t first_result=%s", view.Execution.Revision, view.Execution.Phase, view.Execution.Completed, view.FirstResult.Code)
			}
		}
		topology, err := controller.readMetaWithID(ctx, metastore.Query{Kind: metastore.QueryQueueTopology, QueueUID: uid}, randomNonce())
		if err != nil || topology.Value.Topology == nil {
			t.Logf("RF3_REPLACEMENT_DIAG_TOPOLOGY found=%t err=%v", topology.Value.Found, err)
		} else if current := findPartition(topology.Value.Topology.Partitions, part); current == nil {
			t.Logf("RF3_REPLACEMENT_DIAG_TOPOLOGY partition missing uid=%s", part)
		} else {
			t.Logf("RF3_REPLACEMENT_DIAG_TOPOLOGY revision=%d lifecycle=%d placement=%d replicas=%+v",
				topology.Value.Topology.Definition.Revision, topology.Value.Topology.Definition.LifecycleEpoch, current.PlacementEpoch, current.Replicas)
		}
	}
	joining := nodes[3].groupForQueuePart(uid, part)
	if joining == nil {
		t.Logf("RF3_REPLACEMENT_DIAG_D group=<nil> data_ready=%t claim_present=%t", nodes[3].dataAuthorityInstalled.Load(), nodes[3].serviceClaim.Load() != nil)
		return
	}
	s := joining.runner.Status()
	t.Logf("RF3_REPLACEMENT_DIAG_D enabled=%t leader=%t ready=%t term=%d commit=%d applied=%d persisted=%d completed=%d conf=%+v membership=%+v data_ready=%t",
		s.Enabled, s.Leader, s.Ready, s.Term, s.Commit, s.Applied, s.PersistedIndex, s.Completed, s.ConfState, s.Membership, nodes[3].dataAuthorityInstalled.Load())
	facts, record, err := joining.runner.ObserveReplicaMembership(ctx, joining.plan.joinContract)
	t.Logf("RF3_REPLACEMENT_DIAG_D_OBSERVE facts=%+v record=%+v err=%v", facts, record, err)
}
