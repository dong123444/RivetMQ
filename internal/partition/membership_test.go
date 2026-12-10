package partition

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/storage"
	"go.etcd.io/raft/v3/raftpb"
)

type membershipTestGate func(ReplicaMembershipAdmission, func() error) error

type membershipFactsObserver interface {
	ObserveReplicaMembership(context.Context, queue.ReplicaMembershipPlan) (ReplicaFacts, queue.ReplicaMembershipRecord, error)
}

func assertMembershipFacts(t *testing.T, ctx context.Context, r *Runner, plan queue.ReplicaMembershipPlan, phase queue.ReplicaMembershipPhase) {
	t.Helper()
	observer, ok := any(r).(membershipFactsObserver)
	if !ok {
		t.Fatal("缺少完整原合同约束的本机持久追平观察")
	}
	facts, record, err := observer.ObserveReplicaMembership(ctx, plan)
	if phase == 0 {
		if !errors.Is(err, ErrNotReady) {
			t.Fatal("空加入者产生了持久成员证明", facts, record, err)
		}
		return
	}
	if err != nil || record.Plan != plan || record.Phase != phase || record.Validate() != nil || !facts.Enabled || !facts.RebuildComplete || facts.Scope != r.identity.Scope || facts.ReplicaID != r.identity.ReplicaID || facts.RunID != r.Status().RunID || facts.RuntimeEpoch != r.Status().Epoch || facts.GenesisPosition != plan.GenesisPosition || facts.AppliedIndex < record.LastPosition().Index || facts.PersistedIndex < facts.AppliedIndex || facts.CommitIndex < facts.AppliedIndex {
		t.Fatal("持久观察未绑定实际Run/合同/配置位置", facts, record, err)
	}
	bad := plan
	bad.MetaPosition.Index++
	if _, _, err := observer.ObserveReplicaMembership(ctx, bad); !errors.Is(err, ErrNotReady) {
		t.Fatal("原合同变更仍可取得追平事实", err)
	}
	if phase == queue.ReplicaMembershipLearner {
		if _, err := r.ReplicaFacts(ctx); !errors.Is(err, ErrNotReady) {
			t.Fatal("learner观察被混作原创建READY证明", err)
		}
	}
}

type membershipJoinTestGate struct {
	expected ReplicaJoinAdmission
	enabled  bool
	plan     queue.ReplicaMembershipPlan
}

func (g *membershipJoinTestGate) AdmitReplicaJoinSnapshot(a ReplicaJoinAdmission, p PeerContext, run func(queue.ReplicaMembershipPlan) error) error {
	return g.AdmitReplicaCatchUp(a, p, raftpb.MsgApp, func() error { return run(g.plan) })
}

type membershipSnapshotTransport struct {
	h    *harness
	done chan error
}

func (s *membershipSnapshotTransport) TransferSnapshot(ctx context.Context, id storage.Identity, _ [16]byte, _ uint64, m raftpb.Message, _ storage.SnapshotManifest, src SnapshotSource) error {
	peer := PeerContext{Scope: id.Scope, NodeUID: string(rune('A' + id.ReplicaID - 1))}
	err := s.h.nodes[m.To].ReceivePeerSnapshot(ctx, peer, m, src)
	select {
	case s.done <- err:
	default:
	}
	return err
}

func (g *membershipJoinTestGate) AdmitReplicaJoin(a ReplicaJoinAdmission, open func() error) error {
	if !g.enabled || a.Origin != g.expected.Origin {
		return ErrPeerRejected
	}
	return open()
}
func (g *membershipJoinTestGate) AdmitReplicaCatchUp(a ReplicaJoinAdmission, peer PeerContext, kind raftpb.MessageType, step func() error) error {
	if !g.enabled || a.Origin != g.expected.Origin || peer.Scope != a.Scope || (kind != raftpb.MsgApp && kind != raftpb.MsgHeartbeat) {
		return ErrPeerRejected
	}
	for _, binding := range a.SourceBindings {
		if binding.NodeUID == peer.NodeUID {
			return step()
		}
	}
	return ErrPeerRejected
}

func pumpMembershipPeers(t *testing.T, h *harness) {
	t.Helper()
	for i := 0; i < 10000; i++ {
		h.transport.mu.Lock()
		if len(h.transport.messages) == 0 {
			h.transport.mu.Unlock()
			return
		}
		message := h.transport.messages[0]
		h.transport.messages = h.transport.messages[1:]
		h.transport.mu.Unlock()
		if r := h.nodes[message.To]; r != nil {
			peer := PeerContext{Scope: r.identity.Scope, NodeUID: string(rune('A' + message.From - 1))}
			epoch := r.runtime.epoch()
			if err := r.StepPeer(h.ctx, peer, message); err != nil {
				// 安装快照推进epoch，旧epoch排队的复制消息由Raft在下一拍重发。
				if errors.Is(err, ErrStopped) && r.runtime.enabled.Load() && r.runtime.epoch() > epoch && (message.Type == raftpb.MsgApp || message.Type == raftpb.MsgHeartbeat) {
					continue
				}
				// 固定退出后在途旧C响应应被拒绝；只允许实际配置已经移除的精确旧身份。
				conf := r.Status().ConfState
				if errors.Is(err, ErrPeerRejected) && (message.From == 3 || message.To == 3) && (!peerConfMember(conf, message.From) || !peerConfMember(conf, message.To)) {
					continue
				}
				t.Fatalf("实际成员收件失败 from=%d to=%d type=%s epoch=%d/%d status=%+v: %v", message.From, message.To, message.Type, epoch, r.runtime.epoch(), r.Status(), err)
			}
		}
	}
	t.Fatal("成员复制超过10000步")
}

func TestReplicaMembershipLearnerActuallyReceivesSourceWAL(t *testing.T) {
	exerciseJoiningLearner(t, false)
}

func TestReplicaMembershipLearnerRecoversCompactedSource(t *testing.T) {
	exerciseJoiningLearner(t, true)
}

func exerciseJoiningLearner(t *testing.T, compact bool) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	h := &harness{ctx: ctx, cancel: cancel, nodes: map[uint64]*Runner{}, transport: &harnessTransport{links: map[[2]uint64]bool{}}}
	defer h.close(t)
	base, err := os.MkdirTemp(os.TempDir(), "rjs-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(base) })
	transfer := &membershipSnapshotTransport{h: h, done: make(chan error, 8)}
	bindings := []PeerBinding{{NodeUID: "A", ReplicaID: 1}, {NodeUID: "B", ReplicaID: 2}, {NodeUID: "C", ReplicaID: 3}}
	capability := capabilityWALInput(runnerIdentity([]uint64{1, 2, 3}, 1))
	capability.Fence.Token.NodeUID = "A"
	sourceMembers := []queue.ReplicaMember{{NodeUID: "A", ReplicaID: 1}, {NodeUID: "B", ReplicaID: 2}, {NodeUID: "C", ReplicaID: 3}}
	var digestErr error
	capability.Target.PlacementDigest, digestErr = queue.ReplicaPlacementDigest("q", "p", "g", 1, "ACTIVE", sourceMembers)
	if digestErr != nil {
		t.Fatal(digestErr)
	}
	dataGate, session, _ := partitionGateProjectionForNodeFixture(t, capability.Target, meta.AuthorityData, "A")
	for id := uint64(1); id <= 3; id++ {
		r, err := Open(Options{DataDir: filepath.Join(base, fmt.Sprint(id)), Identity: runnerIdentity([]uint64{1, 2, 3}, id), ManualTicks: true, Transport: h.transport, SnapshotTransport: transfer, PeerBindings: bindings, AuthGate: dataGate, DataTarget: capability.Target, PlacementEpoch: 1})
		if err != nil {
			t.Fatal(err)
		}
		h.nodes[id] = r
	}
	leader := h.leader(t)
	plan := membershipHarnessPlan(t, h, leader)
	installed := make(chan error, 1)
	go func() {
		applied, err := leader.InstallServiceCapability(ctx, capability)
		if err == nil && applied.Code != queue.ServiceFenceApplied {
			err = errors.New("能力安装没有真实应用")
		}
		installed <- err
	}()
	installing := true
	for installing {
		pumpMembershipPeers(t, h)
		select {
		case err := <-installed:
			if err != nil {
				t.Fatal(err)
			}
			installing = false
		case <-time.After(time.Millisecond):
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	policy, err := leader.BeginPolicy()
	if err != nil {
		t.Fatal(err)
	}
	if err := leader.InstallPolicy(ctx, policy, PolicyProof{Scope: policy.Scope(), DefinitionRevision: 1, Policy: queue.DefaultTaskPolicy(1), MetaIndex: 3, RunID: policy.RunID(), Term: policy.Term(), LeaderSession: policy.LeaderSession()}); err != nil {
		t.Fatal(err)
	}
	publish := func(message string) queue.EntryID {
		t.Helper()
		command := runnerPublish()
		command.Publish.Envelope.Metadata.MessageID = message
		command.Publish.Envelope.Body = bytes.Repeat([]byte(message), 4096)
		proposal, err := leader.ProposeAuthorized(ctx, session, command)
		if err != nil {
			t.Fatal("源业务未接纳", message, err)
		}
		pumpMembershipPeers(t, h)
		select {
		case outcome := <-proposal.Done:
			if outcome.Err != nil || outcome.Result.Code != queue.CodeApplied {
				t.Fatal("源业务未真实提交", outcome)
			}
			return outcome.Result.EntryID
		case <-ctx.Done():
			t.Fatal(ctx.Err())
			return queue.EntryID{}
		}
	}
	firstBody := publish("before-join")
	if compact {
		manifest, err := leader.CreateSnapshot(ctx, DefaultSnapshotCandidateLimits())
		if err != nil {
			t.Fatal(err)
		}
		if err := leader.Compact(ctx, manifest.Index); err != nil {
			t.Fatal(err)
		}
	}
	id := runnerIdentity([]uint64{1, 2, 3}, 4)
	id.Join = &storage.ReplicaJoinOrigin{OperationID: plan.OperationID, AttemptID: plan.AttemptID, PlanDigest: plan.MetaPlanDigest, NodeUID: "D", SourcePlacementEpoch: 1, GenesisIndex: plan.GenesisPosition.Index}
	joinGate := &membershipJoinTestGate{enabled: true, expected: ReplicaJoinAdmission{Scope: id.Scope, ReplicaID: 4, InitialPeers: id.InitialPeers, SourceBindings: bindings, Origin: *id.Join}}
	joinGate.plan = plan
	d, err := Open(Options{DataDir: filepath.Join(base, "D"), Identity: id, ManualTicks: true, Transport: h.transport, PeerBindings: bindings, JoinGate: joinGate})
	if err != nil {
		t.Fatal(err)
	}
	h.nodes[4] = d
	assertMembershipFacts(t, ctx, d, plan, 0)
	for _, kind := range []raftpb.MessageType{raftpb.MsgVote, raftpb.MsgPreVote} {
		if err := d.StepPeer(ctx, PeerContext{Scope: id.Scope, NodeUID: "A"}, raftpb.Message{Type: kind, From: 1, To: 4, Term: leader.Status().Term}); !errors.Is(err, ErrPeerRejected) {
			t.Fatal("空加入者获得投票收件", kind, err)
		}
	}
	gate := membershipTestGate(func(a ReplicaMembershipAdmission, append func() error) error {
		if a.Plan != plan {
			return ErrPeerRejected
		}
		return append()
	})
	if _, err := leader.ProposeReplicaMembership(ctx, plan, queue.ReplicaMembershipPrepared, gate); err != nil {
		t.Fatal(err)
	}
	pumpMembershipPeers(t, h)
	if _, err := leader.ProposeReplicaMembership(ctx, plan, queue.ReplicaMembershipJoint, gate); err == nil {
		t.Fatal("未加learner即允许晋升")
	}
	if _, err := leader.ProposeReplicaMembership(ctx, plan, queue.ReplicaMembershipLearner, gate); err != nil {
		t.Fatal(err)
	}
	pumpMembershipPeers(t, h)
	if compact {
		for d.Status().SnapshotIndex == 0 {
			if err := leader.Tick(ctx); err != nil {
				t.Fatal(err)
			}
			pumpMembershipPeers(t, h)
			select {
			case err := <-transfer.done:
				if err != nil {
					t.Fatal("加入者未接收源快照", err)
				}
			case <-ctx.Done():
				t.Fatal("空D未安装包含learner合同的快照", ctx.Err())
			case <-time.After(10 * time.Millisecond):
			}
		}
		pumpMembershipPeers(t, h)
	}
	for replica, r := range h.nodes {
		m, err := r.state.Meta()
		if err != nil || m.Membership.Plan != plan || m.Membership.Phase != queue.ReplicaMembershipLearner || !slices.Equal(m.ConfState.Voters, []uint64{1, 2, 3}) || !slices.Equal(m.ConfState.Learners, []uint64{4}) {
			t.Fatal("真实learner未复制同源WAL", replica, m, err)
		}
	}
	if d.Status().Leader || d.Status().Ready {
		t.Fatal("learner获得业务READY或leader", d.Status())
	}
	assertMembershipFacts(t, ctx, d, plan, queue.ReplicaMembershipLearner)
	secondBody := publish("during-learner")
	for _, message := range []struct {
		id   queue.EntryID
		text string
	}{{firstBody, "before-join"}, {secondBody, "during-learner"}} {
		body, err := d.ReadBody(ctx, message.id)
		if err != nil || !bytes.Equal(body, bytes.Repeat([]byte(message.text), 4096)) {
			t.Fatal("D未实际重建加入前或追赶中正文", message.id, len(body), err)
		}
	}
	// 只有本地已应用含D的实际配置才可脱离出生门禁；这不授予业务资格。
	joinGate.enabled = false
	if err := leader.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	pumpMembershipPeers(t, h)
	for _, phase := range []queue.ReplicaMembershipPhase{queue.ReplicaMembershipJoint, queue.ReplicaMembershipSwitched} {
		if _, err := leader.ProposeReplicaMembership(ctx, plan, phase, gate); err != nil {
			t.Fatal("固定成员步骤未接纳", phase, err)
		}
		pumpMembershipPeers(t, h)
	}
	for _, replica := range []uint64{1, 2, 4} {
		m, err := h.nodes[replica].state.Meta()
		if err != nil || m.Membership.Phase != queue.ReplicaMembershipSwitched || m.Membership.Floor != plan.TargetTarget || !slices.Equal(m.ConfState.Voters, []uint64{1, 2, 4}) {
			t.Fatal("实际新多数派未落稳定floor", replica, m, err)
		}
		assertMembershipFacts(t, ctx, h.nodes[replica], plan, queue.ReplicaMembershipSwitched)
	}
	if err := h.nodes[1].StepPeer(ctx, PeerContext{Scope: id.Scope, NodeUID: "C"}, raftpb.Message{Type: raftpb.MsgHeartbeat, From: 3, To: 1, Term: leader.Status().Term + 10}); !errors.Is(err, ErrPeerRejected) {
		t.Fatal("移除旧C后仍允许其推进Raft", err)
	}
	// 本地真实WAL重开继续保留原出生/Genesis和稳定ABD；正式Runtime恢复的当前Meta证明另行接线。
	oldRun := d.Status().RunID
	options := d.options
	if err := d.Close(ctx); err != nil {
		t.Fatal(err)
	}
	joinGate.enabled = true
	reopened, err := Open(options)
	if err != nil {
		t.Fatal("已加入D的真实WAL不能重开", err)
	}
	h.nodes[4] = reopened
	if reopened.Status().RunID == oldRun {
		t.Fatal("真实重开未换Run")
	}
	assertMembershipFacts(t, ctx, reopened, plan, queue.ReplicaMembershipSwitched)
	for _, message := range []struct {
		id   queue.EntryID
		text string
	}{{firstBody, "before-join"}, {secondBody, "during-learner"}} {
		body, err := reopened.ReadBody(ctx, message.id)
		if err != nil || !bytes.Equal(body, bytes.Repeat([]byte(message.text), 4096)) {
			t.Fatal("D重开丢失复制正文", message.id, err)
		}
	}
}

func (g membershipTestGate) AdmitReplicaMembership(a ReplicaMembershipAdmission, append func() error) error {
	return g(a, append)
}

func membershipHarnessPlan(t *testing.T, h *harness, leader *Runner) queue.ReplicaMembershipPlan {
	t.Helper()
	m, err := leader.state.Meta()
	if err != nil {
		t.Fatal(err)
	}
	source := [3]queue.ReplicaMember{{NodeUID: "A", ReplicaID: 1}, {NodeUID: "B", ReplicaID: 2}, {NodeUID: "C", ReplicaID: 3}}
	target := [3]queue.ReplicaMember{{NodeUID: "A", ReplicaID: 1}, {NodeUID: "B", ReplicaID: 2}, {NodeUID: "D", ReplicaID: 4}}
	old := capabilityWALInput(leader.identity).Target
	old.PlacementDigest, err = queue.ReplicaPlacementDigest(old.QueueUID, old.PartitionUID, old.OwnerGroupUID, 1, "ACTIVE", source[:])
	if err != nil {
		t.Fatal(err)
	}
	next := old
	next.PlacementEpoch = 2
	next.PlacementDigest, err = queue.ReplicaPlacementDigest(next.QueueUID, next.PartitionUID, next.OwnerGroupUID, 2, "ACTIVE", target[:])
	if err != nil {
		t.Fatal(err)
	}
	return queue.ReplicaMembershipPlan{OperationID: "live-replace-C-with-D", AttemptID: [16]byte{1}, MetaPlanDigest: [32]byte{2}, MetaPosition: queue.Position{Index: 100}, SourceTarget: old, TargetTarget: next, Source: source, Target: target, OldReplicaID: 3, NewReplicaID: 4, GenesisPosition: m.GenesisPosition, GenesisPeers: [3]uint64{1, 2, 3}}
}

func TestReplicaMembershipOwnerRequiresGateAndRealQuorum(t *testing.T) {
	h := newHarness(t, []uint64{1, 2, 3})
	defer h.close(t)
	leader := h.leader(t)
	plan := membershipHarnessPlan(t, h, leader)
	before := leader.Status().Applied
	for name, gate := range map[string]ReplicaMembershipGate{
		"missing":  nil,
		"skipped":  membershipTestGate(func(ReplicaMembershipAdmission, func() error) error { return nil }),
		"rejected": membershipTestGate(func(ReplicaMembershipAdmission, func() error) error { return ErrNotAdmitted }),
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := leader.ProposeReplicaMembership(h.ctx, plan, queue.ReplicaMembershipPrepared, gate); err == nil {
				t.Fatal("缺少实际授权回调仍接纳成员准备")
			}
			if leader.Status().Applied != before {
				t.Fatal("拒绝产生了持久成员变化")
			}
		})
	}
	gate := membershipTestGate(func(a ReplicaMembershipAdmission, append func() error) error {
		if a.Plan != plan || a.Scope != leader.identity.Scope || a.RunID != leader.Status().RunID || a.RuntimeEpoch == 0 || a.Term == 0 || a.RequiredCatchUpIndex == 0 {
			return ErrNotAdmitted
		}
		return append()
	})
	for id := range h.nodes {
		if id != leader.identity.ReplicaID {
			h.setLink(leader.identity.ReplicaID, id, false)
			h.setLink(id, leader.identity.ReplicaID, false)
		}
	}
	receipt, err := leader.ProposeReplicaMembership(h.ctx, plan, queue.ReplicaMembershipPrepared, gate)
	if err != nil || receipt.AlreadyApplied {
		t.Fatal("真实owner未接纳固定准备", receipt, err)
	}
	m, err := leader.state.Meta()
	if err != nil || m.Membership.Phase != 0 || m.AppliedIndex != before {
		t.Fatal("无quorum的接纳冒充已提交", m, err)
	}
	if _, err := leader.ProposeReplicaMembership(h.ctx, plan, queue.ReplicaMembershipLearner, gate); err == nil {
		t.Fatal("未提交prepare即接纳learner")
	}
	for id := range h.nodes {
		h.setLink(leader.identity.ReplicaID, id, true)
		h.setLink(id, leader.identity.ReplicaID, true)
	}
	if err := leader.Tick(h.ctx); err != nil {
		t.Fatal(err)
	}
	h.pump(t)
	for id, r := range h.nodes {
		m, err := r.state.Meta()
		if err != nil || m.Membership.Plan != plan || m.Membership.Phase != queue.ReplicaMembershipPrepared {
			t.Fatal("多数派复制未实际持久准备", id, m, err)
		}
	}
	m, _ = leader.state.Meta()
	last, err := leader.memory.LastIndex()
	if err != nil {
		t.Fatal(err)
	}
	receipt, err = leader.ProposeReplicaMembership(h.ctx, plan, queue.ReplicaMembershipPrepared, gate)
	after, readErr := leader.memory.LastIndex()
	if err != nil || readErr != nil || !receipt.AlreadyApplied || receipt.AppliedRecord != m.Membership || after != last {
		t.Fatal("已提交原prepare应返回原事实且不再追加", receipt, err, readErr, last, after)
	}
	bad := plan
	bad.MetaPosition.Index++
	if _, err := leader.ProposeReplicaMembership(h.ctx, bad, queue.ReplicaMembershipPrepared, gate); err == nil {
		t.Fatal("相同动作变更合同被接受")
	}
}

func TestReplicaMembershipOwnerRevocationAfterInbox(t *testing.T) {
	h := newHarness(t, []uint64{1, 2, 3})
	defer h.close(t)
	leader := h.leader(t)
	plan := membershipHarnessPlan(t, h, leader)
	entered, release := make(chan struct{}), make(chan struct{})
	readDone := make(chan error, 1)
	go func() {
		readDone <- leader.Read(h.ctx, func(queue.ReadView) error { close(entered); <-release; return nil })
	}()
	<-entered
	result := make(chan error, 1)
	gate := membershipTestGate(func(ReplicaMembershipAdmission, func() error) error { return ErrPeerRejected })
	go func() {
		_, err := leader.ProposeReplicaMembership(h.ctx, plan, queue.ReplicaMembershipPrepared, gate)
		result <- err
	}()
	deadline := time.Now().Add(time.Second)
	for len(leader.inbox) == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	queued := len(leader.inbox)
	close(release)
	if err := <-readDone; err != nil {
		t.Fatal(err)
	}
	if err := <-result; queued != 1 || !errors.Is(err, ErrPeerRejected) {
		t.Fatal("owner未在实际追加点复核撤销", queued, err)
	}
	m, err := leader.state.Meta()
	if err != nil || m.Membership.Phase != 0 {
		t.Fatal("撤销后仍落成员合同", m, err)
	}
	ctx, cancel := context.WithCancel(h.ctx)
	cancel()
	if _, err := leader.ProposeReplicaMembership(ctx, plan, queue.ReplicaMembershipPrepared, gate); err == nil {
		t.Fatal("已取消请求被接受")
	}
}

func TestReplicaMembershipOwnerPostAppendErrorKeepsUnknownAndSerializesNextStep(t *testing.T) {
	h := newHarness(t, []uint64{1, 2, 3})
	defer h.close(t)
	leader := h.leader(t)
	plan := membershipHarnessPlan(t, h, leader)
	before, err := leader.memory.LastIndex()
	if err != nil {
		t.Fatal(err)
	}
	for id := range h.nodes {
		if id != leader.identity.ReplicaID {
			h.setLink(leader.identity.ReplicaID, id, false)
			h.setLink(id, leader.identity.ReplicaID, false)
		}
	}
	sentinel := errors.New("proof failed after actual append")
	gate := membershipTestGate(func(_ ReplicaMembershipAdmission, append func() error) error {
		if err := append(); err != nil {
			return err
		}
		return sentinel
	})
	if _, err := leader.ProposeReplicaMembership(h.ctx, plan, queue.ReplicaMembershipPrepared, gate); !errors.Is(err, ErrUnknown) || !errors.Is(err, sentinel) {
		t.Fatal("追加后错误丢失UNKNOWN语义", err)
	}
	last, err := leader.memory.LastIndex()
	if err != nil || last != before+1 {
		t.Fatal("接纳后错误未排空实际Ready/WAL", before, last, err)
	}
	allow := membershipTestGate(func(_ ReplicaMembershipAdmission, append func() error) error { return append() })
	if _, err := leader.ProposeReplicaMembership(h.ctx, plan, queue.ReplicaMembershipPrepared, allow); !errors.Is(err, ErrNotReady) {
		t.Fatal("未知未提交动作被再次追加", err)
	}
	for id := range h.nodes {
		h.setLink(leader.identity.ReplicaID, id, true)
		h.setLink(id, leader.identity.ReplicaID, true)
	}
	if err := leader.Tick(h.ctx); err != nil {
		t.Fatal(err)
	}
	h.pump(t)
	m, err := leader.state.Meta()
	if err != nil || m.Membership.Plan != plan || m.Membership.Prepared.Index != last {
		t.Fatal("恢复多数派未提交原追加", m, err)
	}
}

func TestReplicaMembershipWALRecoveryKeepsOriginalGenesisAndStableFloor(t *testing.T) {
	id := runnerIdentity([]uint64{1, 2, 3}, 1)
	root := t.TempDir()
	source := [3]queue.ReplicaMember{{NodeUID: "A", ReplicaID: 1}, {NodeUID: "B", ReplicaID: 2}, {NodeUID: "C", ReplicaID: 3}}
	target := [3]queue.ReplicaMember{{NodeUID: "A", ReplicaID: 1}, {NodeUID: "B", ReplicaID: 2}, {NodeUID: "D", ReplicaID: 4}}
	old := queue.ServiceTarget{ClusterUID: id.Scope.ClusterUID, MetaGroupUID: "meta", QueueUID: id.Scope.QueueUID, PartitionUID: id.Scope.PartitionUID, OwnerGroupUID: id.Scope.OwnerGroupUID, LifecycleEpoch: 1, PlacementEpoch: 1}
	old.PlacementDigest, _ = queue.ReplicaPlacementDigest(old.QueueUID, old.PartitionUID, old.OwnerGroupUID, 1, "ACTIVE", source[:])
	next := old
	next.PlacementEpoch = 2
	next.PlacementDigest, _ = queue.ReplicaPlacementDigest(next.QueueUID, next.PartitionUID, next.OwnerGroupUID, 2, "ACTIVE", target[:])
	plan := queue.ReplicaMembershipPlan{OperationID: "replace-C-with-D", AttemptID: [16]byte{1}, MetaPlanDigest: [32]byte{2}, MetaPosition: queue.Position{Index: 2}, SourceTarget: old, TargetTarget: next, Source: source, Target: target, OldReplicaID: 3, NewReplicaID: 4, GenesisPosition: queue.Position{Index: 4}, GenesisPeers: [3]uint64{1, 2, 3}}
	d, err := storage.OpenDirectory(root, id)
	if err != nil {
		t.Fatal(err)
	}
	w, _, err := storage.OpenWAL(d, nil)
	if err != nil {
		d.Close()
		t.Fatal(err)
	}
	entries := make([]raftpb.Entry, 0, 8)
	for i := uint64(1); i <= 3; i++ {
		data, err := (&raftpb.ConfChange{Type: raftpb.ConfChangeAddNode, NodeID: i}).Marshal()
		if err != nil {
			t.Fatal(err)
		}
		entries = append(entries, raftpb.Entry{Type: raftpb.EntryConfChange, Index: i, Term: 1, Data: data})
	}
	genesis, err := logcodec.Encode(logcodec.Frame{Kind: logcodec.KindGenesis, Scope: id.Scope, Genesis: &logcodec.Genesis{Scope: id.Scope, InitialPeers: id.InitialPeers}})
	if err != nil {
		t.Fatal(err)
	}
	prepare, err := logcodec.Encode(logcodec.Frame{Kind: logcodec.KindReplicaMembership, Scope: id.Scope, Origin: logcodec.Origin{ReplicaID: 1, RunID: [16]byte{1}, Sequence: 1}, Membership: &plan})
	if err != nil {
		t.Fatal(err)
	}
	entries = append(entries, raftpb.Entry{Index: 4, Term: 1, Data: genesis}, raftpb.Entry{Index: 5, Term: 1, Data: prepare})
	for i, phase := range []queue.ReplicaMembershipPhase{queue.ReplicaMembershipLearner, queue.ReplicaMembershipJoint, queue.ReplicaMembershipSwitched} {
		cc, err := logcodec.ReplicaMembershipChange(plan, phase)
		if err != nil {
			t.Fatal(err)
		}
		data, err := cc.Marshal()
		if err != nil {
			t.Fatal(err)
		}
		entries = append(entries, raftpb.Entry{Type: raftpb.EntryConfChangeV2, Index: uint64(6 + i), Term: 1, Data: data})
	}
	if err := w.Persist(raftpb.HardState{Term: 1, Vote: 1, Commit: 8}, entries); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	// 从预先提交的真实WAL重建RawNode和派生状态；不把此恢复探针称为网络多数派提交。
	var first queue.ReplicaMembershipRecord
	for run := 0; run < 2; run++ {
		res, err := recoverResources(root, id, nil, 10, 1)
		if err != nil {
			t.Fatal("成员WAL恢复失败", err)
		}
		meta, metaErr := res.state.Meta()
		identity := res.directory.Identity()
		closeErr := closeRecoveryResources(res)
		if metaErr != nil || closeErr != nil {
			t.Fatal(metaErr, closeErr)
		}
		if meta.AppliedIndex != 8 || meta.GenesisPosition.Index != 4 || meta.Membership.Phase != queue.ReplicaMembershipSwitched || meta.Membership.Floor != plan.TargetTarget || !slices.Equal(meta.ConfState.Voters, []uint64{1, 2, 4}) || len(meta.ConfState.VotersOutgoing) != 0 || !slices.Equal(identity.InitialPeers, []uint64{1, 2, 3}) {
			t.Fatal("恢复改写Genesis或丢失实际配置/floor", meta)
		}
		if run == 0 {
			first = meta.Membership
		} else if meta.Membership != first {
			t.Fatal("同目录恢复改写历史成员步骤")
		}
	}
}
