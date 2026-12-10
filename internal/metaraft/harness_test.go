package metaraft

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"go.etcd.io/raft/v3/raftpb"
)

func m2bIdentity(replica uint64) metastore.Identity {
	node := meta.NodeUID(fmt.Sprintf("node-%d", replica))
	return metastore.Identity{
		FormatVersion:         1,
		ClusterUID:            "cluster-m2b",
		MetaGroupUID:          "meta-m2b",
		NodeUID:               node,
		ReplicaID:             replica,
		InitialPeers:          []metastore.Peer{{NodeUID: node, ReplicaID: replica}},
		DevelopmentSingleNode: true,
	}
}

func m2bElectUntilReady(ctx context.Context, runner *Runner, replica uint64) error {
	for {
		if err := runner.Campaign(ctx); err != nil {
			return err
		}
		if err := runner.Tick(ctx); err != nil {
			return err
		}
		status := runner.Status()
		if status.Enabled && status.Ready && status.Leader && status.LeaderID == replica {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Millisecond):
		}
	}
}

func m2bRegisterNodeCommand(uid meta.NodeUID, port int) meta.Command {
	var fingerprint [32]byte
	fingerprint[0] = 1
	return meta.Command{
		Kind:         meta.CmdRegisterNode,
		ClusterUID:   "cluster-m2b",
		MetaGroupUID: "meta-m2b",
		Admin:        &meta.AdminContext{ActionID: meta.ActionID("register-" + uid), Principal: "m2b-test", Reason: "行为测试", RequestID: "req-" + string(uid)},
		RegisterNode: &meta.RegisterNodeInput{Node: meta.NodeRecord{
			UID:       uid,
			Revision:  1,
			Endpoints: meta.EndpointSet{Raft: fmt.Sprintf("127.0.0.1:%d", port)},
			Binding:   meta.CertificateBinding{SAN: "node.test", Fingerprint: fingerprint},
			State:     meta.NodeJoining,
		}},
	}
}

type m2bMesh struct {
	mu          sync.Mutex
	runners     map[uint64]*Runner
	queues      map[uint64][]meshMessage
	drop        bool
	offline     map[uint64]bool
	partitioned map[uint64]bool
	maxEntries  int
}

type meshMessage struct {
	from uint64
	msg  raftpb.Message
}

func (m *m2bMesh) TrySend(sender metastore.Identity, _ [16]byte, _ uint64, message raftpb.Message) bool {
	wantNode := meta.NodeUID(fmt.Sprintf("node-%d", message.From))
	if sender.ReplicaID != message.From || sender.NodeUID != wantNode || sender.ClusterUID != "cluster-m2b" || sender.MetaGroupUID != "meta-m2b" {
		return false
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(message.Entries) > m.maxEntries {
		m.maxEntries = len(message.Entries)
	}
	if m.drop {
		return true
	}
	if m.partitioned[message.From] || m.partitioned[message.To] {
		return true
	}
	if m.offline[message.To] {
		return true
	}
	m.queues[message.To] = append(m.queues[message.To], meshMessage{from: message.From, msg: message})
	return true
}

func (m *m2bMesh) tickAndDeliver(ctx context.Context) error {
	m.mu.Lock()
	type activeRunner struct {
		runner *Runner
	}
	runners := make([]activeRunner, 0, len(m.runners))
	for id, runner := range m.runners {
		if !m.offline[id] && !m.partitioned[id] {
			runners = append(runners, activeRunner{runner: runner})
		}
	}
	m.mu.Unlock()
	for _, active := range runners {
		if err := active.runner.Tick(ctx); err != nil {
			return err
		}
	}
	for round := 0; round < 32; round++ {
		m.mu.Lock()
		var batch []meshMessage
		for to, queue := range m.queues {
			batch = append(batch, queue...)
			delete(m.queues, to)
		}
		m.mu.Unlock()
		if len(batch) == 0 {
			return nil
		}
		for _, item := range batch {
			m.mu.Lock()
			runner := m.runners[item.msg.To]
			m.mu.Unlock()
			if runner == nil {
				continue
			}
			if err := runner.Step(ctx, item.msg); err != nil {
				return fmt.Errorf("投递 %d→%d: %w", item.from, item.msg.To, err)
			}
		}
	}
	return fmt.Errorf("mesh 消息未在有界轮次内收敛")
}

func m2bReadyLeader(mesh *m2bMesh) *Runner {
	for replica, runner := range mesh.runners {
		status := runner.Status()
		if status.Enabled && status.Ready && status.Leader && status.LeaderID == replica {
			return runner
		}
	}
	return nil
}

func m2bWait(ctx context.Context, mesh *m2bMesh, predicate func() bool) error {
	for !predicate() {
		if err := mesh.tickAndDeliver(ctx); err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Millisecond):
		}
	}
	return nil
}

func m2bWaitStableLeader(ctx context.Context, mesh *m2bMesh, excluded uint64) (*Runner, error) {
	var candidate *Runner
	var term uint64
	stable := 0
	for stable < 4 {
		if err := mesh.tickAndDeliver(ctx); err != nil {
			return nil, err
		}
		current := m2bReadyLeader(mesh)
		if current == nil || current.identity.ReplicaID == excluded {
			candidate, stable = nil, 0
		} else if current == candidate && current.Status().Term == term {
			stable++
		} else {
			candidate, term, stable = current, current.Status().Term, 1
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(time.Millisecond):
		}
	}
	return candidate, nil
}

func m2bProposeCommitted(ctx context.Context, mesh *m2bMesh, leader *Runner, command meta.Command) error {
	proposal, err := leader.Propose(ctx, command)
	if err != nil {
		return err
	}
	for {
		select {
		case outcome := <-proposal.Done:
			return outcome.Err
		default:
		}
		if err := mesh.tickAndDeliver(ctx); err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Millisecond):
		}
	}
}

func m2bReadLinearizable(ctx context.Context, mesh *m2bMesh, runner *Runner, request ReadRequest) (ReadProof, error) {
	type response struct {
		proof ReadProof
		err   error
	}
	result := make(chan response, 1)
	go func() {
		proof, err := runner.ReadLinearizable(ctx, request)
		result <- response{proof: proof, err: err}
	}()
	for {
		select {
		case value := <-result:
			return value.proof, value.err
		default:
		}
		if err := mesh.tickAndDeliver(ctx); err != nil {
			return ReadProof{}, err
		}
		select {
		case value := <-result:
			return value.proof, value.err
		case <-ctx.Done():
			return ReadProof{}, ctx.Err()
		case <-time.After(time.Millisecond):
		}
	}
}

func m2bVerifyRF3RecoveryState(t *testing.T, ctx context.Context, runner *Runner, node meta.NodeUID, oldRunID [16]byte) {
	t.Helper()
	if runner.Status().RunID == oldRunID {
		t.Fatalf("副本 %d 重开后仍使用旧 RunID", runner.identity.ReplicaID)
	}
	readNode, err := runner.ReadLocal(ctx, metastore.Query{Kind: metastore.QueryNode, NodeUID: node})
	if err != nil || !readNode.Value.Found || readNode.Value.Node == nil || readNode.Value.Node.UID != node {
		t.Fatalf("副本 %d 重开后缺少节点 %s: value=%+v err=%v", runner.identity.ReplicaID, node, readNode.Value, err)
	}
	stateMeta, err := runner.store.Meta()
	if err != nil {
		t.Fatalf("副本 %d 重开后读取 StateMeta 失败: %v", runner.identity.ReplicaID, err)
	}
	if !reflect.DeepEqual(stateMeta.ConfState.Voters, []uint64{1, 2, 3}) {
		t.Fatalf("副本 %d ConfState 未恢复固定三副本: %+v", runner.identity.ReplicaID, stateMeta.ConfState)
	}
	actionID := meta.ActionID("register-" + node)
	action, err := runner.ReadLocal(ctx, metastore.Query{Kind: metastore.QueryAction, ActionID: actionID})
	if err != nil || !action.Value.Found || action.Value.Action == nil || action.Value.Action.AuditSequence == 0 {
		t.Fatalf("副本 %d 重开后缺少 Action %s: value=%+v err=%v", runner.identity.ReplicaID, actionID, action.Value, err)
	}
	audit, err := runner.ReadLocal(ctx, metastore.Query{Kind: metastore.QueryAudit, AuditSequence: action.Value.Action.AuditSequence})
	if err != nil || !audit.Value.Found || audit.Value.Audit == nil || audit.Value.Audit.Context.ActionID != actionID || audit.Value.Audit.Result.NodeUID != node {
		t.Fatalf("副本 %d 重开后 Action/Audit 链不完整: action=%+v audit=%+v err=%v", runner.identity.ReplicaID, action.Value, audit.Value, err)
	}
}

func TestMetaRaftRF3RequiresQuorumForLinearRead(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	mesh := &m2bMesh{runners: make(map[uint64]*Runner), queues: make(map[uint64][]meshMessage)}
	for replica := uint64(1); replica <= 3; replica++ {
		identity := m2bRF3Identity(replica)
		runner, err := Open(Options{DataDir: fmt.Sprintf("%s\\rf3-%d", t.TempDir(), replica), Identity: identity, Transport: mesh, ManualTicks: true})
		if err != nil {
			t.Fatalf("打开 RF3 副本 %d: %v", replica, err)
		}
		defer runner.Close(context.Background())
		mesh.runners[replica] = runner
	}

	var leader *Runner
	if err := m2bWait(ctx, mesh, func() bool {
		leader = m2bReadyLeader(mesh)
		return leader != nil
	}); err != nil {
		t.Fatalf("等待 RF3 真实 ready leader: %v", err)
	}

	request := ReadRequest{RequestID: [16]byte{1}, Query: metastore.Query{Kind: metastore.QueryMeta}}
	result := make(chan error, 1)
	go func() {
		proof, err := leader.ReadLinearizable(ctx, request)
		if err == nil && (proof.ReadIndex == 0 || proof.AppliedIndex < proof.ReadIndex || proof.CommitIndex < proof.ReadIndex || !proof.Value.Found) {
			err = fmt.Errorf("ReadIndex 证明不完整: %+v", proof)
		}
		result <- err
	}()
	for i := 0; i < 40; i++ {
		if err := mesh.tickAndDeliver(ctx); err != nil {
			t.Fatalf("驱动 quorum ReadIndex: %v", err)
		}
		select {
		case err := <-result:
			if err != nil {
				t.Fatalf("quorum 线性读取失败: %v", err)
			}
			goto quorumReadOK
		default:
		}
	}
	t.Fatal("RF3 已有 quorum 时 ReadIndex 未完成")

quorumReadOK:
	mesh.mu.Lock()
	mesh.drop = true
	mesh.mu.Unlock()
	noQuorum, cancelNoQuorum := context.WithCancel(ctx)
	defer cancelNoQuorum()
	noQuorumResult := make(chan error, 1)
	go func() {
		_, err := leader.ReadLinearizable(noQuorum, ReadRequest{RequestID: [16]byte{2}, Query: metastore.Query{Kind: metastore.QueryMeta}})
		noQuorumResult <- err
	}()
	for i := 0; i < 8; i++ {
		if err := leader.Tick(ctx); err != nil {
			t.Fatalf("无 quorum 时推进 leader: %v", err)
		}
	}
	select {
	case err := <-noQuorumResult:
		if err == nil {
			t.Fatal("失去多数派的旧 leader 错误返回线性读取")
		}
	case <-time.After(20 * time.Millisecond):
		cancelNoQuorum()
		if err := <-noQuorumResult; err == nil {
			t.Fatal("取消后的无 quorum 读取不应成功")
		}
	}
}

func TestMetaRaftRF3CatchesUpLaggingReplicaInBoundedEntryBatches(t *testing.T) {
	// 本用例验证300条真实持久提交后的追平及批次硬界，不是延迟SLO。
	// race模式的额外开销独立于生产请求预算；保留完整提交数量与追平断言。
	ctx, cancel := context.WithTimeout(context.Background(), 180*time.Second)
	defer cancel()
	mesh := &m2bMesh{runners: make(map[uint64]*Runner), queues: make(map[uint64][]meshMessage), offline: make(map[uint64]bool)}
	for replica := uint64(1); replica <= 3; replica++ {
		runner, err := Open(Options{DataDir: fmt.Sprintf("%s\\catchup-%d", t.TempDir(), replica), Identity: m2bRF3Identity(replica), Transport: mesh, ManualTicks: true})
		if err != nil {
			t.Fatalf("打开 catch-up 副本 %d: %v", replica, err)
		}
		defer runner.Close(context.Background())
		mesh.runners[replica] = runner
	}
	var leader *Runner
	if err := m2bWait(ctx, mesh, func() bool {
		leader = m2bReadyLeader(mesh)
		return leader != nil
	}); err != nil {
		t.Fatalf("等待 catch-up 真实 ready leader: %v", err)
	}
	laggingID := uint64(3)
	if leader.identity.ReplicaID == laggingID {
		laggingID = 2
	}
	mesh.mu.Lock()
	mesh.offline[laggingID] = true
	mesh.mu.Unlock()
	for i := 0; i < 300; i++ {
		command := m2bRegisterNodeCommand(meta.NodeUID(fmt.Sprintf("catchup-%03d", i)), 18000+i)
		if err := m2bProposeCommitted(ctx, mesh, leader, command); err != nil {
			t.Fatalf("第 %d 个提议未实际提交: %v", i, err)
		}
	}
	mesh.mu.Lock()
	mesh.offline[laggingID] = false
	mesh.mu.Unlock()
	lagging := mesh.runners[laggingID]
	for {
		if err := mesh.tickAndDeliver(ctx); err != nil {
			t.Fatalf("落后副本追平: %v", err)
		}
		if lagging.Status().AppliedIndex >= leader.Status().CommitIndex {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatalf("落后副本未追至 leader commit: lagging=%+v leader=%+v", lagging.Status(), leader.Status())
		default:
		}
	}
	mesh.mu.Lock()
	maxEntries := mesh.maxEntries
	mesh.mu.Unlock()
	if maxEntries > 256 {
		t.Fatalf("传输出现超过硬界的 Append entries 批次: max=%d", maxEntries)
	}
	last, err := lagging.ReadLocal(ctx, metastore.Query{Kind: metastore.QueryNode, NodeUID: "catchup-299"})
	if err != nil || !last.Value.Found {
		t.Fatalf("落后副本追平后未应用最后一个登记: found=%v err=%v", last.Value.Found, err)
	}
}

func TestMetaRaftRF3FailoverPendingReadCatchupAndReopen(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Second)
	defer cancel()
	root := t.TempDir()
	mesh := &m2bMesh{
		runners:     make(map[uint64]*Runner),
		queues:      make(map[uint64][]meshMessage),
		offline:     make(map[uint64]bool),
		partitioned: make(map[uint64]bool),
	}
	dataDirs := make(map[uint64]string, 3)
	oldRunIDs := make(map[uint64][16]byte, 3)
	for replica := uint64(1); replica <= 3; replica++ {
		dataDir := filepath.Join(root, fmt.Sprintf("failover-%d", replica))
		runner, err := Open(Options{DataDir: dataDir, Identity: m2bRF3Identity(replica), Transport: mesh, ManualTicks: true})
		if err != nil {
			t.Fatalf("打开 RF3 副本 %d: %v", replica, err)
		}
		mesh.runners[replica] = runner
		dataDirs[replica] = dataDir
		oldRunIDs[replica] = runner.Status().RunID
	}
	t.Cleanup(func() {
		for _, runner := range mesh.runners {
			_ = runner.Close(context.Background())
		}
	})
	if err := m2bWait(ctx, mesh, func() bool { return m2bReadyLeader(mesh) != nil }); err != nil {
		t.Fatalf("RF3 bootstrap 未形成 quorum leader: %v", err)
	}
	oldLeader := m2bReadyLeader(mesh)
	baseline := meta.NodeUID("failover-baseline")
	if err := m2bProposeCommitted(ctx, mesh, oldLeader, m2bRegisterNodeCommand(baseline, 19001)); err != nil {
		t.Fatalf("提交故障前 baseline: %v", err)
	}

	oldID := oldLeader.identity.ReplicaID
	mesh.mu.Lock()
	mesh.partitioned[oldID] = true
	mesh.mu.Unlock()

	pendingCtx, cancelPending := context.WithCancel(ctx)
	pending, err := oldLeader.Propose(pendingCtx, m2bRegisterNodeCommand("failover-uncertain", 19002))
	if err != nil {
		cancelPending()
		t.Fatalf("隔离后本地 Raft 未接纳 pending 提议: %v", err)
	}
	if oldLeader.Status().PendingProposals == 0 {
		cancelPending()
		t.Fatal("提议返回后没有观察到 pending proposal")
	}

	readCtx, cancelRead := context.WithCancel(ctx)
	defer cancelRead()
	readResult := make(chan error, 1)
	go func() {
		proof, readErr := oldLeader.ReadLinearizable(readCtx, ReadRequest{RequestID: [16]byte{0x71}, Query: metastore.Query{Kind: metastore.QueryNode, NodeUID: baseline}})
		if readErr == nil && (proof.ReadIndex == 0 || proof.AppliedIndex < proof.ReadIndex || proof.Value.Node == nil || proof.Value.Node.UID != baseline) {
			readErr = fmt.Errorf("旧 leader 返回无效线性读取证明: %+v", proof)
		}
		readResult <- readErr
	}()
	readFailed := false
	var oldReadErr error
	for i := 0; i < 200 && oldLeader.Status().PendingReads == 0; i++ {
		select {
		case readErr := <-readResult:
			oldReadErr, readFailed = readErr, true
			i = 200
		case <-ctx.Done():
			t.Fatalf("等待旧 leader ReadIndex pending 超时: %v", ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}
	if !readFailed {
		cancelRead()
		select {
		case oldReadErr = <-readResult:
			readFailed = true
		case <-ctx.Done():
			t.Fatalf("取消后的旧 leader ReadIndex 未返回: %v", ctx.Err())
		}
	}
	if oldReadErr == nil {
		t.Fatal("失联旧 leader 的线性读取意外成功")
	}

	cancelPending()
	select {
	case outcome := <-pending.Done:
		if outcome.Err == nil || !errors.Is(outcome.Err, ErrUnknown) {
			t.Fatalf("取消已接纳的未决提议应返回 UNKNOWN，得到 %+v", outcome)
		}
	case <-ctx.Done():
		t.Fatalf("取消后的已接纳提议未收敛: %v", ctx.Err())
	}

	newCandidateID := oldID%3 + 1
	if err := mesh.runners[newCandidateID].Campaign(ctx); err != nil {
		t.Fatalf("触发 2/3 新 leader 选举: %v", err)
	}
	newLeader, err := m2bWaitStableLeader(ctx, mesh, oldID)
	if err != nil {
		t.Fatalf("隔离旧 leader 后 2/3 未选出新 leader: %v", err)
	}
	readCtxNew, cancelNewRead := context.WithTimeout(ctx, 8*time.Second)
	proof, readErr := m2bReadLinearizable(readCtxNew, mesh, newLeader, ReadRequest{RequestID: [16]byte{0x72}, Query: metastore.Query{Kind: metastore.QueryNode, NodeUID: baseline}})
	cancelNewRead()
	if readErr != nil || !proof.Value.Found || proof.Value.Node == nil || proof.Value.Node.UID != baseline {
		t.Fatalf("新 2/3 leader 未读到已提交 baseline: proof=%+v err=%v leader=%+v", proof, readErr, newLeader.Status())
	}
	committedNode := meta.NodeUID("failover-committed")
	if err := m2bProposeCommitted(ctx, mesh, newLeader, m2bRegisterNodeCommand(committedNode, 19003)); err != nil {
		t.Fatalf("新 leader 提交登记: %v", err)
	}

	mesh.mu.Lock()
	delete(mesh.partitioned, oldID)
	mesh.mu.Unlock()
	if err := m2bWait(ctx, mesh, func() bool {
		for _, runner := range mesh.runners {
			if runner.Status().AppliedIndex < newLeader.Status().CommitIndex {
				return false
			}
		}
		return true
	}); err != nil {
		t.Fatalf("旧 leader 恢复后未追平新 leader commit: %v old=%+v new=%+v", err, oldLeader.Status(), newLeader.Status())
	}
	for replica, runner := range mesh.runners {
		for _, node := range []meta.NodeUID{baseline, committedNode} {
			read, err := runner.ReadLocal(ctx, metastore.Query{Kind: metastore.QueryNode, NodeUID: node})
			if err != nil || !read.Value.Found {
				t.Fatalf("副本 %d 追平后缺少 %s: value=%+v err=%v", replica, node, read.Value, err)
			}
		}
	}

	for replica, runner := range mesh.runners {
		if err := runner.Close(ctx); err != nil {
			t.Fatalf("关闭副本 %d 重开前: %v", replica, err)
		}
	}
	mesh.mu.Lock()
	mesh.runners = make(map[uint64]*Runner)
	mesh.queues = make(map[uint64][]meshMessage)
	mesh.mu.Unlock()
	for replica := uint64(1); replica <= 3; replica++ {
		runner, err := Open(Options{DataDir: dataDirs[replica], Identity: m2bRF3Identity(replica), Transport: mesh, ManualTicks: true})
		if err != nil {
			t.Fatalf("同目录重开副本 %d: %v", replica, err)
		}
		mesh.mu.Lock()
		mesh.runners[replica] = runner
		mesh.mu.Unlock()
	}
	if err := m2bWait(ctx, mesh, func() bool {
		if m2bReadyLeader(mesh) == nil {
			return false
		}
		for _, runner := range mesh.runners {
			if !runner.Status().Ready {
				return false
			}
		}
		return true
	}); err != nil {
		t.Fatalf("三副本 WAL 恢复后未重新 ready: %v", err)
	}
	for replica, runner := range mesh.runners {
		m2bVerifyRF3RecoveryState(t, ctx, runner, baseline, oldRunIDs[replica])
		m2bVerifyRF3RecoveryState(t, ctx, runner, committedNode, oldRunIDs[replica])
	}
}

func m2bRF3Identity(replica uint64) metastore.Identity {
	identity := m2bIdentity(replica)
	identity.InitialPeers = []metastore.Peer{
		{NodeUID: "node-1", ReplicaID: 1},
		{NodeUID: "node-2", ReplicaID: 2},
		{NodeUID: "node-3", ReplicaID: 3},
	}
	identity.DevelopmentSingleNode = false
	return identity
}
