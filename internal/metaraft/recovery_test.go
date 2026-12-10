package metaraft

import (
	"context"
	"crypto/sha256"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metalog"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/queue"
	"go.etcd.io/raft/v3/raftpb"
)

func TestValidateRecoveredBootstrapChecksOnlyCommittedGenesis(t *testing.T) {
	var persisted, other [32]byte
	persisted[0] = 1
	other[0] = 2
	genesis := func(digest [32]byte, index uint64) raftpb.Entry {
		data, err := metalog.Encode(metalog.Frame{
			Scope:        metalog.Scope{ClusterUID: "cluster-a", MetaGroupUID: "meta-a"},
			InitialPeers: []uint64{1},
			Command:      meta.Command{Kind: meta.CmdGenesis, ClusterUID: "cluster-a", MetaGroupUID: "meta-a", Genesis: &meta.GenesisInput{FormatVersion: 1, BootstrapDigest: digest}},
		})
		if err != nil {
			t.Fatal(err)
		}
		return raftpb.Entry{Type: raftpb.EntryNormal, Index: index, Term: 1, Data: data}
	}
	conf := raftpb.Entry{Type: raftpb.EntryConfChange, Index: 1, Term: 1}
	tests := []struct {
		name     string
		commit   uint64
		entries  []raftpb.Entry
		expect   [32]byte
		mismatch bool
	}{
		{name: "matching_nonzero", commit: 2, entries: []raftpb.Entry{conf, genesis(persisted, 2)}, expect: persisted},
		{name: "committed_nonzero_mismatch", commit: 2, entries: []raftpb.Entry{conf, genesis(persisted, 2)}, expect: other, mismatch: true},
		{name: "zero_expected_does_not_wildcard", commit: 2, entries: []raftpb.Entry{conf, genesis(persisted, 2)}, mismatch: true},
		{name: "matching_zero", commit: 2, entries: []raftpb.Entry{conf, genesis([32]byte{}, 2)}},
		{name: "zero_persisted_does_not_wildcard", commit: 2, entries: []raftpb.Entry{conf, genesis([32]byte{}, 2)}, expect: persisted, mismatch: true},
		{name: "uncommitted_mismatch_ignored", commit: 1, entries: []raftpb.Entry{conf, genesis(persisted, 2)}, expect: other},
		{name: "later_committed_genesis_mismatch", commit: 3, entries: []raftpb.Entry{conf, genesis(persisted, 2), genesis(other, 3)}, expect: persisted, mismatch: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateRecoveredBootstrap(metastore.RecoveredLog{Entries: tt.entries, HardState: raftpb.HardState{Commit: tt.commit}}, tt.expect)
			if tt.mismatch && !errors.Is(err, ErrBootstrapMismatch) {
				t.Fatalf("期望启动清单错配错误，得到 %v", err)
			}
			if !tt.mismatch && err != nil {
				t.Fatalf("不应拒绝恢复: %v", err)
			}
		})
	}
}

func TestValidateRecoveredInitialCatalogRequiresCommittedGenesisDirectory(t *testing.T) {
	identity := m2bIdentity(1)
	catalog := meta.InitialCatalog{
		ClusterUID: identity.ClusterUID, MetaGroupUID: identity.MetaGroupUID,
		DevelopmentSingleNode: true, DevelopmentSingleHost: true,
		Members: []meta.InitialCatalogMember{{NodeUID: identity.NodeUID, ReplicaID: identity.ReplicaID, Endpoint: "127.0.0.1:19001", SAN: "127.0.0.1", Fingerprint: [32]byte{1}, FaultDomain: "development-single-host", Roles: meta.NodeRoleController | meta.NodeRoleData}},
	}
	digest, err := catalog.Digest()
	if err != nil {
		t.Fatal(err)
	}
	makeGenesis := func(includeCatalog bool) raftpb.Entry {
		genesisCatalog := (*meta.InitialCatalog)(nil)
		if includeCatalog {
			clone := catalog.Clone()
			genesisCatalog = &clone
		}
		data, encodeErr := metalog.Encode(metalog.Frame{
			Scope:        metalog.Scope{ClusterUID: identity.ClusterUID, MetaGroupUID: identity.MetaGroupUID},
			InitialPeers: identity.PeerIDs(),
			Command:      meta.Command{Kind: meta.CmdGenesis, ClusterUID: identity.ClusterUID, MetaGroupUID: identity.MetaGroupUID, Genesis: &meta.GenesisInput{FormatVersion: 1, BootstrapDigest: digest, InitialCatalog: genesisCatalog}},
		})
		if encodeErr != nil {
			t.Fatal(encodeErr)
		}
		return raftpb.Entry{Type: raftpb.EntryNormal, Index: 2, Term: 1, Data: data}
	}
	conf := raftpb.Entry{Type: raftpb.EntryConfChange, Index: 1, Term: 1}
	tests := []struct {
		name    string
		genesis raftpb.Entry
		wantErr bool
	}{
		{name: "完整目录", genesis: makeGenesis(true)},
		{name: "提交Genesis缺目录", genesis: makeGenesis(false), wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			prepared, err := validateRecoveredInitialCatalog(metastore.RecoveredLog{Entries: []raftpb.Entry{conf, tt.genesis}, HardState: raftpb.HardState{Commit: 2}}, &catalog, identity, digest)
			if prepared {
				t.Fatal("缺少已提交目录启用动作不得进入预置目录恢复")
			}
			if tt.wantErr && !errors.Is(err, ErrBootstrapMismatch) {
				t.Fatalf("期望目录缺失拒绝，得到 %v", err)
			}
			if !tt.wantErr && err != nil {
				t.Fatalf("不应拒绝完整目录: %v", err)
			}
		})
	}
	if _, err := validateRecoveredInitialCatalog(metastore.RecoveredLog{Entries: []raftpb.Entry{conf}, HardState: raftpb.HardState{Commit: 1}}, &catalog, identity, digest); err != nil {
		t.Fatalf("未提交Genesis不应被目录校验拒绝: %v", err)
	}
}

func m2bCommitRF1(t *testing.T, ctx context.Context, r *Runner, command meta.Command) meta.Result {
	t.Helper()
	p, err := r.Propose(ctx, command)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case out := <-p.Done:
		if out.Err != nil {
			t.Fatal(out.Err)
		}
		return out.Result
	case <-ctx.Done():
		t.Fatal(ctx.Err())
		return meta.Result{}
	}
}

func TestMetaRaftRF1QueuePolicyActionsAndAuditsSurviveFreshRun(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	o := Options{DataDir: filepath.Join(t.TempDir(), "full-rf1"), Identity: m2bIdentity(1), ManualTicks: true}
	r, err := Open(o)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = r.Close(context.Background()) }()
	if err = m2bElectUntilReady(ctx, r, 1); err != nil {
		t.Fatal(err)
	}
	for i, uid := range []meta.NodeUID{"queue-node-a", "queue-node-b", "queue-node-c"} {
		if result := m2bCommitRF1(t, ctx, r, m2bRegisterNodeCommand(uid, 22000+i)); result.Code != meta.CodeApplied {
			t.Fatalf("节点登记被拒: %+v", result)
		}
	}
	create := meta.Command{Kind: meta.CmdCreateQueue, ClusterUID: o.Identity.ClusterUID, MetaGroupUID: o.Identity.MetaGroupUID,
		Admin: &meta.AdminContext{ActionID: "create-queue", Principal: "operator", Reason: "创建队列"},
		CreateQueue: &meta.CreateQueueInput{Definition: meta.QueueDefinition{UID: "queue-rf1", Name: "queue-name", Revision: 1,
			Policy: queue.DefaultTaskPolicy(1), RF: 3, LifecycleEpoch: 1, Mode: queue.ModeCreating, Partitions: []queue.PartitionUID{"partition-rf1"}},
			Partitions: []meta.PartitionDefinition{{UID: "partition-rf1", QueueUID: "queue-rf1", OwnerGroupUID: "owner-data", PlacementEpoch: 1, State: meta.PartitionCreating,
				Replicas: []meta.ReplicaPlacement{{NodeUID: "queue-node-a", ReplicaID: 11}, {NodeUID: "queue-node-b", ReplicaID: 12}, {NodeUID: "queue-node-c", ReplicaID: 13}}}}}}
	first := m2bCommitRF1(t, ctx, r, create)
	if first.Code != meta.CodeApplied || first.AuditSequence != 4 || first.Revision != 1 {
		t.Fatalf("队列创建结果: %+v", first)
	}
	update := meta.Command{Kind: meta.CmdUpdateQueuePolicy, ClusterUID: o.Identity.ClusterUID, MetaGroupUID: o.Identity.MetaGroupUID,
		Admin:             &meta.AdminContext{ActionID: "policy-queue", Principal: "operator", Reason: "变更策略"},
		UpdateQueuePolicy: &meta.UpdateQueuePolicyInput{QueueUID: "queue-rf1", ExpectedRevision: 1, Policy: queue.DefaultTaskPolicy(2)}}
	if result := m2bCommitRF1(t, ctx, r, update); result.Code != meta.CodeApplied || result.Revision != 2 || result.AuditSequence != 5 {
		t.Fatalf("策略CAS结果: %+v", result)
	}
	queries := []metastore.Query{{Kind: metastore.QueryQueue, QueueUID: "queue-rf1"}, {Kind: metastore.QueryPartition, PartitionUID: "partition-rf1"},
		{Kind: metastore.QueryQueueName, Name: "queue-name"}, {Kind: metastore.QueryAction, ActionID: "create-queue"}, {Kind: metastore.QueryAction, ActionID: "policy-queue"}}
	for seq := uint64(1); seq <= 5; seq++ {
		queries = append(queries, metastore.Query{Kind: metastore.QueryAudit, AuditSequence: seq})
	}
	before := make([]metastore.ReadValue, len(queries))
	for i, query := range queries {
		read, err := r.ReadLocal(ctx, query)
		if err != nil || !read.Value.Found {
			t.Fatalf("缺少初始关联: %+v %v", query, err)
		}
		before[i] = read.Value.Clone()
		before[i].Meta.AppliedPosition = queue.Position{}
	}
	oldRun := r.Status().RunID
	oldDB := filepath.Join(r.directory.RunDir(), "state.db")
	if err = r.Close(ctx); err != nil {
		t.Fatal(err)
	}
	bytes, err := os.ReadFile(oldDB)
	if err != nil {
		t.Fatal(err)
	}
	oldHash := sha256.Sum256(bytes)
	r, err = Open(o)
	if err != nil {
		t.Fatal(err)
	}
	if err = m2bElectUntilReady(ctx, r, 1); err != nil {
		t.Fatal(err)
	}
	if r.Status().RunID == oldRun {
		t.Fatal("重开未使用新 RunID")
	}
	state, err := r.store.Meta()
	if err != nil || !reflect.DeepEqual(state.ConfState.Voters, []uint64{1}) {
		t.Fatalf("恢复未应用真实 ConfState: %+v %v", state, err)
	}
	for i, query := range queries {
		read, err := r.ReadLocal(ctx, query)
		read.Value.Meta.AppliedPosition = queue.Position{}
		if err != nil || !reflect.DeepEqual(read.Value, before[i]) {
			t.Fatalf("WAL重建改变对象/回执/审计: %+v\n%+v\n%+v err=%v", query, read.Value, before[i], err)
		}
	}
	replay := m2bCommitRF1(t, ctx, r, create)
	if replay.Code != meta.CodeAlreadyApplied || replay.AuditSequence != first.AuditSequence || replay.Revision != first.Revision {
		t.Fatalf("历史action重放未保持首次事实: %+v", replay)
	}
	read, err := r.ReadLocal(ctx, metastore.Query{Kind: metastore.QueryQueue, QueueUID: "queue-rf1"})
	if err != nil || read.Value.Queue.Revision != 2 || read.Value.Queue.Policy.PolicyVersion != 2 || read.Value.Queue.Mode != queue.ModeCreating {
		t.Fatalf("重放损坏当前队列策略或擅自激活: %+v %v", read, err)
	}
	bytes, err = os.ReadFile(oldDB)
	if err != nil || sha256.Sum256(bytes) != oldHash {
		t.Fatalf("旧派生DB被重开覆盖: %v", err)
	}
}

func TestMetaRaftRecoveryAllowsRepeatedPreApplyGenesis(t *testing.T) {
	identity := m2bIdentity(1)
	root := filepath.Join(t.TempDir(), "repeated-genesis")
	dir, err := metastore.OpenDirectory(root, identity)
	if err != nil {
		t.Fatal(err)
	}
	wal, recovered, err := metastore.OpenWAL(dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !recovered.New {
		t.Fatal("测试目录预期为空 WAL")
	}
	bootstrapChange := raftpb.ConfChange{Type: raftpb.ConfChangeAddNode, NodeID: 1}
	conf, err := bootstrapChange.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	genesis, err := metalog.Encode(metalog.Frame{
		Scope:        metalog.Scope{ClusterUID: identity.ClusterUID, MetaGroupUID: identity.MetaGroupUID},
		InitialPeers: identity.PeerIDs(),
		Command: meta.Command{Kind: meta.CmdGenesis, ClusterUID: identity.ClusterUID, MetaGroupUID: identity.MetaGroupUID,
			Genesis: &meta.GenesisInput{FormatVersion: 1}},
	})
	if err != nil {
		t.Fatal(err)
	}
	registered, err := metalog.Encode(metalog.Frame{
		Scope:   metalog.Scope{ClusterUID: identity.ClusterUID, MetaGroupUID: identity.MetaGroupUID},
		Origin:  metalog.Origin{ReplicaID: 1, RunID: [16]byte{1}, Sequence: 1},
		Command: m2bRegisterNodeCommand("node-registered-before-repeat", 17101),
	})
	if err != nil {
		t.Fatal(err)
	}
	entries := []raftpb.Entry{
		{Type: raftpb.EntryConfChange, Term: 1, Index: 1, Data: conf},
		{Type: raftpb.EntryNormal, Term: 1, Index: 2, Data: genesis},
		{Type: raftpb.EntryNormal, Term: 1, Index: 3, Data: registered},
		{Type: raftpb.EntryNormal, Term: 2, Index: 4, Data: append([]byte(nil), genesis...)},
	}
	if err = wal.Persist(raftpb.HardState{Term: 2, Commit: 4}, entries); err != nil {
		t.Fatalf("写入重复 Genesis recovery fixture: %v", err)
	}
	if err = wal.Close(); err != nil {
		t.Fatal(err)
	}
	if err = dir.Close(); err != nil {
		t.Fatal(err)
	}
	runner, err := Open(Options{DataDir: root, Identity: identity, ManualTicks: true})
	if err != nil {
		t.Fatalf("重复 Genesis 的有效 WAL 重开失败: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	defer runner.Close(context.Background())
	if err = m2bElectUntilReady(ctx, runner, 1); err != nil {
		t.Fatalf("重复 Genesis 的 WAL 未恢复 ready: %v; status=%+v", err, runner.Status())
	}
	if got := runner.Status().AppliedIndex; got < 4 {
		t.Fatalf("重复 Genesis recovery 未完整重放提交后缀: applied=%d want>=4", got)
	}
	local, err := runner.ReadLocal(ctx, metastore.Query{Kind: metastore.QueryNode, NodeUID: "node-registered-before-repeat"})
	if err != nil || !local.Value.Found || local.Value.Node == nil || local.Value.Node.State != meta.NodeJoining {
		t.Fatalf("重复 Genesis 后业务对象未保留: value=%+v err=%v", local.Value, err)
	}
	metaRead, err := runner.ReadLocal(ctx, metastore.Query{Kind: metastore.QueryMeta})
	if err != nil || metaRead.Value.Meta.GenesisPosition.Index != 2 || metaRead.Value.Meta.AppliedPosition.Index < 4 {
		t.Fatalf("重复 Genesis 覆盖初始 Genesis 位置或未推进应用位置: meta=%+v err=%v", metaRead.Value.Meta, err)
	}
}

func TestMetaRaftRF1GenesisRecoversFromAuthoritativeWAL(t *testing.T) {
	identity := m2bIdentity(1)
	options := Options{DataDir: t.TempDir() + `\rf1`, Identity: identity, ManualTicks: true}
	runner, err := Open(options)
	if err != nil {
		t.Fatalf("打开 RF1: %#v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err = m2bElectUntilReady(ctx, runner, 1); err != nil {
		t.Fatalf("RF1 未完成 Genesis/ready: %v; status=%+v", err, runner.Status())
	}
	proposal, err := runner.Propose(ctx, m2bRegisterNodeCommand("node-registered", 17001))
	if err != nil {
		t.Fatalf("RF1 leader 接纳节点登记: %v", err)
	}
	for {
		select {
		case outcome := <-proposal.Done:
			if outcome.Err != nil {
				t.Fatalf("RF1 节点登记未提交: %v", outcome.Err)
			}
			goto proposed
		default:
		}
		if err = runner.Tick(ctx); err != nil {
			t.Fatalf("推进 RF1 提议: %v", err)
		}
	}

proposed:
	request := ReadRequest{RequestID: [16]byte{1}, Query: metastore.Query{Kind: metastore.QueryNode, NodeUID: "node-registered"}}
	readDone := make(chan struct {
		proof ReadProof
		err   error
	}, 1)
	go func() {
		proof, err := runner.ReadLinearizable(ctx, request)
		readDone <- struct {
			proof ReadProof
			err   error
		}{proof, err}
	}()
	var proof ReadProof
	for {
		select {
		case result := <-readDone:
			proof, err = result.proof, result.err
			goto readDoneLabel
		default:
		}
		if err = runner.Tick(ctx); err != nil {
			t.Fatalf("推进 RF1 ReadIndex: %v", err)
		}
	}
readDoneLabel:
	if err != nil || !proof.Value.Found || proof.Value.Node == nil || proof.Value.Node.UID != "node-registered" || proof.ReadIndex == 0 || proof.AppliedIndex < proof.ReadIndex || proof.CommitIndex < proof.ReadIndex {
		t.Fatalf("RF1 登记线性读不完整: proof=%+v err=%v", proof, err)
	}
	if err = runner.Close(ctx); err != nil {
		t.Fatalf("关闭 RF1: %v", err)
	}
	runner, err = Open(options)
	if err != nil {
		t.Fatalf("从 WAL 重开 RF1: %v", err)
	}
	defer runner.Close(context.Background())
	if err = m2bElectUntilReady(ctx, runner, 1); err != nil {
		t.Fatalf("重开后未恢复: %v; status=%+v", err, runner.Status())
	}
	local, err := runner.ReadLocal(ctx, metastore.Query{Kind: metastore.QueryNode, NodeUID: "node-registered"})
	if err != nil || !local.Value.Found || local.Value.Node == nil || local.Value.Node.UID != "node-registered" || local.AppliedIndex == 0 {
		t.Fatalf("WAL 重建的登记状态缺失: read=%+v err=%v", local, err)
	}
}
