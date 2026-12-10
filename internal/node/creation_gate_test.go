package node

import (
	"errors"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metaraft"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/partition"
	"github.com/dong123444/RivetMQ/internal/queue"
	"go.etcd.io/raft/v3/raftpb"
)

func gateFixture(t *testing.T) (*creationGate, partition.CreationAdmission, metaraft.ReadProof, *time.Time) {
	t.Helper()
	now := time.Now()
	scope := logcodec.Scope{ClusterUID: "c", QueueUID: "q", PartitionUID: "p", OwnerGroupUID: "g"}
	run, boot, nonce := [16]byte{1}, [16]byte{2}, [16]byte{3}
	g := newCreationGate(scope, "m", "a", 11, boot, func() time.Time { return now })
	admission := partition.CreationAdmission{Scope: scope, RunID: run, LifecycleEpoch: 1, RuntimeEpoch: 1}
	definition := meta.QueueDefinition{UID: "q", Name: "q", Revision: 2, Policy: queue.DefaultTaskPolicy(1), RF: 3, LifecycleEpoch: 1, Mode: queue.ModeActive, Partitions: []queue.PartitionUID{"p"}}
	part := meta.PartitionDefinition{UID: "p", QueueUID: "q", OwnerGroupUID: "g", PlacementEpoch: 1, State: meta.PartitionActive, Replicas: []meta.ReplicaPlacement{{NodeUID: "a", ReplicaID: 11}, {NodeUID: "b", ReplicaID: 12}, {NodeUID: "c", ReplicaID: 13}}}
	digest, err := meta.GenesisDigest(scope, []uint64{11, 12, 13})
	if err != nil {
		t.Fatal(err)
	}
	topology := &metastore.QueueTopology{Definition: definition, Partitions: []meta.PartitionDefinition{part}, Creation: &meta.CreationRecord{QueueUID: "q", AttemptID: meta.AttemptID{4}, Number: 1, DefinitionRevision: 1, PlanDigest: [32]byte{9}, TargetCount: 3}}
	for i, uid := range []meta.NodeUID{"a", "b", "c"} {
		topology.Nodes = append(topology.Nodes, meta.NodeRecord{UID: uid, Revision: 2, State: meta.NodeActive, Endpoints: meta.EndpointSet{Raft: "127.0.0.1:9000"}, Binding: meta.CertificateBinding{SAN: "127.0.0.1", Fingerprint: [32]byte{byte(i + 1)}}})
		topology.Receipts = append(topology.Receipts, meta.ReplicaReadiness{AttemptID: meta.AttemptID{4}, Scope: scope, NodeUID: uid, ReplicaID: uint64(11 + i), PlacementEpoch: 1, BootID: [16]byte{byte(i + 1)}, RunID: [16]byte{byte(i + 1)}, Nonce: [16]byte{byte(i + 1)}, RuntimeEpoch: 1, CommitIndex: 10, AppliedIndex: 10, PersistedIndex: 10, GenesisPosition: queue.Position{Index: 4}, AppliedTerm: 1, GenesisDigest: digest, ConfState: raftpb.ConfState{Voters: []uint64{11, 12, 13}}, Enabled: true, RebuildComplete: true})
	}
	proof := metaraft.ReadProof{RequestID: nonce, ClusterUID: "c", MetaGroupUID: "m", ReplicaID: 1, RunID: [16]byte{5}, ReadIndex: 20, ObservedTerm: 2, CommitIndex: 20, AppliedIndex: 20, Value: metastore.ReadValue{Found: true, Topology: topology}}
	if err := g.beginProof(nonce, run, 1, now); err != nil {
		t.Fatal(err)
	}
	return g, admission, proof, &now
}

func TestCreationGateNeedsProofAtActualSynchronousAppend(t *testing.T) {
	g, admission, proof, now := gateFixture(t)
	calls := 0
	appendEntry := func() error { calls++; return nil }
	if err := g.Admit(admission, appendEntry); err == nil || calls != 0 {
		t.Fatal("无证明时执行了append")
	}
	if err := g.installProof([16]byte{2}, admission.RunID, 1, *now, proof); err != nil {
		t.Fatalf("完整ACTIVE证明不能安装: %v", err)
	}
	if err := g.Admit(admission, appendEntry); err != nil || calls != 1 {
		t.Fatalf("同步append次数=%d, err=%v", calls, err)
	}
	sentinel := errors.New("raw propose拒绝")
	if err := g.Admit(admission, func() error { return sentinel }); !errors.Is(err, sentinel) {
		t.Fatalf("原append cause丢失: %v", err)
	}
}

func TestCreationGateExpiresFromRequestStartAndRejectsQueuedEpoch(t *testing.T) {
	g, admission, proof, now := gateFixture(t)
	started := *now
	*now = now.Add(4 * time.Second)
	if err := g.installProof([16]byte{2}, admission.RunID, 1, started, proof); err != nil {
		t.Fatal(err)
	}
	*now = now.Add(time.Second)
	if err := g.Admit(admission, func() error { t.Fatal("五秒到期仍append"); return nil }); err == nil {
		t.Fatal("proof到期未拒绝")
	}
	if err := g.installProof([16]byte{2}, admission.RunID, 1, started, proof); err == nil {
		t.Fatal("迟到reply重新延长TTL")
	}
	g, admission, proof, now = gateFixture(t)
	if err := g.installProof([16]byte{2}, admission.RunID, 1, *now, proof); err != nil {
		t.Fatal(err)
	}
	for _, change := range []func(*partition.CreationAdmission){func(a *partition.CreationAdmission) { a.RuntimeEpoch++ }, func(a *partition.CreationAdmission) { a.RunID[0]++ }, func(a *partition.CreationAdmission) { a.LifecycleEpoch++ }, func(a *partition.CreationAdmission) { a.Scope.OwnerGroupUID = "other" }} {
		bad := admission
		change(&bad)
		if err := g.Admit(bad, func() error { t.Fatal("过期/跨scope admission执行了append"); return nil }); err == nil {
			t.Fatal("错误admission未拒绝")
		}
	}
}

func TestCreationGateRejectsOldNonceBootAndTopologyConflicts(t *testing.T) {
	g, admission, proof, now := gateFixture(t)
	if err := g.installProof([16]byte{2}, admission.RunID, 1, *now, proof); err != nil {
		t.Fatal(err)
	}
	if err := g.beginProof([16]byte{6}, admission.RunID, 1, *now); err != nil {
		t.Fatal(err)
	}
	if err := g.installProof([16]byte{2}, admission.RunID, 1, *now, proof); err == nil {
		t.Fatal("旧nonce覆盖新请求")
	}
	proof.RequestID = [16]byte{6}
	if err := g.installProof([16]byte{7}, admission.RunID, 1, *now, proof); err == nil {
		t.Fatal("旧Boot证明未拒绝")
	}
	proof.ReadIndex = 19
	if err := g.installProof([16]byte{2}, admission.RunID, 1, *now, proof); err == nil {
		t.Fatal("更低read index未拒绝")
	}
	proof.ReadIndex = 21
	proof.CommitIndex = 21
	proof.AppliedIndex = 21
	proof.Value.Topology.Definition.Policy.MaxDeliveryAttempts++
	if err := g.installProof([16]byte{2}, admission.RunID, 1, *now, proof); err == nil {
		t.Fatal("同definition revision冲突内容未拒绝")
	}
}

func TestCreationGateRejectsIncompleteTopologyAndRestartIsEmpty(t *testing.T) {
	for _, change := range []func(*metaraft.ReadProof){
		func(p *metaraft.ReadProof) { p.Value.Topology.Definition.Mode = queue.ModeCreating },
		func(p *metaraft.ReadProof) { p.Value.Topology.Receipts = p.Value.Topology.Receipts[:2] },
		func(p *metaraft.ReadProof) { p.Value.Topology.Partitions[0].Replicas[0].NodeUID = "other" },
		func(p *metaraft.ReadProof) { p.Value.Topology.Receipts[0].ConfState.Voters = []uint64{11, 12} },
		func(p *metaraft.ReadProof) { p.Value.Topology.Nodes = p.Value.Topology.Nodes[:2] },
		func(p *metaraft.ReadProof) { p.AppliedIndex = p.ReadIndex - 1 },
		func(p *metaraft.ReadProof) { p.MetaGroupUID = "other" },
	} {
		g, admission, proof, now := gateFixture(t)
		change(&proof)
		if err := g.installProof([16]byte{2}, admission.RunID, 1, *now, proof); err == nil {
			t.Fatal("不完整/冲突topology被安装")
		}
	}
	g, admission, proof, now := gateFixture(t)
	if err := g.installProof([16]byte{2}, admission.RunID, 1, *now, proof); err != nil {
		t.Fatal(err)
	}
	reopened := newCreationGate(admission.Scope, "m", "a", 11, [16]byte{8}, time.Now)
	if err := reopened.Admit(admission, func() error { t.Fatal("重启复用了旧cache"); return nil }); err == nil {
		t.Fatal("重启cache未清空")
	}
	g.stop()
	if err := g.Admit(admission, func() error { t.Fatal("关闭后append"); return nil }); err == nil {
		t.Fatal("关闭gate仍可接纳")
	}
}

func TestCreationGateRejectsConflictingImmutableEvidenceAndSameReadView(t *testing.T) {
	for _, test := range []struct {
		name        string
		change      func(*metastore.QueueTopology)
		higherIndex bool
	}{
		{"receipt-same-index", func(t *metastore.QueueTopology) { t.Receipts[0].BootID[0]++ }, false},
		{"receipt-same-revision", func(t *metastore.QueueTopology) { t.Receipts[0].BootID[0]++ }, true},
		{"creation-same-revision", func(t *metastore.QueueTopology) { t.Creation.PlanDigest[0]++ }, true},
		{"node-same-index", func(t *metastore.QueueTopology) { t.Nodes[0].Revision++ }, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			g, admission, proof, now := gateFixture(t)
			installedStarted := *now
			if err := g.installProof([16]byte{2}, admission.RunID, 1, installedStarted, proof); err != nil {
				t.Fatal(err)
			}
			proof.Value.Topology = func() *metastore.QueueTopology { copy := proof.Value.Topology.Clone(); return &copy }()
			test.change(proof.Value.Topology)
			proof.RequestID = [16]byte{7}
			if test.higherIndex {
				proof.ReadIndex++
				proof.CommitIndex++
				proof.AppliedIndex++
			}
			if err := g.beginProof(proof.RequestID, admission.RunID, 1, *now); err != nil {
				t.Fatal(err)
			}
			if err := g.installProof([16]byte{2}, admission.RunID, 1, *now, proof); err == nil {
				t.Fatal("冲突的创建历史或同read view内容被接受")
			}
			calls := 0
			if err := g.Admit(admission, func() error { calls++; return nil }); err != nil || calls != 1 {
				t.Fatalf("同run/epoch的冲突刷新不得撤销仍有效的旧证明: calls=%d err=%v", calls, err)
			}
			*now = installedStarted.Add(creationProofTTL)
			if err := g.Admit(admission, func() error { t.Fatal("冲突刷新延长了旧证明TTL"); return nil }); !errors.Is(err, ErrCreationProof) {
				t.Fatalf("无效冲突reply不得延长旧证明期限: %v", err)
			}
		})
	}
	// 节点声明可以在较新的Meta位置合法更新，不要求同时修改Queue revision。
	g, admission, proof, now := gateFixture(t)
	if err := g.installProof([16]byte{2}, admission.RunID, 1, *now, proof); err != nil {
		t.Fatal(err)
	}
	proof.Value.Topology.Nodes[0].Revision++
	proof.RequestID = [16]byte{7}
	proof.ReadIndex++
	proof.CommitIndex++
	proof.AppliedIndex++
	if err := g.beginProof(proof.RequestID, admission.RunID, 1, *now); err != nil {
		t.Fatal(err)
	}
	if err := g.installProof([16]byte{2}, admission.RunID, 1, *now, proof); err != nil {
		t.Fatalf("新Meta view的合法Node声明被拒: %v", err)
	}
}

func TestCreationGateRefreshKeepsInstalledProofUntilOriginalExpiry(t *testing.T) {
	g, admission, proof, now := gateFixture(t)
	started := *now
	if err := g.installProof([16]byte{2}, admission.RunID, admission.RuntimeEpoch, started, proof); err != nil {
		t.Fatalf("完整ACTIVE证明不能安装: %v", err)
	}

	refreshStarted := started.Add(time.Second)
	*now = refreshStarted
	if err := g.beginProof([16]byte{6}, admission.RunID, admission.RuntimeEpoch, refreshStarted); err != nil {
		t.Fatalf("同run/epoch刷新不能开始: %v", err)
	}
	if err := g.installProof([16]byte{2}, admission.RunID, admission.RuntimeEpoch, started, proof); err == nil {
		t.Fatal("旧nonce reply完成了新刷新请求")
	}

	*now = started.Add(2 * time.Second)
	appends := 0
	if err := g.Admit(admission, func() error { appends++; return nil }); err != nil || appends != 1 {
		t.Fatalf("刷新等待期间仍有效的旧证明未能接纳: append=%d err=%v", appends, err)
	}

	// 新请求的started不能延长旧证明：在旧证明自己的五秒边界必须拒绝。
	*now = started.Add(creationProofTTL)
	if err := g.Admit(admission, func() error { t.Fatal("刷新延长了旧证明TTL"); return nil }); !errors.Is(err, ErrCreationProof) {
		t.Fatalf("旧证明到期未按原started拒绝: %v", err)
	}

	// 当前nonce的响应仍可完成刷新；旧nonce失败不能覆盖当前请求身份。
	refreshed := proof
	refreshed.RequestID = [16]byte{6}
	if err := g.installProof([16]byte{2}, admission.RunID, admission.RuntimeEpoch, refreshStarted, refreshed); err != nil {
		t.Fatalf("当前刷新nonce未能安装新证明: %v", err)
	}
}

func TestCreationGateRefreshRebindRevokesOldAdmissionAndRejectsClockRollback(t *testing.T) {
	for _, test := range []struct {
		name   string
		rebind func(*partition.CreationAdmission) ([16]byte, uint64)
	}{
		{
			name: "new-run",
			rebind: func(admission *partition.CreationAdmission) ([16]byte, uint64) {
				admission.RunID[0]++
				return admission.RunID, admission.RuntimeEpoch
			},
		},
		{
			name: "new-epoch",
			rebind: func(admission *partition.CreationAdmission) ([16]byte, uint64) {
				admission.RuntimeEpoch++
				return admission.RunID, admission.RuntimeEpoch
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			g, admission, proof, now := gateFixture(t)
			if err := g.installProof([16]byte{2}, admission.RunID, admission.RuntimeEpoch, *now, proof); err != nil {
				t.Fatal(err)
			}
			newAdmission := admission
			newRun, newEpoch := test.rebind(&newAdmission)
			if err := g.beginProof([16]byte{6}, newRun, newEpoch, *now); err != nil {
				t.Fatalf("新run/epoch证明请求未能开始: %v", err)
			}
			if err := g.Admit(admission, func() error { t.Fatal("新run/epoch开始后旧admission仍可append"); return nil }); !errors.Is(err, ErrCreationProof) {
				t.Fatalf("旧run/epoch未立即拒绝: %v", err)
			}
		})
	}

	// 当前刷新请求较晚时，时钟即使仍晚于旧证明started，也不能回退到pending started之前接纳。
	g, admission, proof, now := gateFixture(t)
	installedStarted := *now
	if err := g.installProof([16]byte{2}, admission.RunID, admission.RuntimeEpoch, installedStarted, proof); err != nil {
		t.Fatal(err)
	}
	pendingStarted := installedStarted.Add(time.Second)
	*now = pendingStarted
	if err := g.beginProof([16]byte{6}, admission.RunID, admission.RuntimeEpoch, pendingStarted); err != nil {
		t.Fatal(err)
	}
	*now = installedStarted.Add(500 * time.Millisecond)
	if err := g.Admit(admission, func() error { t.Fatal("时钟回拨到pending started之前仍append"); return nil }); !errors.Is(err, ErrCreationProof) {
		t.Fatalf("pending proof起始时间后的回拨未拒绝: %v", err)
	}

	g, admission, proof, now = gateFixture(t)
	started := *now
	if err := g.installProof([16]byte{2}, admission.RunID, admission.RuntimeEpoch, started, proof); err != nil {
		t.Fatal(err)
	}
	*now = started.Add(-time.Nanosecond)
	if err := g.Admit(admission, func() error { t.Fatal("时钟回拨后仍append"); return nil }); !errors.Is(err, ErrCreationProof) {
		t.Fatalf("时钟回拨未拒绝旧证明: %v", err)
	}
}
