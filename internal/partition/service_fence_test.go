package partition

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/storage"
	"go.etcd.io/raft/v3/raftpb"
)

func serviceFenceInputForTest(epoch uint64, boot byte) queue.ServiceFenceInput {
	return queue.ServiceFenceInput{Token: queue.ServiceToken{ClusterUID: "c", MetaGroupUID: "meta", NodeUID: "node", Epoch: epoch, BootID: [16]byte{boot}, PublicKey: [32]byte{boot}}, ClaimActionID: "claim", ClaimPosition: queue.Position{Index: epoch * 10}}
}

func serviceFenceHeadForTest(t *testing.T, ctx context.Context, r *Runner) queue.ServiceFenceRecord {
	t.Helper()
	var record queue.ServiceFenceRecord
	err := r.Read(ctx, func(queue.ReadView) error {
		reader, ok := any(r.state).(interface {
			ServiceFence(string) (queue.ServiceFenceRecord, bool, error)
		})
		if !ok {
			return errors.New("派生状态缺少typed服务围栏读取")
		}
		got, found, err := reader.ServiceFence("node")
		if err == nil && !found {
			t.Error("缺少预期服务围栏")
		}
		record = got
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return record
}

func TestServiceFenceWALRecovery(t *testing.T) {
	root := t.TempDir()
	id := runnerIdentity([]uint64{1}, 1)
	directory, err := storage.OpenDirectory(root, id)
	if err != nil {
		t.Fatal(err)
	}
	wal, _, err := storage.OpenWAL(directory, nil)
	if err != nil {
		t.Fatal(err)
	}
	change, err := (&raftpb.ConfChange{Type: raftpb.ConfChangeAddNode, NodeID: 1}).Marshal()
	if err != nil {
		t.Fatal(err)
	}
	genesis, err := logcodec.Encode(logcodec.Frame{Kind: logcodec.KindGenesis, Scope: id.Scope, Genesis: &logcodec.Genesis{Scope: id.Scope, InitialPeers: id.InitialPeers}})
	if err != nil {
		t.Fatal(err)
	}
	entries := []raftpb.Entry{{Index: 1, Term: 1, Type: raftpb.EntryConfChange, Data: change}, {Index: 2, Term: 1, Data: genesis}}
	for i, input := range []queue.ServiceFenceInput{serviceFenceInputForTest(2, 2), serviceFenceInputForTest(5, 5), serviceFenceInputForTest(2, 2)} {
		data, err := logcodec.Encode(logcodec.Frame{Kind: logcodec.KindServiceFence, Scope: id.Scope, Origin: logcodec.Origin{ReplicaID: 1, RunID: [16]byte{1}, Sequence: uint64(i + 1)}, ServiceFence: &input})
		if err != nil {
			t.Fatal(err)
		}
		entries = append(entries, raftpb.Entry{Index: uint64(i + 3), Term: 1, Data: data})
	}
	if err := wal.Persist(raftpb.HardState{Term: 1, Vote: 1, Commit: 5}, entries); err != nil {
		t.Fatal(err)
	}
	if err := wal.Close(); err != nil {
		t.Fatal(err)
	}
	if err := directory.Close(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	r, err := Open(Options{DataDir: root, Identity: id, ManualTicks: true})
	if err != nil {
		t.Fatalf("含已提交marker的真实WAL必须能恢复: %v", err)
	}
	defer r.Close(ctx)
	head := serviceFenceHeadForTest(t, ctx, r)
	if head.Token.Epoch != 5 || head.InstalledPosition.Index != 4 || head.ClaimPosition.Index != 50 || r.Status().Applied != 5 {
		t.Fatalf("恢复丢失高水位或旧marker未作为正常拒绝推进: head=%+v status=%+v", head, r.Status())
	}
}

func serviceFenceSubmitForTest(t *testing.T, ctx context.Context, r *Runner, input queue.ServiceFenceInput) (serviceFenceProposal, error) {
	t.Helper()
	submitter, ok := any(r).(interface {
		proposeServiceFence(context.Context, queue.ServiceFenceInput) (serviceFenceProposal, error)
	})
	if !ok {
		t.Fatal("分区缺少私有marker提议入口")
	}
	return submitter.proposeServiceFence(ctx, input)
}
func serviceFenceWaitForTest(t *testing.T, ctx context.Context, p serviceFenceProposal) serviceFenceOutcome {
	t.Helper()
	select {
	case result := <-p.Done:
		return result
	case <-ctx.Done():
		t.Fatal("marker未在期限内返回实际结果", ctx.Err())
		return serviceFenceOutcome{}
	}
}
func TestServiceFenceRF1OnlineAndFreshRun(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	opts := Options{DataDir: t.TempDir(), Identity: runnerIdentity([]uint64{1}, 1), ManualTicks: true}
	r, err := Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := r.Close(context.Background()); err != nil {
			t.Error(err)
		}
	}()
	if err := r.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	var first queue.Position
	for _, tc := range []struct {
		epoch uint64
		boot  byte
		code  queue.ServiceFenceCode
	}{{2, 2, queue.ServiceFenceApplied}, {2, 2, queue.ServiceFenceAlreadyApplied}, {5, 5, queue.ServiceFenceApplied}, {2, 2, queue.ServiceFenceStale}, {5, 6, queue.ServiceFenceConflict}} {
		p, err := serviceFenceSubmitForTest(t, ctx, r, serviceFenceInputForTest(tc.epoch, tc.boot))
		if err != nil {
			t.Fatal(err)
		}
		result := serviceFenceWaitForTest(t, ctx, p)
		if result.Err != nil || result.Result.Code != tc.code || result.Result.Record == nil {
			t.Fatalf("在线marker结果错误: %+v want=%s", result, tc.code)
		}
		if first.Index == 0 {
			first = result.Result.Record.InstalledPosition
		} else if tc.code == queue.ServiceFenceAlreadyApplied && result.Result.Record.InstalledPosition != first {
			t.Fatal("同代重放改写首次位置")
		}
	}
	before := serviceFenceHeadForTest(t, ctx, r)
	if before.Token.Epoch != 5 {
		t.Fatal(before)
	}
	if err := r.Close(ctx); err != nil {
		t.Fatal(err)
	}
	r, err = Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	after := serviceFenceHeadForTest(t, ctx, r)
	if before != after {
		t.Fatalf("新Run恢复丢失围栏: before=%+v after=%+v", before, after)
	}
}

func TestServiceRetirementFenceInstallAndFreshQuorumObservation(t *testing.T) {
	id := runnerIdentity([]uint64{1}, 1)
	in := capabilityWALInput(id).Fence
	target := capabilityWALInput(id).Target
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	r, err := Open(Options{DataDir: t.TempDir(), Identity: id, ManualTicks: true, PlacementEpoch: target.PlacementEpoch, DataTarget: target})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close(ctx)
	if err := r.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := r.InstallServiceRetirementFence(ctx, target, in); err != nil {
		t.Fatal(err)
	}
	nonce := [16]byte{9}
	observed, err := r.ObserveServiceRetirementFence(ctx, target, in.Token.NodeUID, in.Token.Epoch, nonce)
	if err != nil {
		t.Fatal(err)
	}
	if observed.Target != target || observed.Nonce != nonce || observed.Fence == nil || observed.Fence.Token != in.Token || observed.Proof.ReadIndex == 0 || observed.Fence.InstalledPosition.Index > observed.Proof.ReadIndex {
		t.Fatalf("退休观察未绑定fresh quorum marker: %+v", observed)
	}
	if _, err := r.ObserveServiceRetirementFence(ctx, target, in.Token.NodeUID, in.Token.Epoch+1, [16]byte{10}); !errors.Is(err, ErrServiceRetirementFenceBelowMinimum) {
		t.Fatal("低于minEpoch必须返回可区分的重装提示", err)
	}
	wrong := target
	wrong.PlacementEpoch++
	if _, err := r.ObserveServiceRetirementFence(ctx, wrong, in.Token.NodeUID, in.Token.Epoch, [16]byte{11}); err == nil {
		t.Fatal("非当前placement不能获得退休观察")
	}
}

func serviceFenceCommitInHarness(t *testing.T, h *harness, r *Runner, input queue.ServiceFenceInput) serviceFenceOutcome {
	t.Helper()
	p, err := serviceFenceSubmitForTest(t, h.ctx, r, input)
	if err != nil {
		t.Fatal(err)
	}
	h.pump(t)
	result := serviceFenceWaitForTest(t, h.ctx, p)
	if result.Err != nil {
		t.Fatal(result.Err)
	}
	return result
}
func TestServiceFenceRF3CommitFailoverAndNoQuorum(t *testing.T) {
	h := newHarness(t, []uint64{1, 2, 3})
	defer h.close(t)
	leader := h.leader(t)
	first := serviceFenceCommitInHarness(t, h, leader, serviceFenceInputForTest(2, 2))
	if first.Result.Code != queue.ServiceFenceApplied {
		t.Fatal(first)
	}
	old := leader.identity.ReplicaID
	for id := range h.nodes {
		if id != old {
			h.setLink(old, id, false)
			h.setLink(id, old, false)
		}
	}
	var next *Runner
	for i := 0; i < 100 && next == nil; i++ {
		for id, node := range h.nodes {
			if id != old {
				if err := node.Tick(h.ctx); err != nil {
					t.Fatal(err)
				}
			}
		}
		h.pump(t)
		for id, node := range h.nodes {
			if id != old && node.Status().Leader && node.Status().Ready {
				next = node
			}
		}
	}
	if next == nil {
		t.Fatal("隔离原leader后未形成新leader")
	}
	if got := serviceFenceHeadForTest(t, h.ctx, next); first.Result.Record == nil || got != *first.Result.Record {
		t.Fatalf("切主丢失已提交围栏: %+v", got)
	}
	second := serviceFenceCommitInHarness(t, h, next, serviceFenceInputForTest(5, 5))
	if second.Result.Code != queue.ServiceFenceApplied {
		t.Fatal(second)
	}
	stale := serviceFenceCommitInHarness(t, h, next, serviceFenceInputForTest(2, 2))
	if stale.Result.Code != queue.ServiceFenceStale || stale.Result.Record == nil || *stale.Result.Record != *second.Result.Record {
		t.Fatalf("新leader未拒绝旧代: %+v", stale)
	}
	for id := range h.nodes {
		if id != next.identity.ReplicaID {
			h.setLink(next.identity.ReplicaID, id, false)
			h.setLink(id, next.identity.ReplicaID, false)
		}
	}
	before := next.Status().Applied
	p, err := serviceFenceSubmitForTest(t, h.ctx, next, serviceFenceInputForTest(6, 6))
	if err != nil {
		t.Fatal(err)
	}
	h.pump(t)
	select {
	case result := <-p.Done:
		t.Fatalf("无多数派不得确认marker: %+v", result)
	default:
	}
	if next.Status().Applied != before {
		t.Fatal("无quorum仍推进applied")
	}
}
func TestServiceRetirementDoesNotReleaseAnOldReadAfterLosingQuorum(t *testing.T) {
	h := newAuthorizedHarness(t, []uint64{1, 2, 3}, nil)
	defer h.close(t)
	r := h.leader(t)
	input := capabilityWALInput(r.identity)
	marker := input.Fence
	marker.Token.Epoch, marker.Token.BootID, marker.ClaimActionID, marker.ClaimPosition.Index = 2, [16]byte{2}, "retirement-successor", 4
	applied := serviceFenceCommitInHarness(t, h, r, marker)
	if applied.Result.Code != queue.ServiceFenceApplied || applied.Result.Record == nil {
		t.Fatal("真实RF3未提交后继marker", applied.Result.Code)
	}
	observe := func(ctx context.Context, nonce [16]byte) (ServiceRetirementFenceObservation, error) {
		type reply struct {
			observation ServiceRetirementFenceObservation
			err error
		}
		result := make(chan reply, 1)
		go func() {
			value, err := r.ObserveServiceRetirementFence(ctx, input.Target, marker.Token.NodeUID, marker.Token.Epoch, nonce)
			result <- reply{value, err}
		}()
		for {
			h.pump(t)
			select {
			case got := <-result:
				return got.observation, got.err
			case <-time.After(time.Millisecond):
			case <-h.ctx.Done():
				t.Fatal("多数派观察未真实退出")
			}
		}
	}
	first, err := observe(h.ctx, [16]byte{11})
	if err != nil || first.Fence == nil || first.Proof.ReadIndex < applied.Result.Record.InstalledPosition.Index {
		t.Fatal("多数派就绪时未读取已提交marker", err)
	}
	for id := range h.nodes {
		if id != r.identity.ReplicaID {
			h.setLink(r.identity.ReplicaID, id, false)
			h.setLink(id, r.identity.ReplicaID, false)
		}
	}
	isolated, cancel := context.WithTimeout(h.ctx, 125*time.Millisecond)
	got, err := observe(isolated, [16]byte{12})
	cancel()
	if !errors.Is(err, context.DeadlineExceeded) || got.Fence != nil || got.Proof.ReadIndex != 0 {
		t.Fatal("失去多数派后复用了旧观察", err, got.Proof.ReadIndex)
	}
	for id := range h.nodes {
		if id != r.identity.ReplicaID {
			h.setLink(r.identity.ReplicaID, id, true)
			h.setLink(id, r.identity.ReplicaID, true)
		}
	}
	recovery, stop := context.WithTimeout(h.ctx, 4*time.Second)
	defer stop()
	last, err := observe(recovery, [16]byte{13})
	if err != nil || last.Fence == nil || last.Proof.RequestID == first.Proof.RequestID || last.Nonce != ([16]byte{13}) || *last.Fence != *first.Fence {
		t.Fatal("多数派恢复后未生成独立新鲜观察", err)
	}
}

func TestServiceFenceSnapshotAndSuffix(t *testing.T) {
	h := newShortSnapshotHarness(t, []uint64{1})
	defer h.close(t)
	r := h.leader(t)
	first := serviceFenceCommitInHarness(t, h, r, serviceFenceInputForTest(2, 2))
	if first.Result.Code != queue.ServiceFenceApplied {
		t.Fatal(first)
	}
	manifest, err := r.CreateSnapshot(h.ctx, DefaultSnapshotCandidateLimits())
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Compact(h.ctx, manifest.Index); err != nil {
		t.Fatal(err)
	}
	second := serviceFenceCommitInHarness(t, h, r, serviceFenceInputForTest(5, 5))
	if second.Result.Code != queue.ServiceFenceApplied {
		t.Fatal(second)
	}
	opts := r.options
	if err := r.Close(h.ctx); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	h.nodes[1] = reopened
	if got := serviceFenceHeadForTest(t, h.ctx, reopened); second.Result.Record == nil || got != *second.Result.Record {
		t.Fatalf("快照与WAL后缀未保留最高代: %+v", got)
	}
	if reopened.snapshotAnchor.Index != manifest.Index {
		t.Fatalf("未实际从快照锚点恢复: %+v", reopened.snapshotAnchor)
	}
}
func TestServiceFencePendingCapacityCancellationAndDisabled(t *testing.T) {
	h := newHarness(t, []uint64{1, 2, 3})
	defer h.close(t)
	leader := h.leader(t)
	for id := range h.nodes {
		if id != leader.identity.ReplicaID {
			h.setLink(leader.identity.ReplicaID, id, false)
			h.setLink(id, leader.identity.ReplicaID, false)
		}
	}
	var proposals []serviceFenceProposal
	var cancels []context.CancelFunc
	for i := 0; i < 16; i++ {
		ctx, cancel := context.WithCancel(h.ctx)
		cancels = append(cancels, cancel)
		p, err := serviceFenceSubmitForTest(t, ctx, leader, serviceFenceInputForTest(uint64(i+1), byte(i+1)))
		if err != nil {
			t.Fatalf("第%d项未接纳: %v", i+1, err)
		}
		proposals = append(proposals, p)
	}
	defer func() {
		for _, cancel := range cancels {
			cancel()
		}
	}()
	if _, err := serviceFenceSubmitForTest(t, h.ctx, leader, serviceFenceInputForTest(17, 17)); !errors.Is(err, ErrNotAdmitted) {
		t.Fatalf("17项应在接纳前拒绝: %v", err)
	}
	cancels[0]()
	if result := serviceFenceWaitForTest(t, h.ctx, proposals[0]); !errors.Is(result.Err, ErrUnknown) {
		t.Fatalf("已接纳取消必须保留UNKNOWN: %+v", result)
	}
	if _, err := serviceFenceSubmitForTest(t, h.ctx, leader, serviceFenceInputForTest(18, 18)); !errors.Is(err, ErrNotAdmitted) {
		t.Fatalf("取消不能释放仍待提交的marker容量: %v", err)
	}
	leader.runtime.disable(storage.FaultStopped)
	leader.signalBatchCancel()
	for _, p := range proposals[1:] {
		if result := serviceFenceWaitForTest(t, h.ctx, p); !errors.Is(result.Err, ErrUnknown) {
			t.Fatalf("disabled后pending未收敛UNKNOWN: %+v", result)
		}
	}
	if err := leader.Close(h.ctx); err != nil {
		t.Fatal(err)
	}
	if len(leader.serviceFencePending) != 0 {
		t.Fatal("owner关闭后残留marker pending")
	}
}

func TestServiceFenceSnapshotFloorRejectsCoherentCandidate(t *testing.T) {
	for _, withOldHead := range []bool{false, true} {
		name := "missing-head"
		if withOldHead {
			name = "lower-epoch"
		}
		t.Run(name, func(t *testing.T) {
			currentHarness := newShortSnapshotHarness(t, []uint64{1, 2, 3})
			defer currentHarness.close(t)
			target := currentHarness.leader(t)
			if result := serviceFenceCommitInHarness(t, currentHarness, target, serviceFenceInputForTest(5, 5)); result.Result.Code != queue.ServiceFenceApplied {
				t.Fatal(result)
			}
			before := serviceFenceHeadForTest(t, currentHarness.ctx, target)
			anchor := target.snapshotAnchor
			sourceHarness := newShortSnapshotHarness(t, []uint64{1, 2, 3})
			defer sourceHarness.close(t)
			source := sourceHarness.leader(t)
			if withOldHead {
				if result := serviceFenceCommitInHarness(t, sourceHarness, source, serviceFenceInputForTest(2, 2)); result.Result.Code != queue.ServiceFenceApplied {
					t.Fatal(result)
				}
			}
			for i := 0; i < 8; i++ {
				// 此例仅需合法推进快照位置；不再借无服务身份的业务写入制造进度。
				facts, err := source.state.ReplicaState()
				if err != nil {
					t.Fatal(err)
				}
				p, err := source.Propose(sourceHarness.ctx, queue.Command{Kind: queue.CmdQueueFence, QueueUID: source.identity.Scope.QueueUID, PartitionUID: source.identity.Scope.PartitionUID, Fence: &queue.QueueFenceInput{Epoch: facts.Queue.Fence.Epoch, Mode: facts.Queue.Fence.Mode}})
				if err != nil {
					t.Fatal(err)
				}
				sourceHarness.pump(t)
				select {
				case result := <-p.Done:
					if result.Err != nil || result.Result.Code != queue.CodeAlreadyApplied {
						t.Fatal(result)
					}
				case <-sourceHarness.ctx.Done():
					t.Fatal(sourceHarness.ctx.Err())
				}
			}
			manifest, err := source.CreateSnapshot(sourceHarness.ctx, DefaultSnapshotCandidateLimits())
			if err != nil {
				t.Fatal(err)
			}
			if manifest.Index <= target.Status().Applied {
				t.Fatal("夹具必须使用更高applied的完整合法generation")
			}
			key, err := storage.SnapshotLookupKey(manifest.Scope, manifest.Index, manifest.Term, manifest.ConfState)
			if err != nil {
				t.Fatal(err)
			}
			from := uint64(2)
			if target.identity.ReplicaID == from {
				from = 3
			}
			message := raftpb.Message{Type: raftpb.MsgSnap, From: from, To: target.identity.ReplicaID, Term: target.Status().Term + 10, Snapshot: &raftpb.Snapshot{Data: []byte(key), Metadata: raftpb.SnapshotMetadata{Index: manifest.Index, Term: manifest.Term, ConfState: manifest.ConfState}}}
			if err := target.ReceiveSnapshot(currentHarness.ctx, source, message); err == nil {
				t.Fatal("自洽但围栏回退的generation被安装")
			}
			if target.snapshotAnchor.Index != anchor.Index {
				t.Fatal("floor拒绝前已发布新的WAL snapshot锚点")
			}
			got, found, err := target.state.ServiceFence("node")
			if err != nil || !found || got != before {
				t.Fatalf("floor拒绝损坏当前head: %+v %v", got, err)
			}
		})
	}
}
