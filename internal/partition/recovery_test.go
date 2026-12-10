package partition

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/storage"
	"go.etcd.io/raft/v3/raftpb"
)

func TestViewSnap(t *testing.T) {
	id := runnerIdentity([]uint64{1}, 1)
	target := capabilityWALInput(id).Target
	gate, session := partitionGateFixture(t, target, meta.AuthorityData)
	ctx, source := openPartitionServiceRunner(t, id, target, gate, nil, nil)
	p, err := source.ProposeAuthorized(ctx, session, queue.Command{Kind: queue.CmdPublish, QueueUID: "q", PartitionUID: "p", Publish: &queue.PublishInput{Envelope: queue.MessageEnvelope{Metadata: queue.EnvelopeMetadata{MessageID: "snapshot-second"}, Body: []byte("second")}}})
	if err != nil {
		t.Fatal(err)
	}
	if got := <-p.Done; got.Err != nil || got.Result.Code != queue.CodeApplied {
		t.Fatal(got.Err)
	}
	manifest, err := source.CreateSnapshot(ctx, DefaultSnapshotCandidateLimits())
	if err != nil {
		t.Fatal(err)
	}
	for _, bad := range []bool{true, false} {
		t.Run(fmt.Sprint(bad), func(t *testing.T) {
			root := t.TempDir()
			writeCapabilityWAL(t, root, id, true, false, false)
			localCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
			defer cancel()
			r, err := Open(Options{DataDir: root, Identity: id, ManualTicks: true})
			if err != nil {
				t.Fatal(err)
			}
			defer r.Close(localCtx)
			repo, err := storage.OpenSnapshotRepository(r.directory, storage.DefaultSnapshotRepositoryLimits())
			if err != nil {
				t.Fatal(err)
			}
			if err := source.CopyTo(localCtx, manifest, repo); err != nil {
				t.Fatal(err)
			}
			key, err := storage.SnapshotLookupKey(manifest.Scope, manifest.Index, manifest.Term, manifest.ConfState)
			if err != nil {
				t.Fatal(err)
			}
			if bad {
				key = "bad-key"
			}
			old := r.state
			message := raftpb.Message{Type: raftpb.MsgSnap, From: 1, To: 1, Term: 3, Snapshot: &raftpb.Snapshot{Data: []byte(key), Metadata: raftpb.SnapshotMetadata{Index: manifest.Index, Term: manifest.Term, ConfState: manifest.ConfState}}}
			// 受信owner接缝，实际RawNode/Ready/仓库/状态安装；不冒充外部peer授权或RF3传输。
			_, err = r.callSynchronous(ownerRequest{kind: requestStep, ctx: localCtx, message: &message})
			if bad {
				if err == nil || r.state != old || r.snapshotAnchor.Index != 0 {
					t.Fatal("坏候选破坏当前store", err)
				}
				m, c, e := old.CommittedView()
				if e != nil || m.AppliedIndex != 4 || c.Available != 1 {
					t.Fatal("坏候选破坏旧事实", e)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			m, c, e := r.state.CommittedView()
			if e != nil || m.AppliedIndex != manifest.Index || c.Available != 2 || r.state == old {
				t.Fatal("新store事实错误", m.AppliedIndex, c, e)
			}
			if _, _, e := old.CommittedView(); !errors.Is(e, storage.ErrCommittedViewUnavailable) {
				t.Fatal("旧store仍有效", e)
			}
		})
	}
}

func recoveryTestIdentity() storage.Identity {
	return storage.Identity{
		FormatVersion: 1,
		Scope:         logcodec.Scope{ClusterUID: "cluster", QueueUID: "queue", OwnerGroupUID: "owner", PartitionUID: "partition"},
		ReplicaID:     1, InitialPeers: []uint64{1, 2, 3},
	}
}

func TestRecoveryInvalidCommittedConfChangeIsIsolated(t *testing.T) {
	root, id := t.TempDir(), recoveryTestIdentity()
	dir, err := storage.OpenDirectory(root, id)
	if err != nil {
		t.Fatal(err)
	}
	log, _, err := storage.OpenWAL(dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	data, err := (&raftpb.ConfChange{Type: raftpb.ConfChangeType(99), NodeID: 1}).Marshal()
	if err != nil {
		t.Fatal(err)
	}
	if err = log.Persist(raftpb.HardState{Term: 1, Commit: 1}, []raftpb.Entry{{Type: raftpb.EntryConfChange, Index: 1, Term: 1, Data: data}}); err != nil {
		t.Fatal(err)
	}
	if err = log.Close(); err != nil {
		t.Fatal(err)
	}
	if err = dir.Close(); err != nil {
		t.Fatal(err)
	}
	res, err := recoverResources(root, id, nil, 10, 1)
	if err == nil {
		_ = closeRecoveryResources(res)
		t.Fatal("非法已提交配置没有隔离")
	}
	var fault *storage.Fault
	if !errors.As(err, &fault) || fault.Code != storage.FaultCorrupt {
		t.Fatalf("未返回副本诊断故障: %v", err)
	}
	guard, err := storage.OpenDirectory(root, id)
	if err != nil {
		t.Fatal("失败后资源未闭合", err)
	}
	if err = guard.Close(); err != nil {
		t.Fatal(err)
	}
}

func recoveryPublishFrame(t *testing.T, identity storage.Identity, messageID string, body string, sequence uint64) []byte {
	t.Helper()
	command := queue.Command{
		Kind: queue.CmdPublish, QueueUID: identity.Scope.QueueUID, PartitionUID: identity.Scope.PartitionUID,
		Publish: &queue.PublishInput{
			Policy:   queue.DefaultTaskPolicy(1),
			Envelope: queue.MessageEnvelope{Metadata: queue.EnvelopeMetadata{MessageID: messageID}, Body: []byte(body)},
		},
	}
	_, source := partitionTestCapability(identity)
	data, err := logcodec.Encode(logcodec.Frame{
		Kind: logcodec.KindCommand, Scope: identity.Scope,
		Origin: logcodec.Origin{ReplicaID: identity.ReplicaID, RunID: [16]byte{1}, Sequence: sequence}, Command: &command, ExecutionSource: &source,
	})
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func partitionTestCapability(identity storage.Identity) (queue.ServiceCapabilityInput, queue.DataExecutionSource) {
	token := queue.ServiceToken{ClusterUID: identity.Scope.ClusterUID, MetaGroupUID: "meta", NodeUID: "partition-test-node", Epoch: 1, BootID: [16]byte{1}, PublicKey: [32]byte{1}}
	target := queue.ServiceTarget{ClusterUID: identity.Scope.ClusterUID, MetaGroupUID: "meta", QueueUID: identity.Scope.QueueUID, PartitionUID: identity.Scope.PartitionUID, OwnerGroupUID: identity.Scope.OwnerGroupUID, LifecycleEpoch: 1, PlacementEpoch: 1, PlacementDigest: [32]byte{1}}
	input := queue.ServiceCapabilityInput{Fence: queue.ServiceFenceInput{Token: token, ClaimActionID: "partition-test-claim", ClaimPosition: queue.Position{Index: 1}}, GrantActionID: "partition-test-grant", GrantPosition: queue.Position{Index: 2}, Target: target}
	source := queue.DataExecutionSource{Service: &queue.ServiceExecution{Token: token, ClaimActionID: input.Fence.ClaimActionID, ClaimPosition: input.Fence.ClaimPosition, GrantActionID: input.GrantActionID, GrantPosition: input.GrantPosition, Target: target}}
	return input, source
}

func installPartitionTestCapability(t *testing.T, state *storage.StateStore, identity storage.Identity, index uint64) queue.DataExecutionSource {
	t.Helper()
	input, source := partitionTestCapability(identity)
	result, err := state.ApplyServiceCapability(raftpb.Entry{Type: raftpb.EntryNormal, Index: index, Term: 1}, input)
	if err != nil || result.Code != queue.ServiceFenceApplied {
		t.Fatalf("安装真实测试能力失败: %+v %v", result, err)
	}
	return source
}

func writeRecoveryFixture(t *testing.T, root string, identity storage.Identity, withGenesis bool, duplicateGenesis ...bool) {
	t.Helper()
	directory, err := storage.OpenDirectory(root, identity)
	if err != nil {
		t.Fatal(err)
	}
	log, recovered, err := storage.OpenWAL(directory, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !recovered.New {
		t.Fatal("fixture首次打开WAL应为新目录")
	}
	entries := make([]raftpb.Entry, 0, 6)
	for i, peer := range identity.InitialPeers {
		change := raftpb.ConfChange{Type: raftpb.ConfChangeAddNode, NodeID: peer}
		data, marshalErr := change.Marshal()
		if marshalErr != nil {
			t.Fatal(marshalErr)
		}
		entries = append(entries, raftpb.Entry{Type: raftpb.EntryConfChange, Term: 1, Index: uint64(i + 1), Data: data})
	}
	commit := uint64(len(entries))
	if withGenesis {
		genesis, encodeErr := logcodec.Encode(logcodec.Frame{
			Kind: logcodec.KindGenesis, Scope: identity.Scope,
			Genesis: &logcodec.Genesis{Scope: identity.Scope, InitialPeers: append([]uint64(nil), identity.InitialPeers...)},
		})
		if encodeErr != nil {
			t.Fatal(encodeErr)
		}
		entries = append(entries, raftpb.Entry{Type: raftpb.EntryNormal, Term: 1, Index: uint64(len(entries) + 1), Data: genesis})
		if len(duplicateGenesis) != 0 && duplicateGenesis[0] {
			entries = append(entries, raftpb.Entry{Type: raftpb.EntryNormal, Term: 1, Index: uint64(len(entries) + 1), Data: genesis})
		}
		capability, _ := partitionTestCapability(identity)
		capFrame, encodeErr := logcodec.Encode(logcodec.Frame{Kind: logcodec.KindServiceCapability, Scope: identity.Scope, Origin: logcodec.Origin{ReplicaID: identity.ReplicaID, RunID: [16]byte{1}, Sequence: 1}, ServiceCapability: &capability})
		if encodeErr != nil {
			t.Fatal(encodeErr)
		}
		entries = append(entries, raftpb.Entry{Type: raftpb.EntryNormal, Term: 1, Index: uint64(len(entries) + 1), Data: capFrame})
		entries = append(entries,
			raftpb.Entry{Type: raftpb.EntryNormal, Term: 1, Index: uint64(len(entries) + 1), Data: recoveryPublishFrame(t, identity, "committed-message", "committed-body", 1)},
			raftpb.Entry{Type: raftpb.EntryNormal, Term: 1, Index: uint64(len(entries) + 2), Data: recoveryPublishFrame(t, identity, "uncommitted-message", "uncommitted-body", 2)},
		)
		commit = uint64(len(entries) - 1)
	}
	if err = log.Persist(raftpb.HardState{Term: 1, Vote: identity.ReplicaID, Commit: commit}, entries); err != nil {
		t.Fatal(err)
	}
	oldRun := directory.RunDir()
	if err = log.Close(); err != nil {
		t.Fatal(err)
	}
	if err = directory.Close(); err != nil {
		t.Fatal(err)
	}
	// 构造一个旧的派生文件，恢复必须创建新RunDir并完全忽略它。
	if err = os.WriteFile(filepath.Join(oldRun, "state.db"), []byte("旧派生状态已损坏"), 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestRecoveryDuplicateMatchingGenesisKeepsOriginalPosition(t *testing.T) {
	id := recoveryTestIdentity()
	root := t.TempDir()
	writeRecoveryFixture(t, root, id, true, true)

	res, err := recoverResources(root, id, nil, 10, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if closeErr := closeRecoveryResources(res); closeErr != nil {
			t.Errorf("关闭恢复资源: %v", closeErr)
		}
	}()
	meta, err := res.state.Meta()
	if err != nil {
		t.Fatal(err)
	}
	if meta.AppliedIndex != 7 || meta.GenesisPosition.Index != 4 {
		t.Fatalf("重复相同Genesis必须推进applied并保留首次Fence位置: %+v", meta)
	}
}

func TestRecoveryReplaysCommittedPrefixAndIgnoresOldDerivedState(t *testing.T) {
	id := recoveryTestIdentity()
	root := t.TempDir()
	writeRecoveryFixture(t, root, id, true)

	res, err := recoverResources(root, id, nil, 10, 1)
	if err != nil {
		t.Fatal(err)
	}
	meta, err := res.state.Meta()
	if err != nil {
		t.Fatal(err)
	}
	if meta.AppliedIndex != 6 || meta.AppliedTerm != 1 {
		t.Fatalf("恢复位置=%d/%d，期望6/1", meta.AppliedIndex, meta.AppliedTerm)
	}
	if !reflect.DeepEqual(meta.ConfState.Voters, []uint64{1, 2, 3}) {
		t.Fatalf("恢复ConfState不含真实3个voter: %+v", meta.ConfState)
	}
	var seen []string
	if err = res.state.VisitTasks(func(task queue.TaskRecord, ref storage.BodyRef) error {
		body, readErr := res.body.Read(ref)
		if readErr != nil {
			return readErr
		}
		seen = append(seen, task.Metadata.MessageID+":"+string(body))
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(seen, []string{"committed-message:committed-body"}) {
		t.Fatalf("重放任务或正文错误: %v", seen)
	}
	if err = closeRecoveryResources(res); err != nil {
		t.Fatal(err)
	}

	// 重新只读扫描同一WAL，确认既有WAL未被Bootstrap追加。
	directory, err := storage.OpenDirectory(root, id)
	if err != nil {
		t.Fatal(err)
	}
	log, got, err := storage.OpenWAL(directory, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Entries) != 7 || got.HardState.Commit != 6 {
		t.Fatalf("恢复改写了已有WAL: entries=%d commit=%d", len(got.Entries), got.HardState.Commit)
	}
	if err = log.Close(); err != nil {
		t.Fatal(err)
	}
	if err = directory.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestRecoveryWithoutGenesisPreservesCommittedBootstrapConfState(t *testing.T) {
	id := recoveryTestIdentity()
	root := t.TempDir()
	writeRecoveryFixture(t, root, id, false)

	res, err := recoverResources(root, id, nil, 10, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if closeErr := closeRecoveryResources(res); closeErr != nil {
			t.Errorf("关闭恢复资源: %v", closeErr)
		}
	}()
	meta, err := res.state.Meta()
	if err != nil {
		t.Fatal(err)
	}
	if meta.AppliedIndex != 3 || meta.GenesisPosition.Index != 0 {
		t.Fatalf("无Genesis的bootstrap恢复错误: %+v", meta)
	}
	if !reflect.DeepEqual(meta.ConfState.Voters, []uint64{1, 2, 3}) {
		t.Fatalf("ConfState丢失: %+v", meta.ConfState)
	}
}

func TestRecoveryNewWALBootstrapsFixedPeers(t *testing.T) {
	id := recoveryTestIdentity()
	res, err := recoverResources(t.TempDir(), id, nil, 10, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if closeErr := closeRecoveryResources(res); closeErr != nil {
			t.Errorf("关闭恢复资源: %v", closeErr)
		}
	}()
	meta, err := res.state.Meta()
	if err != nil {
		t.Fatal(err)
	}
	if meta.AppliedIndex != 3 || !reflect.DeepEqual(meta.ConfState.Voters, []uint64{1, 2, 3}) {
		t.Fatalf("新WAL没有按可信peer集合Bootstrap并应用: %+v", meta)
	}
}

func TestRawFromLogUsesEmptyAppliedAndEmptyInitialConfState(t *testing.T) {
	id := recoveryTestIdentity()
	entries := []raftpb.Entry{{Type: raftpb.EntryConfChange, Index: 1, Term: 1}}
	var change raftpb.ConfChange
	change.Type, change.NodeID = raftpb.ConfChangeAddNode, 1
	entries[0].Data, _ = change.Marshal()
	node, memory, err := rawFromLog(id.ReplicaID, storage.RecoveredLog{HardState: raftpb.HardState{Term: 1, Commit: 1}, Entries: entries})
	if err != nil {
		t.Fatal(err)
	}
	if node == nil || memory == nil || node.Status().Applied != 0 {
		t.Fatalf("RawNode没有以Applied=0初始化: node=%v status=%+v", node, node.Status())
	}
}

func TestRecoveryClosesOpenedResourcesOnFailure(t *testing.T) {
	id := recoveryTestIdentity()
	root := t.TempDir()
	writeRecoveryFixture(t, root, id, true)
	hookErr := errors.New("injected replay failure")
	_, err := recoverResources(root, id, func(point storage.Point) error {
		if point == storage.BeforeDBCommit {
			return hookErr
		}
		return nil
	}, 10, 1)
	if err == nil || !errors.Is(err, hookErr) {
		t.Fatalf("预期保留恢复错误和关闭路径: %v", err)
	}
	// 关闭失败路径必须释放锁，使同目录可被下一次恢复尝试重新打开。
	res, openErr := recoverResources(root, id, nil, 10, 1)
	if openErr != nil {
		t.Fatalf("失败清理未释放目录资源: %v", openErr)
	}
	if closeErr := closeRecoveryResources(res); closeErr != nil {
		t.Fatal(fmt.Errorf("关闭成功恢复: %w", closeErr))
	}
}

func TestRecoveryIgnoresValidAheadDerivedDB(t *testing.T) {
	id, root := recoveryTestIdentity(), t.TempDir()
	writeRecoveryFixture(t, root, id, true)
	old := filepath.Join(root, "derived", "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee")
	if err := os.Mkdir(old, 0700); err != nil {
		t.Fatal(err)
	}
	state, err := storage.OpenFreshState(filepath.Join(old, "state.db"), id, nil)
	if err != nil {
		t.Fatal(err)
	}
	body, err := storage.OpenBody(filepath.Join(old, "body"), id.Scope.PartitionUID, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err = state.ApplyGenesis(raftpb.Entry{Index: 1, Term: 1}, logcodec.Genesis{Scope: id.Scope, InitialPeers: id.InitialPeers}); err != nil {
		t.Fatal(err)
	}
	command := queue.Command{Kind: queue.CmdPublish, QueueUID: id.Scope.QueueUID, PartitionUID: id.Scope.PartitionUID, Publish: &queue.PublishInput{Envelope: queue.MessageEnvelope{Metadata: queue.EnvelopeMetadata{MessageID: "旧派生错误任务"}, Body: []byte("错误旧正文")}, Policy: queue.DefaultTaskPolicy(1)}}
	source := installPartitionTestCapability(t, state, id, 2)
	if _, err = state.ApplyCommand(raftpb.Entry{Index: 3, Term: 1}, command, body, source); err != nil {
		t.Fatal(err)
	}
	if err = state.ApplyConfState(raftpb.Entry{Index: 4, Term: 1, Type: raftpb.EntryConfChange}, raftpb.ConfState{Voters: []uint64{99}}); err != nil {
		t.Fatal(err)
	}
	for index := uint64(5); index <= 100; index++ {
		if err := state.ApplyNoop(raftpb.Entry{Index: index, Term: 1}); err != nil {
			t.Fatal(err)
		}
	}
	if err = state.Close(); err != nil {
		t.Fatal(err)
	}
	if err = body.Close(); err != nil {
		t.Fatal(err)
	}
	res, err := recoverResources(root, id, nil, 10, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer closeRecoveryResources(res)
	meta, err := res.state.Meta()
	if err != nil || meta.AppliedIndex != 6 || !reflect.DeepEqual(meta.ConfState.Voters, []uint64{1, 2, 3}) {
		t.Fatalf("旧DB污染真实恢复: %+v %v", meta, err)
	}
	count := 0
	if err := res.state.VisitTasks(func(task queue.TaskRecord, ref storage.BodyRef) error {
		count++
		value, err := res.body.Read(ref)
		if err != nil {
			return err
		}
		if task.ID.Position.Index != 6 || string(value) != "committed-body" {
			return errors.New("恢复读取旧任务")
		}
		return nil
	}); err != nil || count != 1 {
		t.Fatalf("事实集合错误: count=%d %v", count, err)
	}
	if _, err := os.Stat(filepath.Join(old, "state.db")); err != nil {
		t.Fatal("恢复删除了旧派生证据", err)
	}
}

func TestRecoveryAppliesCommittedConfChangeV2(t *testing.T) {
	id, root := recoveryTestIdentity(), t.TempDir()
	writeRecoveryFixture(t, root, id, true)
	dir, err := storage.OpenDirectory(root, id)
	if err != nil {
		t.Fatal(err)
	}
	log, _, err := storage.OpenWAL(dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	change := raftpb.ConfChangeV2{Changes: []raftpb.ConfChangeSingle{{Type: raftpb.ConfChangeRemoveNode, NodeID: 3}}}
	data, err := change.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	// 用合法配置替换未提交尾部；本夹具不暴露外部成员管理流程。
	if err = log.Persist(raftpb.HardState{Term: 2, Vote: 1, Commit: 7}, []raftpb.Entry{{Index: 7, Term: 2, Type: raftpb.EntryConfChangeV2, Data: data}}); err != nil {
		t.Fatal(err)
	}
	if err = log.Close(); err != nil {
		t.Fatal(err)
	}
	if err = dir.Close(); err != nil {
		t.Fatal(err)
	}
	res, err := recoverResources(root, id, nil, 10, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer closeRecoveryResources(res)
	meta, err := res.state.Meta()
	if err != nil || meta.AppliedIndex != 7 || meta.AppliedTerm != 2 || !reflect.DeepEqual(meta.ConfState.Voters, []uint64{1, 2}) {
		t.Fatalf("V2配置与applied不一致: %+v %v", meta, err)
	}
}
