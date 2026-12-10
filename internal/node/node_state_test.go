package node

import (
	"bytes"
	"crypto/ed25519"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metaraft"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/raftplane"
	"go.etcd.io/bbolt"
)

func nodeStateTestIntent(t *testing.T, options Options, boot byte, expected *ownedServiceClaim) serviceStartIntent {
	t.Helper()
	seed := [32]byte{boot}
	private := ed25519.NewKeyFromSeed(seed[:])
	var public [32]byte
	copy(public[:], private.Public().(ed25519.PublicKey))
	bootID := [16]byte{boot}
	admin := meta.AdminContext{ActionID: meta.ActionID("start-" + string(rune('0'+boot))), Principal: "test", Reason: "持久化启动意图"}
	in := meta.BeginServiceTakeoverInput{NodeUID: options.NodeUID, Start: meta.ServiceStartProof{
		Identity: meta.ServiceBootIdentity{NodeUID: options.NodeUID, BootID: bootID}, PublicKey: public, Nonce: [16]byte{boot, 1}},
		Receipt: meta.InitReceipt{NodeUID: options.NodeUID, Revision: 1, Endpoints: meta.EndpointSet{Client: "127.0.0.1:6001", Admin: "127.0.0.1:6002", Raft: "127.0.0.1:7001"},
			Binding: meta.CertificateBinding{SAN: "node.test", Fingerprint: [32]byte{4}}, BootID: bootID, Nonce: [16]byte{boot, 2}, Capacity: 1}}
	if expected != nil {
		in.ExpectedEpoch = expected.Claim.Instance.ServiceEpoch
		in.ExpectedBootID = expected.Claim.Instance.BootID
	}
	in.Start.Signature = ed25519.Sign(private, meta.ServiceStartSigningBytes(options.ClusterUID, options.MetaGroupUID, admin, in))
	command := meta.Command{Kind: meta.CmdBeginServiceTakeover, ClusterUID: options.ClusterUID, MetaGroupUID: options.MetaGroupUID, Admin: &admin, BeginServiceTakeover: &in}
	fingerprint, err := meta.AdminFingerprint(command)
	if err != nil {
		t.Fatal(err)
	}
	return serviceStartIntent{Boot: in.Start.Identity, Command: in, Admin: admin, Fingerprint: fingerprint}
}

func nodeStateTestOwned(options Options, intent serviceStartIntent, epoch uint64, position uint64) ownedServiceClaim {
	return ownedServiceClaim{Claim: meta.ServiceClaim{ClusterUID: options.ClusterUID, MetaGroupUID: options.MetaGroupUID,
		Instance:  meta.ServiceInstanceID{NodeUID: intent.Boot.NodeUID, ServiceEpoch: epoch, BootID: intent.Boot.BootID},
		PublicKey: intent.Command.Start.PublicKey, ActionID: intent.Admin.ActionID, Position: queue.Position{Index: position}},
		ActionFingerprint: intent.Fingerprint, AuditSequence: position}
}

func TestNodeStateStartIntentAndOwnedClaimLifecycle(t *testing.T) {
	options := testNodeOptions(t)
	options.DataDir = shortNodeRoot(t)
	state, err := openNodeState(options)
	if err != nil {
		t.Fatal(err)
	}
	intent := nodeStateTestIntent(t, options, 1, nil)
	if err := state.SaveStartIntent(intent); err != nil {
		t.Fatal(err)
	}
	if err := state.SaveStartIntent(intent); err != nil {
		t.Fatalf("完全相同的启动意图应幂等: %v", err)
	}
	currentIntent, hasIntent, currentOwned, hasOwned, err := state.ReadCurrent()
	if err != nil || !hasIntent || hasOwned || currentIntent.Fingerprint != intent.Fingerprint {
		t.Fatalf("首次意图恢复不符: intent=%+v hasIntent=%v owned=%+v hasOwned=%v err=%v", currentIntent, hasIntent, currentOwned, hasOwned, err)
	}
	owned := nodeStateTestOwned(options, intent, 1, 2)
	if err := state.SaveOwnedClaim(owned); err != nil {
		t.Fatal(err)
	}
	currentIntent, hasIntent, currentOwned, hasOwned, err = state.ReadCurrent()
	if err != nil || hasIntent || !hasOwned || currentOwned != owned {
		t.Fatalf("OwnedClaim 必须原子替换意图: intent=%+v hasIntent=%v owned=%+v hasOwned=%v err=%v", currentIntent, hasIntent, currentOwned, hasOwned, err)
	}
	if err := state.Close(); err != nil {
		t.Fatal(err)
	}
	readOnly, err := bbolt.Open(filepath.Join(options.DataDir, dataNodeStateName), 0600, &bbolt.Options{ReadOnly: true})
	if err != nil {
		t.Fatalf("状态库必须能通过原生只读方式重开: %v", err)
	}
	if err := validateNodeState(readOnly, options); err != nil {
		_ = readOnly.Close()
		t.Fatalf("只读重开后的状态合同无效: %v", err)
	}
	if err := readOnly.Close(); err != nil {
		t.Fatal(err)
	}
	state, err = openNodeState(options)
	if err != nil {
		t.Fatal(err)
	}
	defer state.Close()
	_, hasIntent, currentOwned, hasOwned, err = state.ReadCurrent()
	if err != nil || hasIntent || !hasOwned || currentOwned != owned {
		t.Fatalf("重开未恢复已验证OwnedClaim: owned=%+v hasOwned=%v err=%v", currentOwned, hasOwned, err)
	}
}

func TestNodeStateFreezesIntentAndRequiresExactOwnedClaim(t *testing.T) {
	options := testNodeOptions(t)
	options.DataDir = shortNodeRoot(t)
	state, err := openNodeState(options)
	if err != nil {
		t.Fatal(err)
	}
	defer state.Close()
	first := nodeStateTestIntent(t, options, 1, nil)
	if err := state.SaveStartIntent(first); err != nil {
		t.Fatal(err)
	}
	conflict := nodeStateTestIntent(t, options, 2, nil)
	if err := state.SaveStartIntent(conflict); err == nil {
		t.Fatal("未完成意图不得被覆盖或rebase")
	}
	wrong := nodeStateTestOwned(options, first, 1, 2)
	wrong.ActionFingerprint[0]++
	if err := state.SaveOwnedClaim(wrong); err == nil {
		t.Fatal("OwnedClaim fingerprint不匹配冻结意图应拒绝")
	}
	wrong = nodeStateTestOwned(options, first, 2, 2)
	if err := state.SaveOwnedClaim(wrong); err == nil {
		t.Fatal("OwnedClaim boot/epoch不匹配冻结意图应拒绝")
	}
	if _, hasIntent, _, hasOwned, err := state.ReadCurrent(); err != nil || !hasIntent || hasOwned {
		t.Fatalf("拒绝错误回执后不得改写状态: intent=%v owned=%v err=%v", hasIntent, hasOwned, err)
	}
	if err := state.SaveOwnedClaim(nodeStateTestOwned(options, first, 1, 2)); err != nil {
		t.Fatalf("拒绝语义冲突不应poison后续合法写入: %v", err)
	}
}

func TestNodeStateNextBootUsesLastOwnedCASAndRejectsRollback(t *testing.T) {
	options := testNodeOptions(t)
	options.DataDir = shortNodeRoot(t)
	state, err := openNodeState(options)
	if err != nil {
		t.Fatal(err)
	}
	defer state.Close()
	firstIntent := nodeStateTestIntent(t, options, 1, nil)
	if err := state.SaveStartIntent(firstIntent); err != nil {
		t.Fatal(err)
	}
	firstOwned := nodeStateTestOwned(options, firstIntent, 1, 2)
	if err := state.SaveOwnedClaim(firstOwned); err != nil {
		t.Fatal(err)
	}
	wrongCAS := nodeStateTestIntent(t, options, 2, nil)
	if err := state.SaveStartIntent(wrongCAS); err == nil {
		t.Fatal("后续Boot必须精确绑定LastOwned CAS")
	}
	secondIntent := nodeStateTestIntent(t, options, 2, &firstOwned)
	if err := state.SaveStartIntent(secondIntent); err != nil {
		t.Fatal(err)
	}
	_, hasIntent, current, hasOwned, err := state.ReadCurrent()
	if err != nil || !hasIntent || !hasOwned || current != firstOwned {
		t.Fatalf("接管进行中必须保留前任Owned和冻结意图: intent=%v owned=%+v hasOwned=%v err=%v", hasIntent, current, hasOwned, err)
	}
	secondOwned := nodeStateTestOwned(options, secondIntent, 2, 4)
	if err := state.SaveOwnedClaim(secondOwned); err != nil {
		t.Fatal(err)
	}
	if err := state.SaveOwnedClaim(firstOwned); err == nil {
		t.Fatal("旧OwnedClaim不得回退覆盖当前所有权")
	}
	_, hasIntent, current, hasOwned, err = state.ReadCurrent()
	if err != nil || hasIntent || !hasOwned || current != secondOwned {
		t.Fatalf("第二Boot状态错误: intent=%v owned=%+v hasOwned=%v err=%v", hasIntent, current, hasOwned, err)
	}
}

func TestNodeStateResolvePreviousStartPersistsOnlyProvenOriginalClaim(t *testing.T) {
	options := testNodeOptions(t)
	options.MetaPeers = []metastore.Peer{{NodeUID: "controller", ReplicaID: 2}}
	options.Peers = append(options.Peers, raftplane.Peer{NodeUID: "controller", Endpoint: "127.0.0.1:1235", SAN: "127.0.0.1", FaultDomain: "fd-controller", Fingerprint: [32]byte{7}})
	options.DataDir = shortNodeRoot(t)
	state, err := openNodeState(options)
	if err != nil {
		t.Fatal(err)
	}
	defer state.Close()
	pending := nodeStateTestIntent(t, options, 1, nil)
	if err := state.SaveStartIntent(pending); err != nil {
		t.Fatal(err)
	}
	request, response := nodeStatePreviousStartAppliedProof(t, options, pending, 2)
	currentBoot := meta.ServiceBootIdentity{NodeUID: options.NodeUID, BootID: [16]byte{2}}
	if err := state.ResolvePreviousStart(request, response, currentBoot); err != nil {
		t.Fatalf("已证明的历史原claim应原子保存并清除pending: %v", err)
	}
	_, hasIntent, owned, hasOwned, err := state.ReadCurrent()
	want := nodeStateTestOwned(options, pending, 1, 5)
	want.AuditSequence = 1
	if err != nil || hasIntent || !hasOwned || owned != want {
		t.Fatalf("旧意图恢复没有保存精确历史claim: intent=%v owned=%+v hasOwned=%v err=%v", hasIntent, owned, hasOwned, err)
	}
}

func nodeStatePreviousStartAppliedProof(t *testing.T, options Options, pending serviceStartIntent, currentBoot byte) (raftplane.ServiceLifecycleRequest, raftplane.ServiceLifecycleResponse) {
	t.Helper()
	bootstrap := raftplane.BootstrapRequest{ClusterUID: string(options.ClusterUID), MetaGroupUID: string(options.MetaGroupUID), FromNodeUID: string(options.NodeUID), ToNodeUID: "controller", ControllerReplicaID: 2, FromBootID: [16]byte{currentBoot}, Nonce: [16]byte{99}, MetaBootstrapDigest: options.metaBootstrapDigest()}
	request := raftplane.ServiceLifecycleRequest{Bootstrap: bootstrap, Kind: raftplane.ServiceLifecycleOwnClaimResult, Admin: pending.Admin, Takeover: pending.Command, ExpectedFingerprint: pending.Fingerprint}
	command := meta.Command{Kind: meta.CmdBeginServiceTakeover, ClusterUID: options.ClusterUID, MetaGroupUID: options.MetaGroupUID, Admin: &pending.Admin, BeginServiceTakeover: &pending.Command}
	position := queue.Position{Index: 5}
	result := meta.Result{Code: meta.CodeApplied, ActionID: pending.Admin.ActionID, AuditSequence: 1, AppliedPosition: position, NodeUID: options.NodeUID, Revision: 1}
	session := meta.ServiceSessionRecord{ClusterUID: options.ClusterUID, NodeUID: options.NodeUID, Epoch: 1, Instance: meta.ServiceInstanceID{NodeUID: options.NodeUID, ServiceEpoch: 1, BootID: pending.Boot.BootID}, PublicKey: pending.Command.Start.PublicKey, Phase: meta.ServiceSessionClaimed, ClaimActionID: pending.Admin.ActionID, ClaimPosition: position}
	fingerprint, err := meta.AdminFingerprint(command)
	if err != nil {
		t.Fatal(err)
	}
	audit := meta.AuditRecord{ServiceLifecycleDigest: [32]byte{8}, Sequence: 1, Position: position, Context: pending.Admin, Kind: meta.CmdBeginServiceTakeover, Fingerprint: fingerprint, Result: result, AfterServiceSession: &session, ServiceSessionRequest: func() *meta.BeginServiceTakeoverInput { in := pending.Command.Clone(); return &in }()}
	metaState := meta.StateMeta{FormatVersion: 1, ClusterUID: options.ClusterUID, MetaGroupUID: options.MetaGroupUID, BootstrapDigest: options.metaBootstrapDigest(), GenesisPosition: queue.Position{Index: 1}, AppliedPosition: queue.Position{Index: 6}, AuditSequence: 1}
	actionProof := &metaraft.ReadProof{RequestID: bootstrap.Nonce, ClusterUID: options.ClusterUID, MetaGroupUID: options.MetaGroupUID, ReplicaID: bootstrap.ControllerReplicaID, RunID: [16]byte{3}, ReadIndex: 6, ObservedTerm: 1, CommitIndex: 6, AppliedIndex: 6, Value: metastore.ReadValue{Found: true, Meta: metaState, Action: &meta.ActionReceipt{ActionID: pending.Admin.ActionID, Fingerprint: fingerprint, AuditSequence: 1, FirstResult: result}}}
	claimProof := &metaraft.ReadProof{RequestID: [16]byte{4}, ClusterUID: options.ClusterUID, MetaGroupUID: options.MetaGroupUID, ReplicaID: bootstrap.ControllerReplicaID, RunID: [16]byte{3}, ReadIndex: 6, ObservedTerm: 1, CommitIndex: 6, AppliedIndex: 6, Value: metastore.ReadValue{Found: true, Meta: metaState, Audit: &audit}}
	return request, raftplane.ServiceLifecycleResponse{Bootstrap: bootstrap, Kind: request.Kind, ActionProof: actionProof, ClaimProof: claimProof}
}

func TestNodeStateResolvePreviousStartRejectsCurrentBootAndSubstitutedIntentWithoutPoison(t *testing.T) {
	options := testNodeOptions(t)
	options.MetaPeers = []metastore.Peer{{NodeUID: "controller", ReplicaID: 2}}
	options.Peers = append(options.Peers, raftplane.Peer{NodeUID: "controller", Endpoint: "127.0.0.1:1235", SAN: "127.0.0.1", FaultDomain: "fd-controller", Fingerprint: [32]byte{7}})
	options.DataDir = shortNodeRoot(t)
	state, err := openNodeState(options)
	if err != nil {
		t.Fatal(err)
	}
	defer state.Close()
	pending := nodeStateTestIntent(t, options, 1, nil)
	if err := state.SaveStartIntent(pending); err != nil {
		t.Fatal(err)
	}
	request, response := nodeStatePreviousStartAppliedProof(t, options, pending, 1)
	if err := state.ResolvePreviousStart(request, response, pending.Boot); err == nil {
		t.Fatal("当前Boot的未决意图不能被当作PreviousStart清除")
	}
	request, response = nodeStatePreviousStartAppliedProof(t, options, pending, 2)
	request.Admin.Reason = "替换原签名意图"
	if err := state.ResolvePreviousStart(request, response, meta.ServiceBootIdentity{NodeUID: options.NodeUID, BootID: [16]byte{2}}); err == nil {
		t.Fatal("与冻结Admin不同的原请求不能清除pending")
	}
	_, hasIntent, _, hasOwned, err := state.ReadCurrent()
	if err != nil || !hasIntent || hasOwned {
		t.Fatalf("拒绝查询必须保留原pending且不得poison: intent=%v owned=%v err=%v", hasIntent, hasOwned, err)
	}
	request, response = nodeStatePreviousStartAppliedProof(t, options, pending, 2)
	if err := state.ResolvePreviousStart(request, response, meta.ServiceBootIdentity{NodeUID: options.NodeUID, BootID: [16]byte{2}}); err != nil {
		t.Fatalf("拒绝无效查询后有效证明仍应可处理: %v", err)
	}
}

func TestNodeStateRejectsWrongScopeAndConcurrentOwner(t *testing.T) {
	options := testNodeOptions(t)
	options.DataDir = shortNodeRoot(t)
	first, err := openNodeState(options)
	if err != nil {
		t.Fatal(err)
	}
	if second, err := openNodeState(options); err == nil {
		_ = second.Close()
		t.Fatal("同一状态目录只能由一个nodeState独占持有")
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	wrongScope := options
	wrongScope.ClusterUID = "other-cluster"
	if state, err := openNodeState(wrongScope); err == nil {
		_ = state.Close()
		t.Fatal("状态库不得跨scope重开")
	}
}

func TestNodeStateRejectsIntentMutationAndPoisonsAfterWriteFailure(t *testing.T) {
	options := testNodeOptions(t)
	options.DataDir = shortNodeRoot(t)
	state, err := openNodeState(options)
	if err != nil {
		t.Fatal(err)
	}
	defer state.Close()
	intent := nodeStateTestIntent(t, options, 1, nil)
	if err := state.SaveStartIntent(intent); err != nil {
		t.Fatal(err)
	}
	mutated := intent
	mutated.Command.Receipt.Capacity++
	if err := state.SaveStartIntent(mutated); err == nil {
		t.Fatal("改变原签名输入后不得匹配冻结意图")
	}
	if err := state.db.Close(); err != nil {
		t.Fatal(err)
	}
	if err := state.SaveStartIntent(intent); err == nil {
		t.Fatal("底层事务写失败必须返回错误")
	}
	if err := state.SaveStartIntent(intent); !errors.Is(err, errNodeStatePoisoned) {
		t.Fatalf("底层写失败后句柄必须poison并拒绝继续: %v", err)
	}
	if reopened, err := openNodeState(options); err != nil {
		t.Fatalf("底层句柄已关闭后应能重新取得目录独占: %v", err)
	} else if err := reopened.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestNodeStateRejectsLegacyFormatAndDoesNotMigrate(t *testing.T) {
	options := testNodeOptions(t)
	options.DataDir = shortNodeRoot(t)
	legacy, err := openDataNodeState(options)
	if err != nil {
		t.Fatal(err)
	}
	if err := legacy.Close(); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(options.DataDir, dataNodeStateName)
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if state, err := openNodeState(options); err == nil {
		_ = state.Close()
		t.Fatal("legacy format必须显式拒绝且不得迁移")
	}
	after, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(before, after) {
		t.Fatal("拒绝legacy format时不应改写旧数据")
	}
}

func TestNodeStateReadOnlyPreflightRejectsTamperedStructureWithoutWrites(t *testing.T) {
	options := testNodeOptions(t)
	options.DataDir = shortNodeRoot(t)
	state, err := openNodeState(options)
	if err != nil {
		t.Fatal(err)
	}
	if err := state.Close(); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(options.DataDir, dataNodeStateName)
	db, err := bbolt.Open(path, 0600, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Update(func(tx *bbolt.Tx) error { _, err := tx.CreateBucket([]byte("tampered")); return err }); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if state, err := openNodeState(options); err == nil {
		_ = state.Close()
		t.Fatal("未知bucket必须在读写open前拒绝")
	}
	after, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(before, after) {
		t.Fatal("只读结构预检拒绝后不得整理或改写状态库")
	}
}

func TestNodeStateReadOnlyPreflightRejectsTamperedLifecycleRowWithoutWrites(t *testing.T) {
	options := testNodeOptions(t)
	options.DataDir = shortNodeRoot(t)
	state, err := openNodeState(options)
	if err != nil {
		t.Fatal(err)
	}
	if err := state.SaveStartIntent(nodeStateTestIntent(t, options, 1, nil)); err != nil {
		t.Fatal(err)
	}
	if err := state.Close(); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(options.DataDir, dataNodeStateName)
	db, err := bbolt.Open(path, 0600, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Update(func(tx *bbolt.Tx) error {
		bucket := tx.Bucket([]byte(nodeStateLifecycleBucket))
		value := append(bytes.Clone(bucket.Get([]byte(nodeStateIntentKey))), ' ')
		return bucket.Put([]byte(nodeStateIntentKey), value)
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if state, err := openNodeState(options); err == nil {
		_ = state.Close()
		t.Fatal("非canonical lifecycle行必须在读写open前拒绝")
	}
	after, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(before, after) {
		t.Fatal("只读行合同预检拒绝后不得整理或改写状态库")
	}
}

func TestNodeStateRejectsUnknownRootInventoryBeforeCreatingStateFile(t *testing.T) {
	options := testNodeOptions(t)
	root := shortNodeRoot(t)
	options.DataDir = root
	if err := os.MkdirAll(root, 0700); err != nil {
		t.Fatal(err)
	}
	unknown := filepath.Join(root, "unrecognized")
	if err := os.WriteFile(unknown, []byte("keep"), 0600); err != nil {
		t.Fatal(err)
	}
	if state, err := openNodeState(options); err == nil {
		_ = state.Close()
		t.Fatal("未知根库存必须拒绝")
	}
	if _, err := os.Stat(filepath.Join(root, dataNodeStateName)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("拒绝未知库存前不应创建状态文件: %v", err)
	}
}

func TestNodeStateReopensWithSharedServiceJournalBucket(t *testing.T) {
	options := testNodeOptions(t)
	options.DataDir = shortNodeRoot(t)
	state, err := openNodeState(options)
	if err != nil {
		t.Fatal(err)
	}
	if err = state.db.Update(func(tx *bbolt.Tx) error { _, err := tx.CreateBucket([]byte(dataServiceJournalBucket)); return err }); err != nil {
		t.Fatal(err)
	}
	if err = state.Close(); err != nil {
		t.Fatal(err)
	}
	state, err = openNodeState(options)
	if err != nil {
		t.Fatal("共用journal bucket不能按错误字典序误拒绝", err)
	}
	defer state.Close()
}

func TestNodeStateResolveAbsentKeepsTrustedPredecessorForFixedCAS(t *testing.T) {
	options := testNodeOptions(t)
	options.MetaPeers = []metastore.Peer{{NodeUID: "controller", ReplicaID: 2}}
	options.Peers = append(options.Peers, raftplane.Peer{NodeUID: "controller", Endpoint: "127.0.0.1:1235", SAN: "127.0.0.1", FaultDomain: "fd-controller", Fingerprint: [32]byte{7}})
	options.DataDir = shortNodeRoot(t)
	state, err := openNodeState(options)
	if err != nil {
		t.Fatal(err)
	}
	defer state.Close()
	first := nodeStateTestIntent(t, options, 1, nil)
	if err := state.SaveStartIntent(first); err != nil {
		t.Fatal(err)
	}
	prior := nodeStateTestOwned(options, first, 1, 2)
	if err := state.SaveOwnedClaim(prior); err != nil {
		t.Fatal(err)
	}
	pending := nodeStateTestIntent(t, options, 2, &prior)
	if err := state.SaveStartIntent(pending); err != nil {
		t.Fatal(err)
	}
	request, response := nodeStatePreviousStartAppliedProof(t, options, pending, 3)
	response.ActionProof.Value.Found = false
	response.ActionProof.Value.Action = nil
	response.ClaimProof = nil
	current := meta.ServiceBootIdentity{NodeUID: options.NodeUID, BootID: [16]byte{3}}
	if err := state.ResolvePreviousStart(request, response, current); err == nil {
		t.Fatal("早于LastOwned的旧证明不能清未决意图")
	}
	response.ActionProof.Value.Meta.AuditSequence = prior.AuditSequence
	if err := state.ResolvePreviousStart(request, response, current); err != nil {
		t.Fatal(err)
	}
	_, hasIntent, owned, hasOwned, err := state.ReadCurrent()
	if err != nil || hasIntent || !hasOwned || owned != prior {
		t.Fatal("Absent不能改变可信前代", err)
	}
	next := nodeStateTestIntent(t, options, 3, &prior)
	if err := state.SaveStartIntent(next); err != nil {
		t.Fatal("新Boot必须仅以可信LastOwned固定CAS", err)
	}
	wrong := next
	wrong.Command.ExpectedEpoch++
	if err := state.SaveStartIntent(wrong); err == nil {
		t.Fatal("不能改写原冻结CAS")
	}
}
