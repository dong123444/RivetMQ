package metastore

import (
	"crypto/ed25519"
	"errors"
	"reflect"
	"testing"

	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/queue"
	bolt "go.etcd.io/bbolt"
	"go.etcd.io/raft/v3/raftpb"
)

func serviceControlStoreFixture(t *testing.T) (*StateStore, uint64, meta.Command, ed25519.PrivateKey) {
	t.Helper()
	store, index, node := serviceSessionStoreFixture(t)
	credential := meta.CredentialRecord{ID: "00000000000000000000000000000001", SecretHash: [32]byte{1}, Principal: "root", Roles: []meta.RoleID{"root"}, Status: meta.CredentialActive, Revision: 1, SecurityEpoch: 1}
	role := meta.RoleRecord{ID: "root", Revision: 1, Grants: []meta.Grant{{Permission: meta.PermissionCredentialManage, Resource: meta.Resource{Kind: meta.ResourceCluster, ClusterUID: "cluster"}}}}
	bootstrap := meta.Command{Kind: meta.CmdBootstrapSecurity, ClusterUID: "cluster", MetaGroupUID: "meta", Admin: &meta.AdminContext{ActionID: "control-security", Principal: "root", Reason: "control audit"}, BootstrapSecurity: &meta.BootstrapSecurityInput{Credential: credential, Role: role}}
	index++
	if result, err := store.ApplyCommand(index, 1, bootstrap); err != nil || result.Code != meta.CodeApplied {
		t.Fatal("控制审计安全初始化失败", result, err)
	}
	claimCommand := serviceSessionStoreCommand(t, node, "control-claim", 0, 0, 81)
	index++
	if result, err := store.ApplyCommand(index, 1, claimCommand); err != nil || result.Code != meta.CodeApplied {
		t.Fatal("控制审计claim失败", result, err)
	}
	claim := meta.ServiceClaim{ClusterUID: "cluster", MetaGroupUID: "meta", Instance: meta.ServiceInstanceID{NodeUID: node.UID, ServiceEpoch: 1, BootID: [16]byte{81}}, PublicKey: claimCommand.BeginServiceTakeover.Start.PublicKey, ActionID: "control-claim", Position: queue.Position{Index: index}}
	_, admin, key := serviceSessionStoreStart(node, "control-register", 0, 0, 81)
	input := meta.RegisterServiceInput{Claim: claim, Instance: claim.Instance, PublicKey: claim.PublicKey, ProofNonce: [16]byte{82}}
	input.ProofSignature = ed25519.Sign(key, meta.ServiceRegistrationSigningBytes("cluster", input))
	return store, index, meta.Command{Kind: meta.CmdRegisterService, ClusterUID: "cluster", MetaGroupUID: "meta", Admin: admin, RegisterService: &input}, key
}

func serviceControlCoherentCandidate(t *testing.T, original meta.MutationBatch, command meta.Command) meta.MutationBatch {
	t.Helper()
	batch := original.Clone()
	fingerprint, err := meta.AdminFingerprint(command)
	if err != nil {
		t.Fatal(err)
	}
	batch.AuditWrites[0].Fingerprint = fingerprint
	batch.AuditWrites[0].ServiceRequest = meta.ServiceControlRequestFromCommand(command)
	batch.ActionWrites[0].Fingerprint = fingerprint
	if err := batch.Validate(); err != nil {
		t.Fatal("反例必须先通过静态完整性验证", err)
	}
	return batch
}

func TestServiceControlRawRejectsCoherentUnissuedRegistrationAndFalseRejection(t *testing.T) {
	store, index, command, key := serviceControlStoreFixture(t)
	defer store.Close()
	index++
	if err := store.db.View(func(tx *bolt.Tx) error {
		header, err := loadStoreHeader(tx)
		if err != nil {
			return err
		}
		view := newBoltReadView(tx, store.identity)
		original, result, err := meta.Reduce(view, command, meta.ApplyContext{ClusterUID: "cluster", MetaGroupUID: "meta", Position: queue.Position{Index: index}})
		if err != nil || result.Code != meta.CodeApplied {
			return errors.Join(errors.New("合法登记候选生成失败"), err)
		}
		if err := validateMutationState(tx, view, original, header, index, 1); err != nil {
			return errors.Join(errors.New("合法原始候选被raw误拒"), err)
		}
		for _, field := range []string{"claim-action", "claim-position"} {
			forged := command.Clone()
			if field == "claim-action" {
				forged.RegisterService.Claim.ActionID = "never-issued"
			} else {
				forged.RegisterService.Claim.Position.Index--
			}
			forged.RegisterService.ProofSignature = ed25519.Sign(key, meta.ServiceRegistrationSigningBytes("cluster", *forged.RegisterService))
			candidate := serviceControlCoherentCandidate(t, original, forged)
			if err := validateMutationState(tx, newBoltReadView(tx, store.identity), candidate, header, index, 1); err == nil {
				t.Errorf("签名与摘要自洽但未授予的%s进入raw事务", field)
			}
		}
		falseRejection := original.Clone()
		falseRejection.ServiceWrites = nil
		falseRejection.AuditWrites[0].AfterService = nil
		falseRejection.AuditWrites[0].Result.Code = meta.CodeInvalidState
		falseRejection.AuditWrites[0].Outcome = &meta.V3OutcomeSummary{Kind: command.Kind, Target: string(command.RegisterService.Instance.NodeUID), Code: meta.CodeInvalidState}
		falseRejection.ActionWrites[0].FirstResult = falseRejection.AuditWrites[0].Result
		if err := falseRejection.Validate(); err != nil {
			return errors.Join(errors.New("伪拒绝必须保持静态自洽"), err)
		}
		if err := validateMutationState(tx, newBoltReadView(tx, store.identity), falseRejection, header, index, 1); err == nil {
			t.Error("raw接受了与真实原请求前提不符的拒绝结果")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestServiceControlOriginalRequestsSurviveNativeReopen(t *testing.T) {
	store, index, register, key := serviceControlStoreFixture(t)
	claim := register.RegisterService.Claim
	commands := []meta.Command{register}
	index++
	if result, err := store.ApplyCommand(index, 1, register); err != nil || result.Code != meta.CodeApplied {
		t.Fatal("实际登记失败", result, err)
	}
	_, snapshot, err := store.Query(Query{Kind: QueryAuthSnapshot, Authority: &AuthorityQuery{Claim: claim, Use: meta.AuthorityManagement, Instance: claim.Instance, PublicKey: claim.PublicKey}})
	if err != nil || snapshot.AuthSnapshot == nil {
		t.Fatal("真实安全快照缺失", err)
	}
	security := snapshot.AuthSnapshot.Security
	install := meta.ServiceInstallReceipt{Claim: claim, Use: meta.AuthorityManagement, ClusterUID: "cluster", Instance: claim.Instance, PublicKey: claim.PublicKey, SecurityEpoch: security.Epoch, SecurityDigest: security.Digest, ReadIndex: index, AppliedIndex: index, CommitIndex: index, Nonce: [16]byte{83}}
	install.Signature = ed25519.Sign(key, meta.ServiceInstallSigningBytes(install))
	commands = append(commands, meta.Command{Kind: meta.CmdRecordServiceInstall, ClusterUID: "cluster", MetaGroupUID: "meta", Admin: &meta.AdminContext{ActionID: "control-install", Principal: "operator", Reason: "control audit"}, RecordServiceInstall: &meta.RecordServiceInstallInput{Receipt: install}})
	stop := meta.ServiceStopReceipt{Claim: claim, ClusterUID: "cluster", Instance: claim.Instance, PublicKey: claim.PublicKey, ReadIndex: index, Nonce: [16]byte{84}}
	stop.Signature = ed25519.Sign(key, meta.ServiceStopSigningBytes(stop))
	commands = append(commands, meta.Command{Kind: meta.CmdRecordServiceStop, ClusterUID: "cluster", MetaGroupUID: "meta", Admin: &meta.AdminContext{ActionID: "control-stop", Principal: "operator", Reason: "control audit"}, RecordServiceStop: &meta.RecordServiceStopInput{Receipt: stop}})
	for _, command := range commands[1:] {
		if command.Kind == meta.CmdRecordServiceStop {
			_, value, err := store.Query(Query{Kind: QueryNode, NodeUID: claim.Instance.NodeUID})
			if err != nil || value.Node == nil {
				t.Fatal(err)
			}
			index++
			if r, err := store.ApplyCommand(index, 1, serviceSessionStoreCommand(t, *value.Node, "control-new-owner", 1, 81, 86)); err != nil || r.Code != meta.CodeApplied {
				t.Fatal("接管后应仍允许原代真实停服", r, err)
			}
			assertStopRawOriginalClaim(t, store, index+1, command, key)
		}
		index++
		if result, err := store.ApplyCommand(index, 1, command); err != nil || result.Code != meta.CodeApplied {
			t.Fatal("实际控制命令失败", command.Kind, result, err)
		}
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	db, err := bolt.Open(store.path, 0o600, &bolt.Options{ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.View(func(tx *bolt.Tx) error {
		logical, err := loadLogicalMeta(tx)
		if err != nil {
			return err
		}
		for _, command := range commands {
			var receipt meta.ActionReceipt
			found, err := readStateValue(tx.Bucket(bucketActions), []byte(command.Admin.ActionID), &receipt)
			if err != nil || !found {
				return errors.Join(errors.New("原Action缺失"), err)
			}
			var audit meta.AuditRecord
			found, err = readStateValue(tx.Bucket(bucketAudits), encodeSequence(receipt.AuditSequence), &audit)
			if err != nil || !found {
				return errors.Join(errors.New("原审计缺失"), err)
			}
			if err := validateAuditRecord(audit, logical); err != nil {
				return err
			}
			original, err := audit.ServiceControlCommand(logical.ClusterUID, logical.MetaGroupUID)
			if err != nil || !reflect.DeepEqual(original, command) {
				return errors.Join(errors.New("原生重开后完整原始请求丢失"), err)
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func assertStopRawOriginalClaim(t *testing.T, store *StateStore, index uint64, command meta.Command, key ed25519.PrivateKey) {
	t.Helper()
	if err := store.db.View(func(tx *bolt.Tx) error {
		header, err := loadStoreHeader(tx)
		if err != nil {
			return err
		}
		view := newBoltReadView(tx, store.identity)
		original, result, err := meta.Reduce(view, command, meta.ApplyContext{ClusterUID: "cluster", MetaGroupUID: "meta", Position: queue.Position{Index: index}})
		if err != nil || result.Code != meta.CodeApplied {
			return errors.Join(errors.New("真实退休旧代停服原请求被误拒"), err)
		}
		if err = validateMutationState(tx, view, original, header, index, 1); err != nil {
			return err
		}
		forged := command.Clone()
		forged.RecordServiceStop.Receipt.Claim.ActionID = "unissued-stop-source"
		forged.RecordServiceStop.Receipt.Signature = ed25519.Sign(key, meta.ServiceStopSigningBytes(forged.RecordServiceStop.Receipt))
		candidate := original.Clone()
		candidate.ServiceWrites[0].Stop = &forged.RecordServiceStop.Receipt
		candidate.AuditWrites[0].AfterService.Stop = &forged.RecordServiceStop.Receipt
		candidate = serviceControlCoherentCandidate(t, candidate, forged)
		if err = validateMutationState(tx, newBoltReadView(tx, store.identity), candidate, header, index, 1); err == nil {
			return errors.New("有效签名伪造历史claim进入Stop raw事务")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestServiceLifecycleTakeoverPersistsExplicitRootAndRollbackIsAtomic(t *testing.T) {
	store, index, node := serviceSessionStoreFixture(t)
	defer store.Close()
	first := serviceSessionStoreCommand(t, node, "ledger-root-first", 0, 0, 61)
	index++
	if result, err := store.ApplyCommand(index, 1, first); err != nil || result.Code != meta.CodeApplied {
		t.Fatalf("首次claim失败: %+v %v", result, err)
	}
	claim := meta.ServiceClaim{ClusterUID: "cluster", MetaGroupUID: "meta", Instance: meta.ServiceInstanceID{NodeUID: node.UID, ServiceEpoch: 1, BootID: [16]byte{61}}, PublicKey: first.BeginServiceTakeover.Start.PublicKey, ActionID: "ledger-root-first", Position: queue.Position{Index: index}}
	root, err := meta.NewServiceDataLedger(claim)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.db.View(func(tx *bolt.Tx) error {
		var persisted meta.ServiceDataLedger
		found, readErr := readStateValue(tx.Bucket(bucketServiceLedgers), serviceLedgerKey(claim.Instance), &persisted)
		if readErr != nil || !found || persisted.Digest != root.Digest {
			return errors.Join(errors.New("接管未持久化显式空账本"), readErr)
		}
		logical, err := loadLogicalMeta(tx)
		if err != nil {
			return err
		}
		return validateServiceLifecycleStorage(tx, logical)
	}); err != nil {
		t.Fatal(err)
	}
	second := serviceSessionStoreCommand(t, node, "ledger-root-second", 1, 61, 62)
	store.hook = func(point Point) error {
		if point == BeforeDBCommit {
			return errors.New("injected commit failure")
		}
		return nil
	}
	index++
	if _, err := store.ApplyCommand(index, 1, second); err == nil {
		t.Fatal("注入提交故障未返回错误")
	}
	store.hook = nil
	if err := store.db.View(func(tx *bolt.Tx) error {
		var persisted meta.ServiceDataLedger
		found, readErr := readStateValue(tx.Bucket(bucketServiceLedgers), serviceLedgerKey(claim.Instance), &persisted)
		if readErr != nil || !found || persisted.Digest != root.Digest {
			return errors.Join(errors.New("失败提交改变了前代账本"), readErr)
		}
		var next meta.ServiceSessionRecord
		found, readErr = readStateValue(tx.Bucket(bucketServiceSessions), []byte(node.UID), &next)
		if readErr != nil || !found || next.Instance != claim.Instance {
			return errors.Join(errors.New("失败提交改变了当前session"), readErr)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := bolt.Open(store.path, 0o600, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if err := reopened.View(func(tx *bolt.Tx) error {
		var persisted meta.ServiceDataLedger
		found, readErr := readStateValue(tx.Bucket(bucketServiceLedgers), serviceLedgerKey(claim.Instance), &persisted)
		if readErr != nil || !found || persisted.Digest != root.Digest {
			return errors.Join(errors.New("reopen后未保留事务前的权威账本"), readErr)
		}
		var next meta.ServiceSessionRecord
		found, readErr = readStateValue(tx.Bucket(bucketServiceSessions), []byte(node.UID), &next)
		if readErr != nil || !found || next.Instance != claim.Instance {
			return errors.Join(errors.New("reopen后session未保持原claim"), readErr)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestServiceLifecycleGrantPersistsFreezesAndRejectsLateGrant(t *testing.T) {
	store, index, node := serviceSessionStoreFixture(t, [32]byte{9})
	defer store.Close()
	// 初始化真实Meta安全状态和ACTIVE队列分区。
	index++
	credential := meta.CredentialRecord{ID: "00000000000000000000000000000001", SecretHash: [32]byte{1}, Principal: "root", Roles: []meta.RoleID{"root"}, Status: meta.CredentialActive, Revision: 1, SecurityEpoch: 1}
	role := meta.RoleRecord{ID: "root", Revision: 1, Grants: []meta.Grant{{Permission: meta.PermissionCredentialManage, Resource: meta.Resource{Kind: meta.ResourceCluster, ClusterUID: "cluster"}}}}
	bootstrap := meta.Command{Kind: meta.CmdBootstrapSecurity, ClusterUID: "cluster", MetaGroupUID: "meta", Admin: &meta.AdminContext{ActionID: "lifecycle-security", Principal: "root", Reason: "lifecycle test"}, BootstrapSecurity: &meta.BootstrapSecurityInput{Credential: credential, Role: role}}
	if result, err := store.ApplyCommand(index, 1, bootstrap); err != nil || result.Code != meta.CodeApplied {
		t.Fatalf("bootstrap failed: %+v %v", result, err)
	}
	create := stateTestQueueCommand("lifecycle-create", "lifecycle-queue")
	create.CreateQueue.Definition.UID = "lifecycle-q"
	create.CreateQueue.Definition.Partitions = []queue.PartitionUID{"lifecycle-p"}
	create.CreateQueue.Definition.RF = 1
	create.CreateQueue.Definition.DevelopmentSingleNode = true
	create.CreateQueue.Partitions[0].UID = "lifecycle-p"
	create.CreateQueue.Partitions[0].QueueUID = "lifecycle-q"
	create.CreateQueue.Partitions[0].OwnerGroupUID = "lifecycle-owner"
	create.CreateQueue.Partitions[0].Replicas = []meta.ReplicaPlacement{{NodeUID: node.UID, ReplicaID: 11}}
	index++
	if result, err := store.ApplyCommand(index, 1, create); err != nil || result.Code != meta.CodeApplied {
		t.Fatalf("create queue failed: %+v %v", result, err)
	}
	plan, err := meta.PlanDigest(create.CreateQueue.Definition, create.CreateQueue.Partitions)
	if err != nil {
		t.Fatal(err)
	}
	attempt := meta.AttemptID{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}
	index++
	begin := meta.Command{Kind: meta.CmdBeginQueueCreation, ClusterUID: "cluster", MetaGroupUID: "meta", Admin: &meta.AdminContext{ActionID: "lifecycle-begin", Principal: "operator", Reason: "lifecycle test"}, BeginQueueCreation: &meta.BeginQueueCreationInput{QueueUID: "lifecycle-q", ExpectedRevision: 1, AttemptID: attempt, PlanDigest: plan}}
	if result, err := store.ApplyCommand(index, 1, begin); err != nil || result.Code != meta.CodeApplied {
		t.Fatalf("begin queue failed: %+v %v", result, err)
	}
	scope := logcodec.Scope{ClusterUID: "cluster", QueueUID: "lifecycle-q", OwnerGroupUID: "lifecycle-owner", PartitionUID: "lifecycle-p"}
	genesis, err := meta.GenesisDigest(scope, []uint64{11})
	if err != nil {
		t.Fatal(err)
	}
	var receipts []meta.ReplicaReadiness
	for i, placement := range create.CreateQueue.Partitions[0].Replicas {
		index++
		receipt := meta.ReplicaReadiness{AttemptID: attempt, Scope: scope, NodeUID: placement.NodeUID, ReplicaID: placement.ReplicaID, PlacementEpoch: 1, BootID: [16]byte{byte(i + 1)}, RunID: [16]byte{byte(i + 4)}, Nonce: [16]byte{byte(i + 7)}, RuntimeEpoch: 1, CommitIndex: index, AppliedIndex: index, PersistedIndex: index, GenesisPosition: queue.Position{Index: 2}, AppliedTerm: 1, GenesisDigest: genesis, ConfState: raftpb.ConfState{Voters: []uint64{11}}, Enabled: true, RebuildComplete: true}
		receipts = append(receipts, receipt)
		cmd := meta.Command{Kind: meta.CmdRecordReplicaReady, ClusterUID: "cluster", MetaGroupUID: "meta", Admin: &meta.AdminContext{ActionID: meta.ActionID("lifecycle-ready-" + string(rune('a'+i))), Principal: "operator", Reason: "lifecycle test"}, RecordReplicaReady: &meta.RecordReplicaReadyInput{Receipt: receipt}}
		if result, err := store.ApplyCommand(index, 1, cmd); err != nil || result.Code != meta.CodeApplied {
			t.Fatalf("ready failed: %+v %v", result, err)
		}
	}
	readiness, err := meta.ReadinessDigest(receipts)
	if err != nil {
		t.Fatal(err)
	}
	index++
	activate := meta.Command{Kind: meta.CmdActivateQueueCreation, ClusterUID: "cluster", MetaGroupUID: "meta", Admin: &meta.AdminContext{ActionID: "lifecycle-activate", Principal: "operator", Reason: "lifecycle test"}, ActivateQueueCreation: &meta.ActivateQueueCreationInput{QueueUID: "lifecycle-q", AttemptID: attempt, ExpectedRevision: 1, ReceiptDigest: readiness}}
	if result, err := store.ApplyCommand(index, 1, activate); err != nil || result.Code != meta.CodeApplied {
		t.Fatalf("activate queue failed: %+v %v", result, err)
	}

	index++
	claimCmd := serviceSessionStoreCommand(t, node, "ledger-grant-claim", 0, 0, 71)
	claimResult, err := store.ApplyCommand(index, 1, claimCmd)
	if err != nil || claimResult.Code != meta.CodeApplied {
		t.Fatalf("claim failed: %+v %v", claimResult, err)
	}
	claim := meta.ServiceClaim{ClusterUID: "cluster", MetaGroupUID: "meta", Instance: meta.ServiceInstanceID{NodeUID: node.UID, ServiceEpoch: 1, BootID: [16]byte{71}}, PublicKey: claimCmd.BeginServiceTakeover.Start.PublicKey, ActionID: "ledger-grant-claim", Position: queue.Position{Index: index}}
	_, admin, private := serviceSessionStoreStart(node, "ledger-register", 0, 0, 71)
	register := meta.RegisterServiceInput{Claim: claim, Instance: claim.Instance, PublicKey: claim.PublicKey, ProofNonce: [16]byte{72}}
	register.ProofSignature = ed25519.Sign(private, meta.ServiceRegistrationSigningBytes("cluster", register))
	index++
	registerCmd := meta.Command{Kind: meta.CmdRegisterService, ClusterUID: "cluster", MetaGroupUID: "meta", Admin: admin, RegisterService: &register}
	if result, err := store.ApplyCommand(index, 1, registerCmd); err != nil || result.Code != meta.CodeApplied {
		t.Fatalf("register service failed: %+v %v", result, err)
	}
	var securityState meta.SecurityState
	if err := store.db.View(func(tx *bolt.Tx) error {
		found, e := readStateValue(tx.Bucket(bucketSecurity), stateHeaderKey, &securityState)
		if e != nil {
			return e
		}
		if !found {
			return errors.New("security missing")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	_, topology, err := store.Query(Query{Kind: QueryQueueTopology, QueueUID: "lifecycle-q"})
	if err != nil || topology.Topology == nil {
		t.Fatalf("topology missing: %+v %v", topology, err)
	}
	part := topology.Topology.Partitions[0]
	placement, err := meta.ServiceTargetPlacementDigest(part)
	if err != nil {
		t.Fatal(err)
	}
	target := queue.ServiceTarget{ClusterUID: "cluster", MetaGroupUID: "meta", QueueUID: "lifecycle-q", PartitionUID: "lifecycle-p", OwnerGroupUID: "lifecycle-owner", LifecycleEpoch: topology.Topology.Definition.LifecycleEpoch, PlacementEpoch: part.PlacementEpoch, PlacementDigest: placement}
	grantInput := meta.GrantServiceDataInput{Claim: claim, SecurityEpoch: securityState.Epoch, SecurityDigest: securityState.Digest, Targets: []queue.ServiceTarget{target}, Nonce: [16]byte{73}}
	grantAdmin := &meta.AdminContext{ActionID: "ledger-grant-action", Principal: "operator", Reason: "grant test"}
	msg, err := meta.ServiceDataGrantSigningBytes(*grantAdmin, grantInput)
	if err != nil {
		t.Fatal(err)
	}
	grantInput.Signature = ed25519.Sign(private, msg)
	grantCmd := meta.Command{Kind: meta.CmdGrantServiceData, ClusterUID: "cluster", MetaGroupUID: "meta", Admin: grantAdmin, GrantServiceData: &grantInput}
	index++
	assertServiceGrantRawRejectsCoherentForgery(t, store, index, grantCmd, private)
	if result, err := store.ApplyCommand(index, 1, grantCmd); err != nil || result.Code != meta.CodeApplied {
		t.Fatalf("grant failed: %+v %v", result, err)
	}
	assertServiceTargetRecordNative(t, store, &index, grantCmd, private, part)
	assertServiceControlPolicyObservation(t, store, &index, claim, private, topology.Topology.Definition, part)
	index++
	successor := serviceSessionStoreCommand(t, node, "ledger-successor", 1, 71, 74)
	if result, err := store.ApplyCommand(index, 1, successor); err != nil || result.Code != meta.CodeApplied {
		t.Fatalf("successor failed: %+v %v", result, err)
	}
	index++
	lateAdmin := &meta.AdminContext{ActionID: "ledger-late-action", Principal: "operator", Reason: "late grant"}
	lateInput := grantInput.Clone()
	lateInput.Nonce = [16]byte{75}
	lateMsg, _ := meta.ServiceDataGrantSigningBytes(*lateAdmin, lateInput)
	lateInput.Signature = ed25519.Sign(private, lateMsg)
	late := meta.Command{Kind: meta.CmdGrantServiceData, ClusterUID: "cluster", MetaGroupUID: "meta", Admin: lateAdmin, GrantServiceData: &lateInput}
	if result, err := store.ApplyCommand(index, 1, late); err != nil || result.Code != meta.CodeStaleFence {
		t.Fatalf("late grant not rejected: %+v %v", result, err)
	}
	index++
	if result, err := store.ApplyCommand(index, 1, grantCmd); err != nil || result.Code != meta.CodeAlreadyApplied {
		t.Fatalf("historical grant replay failed: %+v %v", result, err)
	}
	_, retiredPlan, err := store.Query(Query{Kind: QueryServiceDataPlan, Instance: claim.Instance})
	if err != nil || retiredPlan.Found || retiredPlan.ServiceDataPlan != nil {
		t.Fatal("已退休原claim仍命中当前协调规划", err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := bolt.Open(store.path, 0o600, &bolt.Options{ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if err := reopened.View(func(tx *bolt.Tx) error {
		logical, e := loadLogicalMeta(tx)
		if e != nil {
			return e
		}
		if e := validateServiceLifecycleStorage(tx, logical); e != nil {
			return e
		}
		oldID := claim.Instance
		var old meta.ServiceDataLedger
		found, e := readStateValue(tx.Bucket(bucketServiceLedgers), serviceLedgerKey(oldID), &old)
		if e != nil || !found || old.FrozenBy.Instance.ServiceEpoch != 2 || len(old.Targets) != 1 {
			return errors.Join(errors.New("old ledger closure missing after reopen"), e)
		}
		var current meta.ServiceSessionRecord
		found, e = readStateValue(tx.Bucket(bucketServiceSessions), []byte(node.UID), &current)
		if e != nil || !found || current.Epoch != 2 {
			return errors.Join(errors.New("successor session missing after reopen"), e)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func assertServiceControlPolicyObservation(t *testing.T, store *StateStore, index *uint64, claim meta.ServiceClaim, key ed25519.PrivateKey, definition meta.QueueDefinition, part meta.PartitionDefinition) {
	t.Helper()
	policy := queue.DefaultTaskPolicy(definition.Policy.PolicyVersion + 1)
	rollout := meta.Command{Kind: meta.CmdUpdateQueuePolicyRollout, ClusterUID: "cluster", MetaGroupUID: "meta", Admin: &meta.AdminContext{ActionID: "control-policy-rollout", Principal: "operator", Reason: "service control audit"}, UpdateQueuePolicyRollout: &meta.UpdateQueuePolicyRolloutInput{QueueUID: definition.UID, ExpectedRevision: definition.Revision, Policy: policy}}
	(*index)++
	result, err := store.ApplyCommand(*index, 1, rollout)
	if err != nil || result.Code != meta.CodeApplied {
		t.Fatal("真实策略rollout失败", result, err)
	}
	observation := meta.PolicyObservation{Claim: claim, Use: meta.AuthorityData, ClusterUID: "cluster", QueueUID: definition.UID, PartitionUID: part.UID, OwnerGroupUID: part.OwnerGroupUID, NodeUID: claim.Instance.NodeUID, BootID: claim.Instance.BootID, PublicKey: claim.PublicKey, ReplicaID: part.Replicas[0].ReplicaID, RunID: [16]byte{85}, Term: 1, LeaderSession: 1, MetaReadIndex: *index, DefinitionRevision: result.Revision, PolicyDigest: storedPolicyDigest(policy)}
	observation.Signature = ed25519.Sign(key, meta.PolicyObservationSigningBytes(observation))
	command := meta.Command{Kind: meta.CmdRecordPolicyObservation, ClusterUID: "cluster", MetaGroupUID: "meta", Admin: &meta.AdminContext{ActionID: "control-policy-observe", Principal: "operator", Reason: "service control audit"}, RecordPolicyObservation: &meta.RecordPolicyObservationInput{ActionID: rollout.Admin.ActionID, Observation: observation}}
	(*index)++
	result, err = store.ApplyCommand(*index, 1, command)
	if err != nil || result.Code != meta.CodeApplied {
		t.Fatal("完整正代次的合法策略观察未能落库", result, err)
	}
	_, value, err := store.Query(Query{Kind: QueryAudit, AuditSequence: result.AuditSequence})
	if err != nil || value.Audit == nil {
		t.Fatal("策略观察原审计缺失", err)
	}
	original, err := value.Audit.ServiceControlCommand("cluster", "meta")
	if err != nil || !reflect.DeepEqual(original, command) {
		t.Fatal("策略观察完整原请求未持久保存", err)
	}
}

// 每个负例先保持完整签名、摘要、审计和回执自洽，再要求真实事务事实拒绝。
func assertServiceGrantRawRejectsCoherentForgery(t *testing.T, store *StateStore, index uint64, command meta.Command, private ed25519.PrivateKey) {
	t.Helper()
	err := store.db.View(func(tx *bolt.Tx) error {
		view := newBoltReadView(tx, store.identity)
		header, err := loadStoreHeader(tx)
		if err != nil {
			return err
		}
		base, result, err := meta.Reduce(view, command, meta.ApplyContext{ClusterUID: view.meta.ClusterUID, MetaGroupUID: view.meta.MetaGroupUID, Position: queue.Position{Index: index}})
		if err != nil || result.Code != meta.CodeApplied {
			return errors.Join(errors.New("raw测试原始正例未授权"), err)
		}
		if err := validateMutationState(tx, view, base, header, index, 1); err != nil {
			return errors.Join(errors.New("raw测试原始正例未通过"), err)
		}
		for _, field := range []string{"target", "unissued-claim", "false-rejection"} {
			forged := base.Clone()
			if field == "false-rejection" {
				forged.ServiceLifecycle = nil
				forged.AuditWrites[0].ServiceLifecycleDigest = [32]byte{}
				forged.AuditWrites[0].Result.Code = meta.CodeInvalidState
				forged.ActionWrites[0].FirstResult = forged.AuditWrites[0].Result
			} else {
				request := command.GrantServiceData.Clone()
				if field == "target" {
					request.Targets[0].PlacementDigest[0] ^= 0x80
				} else {
					request.Claim.ActionID = "never-issued-claim"
				}
				message, err := meta.ServiceDataGrantSigningBytes(*command.Admin, request)
				if err != nil {
					return err
				}
				request.Signature = ed25519.Sign(private, message)
				grant, err := meta.ServiceDataGrantFromRequest(*command.Admin, request, queue.Position{Index: index})
				if err != nil {
					return err
				}
				root, err := meta.NewServiceDataLedger(request.Claim)
				if err != nil {
					return err
				}
				after, code, err := meta.AdvanceServiceDataLedger(root, request.Claim, grant)
				if err != nil || code != meta.CodeApplied {
					return errors.Join(errors.New("伪造账本结构无效"), err)
				}
				write := meta.ServiceLifecycleMutation{Ledgers: []meta.ServiceDataLedger{after}, Grant: &grant}
				digest, err := meta.ServiceLifecycleMutationDigest(write)
				if err != nil {
					return err
				}
				cmd := command.Clone()
				cmd.GrantServiceData = &request
				fingerprint, err := meta.AdminFingerprint(cmd)
				if err != nil {
					return err
				}
				forged.ServiceLifecycle = &write
				forged.AuditWrites[0].GrantRequest = &request
				forged.AuditWrites[0].ServiceLifecycleDigest = digest
				forged.AuditWrites[0].Fingerprint = fingerprint
				forged.ActionWrites[0].Fingerprint = fingerprint
			}
			if err := forged.Validate(); err != nil {
				return errors.Join(errors.New("自洽负例未通过静态校验: "+field), err)
			}
			if err := validateMutationState(tx, view, forged, header, index, 1); err == nil {
				return errors.New("raw接受自洽但不合法的授权候选: " + field)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	rollback := errors.New("回滚存储篡改测试")
	for _, kind := range []string{"missing-root", "orphan-root"} {
		err := store.db.Update(func(tx *bolt.Tx) error {
			bucket := tx.Bucket(bucketServiceLedgers)
			claim := command.GrantServiceData.Claim
			if kind == "missing-root" {
				if err := bucket.Delete(serviceLedgerKey(claim.Instance)); err != nil {
					return err
				}
			} else {
				claim.Instance.BootID[0] ^= 0x80
				root, err := meta.NewServiceDataLedger(claim)
				if err != nil {
					return err
				}
				if err := putStateValue(bucket, serviceLedgerKey(claim.Instance), root); err != nil {
					return err
				}
			}
			logical, err := loadLogicalMeta(tx)
			if err != nil {
				return err
			}
			if err := validateServiceLifecycleStorage(tx, logical); err == nil {
				return errors.New("历史校验接受不存在的原始账本: " + kind)
			}
			return rollback
		})
		if !errors.Is(err, rollback) {
			t.Fatal(err)
		}
	}
}

func TestEnforcementRawRejectsCoherentFrozenUseAndDigestForgery(t *testing.T) {
	store, index, registration, _ := serviceControlStoreFixture(t)
	defer store.Close()
	index++
	if result, err := store.ApplyCommand(index, 1, registration); err != nil || result.Code != meta.CodeApplied {
		t.Fatal(result, err)
	}
	command := meta.Command{Kind: meta.CmdCreateCredential, ClusterUID: "cluster", MetaGroupUID: "meta", Admin: &meta.AdminContext{ActionID: "freeze-raw", Principal: "root", Reason: "test"}, CreateCredential: &meta.CreateCredentialInput{Credential: meta.CredentialRecord{ID: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", SecretHash: [32]byte{2}, Principal: "new", Roles: []meta.RoleID{"root"}, Status: meta.CredentialActive, Revision: 1, SecurityEpoch: 2}}}
	if err := store.db.View(func(tx *bolt.Tx) error {
		view := newBoltReadView(tx, store.identity)
		header, err := loadStoreHeader(tx)
		if err != nil {
			return err
		}
		batch, result, err := meta.Reduce(view, command, meta.ApplyContext{ClusterUID: "cluster", MetaGroupUID: "meta", Position: queue.Position{Index: index + 1}})
		if err != nil || result.Code != meta.CodeApplied {
			return errors.Join(errors.New("合法安全变更候选失败"), err)
		}
		if err = validateMutationState(tx, view, batch, header, index+1, 1); err != nil {
			return err
		}
		for _, kind := range []string{"use", "digest"} {
			forged := batch.Clone()
			if kind == "use" {
				forged.EnforcementWrites[0].Targets[0].RequiredUse = 3
			} else {
				forged.EnforcementWrites[0].Targets[0].GrantSetDigest[0] ^= 1
			}
			copy := forged.EnforcementWrites[0].Clone()
			forged.AuditWrites[0].AfterEnforcement = &copy
			if err = forged.Validate(); err != nil {
				return errors.Join(errors.New("反例须先静态自洽"), err)
			}
			if err = validateMutationState(tx, view, forged, header, index+1, 1); err == nil {
				return errors.New("raw接受自洽伪冻结用途或摘要")
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestPublicExecutionOriginRawRejectsRetiredSuccess(t *testing.T) {
	store, index, registration, _ := serviceControlStoreFixture(t)
	defer store.Close()
	index++
	if result, err := store.ApplyCommand(index, 1, registration); err != nil || result.Code != meta.CodeApplied {
		t.Fatal(result, err)
	}
	claim := registration.RegisterService.Claim
	_, node, err := store.Query(Query{Kind: QueryNode, NodeUID: claim.Instance.NodeUID})
	if err != nil || node.Node == nil {
		t.Fatal(err)
	}
	index++
	if result, err := store.ApplyCommand(index, 1, serviceSessionStoreCommand(t, *node.Node, "public-raw-successor", 1, 81, 82)); err != nil || result.Code != meta.CodeApplied {
		t.Fatal(result, err)
	}
	command := meta.Command{Kind: meta.CmdCreateCredential, ClusterUID: "cluster", MetaGroupUID: "meta", Admin: &meta.AdminContext{ActionID: "public-raw-new", Principal: "root", Reason: "source raw"}, CreateCredential: &meta.CreateCredentialInput{Credential: meta.CredentialRecord{ID: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", SecretHash: [32]byte{2}, Principal: "new", Roles: []meta.RoleID{"root"}, Status: meta.CredentialActive, Revision: 1, SecurityEpoch: 2}}}
	if err := store.db.View(func(tx *bolt.Tx) error {
		view := newBoltReadView(tx, store.identity)
		header, err := loadStoreHeader(tx)
		if err != nil {
			return err
		}
		batch, result, err := meta.Reduce(view, command, meta.ApplyContext{ClusterUID: "cluster", MetaGroupUID: "meta", Position: queue.Position{Index: index + 1}})
		if err != nil || result.Code != meta.CodeApplied {
			return errors.Join(errors.New("正例业务候选失败"), err)
		}
		if err = validateMutationState(tx, view, batch, header, index+1, 1); err != nil {
			return err
		}
		batch.AuditWrites[0].ExecutionOrigin = &meta.ExecutionOrigin{Class: meta.ExecutionPublic, Claim: &claim}
		if err = batch.Validate(); err != nil {
			return err
		}
		if err = validateMutationState(tx, view, batch, header, index+1, 1); err == nil {
			return errors.New("raw接受退休来源伪成功候选")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
