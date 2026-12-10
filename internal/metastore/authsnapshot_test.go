package metastore

import (
	"crypto/ed25519"
	"crypto/sha256"
	"fmt"
	"strings"
	"testing"

	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/queue"
	bbolt "go.etcd.io/bbolt"
)

func TestAuthSnapshotCloneCopiesBindingsAndQueueTargets(t *testing.T) {
	s := AuthSnapshot{Instance: meta.ServiceInstanceRecord{ID: meta.ServiceInstanceID{NodeUID: "n", BootID: [16]byte{1}}}, Resources: []AuthResource{{QueueUID: "q", OwnerGroups: []queue.OwnerGroupUID{"o"}, Bindings: []OwnerBinding{{PartitionUID: "p", OwnerGroupUID: "o"}}}}}
	c := s.Clone()
	c.Resources[0].OwnerGroups[0] = "changed"
	c.Resources[0].Bindings[0].PartitionUID = "changed"
	if s.Resources[0].OwnerGroups[0] != "o" || s.Resources[0].Bindings[0].PartitionUID != "p" {
		t.Fatal("AuthSnapshot clone aliases nested data")
	}
}

func TestAuthorityQueryCloneAndValidation(t *testing.T) {
	claim := authSnapshotTestClaim()
	q := AuthorityQuery{Claim: claim, Use: meta.AuthorityManagement, Instance: claim.Instance, PublicKey: claim.PublicKey, QueueUIDs: []queue.QueueUID{"a", "b"}}
	if err := (Query{Kind: QueryAuthSnapshot, Authority: &q}).Validate(); err != nil {
		t.Fatal(err)
	}
	c := q.Clone()
	c.QueueUIDs[0] = "changed"
	if q.QueueUIDs[0] != "a" {
		t.Fatal("AuthorityQuery clone aliases QueueUIDs")
	}
	q.QueueUIDs = []queue.QueueUID{"b", "a"}
	if err := (Query{Kind: QueryAuthSnapshot, Authority: &q}).Validate(); err == nil {
		t.Fatal("unsorted Authority QueueUIDs accepted")
	}
}

func authSnapshotTestClaim() meta.ServiceClaim {
	return meta.ServiceClaim{
		ClusterUID: "cluster", MetaGroupUID: "meta",
		Instance:  meta.ServiceInstanceID{NodeUID: "n", ServiceEpoch: 1, BootID: [16]byte{1}},
		PublicKey: [32]byte{1}, ActionID: "claim", Position: queue.Position{Index: 1},
	}
}

func authSnapshotQuery(claim meta.ServiceClaim, queues ...queue.QueueUID) *AuthorityQuery {
	return &AuthorityQuery{Claim: claim, Use: meta.AuthorityManagement, Instance: claim.Instance, PublicKey: claim.PublicKey, QueueUIDs: queues}
}

func TestAuthorityQueryRequiresCompleteMatchingClaimAndKnownUse(t *testing.T) {
	claim := authSnapshotTestClaim()
	valid := AuthorityQuery{Claim: claim, Use: meta.AuthorityManagement, Instance: claim.Instance, PublicKey: claim.PublicKey}
	if err := (Query{Kind: QueryAuthSnapshot, Authority: &valid}).Validate(); err != nil {
		t.Fatalf("完整管理claim应通过静态验证: %v", err)
	}
	cases := map[string]func(*AuthorityQuery){
		"missing claim":    func(q *AuthorityQuery) { q.Claim = meta.ServiceClaim{} },
		"unknown use":      func(q *AuthorityQuery) { q.Use = 99 },
		"foreign instance": func(q *AuthorityQuery) { q.Claim.Instance.NodeUID = "other" },
		"foreign key":      func(q *AuthorityQuery) { q.Claim.PublicKey[0]++ },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			query := valid
			mutate(&query)
			if err := (Query{Kind: QueryAuthSnapshot, Authority: &query}).Validate(); err == nil {
				t.Fatal("不完整或跨身份 authority query 被接受")
			}
		})
	}
}

func TestAuthSnapshotManagementProjectionCarriesClaimAndResources(t *testing.T) {
	claim := authSnapshotTestClaim()
	seed := [32]byte{1}
	private := ed25519.NewKeyFromSeed(seed[:])
	public := private.Public().(ed25519.PublicKey)
	copy(claim.PublicKey[:], public)
	instance := meta.ServiceInstanceRecord{
		ClusterUID: "cluster", ID: claim.Instance, PublicKey: claim.PublicKey,
		RegisteredPosition: queue.Position{Index: 3},
	}
	securityDigest, err := meta.SecurityContentDigest(nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	receipt := meta.ServiceInstallReceipt{
		Claim: claim, Use: meta.AuthorityManagement, ClusterUID: "cluster", Instance: claim.Instance,
		PublicKey: claim.PublicKey, SecurityEpoch: 1, SecurityDigest: securityDigest,
		ReadIndex: 4, AppliedIndex: 4, CommitIndex: 4, Nonce: [16]byte{4},
	}
	receipt.Signature = ed25519.Sign(private, meta.ServiceInstallSigningBytes(receipt))
	instance.ManagementInstall = &receipt
	session := meta.ServiceSessionRecord{
		ClusterUID: "cluster", NodeUID: "n", Epoch: 1, Instance: claim.Instance,
		PublicKey: claim.PublicKey, Phase: meta.ServiceSessionClaimed,
		ClaimActionID: claim.ActionID, ClaimPosition: claim.Position,
	}
	snapshot := AuthSnapshot{
		Claim: claim, Use: meta.AuthorityManagement, ClusterUID: "cluster",
		Security: meta.SecurityState{Initialized: true, Epoch: 1, Digest: securityDigest},
		Instance: instance, ServiceSession: &session,
		Resources: []AuthResource{{QueueUID: "q", Found: true, LifecycleEpoch: 1, Mode: queue.ModeActive,
			OwnerGroups: []queue.OwnerGroupUID{"owner"}, Bindings: []OwnerBinding{{PartitionUID: "p", OwnerGroupUID: "owner"}}}},
	}
	if err := snapshot.Validate(); err != nil {
		t.Fatalf("完整claim的management快照应可携带授权资源: %v", err)
	}
	mutations := map[string]func(*AuthSnapshot){
		"missing claim":       func(s *AuthSnapshot) { s.Claim = meta.ServiceClaim{} },
		"foreign claim":       func(s *AuthSnapshot) { s.Claim.ActionID = "foreign-claim" },
		"wrong use":           func(s *AuthSnapshot) { s.Use = meta.AuthorityData },
		"stale session claim": func(s *AuthSnapshot) { s.ServiceSession.ClaimActionID = "stale-claim" },
	}
	for name, mutate := range mutations {
		t.Run(name, func(t *testing.T) {
			candidate := snapshot.Clone()
			mutate(&candidate)
			if err := candidate.Validate(); err == nil {
				t.Fatal("不完整、跨来源或非management快照被接受")
			}
		})
	}
}

func TestReadAuthSnapshotStopsBeforeBuildingOverBudgetTopology(t *testing.T) {
	store, index, registration, _ := serviceControlStoreFixture(t)
	defer store.Close()
	index++
	if result, err := store.ApplyCommand(index, 1, registration); err != nil || result.Code != meta.CodeApplied {
		t.Fatal("预算夹具合法登记失败", result, err)
	}
	claim := registration.RegisterService.Claim
	instance := claim.Instance
	queryUIDs := make([]queue.QueueUID, 0, 5)
	if err := store.db.Update(func(tx *bbolt.Tx) error {
		for qi := 0; qi < 4; qi++ {
			queueUID := queue.QueueUID(fmt.Sprintf("queue-%03d", qi))
			queryUIDs = append(queryUIDs, queueUID)
			parts := make([]queue.PartitionUID, 0, 1024)
			for pi := 0; pi < 1024; pi++ {
				partUID := queue.PartitionUID(fmt.Sprintf("partition-%03d-%04d-%s", qi, pi, strings.Repeat("p", 96)))
				ownerUID := queue.OwnerGroupUID(fmt.Sprintf("owner-%03d-%04d-%s", qi, pi, strings.Repeat("o", 96)))
				parts = append(parts, partUID)
				part := meta.PartitionDefinition{UID: partUID, QueueUID: queueUID, OwnerGroupUID: ownerUID, PlacementEpoch: 1, State: meta.PartitionActive, Replicas: []meta.ReplicaPlacement{{NodeUID: claim.Instance.NodeUID, ReplicaID: 1}}}
				if e := putStateValue(tx.Bucket(bucketPartitions), []byte(partUID), part); e != nil {
					return e
				}
			}
			definition := meta.QueueDefinition{UID: queueUID, Name: string(queueUID), Revision: 1, Policy: queue.DefaultTaskPolicy(1), RF: 1, DevelopmentSingleNode: true, LifecycleEpoch: 1, Mode: queue.ModeActive, Partitions: parts}
			if e := putStateValue(tx.Bucket(bucketQueues), []byte(queueUID), definition); e != nil {
				return e
			}
		}
		// 第五个 Queue 在预算越界之后才遇到缺失拓扑；正确实现应先因累计预算拒绝。
		missing := queue.QueueUID("queue-999")
		queryUIDs = append(queryUIDs, missing)
		definition := meta.QueueDefinition{UID: missing, Name: string(missing), Revision: 1, Policy: queue.DefaultTaskPolicy(1), RF: 1, DevelopmentSingleNode: true, LifecycleEpoch: 1, Mode: queue.ModeActive, Partitions: []queue.PartitionUID{"partition-missing"}}
		return putStateValue(tx.Bucket(bucketQueues), []byte(missing), definition)
	}); err != nil {
		t.Fatal(err)
	}
	query := AuthorityQuery{Claim: claim, Use: meta.AuthorityManagement, Instance: instance, PublicKey: claim.PublicKey, QueueUIDs: queryUIDs}
	err := store.db.View(func(tx *bbolt.Tx) error {
		_, _, e := readAuthSnapshot(tx, newBoltReadView(tx, store.identity).meta, &query)
		return e
	})
	if err == nil || !strings.Contains(err.Error(), "估算编码超过上限") {
		t.Fatalf("overbudget topology 应在访问后续缺失 Queue 前因估算预算失败，got %v", err)
	}
}

// TestAuthSnapshotRejectsRetiredBoot 使用真实提交链证明当前会话决定授权投影。
func TestAuthSnapshotRejectsRetiredBoot(t *testing.T) {
	store, index, node := serviceSessionStoreFixture(t)
	first := serviceSessionStoreCommand(t, node, "auth-claim-1", 0, 0, 2)
	second := serviceSessionStoreCommand(t, node, "auth-claim-2", 1, 2, 3)
	apply := func(command meta.Command) meta.Result {
		t.Helper()
		index++
		result, err := store.ApplyCommand(index, 1, command)
		if err != nil || result.Code != meta.CodeApplied {
			t.Fatalf("提交失败: %+v %v", result, err)
		}
		return result
	}
	applyAuthSnapshotBootstrap(t, apply)
	firstResult := apply(first)
	registration := registrationForClaimTest(node, first, firstResult.AppliedPosition.Index, 2)
	apply(meta.Command{Kind: meta.CmdRegisterService, ClusterUID: "cluster", MetaGroupUID: "meta", Admin: &meta.AdminContext{ActionID: "auth-register-1", Principal: "test", Reason: "authority test"}, RegisterService: &registration})
	query := Query{Kind: QueryAuthSnapshot, Authority: authSnapshotQuery(registration.Claim)}
	_, before, err := store.Query(query)
	if err != nil || !before.Found || before.AuthSnapshot == nil {
		t.Fatalf("当前Boot应可投影: %+v %v", before, err)
	}
	secondResult := apply(second)
	_, after, err := store.Query(query)
	if err != nil || after.Found || after.AuthSnapshot != nil {
		t.Fatalf("退休Boot应为授权未命中而非损坏: found=%v snapshot=%v err=%v", after.Found, after.AuthSnapshot, err)
	}
	registration2 := registrationForClaimTest(node, second, secondResult.AppliedPosition.Index, 3)
	apply(meta.Command{Kind: meta.CmdRegisterService, ClusterUID: "cluster", MetaGroupUID: "meta", Admin: &meta.AdminContext{ActionID: "auth-register-2", Principal: "test", Reason: "authority test"}, RegisterService: &registration2})
	currentQuery := Query{Kind: QueryAuthSnapshot, Authority: authSnapshotQuery(registration2.Claim)}
	_, current, err := store.Query(currentQuery)
	if err != nil || current.AuthSnapshot == nil || current.AuthSnapshot.ServiceSession == nil || current.AuthSnapshot.ServiceSession.Epoch != 2 {
		t.Fatalf("新Boot未绑定当前会话: %+v %v", current, err)
	}
	clone := current.AuthSnapshot.Clone()
	clone.ServiceSession.Epoch++
	if current.AuthSnapshot.ServiceSession.Epoch != 2 {
		t.Fatal("快照clone共享会话指针")
	}
	clone = current.AuthSnapshot.Clone()
	clone.ServiceSession.PublicKey[0]++
	if clone.Validate() == nil {
		t.Fatal("快照接受不同会话key")
	}
	clone = current.AuthSnapshot.Clone()
	clone.Resources = []AuthResource{{QueueUID: "q"}}
	clone.Use = meta.AuthorityData
	if clone.Validate() == nil {
		t.Fatal("没有逐target资格的DATA快照不能借管理资源取得权限")
	}
	query.Authority = authSnapshotQuery(registration2.Claim, "q")
	if _, value, err := store.Query(query); err != nil || !value.Found || value.AuthSnapshot == nil || len(value.AuthSnapshot.Resources) != 1 || value.AuthSnapshot.Resources[0].QueueUID != "q" || value.AuthSnapshot.Resources[0].Found {
		t.Fatalf("当前管理claim应可投影完整缺失资源状态: found=%v snapshot=%+v err=%v", value.Found, value.AuthSnapshot, err)
	}
	wrongKey := *currentQuery.Authority
	wrongKey.PublicKey[0]++
	if _, _, err := store.Query(Query{Kind: QueryAuthSnapshot, Authority: &wrongKey}); err == nil {
		t.Fatal("Claim与冗余公钥不一致的query未被静态拒绝")
	}
	if _, value, err := store.Query(currentQuery); err != nil || !value.Found || value.AuthSnapshot == nil || value.AuthSnapshot.ServiceSession == nil || value.AuthSnapshot.ServiceSession.Epoch != 2 {
		t.Fatalf("拒绝请求后当前会话仍应可查询: %+v %v", value, err)
	}
	dataQuery := *currentQuery.Authority
	dataQuery.Use = meta.AuthorityData
	if _, value, err := store.Query(Query{Kind: QueryAuthSnapshot, Authority: &dataQuery}); err != nil || value.Found || value.AuthSnapshot != nil {
		t.Fatalf("尚无逐target资格链时不得投影DATA authority: %+v %v", value, err)
	}
	_, history, err := store.Query(Query{Kind: QueryAction, ActionID: "auth-register-1"})
	if err != nil || !history.Found {
		t.Fatalf("退休不应抹除历史动作: %+v %v", history, err)
	}
}

func TestAuthSnapshotControllerRequiresServiceClaim(t *testing.T) {
	store, index, controller := catalogTestStore(t, nil)
	enable := catalogTestEnableCommand(controller)
	enable.EnableControlCatalog.Attributes[0].Roles = meta.NodeRoleController
	index++
	if result, err := store.ApplyCommand(index, 1, enable); err != nil || result.Code != meta.CodeApplied {
		t.Fatal("controller目录准备失败", result, err)
	}
	applyAuthSnapshotBootstrap(t, func(command meta.Command) meta.Result {
		index++
		result, err := store.ApplyCommand(index, 1, command)
		if err != nil || result.Code != meta.CodeApplied {
			t.Fatalf("bootstrap安全状态失败: %+v %v", result, err)
		}
		return result
	})
	_, _, unclaimedKey := serviceSessionStoreStart(controller, "controller-unclaimed-claim", 0, 0, 2)
	var unclaimedPublic [32]byte
	copy(unclaimedPublic[:], unclaimedKey.Public().(ed25519.PublicKey))
	unclaimedInstance := meta.ServiceInstanceID{NodeUID: controller.UID, ServiceEpoch: 1, BootID: [16]byte{2}}
	unclaimed := meta.RegisterServiceInput{
		Claim:    meta.ServiceClaim{ClusterUID: "cluster", MetaGroupUID: "meta", Instance: unclaimedInstance, PublicKey: unclaimedPublic, ActionID: "unissued-controller-claim", Position: queue.Position{Index: 3}},
		Instance: unclaimedInstance, PublicKey: unclaimedPublic, ProofNonce: [16]byte{2},
	}
	unclaimed.ProofSignature = ed25519.Sign(unclaimedKey, meta.ServiceRegistrationSigningBytes("cluster", unclaimed))
	index++
	result, err := store.ApplyCommand(index, 1, meta.Command{Kind: meta.CmdRegisterService, ClusterUID: "cluster", MetaGroupUID: "meta", Admin: &meta.AdminContext{ActionID: "controller-unclaimed-register", Principal: "test", Reason: "controller authority"}, RegisterService: &unclaimed})
	if err != nil || result.Code != meta.CodeStaleFence {
		t.Fatalf("没有已提交Claim的controller登记应被拒绝为StaleFence: %+v %v", result, err)
	}
	_, absent, err := store.Query(Query{Kind: QueryAuthSnapshot, Authority: authSnapshotQuery(unclaimed.Claim)})
	if err != nil || absent.Found || absent.AuthSnapshot != nil {
		t.Fatalf("未获Claim的controller不能投影授权快照: %+v %v", absent, err)
	}

	claimCommand := serviceSessionStoreCommand(t, controller, "controller-real-claim", 0, 0, 3)
	index++
	claimResult, err := store.ApplyCommand(index, 1, claimCommand)
	if err != nil || claimResult.Code != meta.CodeApplied {
		t.Fatalf("controller真实Claim提交失败: %+v %v", claimResult, err)
	}
	registration := registrationForClaimTest(controller, claimCommand, claimResult.AppliedPosition.Index, 3)
	index++
	result, err = store.ApplyCommand(index, 1, meta.Command{Kind: meta.CmdRegisterService, ClusterUID: "cluster", MetaGroupUID: "meta", Admin: &meta.AdminContext{ActionID: "controller-real-register", Principal: "test", Reason: "controller authority"}, RegisterService: &registration})
	if err != nil || result.Code != meta.CodeApplied {
		t.Fatalf("controller真实claim服务登记失败: %+v %v", result, err)
	}
	_, value, err := store.Query(Query{Kind: QueryAuthSnapshot, Authority: authSnapshotQuery(registration.Claim)})
	if err != nil || !value.Found || value.AuthSnapshot == nil || value.AuthSnapshot.ServiceSession == nil || value.AuthSnapshot.ServiceSession.Instance != registration.Instance {
		t.Fatalf("controller取得真实Claim后应投影会话绑定快照: %+v %v", value, err)
	}
}

func applyAuthSnapshotBootstrap(t *testing.T, apply func(meta.Command) meta.Result) {
	t.Helper()
	role := meta.RoleRecord{ID: "auth-root", Revision: 1, Grants: []meta.Grant{{Permission: meta.PermissionCredentialManage, Resource: meta.Resource{Kind: meta.ResourceCluster, ClusterUID: "cluster"}}}}
	credential := meta.CredentialRecord{ID: "0123456789abcdef0123456789abcdef", SecretHash: sha256.Sum256([]byte("authsnapshot-test-root")), Principal: "auth-root", Roles: []meta.RoleID{role.ID}, Status: meta.CredentialActive, Revision: 1, SecurityEpoch: 1}
	command := meta.Command{Kind: meta.CmdBootstrapSecurity, ClusterUID: "cluster", MetaGroupUID: "meta", Admin: &meta.AdminContext{ActionID: "authsnapshot-bootstrap", Principal: "test", Reason: "initialize auth snapshot test"}, BootstrapSecurity: &meta.BootstrapSecurityInput{Credential: credential, Role: role}}
	if result := apply(command); result.Code != meta.CodeApplied {
		t.Fatalf("BootstrapSecurity未提交: %+v", result)
	}
}

// registrationForClaimTest 用真实claim位置和对应Boot私钥签署登记证明。

func registrationForClaimTest(node meta.NodeRecord, command meta.Command, index uint64, boot byte) meta.RegisterServiceInput {
	_, _, key := serviceSessionStoreStart(node, command.Admin.ActionID, command.BeginServiceTakeover.ExpectedEpoch, 0, boot)
	in := meta.RegisterServiceInput{Instance: meta.ServiceInstanceID{NodeUID: node.UID, ServiceEpoch: command.BeginServiceTakeover.ExpectedEpoch + 1, BootID: [16]byte{boot}}, PublicKey: command.BeginServiceTakeover.Start.PublicKey, ProofNonce: [16]byte{boot}}
	in.Claim = meta.ServiceClaim{ClusterUID: "cluster", MetaGroupUID: "meta", Instance: in.Instance, PublicKey: in.PublicKey, ActionID: command.Admin.ActionID, Position: queue.Position{Index: index}}
	in.ProofSignature = ed25519.Sign(key, meta.ServiceRegistrationSigningBytes("cluster", in))
	return in
}
