package metastore

import (
	"crypto/ed25519"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/queue"
	bolt "go.etcd.io/bbolt"
	"go.etcd.io/raft/v3/raftpb"
)

func TestPendingWorkflowReadersReturnCompleteBoundedSets(t *testing.T) {
	db, err := bolt.Open(filepath.Join(t.TempDir(), "workflows.db"), 0600, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err = db.Update(func(tx *bolt.Tx) error {
		for _, name := range securityBuckets() {
			if _, e := tx.CreateBucket(name); e != nil {
				return e
			}
		}
		for i := 0; i < 64; i++ {
			action := meta.ActionID(fmt.Sprintf("enf-%03d", i))
			r := meta.EnforcementRecord{ActionID: action, Revision: 1, SecurityEpoch: 1, SecurityDigest: [32]byte{1}, CommitPosition: queue.Position{Index: 1}, Targets: []meta.EnforcementTarget{{RequiredUse: uint8(meta.AuthorityManagement), GrantSetDigest: [32]byte{1}, Instance: meta.ServiceInstanceID{NodeUID: "node", ServiceEpoch: 1, BootID: [16]byte{1}}}}}
			if e := putStateValue(tx.Bucket(bucketEnforcements), []byte(action), r); e != nil {
				return e
			}
			paction := meta.ActionID(fmt.Sprintf("pol-%03d", i))
			p := meta.PolicyRolloutRecord{ActionID: paction, Revision: 1, QueueUID: queue.QueueUID("q"), DefinitionRevision: 1, PolicyDigest: [32]byte{1}, CommitPosition: queue.Position{Index: 1}, Targets: []meta.PolicyTarget{{PartitionUID: "p", OwnerGroupUID: "owner"}}}
			if e := putStateValue(tx.Bucket(bucketPolicyRollouts), []byte(paction), p); e != nil {
				return e
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err = db.View(func(tx *bolt.Tx) error {
		e, eerr := pendingEnforcements(tx)
		if eerr != nil || len(e) != 64 {
			t.Fatalf("完整 pending enforcement: len=%d err=%v", len(e), eerr)
		}
		p, perr := pendingPolicyRollouts(tx)
		if perr != nil || len(p) != 64 {
			t.Fatalf("完整 pending policy: len=%d err=%v", len(p), perr)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err = db.Update(func(tx *bolt.Tx) error {
		action := meta.ActionID("enf-064")
		r := meta.EnforcementRecord{ActionID: action, Revision: 1, SecurityEpoch: 1, SecurityDigest: [32]byte{1}, CommitPosition: queue.Position{Index: 1}, Targets: []meta.EnforcementTarget{{RequiredUse: uint8(meta.AuthorityManagement), GrantSetDigest: [32]byte{1}, Instance: meta.ServiceInstanceID{NodeUID: "node", ServiceEpoch: 1, BootID: [16]byte{1}}}}}
		return putStateValue(tx.Bucket(bucketEnforcements), []byte(action), r)
	}); err != nil {
		t.Fatal(err)
	}
	if err = db.View(func(tx *bolt.Tx) error {
		if _, e := pendingEnforcements(tx); e == nil {
			t.Fatal("65 个 pending workflow 未在第 65 条拒绝")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func workflowPolicyPagingFixture(t *testing.T) (*StateStore, meta.PolicyRolloutRecord, ed25519.PrivateKey, meta.ServiceInstanceID) {
	t.Helper()
	identity := testMetaIdentity(1)
	identity.NodeUID = "node-a"
	identity.InitialPeers[0].NodeUID = "node-a"
	store, err := OpenFreshState(filepath.Join(t.TempDir(), "workflow-pages.db"), identity, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Error(err)
		}
	})
	if _, err := store.ApplyCommand(1, 1, stateTestGenesis()); err != nil {
		store.Close()
		t.Fatal(err)
	}
	stateTestPrepareNodes(t, store, 2)
	index := uint64(4)
	attributes := make([]meta.NodeAttributes, 0, 3)
	var owner meta.NodeRecord
	for i, uid := range []meta.NodeUID{"node-a", "node-b", "node-c"} {
		_, value, err := store.Query(Query{Kind: QueryNode, NodeUID: uid})
		if err != nil || value.Node == nil {
			t.Fatal(err)
		}
		n := *value.Node
		index++
		receipt := meta.InitReceipt{NodeUID: uid, Revision: n.Revision, Endpoints: n.Endpoints, Binding: n.Binding, BootID: [16]byte{1}, Nonce: [16]byte{1}, Capacity: 1}
		if r, err := store.ApplyCommand(index, 1, meta.Command{Kind: meta.CmdActivateNode, ClusterUID: "cluster", MetaGroupUID: "meta", Admin: &meta.AdminContext{ActionID: meta.ActionID("workflow-activate-" + string(uid)), Principal: "operator", Reason: "完整策略夹具"}, ActivateNode: &meta.ActivateNodeInput{NodeUID: uid, ExpectedRevision: n.Revision, Receipt: receipt}}); err != nil || r.Code != meta.CodeApplied {
			t.Fatal("完整工作流夹具index", index, r, err, errors.Unwrap(err))
		}
		n.Revision++
		n.State = meta.NodeActive
		roles := meta.NodeRoleData
		if i == 0 {
			roles |= meta.NodeRoleController
		}
		attributes = append(attributes, meta.NodeAttributes{NodeUID: uid, NodeRevision: n.Revision, Roles: roles, FaultDomain: fmt.Sprintf("rack-%d", i)})
		if i == 0 {
			owner = n
		}
	}
	index++
	if r, err := store.ApplyCommand(index, 1, meta.Command{Kind: meta.CmdEnableControlCatalog, ClusterUID: "cluster", MetaGroupUID: "meta", Admin: &meta.AdminContext{ActionID: "workflow-catalog", Principal: "operator", Reason: "完整策略夹具"}, EnableControlCatalog: &meta.EnableControlCatalogInput{Attributes: attributes}}); err != nil || r.Code != meta.CodeApplied {
		t.Fatal("完整工作流夹具index", index, r, err, errors.Unwrap(err))
	}
	claimCommand := serviceSessionStoreCommand(t, owner, "workflow-claim", 0, 0, 1)
	index++
	if r, err := store.ApplyCommand(index, 1, claimCommand); err != nil || r.Code != meta.CodeApplied {
		t.Fatal("完整工作流夹具index", index, r, err, errors.Unwrap(err))
	}
	claim := meta.ServiceClaim{ClusterUID: "cluster", MetaGroupUID: "meta", Instance: meta.ServiceInstanceID{NodeUID: owner.UID, ServiceEpoch: 1, BootID: [16]byte{1}}, PublicKey: claimCommand.BeginServiceTakeover.Start.PublicKey, ActionID: claimCommand.Admin.ActionID, Position: queue.Position{Index: index}}
	_, _, private := serviceSessionStoreStart(owner, "workflow-key", 0, 0, 1)
	instance := claim.Instance
	registration := meta.RegisterServiceInput{Claim: claim, Instance: instance, PublicKey: claim.PublicKey, ProofNonce: [16]byte{2}}
	registration.ProofSignature = ed25519.Sign(private, meta.ServiceRegistrationSigningBytes("cluster", registration))
	register := meta.Command{Kind: meta.CmdRegisterService, ClusterUID: "cluster", MetaGroupUID: "meta", Admin: &meta.AdminContext{ActionID: "register-workflow-service", Principal: "operator", Reason: "workflow paging fixture"}, RegisterService: &registration}
	index++
	if r, err := store.ApplyCommand(index, 1, register); err != nil || r.Code != meta.CodeApplied {
		store.Close()
		t.Fatal(err)
	}
	definition := meta.QueueDefinition{UID: "queue-workflow-page", Name: "workflow-page", Revision: 1, Policy: queue.DefaultTaskPolicy(1), RF: 3, LifecycleEpoch: 1, Mode: queue.ModeCreating, Partitions: []queue.PartitionUID{"partition-a", "partition-b", "partition-c"}}
	partitions := make([]meta.PartitionDefinition, 0, 3)
	for i, partitionID := range definition.Partitions {
		base := uint64(i*10 + 11)
		partitions = append(partitions, meta.PartitionDefinition{UID: partitionID, QueueUID: definition.UID, OwnerGroupUID: queue.OwnerGroupUID("owner-" + string(rune('a'+i))), PlacementEpoch: 1, State: meta.PartitionCreating, Replicas: []meta.ReplicaPlacement{{NodeUID: "node-a", ReplicaID: base}, {NodeUID: "node-b", ReplicaID: base + 1}, {NodeUID: "node-c", ReplicaID: base + 2}}})
	}
	create := meta.Command{Kind: meta.CmdCreateQueue, ClusterUID: "cluster", MetaGroupUID: "meta", Admin: &meta.AdminContext{ActionID: "create-workflow-page-queue", Principal: "operator", Reason: "workflow paging fixture"}, CreateQueue: &meta.CreateQueueInput{Definition: definition, Partitions: partitions}}
	index++
	if r, err := store.ApplyCommand(index, 1, create); err != nil || r.Code != meta.CodeApplied {
		store.Close()
		t.Fatal(err)
	}
	update := meta.Command{Kind: meta.CmdUpdateQueuePolicyRollout, ClusterUID: "cluster", MetaGroupUID: "meta", Admin: &meta.AdminContext{ActionID: "rollout-workflow-page", Principal: "operator", Reason: "workflow paging fixture"}, UpdateQueuePolicyRollout: &meta.UpdateQueuePolicyRolloutInput{QueueUID: definition.UID, ExpectedRevision: 1, Policy: queue.DefaultTaskPolicy(2)}}
	index++
	if r, err := store.ApplyCommand(index, 1, update); err != nil || r.Code != meta.CodeApplied {
		store.Close()
		t.Fatal(err)
	}
	_, read, err := store.Query(Query{Kind: QueryPolicyRollout, ActionID: "rollout-workflow-page"})
	if err != nil || !read.Found || read.PolicyRollout == nil {
		store.Close()
		t.Fatalf("读取 rollout fixture 失败: value=%+v err=%v", read, err)
	}
	return store, *read.PolicyRollout, private, instance
}

func recordWorkflowPolicyObservation(t *testing.T, store *StateStore, record meta.PolicyRolloutRecord, private ed25519.PrivateKey, instance meta.ServiceInstanceID, targetIndex int, action meta.ActionID) {
	t.Helper()
	state, err := store.Meta()
	if err != nil {
		t.Fatal(err)
	}
	var public [32]byte
	copy(public[:], private.Public().(ed25519.PublicKey))
	_, current, err := store.Query(Query{Kind: QueryServiceSession, NodeUID: instance.NodeUID})
	if err != nil || current.ServiceSession == nil {
		t.Fatal(err)
	}
	head := current.ServiceSession
	claim := meta.ServiceClaim{ClusterUID: "cluster", MetaGroupUID: "meta", Instance: head.Instance, PublicKey: head.PublicKey, ActionID: head.ClaimActionID, Position: head.ClaimPosition}
	target := record.Targets[targetIndex]
	observation := meta.PolicyObservation{Use: meta.AuthorityData, Claim: claim, ClusterUID: "cluster", QueueUID: record.QueueUID, PartitionUID: target.PartitionUID, OwnerGroupUID: target.OwnerGroupUID, NodeUID: instance.NodeUID, BootID: instance.BootID, PublicKey: public, ReplicaID: uint64(11 + targetIndex*10), RunID: [16]byte{8}, Term: 1, LeaderSession: 1, MetaReadIndex: state.AppliedIndex, DefinitionRevision: record.DefinitionRevision, PolicyDigest: record.PolicyDigest}
	observation.Signature = ed25519.Sign(private, meta.PolicyObservationSigningBytes(observation))
	command := meta.Command{Kind: meta.CmdRecordPolicyObservation, ClusterUID: "cluster", MetaGroupUID: "meta", Admin: &meta.AdminContext{ActionID: action, Principal: "operator", Reason: "workflow paging ack"}, RecordPolicyObservation: &meta.RecordPolicyObservationInput{ActionID: record.ActionID, Observation: observation}}
	if _, err := store.ApplyCommand(state.AppliedIndex+1, 1, command); err != nil {
		t.Fatalf("确认策略目标 %s: %v cause=%v", target.PartitionUID, err, errors.Unwrap(err))
	}
}

func TestWorkflowPagesCarryCompleteStatusAndRejectStaleCursors(t *testing.T) {
	store, initial, private, instance := workflowPolicyPagingFixture(t)
	defer store.Close()
	firstQuery := Query{Kind: QueryPolicyRollout, ActionID: initial.ActionID, Limit: 1}
	_, first, err := store.Query(firstQuery)
	if err != nil || first.PolicyRolloutPage == nil {
		t.Fatalf("第一页缺少分页状态: page=%+v err=%v", first.PolicyRolloutPage, err)
	}
	page := first.PolicyRolloutPage
	if page.Status != meta.WorkflowPending || page.TargetCount != 3 || page.MissingCount != 3 || len(page.Missing) != 1 || page.Missing[0] != "partition-a" || page.Next == nil {
		t.Fatalf("第一页没有反映完整 pending 覆盖集: %+v", page)
	}
	clone := first.Clone()
	clone.PolicyRolloutPage.Missing[0] = "changed"
	clone.PolicyRolloutPage.Next.Offset++
	if page.Missing[0] != "partition-a" || page.Next.Offset != 1 {
		t.Fatal("分页 ReadValue.Clone 共享 missing 或 Next 内存")
	}
	queryClone := firstQuery.Clone()
	queryClone.WorkflowCursor = page.Next
	clonedQuery := queryClone.Clone()
	clonedQuery.WorkflowCursor.Offset++
	if page.Next.Offset != 1 {
		t.Fatal("Query.Clone 共享 WorkflowCursor 内存")
	}
	_, second, err := store.Query(Query{Kind: QueryPolicyRollout, ActionID: initial.ActionID, Limit: 1, WorkflowCursor: page.Next})
	if err != nil || second.PolicyRolloutPage == nil {
		t.Fatalf("第二页读取失败: page=%+v err=%v", second.PolicyRolloutPage, err)
	}
	if second.PolicyRolloutPage.Status != meta.WorkflowPending || second.PolicyRolloutPage.MissingCount != 3 || len(second.PolicyRolloutPage.Missing) != 1 || second.PolicyRolloutPage.Missing[0] != "partition-b" || second.PolicyRolloutPage.Next == nil {
		t.Fatalf("非最后页状态错误: %+v", second.PolicyRolloutPage)
	}
	_, full, err := store.Query(Query{Kind: QueryPolicyRollout, ActionID: initial.ActionID})
	if err != nil || full.PolicyRollout == nil || full.PolicyRolloutPage != nil || len(full.PolicyRollout.Targets) != 3 {
		t.Fatalf("Limit=0 旧完整查询兼容性被改变: value=%+v err=%v", full, err)
	}
	staleBeforeAck := *page.Next
	recordWorkflowPolicyObservation(t, store, initial, private, instance, 0, "observe-page-a")
	if _, _, err := store.Query(Query{Kind: QueryPolicyRollout, ActionID: initial.ActionID, Limit: 1, WorkflowCursor: &staleBeforeAck}); !errors.Is(err, ErrStaleWorkflowCursor) {
		t.Fatalf("目标确认增加 revision 后旧游标未 stale: %v", err)
	}
	_, revised, err := store.Query(Query{Kind: QueryPolicyRollout, ActionID: initial.ActionID, Limit: 1})
	if err != nil || revised.PolicyRolloutPage == nil || revised.PolicyRolloutPage.Revision != 2 || revised.PolicyRolloutPage.Status != meta.WorkflowPending || revised.PolicyRolloutPage.MissingCount != 2 || revised.PolicyRolloutPage.Missing[0] != "partition-b" || revised.PolicyRolloutPage.Next == nil {
		t.Fatalf("确认一个 target 后全量状态或第一页错误: %+v err=%v", revised.PolicyRolloutPage, err)
	}
	staleBeforeAdvance := *revised.PolicyRolloutPage.Next
	state, err := store.Meta()
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Advance(state.AppliedIndex+1, 1, nil); err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.Query(Query{Kind: QueryPolicyRollout, ActionID: initial.ActionID, Limit: 1, WorkflowCursor: &staleBeforeAdvance}); !errors.Is(err, ErrStaleWorkflowCursor) {
		t.Fatalf("仅 Meta applied index 前进后旧游标未 stale: %v", err)
	}
	badOffset := staleBeforeAdvance
	state, err = store.Meta()
	if err != nil {
		t.Fatal(err)
	}
	badOffset.AppliedIndex = state.AppliedIndex
	badOffset.Offset = 99
	if _, _, err := store.Query(Query{Kind: QueryPolicyRollout, ActionID: initial.ActionID, Limit: 1, WorkflowCursor: &badOffset}); err == nil {
		t.Fatal("超过完整 missing 总数的游标 offset 未拒绝")
	}
	for targetIndex := 1; targetIndex < len(initial.Targets); targetIndex++ {
		_, current, err := store.Query(Query{Kind: QueryPolicyRollout, ActionID: initial.ActionID})
		if err != nil || current.PolicyRollout == nil {
			t.Fatalf("读取后续 ACK 的当前 rollout 失败: value=%+v err=%v", current, err)
		}
		recordWorkflowPolicyObservation(t, store, *current.PolicyRollout, private, instance, targetIndex, meta.ActionID(fmt.Sprintf("observe-page-%d", targetIndex)))
	}
	_, converged, err := store.Query(Query{Kind: QueryPolicyRollout, ActionID: initial.ActionID, Limit: 1})
	if err != nil || converged.PolicyRolloutPage == nil {
		t.Fatalf("读取完整完成页失败: page=%+v err=%v", converged.PolicyRolloutPage, err)
	}
	if converged.PolicyRolloutPage.Status != meta.WorkflowConverged || converged.PolicyRolloutPage.TargetCount != 3 || converged.PolicyRolloutPage.MissingCount != 0 || len(converged.PolicyRolloutPage.Missing) != 0 || converged.PolicyRolloutPage.Next != nil {
		t.Fatalf("所有 target 确认后应返回完整 CONVERGED 状态: %+v", converged.PolicyRolloutPage)
	}
}

func TestWorkflowCursorValidationAndZeroTargetEnforcementStatus(t *testing.T) {
	base := Query{Kind: QueryPolicyRollout, ActionID: "rollout", Limit: 1}
	cases := []Query{
		{Kind: QueryPolicyRollout, ActionID: "rollout", Limit: 129},
		{Kind: QueryPolicyRollout, ActionID: "rollout", Limit: 1, Cursor: &AssignmentCursor{}},
		{Kind: QueryPolicyRollout, ActionID: "rollout", Limit: 1, WorkflowCursor: &WorkflowCursor{Kind: QueryEnforcement, ActionID: "rollout", Revision: 1, AppliedIndex: 1, Offset: 1}},
		{Kind: QueryPolicyRollout, ActionID: "rollout", Limit: 1, WorkflowCursor: &WorkflowCursor{Kind: QueryPolicyRollout, ActionID: "other", Revision: 1, AppliedIndex: 1, Offset: 1}},
		{Kind: QueryPolicyRollout, ActionID: "rollout", Limit: 1, WorkflowCursor: &WorkflowCursor{Kind: QueryPolicyRollout, ActionID: "rollout", Revision: 0, AppliedIndex: 1, Offset: 1}},
		{Kind: QueryPolicyRollout, ActionID: "rollout", Limit: 1, WorkflowCursor: &WorkflowCursor{Kind: QueryPolicyRollout, ActionID: "rollout", Revision: 1, AppliedIndex: 1, Offset: 0}},
		{Kind: QueryQueue, QueueUID: "q", WorkflowCursor: &WorkflowCursor{Kind: QueryPolicyRollout, ActionID: "rollout", Revision: 1, AppliedIndex: 1, Offset: 1}},
	}
	for _, query := range cases {
		if err := query.Validate(); err == nil {
			t.Errorf("非法 workflow 分页查询被接受: %+v", query)
		}
	}
	if err := base.Validate(); err != nil {
		t.Fatalf("首个 workflow 分页请求无效: %v", err)
	}
	store, err := OpenFreshState(filepath.Join(t.TempDir(), "zero-target-enforcement.db"), testMetaIdentity(1), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if _, err := store.ApplyCommand(1, 1, stateTestGenesis()); err != nil {
		t.Fatal(err)
	}
	credential := meta.CredentialRecord{ID: "00000000000000000000000000000001", SecretHash: [32]byte{1}, Principal: "root", Roles: []meta.RoleID{"root"}, Status: meta.CredentialActive, Revision: 1, SecurityEpoch: 1}
	role := meta.RoleRecord{ID: "root", Revision: 1, Grants: []meta.Grant{{Permission: meta.PermissionCredentialManage, Resource: meta.Resource{Kind: meta.ResourceCluster, ClusterUID: "cluster"}}}}
	bootstrap := meta.Command{Kind: meta.CmdBootstrapSecurity, ClusterUID: "cluster", MetaGroupUID: "meta", Admin: &meta.AdminContext{ActionID: "bootstrap-zero-target", Principal: "root", Reason: "workflow paging fixture"}, BootstrapSecurity: &meta.BootstrapSecurityInput{Credential: credential, Role: role}}
	if _, err := store.ApplyCommand(2, 1, bootstrap); err != nil {
		t.Fatal(err)
	}
	_, paged, err := store.Query(Query{Kind: QueryEnforcement, ActionID: "bootstrap-zero-target", Limit: 1})
	if err != nil || paged.EnforcementPage == nil {
		t.Fatalf("零 target enforcement 分页查询失败: page=%+v err=%v", paged.EnforcementPage, err)
	}
	if paged.EnforcementPage.Status != meta.WorkflowEnforced || paged.EnforcementPage.TargetCount != 0 || paged.EnforcementPage.MissingCount != 0 || len(paged.EnforcementPage.Missing) != 0 || paged.EnforcementPage.Next != nil {
		t.Fatalf("零 service targets 应报告 ENFORCED: %+v", paged.EnforcementPage)
	}
	_, full, err := store.Query(Query{Kind: QueryEnforcement, ActionID: "bootstrap-zero-target"})
	if err != nil || full.Enforcement == nil || full.EnforcementPage != nil || full.Enforcement.Status() != meta.WorkflowEnforced {
		t.Fatalf("Limit=0 Enforcement 完整对象或零 target 状态错误: %+v err=%v", full, err)
	}
}

func TestStalePolicyRolloutCASIsAuditedAndMetaContinues(t *testing.T) {
	store, err := OpenFreshState(filepath.Join(t.TempDir(), "stale-rollout-cas.db"), testMetaIdentity(1), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if _, err := store.ApplyCommand(1, 1, stateTestGenesis()); err != nil {
		t.Fatal(err)
	}
	stateTestPrepareNodes(t, store, 2)

	definition := meta.QueueDefinition{
		UID: "queue-stale-rollout", Name: "stale-rollout", Revision: 1,
		Policy: queue.DefaultTaskPolicy(1), RF: 3, LifecycleEpoch: 1, Mode: queue.ModeCreating,
		Partitions: []queue.PartitionUID{"partition-a", "partition-b"},
	}
	partitions := []meta.PartitionDefinition{
		{UID: "partition-a", QueueUID: definition.UID, OwnerGroupUID: "owner-a", PlacementEpoch: 1, State: meta.PartitionCreating, Replicas: []meta.ReplicaPlacement{{NodeUID: "node-a", ReplicaID: 11}, {NodeUID: "node-b", ReplicaID: 12}, {NodeUID: "node-c", ReplicaID: 13}}},
		{UID: "partition-b", QueueUID: definition.UID, OwnerGroupUID: "owner-b", PlacementEpoch: 1, State: meta.PartitionCreating, Replicas: []meta.ReplicaPlacement{{NodeUID: "node-a", ReplicaID: 21}, {NodeUID: "node-b", ReplicaID: 22}, {NodeUID: "node-c", ReplicaID: 23}}},
	}
	create := meta.Command{Kind: meta.CmdCreateQueue, ClusterUID: "cluster", MetaGroupUID: "meta", Admin: &meta.AdminContext{ActionID: "create-stale-rollout-queue", Principal: "operator", Reason: "stale rollout CAS regression"}, CreateQueue: &meta.CreateQueueInput{Definition: definition, Partitions: partitions}}
	if result, err := store.ApplyCommand(5, 1, create); err != nil || result.Code != meta.CodeApplied {
		t.Fatalf("创建 CREATING 队列失败: result=%+v err=%v", result, err)
	}
	plan, err := meta.PlanDigest(definition, partitions)
	if err != nil {
		t.Fatal(err)
	}
	attempt := meta.AttemptID{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}
	begin := meta.Command{Kind: meta.CmdBeginQueueCreation, ClusterUID: "cluster", MetaGroupUID: "meta", Admin: &meta.AdminContext{ActionID: "begin-stale-rollout-queue", Principal: "operator", Reason: "stale rollout CAS regression"}, BeginQueueCreation: &meta.BeginQueueCreationInput{QueueUID: definition.UID, ExpectedRevision: 1, AttemptID: attempt, PlanDigest: plan}}
	if result, err := store.ApplyCommand(6, 1, begin); err != nil || result.Code != meta.CodeApplied {
		t.Fatalf("开始队列创建失败: result=%+v err=%v", result, err)
	}

	var receipts []meta.ReplicaReadiness
	index := uint64(7)
	for _, partition := range partitions {
		voters := make([]uint64, 0, len(partition.Replicas))
		for _, placement := range partition.Replicas {
			voters = append(voters, placement.ReplicaID)
		}
		scope := logcodec.Scope{ClusterUID: "cluster", QueueUID: definition.UID, OwnerGroupUID: partition.OwnerGroupUID, PartitionUID: partition.UID}
		genesisDigest, err := meta.GenesisDigest(scope, voters)
		if err != nil {
			t.Fatal(err)
		}
		for replicaIndex, placement := range partition.Replicas {
			receipt := meta.ReplicaReadiness{
				AttemptID: attempt, Scope: scope, NodeUID: placement.NodeUID, ReplicaID: placement.ReplicaID,
				PlacementEpoch: 1, BootID: [16]byte{byte(replicaIndex + 1)}, RunID: [16]byte{byte(replicaIndex + 4)}, Nonce: [16]byte{byte(replicaIndex + 7)},
				RuntimeEpoch: 1, CommitIndex: 4, AppliedIndex: 3, PersistedIndex: 3, GenesisPosition: queue.Position{Index: 2}, AppliedTerm: 1,
				GenesisDigest: genesisDigest, ConfState: raftpb.ConfState{Voters: append([]uint64(nil), voters...)}, Enabled: true, RebuildComplete: true,
			}
			receipts = append(receipts, receipt)
			ready := meta.Command{Kind: meta.CmdRecordReplicaReady, ClusterUID: "cluster", MetaGroupUID: "meta", Admin: &meta.AdminContext{ActionID: meta.ActionID(fmt.Sprintf("ready-stale-rollout-%d", index)), Principal: "operator", Reason: "stale rollout CAS regression"}, RecordReplicaReady: &meta.RecordReplicaReadyInput{Receipt: receipt}}
			if result, err := store.ApplyCommand(index, 1, ready); err != nil || result.Code != meta.CodeApplied {
				t.Fatalf("记录 partition %s replica %d readiness 失败: result=%+v err=%v", partition.UID, placement.ReplicaID, result, err)
			}
			index++
		}
	}
	digest, err := meta.ReadinessDigest(receipts)
	if err != nil {
		t.Fatal(err)
	}
	activate := meta.Command{Kind: meta.CmdActivateQueueCreation, ClusterUID: "cluster", MetaGroupUID: "meta", Admin: &meta.AdminContext{ActionID: "activate-stale-rollout-queue", Principal: "operator", Reason: "stale rollout CAS regression"}, ActivateQueueCreation: &meta.ActivateQueueCreationInput{QueueUID: definition.UID, AttemptID: attempt, ExpectedRevision: 1, ReceiptDigest: digest}}
	if result, err := store.ApplyCommand(13, 1, activate); err != nil || result.Code != meta.CodeApplied || result.Revision != 2 {
		t.Fatalf("激活双 partition 队列失败: result=%+v err=%v", result, err)
	}
	_, topology, err := store.Query(Query{Kind: QueryQueueTopology, QueueUID: definition.UID})
	if err != nil || topology.Topology == nil || topology.Topology.Definition.Mode != queue.ModeActive || topology.Topology.Definition.Revision != 2 || len(topology.Topology.Partitions) != 2 {
		t.Fatalf("真实 ACTIVE topology 不符合 CAS 测试前置条件: topology=%+v err=%v", topology.Topology, err)
	}

	staleAction := meta.ActionID("stale-rollout-expected-revision")
	stale := meta.Command{Kind: meta.CmdUpdateQueuePolicyRollout, ClusterUID: "cluster", MetaGroupUID: "meta", Admin: &meta.AdminContext{ActionID: staleAction, Principal: "operator", Reason: "stale rollout CAS regression"}, UpdateQueuePolicyRollout: &meta.UpdateQueuePolicyRolloutInput{QueueUID: definition.UID, ExpectedRevision: 1, Policy: queue.DefaultTaskPolicy(2)}}
	result, err := store.ApplyCommand(14, 1, stale)
	if err != nil || result.Code != meta.CodeConflict {
		t.Fatalf("旧 ExpectedRevision 必须是已审计 CodeConflict outcome，而非停住 Meta: result=%+v err=%v (cause=%v)", result, err, errorCauseChain(err))
	}
	if result.AppliedPosition.Index != 14 || result.QueueUID != definition.UID || result.Revision != 2 || result.AuditSequence == 0 {
		t.Fatalf("旧 CAS conflict outcome 缺少实际 queue/revision/applied/audit 绑定: %+v", result)
	}
	_, actionValue, err := store.Query(Query{Kind: QueryAction, ActionID: staleAction})
	if err != nil || !actionValue.Found || actionValue.Action == nil || actionValue.Action.FirstResult.Code != meta.CodeConflict {
		t.Fatalf("旧 CAS conflict Action 不可查询或结果错误: action=%+v err=%v", actionValue.Action, err)
	}
	_, auditValue, err := store.Query(Query{Kind: QueryAudit, AuditSequence: result.AuditSequence})
	if err != nil || !auditValue.Found || auditValue.Audit == nil || auditValue.Audit.Result.Code != meta.CodeConflict || auditValue.Audit.Context.ActionID != staleAction {
		t.Fatalf("旧 CAS conflict Audit 不可查询或结果错误: audit=%+v err=%v", auditValue.Audit, err)
	}
	_, rolloutValue, err := store.Query(Query{Kind: QueryPolicyRollout, ActionID: staleAction})
	if err != nil || rolloutValue.Found || rolloutValue.PolicyRollout != nil {
		t.Fatalf("旧 CAS conflict 不应创建 rollout: found=%v value=%+v err=%v", rolloutValue.Found, rolloutValue.PolicyRollout, err)
	}
	_, unchanged, err := store.Query(Query{Kind: QueryQueueTopology, QueueUID: definition.UID})
	if err != nil || unchanged.Topology == nil || unchanged.Topology.Definition.Revision != 2 || unchanged.Topology.Definition.Policy.PolicyVersion != 1 {
		t.Fatalf("旧 CAS conflict 改写了队列 revision/policy: topology=%+v err=%v", unchanged.Topology, err)
	}

	legalAction := meta.ActionID("legal-rollout-after-conflict")
	legal := meta.Command{Kind: meta.CmdUpdateQueuePolicyRollout, ClusterUID: "cluster", MetaGroupUID: "meta", Admin: &meta.AdminContext{ActionID: legalAction, Principal: "operator", Reason: "stale rollout CAS regression"}, UpdateQueuePolicyRollout: &meta.UpdateQueuePolicyRolloutInput{QueueUID: definition.UID, ExpectedRevision: topology.Topology.Definition.Revision, Policy: queue.DefaultTaskPolicy(2)}}
	legalResult, err := store.ApplyCommand(15, 1, legal)
	if err != nil || legalResult.Code != meta.CodeApplied || legalResult.Revision != 3 {
		t.Fatalf("Meta 未能在已记录旧 CAS conflict 后继续合法 CAS: result=%+v err=%v (cause=%v)", legalResult, err, errorCauseChain(err))
	}
	_, legalRollout, err := store.Query(Query{Kind: QueryPolicyRollout, ActionID: legalAction})
	if err != nil || !legalRollout.Found || legalRollout.PolicyRollout == nil || len(legalRollout.PolicyRollout.Targets) != 2 || legalRollout.PolicyRollout.Status() != meta.WorkflowPending {
		t.Fatalf("合法后续 CAS 未创建双 partition rollout: value=%+v err=%v", legalRollout.PolicyRollout, err)
	}
}

func errorCauseChain(err error) string {
	if err == nil {
		return "<nil>"
	}
	var parts []string
	for depth := 0; err != nil && depth < 12; depth++ {
		parts = append(parts, fmt.Sprintf("%T: %v", err, err))
		err = errors.Unwrap(err)
	}
	return strings.Join(parts, " <- ")
}

func TestInternalPendingQueriesAreWholeSetsAndCloneDeeply(t *testing.T) {
	q := Query{Kind: QueryPendingEnforcements}
	if err := q.Validate(); err != nil {
		t.Fatal(err)
	}
	for _, invalid := range []Query{{Kind: QueryPendingEnforcements, Cursor: &AssignmentCursor{}}, {Kind: QueryPendingPolicyRollouts, Limit: 1}, {Kind: QueryPendingEnforcements, ActionID: "one"}} {
		if err := invalid.Validate(); err == nil {
			t.Fatalf("pending query accepted target/paging: %+v", invalid)
		}
	}
	value := ReadValue{Found: true, PendingEnforcements: []meta.EnforcementRecord{{ActionID: "a", Revision: 1, SecurityEpoch: 1, SecurityDigest: [32]byte{1}, CommitPosition: queue.Position{Index: 1}, Targets: []meta.EnforcementTarget{{Instance: meta.ServiceInstanceID{NodeUID: "node", BootID: [16]byte{1}}}}}}}
	clone := value.Clone()
	clone.PendingEnforcements[0].Targets[0].Instance.NodeUID = "mutated"
	if value.PendingEnforcements[0].Targets[0].Instance.NodeUID != "node" {
		t.Fatal("ReadValue pending workflow clone 未深复制")
	}
	store, err := OpenFreshState(filepath.Join(t.TempDir(), "pending-query.db"), testMetaIdentity(1), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	for _, kind := range []QueryKind{QueryPendingEnforcements, QueryPendingPolicyRollouts} {
		_, result, err := store.Query(Query{Kind: kind})
		if err != nil || !result.Found {
			t.Fatalf("内部完整pending query %s 失败: found=%v err=%v", kind, result.Found, err)
		}
		if kind == QueryPendingEnforcements && len(result.PendingEnforcements) != 0 || kind == QueryPendingPolicyRollouts && len(result.PendingPolicyRollouts) != 0 {
			t.Fatalf("fresh state pending query 非空: %s", kind)
		}
	}
}
