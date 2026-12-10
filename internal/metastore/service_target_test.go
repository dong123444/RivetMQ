package metastore

import (
	"crypto/ed25519"
	"errors"
	"reflect"
	"testing"

	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/queue"
	bolt "go.etcd.io/bbolt"
)

// 在既有真实claim/授权/冻结/原生重开场景中补齐单target审计，而不另造缺来源的数据库行。
func assertServiceTargetRecordNative(t *testing.T, store *StateStore, index *uint64, grantCommand meta.Command, subjectKey ed25519.PrivateKey, part meta.PartitionDefinition) {
	t.Helper()
	_, directory, err := store.Query(Query{Kind: QueryNode, NodeUID: "node-a"})
	if err != nil || directory.Node == nil {
		t.Fatal(err)
	}
	coordinatorNode := *directory.Node
	start := serviceSessionStoreCommand(t, coordinatorNode, "target-coordinator", 0, 0, 91)
	(*index)++
	if r, err := store.ApplyCommand(*index, 1, start); err != nil || r.Code != meta.CodeApplied {
		t.Fatal("原生协调者claim", r, err)
	}
	coordinator := meta.ServiceClaim{ClusterUID: "cluster", MetaGroupUID: "meta", Instance: meta.ServiceInstanceID{NodeUID: coordinatorNode.UID, ServiceEpoch: 1, BootID: [16]byte{91}}, PublicKey: start.BeginServiceTakeover.Start.PublicKey, ActionID: start.Admin.ActionID, Position: queue.Position{Index: *index}}
	_, admin, coordinatorKey := serviceSessionStoreStart(coordinatorNode, "target-coordinator-register", 0, 0, 91)
	register := meta.RegisterServiceInput{Claim: coordinator, Instance: coordinator.Instance, PublicKey: coordinator.PublicKey, ProofNonce: [16]byte{92}}
	register.ProofSignature = ed25519.Sign(coordinatorKey, meta.ServiceRegistrationSigningBytes("cluster", register))
	(*index)++
	if r, err := store.ApplyCommand(*index, 1, meta.Command{Kind: meta.CmdRegisterService, ClusterUID: "cluster", MetaGroupUID: "meta", Admin: admin, RegisterService: &register}); err != nil || r.Code != meta.CodeApplied {
		t.Fatal("原生协调者登记", r, err)
	}
	var grant meta.ServiceDataGrant
	if err := store.db.View(func(tx *bolt.Tx) error {
		g, found := newBoltReadView(tx, store.identity).ServiceDataGrant(grantCommand.Admin.ActionID)
		if !found {
			return errors.New("缺少原授权")
		}
		grant = g
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	control := meta.ServiceTargetControl{Kind: meta.ServiceTargetObserve, Coordinator: coordinator, Grant: grant, Target: grant.Targets[0], Owner: grant.Claim.Instance.NodeUID, OwnerReplicaID: part.Replicas[0].ReplicaID, BootstrapDigest: [32]byte{9}, Nonce: [16]byte{93}}
	message, err := meta.ServiceTargetControlSigningBytes(control)
	if err != nil {
		t.Fatal(err)
	}
	control.Signature = ed25519.Sign(coordinatorKey, message)
	assertOwnDataControlNative(t, store, grant.Claim, control, coordinatorKey)
	token := queue.ServiceToken{ClusterUID: "cluster", MetaGroupUID: "meta", NodeUID: string(grant.Claim.Instance.NodeUID), Epoch: grant.Claim.Instance.ServiceEpoch, BootID: grant.Claim.Instance.BootID, PublicKey: grant.Claim.PublicKey}
	fence := queue.ServiceFenceRecord{Token: token, ClaimActionID: string(grant.Claim.ActionID), ClaimPosition: grant.Claim.Position, InstalledPosition: queue.Position{Index: 2}}
	capability := queue.ServiceCapabilityRecord{Input: queue.ServiceCapabilityInput{Fence: queue.ServiceFenceInput{Token: token, ClaimActionID: fence.ClaimActionID, ClaimPosition: fence.ClaimPosition}, GrantActionID: string(grant.ActionID), GrantPosition: grant.Position, Target: control.Target}, InstalledPosition: queue.Position{Index: 3}}
	configuration, _ := meta.ServiceTargetConfigurationDigest([]uint64{control.OwnerReplicaID})
	observed := meta.ServiceTargetObservation{Subject: grant.Claim, GrantActionID: grant.ActionID, GrantPosition: grant.Position, GrantDigest: grant.Digest, Target: control.Target, Reporter: grant.Claim, Nonce: control.Nonce, ReplicaID: control.OwnerReplicaID, RunID: [16]byte{94}, RequestID: [16]byte{95}, Term: 1, LeaderSession: 2, RuntimeEpoch: 3, ReadIndex: 3, AppliedIndex: 4, CommitIndex: 5, ConfigurationDigest: configuration, Fence: fence, Capability: capability}
	copy(observed.RequestDigest[:], message)
	message, err = meta.ServiceTargetObservationSigningBytes(observed)
	if err != nil {
		t.Fatal(err)
	}
	observed.Signature = ed25519.Sign(subjectKey, message)
	in := meta.RecordServiceTargetInput{Coordinator: coordinator, ControlSignature: control.Signature, Observation: observed}
	command := meta.Command{Kind: meta.CmdRecordServiceTarget, ClusterUID: "cluster", MetaGroupUID: "meta", Admin: &meta.AdminContext{ActionID: "target-native-record", Principal: "node", Reason: "实际事务验证完整原请求"}, RecordServiceTarget: &in}
	(*index)++
	if err := store.db.View(func(tx *bolt.Tx) error {
		view := newBoltReadView(tx, store.identity)
		header, err := loadStoreHeader(tx)
		if err != nil {
			return err
		}
		batch, r, err := meta.Reduce(view, command, meta.ApplyContext{ClusterUID: "cluster", MetaGroupUID: "meta", Position: queue.Position{Index: *index}})
		if err != nil || r.Code != meta.CodeApplied {
			return errors.Join(errors.New("原生目标合法候选失败"), err)
		}
		if err := validateMutationState(tx, view, batch, header, *index, 1); err != nil {
			return err
		}
		// 未授予的协调者也能自签；静态自洽不代表实际Meta来源存在。
		forged := command.Clone()
		forged.RecordServiceTarget.Coordinator.ActionID = "never-issued-coordinator"
		badControl := control.Clone()
		badControl.Coordinator = forged.RecordServiceTarget.Coordinator
		message, err := meta.ServiceTargetControlSigningBytes(badControl)
		if err != nil {
			return err
		}
		forged.RecordServiceTarget.ControlSignature = ed25519.Sign(coordinatorKey, message)
		copy(forged.RecordServiceTarget.Observation.RequestDigest[:], message)
		message, err = meta.ServiceTargetObservationSigningBytes(forged.RecordServiceTarget.Observation)
		if err != nil {
			return err
		}
		forged.RecordServiceTarget.Observation.Signature = ed25519.Sign(subjectKey, message)
		candidate := batch.Clone()
		request := forged.RecordServiceTarget.Clone()
		candidate.AuditWrites[0].TargetRequest = &request
		fp, err := meta.AdminFingerprint(forged)
		if err != nil {
			return err
		}
		candidate.AuditWrites[0].Fingerprint = fp
		candidate.ActionWrites[0].Fingerprint = fp
		if err := candidate.Validate(); err != nil {
			return errors.Join(errors.New("来源反例未保持静态自洽"), err)
		}
		if err := validateMutationState(tx, newBoltReadView(tx, store.identity), candidate, header, *index, 1); err == nil {
			t.Error("raw接受未授予但自签完整的协调者")
		}
		candidate = batch.Clone()
		candidate.ServiceLifecycle = nil
		candidate.AuditWrites[0].ServiceLifecycleDigest = [32]byte{}
		candidate.AuditWrites[0].Result.Code = meta.CodeInvalidState
		candidate.ActionWrites[0].FirstResult = candidate.AuditWrites[0].Result
		if err := candidate.Validate(); err != nil {
			return errors.Join(errors.New("伪拒绝未保持静态自洽"), err)
		}
		if err := validateMutationState(tx, newBoltReadView(tx, store.identity), candidate, header, *index, 1); err == nil {
			t.Error("raw接受与完整实际观察矛盾的伪拒绝")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	r, err := store.ApplyCommand(*index, 1, command)
	if err != nil || r.Code != meta.CodeApplied {
		t.Fatal("原生目标记录失败", r, err)
	}
	_, audit, err := store.Query(Query{Kind: QueryAudit, AuditSequence: r.AuditSequence})
	if err != nil || audit.Audit == nil || audit.Audit.TargetRequest == nil || !reflect.DeepEqual(*audit.Audit.TargetRequest, in) {
		t.Fatal("原生目标完整审计丢失", err)
	}
	(*index)++
	duplicate := command.Clone()
	duplicate.Admin.ActionID = "target-native-duplicate"
	if r, err := store.ApplyCommand(*index, 1, duplicate); err != nil || r.Code != meta.CodeAlreadyApplied {
		t.Fatal("已证实目标产生第二份证据或丢回执", r, err)
	}
	query := Query{Kind: QueryAuthSnapshot, Authority: &AuthorityQuery{Claim: grant.Claim, Use: meta.AuthorityData, Instance: grant.Claim.Instance, PublicKey: grant.Claim.PublicKey, QueueUIDs: []queue.QueueUID{grant.Targets[0].QueueUID}}}
	_, snapshot, err := store.Query(query)
	if err != nil || snapshot.AuthSnapshot == nil || snapshot.AuthSnapshot.DataGrant == nil {
		t.Fatal("原生目标完整证据未生成DATA投影", err)
	}
	managementQuery := query.Clone()
	managementQuery.Authority.Use = meta.AuthorityManagement
	_, management, err := store.Query(managementQuery)
	if err != nil || management.AuthSnapshot == nil || management.AuthSnapshot.DataPlan == nil || management.AuthSnapshot.DataPlan.Grant == nil {
		t.Fatal("同事务原生规划投影缺失", err)
	}
	_, internalPlan, err := store.Query(Query{Kind: QueryServiceDataPlan, Instance: grant.Claim.Instance})
	if err != nil || !internalPlan.Found || internalPlan.ServiceDataPlan == nil || !reflect.DeepEqual(*internalPlan.ServiceDataPlan, *management.AuthSnapshot.DataPlan) {
		t.Fatal("固定内部调度视图与实际当前账本不一致", err)
	}
	// 安全enforcement冻结应包含截至提交前的目标观察，不能只重建grant历史。
	if err := store.db.View(func(tx *bolt.Tx) error {
		logical := newBoltReadView(tx, store.identity).meta
		frozen, err := serviceLedgerBefore(tx, logical, grant.Claim.Instance, queue.Position{Index: *index})
		if err != nil {
			return err
		}
		if !reflect.DeepEqual(frozen, internalPlan.ServiceDataPlan.Ledger) {
			return errors.New("安全冻结重建遗漏已提交目标观察")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	stale := grant.Claim.Instance
	stale.ServiceEpoch++
	_, absent, err := store.Query(Query{Kind: QueryServiceDataPlan, Instance: stale})
	if err != nil || absent.Found || absent.ServiceDataPlan != nil {
		t.Fatal("不同代次命中当前规划", err)
	}
	assertOwnDataLayoutNative(t, store, grant.Claim, grant.Targets[0])
	original := management.AuthSnapshot
	cloned := original.Clone()
	cloned.DataPlan.Ledger.Targets[0].PlacementEpoch++
	cloned.DataPlan.Grant.Targets[0].PlacementEpoch++
	cloned.Resources[0].Targets[0].PlacementEpoch++
	if original.DataPlan.Ledger.Targets[0] != grant.Targets[0] || original.DataPlan.Grant.Targets[0] != grant.Targets[0] || original.Resources[0].Targets[0] != grant.Targets[0] {
		t.Fatal("规划投影克隆回写可信快照")
	}
	if cloned.Validate() == nil {
		t.Fatal("规划投影自洽性损坏仍可供协调")
	}
	mixed := original.Clone()
	mixed.Use = meta.AuthorityData
	g := grant.Clone()
	mixed.DataGrant = &g
	if mixed.Validate() == nil {
		t.Fatal("管理规划被混入DATA权限投影")
	}

}

func assertOwnDataControlNative(t *testing.T, store *StateStore, owner meta.ServiceClaim, control meta.ServiceTargetControl, key ed25519.PrivateKey) {
	t.Helper()
	q := Query{Kind: QueryOwnDataControl, Authority: &AuthorityQuery{Claim: owner, Use: meta.AuthorityManagement, Instance: owner.Instance, PublicKey: owner.PublicKey}, OwnDataControl: &OwnDataControlQuery{Coordinator: control.Coordinator, QueueUID: control.Target.QueueUID, PartitionUID: control.Target.PartitionUID, Target: &control}}
	_, value, err := store.Query(q)
	if err != nil || !value.Found || value.OwnDataControl == nil || value.Topology == nil || value.ServiceSession == nil || value.OwnDataControl.CoordinatorNode.UID != control.Coordinator.Instance.NodeUID {
		t.Fatal("缺少同事务当前owner/协调者/原grant及目标投影", err)
	}
	digest, err := OwnDataControlDigest(owner, *q.OwnDataControl)
	if err != nil || digest != value.OwnDataControl.RequestDigest {
		t.Fatal("控制上下文未绑定原请求", err)
	}
	copy := q.Clone()
	copy.OwnDataControl.Coordinator.ActionID = "never-issued"
	if q.OwnDataControl.Coordinator != control.Coordinator {
		t.Fatal("Query clone回写原控制")
	}
	if _, _, err := store.Query(copy); err == nil {
		t.Fatal("协调者与签名控制不匹配仍被查询")
	}
	copy = q.Clone()
	copy.Authority.Claim.ActionID = "never-issued-owner"
	if _, denied, err := store.Query(copy); err != nil || denied.Found || denied.OwnDataControl != nil || denied.Topology != nil {
		t.Fatal("未授owner读到目标控制上下文", err)
	}
	copy = q.Clone()
	copy.OwnDataControl.Target.OwnerReplicaID++
	if _, _, err := store.Query(copy); err == nil {
		t.Fatal("错误目标副本破坏签名后仍允许查询")
	}
	copy = q.Clone()
	copy.Kind = QueryMeta
	if _, _, err := store.Query(copy); err == nil {
		t.Fatal("本机控制载荷进入普通Meta查询")
	}
	for _, mode := range []string{"unissued coordinator", "forged grant", "wrong replica"} {
		copy := q.Clone()
		c := copy.OwnDataControl.Target
		switch mode {
		case "unissued coordinator":
			c.Coordinator.ActionID = "never-issued-but-signed"
			copy.OwnDataControl.Coordinator = c.Coordinator
		case "forged grant":
			c.Grant.SecurityEpoch++
			c.Grant.Digest, err = meta.ServiceDataGrantDigest(c.Grant)
			if err != nil {
				t.Fatal(err)
			}
		case "wrong replica":
			c.OwnerReplicaID++
		}
		message, err := meta.ServiceTargetControlSigningBytes(*c)
		if err != nil {
			t.Fatal(err)
		}
		c.Signature = ed25519.Sign(key, message)
		if err := copy.Validate(); err != nil {
			t.Fatal("来源反例未保持合法签名", mode, err)
		}
		if _, denied, err := store.Query(copy); err != nil || denied.Found || denied.Topology != nil || denied.OwnDataControl != nil {
			t.Fatal("自签自洽反例绕过原生当前来源", mode, err)
		}
	}
	cloned := value.Clone()
	cloned.OwnDataControl.RequestDigest[0]++
	if cloned.OwnDataControl.RequestDigest == value.OwnDataControl.RequestDigest {
		t.Fatal("控制上下文clone共用可变投影")
	}
}

func assertOwnDataLayoutNative(t *testing.T, store *StateStore, claim meta.ServiceClaim, target queue.ServiceTarget) {
	t.Helper()
	authority := &AuthorityQuery{Claim: claim, Use: meta.AuthorityManagement, Instance: claim.Instance, PublicKey: claim.PublicKey}
	request := Query{Kind: "OWN_DATA_ASSIGNMENTS", Authority: authority, Limit: 1}
	_, page, err := store.Query(request)
	if err != nil || !page.Found || page.Assignments == nil || page.ServiceSession == nil || page.ServiceSession.Instance != claim.Instance || len(page.Assignments.Partitions) != 1 || page.Assignments.Partitions[0].UID != target.PartitionUID || page.AuthSnapshot != nil {
		t.Fatal("自身布局缺少同事务当前claim及精确assignment", err)
	}
	request.Kind, request.Limit, request.QueueUID = "OWN_DATA_TOPOLOGY", 0, target.QueueUID
	_, topology, err := store.Query(request)
	if err != nil || !topology.Found || topology.Topology == nil || topology.ServiceSession == nil || topology.Topology.Definition.UID != target.QueueUID || topology.AuthSnapshot != nil {
		t.Fatal("自身布局未返回完整受限拓扑", err)
	}
	request.Authority = &AuthorityQuery{Claim: claim, Use: meta.AuthorityManagement, Instance: claim.Instance, PublicKey: claim.PublicKey}
	request.Authority.Claim.ActionID = "unissued-own-layout"
	_, absent, err := store.Query(request)
	if err != nil || absent.Found || absent.Topology != nil || absent.ServiceSession != nil {
		t.Fatal("未授claim读取了布局", err)
	}
}

func TestServiceDataPlanQueryHasInternalScope(t *testing.T) {
	claim := meta.ServiceClaim{ClusterUID: "cluster", MetaGroupUID: "meta", Instance: meta.ServiceInstanceID{NodeUID: "node", ServiceEpoch: 1, BootID: [16]byte{1}}, PublicKey: [32]byte{2}, ActionID: "claim", Position: queue.Position{Index: 1}}
	query := Query{Kind: "SERVICE_DATA_PLAN", Instance: claim.Instance}
	if err := query.Validate(); err != nil {
		t.Fatal("缺少当前服务账本的固定内部查询", err)
	}
	query.ManagementClaim = claim
	if query.Validate() == nil {
		t.Fatal("规划内部查询被公开管理来源调用")
	}
}

func TestOwnDataPolicyNativeScope(t *testing.T) {
	store, own, _, instance := workflowPolicyPagingFixture(t)
	_, head, err := store.Query(Query{Kind: QueryServiceSession, NodeUID: instance.NodeUID})
	if err != nil || head.ServiceSession == nil {
		t.Fatal(err)
	}
	h := head.ServiceSession
	claim := meta.ServiceClaim{ClusterUID: "cluster", MetaGroupUID: "meta", Instance: instance, PublicKey: h.PublicKey, ActionID: h.ClaimActionID, Position: h.ClaimPosition}
	apply := func(c meta.Command) {
		t.Helper()
		state, err := store.Meta()
		if err != nil {
			t.Fatal(err)
		}
		if r, err := store.ApplyCommand(state.AppliedIndex+1, 1, c); err != nil || r.Code != meta.CodeApplied {
			t.Fatal(c.Kind, r, err)
		}
	}
	definition := meta.QueueDefinition{UID: "foreign-policy-q", Name: "foreign-policy", Revision: 1, Policy: queue.DefaultTaskPolicy(1), RF: 1, DevelopmentSingleNode: true, LifecycleEpoch: 1, Mode: queue.ModeCreating, Partitions: []queue.PartitionUID{"foreign-policy-p"}}
	part := meta.PartitionDefinition{UID: "foreign-policy-p", QueueUID: definition.UID, OwnerGroupUID: "foreign-policy-g", PlacementEpoch: 1, State: meta.PartitionCreating, Replicas: []meta.ReplicaPlacement{{NodeUID: "node-b", ReplicaID: 91}}}
	apply(meta.Command{Kind: meta.CmdCreateQueue, ClusterUID: "cluster", MetaGroupUID: "meta", Admin: &meta.AdminContext{ActionID: "foreign-policy-create", Principal: "test", Reason: "验证原生自身策略范围"}, CreateQueue: &meta.CreateQueueInput{Definition: definition, Partitions: []meta.PartitionDefinition{part}}})
	apply(meta.Command{Kind: meta.CmdUpdateQueuePolicyRollout, ClusterUID: "cluster", MetaGroupUID: "meta", Admin: &meta.AdminContext{ActionID: "foreign-policy-update", Principal: "test", Reason: "保留未分配队列真实活动策略"}, UpdateQueuePolicyRollout: &meta.UpdateQueuePolicyRolloutInput{QueueUID: definition.UID, ExpectedRevision: 1, Policy: queue.DefaultTaskPolicy(2)}})
	_, all, err := store.Query(Query{Kind: QueryPendingPolicyRollouts})
	if err != nil || len(all.PendingPolicyRollouts) != 2 {
		t.Fatal("合法双活动策略基线不存在", err)
	}
	q := Query{Kind: QueryOwnDataPolicy, Authority: &AuthorityQuery{Claim: claim, Use: meta.AuthorityManagement, Instance: claim.Instance, PublicKey: claim.PublicKey}}
	_, value, err := store.Query(q)
	if err != nil || !value.Found || len(value.PendingPolicyRollouts) != 1 || value.PendingPolicyRollouts[0].ActionID != own.ActionID {
		t.Fatal("原生策略范围泄漏或丢失", err, value.PendingPolicyRollouts)
	}
	cloned := value.Clone()
	cloned.PendingPolicyRollouts[0].Targets[0].PartitionUID = "changed"
	if value.PendingPolicyRollouts[0].Targets[0].PartitionUID == "changed" {
		t.Fatal("策略克隆共享可变目标")
	}
	q.Authority.Claim.ActionID = "unissued-policy"
	if _, denied, err := store.Query(q); err != nil || denied.Found || denied.PendingPolicyRollouts != nil {
		t.Fatal("未授Claim读到策略", err)
	}
	q.Authority.Claim = claim
	q.QueueUID = definition.UID
	if q.Validate() == nil {
		t.Fatal("自身策略混入任意队列目标")
	}
}

func TestServiceDiscoveryNative(t *testing.T) {
	store, _, _, instance := workflowPolicyPagingFixture(t)
	_, head, err := store.Query(Query{Kind: QueryServiceSession, NodeUID: instance.NodeUID})
	if err != nil || head.ServiceSession == nil {
		t.Fatal(err)
	}
	h := head.ServiceSession
	claim := meta.ServiceClaim{ClusterUID: "cluster", MetaGroupUID: "meta", Instance: instance, PublicKey: h.PublicKey, ActionID: h.ClaimActionID, Position: h.ClaimPosition}
	q := Query{Kind: "SERVICE_DIRECTORY", ManagementClaim: claim}
	_, directory, err := store.Query(q)
	if err != nil || !directory.Found || len(directory.Nodes) != 3 || len(directory.NodeAttributes) != 3 {
		t.Fatal("缺少当前服务受控完整目录", err)
	}
	for _, kind := range []QueryKind{"SERVICE_QUEUE_TOPOLOGY", "SERVICE_QUEUE_NAME"} {
		query := Query{Kind: kind, ManagementClaim: claim}
		if kind == "SERVICE_QUEUE_NAME" {
			query.Name = "workflow-page"
		} else {
			query.QueueUID = "queue-workflow-page"
		}
		_, value, err := store.Query(query)
		if err != nil || !value.Found || kind == "SERVICE_QUEUE_NAME" && value.QueueUID != "queue-workflow-page" || kind == "SERVICE_QUEUE_TOPOLOGY" && value.Topology == nil {
			t.Fatal("受控队列发现缺失", kind, err)
		}
		if kind == QueryServiceQueueTopology && (value.Node == nil || value.Node.UID != store.identity.NodeUID) {
			t.Fatal("受控拓扑没有保留实际Meta观测节点")
		}
		query.ManagementClaim.ActionID = "unissued-discovery"
		if _, value, err := store.Query(query); !errors.Is(err, ErrManagementReadStale) || value.Found || value.Topology != nil {
			t.Fatal("未授发现来源没有拒绝", err)
		}
	}
	q.ManagementClaim = meta.ServiceClaim{}
	if q.Validate() == nil {
		t.Fatal("无来源的受控发现被接受")
	}
}
