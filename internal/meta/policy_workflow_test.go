package meta

import (
	"crypto/ed25519"
	"crypto/rand"
	"fmt"
	"reflect"
	"testing"

	"github.com/dong123444/RivetMQ/internal/queue"
)

func signedPolicyObservationForTest(t *testing.T) PolicyObservation {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	o := PolicyObservation{ClusterUID: "cluster-a", QueueUID: "queue-a", PartitionUID: "part-a", OwnerGroupUID: "owner-a", NodeUID: "node-a", BootID: [16]byte{1}, ReplicaID: 3, RunID: [16]byte{2}, Term: 4, LeaderSession: 5, MetaReadIndex: 20, DefinitionRevision: 9, PolicyDigest: [32]byte{7}, Use: AuthorityData}
	copy(o.PublicKey[:], pub)
	o.Claim = ServiceClaim{ClusterUID: o.ClusterUID, MetaGroupUID: "meta-a", Instance: ServiceInstanceID{NodeUID: o.NodeUID, ServiceEpoch: 1, BootID: o.BootID}, PublicKey: o.PublicKey, ActionID: "claim-a", Position: queue.Position{Index: 4}}
	o.Signature = ed25519.Sign(priv, PolicyObservationSigningBytes(o))
	return o
}

func TestPolicyRolloutRejectsEmptyTargets(t *testing.T) {
	r := PolicyRolloutRecord{ActionID: "policy-a", Revision: 1, QueueUID: "queue-a", DefinitionRevision: 9, PolicyDigest: [32]byte{7}, CommitPosition: queue.Position{Index: 18}}
	if err := r.Validate(); err == nil {
		t.Fatal("无分区目标的 rollout 必须拒绝")
	}
}

func TestPolicyRolloutRejectsSignedObservationBeforeCommit(t *testing.T) {
	o := signedPolicyObservationForTest(t)
	o.MetaReadIndex = 17
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	copy(o.PublicKey[:], pub)
	o.Signature = ed25519.Sign(priv, PolicyObservationSigningBytes(o))
	r := PolicyRolloutRecord{ActionID: "policy-a", Revision: 1, QueueUID: "queue-a", DefinitionRevision: 9, PolicyDigest: [32]byte{7}, CommitPosition: queue.Position{Index: 18}, Targets: []PolicyTarget{{PartitionUID: "part-a", OwnerGroupUID: "owner-a", Observation: &o}}}
	if err := r.Validate(); err == nil {
		t.Fatal("MetaReadIndex 早于 rollout commit 的签名观察必须拒绝")
	}
}

func TestPolicyRolloutRejectsWrongSignedDigest(t *testing.T) {
	o := signedPolicyObservationForTest(t)
	o.PolicyDigest = [32]byte{8}
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	copy(o.PublicKey[:], pub)
	o.Signature = ed25519.Sign(priv, PolicyObservationSigningBytes(o))
	r := PolicyRolloutRecord{ActionID: "policy-a", Revision: 1, QueueUID: "queue-a", DefinitionRevision: 9, PolicyDigest: [32]byte{7}, CommitPosition: queue.Position{Index: 18}, Targets: []PolicyTarget{{PartitionUID: "part-a", OwnerGroupUID: "owner-a", Observation: &o}}}
	if err := r.Validate(); err == nil {
		t.Fatal("观察策略摘要必须与 rollout 相同")
	}
}

func TestPendingPolicyRolloutLimitIsAuditedBusinessReject(t *testing.T) {
	v := newSecurityReplayView(t)
	metaTestNodes(t, v.metaTestView)
	q := QueueDefinition{UID: "queue-a", Name: "a", Revision: 1, Policy: queue.DefaultTaskPolicy(1), RF: 1, DevelopmentSingleNode: true, LifecycleEpoch: 1, Mode: queue.ModeActive, Partitions: []queue.PartitionUID{"part-a"}}
	p := PartitionDefinition{UID: "part-a", QueueUID: q.UID, OwnerGroupUID: "owner-a", PlacementEpoch: 1, State: PartitionActive, Replicas: []ReplicaPlacement{{NodeUID: "node-a", ReplicaID: 77}}}
	v.queues[q.UID], v.parts[p.UID], v.names[q.Name] = q, p, q.UID
	for _, used := range []UsedID{{Kind: IDQueue, Value: string(q.UID)}, {Kind: IDPartition, Value: string(p.UID)}, {Kind: IDOwnerGroup, Value: string(p.OwnerGroupUID)}, {Kind: IDReplica, Value: "77"}} {
		v.used[used] = struct{}{}
	}
	if err := v.rebuildReverseIndexes(); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < maxPendingEnforcements; i++ {
		action := ActionID(fmt.Sprintf("policy-pending-%02d", i))
		v.rollouts[action] = PolicyRolloutRecord{ActionID: action, Revision: 1, QueueUID: q.UID, DefinitionRevision: q.Revision, PolicyDigest: [32]byte{1}, CommitPosition: queue.Position{Index: 2}, Targets: []PolicyTarget{{PartitionUID: p.UID, OwnerGroupUID: p.OwnerGroupUID}}}
	}
	policy := q.Policy
	policy.PolicyVersion++
	cmd := Command{Kind: CmdUpdateQueuePolicyRollout, ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Admin: replayTestAdmin("policy-at-limit"), UpdateQueuePolicyRollout: &UpdateQueuePolicyRolloutInput{QueueUID: q.UID, ExpectedRevision: q.Revision, Policy: policy}}
	ctx := ApplyContext{ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Position: queue.Position{Index: v.meta.AppliedPosition.Index + 1}}
	b, result, err := Reduce(v, cmd, ctx)
	assertAuditedBusinessReject(t, b, result, err)
	if result.QueueUID != q.UID || result.Revision != q.Revision || b.AuditWrites[0].Outcome.Target != string(q.UID) {
		t.Fatalf("pending 上限拒绝必须保留精确 Queue scope/revision: result=%+v outcome=%+v", result, b.AuditWrites[0].Outcome)
	}
}

func activePolicyWorkflowFixture(t *testing.T) (*securityReplayView, QueueDefinition) {
	t.Helper()
	v := newSecurityReplayView(t)
	metaTestNodes(t, v.metaTestView)
	q := QueueDefinition{UID: "queue-a", Name: "a", Revision: 1, Policy: queue.DefaultTaskPolicy(1), RF: 1, DevelopmentSingleNode: true, LifecycleEpoch: 1, Mode: queue.ModeActive, Partitions: []queue.PartitionUID{"part-a"}}
	p := PartitionDefinition{UID: "part-a", QueueUID: q.UID, OwnerGroupUID: "owner-a", PlacementEpoch: 1, State: PartitionActive, Replicas: []ReplicaPlacement{{NodeUID: "node-a", ReplicaID: 77}}}
	v.queues[q.UID], v.parts[p.UID], v.names[q.Name] = q, p, q.UID
	for _, used := range []UsedID{{Kind: IDQueue, Value: string(q.UID)}, {Kind: IDPartition, Value: string(p.UID)}, {Kind: IDOwnerGroup, Value: string(p.OwnerGroupUID)}, {Kind: IDReplica, Value: "77"}} {
		v.used[used] = struct{}{}
	}
	if err := v.rebuildReverseIndexes(); err != nil {
		t.Fatal(err)
	}
	return v, q
}

func TestPolicyRolloutCASConflictIsTypedAuditedReplayableAndDoesNotMutate(t *testing.T) {
	v, q := activePolicyWorkflowFixture(t)
	policy := queue.DefaultTaskPolicy(2)
	cmd := Command{Kind: CmdUpdateQueuePolicyRollout, ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Admin: replayTestAdmin("stale-policy-cas"), UpdateQueuePolicyRollout: &UpdateQueuePolicyRolloutInput{QueueUID: q.UID, ExpectedRevision: 2, Policy: policy}}
	ctx := ApplyContext{ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Position: queue.Position{Index: v.meta.AppliedPosition.Index + 1}}
	batch, result, err := Reduce(v, cmd, ctx)
	assertAuditedBusinessReject(t, batch, result, err)
	if result.Code != CodeConflict || result.QueueUID != q.UID || result.Revision != q.Revision || batch.AuditWrites[0].Outcome.Kind != CmdUpdateQueuePolicyRollout || batch.AuditWrites[0].Outcome.Target != string(q.UID) {
		t.Fatalf("stale CAS 必须返回带精确队列范围的 typed Conflict: result=%+v audit=%+v", result, batch.AuditWrites[0])
	}
	if len(batch.QueueWrites) != 0 || len(batch.PolicyRolloutWrites) != 0 || batch.AuditWrites[0].BeforeQueue != nil || batch.AuditWrites[0].AfterQueue != nil || batch.AuditWrites[0].AfterPolicyRollout != nil {
		t.Fatalf("stale CAS 必须只写 Outcome/Audit/Action: batch=%+v", batch)
	}
	if err := v.applySecurity(batch); err != nil {
		t.Fatalf("应用 stale CAS 业务拒绝失败: %v", err)
	}
	if got := v.queues[q.UID]; got.Revision != q.Revision || got.Policy != q.Policy || len(v.rollouts) != 0 {
		t.Fatalf("stale CAS 改写 Queue 或 rollout: queue=%+v rollouts=%+v", got, v.rollouts)
	}

	replayCtx := ctx
	replayCtx.Position.Index++
	replayBatch, replayResult, err := Reduce(v, cmd, replayCtx)
	if err != nil || replayResult.Code != CodeConflict || replayResult.AuditSequence != result.AuditSequence || len(replayBatch.AuditWrites) != 0 || len(replayBatch.ActionWrites) != 0 || len(replayBatch.QueueWrites) != 0 || len(replayBatch.PolicyRolloutWrites) != 0 {
		t.Fatalf("相同 action 重放必须返回首次 conflict 且不再次写入: result=%+v batch=%+v err=%v", replayResult, replayBatch, err)
	}
	if err := v.applySecurity(replayBatch); err != nil {
		t.Fatalf("应用无副作用重放位置失败: %v", err)
	}

	legal := Command{Kind: CmdUpdateQueuePolicyRollout, ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Admin: replayTestAdmin("legal-policy-cas-after-conflict"), UpdateQueuePolicyRollout: &UpdateQueuePolicyRolloutInput{QueueUID: q.UID, ExpectedRevision: q.Revision, Policy: policy}}
	legalCtx := ApplyContext{ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Position: queue.Position{Index: v.meta.AppliedPosition.Index + 1}}
	legalBatch, legalResult, err := Reduce(v, legal, legalCtx)
	if err != nil || legalResult.Code != CodeApplied || len(legalBatch.QueueWrites) != 1 || len(legalBatch.PolicyRolloutWrites) != 1 {
		t.Fatalf("stale CAS 后合法命令未能继续: result=%+v batch=%+v err=%v", legalResult, legalBatch, err)
	}
}

func TestPolicyRolloutMissingQueueAndInvalidVersionUseTypedOutcomes(t *testing.T) {
	t.Run("missing queue", func(t *testing.T) {
		v, _ := activePolicyWorkflowFixture(t)
		cmd := Command{Kind: CmdUpdateQueuePolicyRollout, ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Admin: replayTestAdmin("missing-policy-queue"), UpdateQueuePolicyRollout: &UpdateQueuePolicyRolloutInput{QueueUID: "missing-queue", ExpectedRevision: 1, Policy: queue.DefaultTaskPolicy(2)}}
		ctx := ApplyContext{ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Position: queue.Position{Index: v.meta.AppliedPosition.Index + 1}}
		batch, result, err := Reduce(v, cmd, ctx)
		assertAuditedBusinessReject(t, batch, result, err)
		if result.Code != CodeNotFound || result.QueueUID != "missing-queue" || result.Revision != 0 || batch.AuditWrites[0].Outcome.Target != "missing-queue" {
			t.Fatalf("不存在 Queue 的拒绝摘要范围错误: result=%+v audit=%+v", result, batch.AuditWrites[0])
		}
	})
	t.Run("invalid next policy version", func(t *testing.T) {
		v, q := activePolicyWorkflowFixture(t)
		cmd := Command{Kind: CmdUpdateQueuePolicyRollout, ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Admin: replayTestAdmin("invalid-policy-version"), UpdateQueuePolicyRollout: &UpdateQueuePolicyRolloutInput{QueueUID: q.UID, ExpectedRevision: q.Revision, Policy: q.Policy}}
		ctx := ApplyContext{ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Position: queue.Position{Index: v.meta.AppliedPosition.Index + 1}}
		batch, result, err := Reduce(v, cmd, ctx)
		assertAuditedBusinessReject(t, batch, result, err)
		if result.Code != CodeConflict || result.QueueUID != q.UID || result.Revision != q.Revision || len(batch.QueueWrites)+len(batch.PolicyRolloutWrites) != 0 {
			t.Fatalf("policy version 不连续应为无业务写 typed Conflict: result=%+v batch=%+v", result, batch)
		}
	})
}

func TestRepeatedPolicyObservationFromDifferentActionIsTypedConflict(t *testing.T) {
	v, q := activePolicyWorkflowFixture(t)
	public, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	var publicKey [32]byte
	copy(publicKey[:], public)
	instance := ServiceInstanceID{NodeUID: "node-a", ServiceEpoch: 1, BootID: [16]byte{1}}
	service := ServiceInstanceRecord{ClusterUID: v.meta.ClusterUID, ID: instance, PublicKey: publicKey, RegisteredPosition: queue.Position{Index: 2}}
	v.instances[instance] = service
	digest := [32]byte{7}
	observation := PolicyObservation{ClusterUID: v.meta.ClusterUID, QueueUID: q.UID, PartitionUID: "part-a", OwnerGroupUID: "owner-a", NodeUID: instance.NodeUID, BootID: instance.BootID, PublicKey: publicKey, ReplicaID: 77, RunID: [16]byte{2}, Term: 1, LeaderSession: 1, MetaReadIndex: 2, DefinitionRevision: q.Revision, PolicyDigest: digest, Use: AuthorityData}
	observation.Claim = ServiceClaim{ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Instance: instance, PublicKey: publicKey, ActionID: "claim-a", Position: queue.Position{Index: 1}}
	metaTestInstallServiceClaim(v.metaTestView, observation.Claim)
	observation.Signature = ed25519.Sign(private, PolicyObservationSigningBytes(observation))
	record := PolicyRolloutRecord{ActionID: "rollout-original", Revision: 1, QueueUID: q.UID, DefinitionRevision: q.Revision, PolicyDigest: digest, CommitPosition: queue.Position{Index: 1}, Targets: []PolicyTarget{{PartitionUID: "part-a", OwnerGroupUID: "owner-a", Observation: &observation}}}
	if err := record.Validate(); err != nil {
		t.Fatal(err)
	}
	v.rollouts[record.ActionID] = record

	duplicate := Command{Kind: CmdRecordPolicyObservation, ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Admin: replayTestAdmin("duplicate-observation-new-action"), RecordPolicyObservation: &RecordPolicyObservationInput{ActionID: record.ActionID, Observation: observation}}
	ctx := ApplyContext{ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Position: queue.Position{Index: v.meta.AppliedPosition.Index + 1}}
	batch, result, err := Reduce(v, duplicate, ctx)
	assertAuditedBusinessReject(t, batch, result, err)
	if result.Code != CodeConflict || result.QueueUID != q.UID || result.Revision != q.Revision || batch.AuditWrites[0].Outcome == nil || batch.AuditWrites[0].Outcome.Target != "part-a" || batch.AuditWrites[0].AfterPolicyRollout != nil || len(batch.PolicyRolloutWrites) != 0 {
		t.Fatalf("重复 observation 必须成为无 workflow 写的 typed Conflict 并绑定真实 queue: result=%+v audit=%+v batch=%+v", result, batch.AuditWrites[0], batch)
	}
	if err := v.applySecurity(batch); err != nil {
		t.Fatalf("应用重复 observation 的拒绝审计失败: %v", err)
	}
	if got := v.rollouts[record.ActionID]; got.Revision != record.Revision || !reflect.DeepEqual(got.Targets[0].Observation, &observation) {
		t.Fatalf("重复 observation 改写 rollout: %+v", got)
	}

	legalPolicy := queue.DefaultTaskPolicy(2)
	legal := Command{Kind: CmdUpdateQueuePolicyRollout, ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Admin: replayTestAdmin("policy-after-duplicate-observation"), UpdateQueuePolicyRollout: &UpdateQueuePolicyRolloutInput{QueueUID: q.UID, ExpectedRevision: q.Revision, Policy: legalPolicy}}
	legalCtx := ApplyContext{ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Position: queue.Position{Index: v.meta.AppliedPosition.Index + 1}}
	legalBatch, legalResult, err := Reduce(v, legal, legalCtx)
	if err != nil || legalResult.Code != CodeApplied || len(legalBatch.PolicyRolloutWrites) != 1 {
		t.Fatalf("重复 observation Conflict 后合法策略命令无法继续: result=%+v batch=%+v err=%v", legalResult, legalBatch, err)
	}
}

func TestInvalidPolicyObservationSignatureIsAuditedBusinessReject(t *testing.T) {
	v := newSecurityReplayView(t)
	o := signedPolicyObservationForTest(t)
	o.Signature[0] ^= 0xff
	cmd := Command{Kind: CmdRecordPolicyObservation, ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Admin: replayTestAdmin("bad-observation-signature"), RecordPolicyObservation: &RecordPolicyObservationInput{ActionID: "policy-a", Observation: o}}
	ctx := ApplyContext{ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Position: queue.Position{Index: v.meta.AppliedPosition.Index + 1}}
	b, result, err := Reduce(v, cmd, ctx)
	assertAuditedBusinessReject(t, b, result, err)
}
