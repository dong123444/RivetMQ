package metastore

import (
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"strings"
	"testing"

	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/queue"
	bolt "go.etcd.io/bbolt"
)

type securityValidatorFixture struct {
	store  *StateStore
	index  uint64
	claims [2]meta.ServiceClaim
	keys   [2]ed25519.PrivateKey
}

// 两个实例都通过真实原生接管及登记，反例不能借缺失claim或坏签名提前失败。
func newSecurityValidatorFixture(t *testing.T) *securityValidatorFixture {
	t.Helper()
	store, index, registration, key := serviceControlStoreFixture(t)
	f := &securityValidatorFixture{store: store, index: index}
	f.apply(t, registration)
	f.claims[0], f.keys[0] = registration.RegisterService.Claim, key
	_, value, err := store.Query(Query{Kind: QueryNode, NodeUID: "node-a"})
	if err != nil || value.Node == nil {
		t.Fatal(err)
	}
	node := *value.Node
	start := serviceSessionStoreCommand(t, node, "validator-controller-claim", 0, 0, 91)
	r := f.apply(t, start)
	claim := meta.ServiceClaim{ClusterUID: "cluster", MetaGroupUID: "meta", Instance: meta.ServiceInstanceID{NodeUID: node.UID, ServiceEpoch: 1, BootID: [16]byte{91}}, PublicKey: start.BeginServiceTakeover.Start.PublicKey, ActionID: start.Admin.ActionID, Position: r.AppliedPosition}
	_, admin, key := serviceSessionStoreStart(node, "validator-controller-register", 0, 0, 91)
	in := meta.RegisterServiceInput{Claim: claim, Instance: claim.Instance, PublicKey: claim.PublicKey, ProofNonce: [16]byte{92}}
	in.ProofSignature = ed25519.Sign(key, meta.ServiceRegistrationSigningBytes("cluster", in))
	f.apply(t, meta.Command{Kind: meta.CmdRegisterService, ClusterUID: "cluster", MetaGroupUID: "meta", Admin: admin, RegisterService: &in})
	f.claims[1], f.keys[1] = claim, key
	return f
}

func (f *securityValidatorFixture) apply(t *testing.T, c meta.Command) meta.Result {
	t.Helper()
	f.index++
	r, err := f.store.ApplyCommand(f.index, 1, c)
	if err != nil || r.Code != meta.CodeApplied {
		t.Fatal("合法夹具提交失败", c.Kind, r, err, errors.Unwrap(err))
	}
	return r
}

func (f *securityValidatorFixture) roleCommand(t *testing.T) meta.Command {
	t.Helper()
	_, value, err := f.store.Query(Query{Kind: QueryRole, RoleID: "root"})
	if err != nil || value.Role == nil {
		t.Fatal(err)
	}
	role := value.Role.Clone()
	previous := role.Revision
	role.Revision++
	claim := f.claims[1]
	return meta.Command{Kind: meta.CmdUpsertRole, ClusterUID: "cluster", MetaGroupUID: "meta", Admin: &meta.AdminContext{ActionID: "validator-security-change", Principal: "root", Reason: "真实冻结集合"}, ExecutionOrigin: &meta.ExecutionOrigin{Class: meta.ExecutionPublic, Claim: &claim}, UpsertRole: &meta.UpsertRoleInput{Role: role, ExpectedRevision: previous}}
}

func (f *securityValidatorFixture) candidate(t *testing.T, c meta.Command) meta.MutationBatch {
	t.Helper()
	var batch meta.MutationBatch
	if err := f.store.db.View(func(tx *bolt.Tx) error {
		view := newBoltReadView(tx, f.store.identity)
		var r meta.Result
		var err error
		batch, r, err = meta.Reduce(view, c, meta.ApplyContext{ClusterUID: "cluster", MetaGroupUID: "meta", Position: queue.Position{Index: f.index + 1}})
		if err != nil || r.Code != meta.CodeApplied {
			return errors.Join(errors.New("合法候选未应用: "+string(r.Code)), err)
		}
		header, err := loadStoreHeader(tx)
		if err != nil {
			return err
		}
		return validateMutationState(tx, view, batch, header, f.index+1, 1)
	}); err != nil {
		t.Fatal("合法候选基线未通过完整原生校验", c.Kind, err)
	}
	return batch
}

func (f *securityValidatorFixture) freeze(t *testing.T) meta.EnforcementRecord {
	t.Helper()
	c := f.roleCommand(t)
	f.candidate(t, c)
	f.apply(t, c)
	_, v, err := f.store.Query(Query{Kind: QueryEnforcement, ActionID: c.Admin.ActionID})
	if err != nil || v.Enforcement == nil || len(v.Enforcement.Targets) != 2 {
		t.Fatal("真实冻结未覆盖两个实例", err)
	}
	return v.Enforcement.Clone()
}

func (f *securityValidatorFixture) ackCommand(t *testing.T, install bool, read uint64) meta.Command {
	t.Helper()
	claim, key := f.claims[0], f.keys[0]
	c := meta.Command{ClusterUID: "cluster", MetaGroupUID: "meta", Admin: &meta.AdminContext{ActionID: "validator-service-ack", Principal: "node", Reason: "完整用途回执"}}
	if install {
		_, v, err := f.store.Query(Query{Kind: QueryAuthSnapshot, Authority: &AuthorityQuery{Claim: claim, Use: meta.AuthorityManagement, Instance: claim.Instance, PublicKey: claim.PublicKey}})
		if err != nil || v.AuthSnapshot == nil {
			t.Fatal(err)
		}
		r := meta.ServiceInstallReceipt{Claim: claim, Use: meta.AuthorityManagement, ClusterUID: claim.ClusterUID, Instance: claim.Instance, PublicKey: claim.PublicKey, SecurityEpoch: v.AuthSnapshot.Security.Epoch, SecurityDigest: v.AuthSnapshot.Security.Digest, ReadIndex: read, AppliedIndex: read, CommitIndex: read, Nonce: [16]byte{1}}
		r.Signature = ed25519.Sign(key, meta.ServiceInstallSigningBytes(r))
		c.Kind, c.RecordServiceInstall = meta.CmdRecordServiceInstall, &meta.RecordServiceInstallInput{Receipt: r}
	} else {
		r := meta.ServiceStopReceipt{Claim: claim, ClusterUID: claim.ClusterUID, Instance: claim.Instance, PublicKey: claim.PublicKey, ReadIndex: read, Nonce: [16]byte{2}}
		r.Signature = ed25519.Sign(key, meta.ServiceStopSigningBytes(r))
		c.Kind, c.RecordServiceStop = meta.CmdRecordServiceStop, &meta.RecordServiceStopInput{Receipt: r}
	}
	c.ExecutionOrigin = &meta.ExecutionOrigin{Class: meta.ExecutionServiceControl, SystemOperation: string(c.Kind)}
	return c
}

func securityStoreDigest(t *testing.T, s *StateStore) [32]byte {
	t.Helper()
	h := sha256.New()
	if err := s.db.View(func(tx *bolt.Tx) error {
		return tx.ForEach(func(name []byte, b *bolt.Bucket) error {
			h.Write(name)
			return b.ForEach(func(k, v []byte) error {
				var n [8]byte
				binary.BigEndian.PutUint64(n[:], uint64(len(k)))
				h.Write(n[:])
				h.Write(k)
				binary.BigEndian.PutUint64(n[:], uint64(len(v)))
				h.Write(n[:])
				h.Write(v)
				return nil
			})
		})
	}); err != nil {
		t.Fatal(err)
	}
	var digest [32]byte
	copy(digest[:], h.Sum(nil))
	return digest
}

func assertFrozenCoverageForgery(t *testing.T, deleted bool) {
	t.Helper()
	f := newSecurityValidatorFixture(t)
	var batch meta.MutationBatch
	if !deleted {
		batch = f.candidate(t, f.roleCommand(t))
		batch.EnforcementWrites[0].Targets = nil
		copy := batch.EnforcementWrites[0].Clone()
		batch.AuditWrites[0].AfterEnforcement = &copy
	} else {
		f.freeze(t)
		batch = f.candidate(t, f.ackCommand(t, false, f.index))
		if len(batch.EnforcementWrites) != 1 {
			t.Fatal("合法Stop候选缺冻结确认")
		}
		batch.EnforcementWrites[0].Targets = batch.EnforcementWrites[0].Targets[:1]
		batch.AuditWrites[0].AfterEnforcements = []meta.EnforcementRecord{batch.EnforcementWrites[0].Clone()}
	}
	if err := batch.EnforcementWrites[0].Validate(); err != nil {
		t.Fatal("反例破坏无关工作流结构", err)
	}
	before := securityStoreDigest(t, f.store)
	err := f.store.db.Update(func(tx *bolt.Tx) error {
		if err := validateEnforcementTransition(tx, newBoltReadView(tx, f.store.identity), batch, batch.AuditWrites[0], batch.EnforcementWrites[0], f.index+1); err != nil {
			return err
		}
		return writeMutation(tx, batch)
	})
	if err == nil {
		t.Fatal("原生validator接受缺失冻结覆盖")
	}
	if !strings.Contains(err.Error(), "覆盖") && !strings.Contains(err.Error(), "固定目标集合") {
		t.Fatal("未因预期覆盖约束拒绝", err)
	}
	if securityStoreDigest(t, f.store) != before {
		t.Fatal("拒绝事务后原数据库发生部分写入")
	}
}

func assertServiceAckForgery(t *testing.T, install, future bool) {
	t.Helper()
	f := newSecurityValidatorFixture(t)
	f.freeze(t)
	command := f.ackCommand(t, install, f.index)
	batch := f.candidate(t, command)
	if future {
		bad := f.ackCommand(t, install, f.index+2)
		if install {
			receipt := bad.RecordServiceInstall.Receipt.Clone()
			batch.ServiceWrites[0].ManagementInstall = &receipt
		} else {
			receipt := bad.RecordServiceStop.Receipt.Clone()
			batch.ServiceWrites[0].Stop = &receipt
		}
		copy := batch.ServiceWrites[0].Clone()
		batch.AuditWrites[0].AfterService = &copy
		batch.AuditWrites[0].ServiceRequest = meta.ServiceControlRequestFromCommand(bad)
		fp, err := meta.AdminFingerprint(bad)
		if err != nil {
			t.Fatal(err)
		}
		batch.AuditWrites[0].Fingerprint = fp
		batch.ActionWrites[0].Fingerprint = fp
	} else {
		batch.EnforcementWrites = nil
		batch.AuditWrites[0].AfterEnforcements = nil
	}
	err := f.store.db.View(func(tx *bolt.Tx) error {
		return validateSecurityMutation(tx, newBoltReadView(tx, f.store.identity), batch, f.index+1)
	})
	if err == nil {
		t.Fatal("接受遗漏确认或未来回执")
	}
	if future && !strings.Contains(err.Error(), "超过当前提交位置") {
		t.Fatal("未来回执未在预期位置约束拒绝", err)
	}
	if !future && !strings.Contains(err.Error(), "Enforcement") {
		t.Fatal("遗漏确认未在预期覆盖约束拒绝", err)
	}
}

func assertSecurityRecoveryStopMismatch(t *testing.T) {
	t.Helper()
	f := newSecurityValidatorFixture(t)
	f.freeze(t)
	f.apply(t, f.ackCommand(t, false, f.index))
	if err := f.store.db.View(func(tx *bolt.Tx) error {
		return validateSecurityStorage(tx, newBoltReadView(tx, f.store.identity).meta)
	}); err != nil {
		t.Fatal("恢复校验合法基线失败", err)
	}
	if err := f.store.db.Update(func(tx *bolt.Tx) error {
		view := newBoltReadView(tx, f.store.identity)
		record, ok := view.ServiceInstance(f.claims[0].Instance)
		if !ok {
			return errors.New("缺少已停止实例")
		}
		record.Stop = nil
		return putStateValue(tx.Bucket(bucketServices), serviceKey(record.ID), record)
	}); err != nil {
		t.Fatal(err)
	}
	if err := f.store.db.View(func(tx *bolt.Tx) error {
		return validateSecurityStorage(tx, newBoltReadView(tx, f.store.identity).meta)
	}); err == nil {
		t.Fatal("恢复接受冻结Stop与实际服务回执不一致")
	}
}

func assertPolicyObservationForgery(t *testing.T, mode string) {
	t.Helper()
	store, record, key, instance := workflowPolicyPagingFixture(t)
	_, current, err := store.Query(Query{Kind: QueryServiceSession, NodeUID: instance.NodeUID})
	if err != nil || current.ServiceSession == nil {
		t.Fatal(err)
	}
	head := current.ServiceSession
	claim := meta.ServiceClaim{ClusterUID: "cluster", MetaGroupUID: "meta", Instance: head.Instance, PublicKey: head.PublicKey, ActionID: head.ClaimActionID, Position: head.ClaimPosition}
	state, err := store.Meta()
	if err != nil {
		t.Fatal(err)
	}
	f := &securityValidatorFixture{store: store, index: state.AppliedIndex}
	// 再推进定义，但保留上一轮工作流，证明合法迟到观察仍可完成原目标。
	update := meta.Command{Kind: meta.CmdUpdateQueuePolicy, ClusterUID: "cluster", MetaGroupUID: "meta", Admin: &meta.AdminContext{ActionID: "validator-policy-v3", Principal: "root", Reason: "迟到观察正例"}, ExecutionOrigin: &meta.ExecutionOrigin{Class: meta.ExecutionPublic, Claim: &claim}, UpdateQueuePolicy: &meta.UpdateQueuePolicyInput{QueueUID: record.QueueUID, ExpectedRevision: record.DefinitionRevision, Policy: queue.DefaultTaskPolicy(record.DefinitionRevision + 1)}}
	f.apply(t, update)
	target := record.Targets[0]
	o := meta.PolicyObservation{Claim: claim, Use: meta.AuthorityData, ClusterUID: "cluster", QueueUID: record.QueueUID, PartitionUID: target.PartitionUID, OwnerGroupUID: target.OwnerGroupUID, NodeUID: instance.NodeUID, BootID: instance.BootID, PublicKey: claim.PublicKey, ReplicaID: 11, RunID: [16]byte{8}, Term: 1, LeaderSession: 1, MetaReadIndex: f.index, DefinitionRevision: record.DefinitionRevision, PolicyDigest: record.PolicyDigest}
	o.Signature = ed25519.Sign(key, meta.PolicyObservationSigningBytes(o))
	c := meta.Command{Kind: meta.CmdRecordPolicyObservation, ClusterUID: "cluster", MetaGroupUID: "meta", Admin: &meta.AdminContext{ActionID: "validator-policy-ack", Principal: "node", Reason: "真实观察原请求"}, ExecutionOrigin: &meta.ExecutionOrigin{Class: meta.ExecutionServiceControl, SystemOperation: string(meta.CmdRecordPolicyObservation)}, RecordPolicyObservation: &meta.RecordPolicyObservationInput{ActionID: record.ActionID, Observation: o}}
	batch := f.candidate(t, c)
	if mode == "late" {
		return
	}
	if mode == "future" {
		o.MetaReadIndex = f.index + 2
	} else {
		o.NodeUID = "unregistered"
		o.ReplicaID = 77
		o.Claim.Instance.NodeUID = o.NodeUID
		o.Claim.ActionID = "unissued-self-signed"
	}
	o.Signature = ed25519.Sign(key, meta.PolicyObservationSigningBytes(o))
	c.RecordPolicyObservation.Observation = o
	batch.PolicyRolloutWrites[0].Targets[0].Observation = &o
	next := batch.PolicyRolloutWrites[0].Clone()
	batch.AuditWrites[0].AfterPolicyRollout = &next
	batch.AuditWrites[0].ServiceRequest = meta.ServiceControlRequestFromCommand(c)
	fp, err := meta.AdminFingerprint(c)
	if err != nil {
		t.Fatal(err)
	}
	batch.AuditWrites[0].Fingerprint = fp
	batch.ActionWrites[0].Fingerprint = fp
	if err := next.Validate(); err != nil {
		t.Fatal("反例破坏无关工作流结构或签名", err)
	}
	err = store.db.View(func(tx *bolt.Tx) error {
		return validateSecurityMutation(tx, newBoltReadView(tx, store.identity), batch, f.index+1)
	})
	if err == nil {
		t.Fatal("原生校验接受伪观察", mode)
	}
	if mode == "future" && !strings.Contains(err.Error(), "MetaReadIndex") {
		t.Fatal("未来观察未因预期位置约束拒绝", err)
	}
	if mode == "unregistered" && !strings.Contains(err.Error(), "未停服注册 service instance") {
		t.Fatal("未登记观察未因预期服务来源约束拒绝", err)
	}
}
