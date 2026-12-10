package metastore

import (
	"crypto/ed25519"
	"errors"
	"fmt"
	"testing"

	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/queue"
	bolt "go.etcd.io/bbolt"
)

func TestEnrollmentActivationProgress(t *testing.T) {
	store, before, node := storeResumeCatalogTestStore(t)
	if result, err := store.ApplyCommand(before+1, 1, catalogTestEnableCommand(node)); err != nil || result.Code != meta.CodeApplied {
		t.Fatal(result, err)
	}
	enroll := enrollmentStoreCommand("progress-enroll", "node-d")
	first, err := store.ApplyCommand(before+2, 1, enroll)
	if err != nil || first.Code != meta.CodeApplied {
		t.Fatal(first, err)
	}
	input := enroll.EnrollDataNode
	command := meta.Command{Kind: meta.CmdActivateNode, ClusterUID: enroll.ClusterUID, MetaGroupUID: enroll.MetaGroupUID, Admin: &meta.AdminContext{ActionID: "progress-activate", Principal: "test", Reason: "核验激活和进度原子提交"}, ActivateNode: &meta.ActivateNodeInput{NodeUID: input.NodeUID, ExpectedRevision: 1, Receipt: meta.InitReceipt{NodeUID: input.NodeUID, Revision: 1, BootID: [16]byte{7}, Nonce: [16]byte{8}, Capacity: 1, Endpoints: input.Endpoints, Binding: input.Binding}}}
	if err := command.Validate(); err != nil {
		t.Fatal("测试必须先提供完整原激活命令", err)
	}
	err = store.db.View(func(tx *bolt.Tx) error {
		view := newBoltReadView(tx, catalogTestIdentity())
		batch, _, err := meta.Reduce(view, command, meta.ApplyContext{ClusterUID: command.ClusterUID, MetaGroupUID: command.MetaGroupUID, Position: queue.Position{Index: before + 3}})
		if err != nil {
			return fmt.Errorf("reduce: %w", err)
		}
		if err := validateEnrollmentCandidate(tx, view, batch, before+3); err != nil {
			return fmt.Errorf("raw enrollment: %w", err)
		}
		if len(batch.EnrollmentExecutionWrites) != 1 {
			return errors.New("激活缺少唯一原子进度")
		}
		for _, tc := range []struct {
			name   string
			mutate func(*meta.MutationBatch)
		}{
			{"遗漏进度", func(b *meta.MutationBatch) { b.EnrollmentExecutionWrites = nil }},
			{"错误操作", func(b *meta.MutationBatch) { b.EnrollmentExecutionWrites[0].OperationID = "other-op" }},
			{"替换Boot", func(b *meta.MutationBatch) { b.EnrollmentExecutionWrites[0].ActivationReceipt.BootID[0]++ }},
			{"挪用位置", func(b *meta.MutationBatch) { b.EnrollmentExecutionWrites[0].ActivationPosition.Index++ }},
			{"伪造完成", func(b *meta.MutationBatch) { b.EnrollmentExecutionWrites[0].Completed = true }},
		} {
			t.Run(tc.name, func(t *testing.T) {
				bad := batch.Clone()
				tc.mutate(&bad)
				if err := validateEnrollmentCandidate(tx, view, bad, before+3); err == nil {
					t.Fatal("存储层接纳伪造后继")
				}
			})
		}
		return view.Error()
	})
	if err != nil {
		t.Fatal(err)
	}
	result, err := store.ApplyCommand(before+3, 1, command)
	if err != nil || result.Code != meta.CodeApplied {
		t.Fatal(result, err, errors.Unwrap(err))
	}
	_, value, err := store.Query(Query{Kind: QueryOperation, ActionID: enroll.Admin.ActionID})
	if err != nil || value.Operation == nil || value.Operation.Execution == nil || value.Operation.Execution.Phase != "ACTIVATED" || value.Operation.Execution.Revision != 2 || value.Operation.Execution.Completed || value.Operation.FirstResult != first {
		t.Fatal("激活未原子推进原登记操作或改写首次结果", value.Operation, err)
	}
	replay, err := store.ApplyCommand(before+4, 1, command)
	if err != nil || replay.Code != meta.CodeAlreadyApplied || replay.AppliedPosition != result.AppliedPosition {
		t.Fatal("原激活动作重放改变首次提交", replay, err)
	}
	_, again, err := store.Query(Query{Kind: QueryOperation, ActionID: enroll.Admin.ActionID})
	if err != nil || again.Operation == nil || *again.Operation.Execution != *value.Operation.Execution || again.Operation.FirstResult != first {
		t.Fatal("重放改写进度", again.Operation, err)
	}
}

func TestEnrollmentManagementProgress(t *testing.T) {
	store, index, register, key := serviceControlStoreFixture(t)
	_, original, err := store.Query(Query{Kind: QueryOperation, ActionID: "session-enroll"})
	if err != nil || original.Operation == nil {
		t.Fatal(err)
	}
	first := original.Operation.FirstResult
	index++
	if result, err := store.ApplyCommand(index, 1, register); err != nil || result.Code != meta.CodeApplied {
		t.Fatal(result, err, errors.Unwrap(err))
	}
	claim := register.RegisterService.Claim
	_, snapshot, err := store.Query(Query{Kind: QueryAuthSnapshot, Authority: &AuthorityQuery{Claim: claim, Use: meta.AuthorityManagement, Instance: claim.Instance, PublicKey: claim.PublicKey}})
	if err != nil || snapshot.AuthSnapshot == nil {
		t.Fatal("管理安装前缺少原生安全快照", err)
	}
	security := snapshot.AuthSnapshot.Security
	receipt := meta.ServiceInstallReceipt{Claim: claim, Use: meta.AuthorityManagement, ClusterUID: claim.ClusterUID, Instance: claim.Instance, PublicKey: claim.PublicKey, SecurityEpoch: security.Epoch, SecurityDigest: security.Digest, ReadIndex: index, AppliedIndex: index, CommitIndex: index, Nonce: [16]byte{91}}
	receipt.Signature = ed25519.Sign(key, meta.ServiceInstallSigningBytes(receipt))
	command := meta.Command{Kind: meta.CmdRecordServiceInstall, ClusterUID: claim.ClusterUID, MetaGroupUID: claim.MetaGroupUID, Admin: &meta.AdminContext{ActionID: "enrollment-management-install", Principal: "test", Reason: "真实管理安装原子推进登记"}, RecordServiceInstall: &meta.RecordServiceInstallInput{Receipt: receipt}}
	index++
	err = store.db.View(func(tx *bolt.Tx) error {
		view := newBoltReadView(tx, store.identity)
		batch, _, err := meta.Reduce(view, command, meta.ApplyContext{ClusterUID: claim.ClusterUID, MetaGroupUID: claim.MetaGroupUID, Position: queue.Position{Index: index}})
		if err != nil {
			return fmt.Errorf("reduce management: %w", err)
		}
		if err := validateEnrollmentCandidate(tx, view, batch, index); err != nil {
			return fmt.Errorf("raw management: %w", err)
		}
		if len(batch.EnrollmentExecutionWrites) != 1 {
			return errors.New("首次管理安装缺少完成进度")
		}
		for _, tc := range []struct {
			name   string
			mutate func(*meta.MutationBatch)
		}{
			{"漏写完成", func(b *meta.MutationBatch) { b.EnrollmentExecutionWrites = nil }},
			{"替换Claim", func(b *meta.MutationBatch) { b.EnrollmentExecutionWrites[0].ManagementClaim.Instance.BootID[0]++ }},
			{"重写激活", func(b *meta.MutationBatch) { b.EnrollmentExecutionWrites[0].ActivationReceipt.Nonce[0]++ }},
			{"重写原提交", func(b *meta.MutationBatch) { b.EnrollmentExecutionWrites[0].CommitPosition.Index++ }},
		} {
			t.Run(tc.name, func(t *testing.T) {
				bad := batch.Clone()
				tc.mutate(&bad)
				if err := validateEnrollmentCandidate(tx, view, bad, index); err == nil {
					t.Fatal("存储层接纳伪造完成")
				}
			})
		}
		return view.Error()
	})
	if err != nil {
		t.Fatal(err)
	}
	result, err := store.ApplyCommand(index, 1, command)
	if err != nil || result.Code != meta.CodeApplied {
		t.Fatal(result, err, errors.Unwrap(err))
	}
	_, value, err := store.Query(Query{Kind: QueryOperation, ActionID: "session-enroll"})
	if err != nil || value.Operation == nil || value.Operation.Execution == nil || !value.Operation.Execution.Completed || value.Operation.Execution.Phase != meta.EnrollmentPhaseManagementActive || value.Operation.FirstResult != first {
		t.Fatal("管理安装未保留原登记并持久完成", value.Operation, err)
	}
	rollback := errors.New("回滚测试内历史篡改")
	for _, tc := range []struct {
		name   string
		mutate func(*meta.EnrollmentExecution)
	}{
		{"完成回退激活", func(e *meta.EnrollmentExecution) {
			e.Revision = 2
			e.Phase = meta.EnrollmentPhaseActivated
			e.Completed = false
			e.ManagementAction = ""
			e.ManagementPosition = queue.Position{}
			e.ManagementAudit = 0
			e.ManagementClaim = meta.ServiceClaim{}
		}},
		{"完成Claim替换", func(e *meta.EnrollmentExecution) { e.ManagementClaim.PublicKey[0]++ }},
		{"激活回执替换", func(e *meta.EnrollmentExecution) { e.ActivationReceipt.BootID[0]++ }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := store.db.Update(func(tx *bolt.Tx) error {
				var execution meta.EnrollmentExecution
				found, err := readStateValue(tx.Bucket(bucketEnrollmentExecutions), []byte("session-enroll"), &execution)
				if err != nil || !found {
					return errors.Join(err, errors.New("缺少完成进度"))
				}
				tc.mutate(&execution)
				if err := putStateValue(tx.Bucket(bucketEnrollmentExecutions), []byte(execution.OperationID), execution); err != nil {
					return err
				}
				header, err := loadStoreHeader(tx)
				if err != nil {
					return err
				}
				if err := validateLogicalAndStore(header, tx, store.identity.InitialPeers); err == nil {
					t.Error("原生存量验证接受篡改历史进度")
				}
				return rollback
			})
			if !errors.Is(err, rollback) {
				t.Fatal(err)
			}
		})
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	db, err := bolt.Open(store.path, 0600, &bolt.Options{ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.View(func(tx *bolt.Tx) error {
		header, err := loadStoreHeader(tx)
		if err != nil {
			return err
		}
		return validateLogicalAndStore(header, tx, store.identity.InitialPeers)
	}); err != nil {
		t.Fatal("原生重开无法验证进度来源", err)
	}
}
