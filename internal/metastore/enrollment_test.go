package metastore

import (
	"crypto/ed25519"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/queue"
	bolt "go.etcd.io/bbolt"
)

func TestCatalogRevisionBootstrapReplay(t *testing.T) {
	store, before, node := storeResumeCatalogTestStore(t)
	command := catalogTestEnableCommand(node)
	if result, err := store.ApplyCommand(before+1, 1, command); err != nil || result.Code != meta.CodeApplied {
		t.Fatalf("应用原 v5 目录启用命令失败: result=%+v err=%v cause=%v", result, err, errors.Unwrap(err))
	}

	err := store.db.View(func(tx *bolt.Tx) error {
		view := newBoltReadView(tx, catalogTestIdentity())
		catalog, ok := any(view).(meta.CatalogView)
		if !ok {
			t.Fatal("bbolt 读取视图未实现扩展 CatalogView")
		}
		bootstrap, found := catalog.CatalogBootstrap()
		if view.Error() != nil {
			return view.Error()
		}
		if !found || !reflect.DeepEqual(bootstrap.Attributes, command.EnableControlCatalog.Attributes) {
			t.Fatalf("v5 重放未保留启用时的 bootstrap 属性: found=%v attributes=%+v", found, bootstrap.Attributes)
		}
		state, found := catalog.CatalogState()
		if view.Error() != nil {
			return view.Error()
		}
		if !found || state.Revision != 1 || state.NodeCount != 1 || state.LastActionID != command.Admin.ActionID || state.CommitPosition.Index != before+1 || state.ContentDigest == ([32]byte{}) {
			t.Fatalf("v5 重放未物化初始 CatalogState: found=%v state=%+v", found, state)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("读取 bootstrap/current state 失败: %v", err)
	}
	_, value, err := store.Query(Query{Kind: QueryControlCatalog})
	if err != nil || !value.Found || value.Catalog == nil || value.Catalog.State.Revision != 1 || value.Catalog.State.LastActionID != command.Admin.ActionID {
		t.Fatalf("CONTROL_CATALOG 未在事务快照中返回 current state: value=%+v err=%v", value.Catalog, err)
	}
}

func TestCatalogRevisionIntegrity(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mutate func(*bolt.Tx) error
	}{
		{
			name: "bootstrap缺失",
			mutate: func(tx *bolt.Tx) error {
				return tx.Bucket(bucketCatalogBootstrap).Delete(catalogBootstrapKey)
			},
		},
		{
			name: "currentState缺失",
			mutate: func(tx *bolt.Tx) error {
				return tx.Bucket(bucketCatalogCurrentState).Delete(catalogStateKey)
			},
		},
		{
			name: "CatalogState回退",
			mutate: func(tx *bolt.Tx) error {
				var state meta.CatalogState
				if _, err := readCatalogSingleton(tx.Bucket(bucketCatalogCurrentState), catalogStateKey, maxCatalogStateBytes, &state); err != nil {
					return err
				}
				state.Revision = 0
				return putStateValue(tx.Bucket(bucketCatalogCurrentState), catalogStateKey, state)
			},
		},
		{
			name: "lastAction不匹配",
			mutate: func(tx *bolt.Tx) error {
				var state meta.CatalogState
				if _, err := readCatalogSingleton(tx.Bucket(bucketCatalogCurrentState), catalogStateKey, maxCatalogStateBytes, &state); err != nil {
					return err
				}
				state.LastActionID = "forged-action"
				return putStateValue(tx.Bucket(bucketCatalogCurrentState), catalogStateKey, state)
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, before, node := catalogTestStore(t, nil)
			if result, err := store.ApplyCommand(before+1, 1, catalogTestEnableCommand(node)); err != nil || result.Code != meta.CodeApplied {
				t.Fatalf("启用目录失败: result=%+v err=%v", result, err)
			}
			if err := store.db.Update(tc.mutate); err != nil {
				t.Fatal(err)
			}
			if _, value, err := store.Query(Query{Kind: QueryControlCatalog}); err == nil || value.Found {
				t.Fatalf("目录快照/版本损坏未失败关闭: found=%v err=%v", value.Found, err)
			}
		})
	}
}

func TestEnrollmentStoreAtomic(t *testing.T) {
	failCommit := false
	hook := func(point Point) error {
		if point == BeforeDBCommit && failCommit {
			return errors.New("注入登记事务提交前故障")
		}
		return nil
	}
	store, before, node := catalogTestStore(t, hook)
	enableCommand := catalogTestEnableCommand(node)
	if result, err := store.ApplyCommand(before+1, 1, enableCommand); err != nil || result.Code != meta.CodeApplied {
		t.Fatalf("启用目录失败: result=%+v err=%v cause=%v", result, err, errors.Unwrap(err))
	}
	command := enrollmentStoreCommand("enroll-store-atomic", "node-d")
	failCommit = true
	if _, err := store.ApplyCommand(before+2, 1, command); err == nil {
		t.Fatal("提交前故障未阻止登记事务")
	}
	failCommit = false
	state, value, err := store.Query(Query{Kind: QueryControlCatalog})
	if err != nil || state.AppliedIndex != before+1 || !value.Found || value.Catalog == nil || value.Catalog.State.Revision != 1 || len(value.Catalog.Nodes) != 1 {
		t.Fatalf("登记事务失败后出现部分目录写或位置推进: state=%+v catalog=%+v err=%v", state, value.Catalog, err)
	}
	_, nodeValue, err := store.Query(Query{Kind: QueryNode, NodeUID: "node-d"})
	if err != nil || nodeValue.Found {
		t.Fatalf("登记事务失败后留下 JOINING 节点: found=%v err=%v", nodeValue.Found, err)
	}
	_, actionValue, err := store.Query(Query{Kind: QueryAction, ActionID: command.Admin.ActionID})
	if err != nil || actionValue.Found {
		t.Fatalf("登记事务失败后留下首次回执: found=%v err=%v", actionValue.Found, err)
	}
	if result, err := store.ApplyCommand(before+2, 1, command); err != nil || result.Code != meta.CodeApplied {
		t.Fatalf("同一登记命令事务重试失败: result=%+v err=%v cause=%v", result, err, errors.Unwrap(err))
	}
	state, value, err = store.Query(Query{Kind: QueryControlCatalog})
	if err != nil || state.AppliedIndex != before+2 || value.Catalog == nil || value.Catalog.State.Revision != 2 || value.Catalog.State.LastActionID != command.Admin.ActionID || value.Catalog.State.NodeCount != 2 || len(value.Catalog.Nodes) != 2 {
		t.Fatalf("登记后当前目录未原子推进: state=%+v catalog=%+v err=%v", state, value.Catalog, err)
	}
	if value.Catalog.Feature.Revision != 1 || value.Catalog.Feature.EnableActionID != "catalog-enable" || value.Catalog.Nodes[0].Node.State != meta.NodeActive || value.Catalog.Nodes[1].Node.State != meta.NodeJoining {
		t.Fatalf("登记改变了 bootstrap feature 或节点初始状态: %+v", value.Catalog)
	}
	_, operationValue, err := store.Query(Query{Kind: QueryOperation, ActionID: command.Admin.ActionID})
	if err != nil || !operationValue.Found || operationValue.Operation == nil || operationValue.Operation.Source != meta.OperationSourceControlOperation || operationValue.Operation.FirstResult.Code != meta.CodeApplied || operationValue.Operation.Execution == nil || operationValue.Operation.Execution.Phase != meta.EnrollmentPhaseEnrolled || operationValue.Operation.Execution.Completed {
		t.Fatalf("GetOperation 未返回登记 ENROLLED 投影: operation=%+v err=%v", operationValue.Operation, err)
	}
	err = store.db.View(func(tx *bolt.Tx) error {
		view := newBoltReadView(tx, catalogTestIdentity())
		intent, found := view.EnrollmentIntent(command.Admin.ActionID)
		if !found || view.Error() != nil || intent.NodeUID != "node-d" {
			return errors.Join(view.Error(), errors.New("登记 intent 缺失"))
		}
		execution, found := view.EnrollmentExecution(command.Admin.ActionID)
		if !found || view.Error() != nil || execution.Phase != meta.EnrollmentPhaseEnrolled {
			return errors.Join(view.Error(), errors.New("登记 execution 缺失"))
		}
		operation, found := view.EnrollmentOperationForNode("node-d")
		if !found || view.Error() != nil || operation != command.Admin.ActionID {
			return errors.Join(view.Error(), errors.New("登记 UID 索引缺失"))
		}
		return nil
	})
	if err != nil {
		t.Fatalf("读取登记 bucket 失败: %v", err)
	}
	if result, err := store.ApplyCommand(before+3, 1, enableCommand); err != nil || result.Code != meta.CodeAlreadyApplied {
		t.Fatalf("首个 v6 后原 v5 enable Action 重放失败: result=%+v err=%v", result, err)
	}
	state, value, err = store.Query(Query{Kind: QueryControlCatalog})
	if err != nil || !value.Found || value.Catalog == nil || state.AppliedIndex != before+3 || value.Catalog.State.Revision != 2 || value.Catalog.State.LastActionID != command.Admin.ActionID || len(value.Catalog.Nodes) != 2 {
		t.Fatalf("原 v5 enable Action 重放改变了当前目录状态: state=%+v catalog=%+v err=%v", state, value.Catalog, err)
	}
}

func TestEnrollmentCorruption(t *testing.T) {
	for _, tc := range []struct {
		name    string
		mutate  func(*bolt.Tx) error
		wantErr string
	}{
		{
			name: "intent错误key",
			mutate: func(tx *bolt.Tx) error {
				bucket := tx.Bucket(bucketEnrollmentIntents)
				raw := bucket.Get([]byte("enroll-corrupt"))
				if raw == nil {
					return errors.New("测试 intent 不存在")
				}
				if err := bucket.Delete([]byte("enroll-corrupt")); err != nil {
					return err
				}
				return bucket.Put([]byte("wrong-action"), raw)
			},
		},
		{
			name: "UID索引缺失",
			mutate: func(tx *bolt.Tx) error {
				return tx.Bucket(bucketEnrollmentNodeIndexes).Delete([]byte("node-d"))
			},
		},
		{
			name: "孤儿execution",
			mutate: func(tx *bolt.Tx) error {
				orphan := meta.EnrollmentExecution{
					OperationID: "orphan-execution", Revision: 1,
					Phase:          meta.EnrollmentPhaseEnrolled,
					CommitPosition: queue.Position{Index: 2},
				}
				return putStateValue(tx.Bucket(bucketEnrollmentExecutions), []byte(orphan.OperationID), orphan)
			},
		},
		{
			name: "登记bucket单条值超出上限",
			mutate: func(tx *bolt.Tx) error {
				return tx.Bucket(bucketEnrollmentIntents).Put([]byte("oversized-value"), make([]byte, maxEnrollmentIntentBytes+1))
			},
			wantErr: "enrollment records 超过数量或总字节预算",
		},
		{
			name: "原始登记值超过16MiB总预算",
			mutate: func(tx *bolt.Tx) error {
				return tx.Bucket(bucketEnrollmentExecutions).Put([]byte("oversized-total"), make([]byte, maxEnrollmentTotalBytes+1))
			},
			wantErr: "三类登记 bucket 总字节超过预算",
		},
		{
			name: "第1025条结构化intent超数量上限",
			mutate: func(tx *bolt.Tx) error {
				bucket := tx.Bucket(bucketEnrollmentIntents)
				var intent meta.EnrollmentIntent
				if _, err := readStateValue(bucket, []byte("enroll-corrupt"), &intent); err != nil {
					return err
				}
				for i := 0; i < 1024; i++ {
					intent.OperationID = meta.ActionID(fmt.Sprintf("orphan-intent-%04d", i))
					if err := putStateValue(bucket, []byte(intent.OperationID), intent); err != nil {
						return err
					}
				}
				return nil
			},
			wantErr: "enrollment records 超过数量或总字节预算",
		},
		{
			name: "intent和audit一致伪造的binding摘要",
			mutate: func(tx *bolt.Tx) error {
				bucket := tx.Bucket(bucketEnrollmentIntents)
				var intent meta.EnrollmentIntent
				if _, err := readStateValue(bucket, []byte("enroll-corrupt"), &intent); err != nil {
					return err
				}
				intent.BindingDigest[0]++
				if err := putStateValue(bucket, []byte(intent.OperationID), intent); err != nil {
					return err
				}
				var receipt meta.ActionReceipt
				if _, err := readStateValue(tx.Bucket(bucketActions), []byte(intent.OperationID), &receipt); err != nil {
					return err
				}
				auditKey, err := encodeAuditSequence(receipt.AuditSequence)
				if err != nil {
					return err
				}
				var audit meta.AuditRecord
				if _, err := readStateValue(tx.Bucket(bucketAudits), auditKey, &audit); err != nil {
					return err
				}
				audit.AfterEnrollment.BindingDigest = intent.BindingDigest
				return putStateValue(tx.Bucket(bucketAudits), auditKey, audit)
			},
		},
		{
			name: "intentScope损坏",
			mutate: func(tx *bolt.Tx) error {
				bucket := tx.Bucket(bucketEnrollmentIntents)
				var intent meta.EnrollmentIntent
				if _, err := readStateValue(bucket, []byte("enroll-corrupt"), &intent); err != nil {
					return err
				}
				intent.ClusterUID = "other-cluster"
				return putStateValue(bucket, []byte(intent.OperationID), intent)
			},
		},
		{
			name: "节点endpoint与current摘要同步伪造但指纹未变",
			mutate: func(tx *bolt.Tx) error {
				var node meta.NodeRecord
				if _, err := readStateValue(tx.Bucket(bucketNodes), []byte("node-d"), &node); err != nil {
					return err
				}
				node.Endpoints.Client = "127.0.0.1:9191"
				if err := putStateValue(tx.Bucket(bucketNodes), []byte(node.UID), node); err != nil {
					return err
				}
				nodes, err := readClusterNodes(tx)
				if err != nil {
					return err
				}
				attributes, err := readCatalogAttributes(tx.Bucket(bucketCatalogAttributes))
				if err != nil {
					return err
				}
				current := make([]meta.CatalogNode, len(nodes))
				for i := range nodes {
					current[i] = meta.CatalogNode{Node: nodes[i], Attributes: attributes[i]}
				}
				digest, err := meta.CatalogCurrentDigest(current)
				if err != nil {
					return err
				}
				var state meta.CatalogState
				if _, err := readCatalogSingleton(tx.Bucket(bucketCatalogCurrentState), catalogStateKey, maxCatalogStateBytes, &state); err != nil {
					return err
				}
				state.ContentDigest = digest
				return putStateValue(tx.Bucket(bucketCatalogCurrentState), catalogStateKey, state)
			},
		},
		{
			name: "永久ID值损坏",
			mutate: func(tx *bolt.Tx) error {
				key, err := encodeUsedID(meta.UsedID{Kind: meta.IDNode, Value: "node-d"})
				if err != nil {
					return err
				}
				return tx.Bucket(bucketUsedIDs).Put(key, []byte{2})
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, before, node := catalogTestStore(t, nil)
			if result, err := store.ApplyCommand(before+1, 1, catalogTestEnableCommand(node)); err != nil || result.Code != meta.CodeApplied {
				t.Fatalf("启用目录失败: result=%+v err=%v", result, err)
			}
			command := enrollmentStoreCommand("enroll-corrupt", "node-d")
			if result, err := store.ApplyCommand(before+2, 1, command); err != nil || result.Code != meta.CodeApplied {
				t.Fatalf("登记节点失败: result=%+v err=%v", result, err)
			}
			if err := store.db.Update(tc.mutate); err != nil {
				t.Fatal(err)
			}
			if tc.wantErr != "" {
				err := store.db.View(func(tx *bolt.Tx) error {
					if strings.Contains(tc.wantErr, "三类登记 bucket 总字节") {
						return validateEnrollmentByteBudget(tx)
					}
					var intents []meta.EnrollmentIntent
					return readEnrollmentBucket(tx.Bucket(bucketEnrollmentIntents), maxEnrollmentIntentBytes, &intents)
				})
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("直接 bucket 校验未命中预期预算错误: want substring %q, got %v", tc.wantErr, err)
				}
			}
			if _, value, err := store.Query(Query{Kind: QueryOperation, ActionID: command.Admin.ActionID}); err == nil || value.Found {
				t.Fatalf("QueryOperation 对损坏登记未失败关闭: found=%v err=%v", value.Found, err)
			}
			if _, value, err := store.Query(Query{Kind: QueryControlCatalog}); err == nil || value.Found {
				t.Fatalf("QueryControlCatalog 对损坏登记未失败关闭: found=%v err=%v", value.Found, err)
			}
		})
	}
}

func TestEnrollmentEscapedFieldLimits(t *testing.T) {
	store, before, node := catalogTestStore(t, nil)
	if result, err := store.ApplyCommand(before+1, 1, catalogTestEnableCommand(node)); err != nil || result.Code != meta.CodeApplied {
		t.Fatalf("启用目录失败: result=%+v err=%v", result, err)
	}
	action := meta.ActionID(strings.Repeat("<", 128))
	nodeUID := meta.NodeUID(strings.Repeat("<", 128))
	command := enrollmentStoreCommand(action, nodeUID)
	command.EnrollDataNode.FaultDomain = strings.Repeat("<", 128)
	if result, err := store.ApplyCommand(before+2, 1, command); err != nil || result.Code != meta.CodeApplied {
		t.Fatalf("最大合法 JSON 转义登记字段被拒: result=%+v err=%v", result, err)
	}
	_, operation, err := store.Query(Query{Kind: QueryOperation, ActionID: action})
	if err != nil || !operation.Found || operation.Operation == nil || operation.Operation.OperationID != action {
		t.Fatalf("最大合法转义 ActionID 无法查询: operation=%+v err=%v", operation.Operation, err)
	}
	if err := store.db.View(func(tx *bolt.Tx) error {
		for _, item := range []struct {
			bucket []byte
			key    []byte
			limit  int
		}{
			{bucketEnrollmentIntents, []byte(action), maxEnrollmentIntentBytes},
			{bucketEnrollmentExecutions, []byte(action), maxEnrollmentExecutionBytes},
			{bucketEnrollmentNodeIndexes, []byte(nodeUID), maxEnrollmentExecutionBytes},
		} {
			raw := tx.Bucket(item.bucket).Get(item.key)
			if len(raw) == 0 || len(raw) > item.limit {
				return fmt.Errorf("最大合法转义记录超预算: bucket=%s bytes=%d limit=%d", item.bucket, len(raw), item.limit)
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("最大合法转义记录预算校验失败: %v", err)
	}
}

func TestEnrollmentSafetyGates(t *testing.T) {
	store, before, node := catalogTestStore(t, nil)
	enable := catalogTestEnableCommand(node)
	enable.EnableControlCatalog.Attributes[0].Roles = meta.NodeRoleController
	if result, err := store.ApplyCommand(before+1, 1, enable); err != nil || result.Code != meta.CodeApplied {
		t.Fatalf("启用目录失败: result=%+v err=%v", result, err)
	}
	queueBatch := meta.MutationBatch{
		AuditWrites:     []meta.AuditRecord{{Kind: meta.CmdCreateQueue, Result: meta.Result{Code: meta.CodeApplied}}},
		PartitionWrites: []meta.PartitionDefinition{{Replicas: []meta.ReplicaPlacement{{NodeUID: node.UID, ReplicaID: 41}}}},
	}
	if err := store.db.View(func(tx *bolt.Tx) error { return validatePostEnrollmentSafetyGates(tx, queueBatch) }); err != nil {
		t.Fatalf("首次 v6 前的历史 controller-only placement 被回溯拒绝: %v", err)
	}
	command := enrollmentStoreCommand("enroll-forged", "node-d")
	index := before + 2
	err := store.db.View(func(tx *bolt.Tx) error {
		view := newBoltReadView(tx, catalogTestIdentity())
		batch, _, err := meta.Reduce(view, command, meta.ApplyContext{
			ClusterUID: "cluster", MetaGroupUID: "meta", Position: queue.Position{Index: index},
		})
		if err != nil {
			return err
		}
		batch.EnrollmentIntentWrites[0].BindingDigest[0]++
		batch.AuditWrites[0].AfterEnrollment.BindingDigest = batch.EnrollmentIntentWrites[0].BindingDigest
		if err := validateEnrollmentCandidate(tx, view, batch, index); err == nil {
			return errors.New("事务独立校验接受了与 NodeRecord.Binding 不符的伪造摘要")
		}
		return nil
	})
	if err != nil {
		t.Fatalf("伪造登记写集校验失败: %v", err)
	}
	if result, err := store.ApplyCommand(index, 1, command); err != nil || result.Code != meta.CodeApplied {
		t.Fatalf("登记节点失败: result=%+v err=%v", result, err)
	}
	assertGate := func(name string, batch meta.MutationBatch, wantReject bool) {
		t.Helper()
		err := store.db.View(func(tx *bolt.Tx) error { return validatePostEnrollmentSafetyGates(tx, batch) })
		if (err != nil) != wantReject {
			t.Fatalf("%s 门禁结果不匹配: err=%v wantReject=%v", name, err, wantReject)
		}
	}
	joiningQueue := queueBatch.Clone()
	joiningQueue.PartitionWrites[0].Replicas[0].NodeUID = "node-d"
	assertMainQueueGate(t, "JOINING queue placement", store, joiningQueue, "ACTIVE")
	controllerQueue := queueBatch.Clone()
	assertMainQueueGate(t, "controller-only queue placement", store, controllerQueue, "data")
	serviceBatch := meta.MutationBatch{
		AuditWrites:   []meta.AuditRecord{{Kind: meta.CmdRegisterService, Result: meta.Result{Code: meta.CodeApplied}}},
		ServiceWrites: []meta.ServiceInstanceRecord{{ID: meta.ServiceInstanceID{NodeUID: "node-d", ServiceEpoch: 1, BootID: [16]byte{1}}}},
	}
	assertGate("JOINING service registration", serviceBatch, true)
	assertMainServiceGate(t, store, "node-d", "ACTIVE")
	serviceBatch.ServiceWrites[0].ID.NodeUID = node.UID
	assertGate("ACTIVE controller-only service registration", serviceBatch, false)
	replacementBatch := meta.MutationBatch{
		AuditWrites:              []meta.AuditRecord{{Kind: meta.CmdBeginReplicaReplacement, Result: meta.Result{Code: meta.CodeApplied}}},
		ReplicaReplacementWrites: []meta.ReplicaReplacementRecord{{TargetNodeUID: node.UID}},
	}
	assertGate("controller-only replacement target", replacementBatch, true)
	joiningReplacement := replacementBatch.Clone()
	joiningReplacement.ReplicaReplacementWrites[0].TargetNodeUID = "node-d"
	assertGate("JOINING replacement target", joiningReplacement, true)
}

func assertMainQueueGate(t *testing.T, name string, store *StateStore, batch meta.MutationBatch, wantText string) {
	t.Helper()
	err := store.db.View(func(tx *bolt.Tx) error {
		header, err := loadStoreHeader(tx)
		if err != nil {
			return err
		}
		logical, err := loadLogicalMeta(tx)
		if err != nil {
			return err
		}
		view := newBoltReadView(tx, catalogTestIdentity())
		view.meta = logical
		nextIndex := header.AppliedIndex + 1
		cmd := storeResumeQueueCommand("gate-create-queue", batch.PartitionWrites[0].Replicas[0].NodeUID, logical)
		candidate, err := storeResumeQueueBatch(cmd, cmd.CreateQueue.Partitions[0], logical, nextIndex)
		if err != nil {
			return err
		}
		current := header
		err = validateMutationState(tx, view, candidate, current, nextIndex, header.AppliedTerm)
		if err == nil || !strings.Contains(err.Error(), wantText) {
			return fmt.Errorf("%s: validateMutationState 未从 %q placement 触发预期门禁: %v", name, batch.PartitionWrites[0].Replicas[0].NodeUID, err)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("完整成功写批未触发存储门禁: %v", err)
	}
}

func assertMainServiceGate(t *testing.T, store *StateStore, nodeUID meta.NodeUID, wantText string) {
	t.Helper()
	err := store.db.View(func(tx *bolt.Tx) error {
		header, err := loadStoreHeader(tx)
		if err != nil {
			return err
		}
		logical, err := loadLogicalMeta(tx)
		if err != nil {
			return err
		}
		view := newBoltReadView(tx, catalogTestIdentity())
		view.meta = logical
		index := header.AppliedIndex + 1
		position := queue.Position{Index: index}
		admin := meta.AdminContext{ActionID: "gate-register-service", Principal: "operator", Reason: "gate test"}
		record := meta.ServiceInstanceRecord{ClusterUID: logical.ClusterUID, ID: meta.ServiceInstanceID{NodeUID: nodeUID, ServiceEpoch: 1, BootID: [16]byte{1}}, PublicKey: [32]byte{1}, RegisteredPosition: position}
		claim := meta.ServiceClaim{ClusterUID: logical.ClusterUID, MetaGroupUID: logical.MetaGroupUID, Instance: record.ID, PublicKey: record.PublicKey, ActionID: "gate-source-claim", Position: queue.Position{Index: 1}}
		seed := [32]byte{0x67}
		key := ed25519.NewKeyFromSeed(seed[:])
		copy(record.PublicKey[:], key.Public().(ed25519.PublicKey))
		claim.PublicKey = record.PublicKey
		input := meta.RegisterServiceInput{Claim: claim, Instance: record.ID, PublicKey: record.PublicKey, ProofNonce: [16]byte{1}}
		input.ProofSignature = ed25519.Sign(key, meta.ServiceRegistrationSigningBytes(logical.ClusterUID, input))
		command := meta.Command{Kind: meta.CmdRegisterService, ClusterUID: logical.ClusterUID, MetaGroupUID: logical.MetaGroupUID, Admin: &admin, RegisterService: &input, ExecutionOrigin: &meta.ExecutionOrigin{Class: meta.ExecutionServiceControl, SystemOperation: string(meta.CmdRegisterService)}}
		fingerprint, err := meta.AdminFingerprint(command)
		if err != nil {
			return err
		}
		next := logical
		next.AppliedPosition = position
		next.AuditSequence++
		result := meta.Result{Code: meta.CodeApplied, ActionID: admin.ActionID, AuditSequence: next.AuditSequence, AppliedPosition: position, NodeUID: nodeUID}
		audit := meta.AuditRecord{Sequence: next.AuditSequence, Position: position, Context: admin, Kind: meta.CmdRegisterService, Fingerprint: fingerprint, AfterService: &record, Result: result, ServiceRequest: meta.ServiceControlRequestFromCommand(command), ExecutionOrigin: command.ExecutionOrigin}
		batch := meta.MutationBatch{
			MetaWrite: &next, ServiceWrites: []meta.ServiceInstanceRecord{record},
			AuditWrites:  []meta.AuditRecord{audit},
			ActionWrites: []meta.ActionReceipt{{ActionID: admin.ActionID, Fingerprint: fingerprint, AuditSequence: next.AuditSequence, FirstResult: result}},
		}
		if err := batch.Validate(); err != nil {
			return err
		}
		current := header
		err = validateMutationState(tx, view, batch, current, index, header.AppliedTerm)
		if err == nil || !strings.Contains(err.Error(), wantText) {
			return fmt.Errorf("validateMutationState 未从 %s Service 注册触发预期门禁: %v", nodeUID, err)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Service 成功写批未触发存储门禁: %v", err)
	}
}

func storeResumeQueueCommand(action meta.ActionID, node meta.NodeUID, logical meta.StateMeta) meta.Command {
	definition := meta.QueueDefinition{
		UID: "gate-queue", Name: "gate-queue", Revision: 1, Policy: queue.DefaultTaskPolicy(1),
		RF: 1, DevelopmentSingleNode: true, LifecycleEpoch: 1, Mode: queue.ModeCreating,
		Partitions: []queue.PartitionUID{"gate-partition"},
	}
	partition := meta.PartitionDefinition{
		UID: "gate-partition", QueueUID: definition.UID, OwnerGroupUID: "gate-owner", PlacementEpoch: 1,
		State: meta.PartitionCreating, Replicas: []meta.ReplicaPlacement{{NodeUID: node, ReplicaID: 7101}},
	}
	return meta.Command{
		Kind: meta.CmdCreateQueue, ClusterUID: logical.ClusterUID, MetaGroupUID: logical.MetaGroupUID,
		Admin:       &meta.AdminContext{ActionID: action, Principal: "operator", Reason: "gate test"},
		CreateQueue: &meta.CreateQueueInput{Definition: definition, Partitions: []meta.PartitionDefinition{partition}},
	}
}

func storeResumeQueueBatch(command meta.Command, partition meta.PartitionDefinition, logical meta.StateMeta, index uint64) (meta.MutationBatch, error) {
	fingerprint, err := meta.AdminFingerprint(command)
	if err != nil {
		return meta.MutationBatch{}, err
	}
	definition := command.CreateQueue.Definition
	position := queue.Position{Index: index}
	next := logical
	next.AppliedPosition = position
	next.AuditSequence++
	result := meta.Result{Code: meta.CodeApplied, ActionID: command.Admin.ActionID, AuditSequence: next.AuditSequence, AppliedPosition: position, QueueUID: definition.UID, Revision: definition.Revision}
	audit := meta.AuditRecord{Sequence: next.AuditSequence, Position: position, Context: *command.Admin, Kind: command.Kind, Fingerprint: fingerprint, AfterQueue: &definition, Result: result}
	batch := meta.MutationBatch{
		MetaWrite:       &next,
		QueueWrites:     []meta.QueueDefinition{definition},
		PartitionWrites: []meta.PartitionDefinition{partition},
		NameWrites:      []meta.NameMapping{{Name: definition.Name, QueueUID: definition.UID}},
		UsedIDWrites: []meta.UsedID{
			{Kind: meta.IDQueue, Value: string(definition.UID)},
			{Kind: meta.IDPartition, Value: string(partition.UID)},
			{Kind: meta.IDOwnerGroup, Value: string(partition.OwnerGroupUID)},
			{Kind: meta.IDReplica, Value: "7101"},
		},
		AuditWrites:  []meta.AuditRecord{audit},
		ActionWrites: []meta.ActionReceipt{{ActionID: command.Admin.ActionID, Fingerprint: fingerprint, AuditSequence: next.AuditSequence, FirstResult: result}},
	}
	return batch, batch.Validate()
}

func enrollmentStoreCommand(action meta.ActionID, node meta.NodeUID) meta.Command {
	return meta.Command{
		Kind: meta.CmdEnrollDataNode, ClusterUID: "cluster", MetaGroupUID: "meta",
		Admin: &meta.AdminContext{ActionID: action, Principal: "operator", Reason: "capacity"},
		EnrollDataNode: &meta.EnrollDataNodeInput{
			NodeUID:   node,
			Endpoints: meta.EndpointSet{Client: "127.0.0.1:9101", Admin: "127.0.0.1:9102", Raft: "127.0.0.1:9103"},
			Binding:   meta.CertificateBinding{SAN: "node-d.example", Fingerprint: [32]byte{1}}, FaultDomain: "zone-a",
		},
	}
}

func storeResumeCatalogTestStore(t *testing.T) (*StateStore, uint64, meta.NodeRecord) {
	t.Helper()
	identity := catalogTestIdentity()
	store, err := OpenFreshState(filepath.Join(t.TempDir(), "store-resume.db"), identity, nil)
	if err != nil {
		t.Fatalf("打开测试状态库失败: %v", err)
	}
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Errorf("关闭测试状态库失败: %v", err)
		}
	})
	apply := func(index uint64, command meta.Command) {
		t.Helper()
		if _, err := store.ApplyCommand(index, 1, command); err != nil {
			t.Fatalf("应用测试命令 %s 失败: %v cause=%v", command.Kind, err, errors.Unwrap(err))
		}
	}
	apply(1, stateTestGenesis())
	register := stateTestRegisterNode("store-resume-register", identity.NodeUID)
	registered := register.RegisterNode.Node
	registered.Endpoints.Raft = "node-a.example:9000"
	registered.Binding.SAN = "node-a.example"
	register.RegisterNode.Node = registered
	apply(2, register)
	activate := meta.Command{
		Kind: meta.CmdActivateNode, ClusterUID: identity.ClusterUID, MetaGroupUID: identity.MetaGroupUID,
		Admin: &meta.AdminContext{ActionID: "store-resume-activate", Principal: "operator", Reason: "catalog test"},
		ActivateNode: &meta.ActivateNodeInput{
			NodeUID: registered.UID, ExpectedRevision: registered.Revision,
			Receipt: meta.InitReceipt{
				NodeUID: registered.UID, Revision: registered.Revision, Endpoints: registered.Endpoints, Binding: registered.Binding,
				BootID: [16]byte{1}, Nonce: [16]byte{2}, Capacity: 1,
			},
		},
	}
	apply(3, activate)
	registered.Revision++
	registered.State = meta.NodeActive
	return store, 3, registered
}
