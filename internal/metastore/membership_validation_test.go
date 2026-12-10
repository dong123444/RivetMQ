package metastore

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/queue"
	bolt "go.etcd.io/bbolt"
)

func TestReplicaReplacementRejectsInitialMetaReplicaIDEvenWhenNotInUsedIDsBucket(t *testing.T) {
	fixture := newMembershipFixture(t, nil)
	store := fixture.store
	// 初始 Meta 身份必须通过专属 MembershipView 检查，不依赖业务 UsedID bucket 已含 Meta ID。
	command := membershipReplacementCommand("membership-replace-meta-id", "partition-a", "owner-a", [2]uint64{11, 12}, "node-d", 1)
	result, err := store.ApplyCommand(fixture.index+1, 1, command)
	if err != nil || result.Code != meta.CodeConflict {
		t.Fatalf("替换意图错误接受初始 Meta ReplicaID: result=%+v err=%v", result, err)
	}
	for _, query := range []Query{
		{Kind: QueryReplicaReplacement, ActionID: command.Admin.ActionID},
		{Kind: QueryActiveReplicaReplacement, PartitionUID: "partition-a"},
	} {
		_, value, queryErr := store.Query(query)
		if queryErr != nil || value.Found {
			t.Fatalf("Meta ReplicaID 冲突留下了意图或活动锁: query=%+v value=%+v err=%v", query, value, queryErr)
		}
	}
	_, action, err := store.Query(Query{Kind: QueryAction, ActionID: command.Admin.ActionID})
	if err != nil || !action.Found || action.Action == nil || action.Action.FirstResult.Code != meta.CodeConflict {
		t.Fatalf("Meta ReplicaID 的业务拒绝未留下首次 action 结果: action=%+v err=%v", action.Action, err)
	}
	if err := store.db.View(func(tx *bolt.Tx) error {
		key, err := encodeUsedID(meta.UsedID{Kind: meta.IDReplica, Value: "1"})
		if err != nil {
			return err
		}
		if tx.Bucket(bucketUsedIDs).Get(key) != nil {
			return errors.New("Meta ID 拒绝事务不应伪装成 Data ReplicaID 预留")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestMutationBatchValidateRejectsUnrelatedBusinessWrite(t *testing.T) {
	fixture := newMembershipFixture(t, nil)
	store := fixture.store
	command := membershipReplacementCommand("membership-replace-mixed", "partition-a", "owner-a", [2]uint64{11, 12}, "node-d", 14)
	index := fixture.index + 1
	var candidate meta.MutationBatch
	if err := store.db.View(func(tx *bolt.Tx) error {
		view := newBoltReadView(tx, store.identity)
		reduced, _, reduceErr := meta.Reduce(view, command.Clone(), meta.ApplyContext{
			ClusterUID: store.identity.ClusterUID, MetaGroupUID: store.identity.MetaGroupUID,
			Position: queue.Position{Index: index},
		})
		candidate = reduced
		return reduceErr
	}); err != nil {
		t.Fatalf("从真实 ACTIVE RF3 store 生成有效 reducer 候选失败: %v", err)
	}
	if err := candidate.Validate(); err != nil {
		t.Fatalf("真实 reducer 候选本身无效，不能用于独立校验反例: %v", err)
	}
	forged := candidate.Clone()
	register := stateTestRegisterNode("unrelated-node-write", "unrelated-node")
	forged.NodeWrites = append(forged.NodeWrites, register.RegisterNode.Node.Clone())
	if err := forged.Validate(); err == nil {
		t.Fatal("通用 MutationBatch.Validate 应拒绝成员替换与无关 Node 混写")
	}
}

func TestMutationBatchValidateRejectsMissingTargetReplicaReservation(t *testing.T) {
	fixture := newMembershipFixture(t, nil)
	store := fixture.store
	command := membershipReplacementCommand("membership-replace-missing-id", "partition-a", "owner-a", [2]uint64{11, 12}, "node-d", 14)
	index := fixture.index + 1
	var candidate meta.MutationBatch
	if err := store.db.View(func(tx *bolt.Tx) error {
		view := newBoltReadView(tx, store.identity)
		reduced, _, reduceErr := meta.Reduce(view, command.Clone(), meta.ApplyContext{
			ClusterUID: store.identity.ClusterUID, MetaGroupUID: store.identity.MetaGroupUID,
			Position: queue.Position{Index: index},
		})
		candidate = reduced
		return reduceErr
	}); err != nil {
		t.Fatalf("生成真实替换候选失败: %v", err)
	}
	if err := candidate.Validate(); err != nil {
		t.Fatalf("真实候选不满足通用 mutation 合同: %v", err)
	}
	forged := candidate.Clone()
	forged.UsedIDWrites = nil
	if err := forged.Validate(); err == nil {
		t.Fatal("通用 MutationBatch.Validate 应拒绝没有 target ReplicaID reservation 的 replacement mutation")
	}
}

func TestValidateMutationStateRejectsSelfConsistentCandidateWithWrongTargetBinding(t *testing.T) {
	actual := newMembershipFixture(t, nil)
	candidateFixture := newMembershipFixtureWithTargetBinding(t, nil, true)
	store := actual.store
	otherStore := candidateFixture.store
	command := membershipReplacementCommand("membership-replace-fake-binding", "partition-a", "owner-a", [2]uint64{11, 12}, "node-d", 14)
	index := actual.index + 1
	buildCandidate := func(candidateStore *StateStore) meta.MutationBatch {
		t.Helper()
		var candidate meta.MutationBatch
		if err := candidateStore.db.View(func(tx *bolt.Tx) error {
			view := newBoltReadView(tx, candidateStore.identity)
			reduced, _, reduceErr := meta.Reduce(view, command.Clone(), meta.ApplyContext{
				ClusterUID: candidateStore.identity.ClusterUID, MetaGroupUID: candidateStore.identity.MetaGroupUID,
				Position: queue.Position{Index: index},
			})
			candidate = reduced
			return reduceErr
		}); err != nil {
			t.Fatalf("生成真实替换候选失败: %v", err)
		}
		return candidate
	}
	control := buildCandidate(store)
	if err := control.Validate(); err != nil {
		t.Fatalf("真实前态控制候选未通过通用校验: %v", err)
	}
	if err := store.db.View(func(tx *bolt.Tx) error {
		view := newBoltReadView(tx, store.identity)
		current, err := loadStoreHeader(tx)
		if err != nil {
			return err
		}
		return validateMutationState(tx, view, control, current, index, 1)
	}); err != nil {
		t.Fatalf("存储独立校验拒绝了真实前态控制候选: %v", err)
	}

	candidate := buildCandidate(otherStore)
	if err := candidate.Validate(); err != nil {
		t.Fatalf("另一份真实 target binding 产出的候选必须通过通用校验: %v", err)
	}
	if err := store.db.Update(func(tx *bolt.Tx) error {
		view := newBoltReadView(tx, store.identity)
		current, err := loadStoreHeader(tx)
		if err != nil {
			return err
		}
		if err := validateMutationState(tx, view, candidate, current, index, 1); err == nil {
			return errors.New("事务前态校验接受了 binding/plan 摘要自洽但不匹配真实 target node 的候选")
		}
		return nil
	}); err != nil {
		t.Fatalf("独立校验没有拒绝不匹配真实 target binding 的候选: %v", err)
	}
}

type membershipFenceOverrideView struct {
	*boltReadView
	queue     meta.QueueDefinition
	partition meta.PartitionDefinition
}

func (v membershipFenceOverrideView) Queue(uid queue.QueueUID) (meta.QueueDefinition, bool) {
	if uid == v.queue.UID {
		return v.queue, true
	}
	return v.boltReadView.Queue(uid)
}

func (v membershipFenceOverrideView) Partition(uid queue.PartitionUID) (meta.PartitionDefinition, bool) {
	if uid == v.partition.UID {
		return v.partition, true
	}
	return v.boltReadView.Partition(uid)
}

func TestValidateMutationStateRejectsSelfConsistentCandidateFromStaleThreeFences(t *testing.T) {
	fixture := newMembershipFixture(t, nil)
	store := fixture.store
	index := fixture.index + 1
	for _, stale := range []string{"queue revision", "lifecycle epoch", "placement epoch"} {
		t.Run(stale, func(t *testing.T) {
			command := membershipReplacementCommand(meta.ActionID("membership-replace-stale-"+strings.ReplaceAll(stale, " ", "-")), "partition-a", "owner-a", [2]uint64{11, 12}, "node-d", 14)
			var candidate meta.MutationBatch
			if err := store.db.View(func(tx *bolt.Tx) error {
				base := newBoltReadView(tx, store.identity)
				q, ok := base.Queue(command.BeginReplicaReplacement.QueueUID)
				if !ok {
					return errors.New("前态 queue 缺失")
				}
				p, ok := base.Partition(command.BeginReplicaReplacement.PartitionUID)
				if !ok {
					return errors.New("前态 partition 缺失")
				}
				switch stale {
				case "queue revision":
					q.Revision++
					command.BeginReplicaReplacement.ExpectedQueueRevision = q.Revision
				case "lifecycle epoch":
					q.LifecycleEpoch++
					command.BeginReplicaReplacement.ExpectedLifecycleEpoch = q.LifecycleEpoch
				case "placement epoch":
					p.PlacementEpoch++
					command.BeginReplicaReplacement.ExpectedPlacementEpoch = p.PlacementEpoch
				}
				view := membershipFenceOverrideView{boltReadView: base, queue: q, partition: p}
				var result meta.Result
				var reduceErr error
				candidate, result, reduceErr = meta.Reduce(view, command.Clone(), meta.ApplyContext{
					ClusterUID: store.identity.ClusterUID, MetaGroupUID: store.identity.MetaGroupUID,
					Position: queue.Position{Index: index},
				})
				if reduceErr == nil && (result.Code != meta.CodeApplied || len(candidate.ReplicaReplacementWrites) != 1) {
					return fmt.Errorf("测试夹具没有产生真实成功候选: result=%+v writes=%d", result, len(candidate.ReplicaReplacementWrites))
				}
				return reduceErr
			}); err != nil {
				t.Fatalf("只修改 %s 时生成自洽候选失败: %v", stale, err)
			}
			if err := candidate.Validate(); err != nil {
				t.Fatalf("只修改 %s 的候选必须自洽通过通用校验: %v", stale, err)
			}
			if err := store.db.View(func(tx *bolt.Tx) error {
				view := newBoltReadView(tx, store.identity)
				current, err := loadStoreHeader(tx)
				if err != nil {
					return err
				}
				if err := validateMutationState(tx, view, candidate, current, index, 1); err == nil {
					return fmt.Errorf("事务前态 validator 接受了 stale %s 候选", stale)
				}
				return nil
			}); err != nil {
				t.Fatalf("独立 validator 未拒绝 stale %s 候选: %v", stale, err)
			}
		})
	}
}

func TestValidateMutationStateRejectsWrongScopeFuturePositionAndMismatchedAudit(t *testing.T) {
	fixture := newMembershipFixture(t, nil)
	store := fixture.store
	index := fixture.index + 1
	build := func(action meta.ActionID, candidateIndex uint64, alterScope bool) (meta.MutationBatch, error) {
		var candidate meta.MutationBatch
		err := store.db.View(func(tx *bolt.Tx) error {
			view := newBoltReadView(tx, store.identity)
			command := membershipReplacementCommand(action, "partition-a", "owner-a", [2]uint64{11, 12}, "node-d", 14)
			cluster := store.identity.ClusterUID
			if alterScope {
				cluster = "another-cluster"
				command.ClusterUID = cluster
				view.meta.ClusterUID = cluster
			}
			var result meta.Result
			var reduceErr error
			candidate, result, reduceErr = meta.Reduce(view, command.Clone(), meta.ApplyContext{
				ClusterUID: cluster, MetaGroupUID: store.identity.MetaGroupUID,
				Position: queue.Position{Index: candidateIndex},
			})
			if reduceErr == nil && (result.Code != meta.CodeApplied || len(candidate.ReplicaReplacementWrites) != 1) {
				return fmt.Errorf("candidate 非成功成员替换: result=%+v writes=%d", result, len(candidate.ReplicaReplacementWrites))
			}
			return reduceErr
		})
		return candidate, err
	}
	t.Run("future commit position", func(t *testing.T) {
		candidate, err := build("membership-future-position", index+1, false)
		if err != nil {
			t.Fatalf("生成未来位置的自洽候选失败: %v", err)
		}
		if err := candidate.Validate(); err != nil {
			t.Fatalf("未来位置候选不满足通用 batch 合同: %v", err)
		}
		if err := store.db.View(func(tx *bolt.Tx) error {
			view := newBoltReadView(tx, store.identity)
			current, err := loadStoreHeader(tx)
			if err != nil {
				return err
			}
			if err := validateMutationState(tx, view, candidate, current, index, 1); err == nil {
				return errors.New("事务校验接受了 future record/audit/meta position")
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("wrong scope", func(t *testing.T) {
		candidate, err := build("membership-wrong-scope", index, true)
		if err != nil {
			t.Fatalf("生成 wrong-scope 自洽候选失败: %v", err)
		}
		if err := candidate.Validate(); err != nil {
			t.Fatalf("wrong-scope 候选不满足通用 batch 合同: %v", err)
		}
		if err := store.db.View(func(tx *bolt.Tx) error {
			view := newBoltReadView(tx, store.identity)
			current, err := loadStoreHeader(tx)
			if err != nil {
				return err
			}
			if err := validateMutationState(tx, view, candidate, current, index, 1); err == nil {
				return errors.New("事务校验接受了与真实前态 scope 不同的候选")
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("mismatched audit", func(t *testing.T) {
		candidate, err := build("membership-mismatched-audit", index, false)
		if err != nil {
			t.Fatalf("生成真实控制候选失败: %v", err)
		}
		if err := candidate.Validate(); err != nil {
			t.Fatalf("真实控制候选不满足通用 batch 合同: %v", err)
		}
		candidate.AuditWrites[0].Context.Reason = "tampered audit reason"
		if err := candidate.Validate(); err != nil {
			t.Fatalf("审计语义篡改应保留通用结构有效，以覆盖 fingerprint 独立校验: %v", err)
		}
		if err := store.db.View(func(tx *bolt.Tx) error {
			view := newBoltReadView(tx, store.identity)
			current, err := loadStoreHeader(tx)
			if err != nil {
				return err
			}
			if err := validateMutationState(tx, view, candidate, current, index, 1); err == nil {
				return errors.New("事务校验接受了与记录还原命令 fingerprint 不匹配的审计")
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	})
}

func TestMetaRejectsStoredReplacementWithoutPermanentTargetID(t *testing.T) {
	fixture := newMembershipFixture(t, nil)
	store := fixture.store
	command := membershipReplacementCommand("membership-replace-corrupt-id", "partition-a", "owner-a", [2]uint64{11, 12}, "node-d", 14)
	if result, err := store.ApplyCommand(fixture.index+1, 1, command); err != nil || result.Code != meta.CodeApplied {
		t.Fatalf("写入损坏反例的真实 replacement 前态失败: result=%+v err=%v", result, err)
	}
	if err := store.db.Update(func(tx *bolt.Tx) error {
		key, err := encodeUsedID(meta.UsedID{Kind: meta.IDReplica, Value: "14"})
		if err != nil {
			return err
		}
		return tx.Bucket(bucketUsedIDs).Delete(key)
	}); err != nil {
		t.Fatalf("删除 target ID 用于构造损坏前态失败: %v", err)
	}
	if _, err := store.Meta(); err == nil {
		t.Fatal("Meta() 在 replacement 永久 target ID 丢失后仍成功，发布了不一致状态")
	} else {
		var fault *Fault
		if !errors.As(err, &fault) || fault.Code != FaultCorrupt {
			t.Fatalf("永久 target ID 丢失必须以 CORRUPT 读取失败: %v", err)
		}
	}
	for _, query := range []Query{
		{Kind: QueryReplicaReplacement, ActionID: command.Admin.ActionID},
		{Kind: QueryActiveReplicaReplacement, PartitionUID: "partition-a"},
		{Kind: QueryPendingReplicaReplacements, Limit: 1},
	} {
		_, value, err := store.Query(query)
		var fault *Fault
		if !errors.As(err, &fault) || fault.Code != FaultCorrupt || value.Found || value.ReplicaReplacement != nil || value.ReplicaReplacementPage != nil {
			t.Fatalf("损坏前态上的 replacement 查询必须返回 CORRUPT 且不发布数据: query=%+v value=%+v err=%v", query, value, err)
		}
	}
}

func TestMetaRejectsStoredReplacementWithWrongActiveIndex(t *testing.T) {
	fixture := newMembershipFixture(t, nil)
	store := fixture.store
	command := membershipReplacementCommand("membership-replace-corrupt-index", "partition-a", "owner-a", [2]uint64{11, 12}, "node-d", 14)
	if result, err := store.ApplyCommand(fixture.index+1, 1, command); err != nil || result.Code != meta.CodeApplied {
		t.Fatalf("写入损坏反例的真实 replacement 前态失败: result=%+v err=%v", result, err)
	}
	if err := store.db.Update(func(tx *bolt.Tx) error {
		return tx.Bucket(bucketActiveReplicaReplacements).Put([]byte("partition-a"), []byte("not-the-record-action"))
	}); err != nil {
		t.Fatalf("篡改 active index 用于构造损坏前态失败: %v", err)
	}
	if _, err := store.Meta(); err == nil {
		t.Fatal("Meta() 在 active index 指向不存在 action 后仍成功，发布了不一致状态")
	} else {
		var fault *Fault
		if !errors.As(err, &fault) || fault.Code != FaultCorrupt {
			t.Fatalf("active index 错误必须以 CORRUPT 读取失败: %v", err)
		}
	}
}

func TestMetaRejectsStoredReplacementWithOrphanReverseActiveIndex(t *testing.T) {
	fixture := newMembershipFixture(t, nil)
	store := fixture.store
	command := membershipReplacementCommand("membership-replace-orphan-index", "partition-a", "owner-a", [2]uint64{11, 12}, "node-d", 14)
	if result, err := store.ApplyCommand(fixture.index+1, 1, command); err != nil || result.Code != meta.CodeApplied {
		t.Fatalf("写入有效 replacement 前态失败: result=%+v err=%v", result, err)
	}
	if err := store.db.Update(func(tx *bolt.Tx) error {
		return tx.Bucket(bucketActiveReplicaReplacements).Put([]byte("partition-b"), []byte(command.Admin.ActionID))
	}); err != nil {
		t.Fatalf("构造额外孤立反向锁失败: %v", err)
	}
	if _, err := store.Meta(); err == nil {
		t.Fatal("原 partition-a 记录正常时，额外 active(partition-b, action-a) 孤立反向锁不应通过全态读取 guard")
	} else {
		var fault *Fault
		if !errors.As(err, &fault) || fault.Code != FaultCorrupt {
			t.Fatalf("孤立反向锁必须以 CORRUPT 读取失败: %v", err)
		}
	}
}

func TestReplacementRejectsMissingSourceNodeRecord(t *testing.T) {
	fixture := newMembershipFixture(t, nil)
	store := fixture.store
	command := membershipReplacementCommand("membership-replace-missing-source-node", "partition-a", "owner-a", [2]uint64{11, 12}, "node-d", 14)
	index := fixture.index + 1
	var candidate meta.MutationBatch
	if err := store.db.View(func(tx *bolt.Tx) error {
		view := newBoltReadView(tx, store.identity)
		var reduceErr error
		candidate, _, reduceErr = meta.Reduce(view, command.Clone(), meta.ApplyContext{
			ClusterUID: store.identity.ClusterUID, MetaGroupUID: store.identity.MetaGroupUID,
			Position: queue.Position{Index: index},
		})
		return reduceErr
	}); err != nil {
		t.Fatalf("生成有效 replacement candidate 失败: %v", err)
	}
	if err := candidate.Validate(); err != nil {
		t.Fatalf("candidate 不满足通用 batch 合同: %v", err)
	}
	if err := store.db.Update(func(tx *bolt.Tx) error {
		return tx.Bucket(bucketNodes).Delete([]byte("node-a"))
	}); err != nil {
		t.Fatalf("构造缺失 source NodeRecord 的损坏前态失败: %v", err)
	}
	if err := store.db.View(func(tx *bolt.Tx) error {
		view := newBoltReadView(tx, store.identity)
		current, err := loadStoreHeader(tx)
		if err != nil {
			return err
		}
		if err := validateMutationState(tx, view, candidate, current, index, 1); err == nil {
			return errors.New("独立 validator 接受了缺少 source NodeRecord 的 replacement candidate")
		}
		return nil
	}); err != nil {
		t.Fatalf("独立 validator 未拒绝缺失 source NodeRecord: %v", err)
	}
	if result, err := store.ApplyCommand(index, 1, command); err == nil || result.Code == meta.CodeApplied {
		t.Fatalf("损坏前态不应写入 replacement record: result=%+v err=%v", result, err)
	}
}

func TestMetaRejectsStoredReplacementWhenSourceNodeRecordIsMissing(t *testing.T) {
	fixture := newMembershipFixture(t, nil)
	store := fixture.store
	command := membershipReplacementCommand("membership-record-missing-source-node", "partition-a", "owner-a", [2]uint64{11, 12}, "node-d", 14)
	if result, err := store.ApplyCommand(fixture.index+1, 1, command); err != nil || result.Code != meta.CodeApplied {
		t.Fatalf("写入有效 replacement 记录失败: result=%+v err=%v", result, err)
	}
	if err := store.db.Update(func(tx *bolt.Tx) error {
		return tx.Bucket(bucketNodes).Delete([]byte("node-a"))
	}); err != nil {
		t.Fatalf("构造缺失 source NodeRecord 的损坏状态失败: %v", err)
	}
	if _, _, err := store.Query(Query{Kind: QueryReplicaReplacement, ActionID: command.Admin.ActionID}); err == nil {
		t.Fatal("record 查询在 source NodeRecord 缺失时仍成功")
	} else {
		var fault *Fault
		if !errors.As(err, &fault) || fault.Code != FaultCorrupt {
			t.Fatalf("source NodeRecord 缺失必须返回 CORRUPT: %v", err)
		}
	}
}
