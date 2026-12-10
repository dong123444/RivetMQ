package metastore

import (
	"bytes"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dong123444/RivetMQ/internal/meta"
	bolt "go.etcd.io/bbolt"
)

func catalogTestIdentity() Identity {
	return Identity{
		FormatVersion: 1, ClusterUID: "cluster", MetaGroupUID: "meta", NodeUID: "node-a", ReplicaID: 1,
		InitialPeers: []Peer{{NodeUID: "node-a", ReplicaID: 1}}, DevelopmentSingleNode: true,
	}
}

func catalogTestStore(t *testing.T, hook Hook, bootstrap ...[32]byte) (*StateStore, uint64, meta.NodeRecord) {
	return catalogTestStoreForNode(t, hook, "node-a", bootstrap...)
}

func catalogTestStoreForNode(t *testing.T, hook Hook, uid meta.NodeUID, bootstrap ...[32]byte) (*StateStore, uint64, meta.NodeRecord) {
	t.Helper()
	identity := catalogTestIdentity()
	identity.NodeUID = uid
	identity.InitialPeers[0].NodeUID = uid
	store, err := OpenFreshState(filepath.Join(t.TempDir(), "catalog.db"), identity, hook)
	if err != nil {
		t.Fatalf("打开目录状态库失败: %v", err)
	}
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Errorf("关闭目录状态库失败: %v", err)
		}
	})
	genesis := stateTestGenesis()
	if len(bootstrap) > 1 {
		t.Fatal("测试引导摘要最多一个")
	}
	if len(bootstrap) == 1 {
		genesis.Genesis.BootstrapDigest = bootstrap[0]
	}
	if _, err := store.ApplyCommand(1, 1, genesis); err != nil {
		t.Fatalf("应用 Genesis 失败: %v", err)
	}
	register := stateTestRegisterNode("catalog-register-node-a", uid)
	registered := register.RegisterNode.Node
	registered.Endpoints.Raft = "node-a.example:9000"
	registered.Binding.SAN = "node-a.example"
	register.RegisterNode.Node = registered
	if result, err := store.ApplyCommand(2, 1, register); err != nil || result.Code != meta.CodeApplied {
		t.Fatalf("登记目录节点失败: result=%+v err=%v", result, err)
	}
	activate := meta.Command{
		Kind: meta.CmdActivateNode, ClusterUID: "cluster", MetaGroupUID: "meta",
		Admin: &meta.AdminContext{ActionID: "catalog-activate-node-a", Principal: "operator", Reason: "catalog test"},
		ActivateNode: &meta.ActivateNodeInput{
			NodeUID: registered.UID, ExpectedRevision: registered.Revision,
			Receipt: meta.InitReceipt{
				NodeUID: registered.UID, Revision: registered.Revision, Endpoints: registered.Endpoints, Binding: registered.Binding,
				BootID: [16]byte{1}, Nonce: [16]byte{2}, Capacity: 1,
			},
		},
	}
	if result, err := store.ApplyCommand(3, 1, activate); err != nil || result.Code != meta.CodeApplied {
		t.Fatalf("激活目录节点失败: result=%+v err=%v", result, err)
	}
	registered.Revision++
	registered.State = meta.NodeActive
	return store, 3, registered
}

func TestCatalogStoreEscapedFieldLimits(t *testing.T) {
	uid := meta.NodeUID(strings.Repeat("<", 128))
	store, before, node := catalogTestStoreForNode(t, nil, uid)
	command := catalogTestEnableCommand(node)
	command.EnableControlCatalog.Attributes[0].FaultDomain = strings.Repeat("<", 128)
	if result, err := store.ApplyCommand(before+1, 1, command); err != nil || result.Code != meta.CodeApplied {
		t.Fatalf("128 字节转义边界属性启用失败: result=%+v err=%v", result, err)
	}
	_, value, err := store.Query(Query{Kind: QueryControlCatalog})
	if err != nil || !value.Found || value.Catalog == nil || value.Catalog.Nodes[0].Attributes.FaultDomain != strings.Repeat("<", 128) {
		t.Fatalf("已存储的最大合法转义属性无法读取: found=%v catalog=%+v err=%v", value.Found, value.Catalog, err)
	}
}

func catalogTestEnableCommand(node meta.NodeRecord) meta.Command {
	return meta.Command{
		Kind: meta.CmdEnableControlCatalog, ClusterUID: "cluster", MetaGroupUID: "meta",
		Admin: &meta.AdminContext{ActionID: "catalog-enable", Principal: "operator", Reason: "catalog test"},
		EnableControlCatalog: &meta.EnableControlCatalogInput{
			ExpectedFeatureRevision: 0,
			Attributes:              []meta.NodeAttributes{{NodeUID: node.UID, NodeRevision: node.Revision, Roles: meta.NodeRoleController | meta.NodeRoleData, FaultDomain: "rack-a"}},
		},
	}
}

func TestCatalogStoreAtomic(t *testing.T) {
	failCommit := false
	hook := func(point Point) error {
		if point == BeforeDBCommit && failCommit {
			return errors.New("注入目录事务提交前故障")
		}
		return nil
	}
	store, before, node := catalogTestStore(t, hook)
	command := catalogTestEnableCommand(node)
	failCommit = true
	if _, err := store.ApplyCommand(before+1, 1, command); err == nil {
		t.Fatal("提交前故障未阻止目录启用事务")
	}
	failCommit = false
	state, value, err := store.Query(Query{Kind: QueryControlCatalog})
	if err != nil {
		t.Fatalf("提交失败后查询空目录失败: %v", err)
	}
	if value.Found || value.Catalog != nil {
		t.Fatal("失败事务留下已启用目录或非空查询快照")
	}
	if state.AppliedIndex != before {
		t.Fatalf("失败事务推进了状态位置: got=%d want=%d", state.AppliedIndex, before)
	}
	if err := store.db.View(func(tx *bolt.Tx) error {
		if tx.Bucket(bucketCatalog).Get(catalogFeatureKey) != nil {
			return errors.New("失败事务留下 feature")
		}
		if key, _ := tx.Bucket(bucketCatalogAttributes).Cursor().First(); key != nil {
			return errors.New("失败事务留下属性")
		}
		if tx.Bucket(bucketActions).Get([]byte("catalog-enable")) != nil {
			return errors.New("失败事务留下 receipt")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if result, err := store.ApplyCommand(before+1, 1, command); err != nil || result.Code != meta.CodeApplied {
		t.Fatalf("目录启用重试失败: result=%+v err=%v", result, err)
	}
	_, value, err = store.Query(Query{Kind: QueryControlCatalog})
	if err != nil || !value.Found || value.Catalog == nil || value.Catalog.Feature.Revision != 1 || len(value.Catalog.Nodes) != 1 {
		t.Fatalf("完整目录事务未能查询: found=%v catalog=%+v err=%v", value.Found, value.Catalog, err)
	}
	value.Catalog.Nodes[0].Node.Endpoints.Raft = "mutated.example:9000"
	value.Catalog.Nodes[0].Attributes.FaultDomain = "mutated"
	_, reread, err := store.Query(Query{Kind: QueryControlCatalog})
	if err != nil || reread.Catalog == nil || reread.Catalog.Nodes[0].Node.Endpoints.Raft == "mutated.example:9000" || reread.Catalog.Nodes[0].Attributes.FaultDomain != "rack-a" {
		t.Fatalf("查询快照修改污染了状态库: catalog=%+v err=%v", reread.Catalog, err)
	}
}

func TestCatalogQueryValidation(t *testing.T) {
	if err := (Query{Kind: QueryControlCatalog}).Validate(); err != nil {
		t.Fatalf("合法 CONTROL_CATALOG 查询被拒绝: %v", err)
	}
	for name, query := range map[string]Query{
		"node target":   {Kind: QueryControlCatalog, NodeUID: "node-a"},
		"action target": {Kind: QueryControlCatalog, ActionID: "action-a"},
		"limit":         {Kind: QueryControlCatalog, Limit: 1},
		"cursor":        {Kind: QueryControlCatalog, Cursor: &AssignmentCursor{}},
		"authority":     {Kind: QueryControlCatalog, Authority: &AuthorityQuery{}},
	} {
		t.Run(name, func(t *testing.T) {
			if err := query.Validate(); err == nil {
				t.Fatalf("CONTROL_CATALOG 接受了额外字段: %+v", query)
			}
		})
	}
}

func TestCatalogAttributeViewFailsClosed(t *testing.T) {
	t.Run("合法空缺", func(t *testing.T) {
		store, _, _ := catalogTestStore(t, nil)
		if err := store.db.View(func(tx *bolt.Tx) error {
			view := newBoltReadView(tx, catalogTestIdentity())
			_, found := view.CatalogAttributes("missing-node")
			if found || view.Error() != nil {
				return fmt.Errorf("合法空缺返回 found=%v err=%v", found, view.Error())
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("超长原始值先拒绝", func(t *testing.T) {
		store, _, _ := catalogTestStore(t, nil)
		value := []byte(fmt.Sprintf(`{"NodeUID":"node-a","NodeRevision":1,"Roles":1,"padding":"%s"}`, strings.Repeat("x", maxCatalogAttributeBytes)))
		if err := store.db.Update(func(tx *bolt.Tx) error {
			return tx.Bucket(bucketCatalogAttributes).Put([]byte("node-a"), value)
		}); err != nil {
			t.Fatal(err)
		}
		if err := store.db.View(func(tx *bolt.Tx) error {
			view := newBoltReadView(tx, catalogTestIdentity())
			_, _ = view.CatalogAttributes("node-a")
			if view.Error() == nil || !strings.Contains(view.Error().Error(), "预算") {
				return fmt.Errorf("CatalogAttributes 未在解码前按预算拒绝 value: %v", view.Error())
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("同名嵌套bucket", func(t *testing.T) {
		store, _, _ := catalogTestStore(t, nil)
		if err := store.db.Update(func(tx *bolt.Tx) error {
			bucket := tx.Bucket(bucketCatalogAttributes)
			if err := bucket.Delete([]byte("node-a")); err != nil {
				return err
			}
			_, err := bucket.CreateBucket([]byte("node-a"))
			return err
		}); err != nil {
			t.Fatal(err)
		}
		if err := store.db.View(func(tx *bolt.Tx) error {
			view := newBoltReadView(tx, catalogTestIdentity())
			_, found := view.CatalogAttributes("node-a")
			if found || view.Error() == nil {
				return fmt.Errorf("CatalogAttributes 将嵌套 bucket 当作合法空缺: found=%v err=%v", found, view.Error())
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	})
}

func TestCatalogStoreCorruption(t *testing.T) {
	t.Run("feature未启用时的孤儿属性", func(t *testing.T) {
		store, _, _ := catalogTestStore(t, nil)
		if err := store.db.Update(func(tx *bolt.Tx) error {
			return tx.Bucket(bucketCatalogAttributes).Put([]byte("orphan"), []byte(`{"NodeUID":"orphan","NodeRevision":1,"Roles":1}`))
		}); err != nil {
			t.Fatal(err)
		}
		if _, value, err := store.Query(Query{Kind: QueryControlCatalog}); err == nil || value.Found {
			t.Fatalf("feature 缺失時的孤兒屬性未被拒絕: found=%v err=%v", value.Found, err)
		}
	})
	t.Run("额外孤儿属性", func(t *testing.T) {
		store, before, node := catalogTestStore(t, nil)
		if result, err := store.ApplyCommand(before+1, 1, catalogTestEnableCommand(node)); err != nil || result.Code != meta.CodeApplied {
			t.Fatalf("启用目录失败: result=%+v err=%v", result, err)
		}
		if err := store.db.Update(func(tx *bolt.Tx) error {
			return tx.Bucket(bucketCatalogAttributes).Put([]byte("orphan"), []byte(`{"NodeUID":"orphan","NodeRevision":1,"Roles":1}`))
		}); err != nil {
			t.Fatal(err)
		}
		if _, value, err := store.Query(Query{Kind: QueryControlCatalog}); err == nil || value.Found {
			t.Fatalf("损坏目录未失败关闭: found=%v err=%v", value.Found, err)
		}
	})

	corruptEnabledStore := func(t *testing.T) *StateStore {
		t.Helper()
		store, before, node := catalogTestStore(t, nil)
		if result, err := store.ApplyCommand(before+1, 1, catalogTestEnableCommand(node)); err != nil || result.Code != meta.CodeApplied {
			t.Fatalf("启用目录失败: result=%+v err=%v", result, err)
		}
		return store
	}
	assertRejected := func(t *testing.T, mutate func(*bolt.Tx) error) {
		t.Helper()
		store := corruptEnabledStore(t)
		if err := store.db.Update(mutate); err != nil {
			t.Fatal(err)
		}
		if _, value, err := store.Query(Query{Kind: QueryControlCatalog}); err == nil || value.Found {
			t.Fatalf("损坏目录未失败关闭: found=%v err=%v", value.Found, err)
		}
	}
	t.Run("feature丢失", func(t *testing.T) {
		assertRejected(t, func(tx *bolt.Tx) error { return tx.Bucket(bucketCatalog).Delete(catalogFeatureKey) })
	})
	t.Run("属性丢失", func(t *testing.T) {
		assertRejected(t, func(tx *bolt.Tx) error { return tx.Bucket(bucketCatalogAttributes).Delete([]byte("node-a")) })
	})
	t.Run("revision不匹配", func(t *testing.T) {
		assertRejected(t, func(tx *bolt.Tx) error {
			var value meta.NodeAttributes
			if _, err := readStateValue(tx.Bucket(bucketCatalogAttributes), []byte("node-a"), &value); err != nil {
				return err
			}
			value.NodeRevision++
			return putStateValue(tx.Bucket(bucketCatalogAttributes), []byte("node-a"), value)
		})
	})
	t.Run("摘要不匹配", func(t *testing.T) {
		assertRejected(t, func(tx *bolt.Tx) error {
			var value meta.CatalogFeature
			if _, err := readStateValue(tx.Bucket(bucketCatalog), catalogFeatureKey, &value); err != nil {
				return err
			}
			value.AttributesHash[0]++
			return putStateValue(tx.Bucket(bucketCatalog), catalogFeatureKey, value)
		})
	})
	t.Run("审计摘要不匹配", func(t *testing.T) {
		assertRejected(t, func(tx *bolt.Tx) error {
			var feature meta.CatalogFeature
			if _, err := readStateValue(tx.Bucket(bucketCatalog), catalogFeatureKey, &feature); err != nil {
				return err
			}
			var receipt meta.ActionReceipt
			if _, err := readStateValue(tx.Bucket(bucketActions), []byte(feature.EnableActionID), &receipt); err != nil {
				return err
			}
			key, err := encodeAuditSequence(receipt.AuditSequence)
			if err != nil {
				return err
			}
			var audit meta.AuditRecord
			if _, err := readStateValue(tx.Bucket(bucketAudits), key, &audit); err != nil {
				return err
			}
			audit.AfterCatalog.NodeCount++
			return putStateValue(tx.Bucket(bucketAudits), key, audit)
		})
	})
	t.Run("receipt不匹配", func(t *testing.T) {
		assertRejected(t, func(tx *bolt.Tx) error {
			var feature meta.CatalogFeature
			if _, err := readStateValue(tx.Bucket(bucketCatalog), catalogFeatureKey, &feature); err != nil {
				return err
			}
			var receipt meta.ActionReceipt
			if _, err := readStateValue(tx.Bucket(bucketActions), []byte(feature.EnableActionID), &receipt); err != nil {
				return err
			}
			receipt.FirstResult.Revision++
			return putStateValue(tx.Bucket(bucketActions), []byte(feature.EnableActionID), receipt)
		})
	})
	t.Run("缺失属性bucket", func(t *testing.T) {
		store, _, _ := catalogTestStore(t, nil)
		if err := store.db.Update(func(tx *bolt.Tx) error { return tx.DeleteBucket(bucketCatalogAttributes) }); err != nil {
			t.Fatal(err)
		}
		if _, value, err := store.Query(Query{Kind: QueryControlCatalog}); err == nil || value.Found {
			t.Fatalf("缺失目录 bucket 被当成未启用: found=%v err=%v", value.Found, err)
		}
	})
	t.Run("feature键下嵌套bucket", func(t *testing.T) {
		store, _, _ := catalogTestStore(t, nil)
		if err := store.db.Update(func(tx *bolt.Tx) error {
			_, err := tx.Bucket(bucketCatalog).CreateBucket(catalogFeatureKey)
			return err
		}); err != nil {
			t.Fatal(err)
		}
		if _, value, err := store.Query(Query{Kind: QueryControlCatalog}); err == nil || value.Found {
			t.Fatalf("feature 键下嵌套 bucket 被误认为未启用: found=%v err=%v", value.Found, err)
		}
	})
	t.Run("属性条数资源上限", func(t *testing.T) {
		store, before, node := catalogTestStore(t, nil)
		if result, err := store.ApplyCommand(before+1, 1, catalogTestEnableCommand(node)); err != nil || result.Code != meta.CodeApplied {
			t.Fatalf("启用目录失败: result=%+v err=%v", result, err)
		}
		if err := store.db.Update(func(tx *bolt.Tx) error {
			for i := 0; i < MaxClusterNodes; i++ {
				uid := meta.NodeUID(fmt.Sprintf("overflow-%04d", i))
				attribute := meta.NodeAttributes{NodeUID: uid, NodeRevision: 1, Roles: meta.NodeRoleData}
				if err := putStateValue(tx.Bucket(bucketCatalogAttributes), []byte(uid), attribute); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if _, value, err := store.Query(Query{Kind: QueryControlCatalog}); err == nil || value.Found {
			t.Fatalf("超过目录属性条数上限未失败关闭: found=%v err=%v", value.Found, err)
		}
	})
	t.Run("属性单条超预算", func(t *testing.T) {
		store, before, node := catalogTestStore(t, nil)
		if result, err := store.ApplyCommand(before+1, 1, catalogTestEnableCommand(node)); err != nil || result.Code != meta.CodeApplied {
			t.Fatalf("启用目录失败: result=%+v err=%v", result, err)
		}
		if err := store.db.Update(func(tx *bolt.Tx) error {
			return tx.Bucket(bucketCatalogAttributes).Put([]byte("node-a"), bytes.Repeat([]byte{' '}, maxCatalogAttributeBytes+1))
		}); err != nil {
			t.Fatal(err)
		}
		if _, value, err := store.Query(Query{Kind: QueryControlCatalog}); err == nil || value.Found {
			t.Fatalf("超预算目录属性未被拒绝: found=%v err=%v", value.Found, err)
		}
	})
	t.Run("feature单条超预算", func(t *testing.T) {
		store, before, node := catalogTestStore(t, nil)
		if result, err := store.ApplyCommand(before+1, 1, catalogTestEnableCommand(node)); err != nil || result.Code != meta.CodeApplied {
			t.Fatalf("启用目录失败: result=%+v err=%v", result, err)
		}
		if err := store.db.Update(func(tx *bolt.Tx) error {
			return tx.Bucket(bucketCatalog).Put(catalogFeatureKey, bytes.Repeat([]byte{' '}, maxCatalogFeatureBytes+1))
		}); err != nil {
			t.Fatal(err)
		}
		if _, value, err := store.Query(Query{Kind: QueryControlCatalog}); err == nil || value.Found {
			t.Fatalf("超预算目录 feature 未被拒绝: found=%v err=%v", value.Found, err)
		}
		if err := store.db.View(func(tx *bolt.Tx) error {
			view := newBoltReadView(tx, catalogTestIdentity())
			_, _ = view.CatalogFeature()
			return view.Error()
		}); err == nil {
			t.Fatal("CatalogFeature 直接读取未拒绝超预算 value")
		}
	})
	t.Run("节点读取资源上限", func(t *testing.T) {
		store, _, _ := catalogTestStore(t, nil)
		if err := store.db.Update(func(tx *bolt.Tx) error {
			for i := 0; i <= MaxClusterNodes; i++ {
				uid := meta.NodeUID(fmt.Sprintf("bulk-%04d", i))
				node := stateTestRegisterNode(meta.ActionID("bulk-"+string(uid)), uid).RegisterNode.Node
				node.Endpoints.Raft = string(uid) + ".example:9000"
				node.Binding.SAN = string(uid) + ".example"
				if err := putStateValue(tx.Bucket(bucketNodes), []byte(uid), node); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if err := store.db.View(func(tx *bolt.Tx) error {
			_, err := newBoltReadView(tx, catalogTestIdentity()).CatalogNodes()
			return err
		}); !errors.Is(err, errClusterNodesResource) {
			t.Fatalf("CatalogNodes 未应用节点读取资源上限: %v", err)
		}
	})
	t.Run("初始voter缺少对应节点", func(t *testing.T) {
		store, before, node := catalogTestStore(t, nil)
		if result, err := store.ApplyCommand(before+1, 1, catalogTestEnableCommand(node)); err != nil || result.Code != meta.CodeApplied {
			t.Fatalf("启用目录失败: result=%+v err=%v", result, err)
		}
		if err := store.db.View(func(tx *bolt.Tx) error {
			logical, err := loadLogicalMeta(tx)
			if err != nil {
				return err
			}
			peers := append(catalogTestIdentity().InitialPeers, Peer{NodeUID: "missing-voter", ReplicaID: 2})
			return validateCatalogState(tx, logical, peers)
		}); err == nil {
			t.Fatal("持久状态校验未发现缺少初始 voter NodeRecord")
		}
	})
}

// 新集群已经在Genesis建立目录，内部再次启用应记录拒绝而不是把正常状态判为损坏。
func TestGenesisCatalogRepeatedEnableIsBusinessRejection(t *testing.T) {
	identity, genesis, _ := initialCatalogTestCommand(t)
	store, err := OpenFreshState(filepath.Join(t.TempDir(), "genesis-enable-rejection.db"), identity, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if _, err := store.ApplyCommand(1, 1, genesis); err != nil {
		t.Fatal(err)
	}
	_, before, err := store.Query(Query{Kind: QueryControlCatalog})
	if err != nil || before.Catalog == nil {
		t.Fatalf("读取初始目录失败: %v", err)
	}
	attrs := make([]meta.NodeAttributes, len(before.Catalog.Nodes))
	for i, n := range before.Catalog.Nodes {
		attrs[i] = n.Attributes
	}
	command := meta.Command{Kind: meta.CmdEnableControlCatalog, ClusterUID: identity.ClusterUID, MetaGroupUID: identity.MetaGroupUID,
		Admin:                &meta.AdminContext{ActionID: "enable-genesis-again", Principal: "operator", Reason: "test"},
		EnableControlCatalog: &meta.EnableControlCatalogInput{ExpectedFeatureRevision: 1, Attributes: attrs}}
	first, err := store.ApplyCommand(2, 1, command)
	if err != nil || first.Code != meta.CodeInvalidState {
		t.Fatalf("已存在目录必须业务拒绝: result=%+v err=%v cause=%v", first, err, errors.Unwrap(err))
	}
	again, err := store.ApplyCommand(3, 1, command)
	if err != nil || again != first {
		t.Fatalf("拒绝重放必须保留首次结果: first=%+v again=%+v err=%v", first, again, err)
	}
	_, after, err := store.Query(Query{Kind: QueryControlCatalog})
	if err != nil || after.Catalog == nil || after.Catalog.State != before.Catalog.State || after.Meta.AppliedPosition.Index != 3 {
		t.Fatalf("拒绝只能推进Meta位置，目录保持原样: err=%v", err)
	}
}
