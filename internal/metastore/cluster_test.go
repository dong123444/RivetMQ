package metastore

import (
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/dong123444/RivetMQ/internal/meta"
	bolt "go.etcd.io/bbolt"
)

func TestQueryNodeBootstrapReturnsEnrolledSelfProjection(t *testing.T) {
	identity, genesis, _ := initialCatalogTestCommand(t)
	store, err := OpenFreshState(filepath.Join(t.TempDir(), "node-bootstrap-read.db"), identity, nil)
	if err != nil {
		t.Fatalf("打开状态库失败: %v", err)
	}
	defer store.Close()
	if _, err := store.ApplyCommand(1, 1, genesis); err != nil {
		t.Fatalf("应用 Genesis 失败: %v", err)
	}
	enroll := enrollmentStoreCommand("node-bootstrap-enroll-d", "node-d")
	if result, err := store.ApplyCommand(2, 1, enroll); err != nil || result.Code != meta.CodeApplied {
		t.Fatalf("登记数据节点失败: result=%+v err=%v", result, err)
	}
	_, value, err := store.Query(Query{Kind: QueryKind("NODE_BOOTSTRAP"), NodeUID: "node-d"})
	if err != nil {
		t.Fatalf("读取登记节点自举视图失败: %v", err)
	}
	if !value.Found {
		t.Fatalf("已登记节点应能读取自己的自举视图: %+v", value)
	}
	encoded, err := json.Marshal(value)
	if err != nil {
		t.Fatalf("序列化自举读值失败: %v", err)
	}
	var projection map[string]json.RawMessage
	if err := json.Unmarshal(encoded, &projection); err != nil {
		t.Fatalf("解析自举读值失败: %v", err)
	}
	if len(projection["BootstrapNode"]) == 0 || string(projection["BootstrapNode"]) == "null" {
		t.Fatalf("自举读值缺少 BootstrapNode 投影: %s", encoded)
	}
	bootstrap := value.BootstrapNode
	if bootstrap.Node.UID != "node-d" || bootstrap.Node.State != meta.NodeJoining ||
		bootstrap.Attributes.Attributes.NodeUID != bootstrap.Node.UID || bootstrap.Attributes.Attributes.NodeRevision != bootstrap.Node.Revision ||
		bootstrap.Node.Endpoints != enroll.EnrollDataNode.Endpoints || bootstrap.Node.Binding != enroll.EnrollDataNode.Binding {
		t.Fatalf("自举投影未返回自己的完整当前记录与属性: %+v", bootstrap)
	}
	if bootstrap.Operation.OperationID != enroll.Admin.ActionID || bootstrap.Operation.FirstResult.Code != meta.CodeApplied {
		t.Fatalf("自举投影未关联首次登记操作: %+v", bootstrap.Operation)
	}
	if !reflect.DeepEqual(value, ReadValue{Found: true, Meta: value.Meta, BootstrapNode: bootstrap}) {
		t.Fatalf("自举读取包含白名单以外的非空载荷: %+v", value)
	}
	for _, forbidden := range []string{"Request", "AuthSnapshot", "Credential", "node-a"} {
		if strings.Contains(string(projection["BootstrapNode"]), forbidden) {
			t.Fatalf("自举投影泄露禁止字段/他人节点 %q: %s", forbidden, encoded)
		}
	}
	clone := value.Clone()
	clone.BootstrapNode.Node.UID = "tampered"
	clone.BootstrapNode.Operation.Execution.Phase = "tampered"
	if bootstrap.Node.UID != "node-d" || bootstrap.Operation.Execution.Phase != meta.EnrollmentPhaseEnrolled {
		t.Fatal("引导投影深复制共享了节点或执行摘要")
	}
	_, detached, err := store.Query(Query{Kind: QueryNodeBootstrap, NodeUID: "node-d"})
	if err != nil || !reflect.DeepEqual(detached, value) {
		t.Fatalf("调用方修改污染了持久化投影: value=%+v err=%v", detached, err)
	}
	for _, target := range []meta.NodeUID{"node-a", "unknown-node"} {
		_, other, err := store.Query(Query{Kind: QueryKind("NODE_BOOTSTRAP"), NodeUID: target})
		if err != nil || other.Found || other.BootstrapNode != nil {
			t.Fatalf("自举查询应拒绝非登记数据节点目标 %q: value=%+v err=%v", target, other, err)
		}
	}
	for _, invalid := range []Query{
		{Kind: QueryNodeBootstrap},
		{Kind: QueryNodeBootstrap, NodeUID: "node-d", ActionID: "other"},
		{Kind: QueryNodeBootstrap, NodeUID: "node-d", Limit: 1},
		{Kind: QueryNodeBootstrap, NodeUID: "node-d", Cursor: &AssignmentCursor{}},
	} {
		if _, _, err := store.Query(invalid); err == nil {
			t.Fatalf("引导查询接受了额外目标或分页: %+v", invalid)
		}
	}
	// 登记闭包损坏必须保留 FaultCorrupt，不能伪装为未知节点。
	if err := store.db.Update(func(tx *bolt.Tx) error {
		return tx.Bucket(bucketEnrollmentNodeIndexes).Delete([]byte("node-d"))
	}); err != nil {
		t.Fatal(err)
	}
	_, corrupt, err := store.Query(Query{Kind: QueryNodeBootstrap, NodeUID: "node-d"})
	var fault *Fault
	if !errors.As(err, &fault) || fault.Code != FaultCorrupt || corrupt.Found {
		t.Fatalf("登记闭包损坏未拒绝引导投影: value=%+v err=%v", corrupt, err)
	}
}

func TestQueryClusterNodesReturnsCompleteUIDOrderedDetachedSnapshot(t *testing.T) {
	store, err := OpenFreshState(filepath.Join(t.TempDir(), "state.db"), testMetaIdentity(1), nil)
	if err != nil {
		t.Fatalf("打开状态库失败: %v", err)
	}
	defer store.Close()
	if _, err := store.ApplyCommand(1, 1, stateTestGenesis()); err != nil {
		t.Fatalf("应用 Genesis 失败: %v", err)
	}
	for i, uid := range []meta.NodeUID{"node-z", "node-a", "node-m"} {
		if _, err := store.ApplyCommand(uint64(i+2), 1, stateTestRegisterNode(meta.ActionID("register-"+uid), uid)); err != nil {
			t.Fatalf("登记节点 %s 失败: %v", uid, err)
		}
	}

	_, first, err := store.Query(Query{Kind: QueryClusterNodes})
	if err != nil {
		t.Fatalf("读取完整节点清单失败: %v", err)
	}
	if !first.Found || len(first.Nodes) != 3 {
		t.Fatalf("节点清单不完整: found=%v nodes=%+v", first.Found, first.Nodes)
	}
	if len(first.NodeAttributes) != 0 {
		t.Fatalf("无来源节点不应猜测目录属性: %+v", first.NodeAttributes)
	}
	want := []meta.NodeUID{"node-a", "node-m", "node-z"}
	for i, uid := range want {
		if first.Nodes[i].UID != uid {
			t.Fatalf("节点未按 UID 字节序排列: got=%v want=%v", first.Nodes, want)
		}
	}
	first.Nodes[0].UID = "tampered"
	_, second, err := store.Query(Query{Kind: QueryClusterNodes})
	if err != nil || len(second.Nodes) != 3 || second.Nodes[0].UID != "node-a" {
		t.Fatalf("调用方修改污染了存储视图: nodes=%+v err=%v", second.Nodes, err)
	}

	cloned := second.Clone()
	cloned.Nodes[0].UID = "clone-tampered"
	if second.Nodes[0].UID != "node-a" {
		t.Fatalf("ReadValue.Clone 未隔离节点切片: original=%+v", second.Nodes)
	}
}

func TestQueryClusterNodesReturnsCurrentAttributesAtCurrentRevision(t *testing.T) {
	identity, genesis, catalog := initialCatalogTestCommand(t)
	store, err := OpenFreshState(filepath.Join(t.TempDir(), "cluster-attributes.db"), identity, nil)
	if err != nil {
		t.Fatalf("打开状态库失败: %v", err)
	}
	defer store.Close()
	if _, err := store.ApplyCommand(1, 1, genesis); err != nil {
		t.Fatalf("应用 Genesis 失败: %v", err)
	}
	_, before, err := store.Query(Query{Kind: QueryClusterNodes})
	if err != nil {
		t.Fatalf("读取节点失败: %v", err)
	}
	if !before.Found || len(before.Nodes) != 1 || len(before.NodeAttributes) != 1 {
		t.Fatalf("缺少初始属性投影: %+v", before)
	}
	want := meta.NodeDirectoryAttributes{Attributes: meta.NodeAttributes{NodeUID: catalog.Members[0].NodeUID, NodeRevision: before.Nodes[0].Revision, Roles: catalog.Members[0].Roles, FaultDomain: catalog.Members[0].FaultDomain}, Source: meta.NodeAttributesControlCatalog}
	if !reflect.DeepEqual(before.NodeAttributes[0], want) {
		t.Fatalf("初始目录投影错误: got=%+v want=%+v", before.NodeAttributes[0], want)
	}
	cloned := before.Clone()
	cloned.NodeAttributes[0].Attributes.FaultDomain = "tampered"
	if before.NodeAttributes[0].Attributes.FaultDomain != catalog.Members[0].FaultDomain {
		t.Fatal("ReadValue.Clone 共享了属性切片")
	}
	node := before.Nodes[0]
	activate := meta.Command{Kind: meta.CmdActivateNode, ClusterUID: identity.ClusterUID, MetaGroupUID: identity.MetaGroupUID, Admin: &meta.AdminContext{ActionID: "cluster-activate", Principal: "operator", Reason: "test"}, ActivateNode: &meta.ActivateNodeInput{NodeUID: node.UID, ExpectedRevision: node.Revision, Receipt: meta.InitReceipt{NodeUID: node.UID, Revision: node.Revision, Endpoints: node.Endpoints, Binding: node.Binding, BootID: [16]byte{1}, Nonce: [16]byte{2}, Capacity: 1}}}
	if result, err := store.ApplyCommand(2, 1, activate); err != nil || result.Code != meta.CodeApplied {
		t.Fatalf("激活节点失败: result=%+v err=%v", result, err)
	}
	_, after, err := store.Query(Query{Kind: QueryClusterNodes})
	if err != nil || len(after.Nodes) != 1 || len(after.NodeAttributes) != 1 {
		t.Fatalf("读取激活节点失败: value=%+v err=%v", after, err)
	}
	if after.Nodes[0].State != meta.NodeActive || after.NodeAttributes[0].Attributes.NodeRevision != after.Nodes[0].Revision {
		t.Fatalf("激活后属性revision未绑定当前节点: %+v", after)
	}
	updatedEndpoints := node.Endpoints
	updatedEndpoints.Raft = "node-a-updated.example:9000"
	update := meta.Command{Kind: meta.CmdUpdateNodeEndpoints, ClusterUID: identity.ClusterUID, MetaGroupUID: identity.MetaGroupUID,
		Admin:               &meta.AdminContext{ActionID: "cluster-update-endpoints", Principal: "operator", Reason: "test"},
		UpdateNodeEndpoints: &meta.UpdateNodeEndpointsInput{NodeUID: node.UID, ExpectedRevision: after.Nodes[0].Revision, Endpoints: updatedEndpoints, Binding: node.Binding}}
	if result, err := store.ApplyCommand(3, 1, update); err != nil || result.Code != meta.CodeApplied {
		t.Fatalf("更新节点端点失败: result=%+v err=%v", result, err)
	}
	registerB := enrollmentStoreCommand("cluster-enroll-node-b", "node-b")
	if result, err := store.ApplyCommand(4, 1, registerB); err != nil || result.Code != meta.CodeApplied {
		t.Fatalf("登记未知节点失败: result=%+v err=%v", result, err)
	}
	_, final, err := store.Query(Query{Kind: QueryClusterNodes})
	if err != nil || !final.Found || len(final.Nodes) != 2 || len(final.NodeAttributes) != 2 {
		t.Fatalf("更新端点并登记数据节点后的完整投影错误: value=%+v err=%v", final, err)
	}
	if final.Nodes[0].UID != "node-a" || final.Nodes[0].Endpoints.Raft != updatedEndpoints.Raft || final.Nodes[0].Revision <= after.Nodes[0].Revision || final.Nodes[1].UID != "node-b" {
		t.Fatalf("节点列表未按UID排序或端点/revision未更新: %+v", final.Nodes)
	}
	if final.NodeAttributes[0].Attributes.NodeUID != "node-a" || final.NodeAttributes[0].Attributes.NodeRevision != final.Nodes[0].Revision || final.NodeAttributes[0].Source != meta.NodeAttributesControlCatalog {
		t.Fatalf("初始节点属性未绑定最新revision: %+v", final.NodeAttributes[0])
	}
	if final.NodeAttributes[1].Attributes.NodeUID != "node-b" || final.NodeAttributes[1].Attributes.NodeRevision != 1 || final.NodeAttributes[1].Attributes.Roles != meta.NodeRoleData || final.NodeAttributes[1].Source != meta.NodeAttributesControlCatalog {
		t.Fatalf("登记数据节点属性错误: %+v", final.NodeAttributes[1])
	}
	_, snapshot, err := store.Query(Query{Kind: QueryInitialCatalog})
	if err != nil || snapshot.InitialCatalog.Members[0] != catalog.Members[0] {
		t.Fatalf("节点变更改变初始快照: value=%+v err=%v", snapshot, err)
	}
}

func TestQueryClusterNodesPrefersControlCatalogAttributes(t *testing.T) {
	identity, genesis, _ := initialCatalogTestCommand(t)
	store, err := OpenFreshState(filepath.Join(t.TempDir(), "cluster-control-preferred.db"), identity, nil)
	if err != nil {
		t.Fatalf("打开状态库失败: %v", err)
	}
	defer store.Close()
	if _, err := store.ApplyCommand(1, 1, genesis); err != nil {
		t.Fatalf("应用 Genesis 失败: %v", err)
	}
	_, initial, err := store.Query(Query{Kind: QueryClusterNodes})
	if err != nil || len(initial.Nodes) != 1 || len(initial.NodeAttributes) != 1 {
		t.Fatalf("初始目录属性缺失: value=%+v err=%v", initial, err)
	}
	joining := initial.Nodes[0]
	activate := meta.Command{Kind: meta.CmdActivateNode, ClusterUID: identity.ClusterUID, MetaGroupUID: identity.MetaGroupUID,
		Admin: &meta.AdminContext{ActionID: "control-preference-activate", Principal: "operator", Reason: "test"},
		ActivateNode: &meta.ActivateNodeInput{NodeUID: joining.UID, ExpectedRevision: joining.Revision,
			Receipt: meta.InitReceipt{NodeUID: joining.UID, Revision: joining.Revision, Endpoints: joining.Endpoints, Binding: joining.Binding, BootID: [16]byte{3}, Nonce: [16]byte{4}, Capacity: 1}}}
	if result, err := store.ApplyCommand(2, 1, activate); err != nil || result.Code != meta.CodeApplied {
		t.Fatalf("激活初始节点失败: result=%+v err=%v", result, err)
	}
	_, active, err := store.Query(Query{Kind: QueryClusterNodes})
	if err != nil || len(active.Nodes) != 1 || len(active.NodeAttributes) != 1 {
		t.Fatalf("读取激活节点失败: value=%+v err=%v", active, err)
	}
	_, value, err := store.Query(Query{Kind: QueryClusterNodes})
	if err != nil || len(value.Nodes) != 1 || len(value.NodeAttributes) != 1 {
		t.Fatalf("读取控制目录属性失败: value=%+v err=%v", value, err)
	}
	got := value.NodeAttributes[0]
	if got.Source != meta.NodeAttributesControlCatalog || got.Attributes.Roles != (meta.NodeRoleController|meta.NodeRoleData) || got.Attributes.FaultDomain != "host-a" || got.Attributes.NodeRevision != value.Nodes[0].Revision {
		t.Fatalf("Genesis当前控制目录属性来源或revision不匹配: %+v node=%+v", got, value.Nodes[0])
	}
}

func TestClusterNodeAttributeBudgetAccountsForWholeArray(t *testing.T) {
	identity, genesis, _ := initialCatalogTestCommand(t)
	store, err := OpenFreshState(filepath.Join(t.TempDir(), "cluster-attribute-budget.db"), identity, nil)
	if err != nil {
		t.Fatalf("打开状态库失败: %v", err)
	}
	defer store.Close()
	if _, err := store.ApplyCommand(1, 1, genesis); err != nil {
		t.Fatalf("应用Genesis失败: %v", err)
	}
	_, read, err := store.Query(Query{Kind: QueryClusterNodes})
	if err != nil || len(read.Nodes) != 1 || len(read.NodeAttributes) != 1 {
		t.Fatalf("读取合法Genesis节点属性失败: nodes=%d attrs=%d err=%v", len(read.Nodes), len(read.NodeAttributes), err)
	}
	attributesJSON, err := marshalState(read.NodeAttributes)
	if err != nil {
		t.Fatalf("编码完整属性数组失败: %v", err)
	}
	if err := store.db.View(func(tx *bolt.Tx) error {
		view := newBoltReadView(tx, identity)
		logical, err := loadLogicalMeta(tx)
		if err != nil {
			return err
		}
		nodes, _, err := readClusterNodesWithBytes(tx)
		if err != nil {
			return err
		}
		// 直接验证helper的资源边界：整个属性数组（含[]和,）恰好耗尽剩余预算应通过，超一字节应拒绝。
		allowed := MaxClusterNodeReadBytes - len(attributesJSON)
		got, err := readClusterNodeAttributes(tx, view, logical, nodes, allowed)
		if err != nil || len(got) != len(read.NodeAttributes) {
			return fmt.Errorf("恰好位于预算边界的合法属性数组被拒绝: attrs=%d err=%v", len(got), err)
		}
		got, err = readClusterNodeAttributes(tx, view, logical, nodes, allowed+1)
		if err == nil || got != nil {
			return fmt.Errorf("属性数组超出预算一字节未被拒绝或返回部分结果: attrs=%d err=%v", len(got), err)
		}
		return nil
	}); err != nil {
		t.Fatalf("属性数组资源预算边界不正确: %v", err)
	}
}

func TestQueryClusterNodesRejectsTargetsAndPagination(t *testing.T) {
	for _, query := range []Query{
		{Kind: QueryClusterNodes, NodeUID: "node-a"},
		{Kind: QueryClusterNodes, Limit: 1},
		{Kind: QueryClusterNodes, Cursor: &AssignmentCursor{PartitionUID: "partition-a"}},
	} {
		if err := query.Validate(); err == nil {
			t.Fatalf("CLUSTER_NODES 接受了目标/分页字段: %+v", query)
		}
	}
}

func TestQueryClusterNodesRejectsOverLimitWithoutPartialResult(t *testing.T) {
	store, err := OpenFreshState(filepath.Join(t.TempDir(), "state.db"), testMetaIdentity(1), nil)
	if err != nil {
		t.Fatalf("打开状态库失败: %v", err)
	}
	defer store.Close()
	if _, err := store.ApplyCommand(1, 1, stateTestGenesis()); err != nil {
		t.Fatalf("应用 Genesis 失败: %v", err)
	}
	if err := store.db.Update(func(tx *bolt.Tx) error {
		bucket := tx.Bucket(bucketNodes)
		for i := 0; i < MaxClusterNodes+1; i++ {
			uid := meta.NodeUID(fmt.Sprintf("node-%04d", i))
			var fingerprint [32]byte
			fingerprint[0] = 1
			node := meta.NodeRecord{UID: uid, Revision: 1,
				Endpoints: meta.EndpointSet{Raft: fmt.Sprintf("%s.example:9000", uid)},
				Binding:   meta.CertificateBinding{SAN: string(uid) + ".example", Fingerprint: fingerprint},
				State:     meta.NodeJoining}
			if err := node.Validate(); err != nil {
				return err
			}
			if err := putStateValue(bucket, []byte(uid), node); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("准备超限节点集合失败: %v", err)
	}
	_, value, err := store.Query(Query{Kind: QueryClusterNodes})
	var fault *Fault
	if !errors.As(err, &fault) || fault.Code != FaultResource {
		t.Fatalf("超限节点集合未返回资源错误: value=%+v err=%v", value, err)
	}
	if value.Found || len(value.Nodes) != 0 {
		t.Fatalf("超限查询暴露了部分节点清单: found=%v nodes=%d", value.Found, len(value.Nodes))
	}
}

func TestQueryClusterNodesRejectsOversizedValueBeforeDecoding(t *testing.T) {
	store, err := OpenFreshState(filepath.Join(t.TempDir(), "state.db"), testMetaIdentity(1), nil)
	if err != nil {
		t.Fatalf("打开状态库失败: %v", err)
	}
	defer store.Close()
	if _, err := store.ApplyCommand(1, 1, stateTestGenesis()); err != nil {
		t.Fatalf("应用 Genesis 失败: %v", err)
	}
	if err := store.db.Update(func(tx *bolt.Tx) error {
		return tx.Bucket(bucketNodes).Put([]byte("oversized"), make([]byte, MaxClusterNodeReadBytes+1))
	}); err != nil {
		t.Fatalf("准备超大节点记录失败: %v", err)
	}
	_, value, err := store.Query(Query{Kind: QueryClusterNodes})
	var fault *Fault
	if !errors.As(err, &fault) || fault.Code != FaultResource {
		t.Fatalf("超大记录未在解码前触发资源限制: value=%+v err=%v", value, err)
	}
	if value.Found || len(value.Nodes) != 0 {
		t.Fatalf("超大记录查询暴露了部分节点清单: found=%v nodes=%d", value.Found, len(value.Nodes))
	}
}

func initialCatalogTestCommand(t *testing.T) (Identity, meta.Command, meta.InitialCatalog) {
	t.Helper()
	identity := catalogTestIdentity()
	var fingerprint [32]byte
	fingerprint[0] = 1
	catalog := meta.InitialCatalog{
		ClusterUID: identity.ClusterUID, MetaGroupUID: identity.MetaGroupUID,
		DevelopmentSingleNode: true, DevelopmentSingleHost: true,
		Members: []meta.InitialCatalogMember{{
			NodeUID: identity.NodeUID, ReplicaID: identity.ReplicaID,
			Endpoint: "node-a.example:9000", SAN: "node-a.example", Fingerprint: fingerprint,
			FaultDomain: "host-a", Roles: meta.NodeRoleController | meta.NodeRoleData,
		}},
	}
	digest, err := catalog.Digest()
	if err != nil {
		t.Fatalf("生成初始目录摘要失败: %v", err)
	}
	return identity, meta.Command{Kind: meta.CmdGenesis, ClusterUID: identity.ClusterUID, MetaGroupUID: identity.MetaGroupUID,
		Genesis: &meta.GenesisInput{FormatVersion: 1, BootstrapDigest: digest, InitialCatalog: &catalog}}, catalog
}

func TestGenesisInitialCatalogCreatesCurrentControlCatalog(t *testing.T) {
	identity, genesis, expected := initialCatalogTestCommand(t)
	store, err := OpenFreshState(filepath.Join(t.TempDir(), "genesis-current-catalog.db"), identity, nil)
	if err != nil {
		t.Fatalf("打开状态库失败: %v", err)
	}
	defer store.Close()
	if _, err := store.ApplyCommand(1, 1, genesis); err != nil {
		t.Fatalf("应用 Genesis 失败: %v", err)
	}
	_, value, err := store.Query(Query{Kind: QueryControlCatalog})
	if err != nil {
		t.Fatalf("Genesis 后读取当前目录失败: %v", err)
	}
	if !value.Found || value.Catalog == nil {
		t.Fatalf("Genesis 必须建立当前控制目录: %+v", value)
	}
	if value.Catalog.State.Revision != 1 || value.Catalog.State.NodeCount != 1 || len(value.Catalog.Nodes) != 1 {
		t.Fatalf("Genesis 当前目录状态不完整: %+v", value.Catalog)
	}
	node := value.Catalog.Nodes[0]
	member := expected.Members[0]
	if node.Node.UID != member.NodeUID || node.Node.State != meta.NodeJoining || node.Node.Revision != 1 ||
		node.Attributes.NodeUID != member.NodeUID || node.Attributes.NodeRevision != 1 ||
		node.Attributes.Roles != member.Roles || node.Attributes.FaultDomain != member.FaultDomain {
		t.Fatalf("Genesis 当前目录未包含完整 JOINING 节点与属性: %+v", node)
	}
}

func TestGenesisCatalogTracksEnrollmentActivationAndEndpointChanges(t *testing.T) {
	identity, genesis, initial := initialCatalogTestCommand(t)
	store, err := OpenFreshState(filepath.Join(t.TempDir(), "genesis-catalog-evolution.db"), identity, nil)
	if err != nil {
		t.Fatalf("打开状态库失败: %v", err)
	}
	defer store.Close()
	if _, err := store.ApplyCommand(1, 1, genesis); err != nil {
		t.Fatalf("应用 Genesis 失败: %v", err)
	}
	enroll := enrollmentStoreCommand("genesis-enroll-node-d", "node-d")
	first, err := store.ApplyCommand(2, 1, enroll)
	if err != nil || first.Code != meta.CodeApplied {
		t.Fatalf("登记节点失败: result=%+v err=%v", first, err)
	}
	_, enrolled, err := store.Query(Query{Kind: QueryControlCatalog})
	if err != nil || enrolled.Catalog == nil || enrolled.Catalog.State.Revision != 2 || len(enrolled.Catalog.Nodes) != 2 {
		t.Fatalf("登记后当前目录未推进: catalog=%+v err=%v", enrolled.Catalog, err)
	}
	d := enrolled.Catalog.Nodes[1].Node
	if d.UID != "node-d" || d.State != meta.NodeJoining || enrolled.Catalog.Nodes[1].Attributes.NodeUID != d.UID || enrolled.Catalog.Nodes[1].Attributes.NodeRevision != d.Revision {
		t.Fatalf("登记节点或属性投影错误: %+v", enrolled.Catalog.Nodes[1])
	}
	activate := meta.Command{Kind: meta.CmdActivateNode, ClusterUID: identity.ClusterUID, MetaGroupUID: identity.MetaGroupUID,
		Admin: &meta.AdminContext{ActionID: "genesis-activate-node-d", Principal: "operator", Reason: "test"},
		ActivateNode: &meta.ActivateNodeInput{NodeUID: d.UID, ExpectedRevision: d.Revision,
			Receipt: meta.InitReceipt{NodeUID: d.UID, Revision: d.Revision, Endpoints: d.Endpoints, Binding: d.Binding, BootID: [16]byte{3}, Nonce: [16]byte{4}, Capacity: 1}}}
	if result, err := store.ApplyCommand(3, 1, activate); err != nil || result.Code != meta.CodeApplied {
		t.Fatalf("激活登记节点失败: result=%+v err=%v", result, err)
	}
	_, active, err := store.Query(Query{Kind: QueryControlCatalog})
	if err != nil || active.Catalog == nil || active.Catalog.State.Revision != 3 || active.Catalog.Nodes[1].Node.State != meta.NodeActive || active.Catalog.Nodes[1].Attributes.NodeRevision != active.Catalog.Nodes[1].Node.Revision {
		t.Fatalf("激活未原子推进节点属性和目录: catalog=%+v err=%v", active.Catalog, err)
	}
	updated := active.Catalog.Nodes[1].Node.Endpoints
	updated.Raft = "node-d-new.example:9103"
	update := meta.Command{Kind: meta.CmdUpdateNodeEndpoints, ClusterUID: identity.ClusterUID, MetaGroupUID: identity.MetaGroupUID,
		Admin:               &meta.AdminContext{ActionID: "genesis-update-node-d", Principal: "operator", Reason: "test"},
		UpdateNodeEndpoints: &meta.UpdateNodeEndpointsInput{NodeUID: "node-d", ExpectedRevision: active.Catalog.Nodes[1].Node.Revision, Endpoints: updated, Binding: active.Catalog.Nodes[1].Node.Binding}}
	if result, err := store.ApplyCommand(4, 1, update); err != nil || result.Code != meta.CodeApplied {
		t.Fatalf("更新登记节点端点失败: result=%+v err=%v", result, err)
	}
	_, current, err := store.Query(Query{Kind: QueryControlCatalog})
	if err != nil || current.Catalog == nil || current.Catalog.State.Revision != 4 || current.Catalog.Nodes[1].Node.Endpoints.Raft != updated.Raft || current.Catalog.Nodes[1].Attributes.NodeRevision != current.Catalog.Nodes[1].Node.Revision {
		t.Fatalf("端点更新未同步推进目录与属性: catalog=%+v err=%v", current.Catalog, err)
	}
	_, snapshot, err := store.Query(Query{Kind: QueryInitialCatalog})
	if err != nil || snapshot.InitialCatalog.Members[0] != initial.Members[0] {
		t.Fatalf("节点演进修改了Genesis快照: snapshot=%+v err=%v", snapshot.InitialCatalog, err)
	}
	replayed, err := store.ApplyCommand(5, 1, enroll)
	if err != nil || replayed.Code != meta.CodeAlreadyApplied || replayed.AppliedPosition != first.AppliedPosition {
		t.Fatalf("原始登记请求重放未保留首次回执: first=%+v replay=%+v err=%v", first, replayed, err)
	}
	_, afterReplay, err := store.Query(Query{Kind: QueryControlCatalog})
	if err != nil || afterReplay.Catalog == nil || afterReplay.Catalog.State.Revision != current.Catalog.State.Revision {
		t.Fatalf("登记重放推进了当前目录revision: catalog=%+v err=%v", afterReplay.Catalog, err)
	}
	if err := store.db.View(func(tx *bolt.Tx) error {
		view := newBoltReadView(tx, identity)
		intent, found := view.EnrollmentIntent(enroll.Admin.ActionID)
		if !found || view.Error() != nil || intent.Request != *enroll.EnrollDataNode {
			return fmt.Errorf("登记演进改写了不可变请求: found=%v intent=%+v error=%v", found, intent, view.Error())
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	conflict := enroll.Clone()
	conflict.EnrollDataNode.FaultDomain = "zone-b"
	if result, err := store.ApplyCommand(6, 1, conflict); err != nil || result.Code != meta.CodeConflict {
		t.Fatalf("同 ActionID 不同登记请求未冲突拒绝: result=%+v err=%v", result, err)
	}
	stale := update.Clone()
	stale.Admin.ActionID = "genesis-stale-endpoint-update"
	stale.UpdateNodeEndpoints.ExpectedRevision--
	if result, err := store.ApplyCommand(7, 1, stale); err != nil || result.Code == meta.CodeApplied {
		t.Fatalf("过期节点revision的端点更新未拒绝: result=%+v err=%v", result, err)
	}
	initialA := enrolled.Catalog.Nodes[0].Node
	badBinding := initialA.Binding
	badBinding.Fingerprint[0] ^= 0xff
	invalidReceipt := meta.Command{Kind: meta.CmdActivateNode, ClusterUID: identity.ClusterUID, MetaGroupUID: identity.MetaGroupUID,
		Admin: &meta.AdminContext{ActionID: "genesis-invalid-receipt-activation", Principal: "operator", Reason: "test"},
		ActivateNode: &meta.ActivateNodeInput{NodeUID: initialA.UID, ExpectedRevision: initialA.Revision,
			Receipt: meta.InitReceipt{NodeUID: initialA.UID, Revision: initialA.Revision, Endpoints: initialA.Endpoints, Binding: badBinding, BootID: [16]byte{5}, Nonce: [16]byte{6}, Capacity: 1}}}
	if result, err := store.ApplyCommand(8, 1, invalidReceipt); err != nil || result.Code != meta.CodeStaleFence {
		t.Fatalf("错误启动回执未拒绝: result=%+v err=%v", result, err)
	}
	_, afterRejected, err := store.Query(Query{Kind: QueryControlCatalog})
	if err != nil || afterRejected.Catalog == nil || afterRejected.Catalog.State != current.Catalog.State {
		t.Fatalf("冲突/CAS/错误回执拒绝改变当前目录: catalog=%+v err=%v", afterRejected.Catalog, err)
	}
}

func TestGenesisCatalogActivationFailureRollsBackAtomically(t *testing.T) {
	failCommit := false
	store, identity, genesis, err := func() (*StateStore, Identity, meta.Command, error) {
		identity, genesis, _ := initialCatalogTestCommand(t)
		hook := func(point Point) error {
			if point == BeforeDBCommit && failCommit {
				return errors.New("注入激活事务提交前故障")
			}
			return nil
		}
		store, err := OpenFreshState(filepath.Join(t.TempDir(), "genesis-activation-rollback.db"), identity, hook)
		return store, identity, genesis, err
	}()
	if store != nil {
		defer store.Close()
	}
	if err != nil {
		t.Fatalf("打开状态库失败: %v", err)
	}
	if _, err := store.ApplyCommand(1, 1, genesis); err != nil {
		t.Fatalf("应用Genesis失败: %v", err)
	}
	_, beforeCatalog, err := store.Query(Query{Kind: QueryControlCatalog})
	if err != nil || beforeCatalog.Catalog == nil || len(beforeCatalog.Catalog.Nodes) != 1 {
		t.Fatalf("读取Genesis当前目录失败: catalog=%+v err=%v", beforeCatalog.Catalog, err)
	}
	node := beforeCatalog.Catalog.Nodes[0].Node
	activate := meta.Command{Kind: meta.CmdActivateNode, ClusterUID: identity.ClusterUID, MetaGroupUID: identity.MetaGroupUID,
		Admin: &meta.AdminContext{ActionID: "genesis-activation-rollback", Principal: "operator", Reason: "test"},
		ActivateNode: &meta.ActivateNodeInput{NodeUID: node.UID, ExpectedRevision: node.Revision,
			Receipt: meta.InitReceipt{NodeUID: node.UID, Revision: node.Revision, Endpoints: node.Endpoints, Binding: node.Binding, BootID: [16]byte{7}, Nonce: [16]byte{8}, Capacity: 1}}}
	failCommit = true
	if _, err := store.ApplyCommand(2, 1, activate); err == nil {
		t.Fatal("激活事务BeforeDBCommit故障未返回")
	}
	failCommit = false
	state, afterFailure, err := store.Query(Query{Kind: QueryControlCatalog})
	if err != nil || state.AppliedIndex != 1 || afterFailure.Catalog == nil || !reflect.DeepEqual(afterFailure.Catalog, beforeCatalog.Catalog) {
		t.Fatalf("激活故障部分推进了当前目录或Meta位置: state=%+v catalog=%+v err=%v", state, afterFailure.Catalog, err)
	}
	_, nodeAfterFailure, err := store.Query(Query{Kind: QueryNode, NodeUID: node.UID})
	if err != nil || !nodeAfterFailure.Found || nodeAfterFailure.Node == nil || *nodeAfterFailure.Node != node {
		t.Fatalf("激活故障改变了NodeRecord: node=%+v err=%v", nodeAfterFailure.Node, err)
	}
	_, receipt, err := store.Query(Query{Kind: QueryAction, ActionID: activate.Admin.ActionID})
	if err != nil || receipt.Found {
		t.Fatalf("激活故障留下首次回执: found=%v err=%v", receipt.Found, err)
	}
	result, err := store.ApplyCommand(2, 1, activate)
	if err != nil || result.Code != meta.CodeApplied {
		t.Fatalf("回滚后以同一index/Action成功重试失败: result=%+v err=%v", result, err)
	}
	_, afterRetry, err := store.Query(Query{Kind: QueryControlCatalog})
	if err != nil || afterRetry.Catalog == nil || afterRetry.Catalog.State.Revision != 2 || afterRetry.Catalog.Nodes[0].Node.State != meta.NodeActive || afterRetry.Catalog.Nodes[0].Attributes.NodeRevision != afterRetry.Catalog.Nodes[0].Node.Revision {
		t.Fatalf("重试未原子推进目录与节点属性: catalog=%+v err=%v", afterRetry.Catalog, err)
	}
}

func TestInitialCatalogQueryRejectsTargetsAndPagination(t *testing.T) {
	for _, query := range []Query{
		{Kind: QueryInitialCatalog, NodeUID: "node-a"},
		{Kind: QueryInitialCatalog, Limit: 1},
		{Kind: QueryInitialCatalog, Cursor: &AssignmentCursor{PartitionUID: "partition-a"}},
	} {
		if err := query.Validate(); err == nil {
			t.Errorf("INITIAL_CATALOG 接受了目标/分页字段: %+v", query)
		}
	}
}

func TestInitialCatalogQueryReturnsDetachedSnapshotAndSurvivesNodeActivation(t *testing.T) {
	identity, genesis, expected := initialCatalogTestCommand(t)
	store, err := OpenFreshState(filepath.Join(t.TempDir(), "initial-catalog.db"), identity, nil)
	if err != nil {
		t.Fatalf("打开状态库失败: %v", err)
	}
	defer store.Close()
	if _, err := store.ApplyCommand(1, 1, genesis); err != nil {
		t.Fatalf("应用带初始目录的 Genesis 失败: %v", err)
	}
	_, first, err := store.Query(Query{Kind: QueryInitialCatalog})
	if err != nil || !first.Found || first.InitialCatalog == nil || !reflect.DeepEqual(*first.InitialCatalog, expected) {
		t.Fatalf("初始目录查询不完整: found=%v catalog=%+v err=%v", first.Found, first.InitialCatalog, err)
	}
	first.InitialCatalog.Members[0].FaultDomain = "tampered"
	cloned := first.Clone()
	cloned.InitialCatalog.Members[0].NodeUID = "tampered"
	if first.InitialCatalog.Members[0].NodeUID != expected.Members[0].NodeUID {
		t.Fatal("ReadValue.Clone 共享了初始目录成员切片")
	}
	_, second, err := store.Query(Query{Kind: QueryInitialCatalog})
	if err != nil || second.InitialCatalog == nil || !reflect.DeepEqual(*second.InitialCatalog, expected) {
		t.Fatalf("修改查询结果污染了持久目录: catalog=%+v err=%v", second.InitialCatalog, err)
	}

	node := meta.NodeRecord{UID: expected.Members[0].NodeUID, Revision: 1,
		Endpoints: meta.EndpointSet{Raft: expected.Members[0].Endpoint},
		Binding:   meta.CertificateBinding{SAN: expected.Members[0].SAN, Fingerprint: expected.Members[0].Fingerprint}, State: meta.NodeJoining}
	activate := meta.Command{Kind: meta.CmdActivateNode, ClusterUID: identity.ClusterUID, MetaGroupUID: identity.MetaGroupUID,
		Admin: &meta.AdminContext{ActionID: "initial-catalog-activate", Principal: "operator", Reason: "test"},
		ActivateNode: &meta.ActivateNodeInput{NodeUID: node.UID, ExpectedRevision: node.Revision,
			Receipt: meta.InitReceipt{NodeUID: node.UID, Revision: node.Revision, Endpoints: node.Endpoints, Binding: node.Binding, BootID: [16]byte{1}, Nonce: [16]byte{2}, Capacity: 1}}}
	if result, err := store.ApplyCommand(2, 1, activate); err != nil || result.Code != meta.CodeApplied {
		t.Fatalf("激活初始节点失败: result=%+v err=%v", result, err)
	}
	_, after, err := store.Query(Query{Kind: QueryInitialCatalog})
	if err != nil || after.InitialCatalog == nil || !reflect.DeepEqual(*after.InitialCatalog, expected) {
		t.Fatalf("节点激活改变了不可变初始目录: catalog=%+v err=%v", after.InitialCatalog, err)
	}
}

func TestInitialCatalogGenesisFailureRollsBackAtomically(t *testing.T) {
	identity, genesis, _ := initialCatalogTestCommand(t)
	fail := true
	store, err := OpenFreshState(filepath.Join(t.TempDir(), "initial-catalog-rollback.db"), identity, func(point Point) error {
		if point == BeforeDBCommit && fail {
			return errors.New("提交前故障")
		}
		return nil
	})
	if err != nil {
		t.Fatalf("打开状态库失败: %v", err)
	}
	defer store.Close()
	if _, err := store.ApplyCommand(1, 1, genesis); err == nil {
		t.Fatal("Genesis BeforeDBCommit 故障未返回错误")
	}
	if err := store.db.View(func(tx *bolt.Tx) error {
		if tx.Bucket(bucketInitialCatalog).Stats().KeyN != 0 {
			return errors.New("Genesis 失败后仍留下初始目录")
		}
		if tx.Bucket(bucketNodes).Stats().KeyN != 0 || tx.Bucket(bucketUsedIDs).Stats().KeyN != 0 {
			return errors.New("Genesis 失败后仍留下节点或永久 ID")
		}
		logical, err := loadLogicalMeta(tx)
		if err != nil || logical != (meta.StateMeta{}) {
			return errors.New("Genesis 失败后逻辑状态未回滚")
		}
		return nil
	}); err != nil {
		t.Fatalf("Genesis 事务非原子: %v", err)
	}
	fail = false
	if _, err := store.ApplyCommand(1, 1, genesis); err != nil {
		t.Fatalf("回滚后重新应用 Genesis 失败: %v", err)
	}
}

func TestInitialCatalogQueryRejectsMissingCorruptOrMismatchedCatalog(t *testing.T) {
	for _, scenario := range []string{"missing", "corrupt", "orphan", "identity-mismatch"} {
		t.Run(scenario, func(t *testing.T) {
			identity, genesis, catalog := initialCatalogTestCommand(t)
			store, err := OpenFreshState(filepath.Join(t.TempDir(), "initial-catalog-corrupt.db"), identity, nil)
			if err != nil {
				t.Fatalf("打开状态库失败: %v", err)
			}
			defer store.Close()
			if _, err := store.ApplyCommand(1, 1, genesis); err != nil {
				t.Fatalf("应用 Genesis 失败: %v", err)
			}
			if err := store.db.Update(func(tx *bolt.Tx) error {
				bucket := tx.Bucket(bucketInitialCatalog)
				switch scenario {
				case "missing":
					return bucket.Delete(initialCatalogKey)
				case "corrupt":
					return bucket.Put(initialCatalogKey, []byte("{"))
				case "orphan":
					logical, err := loadLogicalMeta(tx)
					if err != nil {
						return err
					}
					logical.InitialCatalogPresent = false
					return putStateValue(tx.Bucket(bucketLogicalMeta), stateHeaderKey, logical)
				case "identity-mismatch":
					catalog.Members[0].NodeUID = "other-node"
					digest, err := catalog.Digest()
					if err != nil {
						return err
					}
					if err := putStateValue(bucket, initialCatalogKey, catalog); err != nil {
						return err
					}
					logical, err := loadLogicalMeta(tx)
					if err != nil {
						return err
					}
					logical.BootstrapDigest = digest
					return putStateValue(tx.Bucket(bucketLogicalMeta), stateHeaderKey, logical)
				}
				return nil
			}); err != nil {
				t.Fatalf("注入 %s 状态失败: %v", scenario, err)
			}
			_, value, err := store.Query(Query{Kind: QueryInitialCatalog})
			var fault *Fault
			if !errors.As(err, &fault) || fault.Code != FaultCorrupt || value.Found {
				t.Fatalf("%s 初始目录未作为损坏拒绝: found=%v value=%+v err=%v", scenario, value.Found, value, err)
			}
			_, clusterValue, clusterErr := store.Query(Query{Kind: QueryClusterNodes})
			var clusterFault *Fault
			if !errors.As(clusterErr, &clusterFault) || clusterFault.Code != FaultCorrupt || clusterValue.Found {
				t.Fatalf("%s 损坏未在 CLUSTER_NODES 属性投影中传播: value=%+v err=%v", scenario, clusterValue, clusterErr)
			}
		})
	}
}
