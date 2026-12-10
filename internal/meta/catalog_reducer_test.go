package meta

import (
	"errors"
	"reflect"
	"testing"

	"github.com/dong123444/RivetMQ/internal/queue"
)

func catalogTestView(t *testing.T) (*metaTestView, []NodeAttributes) {
	t.Helper()
	v := metaTestGenesisView(t)
	metaTestNodes(t, v)
	for uid, node := range v.nodes {
		node.State = NodeActive
		v.nodes[uid] = node
	}
	v.voterNodes = []NodeUID{"node-a", "node-b"}
	attrs := []NodeAttributes{
		{NodeUID: "node-a", NodeRevision: 1, Roles: NodeRoleController | NodeRoleData, FaultDomain: "rack-a"},
		{NodeUID: "node-b", NodeRevision: 1, Roles: NodeRoleController, FaultDomain: "rack-b"},
		{NodeUID: "node-c", NodeRevision: 1, Roles: NodeRoleData},
	}
	return v, attrs
}

func catalogTestCommand(v *metaTestView, id ActionID, attrs []NodeAttributes) Command {
	return Command{Kind: CmdEnableControlCatalog, ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Admin: metaTestAdmin(string(id)), EnableControlCatalog: &EnableControlCatalogInput{Attributes: append([]NodeAttributes(nil), attrs...)}}
}

func TestCatalogEnable(t *testing.T) {
	tests := []struct {
		name    string
		prepare func(*metaTestView, []NodeAttributes) []NodeAttributes
		want    ResultCode
	}{
		{"complete manifest", func(_ *metaTestView, attrs []NodeAttributes) []NodeAttributes { return attrs }, CodeApplied},
		{"node set mismatch", func(_ *metaTestView, attrs []NodeAttributes) []NodeAttributes { return attrs[:2] }, CodeConflict},
		{"node revision stale", func(_ *metaTestView, attrs []NodeAttributes) []NodeAttributes { attrs[0].NodeRevision++; return attrs }, CodeStaleFence},
		{"non-voter claims controller", func(_ *metaTestView, attrs []NodeAttributes) []NodeAttributes {
			attrs[2].Roles |= NodeRoleController
			return attrs
		}, CodeConflict},
		{"voter lacks controller", func(_ *metaTestView, attrs []NodeAttributes) []NodeAttributes {
			attrs[0].Roles = NodeRoleData
			return attrs
		}, CodeConflict},
		{"not active", func(v *metaTestView, attrs []NodeAttributes) []NodeAttributes {
			n := v.nodes["node-c"]
			n.State = NodeJoining
			v.nodes[n.UID] = n
			return attrs
		}, CodeInvalidState},
		{"feature CAS stale", func(_ *metaTestView, attrs []NodeAttributes) []NodeAttributes { return attrs }, CodeStaleFence},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			v, attrs := catalogTestView(t)
			attrs = tt.prepare(v, attrs)
			cmd := catalogTestCommand(v, ActionID("catalog-"+tt.name), attrs)
			if tt.name == "feature CAS stale" {
				cmd.EnableControlCatalog.ExpectedFeatureRevision = 1
			}
			result := metaTestReduceApply(t, v, cmd)
			if result.Code != tt.want {
				t.Fatalf("result=%s want=%s", result.Code, tt.want)
			}
			if tt.want == CodeApplied {
				feature, ok := v.CatalogFeature()
				if !ok || feature.Revision != 1 || feature.EnableActionID != cmd.Admin.ActionID {
					t.Fatalf("feature 未原子建立: %#v %t", feature, ok)
				}
				audit, ok := v.Audit(result.AuditSequence)
				if !ok || audit.AfterCatalog == nil || audit.AfterCatalog.NodeCount != 3 || audit.AfterCatalog.AttributesHash != feature.AttributesHash {
					t.Fatalf("目录审计摘要不匹配: %#v", audit)
				}
				if _, ok := v.CatalogAttributes("node-c"); !ok {
					t.Fatal("目录属性未保存")
				}
			} else if v.catalogFeature != nil || len(v.catalogAttributes) != 0 {
				t.Fatal("拒绝结果留下了目录记录")
			}
		})
	}
}

func TestCatalogReplayAndConflict(t *testing.T) {
	v, attrs := catalogTestView(t)
	cmd := catalogTestCommand(v, "catalog-replay", attrs)
	first := metaTestReduceApply(t, v, cmd)
	firstReceipt := v.actions[cmd.Admin.ActionID]
	firstAudit := v.audits[first.AuditSequence]
	replayed := metaTestReduceApply(t, v, cmd.Clone())
	if replayed.Code != CodeAlreadyApplied || v.actions[cmd.Admin.ActionID] != firstReceipt || !reflect.DeepEqual(v.audits[first.AuditSequence], firstAudit) {
		t.Fatal("相同 ActionID 同指纹未返回原首次结果投影")
	}
	conflict := cmd.Clone()
	conflict.EnableControlCatalog.Attributes[0].FaultDomain = "changed"
	conflicted := metaTestReduceApply(t, v, conflict)
	if conflicted.Code != CodeConflict || v.actions[cmd.Admin.ActionID] != firstReceipt || v.catalogFeature.AttributesHash != firstAudit.AfterCatalog.AttributesHash {
		t.Fatal("冲突重放覆盖了首次回执或目录")
	}
	if v.audits[conflicted.AuditSequence].ActionConflict == nil {
		t.Fatal("冲突重放未保留冲突审计")
	}

	missingView := &catalogReadView{ReadView: v}
	if _, _, err := Reduce(missingView, cmd, metaTestContext(v, v.meta.AppliedPosition.Index+1)); err == nil {
		t.Fatal("新目录命令缺少 CatalogView 时应 fail closed")
	}
}

func TestCatalogEnableReplayAfterEnrollment(t *testing.T) {
	v, attrs := catalogTestView(t)
	enable := catalogTestCommand(v, "catalog-replay-after-enrollment", attrs)
	if got := metaTestReduceApply(t, v, enable); got.Code != CodeApplied {
		t.Fatal(got.Code)
	}
	bootstrap, _ := v.CatalogBootstrap()
	if got := metaTestReduceApply(t, v, enrollmentTestCommand(v, "enroll-before-enable-replay", "node-new")); got.Code != CodeApplied {
		t.Fatal(got.Code)
	}
	first := v.actions[enable.Admin.ActionID]
	if got := metaTestReduceApply(t, v, enable.Clone()); got.Code != CodeAlreadyApplied {
		t.Fatalf("登记后启用 action 重放失败: %s", got.Code)
	}
	after, ok := v.CatalogBootstrap()
	if !ok || !reflect.DeepEqual(after, bootstrap) || v.actions[enable.Admin.ActionID] != first {
		t.Fatal("登记不应改写 bootstrap 快照或首次启用回执")
	}
}

func TestCatalogFeatureRevisionPriority(t *testing.T) {
	v, attrs := catalogTestView(t)
	first := catalogTestCommand(v, "catalog-first", attrs)
	if got := metaTestReduceApply(t, v, first); got.Code != CodeApplied {
		t.Fatalf("首次启用失败: %s", got.Code)
	}
	second := catalogTestCommand(v, "catalog-second", attrs)
	second.EnableControlCatalog.ExpectedFeatureRevision = 1
	if got := metaTestReduceApply(t, v, second); got.Code != CodeInvalidState {
		t.Fatalf("当前版本匹配但目录已启用时应为 INVALID_STATE，得到 %s", got.Code)
	}
}

func TestCatalogLegacyRejectsDamagedDirectoryView(t *testing.T) {
	for _, test := range []struct {
		name    string
		corrupt func(*metaTestView)
	}{
		{"broken audit receipt link", func(v *metaTestView) {
			f := *v.catalogFeature
			r := v.actions[f.EnableActionID]
			a := v.audits[r.AuditSequence]
			a.Fingerprint[0] ^= 1
			v.audits[r.AuditSequence] = a
		}},
		{"non-active node", func(v *metaTestView) {
			n := v.nodes["node-a"]
			n.State = NodeJoining
			v.nodes[n.UID] = n
		}},
		{"voter lacks controller role", func(v *metaTestView) {
			a := v.catalogAttributes["node-a"]
			a.Roles &^= NodeRoleController
			v.catalogAttributes[a.NodeUID] = a
		}},
		{"voter has no node", func(v *metaTestView) { v.voterNodes = []NodeUID{"node-missing"} }},
	} {
		t.Run(test.name, func(t *testing.T) {
			v, attrs := catalogTestView(t)
			if got := metaTestReduceApply(t, v, catalogTestCommand(v, "catalog-integrity", attrs)); got.Code != CodeApplied {
				t.Fatalf("目录启用失败: %s", got.Code)
			}
			test.corrupt(v)
			legacy := Command{Kind: CmdUpdateNodeEndpoints, ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Admin: metaTestAdmin("legacy-integrity-probe"), UpdateNodeEndpoints: &UpdateNodeEndpointsInput{NodeUID: "node-c", ExpectedRevision: 1, Endpoints: v.nodes["node-c"].Endpoints, Binding: v.nodes["node-c"].Binding}}
			_, _, err := Reduce(v, legacy, metaTestContext(v, v.meta.AppliedPosition.Index+1))
			if !errors.Is(err, ErrInvalidView) {
				t.Fatalf("损坏目录视图应返回 ErrInvalidView，得到 %v", err)
			}
		})
	}
	t.Run("nonzero feature while absent", func(t *testing.T) {
		v, _ := catalogTestView(t)
		legacy := Command{Kind: CmdUpdateNodeEndpoints, ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Admin: metaTestAdmin("legacy-fake-feature"), UpdateNodeEndpoints: &UpdateNodeEndpointsInput{NodeUID: "node-c", ExpectedRevision: 1, Endpoints: v.nodes["node-c"].Endpoints, Binding: v.nodes["node-c"].Binding}}
		fake := catalogOverrideView{metaTestView: v, feature: CatalogFeature{Revision: 1}}
		_, _, err := Reduce(fake, legacy, metaTestContext(v, v.meta.AppliedPosition.Index+1))
		if !errors.Is(err, ErrInvalidView) {
			t.Fatalf("缺失状态中的非零 feature 应失败关闭，得到 %v", err)
		}
	})
}

type catalogReadView struct{ ReadView }

type catalogOverrideView struct {
	*metaTestView
	feature CatalogFeature
	found   bool
}

func (v catalogOverrideView) CatalogFeature() (CatalogFeature, bool) { return v.feature, v.found }

type catalogReadinessView struct{ *metaTestView }

func (catalogReadinessView) Creation(queue.QueueUID) (CreationRecord, bool) {
	return CreationRecord{}, false
}
func (catalogReadinessView) CreationAttempt(queue.QueueUID, AttemptID) (CreationRecord, bool) {
	return CreationRecord{}, false
}
func (catalogReadinessView) Readiness(AttemptID, queue.PartitionUID, uint64) (ReplicaReadiness, bool) {
	return ReplicaReadiness{}, false
}

func TestCatalogLegacyWrites(t *testing.T) {
	v, attrs := catalogTestView(t)
	legacy := Command{Kind: CmdUpdateNodeEndpoints, ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Admin: metaTestAdmin("legacy-before-catalog"), UpdateNodeEndpoints: &UpdateNodeEndpointsInput{NodeUID: "node-c", ExpectedRevision: 1, Endpoints: EndpointSet{Raft: "127.0.0.1:9999"}, Binding: v.nodes["node-c"].Binding}}
	if got := metaTestReduceApply(t, v, legacy); got.Code != CodeApplied {
		t.Fatalf("预启用旧写失败: %s", got.Code)
	}
	attrs[2].NodeRevision = 2
	enable := catalogTestCommand(v, "catalog-with-old-receipt", attrs)
	if got := metaTestReduceApply(t, v, enable); got.Code != CodeApplied {
		t.Fatalf("目录启用失败: %s", got.Code)
	}
	before := v.nodes["node-c"]
	if got := metaTestReduceApply(t, v, legacy); got.Code != CodeAlreadyApplied {
		t.Fatalf("既有旧写幂等重放被目录门禁拦截: %s", got.Code)
	}
	newWrite := legacy.Clone()
	newWrite.Admin = metaTestAdmin("legacy-after-catalog")
	newWrite.UpdateNodeEndpoints.Endpoints.Raft = "127.0.0.1:9998"
	if got := metaTestReduceApply(t, v, newWrite); got.Code != CodeStaleFence {
		t.Fatalf("旧revision端点写应先被CAS拒绝: %s", got.Code)
	}
	if !reflect.DeepEqual(v.nodes["node-c"], before) {
		t.Fatal("stale CAS拒绝修改了NodeRecord")
	}
	newWrite.Admin = metaTestAdmin("catalog-endpoint-after")
	newWrite.UpdateNodeEndpoints.ExpectedRevision = before.Revision
	if got := metaTestReduceApply(t, v, newWrite); got.Code != CodeApplied {
		t.Fatalf("目录启用后按当前revision更新端点失败: %s", got.Code)
	}
	newNode := NodeRecord{UID: "node-d", Revision: 1, Endpoints: EndpointSet{Raft: "127.0.0.1:9199"}, Binding: CertificateBinding{SAN: "node-d", Fingerprint: [32]byte{9}}, State: NodeJoining}
	register := Command{Kind: CmdRegisterNode, ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Admin: metaTestAdmin("register-after-catalog"), RegisterNode: &RegisterNodeInput{Node: newNode}}
	if got := metaTestReduceApply(t, v, register); got.Code != CodeInvalidState {
		t.Fatalf("启用后 REGISTER_NODE 未拒绝: %s", got.Code)
	}
	if _, exists := v.Node(newNode.UID); exists {
		t.Fatal("拒绝 REGISTER_NODE 写入了新 NodeRecord")
	}

	activate := Command{Kind: CmdActivateNode, ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Admin: metaTestAdmin("activate-after-catalog"), ActivateNode: &ActivateNodeInput{NodeUID: "node-c", ExpectedRevision: before.Revision, Receipt: InitReceipt{NodeUID: "node-c", Revision: before.Revision, Endpoints: before.Endpoints, Binding: before.Binding, BootID: [16]byte{1}, Nonce: [16]byte{2}, Capacity: 1}}}
	ctx := metaTestContext(v, v.meta.AppliedPosition.Index+1)
	batch, got, err := Reduce(catalogReadinessView{v}, activate, ctx)
	if err != nil {
		t.Fatalf("Reduce ACTIVATE_NODE: %v", err)
	}
	if err := v.apply(batch); err != nil {
		t.Fatalf("apply ACTIVATE_NODE: %v", err)
	}
	if got.Code != CodeStaleFence {
		t.Fatalf("旧revision ACTIVATE_NODE 应由CAS拒绝: %s", got.Code)
	}
}
