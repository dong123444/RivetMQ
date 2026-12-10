package raftplane

import (
	"testing"

	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metaraft"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/queue"
)

func TestControlMetaQueryAllowsClusterNodesAndPagedWorkflows(t *testing.T) {
	header := securityHeader()
	if err := header.Validate(); err != nil {
		t.Fatalf("测试应使用完整有效的 META header: %v", err)
	}
	for _, query := range []metastore.Query{
		{Kind: metastore.QueryClusterNodes},
		{Kind: metastore.QueryEnforcement, ActionID: "enforcement-action", Limit: 32},
		{Kind: metastore.QueryPolicyRollout, ActionID: "rollout-action", Limit: 32},
	} {
		request := ControlRequest{Kind: ControlMetaQuery, Nonce: header.Nonce, Query: &query}
		if err := validateControlRequest(request, header); err != nil {
			t.Errorf("允许的固定 META_QUERY %q 应接受: %v", query.Kind, err)
		}
	}
}

func TestControlMetaQueryRejectsSecurityObjectsAndUnpagedWorkflow(t *testing.T) {
	header := securityHeader()
	if err := header.Validate(); err != nil {
		t.Fatalf("测试应使用完整有效的 META header: %v", err)
	}
	for _, query := range []metastore.Query{
		{Kind: metastore.QueryKind("NODE_BOOTSTRAP"), NodeUID: "node-a"},
		{Kind: metastore.QueryKind("NODE_INIT"), NodeUID: "node-a"},
		{Kind: metastore.QueryKind("NODE_SESSION"), NodeUID: "node-a"},
		{Kind: metastore.QueryAuthSnapshot, Authority: &metastore.AuthorityQuery{Instance: metastoreServiceInstance(), PublicKey: [32]byte{1}}},
		{Kind: metastore.QueryCredential, KeyID: "0123456789abcdef0123456789abcdef"},
		{Kind: metastore.QueryRole, RoleID: "role-a"},
		{Kind: metastore.QueryService, Instance: metastoreServiceInstance(), ManagementClaim: securityClaim(header, [32]byte{1})},
		{Kind: metastore.QueryPendingEnforcements},
		{Kind: metastore.QueryPendingPolicyRollouts},
	} {
		request := ControlRequest{Kind: ControlMetaQuery, Nonce: header.Nonce, Query: &query}
		if err := validateControlRequest(request, header); err == nil {
			t.Errorf("安全对象或待处理全量查询 %q 不应开放给 META_QUERY", query.Kind)
		}
	}
	for _, kind := range []metastore.QueryKind{metastore.QueryEnforcement, metastore.QueryPolicyRollout} {
		query := metastore.Query{Kind: kind, ActionID: "workflow-action"}
		request := ControlRequest{Kind: ControlMetaQuery, Nonce: header.Nonce, Query: &query}
		if err := validateControlRequest(request, header); err == nil {
			t.Errorf("Limit=0 的全量 workflow 查询 %q 不应通过远程 META_QUERY", kind)
		}
	}
}

func metastoreServiceInstance() meta.ServiceInstanceID {
	return meta.ServiceInstanceID{NodeUID: "node-a", BootID: [16]byte{1}}
}

func TestControlMetaQueryBindsManagementOriginToTransportAndResponse(t *testing.T) {
	h := securityHeader()
	claim := meta.ServiceClaim{ClusterUID: meta.ClusterUID(h.Scope.ClusterUID), MetaGroupUID: meta.MetaGroupUID(h.Scope.MetaGroupUID), Instance: meta.ServiceInstanceID{NodeUID: meta.NodeUID(h.FromNode), ServiceEpoch: 1, BootID: h.BootID}, PublicKey: [32]byte{1}, ActionID: "read-origin", Position: queue.Position{Index: 1}}
	q := metastore.Query{Kind: metastore.QueryMeta, ManagementClaim: claim}
	req := ControlRequest{Kind: ControlMetaQuery, Nonce: h.Nonce, Query: &q}
	if e := validateControlRequest(req, h); e != nil {
		t.Fatal(e)
	}
	response := ControlResponse{Nonce: h.Nonce, BootID: [16]byte{7}, Proof: &metaraft.ReadProof{ManagementClaim: claim}}
	if e := validateControlResponse(req, response); e != nil {
		t.Fatal(e)
	}
	for _, change := range []func(*meta.ServiceClaim){func(c *meta.ServiceClaim) { c.ClusterUID = "foreign" }, func(c *meta.ServiceClaim) { c.MetaGroupUID = "foreign" }, func(c *meta.ServiceClaim) { c.Instance.NodeUID = "foreign" }, func(c *meta.ServiceClaim) { c.Instance.BootID[0] ^= 1 }} {
		c := claim
		change(&c)
		q.ManagementClaim = c
		if e := validateControlRequest(req, h); e == nil {
			t.Fatal("传输身份未绑定来源", c)
		}
	}
	q.ManagementClaim = claim
	for _, c := range []meta.ServiceClaim{{}, func() meta.ServiceClaim { c := claim; c.ActionID = "replaced"; return c }()} {
		response.Proof.ManagementClaim = c
		if e := validateControlResponse(req, response); e == nil {
			t.Fatal("响应来源缺失/替换未拒绝")
		}
	}
}

func TestControlMetaQueryRejectsValidInternalDataPlan(t *testing.T) {
	header := securityHeader()
	query := metastore.Query{Kind: metastore.QueryServiceDataPlan, Instance: meta.ServiceInstanceID{NodeUID: "node-a", ServiceEpoch: 1, BootID: [16]byte{1}}}
	if err := query.Validate(); err != nil {
		t.Fatal("反例必须先是合法内部查询", err)
	}
	if err := validateControlRequest(ControlRequest{Kind: ControlMetaQuery, Nonce: header.Nonce, Query: &query}, header); err == nil {
		t.Fatal("内部DATA规划被加入通用网络Meta查询")
	}
}
