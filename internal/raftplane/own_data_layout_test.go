package raftplane

import (
	"testing"

	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metaraft"
	"github.com/dong123444/RivetMQ/internal/metastore"
)

func TestOwnReplicaReplacementUsesSignedFixedAction(t *testing.T) {
	request, _ := sessionFixture(ControlRegisterService)
	claim := request.Control.Registration.Claim
	q := metastore.Query{Kind: metastore.QueryOwnReplicaReplacement, ActionID: "replace-C-with-D", Authority: &metastore.AuthorityQuery{Claim: claim, Use: meta.AuthorityManagement, Instance: claim.Instance, PublicKey: claim.PublicKey}}
	request.Control = ControlRequest{Kind: ControlOwnDataLayout, Nonce: request.Bootstrap.Nonce, Query: &q}
	signSessionReadFixture(&request)
	if err := request.Validate(); err != nil {
		t.Fatal("受限固定原动作未接入Session", err)
	}
	ordinary := request.Control
	ordinary.Kind = ControlMetaQuery
	if err := validateControlRequest(ordinary, securityHeader()); err == nil {
		t.Fatal("自身替换进入一般Meta白名单")
	}
	q.QueueUID = "other"
	if request.Validate() == nil {
		t.Fatal("自身替换混入队列目标")
	}
}

func TestOwnDataLayoutSessionHasFixedCurrentScope(t *testing.T) {
	header := securityHeader()
	header.MetaBootstrapDigest = [32]byte{1}
	base, _ := sessionFixture(ControlRegisterService)
	claim := securityClaim(header, base.Control.Registration.PublicKey)
	query := metastore.Query{Kind: "OWN_DATA_ASSIGNMENTS", Limit: 1, Authority: &metastore.AuthorityQuery{Claim: claim, Use: meta.AuthorityManagement, Instance: claim.Instance, PublicKey: claim.PublicKey}}
	request := SessionRequest{Bootstrap: BootstrapRequest{ClusterUID: header.Scope.ClusterUID, MetaGroupUID: header.Scope.MetaGroupUID, FromNodeUID: header.FromNode, ToNodeUID: header.ToNode, ControllerReplicaID: header.To, FromBootID: header.BootID, Nonce: header.Nonce, MetaBootstrapDigest: header.MetaBootstrapDigest}, Control: ControlRequest{Kind: "OWN_DATA_LAYOUT", Nonce: header.Nonce, Query: &query}}
	signSessionReadFixture(&request)
	if err := request.Validate(); err != nil {
		t.Fatal("受限会话缺少自身布局读取", err)
	}
	for _, mutate := range []func(*SessionRequest){
		func(r *SessionRequest) { r.Control.Query.Kind = metastore.QueryClusterNodes },
		func(r *SessionRequest) {
			r.Control.Query.Authority.Claim.Instance.NodeUID = "foreign"
			r.Control.Query.Authority.Instance = r.Control.Query.Authority.Claim.Instance
		},
		func(r *SessionRequest) { r.Control.Query.Authority.Use = meta.AuthorityData },
		func(r *SessionRequest) { r.Control.Query.Limit = 33 },
		func(r *SessionRequest) { r.Control.Query.ManagementClaim = claim },
		func(r *SessionRequest) { r.Control.Authority = &AuthorityRequest{} },
	} {
		copyRequest := request
		copyQuery := query.Clone()
		copyRequest.Control.Query = &copyQuery
		mutate(&copyRequest)
		if err := copyRequest.Validate(); err == nil {
			t.Fatal("自身布局通道接受跨主体/用途/通用查询或混合字段")
		}
	}
	if err := validateControlRequest(request.Control, header); err == nil {
		t.Fatal("自身布局通道意外进入普通Meta Control")
	}
	ordinary := request.Control
	ordinary.Kind = ControlMetaQuery
	if err := validateControlRequest(ordinary, header); err == nil {
		t.Fatal("自身布局查询意外进入通用META_QUERY白名单")
	}
}

func TestOwnDataPolicySessionAndHistory(t *testing.T) {
	request, _ := sessionFixture(ControlRegisterService)
	claim := request.Control.Registration.Claim
	q := metastore.Query{Kind: metastore.QueryOwnDataPolicy, Authority: &metastore.AuthorityQuery{Claim: claim, Use: meta.AuthorityManagement, Instance: claim.Instance, PublicKey: claim.PublicKey}}
	request.Control = ControlRequest{Kind: ControlOwnDataLayout, Nonce: request.Bootstrap.Nonce, Query: &q}
	signSessionReadFixture(&request)
	if err := request.Validate(); err != nil {
		t.Fatal(err)
	}
	q.QueueUID = "foreign"
	if request.Validate() == nil {
		t.Fatal("自身策略允许任意队列目标")
	}
	request, response := serviceActionFixture(ControlRecordPolicyObservation)
	if err := request.Validate(); err != nil {
		t.Fatal(err)
	}
	if err := validateSessionResponse(request, response); err != nil {
		t.Fatal(err)
	}
	response.Control.Proof.Value.Action.FirstResult.QueueUID = "foreign"
	if validateSessionResponse(request, response) == nil {
		t.Fatal("历史策略确认丢失原队列绑定")
	}
	request, _ = sessionFixture(ControlRecordPolicyObservation)
	if err := request.Validate(); err != nil {
		t.Fatal("策略写未绑定当前Boot和派生nonce", err)
	}
	request.Bootstrap.FromBootID[0]++
	if request.Validate() == nil {
		t.Fatal("当前策略提交接受旧Boot信封")
	}
}

func TestServiceDiscoverySessionScope(t *testing.T) {
	request, _ := sessionFixture(ControlRegisterService)
	claim := request.Control.Registration.Claim
	q := metastore.Query{Kind: "SERVICE_DIRECTORY", ManagementClaim: claim}
	request.Control = ControlRequest{Kind: "SERVICE_DISCOVERY", Nonce: request.Bootstrap.Nonce, Query: &q}
	signSessionReadFixture(&request)
	if err := request.Validate(); err != nil {
		t.Fatal("缺少受控管理发现", err)
	}
	for _, mutate := range []func(*metastore.Query){
		func(q *metastore.Query) { q.Kind = metastore.QueryClusterNodes },
		func(q *metastore.Query) { q.ManagementClaim = meta.ServiceClaim{} },
		func(q *metastore.Query) { q.ManagementClaim.Instance.BootID[0]++ },
		func(q *metastore.Query) { q.Kind = metastore.QueryCredential; q.KeyID = "key" },
	} {
		copy := request
		query := q.Clone()
		copy.Control.Query = &query
		mutate(&query)
		if copy.Validate() == nil {
			t.Fatal("受控发现扩大查询或来源范围")
		}
	}
}

func TestServiceDiscoveryResponseScope(t *testing.T) {
	request, _ := sessionFixture(ControlRegisterService)
	claim := request.Control.Registration.Claim
	q := metastore.Query{Kind: metastore.QueryServiceDirectory, ManagementClaim: claim}
	request.Control = ControlRequest{Kind: ControlServiceDiscovery, Nonce: request.Bootstrap.Nonce, Query: &q}
	signSessionReadFixture(&request)
	_, bootstrap := bootstrapFixture()
	p := bootstrap.Proof
	node := bootstrap.Proof.Value.BootstrapNode.Node
	node.State = meta.NodeActive
	attribute := bootstrap.Proof.Value.BootstrapNode.Attributes
	p.ManagementClaim = claim
	p.Value = metastore.ReadValue{Found: true, Meta: p.Value.Meta, Nodes: []meta.NodeRecord{node}, NodeAttributes: []meta.NodeDirectoryAttributes{attribute}}
	response := SessionResponse{Bootstrap: request.Bootstrap, Control: ControlResponse{Nonce: request.Control.Nonce, BootID: [16]byte{8}, Proof: p}}
	if err := validateSessionResponse(request, response); err != nil {
		t.Fatal("完整目录正例无效", err)
	}
	for _, mutate := range []func(*metaraft.ReadProof){
		func(p *metaraft.ReadProof) { p.ManagementClaim.ActionID = "other" },
		func(p *metaraft.ReadProof) { p.Value.AuthSnapshot = &metastore.AuthSnapshot{} },
		func(p *metaraft.ReadProof) { p.Value.NodeAttributes = nil },
		func(p *metaraft.ReadProof) { p.Value.Nodes[0].State = meta.NodeRemoved },
	} {
		copy := *p
		copy.Value = p.Value.Clone()
		mutate(&copy)
		bad := response
		bad.Control.Proof = &copy
		if validateSessionResponse(request, bad) == nil {
			t.Fatal("发现来源或载荷篡改未拒绝")
		}
	}
	header := securityHeader()
	header.MetaBootstrapDigest = [32]byte{1}
	ordinary := request.Control
	ordinary.Kind = ControlMetaQuery
	if validateControlRequest(ordinary, header) == nil {
		t.Fatal("新发现进入普通META_QUERY")
	}
}
