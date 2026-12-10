package meta

import (
	"bytes"
	"testing"
)

func TestCatalogTypes(t *testing.T) {
	attrs := []NodeAttributes{
		{NodeUID: "node-a", NodeRevision: 1, Roles: NodeRoleController | NodeRoleData},
		{NodeUID: "node-b", NodeRevision: 3, Roles: NodeRoleData, FaultDomain: "rack-1"},
	}
	if err := (EnableControlCatalogInput{ExpectedFeatureRevision: 0, Attributes: attrs}).Validate(); err != nil {
		t.Fatalf("有效的有序目录清单被拒绝: %v", err)
	}
	if _, err := CatalogAttributesDigest(attrs); err != nil {
		t.Fatalf("有效属性摘要失败: %v", err)
	}

	invalid := []struct {
		name  string
		attrs []NodeAttributes
	}{
		{"empty", nil},
		{"unsorted", []NodeAttributes{attrs[1], attrs[0]}},
		{"duplicate", []NodeAttributes{attrs[0], attrs[0]}},
		{"zero role", []NodeAttributes{{NodeUID: "node-a", NodeRevision: 1}}},
		{"unknown role", []NodeAttributes{{NodeUID: "node-a", NodeRevision: 1, Roles: 4}}},
		{"zero revision", []NodeAttributes{{NodeUID: "node-a", Roles: NodeRoleData}}},
		{"bad fault domain", []NodeAttributes{{NodeUID: "node-a", NodeRevision: 1, Roles: NodeRoleData, FaultDomain: " rack"}}},
	}
	for _, tt := range invalid {
		t.Run(tt.name, func(t *testing.T) {
			if err := (EnableControlCatalogInput{Attributes: tt.attrs}).Validate(); err == nil {
				t.Fatal("非法目录输入未被拒绝")
			}
		})
	}

	base, err := CatalogAttributesDigest(attrs)
	if err != nil {
		t.Fatal(err)
	}
	changed := append([]NodeAttributes(nil), attrs...)
	changed[1].FaultDomain = "rack-2"
	other, err := CatalogAttributesDigest(changed)
	if err != nil {
		t.Fatal(err)
	}
	if base == other {
		t.Fatal("FaultDomain 改变未影响目录摘要")
	}
	ordered, err := CatalogAttributesDigest([]NodeAttributes{attrs[1], attrs[0]})
	if err == nil && bytes.Equal(base[:], ordered[:]) {
		t.Fatal("摘要不能忽略清单顺序")
	}

	input := EnableControlCatalogInput{Attributes: attrs}
	clone := input.Clone()
	clone.Attributes[0].FaultDomain = "changed"
	if input.Attributes[0].FaultDomain != "" {
		t.Fatal("目录输入 Clone 泄漏修改")
	}
}

func testInitialCatalog() InitialCatalog {
	return InitialCatalog{ClusterUID: "cluster-a", MetaGroupUID: "meta-a", Members: []InitialCatalogMember{
		{NodeUID: "node-a", ReplicaID: 11, Endpoint: "node-a.example:9101", SAN: "node-a.example", Fingerprint: [32]byte{1}, FaultDomain: "zone-a", Roles: NodeRoleController | NodeRoleData},
		{NodeUID: "node-b", ReplicaID: 12, Endpoint: "node-b.example:9102", SAN: "node-b.example", Fingerprint: [32]byte{2}, FaultDomain: "zone-b", Roles: NodeRoleController | NodeRoleData},
		{NodeUID: "node-c", ReplicaID: 13, Endpoint: "node-c.example:9103", SAN: "node-c.example", Fingerprint: [32]byte{3}, FaultDomain: "zone-c", Roles: NodeRoleController | NodeRoleData},
	}}
}

func TestInitialCatalogValidationDigestAndClone(t *testing.T) {
	catalog := testInitialCatalog()
	if err := catalog.Validate(); err != nil {
		t.Fatalf("valid initial catalog: %v", err)
	}
	digest, err := catalog.Digest()
	if err != nil {
		t.Fatal(err)
	}
	if digest == ([32]byte{}) {
		t.Fatal("InitialCatalog digest is zero")
	}
	changed := catalog.Clone()
	changed.Members[1].Roles = NodeRoleData
	if _, err := changed.Digest(); err == nil {
		t.Fatal("non-initial role accepted by digest")
	}
	clone := catalog.Clone()
	clone.Members[0].FaultDomain = "changed"
	if catalog.Members[0].FaultDomain == clone.Members[0].FaultDomain {
		t.Fatal("InitialCatalog Clone shares Members")
	}
	bad := catalog.Clone()
	bad.Members[1].Endpoint = bad.Members[0].Endpoint
	if err := bad.Validate(); err == nil {
		t.Fatal("duplicate Raft endpoint accepted")
	}
	bad = catalog.Clone()
	bad.Members[0].SAN = "different.example"
	if err := bad.Validate(); err == nil {
		t.Fatal("SAN not bound to endpoint host accepted")
	}
	bad = catalog.Clone()
	bad.Members[0].Roles = NodeRoleData
	if err := bad.Validate(); err == nil {
		t.Fatal("non-initial role accepted")
	}
	one := InitialCatalog{ClusterUID: "cluster-a", MetaGroupUID: "meta-a", DevelopmentSingleNode: true, Members: []InitialCatalogMember{{NodeUID: "solo", ReplicaID: 1, Endpoint: "solo.example:9201", SAN: "solo.example", Fingerprint: [32]byte{9}, FaultDomain: "dev", Roles: NodeRoleController | NodeRoleData}}}
	if err := one.Validate(); err != nil {
		t.Fatalf("valid RF1 dev catalog: %v", err)
	}
}

func TestGenesisInitialCatalogScopeAndDigest(t *testing.T) {
	catalog := testInitialCatalog()
	digest, err := catalog.Digest()
	if err != nil {
		t.Fatal(err)
	}
	cmd := Command{Kind: CmdGenesis, ClusterUID: catalog.ClusterUID, MetaGroupUID: catalog.MetaGroupUID, Genesis: &GenesisInput{FormatVersion: 1, BootstrapDigest: digest, InitialCatalog: &catalog}}
	if err := cmd.Validate(); err != nil {
		t.Fatalf("valid Genesis catalog: %v", err)
	}
	cmd.ClusterUID = "elsewhere"
	if err := cmd.Validate(); err == nil {
		t.Fatal("mismatched Genesis scope accepted")
	}
}

func TestCatalogCurrentDigestCoversCurrentNodeContent(t *testing.T) {
	nodes := []CatalogNode{
		{Node: NodeRecord{UID: "node-a", Revision: 1, Endpoints: EndpointSet{Client: "127.0.0.1:9101", Admin: "127.0.0.1:9102", Raft: "127.0.0.1:9103"}, Binding: CertificateBinding{SAN: "node-a.example", Fingerprint: [32]byte{1}}, State: NodeActive}, Attributes: NodeAttributes{NodeUID: "node-a", NodeRevision: 1, Roles: NodeRoleController | NodeRoleData}},
		{Node: NodeRecord{UID: "node-b", Revision: 1, Endpoints: EndpointSet{Client: "127.0.0.1:9201", Admin: "127.0.0.1:9202", Raft: "127.0.0.1:9203"}, Binding: CertificateBinding{SAN: "node-b.example", Fingerprint: [32]byte{2}}, State: NodeActive}, Attributes: NodeAttributes{NodeUID: "node-b", NodeRevision: 1, Roles: NodeRoleData, FaultDomain: "zone-a"}},
	}
	base, err := CatalogCurrentDigest(nodes)
	if err != nil {
		t.Fatal(err)
	}
	mutations := []func([]CatalogNode){
		func(v []CatalogNode) { v[0].Node.Endpoints.Client = "127.0.0.1:9301" },
		func(v []CatalogNode) { v[0].Node.Binding.Fingerprint[0]++ },
		func(v []CatalogNode) { v[0].Node.State = NodeCordoned },
		func(v []CatalogNode) { v[1].Attributes.Roles = NodeRoleController | NodeRoleData },
		func(v []CatalogNode) { v[1].Attributes.FaultDomain = "zone-b" },
	}
	for i, mutate := range mutations {
		changed := append([]CatalogNode(nil), nodes...)
		mutate(changed)
		got, err := CatalogCurrentDigest(changed)
		if err != nil || got == base {
			t.Fatalf("第 %d 种目录字段变化未影响摘要: %v", i, err)
		}
	}
	if _, err := CatalogCurrentDigest([]CatalogNode{nodes[1], nodes[0]}); err == nil {
		t.Fatal("乱序目录必须拒绝计算摘要")
	}
	if _, err := CatalogCurrentDigest([]CatalogNode{nodes[0], nodes[0]}); err == nil {
		t.Fatal("重复 NodeUID 必须拒绝计算摘要")
	}
}
