package meta

import (
	"strings"
	"testing"

	"github.com/dong123444/RivetMQ/internal/queue"
)

func metaValidBinding() CertificateBinding {
	var fp [32]byte
	fp[0] = 1
	return CertificateBinding{SAN: "node.example", Fingerprint: fp}
}

func metaValidNode() NodeRecord {
	return NodeRecord{
		UID:       "node-1",
		Revision:  1,
		Endpoints: EndpointSet{Client: "127.0.0.1:9000", Admin: "admin.example:9001", Raft: "[::1]:9002"},
		Binding:   metaValidBinding(),
		State:     NodeJoining,
	}
}

func metaValidInitializedState() StateMeta {
	return StateMeta{
		FormatVersion:   1,
		ClusterUID:      "cluster-1",
		MetaGroupUID:    "meta-group-1",
		GenesisPosition: queue.Position{Index: 1},
		AppliedPosition: queue.Position{Index: 1},
	}
}

func expectMetaInvalid(t *testing.T, err error) {
	t.Helper()
	if err == nil {
		t.Fatal("非法输入被接受")
	}
}

func TestMetaTypeValidEndpoint(t *testing.T) {
	for name, endpoint := range map[string]string{
		"IPv4": "127.0.0.1:9001",
		"DNS":  "meta.example.com:443",
		"IPv6": "[2001:db8::1]:9001",
	} {
		t.Run(name, func(t *testing.T) {
			if err := (EndpointSet{Raft: endpoint}).Validate(); err != nil {
				t.Fatalf("合法Raft端点被拒绝: %v", err)
			}
		})
	}
	if err := (EndpointSet{Client: "client.example:80", Admin: "[::1]:81", Raft: "raft.example:82"}).Validate(); err != nil {
		t.Fatalf("合法可选端点被拒绝: %v", err)
	}
}

func TestMetaTypeInvalidEndpoint(t *testing.T) {
	for _, endpoint := range []string{
		"", "host", ":9000", "host:", "host:0", "host:65536", "host:abc",
		"host: 90", " host:90", "host:90 ", "https://host:90", "host:90/path",
		"[::1]9000", "::1:9000", "host name:90", "host\n:90", "host:９０",
	} {
		t.Run(endpoint, func(t *testing.T) {
			expectMetaInvalid(t, (EndpointSet{Raft: endpoint}).Validate())
		})
	}
	for _, endpoint := range []string{"host", "https://host:90", "host:90/path", "host:0", "host:65536"} {
		t.Run("client/"+endpoint, func(t *testing.T) {
			expectMetaInvalid(t, (EndpointSet{Client: endpoint, Raft: "raft:90"}).Validate())
		})
	}
	for _, endpoint := range []string{"host", "https://host:90", "host:90/path", "host:0", "host:65536"} {
		t.Run("admin/"+endpoint, func(t *testing.T) {
			expectMetaInvalid(t, (EndpointSet{Admin: endpoint, Raft: "raft:90"}).Validate())
		})
	}
}

func TestMetaTypeValidIdentityByteBoundary(t *testing.T) {
	uid128 := strings.Repeat("a", 128)
	if err := (NodeRecord{UID: NodeUID(uid128), Revision: 1, Endpoints: EndpointSet{Raft: "n:1"}, Binding: metaValidBinding(), State: NodeActive}).Validate(); err != nil {
		t.Fatalf("128字节身份被拒绝: %v", err)
	}
	if err := (CertificateBinding{SAN: strings.Repeat("s", 256), Fingerprint: metaValidBinding().Fingerprint}).Validate(); err != nil {
		t.Fatalf("256字节SAN被拒绝: %v", err)
	}
	if err := (NodeRecord{UID: "节点", Revision: 1, Endpoints: EndpointSet{Raft: "n:1"}, Binding: metaValidBinding(), State: NodeActive}).Validate(); err != nil {
		t.Fatalf("合法UTF-8身份被拒绝: %v", err)
	}
	if err := (CertificateBinding{SAN: "节点", Fingerprint: metaValidBinding().Fingerprint}).Validate(); err != nil {
		t.Fatalf("合法UTF-8 SAN被拒绝: %v", err)
	}
}

func TestMetaTypeInvalidIdentityAndSAN(t *testing.T) {
	for name, uid := range map[string]NodeUID{
		"empty": "", "over-128-bytes": NodeUID(strings.Repeat("a", 129)),
		"leading-space": " node", "trailing-space": "node ", "control": "no\x00de",
		"invalid-utf8": NodeUID(string([]byte{0xff})), "unicode-over-128-bytes": NodeUID(strings.Repeat("界", 43)),
	} {
		t.Run(name, func(t *testing.T) {
			n := metaValidNode()
			n.UID = uid
			expectMetaInvalid(t, n.Validate())
		})
	}
	for name, san := range map[string]string{
		"empty": "", "over-256-bytes": strings.Repeat("s", 257), "leading-space": " san",
		"trailing-space": "san ", "control": "sa\nn", "invalid-utf8": string([]byte{0xff}),
		"unicode-over-256-bytes": strings.Repeat("界", 86),
	} {
		t.Run(name, func(t *testing.T) {
			b := metaValidBinding()
			b.SAN = san
			expectMetaInvalid(t, b.Validate())
		})
	}
}

func TestMetaTypeInvalidCertificateFingerprint(t *testing.T) {
	expectMetaInvalid(t, (CertificateBinding{SAN: "node.example"}).Validate())
}

func TestMetaTypeValidNodeRecord(t *testing.T) {
	for _, state := range []NodeState{NodeJoining, NodeActive, NodeCordoned, NodeDraining, NodeRemoved} {
		n := metaValidNode()
		n.State = state
		if err := n.Validate(); err != nil {
			t.Fatalf("合法节点状态 %q 被拒绝: %v", state, err)
		}
	}
}

func TestMetaTypeInvalidNodeRecord(t *testing.T) {
	cases := map[string]func(*NodeRecord){
		"zero-revision": func(n *NodeRecord) { n.Revision = 0 },
		"unknown-state": func(n *NodeRecord) { n.State = "UNKNOWN" },
		"missing-raft":  func(n *NodeRecord) { n.Endpoints.Raft = "" },
		"bad-binding":   func(n *NodeRecord) { n.Binding = CertificateBinding{SAN: "node"} },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			n := metaValidNode()
			mutate(&n)
			expectMetaInvalid(t, n.Validate())
		})
	}
}

func TestMetaTypeValidStateMeta(t *testing.T) {
	if err := (StateMeta{}).Validate(); err != nil {
		t.Fatalf("完整零值状态应表示未初始化: %v", err)
	}
	if err := metaValidInitializedState().Validate(); err != nil {
		t.Fatalf("合法初始化状态被拒绝: %v", err)
	}
	advanced := metaValidInitializedState()
	advanced.AppliedPosition = queue.Position{Index: 3}
	if err := advanced.Validate(); err != nil {
		t.Fatalf("合法推进位置被拒绝: %v", err)
	}
}

func TestMetaTypeInvalidPartialStateMeta(t *testing.T) {
	base := metaValidInitializedState()
	cases := map[string]func(*StateMeta){
		"partial-version":        func(m *StateMeta) { *m = StateMeta{FormatVersion: 1} },
		"partial-identity":       func(m *StateMeta) { *m = StateMeta{ClusterUID: "cluster"} },
		"unknown-version":        func(m *StateMeta) { m.FormatVersion = 2 },
		"empty-cluster":          func(m *StateMeta) { m.ClusterUID = "" },
		"empty-meta-group":       func(m *StateMeta) { m.MetaGroupUID = "" },
		"zero-genesis":           func(m *StateMeta) { m.GenesisPosition = queue.Position{} },
		"genesis-ordinal":        func(m *StateMeta) { m.GenesisPosition.Ordinal = 1 },
		"applied-before-genesis": func(m *StateMeta) { m.AppliedPosition.Index = 0 },
		"applied-ordinal":        func(m *StateMeta) { m.AppliedPosition.Ordinal = 1 },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			m := base
			mutate(&m)
			expectMetaInvalid(t, m.Validate())
		})
	}
}

func TestMetaTypeValidApplyContext(t *testing.T) {
	c := ApplyContext{ClusterUID: "cluster-1", MetaGroupUID: "meta-group-1", Position: queue.Position{Index: 2}}
	if err := c.Validate(); err != nil {
		t.Fatalf("合法应用上下文被拒绝: %v", err)
	}
}

func TestMetaTypeInvalidApplyContext(t *testing.T) {
	base := ApplyContext{ClusterUID: "cluster-1", MetaGroupUID: "meta-group-1", Position: queue.Position{Index: 2}}
	cases := map[string]func(*ApplyContext){
		"empty-cluster":    func(c *ApplyContext) { c.ClusterUID = "" },
		"empty-meta-group": func(c *ApplyContext) { c.MetaGroupUID = "" },
		"zero-index":       func(c *ApplyContext) { c.Position.Index = 0 },
		"nonzero-ordinal":  func(c *ApplyContext) { c.Position.Ordinal = 1 },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			c := base
			mutate(&c)
			expectMetaInvalid(t, c.Validate())
		})
	}
}

func TestMetaCloneNodeRecord(t *testing.T) {
	want := metaValidNode()
	got := want.Clone()
	if got != want {
		t.Fatalf("NodeRecord.Clone() = %#v, want %#v", got, want)
	}
}
