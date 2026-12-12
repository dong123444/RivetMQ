package node

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"math/big"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/raftplane"
)

func testNodeOptions(t *testing.T) Options {
	t.Helper()
	rootKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	rootTemplate := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "test root"}, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign}
	rootDER, err := x509.CreateCertificate(rand.Reader, rootTemplate, rootTemplate, &rootKey.PublicKey, rootKey)
	if err != nil {
		t.Fatal(err)
	}
	ca, err := x509.ParseCertificate(rootDER)
	if err != nil {
		t.Fatal(err)
	}
	leafKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	uri, _ := url.Parse("urn:rivetmq:node:Y2x1c3Rlcg:YQ")
	leafTemplate := &x509.Certificate{SerialNumber: big.NewInt(2), Subject: pkix.Name{CommonName: "node-a"}, NotBefore: time.Now().Add(-time.Minute), NotAfter: time.Now().Add(time.Hour), KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth}, IPAddresses: []net.IP{net.ParseIP("127.0.0.1")}, URIs: []*url.URL{uri}}
	leafDER, err := x509.CreateCertificate(rand.Reader, leafTemplate, ca, &leafKey.PublicKey, rootKey)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(leafKey)
	if err != nil {
		t.Fatal(err)
	}
	fingerprint := sha256.Sum256(leafDER)
	address := freeProcessLoopbackAddress(t)
	peer := raftplane.Peer{NodeUID: "a", Endpoint: address, SAN: "127.0.0.1", FaultDomain: "fd-a", Fingerprint: fingerprint}
	return Options{ClusterUID: "cluster", NodeUID: "a", MetaGroupUID: "meta", MetaPeers: []metastore.Peer{{NodeUID: meta.NodeUID("a"), ReplicaID: 1}}, Peers: []raftplane.Peer{peer}, DataDir: filepath.Join(os.TempDir(), "rmq"), ListenAddress: address, DevelopmentSingleNode: true, DevelopmentSingleHost: true, CA: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: rootDER}), Certificate: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: leafDER}), Key: pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})}
}

func shortNodeRoot(t *testing.T) string {
	t.Helper()
	base, err := os.MkdirTemp(os.TempDir(), "n-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if !filepath.IsAbs(base) || filepath.Clean(filepath.Dir(base)) != filepath.Clean(os.TempDir()) {
			t.Error("测试目录归属不符，保留")
			return
		}
		if err := os.RemoveAll(base); err != nil {
			t.Errorf("清理自建测试目录失败: %v", err)
		}
	})
	return filepath.Join(base, "n")
}

func TestMetaCapacityMultiplier(t *testing.T) {
	o := testNodeOptions(t)
	base := o.metaStoreLimits()
	for _, scale := range []int{1, 2, 3, 4} {
		o.MetaCapacityMultiplier = scale
		l := o.metaStoreLimits()
		if l.MaxRuns != scale*base.MaxRuns || l.MaxWALSegments != scale*base.MaxWALSegments ||
			l.MaxRecoveryBytes != int64(scale)*base.MaxRecoveryBytes || l.MaxLogBytes != int64(scale)*base.MaxLogBytes ||
			l.MaxLogEntries != scale*base.MaxLogEntries {
			t.Fatalf("容量倍率未完整应用: %d %+v", scale, l)
		}
	}
	for _, raw := range []string{"0", "5", "-1", "null", "1.5", `"2"`} {
		if validateBootstrapKeys([]byte(`{"meta_capacity_multiplier":`+raw+`}`)) == nil {
			t.Fatalf("接受了无效倍率: %s", raw)
		}
	}
}

func TestOptionsRejectsImplicitRF1AndStaticPeerMismatch(t *testing.T) {
	o := testNodeOptions(t)
	o.DevelopmentSingleNode = false
	if err := o.Validate(); err == nil {
		t.Fatal("RF1 without explicit development flag accepted")
	}
	o = testNodeOptions(t)
	o.Peers[0].NodeUID = "other"
	if err := o.Validate(); err == nil {
		t.Fatal("Meta initial peer missing from TLS identity accepted")
	}
}

func TestOptionsRequiresSortedMetaPeersAndValidSeparateListenAddress(t *testing.T) {
	o := testNodeOptions(t)
	o.MetaPeers = []metastore.Peer{{NodeUID: "b", ReplicaID: 2}, {NodeUID: "a", ReplicaID: 1}, {NodeUID: "c", ReplicaID: 3}}
	if err := o.Validate(); err == nil {
		t.Fatal("unsorted Meta peers accepted")
	}
	o = testNodeOptions(t)
	o.ListenAddress = "127.0.0.1:1235"
	if err := o.Validate(); err != nil {
		t.Fatalf("separate advertised endpoint and listener rejected: %v", err)
	}
	o.ListenAddress = "127.0.0.1:0"
	if err := o.Validate(); err == nil {
		t.Fatal("ephemeral listen port accepted")
	}
}

func TestOptionsMetaBootstrapDigestIsCanonicalAndDoesNotMutatePeers(t *testing.T) {
	base := testNodeOptions(t)
	base.Peers = append(base.Peers,
		raftplane.Peer{NodeUID: "b", Endpoint: "127.0.0.1:1235", SAN: "127.0.0.1", FaultDomain: "fd-b", Fingerprint: [32]byte{2}},
		raftplane.Peer{NodeUID: "c", Endpoint: "127.0.0.1:1236", SAN: "127.0.0.1", FaultDomain: "fd-c", Fingerprint: [32]byte{3}},
	)
	base.MetaPeers = []metastore.Peer{{NodeUID: "a", ReplicaID: 1}, {NodeUID: "b", ReplicaID: 2}, {NodeUID: "c", ReplicaID: 3}}
	base.DevelopmentSingleNode = false
	before := append([]raftplane.Peer(nil), base.Peers...)
	metaBefore := append([]metastore.Peer(nil), base.MetaPeers...)
	want := base.metaBootstrapDigest()

	localVariant := base
	localVariant.NodeUID = "b"
	localVariant.DataDir = filepath.Join(os.TempDir(), "elsewhere")
	localVariant.ListenAddress = "127.0.0.1:2345"
	localVariant.CA = []byte("different CA")
	localVariant.Certificate = []byte("different certificate")
	localVariant.Key = []byte("different key")
	localVariant.Limits.MaxConnections++
	localVariant.Peers = []raftplane.Peer{base.Peers[2], base.Peers[0], base.Peers[1]}
	localVariant.MetaPeers = []metastore.Peer{base.MetaPeers[2], base.MetaPeers[0], base.MetaPeers[1]}
	if got := localVariant.metaBootstrapDigest(); got != want {
		t.Fatal("本机信息、资源限制、PEM或成员排列变化不应改变摘要")
	}
	if !equalRaftPeers(base.Peers, before) {
		t.Fatal("计算摘要修改了调用者成员切片")
	}
	if !equalMetaPeers(base.MetaPeers, metaBefore) {
		t.Fatal("计算摘要修改了调用者Meta成员切片")
	}

	mutations := map[string]func(*Options){
		"cluster":                 func(o *Options) { o.ClusterUID = "other-cluster" },
		"meta group":              func(o *Options) { o.MetaGroupUID = "other-meta" },
		"development single node": func(o *Options) { o.DevelopmentSingleNode = !o.DevelopmentSingleNode },
		"development single host": func(o *Options) { o.DevelopmentSingleHost = !o.DevelopmentSingleHost },
		"node uid": func(o *Options) {
			o.Peers[1].NodeUID = "other-node"
			o.MetaPeers[1].NodeUID = "other-node"
		},
		"replica id":   func(o *Options) { o.MetaPeers[1].ReplicaID += 10 },
		"endpoint":     func(o *Options) { o.Peers[1].Endpoint = "127.0.0.1:9876" },
		"san":          func(o *Options) { o.Peers[1].SAN = "localhost" },
		"fingerprint":  func(o *Options) { o.Peers[1].Fingerprint[0]++ },
		"fault domain": func(o *Options) { o.Peers[1].FaultDomain = "other-domain" },
	}
	for name, mutate := range mutations {
		t.Run(name, func(t *testing.T) {
			changed := base
			changed.Peers = append([]raftplane.Peer(nil), base.Peers...)
			changed.MetaPeers = append([]metastore.Peer(nil), base.MetaPeers...)
			mutate(&changed)
			if got := changed.metaBootstrapDigest(); got == want {
				t.Fatal("共有Meta启动清单字段变化未改变摘要")
			}
		})
	}
}

func equalRaftPeers(a, b []raftplane.Peer) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func equalMetaPeers(a, b []metastore.Peer) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func TestOptionsRejectsExtraTrustedPeerOutsideMetaMembership(t *testing.T) {
	o := testNodeOptions(t)
	other := o.Peers[0]
	other.NodeUID, other.Endpoint = "other", "127.0.0.1:1235"
	o.Peers = append(o.Peers, other)
	if err := o.Validate(); err == nil {
		t.Fatal("TLS peer outside exact Meta initial membership accepted")
	}
}

func TestOptionsAcceptsDataOnlyPeerSetAndControllerDigest(t *testing.T) {
	network := newProcessNetwork(t, 4)
	dataStart := network.startJSON(3)
	dataStart.MetaPeers = dataStart.MetaPeers[:3]
	dataStart.Peers = append([]processPeerJSON(nil), dataStart.Peers[:4]...)
	dataOptions, err := dataStart.options()
	if err != nil {
		t.Fatalf("有效 data-only peer 集合应通过 Options 校验: %v", err)
	}
	controllerStart := network.startJSON(0)
	controllerStart.MetaPeers = controllerStart.MetaPeers[:3]
	controllerStart.Peers = controllerStart.Peers[:3]
	controllerOptions, err := controllerStart.options()
	if err != nil {
		t.Fatalf("构造 controller options 失败: %v", err)
	}
	if dataOptions.metaBootstrapDigest() != controllerOptions.metaBootstrapDigest() {
		t.Fatal("data-only 自身信息改变 controller 初始目录摘要")
	}
	// 真实启动描述仍使用现有字段，确保 CLI 解码路径也接受纯数据节点。
	dir := t.TempDir()
	for name, value := range map[string][]byte{"ca.pem": dataOptions.CA, "cert.pem": dataOptions.Certificate, "key.pem": dataOptions.Key} {
		if err := os.WriteFile(filepath.Join(dir, name), value, 0600); err != nil {
			t.Fatal(err)
		}
	}
	description := bootstrapDescription{ClusterUID: dataOptions.ClusterUID, NodeUID: dataOptions.NodeUID, MetaGroupUID: dataOptions.MetaGroupUID,
		DataDir: dataOptions.DataDir, ListenAddress: dataOptions.ListenAddress, DevelopmentSingleHost: true,
		CAFile: "ca.pem", CertificateFile: "cert.pem", KeyFile: "key.pem"}
	for _, peer := range dataOptions.MetaPeers {
		description.MetaPeers = append(description.MetaPeers, bootstrapMetaPeer{NodeUID: peer.NodeUID, ReplicaID: peer.ReplicaID})
	}
	for _, peer := range dataOptions.Peers {
		fingerprint := make([]uint16, 32)
		for i, value := range peer.Fingerprint {
			fingerprint[i] = uint16(value)
		}
		description.Peers = append(description.Peers, bootstrapTrustPeer{NodeUID: peer.NodeUID, Endpoint: peer.Endpoint, SAN: peer.SAN, FaultDomain: peer.FaultDomain, Fingerprint: fingerprint})
	}
	encoded, err := json.Marshal(description)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := DecodeBootstrap(strings.NewReader(string(encoded)), dir)
	if err != nil || localMetaReplica(decoded) != 0 || len(decoded.Peers) != 4 || decoded.metaBootstrapDigest() != controllerOptions.metaBootstrapDigest() {
		t.Fatalf("D 启动描述未能按无本机Meta身份解码: err=%v", err)
	}
	description.MetaCapacityMultiplier = 2
	scaled, err := json.Marshal(description)
	if err != nil {
		t.Fatal(err)
	}
	expanded, err := DecodeBootstrap(strings.NewReader(string(scaled)), dir)
	if err != nil || expanded.MetaCapacityMultiplier != 2 || expanded.metaBootstrapDigest() != decoded.metaBootstrapDigest() {
		t.Fatalf("本机容量倍率不应改变成员身份: %v", err)
	}
	mutations := map[string]func(*processStartJSON){
		"缺少 controller seed": func(start *processStartJSON) { start.Peers = append(start.Peers[:1], start.Peers[2:]...) },
		"额外未知 peer": func(start *processStartJSON) {
			extra := start.Peers[0]
			extra.NodeUID = "unknown-node"
			extra.Endpoint = "127.0.0.1:65530"
			start.Peers = append(start.Peers, extra)
		},
		"重复 endpoint": func(start *processStartJSON) { start.Peers[3].Endpoint = start.Peers[0].Endpoint },
	}
	for name, mutate := range mutations {
		t.Run(name, func(t *testing.T) {
			invalid := dataStart
			invalid.MetaPeers = append([]processMetaPeerJSON(nil), dataStart.MetaPeers...)
			invalid.Peers = append([]processPeerJSON(nil), dataStart.Peers...)
			mutate(&invalid)
			if _, err := invalid.options(); err == nil {
				t.Fatal("非法 data-only peer 集合通过 Options 校验")
			}
		})
	}
	controllerWithDataPeer := controllerStart
	controllerWithDataPeer.Peers = append(append([]processPeerJSON(nil), controllerStart.Peers...), dataStart.Peers[3])
	if _, err := controllerWithDataPeer.options(); err == nil {
		t.Fatal("controller TLS 身份信任 D peer")
	}
	publicOptions := newPublicRuntimeFixture(t).options.Public
	if publicOptions == nil {
		t.Fatal("合法 public test options 未构造")
	}
	if err := publicOptions.Validate(); err != nil {
		t.Fatalf("Public夹具本身无效: %v", err)
	}
	dataOptions.Public = publicOptions
	if err := dataOptions.Validate(); err != nil {
		t.Fatal("data-only Runtime 拒绝了合法 Public 配置", err)
	}
}

func TestOptionsRejectsUnsafeRootAndOversizedUTF16Path(t *testing.T) {
	o := testNodeOptions(t)
	o.DataDir = filepath.Join("\\\\server\\share", "data")
	if err := o.Validate(); err == nil {
		t.Fatal("UNC data root accepted")
	}
	o = testNodeOptions(t)
	o.DataDir = `C:\` + string(make([]rune, 121))
	if err := o.Validate(); err == nil {
		t.Fatal("overlong root accepted")
	}
}

func TestOptionsRejectsRootWhoseRestoreTemporaryPathExceedsWindowsLimit(t *testing.T) {
	if runtime.GOOS != "windows" {
		t.Skip("验证 Windows 快照临时路径限制")
	}
	o := testNodeOptions(t)
	o.DataDir = `D:\` + strings.Repeat("a", 80)
	if len(o.DataDir) > 120 {
		t.Fatal("夹具不能先触发根目录120上限")
	}
	if err := o.Validate(); err == nil {
		t.Fatal("根目录虽小于120，安装临时路径超过260仍被允许启动")
	}
	o.DataDir = `D:\rmq\a`
	if err := o.Validate(); err != nil {
		t.Fatalf("短、安全的本地根应可用: %v", err)
	}
}

func TestOptionsLinuxDataRootUsesByteLimits(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("验证 Linux 数据目录路径限制")
	}
	o := testNodeOptions(t)
	root := shortNodeRoot(t)
	o.DataDir = filepath.Join(root, strings.Repeat("界", 70))
	if err := o.Validate(); err != nil {
		t.Fatalf("合法的 Linux 数据根应可用: %v", err)
	}
	o.DataDir = filepath.Join(root, strings.Repeat("界", 86))
	if err := o.Validate(); err == nil {
		t.Fatal("Linux 数据根组件超过 255 字节仍被接受")
	}
	o.DataDir = filepath.Join(root, strings.Repeat(strings.Repeat("a", 249)+"/", 16)+strings.Repeat("b", 40))
	if err := o.Validate(); err == nil {
		t.Fatal("Linux 数据根未给快照临时路径预留足够空间")
	}
}

func TestBootstrapJSONRejectsUnknownDuplicateAndOversizedInput(t *testing.T) {
	for name, input := range map[string]string{
		"unknown":   `{"cluster_uid":"c","unexpected":true}`,
		"duplicate": `{"cluster_uid":"a","cluster_uid":"b"}`,
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := DecodeBootstrap(strings.NewReader(input), t.TempDir()); err == nil {
				t.Fatal("unsafe bootstrap JSON accepted")
			}
		})
	}
	if _, err := DecodeBootstrap(strings.NewReader(strings.Repeat("x", 1<<20+1)), t.TempDir()); err == nil {
		t.Fatal("bootstrap above 1MiB accepted")
	}
	if _, err := DecodeBootstrap(strings.NewReader(`{"x":`+strings.Repeat("[", 66)+`0`+strings.Repeat("]", 66)+`}`), t.TempDir()); err == nil {
		t.Fatal("deeply nested bootstrap accepted")
	}
}

func TestPublicBootstrapLimitsRequireExactSnakeCase(t *testing.T) {
	valid := `{"public":{"client":{"listen_address":"127.0.0.1:10001","advertise_endpoint":"https://client.example:10001","limits":{"max_handlers":64,"p1_reserve_bytes":4096}},"admin":{"listen_address":"127.0.0.1:10002","advertise_endpoint":"https://admin.example:10002","limits":{"max_recv_msg_bytes":1048576}},"http":{"listen_address":"127.0.0.1:10003","advertise_endpoint":"https://http.example:10003"}}}`
	if err := rejectDuplicateJSONKeys([]byte(valid)); err != nil {
		t.Fatalf("有效Public bootstrap重复键检查失败: %v", err)
	}
	if err := validateBootstrapKeys([]byte(valid)); err != nil {
		t.Fatalf("有效Public listener/limits schema被拒绝: %v", err)
	}
	for name, input := range map[string]string{
		"camelCase limit":        `{"public":{"client":{"limits":{"maxHandlers":64}}}}`,
		"case alias":             `{"public":{"client":{"limits":{"MaxHandlers":64}}}}`,
		"unknown listener limit": `{"public":{"client":{"limits":{"max_connections_extra":1}}}}`,
		"duplicate nested key":   `{"public":{"client":{"limits":{"max_handlers":1,"max_handlers":2}}}}`,
	} {
		t.Run(name, func(t *testing.T) {
			if err := rejectDuplicateJSONKeys([]byte(input)); err != nil {
				return
			}
			if err := validateBootstrapKeys([]byte(input)); err == nil {
				t.Fatal("非精确snake_case Public bootstrap被接受")
			}
		})
	}
}

func TestBootstrapFingerprintMustContainExactly32Bytes(t *testing.T) {
	o := testNodeOptions(t)
	dir := t.TempDir()
	for name, value := range map[string][]byte{"ca.pem": o.CA, "cert.pem": o.Certificate, "key.pem": o.Key} {
		if err := os.WriteFile(filepath.Join(dir, name), value, 0600); err != nil {
			t.Fatal(err)
		}
	}
	for _, size := range []int{31, 33} {
		values := make([]uint16, size)
		for i := range values {
			values[i] = 1
		}
		data, err := json.Marshal(map[string]any{
			"cluster_uid": "cluster", "node_uid": "a", "meta_group_uid": "meta",
			"meta_peers": []any{map[string]any{"node_uid": "a", "replica_id": 1}},
			"peers":      []any{map[string]any{"node_uid": "a", "endpoint": "127.0.0.1:1234", "san": "127.0.0.1", "fault_domain": "fd-a", "fingerprint": values}},
			"data_dir":   filepath.Join(dir, "data"), "listen_address": "127.0.0.1:1234", "development_single_node": true,
			"ca_file": "ca.pem", "certificate_file": "cert.pem", "key_file": "key.pem",
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err = DecodeBootstrap(strings.NewReader(string(data)), dir); err == nil {
			t.Fatalf("fingerprint长度%d被接受", size)
		}
	}
}
