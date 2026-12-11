package raftplane

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/pem"
	"errors"
	"math/big"
	"net"
	"net/url"
	"testing"
	"time"
)

func TestFixedPeerAvoidsRepeatingCertificateVerificationWork(t *testing.T) {
	pki := newTestPKI(t)
	usages := []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth}
	cert := pki.issue(t, "cluster", "peer", "127.0.0.1", time.Now().Add(time.Hour), usages)
	peer := Peer{NodeUID: "peer", Endpoint: "127.0.0.1:9000", SAN: "127.0.0.1", Fingerprint: sha256.Sum256(cert.der)}
	identity := cloneIdentity(Identity{ClusterUID: "cluster", CA: pki.ca, Peers: []Peer{peer}})
	state := tls.ConnectionState{
		PeerCertificates: []*x509.Certificate{cert.cert, pki.intermediate},
		VerifiedChains:   [][]*x509.Certificate{{cert.cert, pki.intermediate, pki.root}},
	}
	allocs := testing.AllocsPerRun(25, func() {
		if node, err := identity.authenticatedNode(state); err != nil || node != peer.NodeUID {
			t.Fatalf("固定peer认证失败：node=%q err=%v", node, err)
		}
	})
	if allocs > 16 {
		t.Fatalf("已验证链重复认证每次分配 %.1f 次，预算为 16 次", allocs)
	}
	identity.Peers[0].Fingerprint[0]++
	if _, err := identity.authenticatedNode(state); err == nil {
		t.Fatal("命中证书链缓存后仍须检查当前指纹")
	}
}

func TestCachedPeerChainStillChecksChainIdentityAndValidity(t *testing.T) {
	pki := newTestPKI(t)
	now := time.Now()
	intermediateTemplate := &x509.Certificate{
		SerialNumber: big.NewInt(20), Subject: pki.intermediate.Subject,
		NotBefore: now.Add(-time.Minute), NotAfter: now.Add(time.Minute),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, intermediateTemplate, pki.root, &pki.intermediateKey.PublicKey, pki.rootKey)
	if err != nil {
		t.Fatal(err)
	}
	pki.intermediate, err = x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	const san = "127.0.0.1"
	usages := []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth}
	leaf := pki.issue(t, "cluster", "peer", san, now.Add(30*time.Minute), usages)
	chain := []*x509.Certificate{leaf.cert, pki.intermediate}
	id := cloneIdentity(Identity{CA: pki.ca})
	if err := id.peerChainCache.verify(chain, san, now); err != nil {
		t.Fatalf("验证合法证书链: %v", err)
	}
	if err := id.peerChainCache.verify(chain, san, pki.intermediate.NotAfter.Add(time.Second)); err == nil {
		t.Fatal("中间证书到期后接受了已缓存的证书链")
	}
	if err := id.peerChainCache.verify(chain, san, pki.intermediate.NotBefore.Add(-time.Second)); err == nil {
		t.Fatal("时钟回拨到证书生效前仍接受了已缓存的证书链")
	}
	if err := id.peerChainCache.verify(chain, "127.0.0.2", now); err == nil {
		t.Fatal("不同SAN复用了缓存")
	}
	if err := id.peerChainCache.verify(chain[:1], san, now); err == nil {
		t.Fatal("不同的证书链复用了缓存")
	}
	id.CA = newTestPKI(t).ca
	reloaded := cloneIdentity(id)
	if err := reloaded.peerChainCache.verify(chain, san, now); err == nil {
		t.Fatal("不同CA复用了旧身份的缓存")
	}
}

func TestBootstrapDynamicAuthenticationKeepsCertificateAndStaticBoundaries(t *testing.T) {
	pki := newTestPKI(t)
	usages := []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth}
	valid := pki.issue(t, "cluster", "d", "127.0.0.1", time.Now().Add(time.Hour), usages)
	peer := Peer{NodeUID: "d", Endpoint: "127.0.0.1:9000", SAN: "127.0.0.1", Fingerprint: sha256.Sum256(valid.der)}
	stateFor := func(cert testCert) tls.ConnectionState {
		return tls.ConnectionState{PeerCertificates: []*x509.Certificate{cert.cert, pki.intermediate}, VerifiedChains: [][]*x509.Certificate{{cert.cert, pki.intermediate}}}
	}
	for name, mutate := range map[string]func(*Identity, *tls.ConnectionState, *Peer){
		"pin":   func(_ *Identity, _ *tls.ConnectionState, p *Peer) { p.Fingerprint[0]++ },
		"SAN":   func(_ *Identity, _ *tls.ConnectionState, p *Peer) { p.SAN = "127.0.0.2"; p.Endpoint = "127.0.0.2:9000" },
		"UID":   func(_ *Identity, _ *tls.ConnectionState, p *Peer) { p.NodeUID = "other" },
		"CA":    func(i *Identity, _ *tls.ConnectionState, _ *Peer) { i.CA = newTestPKI(t).ca },
		"chain": func(_ *Identity, s *tls.ConnectionState, _ *Peer) { s.VerifiedChains = nil },
		"expiry": func(_ *Identity, s *tls.ConnectionState, p *Peer) {
			cert := pki.issue(t, "cluster", "d", "127.0.0.1", time.Now().Add(-time.Second), usages)
			*s = stateFor(cert)
			p.Fingerprint = sha256.Sum256(cert.der)
		},
		"EKU": func(_ *Identity, s *tls.ConnectionState, p *Peer) {
			cert := pki.issue(t, "cluster", "d", "127.0.0.1", time.Now().Add(time.Hour), []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth})
			*s = stateFor(cert)
			p.Fingerprint = sha256.Sum256(cert.der)
		},
		"URI cluster": func(_ *Identity, s *tls.ConnectionState, p *Peer) {
			cert := pki.issue(t, "other", "d", "127.0.0.1", time.Now().Add(time.Hour), usages)
			*s = stateFor(cert)
			p.Fingerprint = sha256.Sum256(cert.der)
		},
		"duplicate URI": func(_ *Identity, s *tls.ConnectionState, _ *Peer) {
			cert := *s.PeerCertificates[0]
			cert.URIs = append(append([]*url.URL(nil), cert.URIs...), cert.URIs[0])
			s.PeerCertificates[0] = &cert
		},
		"timeout": func(i *Identity, _ *tls.ConnectionState, _ *Peer) {
			i.ResolveBootstrapPeer = func(ctx context.Context, _ string) (Peer, error) { <-ctx.Done(); return peer, nil }
		},
	} {
		t.Run(name, func(t *testing.T) {
			candidate := peer
			id := Identity{ClusterUID: "cluster", CA: pki.ca, ResolveBootstrapPeer: func(context.Context, string) (Peer, error) { return candidate, nil }}
			state := stateFor(valid)
			mutate(&id, &state, &candidate)
			_, err := id.authenticatedBootstrapPeer(context.Background(), state)
			if err == nil {
				t.Fatal("无效动态证书被接受")
			}
			if name == "timeout" && !errors.Is(err, context.DeadlineExceeded) {
				t.Fatal("目录预算超时被丢弃成身份失败", err)
			}
		})
	}
	calls := 0
	id := Identity{ClusterUID: "cluster", CA: pki.ca, ResolveBootstrapPeer: func(context.Context, string) (Peer, error) { calls++; return peer, nil }}
	if got, err := id.authenticatedBootstrapPeer(context.Background(), stateFor(valid)); err != nil || got != peer || got.FaultDomain != "" {
		t.Fatalf("动态空FD绑定认证=%+v %v", got, err)
	}
	id.Peers = []Peer{peer}
	id.Peers[0].Fingerprint[0]++
	calls = 0
	if _, err := id.authenticatedBootstrapPeer(context.Background(), stateFor(valid)); err == nil || calls != 0 {
		t.Fatal("静态UID错误pin回退目录")
	}
	if validatePeer(peer) == nil {
		t.Fatal("固定清单放宽了空FD限制")
	}
}

type testCert struct {
	certPEM, keyPEM []byte
	cert            *x509.Certificate
	der             []byte
}
type testPKI struct {
	ca              []byte
	root            *x509.Certificate
	rootKey         *ecdsa.PrivateKey
	intermediate    *x509.Certificate
	intermediateKey *ecdsa.PrivateKey
}

func newTestPKI(t *testing.T) testPKI {
	t.Helper()
	rootKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	rootTemplate := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "test root"}, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageCRLSign}
	rootDER, err := x509.CreateCertificate(rand.Reader, rootTemplate, rootTemplate, &rootKey.PublicKey, rootKey)
	if err != nil {
		t.Fatal(err)
	}
	root, err := x509.ParseCertificate(rootDER)
	if err != nil {
		t.Fatal(err)
	}
	interKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	interTemplate := &x509.Certificate{SerialNumber: big.NewInt(2), Subject: pkix.Name{CommonName: "test intermediate"}, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageCRLSign}
	interDER, err := x509.CreateCertificate(rand.Reader, interTemplate, root, &interKey.PublicKey, rootKey)
	if err != nil {
		t.Fatal(err)
	}
	inter, err := x509.ParseCertificate(interDER)
	if err != nil {
		t.Fatal(err)
	}
	return testPKI{ca: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: rootDER}), root: root, rootKey: rootKey, intermediate: inter, intermediateKey: interKey}
}
func (p testPKI) issue(t *testing.T, cluster, node, san string, notAfter time.Time, usages []x509.ExtKeyUsage) testCert {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{SerialNumber: big.NewInt(int64(time.Now().UnixNano())), Subject: pkix.Name{CommonName: node}, NotBefore: time.Now().Add(-time.Minute), NotAfter: notAfter, KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: usages, URIs: []*url.URL{mustURL(t, canonicalNodeURI(cluster, node))}}
	if ip := net.ParseIP(san); ip != nil {
		template.IPAddresses = []net.IP{ip}
	} else {
		template.DNSNames = []string{san}
	}
	der, err := x509.CreateCertificate(rand.Reader, template, p.intermediate, &key.PublicKey, p.intermediateKey)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	certPEM = append(certPEM, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: p.intermediate.Raw})...)
	return testCert{certPEM: certPEM, keyPEM: pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}), cert: cert, der: der}
}

func mustURL(t *testing.T, value string) *url.URL {
	t.Helper()
	u, err := url.Parse(value)
	if err != nil {
		t.Fatal(err)
	}
	return u
}

func TestIdentityAcceptsIntermediateChainAndRejectsWrongLeaf(t *testing.T) {
	pki := newTestPKI(t)
	a := pki.issue(t, "cluster", "a", "127.0.0.1", time.Now().Add(time.Hour), []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth})
	fp := sha256.Sum256(a.der)
	id := Identity{ClusterUID: "cluster", NodeUID: "a", CA: pki.ca, Certificate: a.certPEM, Key: a.keyPEM, Peers: []Peer{{NodeUID: "a", Endpoint: "127.0.0.1:1234", SAN: "127.0.0.1", FaultDomain: "fd1", Fingerprint: fp}}}
	if err := id.Validate(); err != nil {
		t.Fatalf("valid intermediate chain rejected: %v", err)
	}
	id.Peers[0].Fingerprint = [32]byte{}
	if err := id.Validate(); err == nil {
		t.Fatal("zero or mismatched fingerprint accepted")
	}
}

func TestAuthenticatedNodeRechecksExpiryAfterTLSHandshake(t *testing.T) {
	pki := newTestPKI(t)
	a := pki.issue(t, "cluster", "a", "127.0.0.1", time.Now().Add(1500*time.Millisecond), []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth})
	b := pki.issue(t, "cluster", "b", "127.0.0.2", time.Now().Add(time.Hour), []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth})
	pa, pb := sha256.Sum256(a.der), sha256.Sum256(b.der)
	idA := Identity{ClusterUID: "cluster", NodeUID: "a", CA: pki.ca, Certificate: a.certPEM, Key: a.keyPEM, Peers: []Peer{{NodeUID: "a", Endpoint: "127.0.0.1:1", SAN: "127.0.0.1", FaultDomain: "fd1", Fingerprint: pa}, {NodeUID: "b", Endpoint: "127.0.0.2:2", SAN: "127.0.0.2", FaultDomain: "fd2", Fingerprint: pb}}}
	idB := Identity{ClusterUID: "cluster", NodeUID: "b", CA: pki.ca, Certificate: b.certPEM, Key: b.keyPEM, Peers: []Peer{{NodeUID: "a", Endpoint: "127.0.0.1:1", SAN: "127.0.0.1", FaultDomain: "fd1", Fingerprint: pa}, {NodeUID: "b", Endpoint: "127.0.0.2:2", SAN: "127.0.0.2", FaultDomain: "fd2", Fingerprint: pb}}}
	tlsA, err := tlsConfig(idA, false)
	if err != nil {
		t.Fatal(err)
	}
	tlsA.ServerName = "127.0.0.2"
	tlsB, err := tlsConfig(idB, true)
	if err != nil {
		t.Fatal(err)
	}
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()
	done := make(chan error, 2)
	go func() { c := tls.Client(client, tlsA); done <- c.Handshake() }()
	go func() {
		c := tls.Server(server, tlsB)
		err := c.Handshake()
		if err == nil {
			state := c.ConnectionState()
			if n, e := idB.authenticatedNode(state); e != nil || n != "a" {
				err = errors.Join(e, errors.New("valid peer identity mismatch"))
			}
			time.Sleep(1600 * time.Millisecond)
			if _, e := idB.authenticatedNode(state); e == nil {
				err = errors.New("expired keepalive peer remained authorized")
			}
		}
		done <- err
	}()
	for i := 0; i < 2; i++ {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
}

func TestURIIsCanonicalUnpadded(t *testing.T) {
	got := canonicalNodeURI("cluster", "node")
	want := "urn:rivetmq:node:" + base64.RawURLEncoding.EncodeToString([]byte("cluster")) + ":" + base64.RawURLEncoding.EncodeToString([]byte("node"))
	if got != want {
		t.Fatalf("got %q want %q", got, want)
	}
}

var _ = sha256.Sum256
