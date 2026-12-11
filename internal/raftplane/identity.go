package raftplane

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"slices"
	"strings"
	"sync"
	"time"
)

var ErrBootstrapMetadataUnavailable = errors.New("引导身份目录暂不可用")

// Peer 是启动时固定的节点地址和叶证书绑定。
type Peer struct {
	NodeUID     string
	Endpoint    string
	SAN         string
	FaultDomain string
	Fingerprint [32]byte
}

// Identity 是本机身份及固定信任根。
type Identity struct {
	ClusterUID               string
	NodeUID                  string
	MetaBootstrapDigest      [32]byte
	CA                       []byte
	Certificate              []byte
	Key                      []byte
	Peers                    []Peer
	ConnectionBudget         *ConnectionBudget                           `json:"-"`
	ResolveBootstrapPeer     func(context.Context, string) (Peer, error) `json:"-"`
	ResolveDataPeer          func(GroupScope, string) (Peer, error)      `json:"-"`
	ResolveDataHandshakePeer func(string) (Peer, error)                  `json:"-"`
	peerChainCache           *peerChainCache
}

const maxPeerChainEntries = 128

type peerChainKey struct {
	certificates [sha256.Size]byte
	san          string
}

type peerChainValidity struct {
	notBefore time.Time
	notAfter  time.Time
}

// peerChainCache 只保存同一份固定CA下完整证书链验证的成功结果。
// 节点指纹、SAN、用途及请求所属作用域仍由每次调用重新检查。
type peerChainCache struct {
	roots   *x509.CertPool
	mu      sync.Mutex
	entries map[peerChainKey]peerChainValidity
}

func canonicalNodeURI(cluster, node string) string {
	return "urn:rivetmq:node:" + base64.RawURLEncoding.EncodeToString([]byte(cluster)) + ":" + base64.RawURLEncoding.EncodeToString([]byte(node))
}

func cloneIdentity(identity Identity) Identity {
	identity.CA = slices.Clone(identity.CA)
	identity.Certificate = slices.Clone(identity.Certificate)
	identity.Key = slices.Clone(identity.Key)
	identity.Peers = slices.Clone(identity.Peers)
	identity.peerChainCache = nil
	roots := x509.NewCertPool()
	if roots.AppendCertsFromPEM(identity.CA) {
		identity.peerChainCache = &peerChainCache{roots: roots, entries: make(map[peerChainKey]peerChainValidity)}
	}
	return identity
}

func validatePeer(peer Peer) error {
	if peer.FaultDomain == "" {
		return errors.New("固定 peer FaultDomain 不能为空")
	}
	return validatePeerBinding(peer)
}

func validatePeerBinding(peer Peer) error {
	if !validBootstrapText(peer.NodeUID) || peer.Endpoint == "" || peer.SAN == "" {
		return errors.New("peer字段不能为空或超过限制")
	}
	if peer.Fingerprint == ([32]byte{}) {
		return errors.New("peer叶证书fingerprint不能为空")
	}
	host, port, err := net.SplitHostPort(peer.Endpoint)
	if err != nil || host == "" || port == "" {
		return errors.New("peer endpoint必须是host:port")
	}
	if peer.SAN != host {
		return errors.New("peer SAN必须与endpoint主机一致")
	}
	return nil
}

func validateLeaf(cert *x509.Certificate, cluster, node, san string, fingerprint [32]byte, nowCheck bool) error {
	if cert == nil || sha256.Sum256(cert.Raw) != fingerprint {
		return errors.New("证书fingerprint不匹配")
	}
	if nowCheck && (time.Now().Before(cert.NotBefore) || !time.Now().Before(cert.NotAfter)) {
		return errors.New("证书当前不在有效期内")
	}
	if cert.KeyUsage&x509.KeyUsageDigitalSignature == 0 {
		return errors.New("证书缺少DigitalSignature用途")
	}
	if !slices.Contains(cert.ExtKeyUsage, x509.ExtKeyUsageClientAuth) || !slices.Contains(cert.ExtKeyUsage, x509.ExtKeyUsageServerAuth) {
		return errors.New("证书必须同时允许ClientAuth与ServerAuth")
	}
	if err := cert.VerifyHostname(san); err != nil {
		return fmt.Errorf("证书SAN不匹配: %w", err)
	}
	if len(cert.URIs) != 1 || cert.URIs[0].String() != canonicalNodeURI(cluster, node) {
		return errors.New("证书必须包含唯一且规范的RivetMQ节点URI SAN")
	}
	return nil
}

func (i Identity) Validate() error {
	if len(i.ClusterUID) == 0 || len(i.ClusterUID) > 128 || len(i.NodeUID) == 0 || len(i.NodeUID) > 128 {
		return errors.New("cluster/node UID无效")
	}
	if len(i.Peers) == 0 || len(i.Peers) > 64 {
		return errors.New("固定peer数量必须为1..64")
	}
	seen := make(map[string]struct{}, len(i.Peers))
	var self *Peer
	for n := range i.Peers {
		p := &i.Peers[n]
		if err := validatePeer(*p); err != nil {
			return fmt.Errorf("peer %q无效: %w", p.NodeUID, err)
		}
		if _, ok := seen[p.NodeUID]; ok {
			return errors.New("peer NodeUID重复")
		}
		seen[p.NodeUID] = struct{}{}
		if p.NodeUID == i.NodeUID {
			self = p
		}
	}
	if self == nil {
		return errors.New("本机不在固定peer清单中")
	}
	pair, err := tls.X509KeyPair(i.Certificate, i.Key)
	if err != nil {
		return fmt.Errorf("本机证书与私钥无效: %w", err)
	}
	roots := x509.NewCertPool()
	if ok := roots.AppendCertsFromPEM(i.CA); !ok {
		return errors.New("CA PEM无效")
	}
	leaf := pair.Leaf
	if leaf == nil && len(pair.Certificate) > 0 {
		leaf, err = x509.ParseCertificate(pair.Certificate[0])
	}
	if err != nil {
		return err
	}
	if err = validateLeaf(leaf, i.ClusterUID, i.NodeUID, self.SAN, self.Fingerprint, true); err != nil {
		return err
	}
	intermediates := x509.NewCertPool()
	for _, der := range pair.Certificate[1:] {
		cert, parseErr := x509.ParseCertificate(der)
		if parseErr != nil {
			return parseErr
		}
		intermediates.AddCert(cert)
	}
	if _, err = leaf.Verify(x509.VerifyOptions{Roots: roots, Intermediates: intermediates, KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth}}); err != nil {
		return fmt.Errorf("本机证书不受CA信任: %w", err)
	}
	return nil
}

func (i Identity) peer(node string) (Peer, bool) {
	for _, p := range i.Peers {
		if p.NodeUID == node {
			return p, true
		}
	}
	return Peer{}, false
}

func (i Identity) authenticatedNode(state tls.ConnectionState) (string, error) {
	if len(state.PeerCertificates) == 0 || len(state.VerifiedChains) == 0 {
		return "", errors.New("TLS对端证书链不完整")
	}
	leaf := state.PeerCertificates[0]
	for _, peer := range i.Peers {
		if err := validateLeaf(leaf, i.ClusterUID, peer.NodeUID, peer.SAN, peer.Fingerprint, true); err != nil {
			continue
		}
		if err := i.verifyPeerChain(state.PeerCertificates, peer.SAN); err == nil {
			return peer.NodeUID, nil
		}
	}
	return "", errors.New("TLS对端不属于固定信任清单")
}

// authenticatedBootstrapPeer 只扩展引导握手，不赋予普通固定 peer 权限。
func (i Identity) authenticatedBootstrapPeer(ctx context.Context, state tls.ConnectionState) (Peer, error) {
	if i.ResolveBootstrapPeer == nil {
		return i.authenticatedResolvedPeer(state, nil)
	}
	ctx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancel()
	return i.authenticatedResolvedPeer(state, func(node string) (Peer, error) {
		peer, err := i.ResolveBootstrapPeer(ctx, node)
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) || ctx.Err() != nil {
			return peer, errors.Join(ErrBootstrapMetadataUnavailable, err, ctx.Err())
		}
		return peer, errors.Join(err, ctx.Err())
	})
}

func (i Identity) authenticatedResolvedPeer(state tls.ConnectionState, resolve func(string) (Peer, error)) (Peer, error) {
	if node, err := i.authenticatedNode(state); err == nil {
		peer, _ := i.peer(node)
		return peer, nil
	}
	if len(state.PeerCertificates) == 0 || len(state.VerifiedChains) == 0 || resolve == nil {
		return Peer{}, errors.New("引导 TLS 身份无效")
	}
	leaf := state.PeerCertificates[0]
	if len(leaf.URIs) != 1 {
		return Peer{}, errors.New("引导证书节点 URI 不唯一")
	}
	parts := strings.Split(leaf.URIs[0].String(), ":")
	if len(parts) != 5 || parts[0] != "urn" || parts[1] != "rivetmq" || parts[2] != "node" {
		return Peer{}, errors.New("引导证书节点 URI 无效")
	}
	cluster, err := base64.RawURLEncoding.Strict().DecodeString(parts[3])
	if err != nil || string(cluster) != i.ClusterUID {
		return Peer{}, errors.New("引导证书集群不匹配")
	}
	nodeBytes, err := base64.RawURLEncoding.Strict().DecodeString(parts[4])
	node := string(nodeBytes)
	if err != nil || !validBootstrapText(node) || leaf.URIs[0].String() != canonicalNodeURI(i.ClusterUID, node) {
		return Peer{}, errors.New("引导证书节点 URI 不规范")
	}
	if _, fixed := i.peer(node); fixed {
		return Peer{}, errors.New("固定节点认证失败时不得回退到动态目录")
	}
	peer, err := resolve(node)
	if err != nil {
		return Peer{}, errors.Join(errors.New("引导目录查询失败"), err)
	}
	if peer.NodeUID != node || i.verifyPeerState(state, peer) != nil {
		return Peer{}, errors.New("引导目录证书绑定不匹配")
	}
	return peer, nil
}

func (i Identity) verifyPeerState(state tls.ConnectionState, peer Peer) error {
	if len(state.PeerCertificates) == 0 || len(state.VerifiedChains) == 0 || validatePeerBinding(peer) != nil {
		return errors.New("TLS证书链或目标绑定无效")
	}
	leaf := state.PeerCertificates[0]
	if err := validateLeaf(leaf, i.ClusterUID, peer.NodeUID, peer.SAN, peer.Fingerprint, true); err != nil {
		return err
	}
	return i.verifyPeerChain(state.PeerCertificates, peer.SAN)
}

func (i Identity) verifyPeerChain(certificates []*x509.Certificate, san string) error {
	now := time.Now()
	if i.peerChainCache != nil {
		return i.peerChainCache.verify(certificates, san, now)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(i.CA) {
		return errors.New("固定CA无效")
	}
	_, err := verifyCertificateChain(roots, certificates, san, now)
	return err
}

func (c *peerChainCache) verify(certificates []*x509.Certificate, san string, now time.Time) error {
	digest := sha256.New()
	var size [8]byte
	for _, cert := range certificates {
		if cert == nil {
			return errors.New("TLS证书链包含空证书")
		}
		binary.BigEndian.PutUint64(size[:], uint64(len(cert.Raw)))
		_, _ = digest.Write(size[:])
		_, _ = digest.Write(cert.Raw)
	}
	key := peerChainKey{san: san}
	digest.Sum(key.certificates[:0])
	c.mu.Lock()
	validity, ok := c.entries[key]
	c.mu.Unlock()
	if ok && !now.Before(validity.notBefore) && now.Before(validity.notAfter) {
		return nil
	}

	chains, err := verifyCertificateChain(c.roots, certificates, san, now)
	if err != nil {
		return err
	}
	// 只复用已验证路径的有效时间交集，时钟回拨或到期后重新验证。
	validity = peerChainValidity{notBefore: certificates[0].NotBefore, notAfter: certificates[0].NotAfter}
	for _, cert := range chains[0] {
		if cert.NotBefore.After(validity.notBefore) {
			validity.notBefore = cert.NotBefore
		}
		if cert.NotAfter.Before(validity.notAfter) {
			validity.notAfter = cert.NotAfter
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, exists := c.entries[key]; !exists && len(c.entries) >= maxPeerChainEntries {
		for old := range c.entries {
			delete(c.entries, old)
			break
		}
	}
	c.entries[key] = validity
	return nil
}

func verifyCertificateChain(roots *x509.CertPool, certificates []*x509.Certificate, san string, now time.Time) ([][]*x509.Certificate, error) {
	if len(certificates) == 0 || certificates[0] == nil {
		return nil, errors.New("TLS证书链没有叶证书")
	}
	intermediates := x509.NewCertPool()
	for _, cert := range certificates[1:] {
		if cert == nil {
			return nil, errors.New("TLS证书链包含空证书")
		}
		intermediates.AddCert(cert)
	}
	return certificates[0].Verify(x509.VerifyOptions{
		DNSName: san, Roots: roots, Intermediates: intermediates, CurrentTime: now,
		KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth},
	})
}

func endpointURL(peer Peer) string { return "https://" + peer.Endpoint }
