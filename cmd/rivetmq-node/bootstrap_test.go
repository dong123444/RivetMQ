package main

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
	"strings"
	"testing"
	"time"
)

func TestLoadBootstrapLoadsValidatedReadOnlyInputs(t *testing.T) {
	root := t.TempDir()
	caPEM, certPEM, keyPEM, fingerprint := makeTestPEM(t)
	for name, contents := range map[string][]byte{"ca.pem": caPEM, "node.pem": certPEM, "node.key": keyPEM} {
		if err := os.WriteFile(filepath.Join(root, name), contents, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	bootstrap := map[string]any{
		"cluster_uid": "cluster", "node_uid": "a", "meta_group_uid": "meta",
		"meta_peers": []any{map[string]any{"node_uid": "a", "replica_id": 1}},
		"peers":      []any{map[string]any{"node_uid": "a", "endpoint": "127.0.0.1:1234", "san": "127.0.0.1", "fault_domain": "fd-a", "fingerprint": fingerprint}},
		"data_dir":   filepath.Join(os.TempDir(), "rmq-readonly"), "listen_address": "127.0.0.1:1234",
		"development_single_node": true, "development_single_host": true, "limits": map[string]any{},
		"ca_file": "ca.pem", "certificate_file": "node.pem", "key_file": "node.key",
	}
	encoded, err := json.Marshal(bootstrap)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(root, "bootstrap.json")
	if err := os.WriteFile(path, encoded, 0o600); err != nil {
		t.Fatal(err)
	}
	before, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	options, err := loadBootstrap(path)
	if err != nil {
		t.Fatalf("loadBootstrap: %v", err)
	}
	if string(options.ClusterUID) != "cluster" || string(options.NodeUID) != "a" || string(options.CA) != string(caPEM) || string(options.Certificate) != string(certPEM) || string(options.Key) != string(keyPEM) {
		t.Fatal("bootstrap identity or read-only PEM contents were not loaded")
	}
	after, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if !os.SameFile(before, after) || before.ModTime() != after.ModTime() {
		t.Fatal("bootstrap file was modified while loading")
	}
}

func TestLoadBootstrapRejectsInvalidPathAndOversizedFile(t *testing.T) {
	if _, err := loadBootstrap(" "); err == nil {
		t.Fatal("whitespace bootstrap path accepted")
	}
	if _, err := loadBootstrap(t.TempDir()); err == nil {
		t.Fatal("directory accepted as bootstrap file")
	}
	emptyPath := filepath.Join(t.TempDir(), "empty.json")
	if err := os.WriteFile(emptyPath, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := loadBootstrap(emptyPath); err == nil {
		t.Fatal("empty bootstrap accepted")
	}
	path := filepath.Join(t.TempDir(), "bootstrap.json")
	if err := os.WriteFile(path, []byte(strings.Repeat("x", maxBootstrapFileBytes+1)), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := loadBootstrap(path); err == nil {
		t.Fatal("bootstrap above 1MiB accepted")
	}
}

func TestLoadBootstrapRejectsMalformedJSON(t *testing.T) {
	path := filepath.Join(t.TempDir(), "bootstrap.json")
	if err := os.WriteFile(path, []byte(`{"cluster_uid":"a","cluster_uid":"b"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := loadBootstrap(path); err == nil {
		t.Fatal("duplicate bootstrap field accepted")
	}
}

func makeTestPEM(t *testing.T) ([]byte, []byte, []byte, [32]byte) {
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
	root, err := x509.ParseCertificate(rootDER)
	if err != nil {
		t.Fatal(err)
	}
	leafKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	uri, _ := url.Parse("urn:rivetmq:node:Y2x1c3Rlcg:YQ")
	leafTemplate := &x509.Certificate{SerialNumber: big.NewInt(2), Subject: pkix.Name{CommonName: "node-a"}, NotBefore: time.Now().Add(-time.Minute), NotAfter: time.Now().Add(time.Hour), KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth}, IPAddresses: []net.IP{net.ParseIP("127.0.0.1")}, URIs: []*url.URL{uri}}
	leafDER, err := x509.CreateCertificate(rand.Reader, leafTemplate, root, &leafKey.PublicKey, rootKey)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(leafKey)
	if err != nil {
		t.Fatal(err)
	}
	fingerprint := sha256.Sum256(leafDER)
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: rootDER}), pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: leafDER}), pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}), fingerprint
}
