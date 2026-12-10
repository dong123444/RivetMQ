package node

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"io"
	"net/http"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/raftplane"
)

func TestSessionReadRejectsOldPrivateKey(t *testing.T) {
	_, controller, old := dataServiceJournalFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	oldSigner := old.sessionSigner
	if err := old.Close(ctx); err != nil {
		t.Fatal(err)
	}
	current := openDataRuntimeFixture(t, old.options)
	owned := waitServiceOwnedForTest(t, ctx, current)
	if err := current.BootstrapDataService(ctx); err != nil {
		t.Fatal(err)
	}
	claim := owned.Claim
	nonce := randomNonce()
	request := raftplane.SessionRequest{Bootstrap: raftplane.BootstrapRequest{ClusterUID: string(current.options.ClusterUID), MetaGroupUID: string(current.options.MetaGroupUID), FromNodeUID: string(current.options.NodeUID), ToNodeUID: string(controller.options.NodeUID), ControllerReplicaID: localMetaReplica(controller.options), FromBootID: current.bootID, Nonce: nonce, MetaBootstrapDigest: current.options.metaBootstrapDigest()}, Control: raftplane.ControlRequest{Kind: raftplane.ControlAuthority, Nonce: nonce, Authority: &raftplane.AuthorityRequest{Claim: claim, Use: meta.AuthorityManagement, Instance: claim.Instance, PublicKey: claim.PublicKey}}}
	digest, err := raftplane.SessionReadDigest(request)
	if err != nil {
		t.Fatal("真实新Claim读请求形状错误", err)
	}
	request.ReadProofSignature, err = oldSigner.SignSessionRead(digest)
	if err != nil {
		t.Fatal(err)
	}
	certificate, err := tls.X509KeyPair(old.options.Certificate, old.options.Key)
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(old.options.CA) {
		t.Fatal("测试CA无效")
	}
	transport := &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots, Certificates: []tls.Certificate{certificate}, MinVersion: tls.VersionTLS13}}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport}
	peer, ok := current.trustedPeer(string(controller.options.NodeUID))
	if !ok {
		t.Fatal("缺少真实controller")
	}
	call := func(request raftplane.SessionRequest) (int, []byte) {
		t.Helper()
		raw, err := json.Marshal(request)
		if err != nil {
			t.Fatal(err)
		}
		httpRequest, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://"+peer.Endpoint+"/node/session/v1", bytes.NewReader(raw))
		if err != nil {
			t.Fatal(err)
		}
		httpRequest.Header.Set("Content-Type", "application/json")
		response, err := client.Do(httpRequest)
		if err != nil {
			t.Fatal("真实mTLS请求未到服务端", err)
		}
		defer response.Body.Close()
		body, err := io.ReadAll(io.LimitReader(response.Body, 8<<20))
		if err != nil {
			t.Fatal(err)
		}
		return response.StatusCode, body
	}
	if status, _ := call(request); status != http.StatusBadRequest {
		t.Fatal("沿用节点证书和新Claim却持旧私钥仍可读授权", status)
	}
	request.ReadProofSignature, err = current.sessionSigner.SignSessionRead(digest)
	if err != nil {
		t.Fatal(err)
	}
	status, raw := call(request)
	if status != http.StatusOK {
		t.Fatal("当前真实私钥正例没有通过同一mTLS通道", status)
	}
	var response raftplane.SessionResponse
	if err := json.Unmarshal(raw, &response); err != nil || response.Control.Proof == nil || response.Control.Proof.Value.AuthSnapshot == nil || response.Control.Proof.Value.AuthSnapshot.Claim != claim {
		t.Fatal("当前授权响应缺少真实来源", err)
	}
}
