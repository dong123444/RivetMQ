package raftplane

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestMetaCapabilityWire(t *testing.T) {
	request := validMetaCapabilityRequest()
	encoded, err := json.Marshal(request)
	if err != nil {
		t.Fatal(err)
	}
	const wantPrefix = `{"protocol_version":1,"cluster_uid":"cluster","meta_group_uid":"meta","from_node_uid":"a","to_node_uid":"b","from_replica_id":1,"to_replica_id":2,`
	if !strings.HasPrefix(string(encoded), wantPrefix) {
		t.Fatalf("request field order changed: %s", encoded)
	}
	decoded, err := decodeMetaCapabilityRequest(encoded)
	if err != nil || decoded != request {
		t.Fatalf("canonical request decode = %#v, %v", decoded, err)
	}
	for name, payload := range map[string][]byte{
		"unknown field":           []byte(strings.Replace(string(encoded), `"protocol_version":1`, `"unknown":0,"protocol_version":1`, 1)),
		"duplicate field":         []byte(strings.Replace(string(encoded), `"protocol_version":1`, `"protocol_version":1,"protocol_version":1`, 1)),
		"trailing value":          append(append([]byte(nil), encoded...), []byte(` {}`)...),
		"noncanonical whitespace": append(append([]byte(nil), encoded...), ' '),
		"oversized":               []byte(strings.Repeat("x", metaCapabilityMaxBytes+1)),
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := decodeMetaCapabilityRequest(payload); err == nil {
				t.Fatal("invalid payload accepted")
			}
		})
	}
	for _, long := range []string{strings.Repeat("<", 128), strings.Repeat(`\"`, 64)} {
		request.ClusterUID, request.MetaGroupUID = long, long
		request.FromNodeUID, request.ToNodeUID = long, long
		payload, err := json.Marshal(request)
		if err != nil || len(payload) > metaCapabilityMaxBytes {
			t.Fatalf("maximum legal escaped identifiers exceed budget: bytes=%d err=%v", len(payload), err)
		}
		if _, err := decodeMetaCapabilityRequest(payload); err != nil {
			t.Fatalf("maximum legal escaped request rejected: %v", err)
		}
	}
	request.ClusterUID, request.MetaGroupUID = strings.Repeat("<", 128), strings.Repeat("<", 128)
	request.FromNodeUID, request.ToNodeUID = strings.Repeat("<", 128), strings.Repeat("<", 128)
	response := validMetaCapabilityResponse(request)
	responseBytes, err := json.Marshal(response)
	if err != nil || len(responseBytes) > metaCapabilityMaxBytes {
		t.Fatalf("maximum escaped response exceeds budget: bytes=%d err=%v", len(responseBytes), err)
	}
	decodedResponse, err := decodeMetaCapabilityResponse(responseBytes)
	if err != nil {
		t.Fatalf("valid response rejected: %v", err)
	}
	if err := validateMetaCapabilityResponse(request, decodedResponse); err != nil {
		t.Fatalf("valid response binding rejected: %v", err)
	}
	for name, mutate := range map[string]func(*MetaCapabilityResponse){
		"nonce mismatch":      func(value *MetaCapabilityResponse) { value.Nonce[0]++ },
		"target mismatch":     func(value *MetaCapabilityResponse) { value.NodeUID = "other" },
		"zero run identity":   func(value *MetaCapabilityResponse) { value.RunID = [16]byte{} },
		"missing version one": func(value *MetaCapabilityResponse) { value.DecodableMetaFrameVersions = []uint16{2, 3} },
		"duplicate versions":  func(value *MetaCapabilityResponse) { value.DecodableMetaFrameVersions = []uint16{1, 2, 2} },
		"unordered versions":  func(value *MetaCapabilityResponse) { value.DecodableMetaFrameVersions = []uint16{1, 3, 2} },
	} {
		t.Run("response/"+name, func(t *testing.T) {
			invalid := validMetaCapabilityResponse(request)
			mutate(&invalid)
			if err := validateMetaCapabilityResponse(request, invalid); err == nil {
				t.Fatal("invalid response accepted")
			}
		})
	}
}

func TestMetaCapabilityMTLS(t *testing.T) {
	handler := &testMetaCapabilityHandler{}
	server, clientIdentity := testLiveServer(t, &testNetworkHandlerWithMeta{meta: handler})
	client, err := NewClient(clientIdentity, Limits{})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close(context.Background())
	response, err := client.ProbeMetaCapability(context.Background(), validMetaCapabilityRequest())
	if err != nil {
		t.Fatalf("mTLS capability probe: %v", err)
	}
	if response.NodeUID != "b" || response.ReplicaID != 2 || response.Nonce == ([16]byte{}) {
		t.Fatalf("unexpected response identity: %+v", response)
	}
	if got := handler.calls.Load(); got != 1 {
		t.Fatalf("handler calls=%d, want 1", got)
	}
	_ = server

	before := handler.calls.Load()
	badPin := clientIdentity
	badPin.Peers = append([]Peer(nil), clientIdentity.Peers...)
	badPin.Peers[1].Fingerprint[0] ^= 0x80
	badPinClient, err := NewClient(badPin, Limits{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = badPinClient.ProbeMetaCapability(context.Background(), validMetaCapabilityRequest()); err == nil || errors.Is(err, ErrMetaCapabilityEndpointUnavailable) || errors.Is(err, ErrMetaCapabilityInvalidResponse) {
		t.Fatalf("bad peer pin was not rejected as a transport identity failure: %v", err)
	}
	_ = badPinClient.Close(context.Background())
	if got := handler.calls.Load(); got != before {
		t.Fatalf("bad peer pin reached handler: calls=%d, before=%d", got, before)
	}

	wrongNodeHandler := &testMetaCapabilityHandler{}
	wrongNodeServer, err := Listen(clientIdentity, Limits{}, "127.0.0.1:0", &testNetworkHandlerWithMeta{meta: wrongNodeHandler})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if closeErr := wrongNodeServer.Close(closeCtx); closeErr != nil {
			t.Errorf("close wrong-node server: %v", closeErr)
		}
	})
	wrongNodeIdentity := clientIdentity
	wrongNodeIdentity.Peers = append([]Peer(nil), clientIdentity.Peers...)
	wrongNodeIdentity.Peers[1].Endpoint = wrongNodeServer.Addr().String()
	wrongNodeClient, err := NewClient(wrongNodeIdentity, Limits{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = wrongNodeClient.ProbeMetaCapability(context.Background(), validMetaCapabilityRequest()); err == nil || errors.Is(err, ErrMetaCapabilityEndpointUnavailable) || errors.Is(err, ErrMetaCapabilityInvalidResponse) {
		t.Fatalf("wrong TLS NodeUID was not rejected as a transport identity failure: %v", err)
	}
	_ = wrongNodeClient.Close(context.Background())
	if got := wrongNodeHandler.calls.Load(); got != 0 {
		t.Fatalf("wrong TLS NodeUID reached handler: calls=%d", got)
	}

	// 已认证目标上的404才分类为接口缺失；任意传输错误不得冒充该状态。
	noEndpoint, err := Listen(server.identity, Limits{}, "127.0.0.1:0", &testNetworkHandler{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if closeErr := noEndpoint.Close(closeCtx); closeErr != nil {
			t.Errorf("close endpoint without optional handler: %v", closeErr)
		}
	})
	clientIdentity.Peers[1].Endpoint = noEndpoint.Addr().String()
	noEndpointClient, err := NewClient(clientIdentity, Limits{})
	if err != nil {
		t.Fatal(err)
	}
	defer noEndpointClient.Close(context.Background())
	if _, err = noEndpointClient.ProbeMetaCapability(context.Background(), validMetaCapabilityRequest()); !errors.Is(err, ErrMetaCapabilityEndpointUnavailable) {
		t.Fatalf("authenticated 404 error=%v, want ErrMetaCapabilityEndpointUnavailable", err)
	}

	invalidPair := testPair(t, "127.0.0.1:1")
	invalidResponse := validMetaCapabilityResponse(validMetaCapabilityRequest())
	invalidResponse.Nonce[0]++
	invalidBytes, err := json.Marshal(invalidResponse)
	if err != nil {
		t.Fatal(err)
	}
	invalidAddress := startCapabilityHTTPSTestServer(t, invalidPair.server, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(invalidBytes)
	}))
	invalidPair.client.Peers[1].Endpoint = invalidAddress
	invalidClient, err := NewClient(invalidPair.client, Limits{})
	if err != nil {
		t.Fatal(err)
	}
	_, invalidErr := invalidClient.ProbeMetaCapability(context.Background(), validMetaCapabilityRequest())
	_ = invalidClient.Close(context.Background())
	if !errors.Is(invalidErr, ErrMetaCapabilityInvalidResponse) {
		t.Fatalf("authenticated nonce mismatch error=%v, want ErrMetaCapabilityInvalidResponse", invalidErr)
	}
}

func TestMetaCapabilityBudgetAndClose(t *testing.T) {
	entered := make(chan struct{}, 2)
	release := make(chan struct{})
	handler := &testMetaCapabilityHandler{entered: entered, release: release}
	pair := testPair(t, "127.0.0.1:0")
	limits := DefaultLimits()
	limits.MaxHandlers = 1
	server, err := Listen(pair.server, limits, "127.0.0.1:0", &testNetworkHandlerWithMeta{meta: handler})
	if err != nil {
		t.Fatal(err)
	}
	pair.client.Peers[1].Endpoint = server.Addr().String()
	client, err := NewClient(pair.client, limits)
	if err != nil {
		t.Fatal(err)
	}
	result := make(chan error, 1)
	go func() {
		_, probeErr := client.ProbeMetaCapability(context.Background(), validMetaCapabilityRequest())
		result <- probeErr
	}()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("handler did not enter")
	}
	// Worker 已占用时，第二个真实请求必须受既有 server worker 额度限制。
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_, secondErr := client.ProbeMetaCapability(ctx, validMetaCapabilityRequest())
	if secondErr == nil {
		t.Fatal("second request bypassed worker limit")
	}
	select {
	case <-entered:
		t.Fatal("second request entered handler while the only worker slot was occupied")
	default:
	}
	closeCtx, closeCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer closeCancel()
	closeDone := make(chan error, 1)
	go func() { closeDone <- server.Close(closeCtx) }()
	select {
	case err = <-result:
		if err == nil {
			t.Fatal("in-flight request succeeded after server close")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("server close did not cancel active handler")
	}
	if err = <-closeDone; err != nil {
		t.Fatalf("server close: %v", err)
	}
	close(release)
	_ = client.Close(context.Background())
}

func TestMetaCapabilityBodyReadTimeout(t *testing.T) {
	pair := testPair(t, "127.0.0.1:1")
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	pair.client.Peers[1].Endpoint = listener.Addr().String()
	tlsSettings, err := tlsConfig(pair.server, true)
	if err != nil {
		t.Fatal(err)
	}
	var status atomic.Int32
	var holdBody atomic.Bool
	status.Store(http.StatusOK)
	httpServer := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(int(status.Load()))
		if holdBody.Load() {
			w.(http.Flusher).Flush()
			<-r.Context().Done()
			return
		}
		_, _ = w.Write([]byte("temporarily unavailable"))
	})}
	go func() { _ = httpServer.Serve(tls.NewListener(listener, tlsSettings)) }()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = httpServer.Shutdown(ctx)
	})
	client, err := NewClient(pair.client, Limits{})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close(context.Background())
	t.Run("200 body timeout", func(t *testing.T) {
		status.Store(http.StatusOK)
		holdBody.Store(true)
		ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
		defer cancel()
		_, err = client.ProbeMetaCapability(ctx, validMetaCapabilityRequest())
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("body read timeout error=%v, want context.DeadlineExceeded and not INVALID_RESPONSE", err)
		}
	})
	t.Run("503 body timeout", func(t *testing.T) {
		status.Store(http.StatusServiceUnavailable)
		holdBody.Store(true)
		ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
		defer cancel()
		_, err = client.ProbeMetaCapability(ctx, validMetaCapabilityRequest())
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("503 body read timeout error=%v, want context.DeadlineExceeded", err)
		}
	})
	t.Run("503 immediate body", func(t *testing.T) {
		status.Store(http.StatusServiceUnavailable)
		holdBody.Store(false)
		_, err = client.ProbeMetaCapability(context.Background(), validMetaCapabilityRequest())
		if err == nil || !strings.Contains(err.Error(), "RaftPlane HTTP 503: temporarily unavailable") || errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("immediate 503 error=%v, want ordinary HTTP 503 response error", err)
		}
	})
}

func TestMetaCapabilityRejectsWrongSAN(t *testing.T) {
	pki := newTestPKI(t)
	usages := []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth}
	clientCert := pki.issue(t, "cluster", "a", "127.0.0.1", time.Now().Add(time.Hour), usages)
	serverCert := pki.issue(t, "cluster", "b", "127.0.0.2", time.Now().Add(time.Hour), usages)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	serverPair, err := tls.X509KeyPair(serverCert.certPEM, serverCert.keyPEM)
	if err != nil {
		t.Fatal(err)
	}
	clientRoots := x509.NewCertPool()
	if !clientRoots.AppendCertsFromPEM(pki.ca) {
		t.Fatal("append test CA")
	}
	serverTLS := &tls.Config{MinVersion: tls.VersionTLS13, MaxVersion: tls.VersionTLS13, Certificates: []tls.Certificate{serverPair}, ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: clientRoots}
	var calls atomic.Int32
	server := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusNotFound)
	})}
	go func() { _ = server.Serve(tls.NewListener(listener, serverTLS)) }()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = server.Shutdown(ctx)
	})
	clientIdentity := Identity{ClusterUID: "cluster", NodeUID: "a", CA: pki.ca, Certificate: clientCert.certPEM, Key: clientCert.keyPEM, Peers: []Peer{
		{NodeUID: "a", Endpoint: "127.0.0.1:1", SAN: "127.0.0.1", FaultDomain: "fd-a", Fingerprint: sha256.Sum256(clientCert.der)},
		{NodeUID: "b", Endpoint: listener.Addr().String(), SAN: "127.0.0.1", FaultDomain: "fd-b", Fingerprint: sha256.Sum256(serverCert.der)},
	}}
	client, err := NewClient(clientIdentity, Limits{})
	if err != nil {
		t.Fatal(err)
	}
	_, err = client.ProbeMetaCapability(context.Background(), validMetaCapabilityRequest())
	_ = client.Close(context.Background())
	if err == nil || errors.Is(err, ErrMetaCapabilityEndpointUnavailable) || errors.Is(err, ErrMetaCapabilityInvalidResponse) {
		t.Fatalf("wrong SAN was not rejected as a transport identity failure: %v", err)
	}
	if got := calls.Load(); got != 0 {
		t.Fatalf("wrong SAN request reached HTTP handler: calls=%d", got)
	}
}

func TestMetaCapabilityRejectsWrongCA(t *testing.T) {
	clientPair := testPair(t, "127.0.0.1:1")
	otherPKI := newTestPKI(t)
	otherCert := otherPKI.issue(t, "cluster", "b", "127.0.0.1", time.Now().Add(time.Hour), []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth})
	otherIdentity := Identity{ClusterUID: "cluster", NodeUID: "b", CA: otherPKI.ca, Certificate: otherCert.certPEM, Key: otherCert.keyPEM, Peers: []Peer{{NodeUID: "b", Endpoint: "127.0.0.1:1", SAN: "127.0.0.1", FaultDomain: "fd-b", Fingerprint: sha256.Sum256(otherCert.der)}}}
	server, err := Listen(otherIdentity, Limits{}, "127.0.0.1:0", &testNetworkHandler{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = server.Close(ctx)
	})
	clientPair.client.Peers[1].Endpoint = server.Addr().String()
	client, err := NewClient(clientPair.client, Limits{})
	if err != nil {
		t.Fatal(err)
	}
	_, err = client.ProbeMetaCapability(context.Background(), validMetaCapabilityRequest())
	_ = client.Close(context.Background())
	if err == nil || errors.Is(err, ErrMetaCapabilityEndpointUnavailable) || errors.Is(err, ErrMetaCapabilityInvalidResponse) {
		t.Fatalf("wrong CA was not rejected as a transport identity failure: %v", err)
	}
}

func startCapabilityHTTPSTestServer(t *testing.T, identity Identity, handler http.Handler) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	tlsSettings, err := tlsConfig(identity, true)
	if err != nil {
		_ = listener.Close()
		t.Fatal(err)
	}
	server := &http.Server{Handler: handler}
	go func() { _ = server.Serve(tls.NewListener(listener, tlsSettings)) }()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = server.Shutdown(ctx)
	})
	return listener.Addr().String()
}

type testNetworkHandlerWithMeta struct {
	testNetworkHandler
	meta MetaCapabilityHandler
}

func (h *testNetworkHandlerWithMeta) HandleMetaCapability(ctx context.Context, peer string, request MetaCapabilityRequest) (MetaCapabilityResponse, error) {
	return h.meta.HandleMetaCapability(ctx, peer, request)
}

type testMetaCapabilityHandler struct {
	calls   atomic.Int32
	entered chan struct{}
	release chan struct{}
}

func (h *testMetaCapabilityHandler) HandleMetaCapability(ctx context.Context, peer string, request MetaCapabilityRequest) (MetaCapabilityResponse, error) {
	h.calls.Add(1)
	if peer != request.FromNodeUID || request.ToNodeUID != "b" {
		return MetaCapabilityResponse{}, errors.New("peer binding mismatch")
	}
	if h.entered != nil {
		h.entered <- struct{}{}
		select {
		case <-h.release:
		case <-ctx.Done():
			return MetaCapabilityResponse{}, ctx.Err()
		}
	}
	return validMetaCapabilityResponse(request), nil
}

func validMetaCapabilityRequest() MetaCapabilityRequest {
	request := MetaCapabilityRequest{ProtocolVersion: 1, ClusterUID: "cluster", MetaGroupUID: "meta", FromNodeUID: "a", ToNodeUID: "b", FromReplicaID: 1, ToReplicaID: 2, FromBootID: [16]byte{1}, FromRunID: [16]byte{2}, FromEpoch: 3, Nonce: [16]byte{9}}
	return request
}

func validMetaCapabilityResponse(request MetaCapabilityRequest) MetaCapabilityResponse {
	return MetaCapabilityResponse{ProtocolVersion: 1, ClusterUID: request.ClusterUID, MetaGroupUID: request.MetaGroupUID, NodeUID: request.ToNodeUID, ReplicaID: request.ToReplicaID, BootID: [16]byte{3}, RunID: [16]byte{4}, Epoch: 5, Nonce: request.Nonce, DecodableMetaFrameVersions: []uint16{1, 2, 3, 4, 5, 6}}
}
