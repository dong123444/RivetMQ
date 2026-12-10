package node

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	goruntime "runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metaraft"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/partition"
	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/raftplane"
	"github.com/dong123444/RivetMQ/internal/storage"
)

type processPeerJSON struct {
	NodeUID     string   `json:"node_uid"`
	Endpoint    string   `json:"endpoint"`
	SAN         string   `json:"san"`
	FaultDomain string   `json:"fault_domain"`
	Fingerprint [32]byte `json:"fingerprint32array"`
}

type processMetaPeerJSON struct {
	NodeUID   string `json:"node_uid"`
	ReplicaID uint64 `json:"replica_id"`
}

// processStartJSON仅用于test helper pipe，不复用生产bootstrap文件格式。
type processStartJSON struct {
	ClusterUID            string                `json:"cluster_uid"`
	NodeUID               string                `json:"node_uid"`
	MetaGroupUID          string                `json:"meta_group_uid"`
	MetaPeers             []processMetaPeerJSON `json:"meta_peers"`
	Peers                 []processPeerJSON     `json:"peers"`
	DataDir               string                `json:"data_dir"`
	ListenAddress         string                `json:"listen_address"`
	DevelopmentSingleHost bool                  `json:"development_single_host"`
	CA                    []byte                `json:"ca"`
	Certificate           []byte                `json:"certificate"`
	Key                   []byte                `json:"key"`
}

type processHelperMessage struct {
	ID           string                    `json:"id,omitempty"`
	Op           string                    `json:"op,omitempty"`
	Event        string                    `json:"event,omitempty"`
	Phase        string                    `json:"phase,omitempty"`
	Error        string                    `json:"error,omitempty"`
	APIKey       string                    `json:"api_key,omitempty"`
	DataServing  bool                      `json:"data_serving,omitempty"`
	Start        *processStartJSON         `json:"start,omitempty"`
	MetaCommand  *meta.Command             `json:"meta_command,omitempty"`
	Query        *metastore.Query          `json:"query,omitempty"`
	Scope        *logcodec.Scope           `json:"scope,omitempty"`
	QueueCommand *queue.Command            `json:"queue_command,omitempty"`
	EntryID      queue.EntryID             `json:"entry_id,omitempty"`
	CommandLine  string                    `json:"command_line,omitempty"`
	HookPoint    string                    `json:"hook_point,omitempty"`
	HookSkip     int                       `json:"hook_skip,omitempty"`
	PID          int                       `json:"pid,omitempty"`
	BootID       [16]byte                  `json:"boot_id,omitempty"`
	MetaStatus   *metaraft.Status          `json:"meta_status,omitempty"`
	DataStatus   *partition.Status         `json:"data_status,omitempty"`
	Route        *raftplane.Route          `json:"route,omitempty"`
	RouteFound   bool                      `json:"route_found,omitempty"`
	Snapshot     *storage.SnapshotManifest `json:"snapshot,omitempty"`
	Body         []byte                    `json:"body,omitempty"`
	Value        json.RawMessage           `json:"value,omitempty"`
}

type processNode struct {
	cmd        *exec.Cmd
	bootID     [16]byte
	stderr     *bytes.Buffer
	input      *json.Encoder
	closeInput io.Closer
	events     chan processHelperMessage
	writeMu    sync.Mutex
	mu         sync.Mutex
	pending    map[string]chan processHelperMessage
	seq        atomic.Uint64
	dead       chan struct{}
	killOnce   sync.Once
	waitOnce   sync.Once
	waitDone   chan struct{}
	waitErr    error
	eventMu    sync.Mutex
	seenEvents []processHelperMessage
}

type processLeaf struct{ certificate, key []byte }

func (s processStartJSON) options() (Options, error) {
	metaPeers := make([]metastore.Peer, len(s.MetaPeers))
	for i, peer := range s.MetaPeers {
		metaPeers[i] = metastore.Peer{NodeUID: meta.NodeUID(peer.NodeUID), ReplicaID: peer.ReplicaID}
	}
	peers := make([]raftplane.Peer, len(s.Peers))
	for i, peer := range s.Peers {
		peers[i] = raftplane.Peer{NodeUID: peer.NodeUID, Endpoint: peer.Endpoint, SAN: peer.SAN, FaultDomain: peer.FaultDomain, Fingerprint: peer.Fingerprint}
	}
	options := Options{ClusterUID: meta.ClusterUID(s.ClusterUID), NodeUID: meta.NodeUID(s.NodeUID), MetaGroupUID: meta.MetaGroupUID(s.MetaGroupUID), MetaPeers: metaPeers, Peers: peers, DataDir: s.DataDir, ListenAddress: s.ListenAddress, DevelopmentSingleNode: false, DevelopmentSingleHost: s.DevelopmentSingleHost, CA: s.CA, Certificate: s.Certificate, Key: s.Key}
	return options, options.Validate()
}

type processHelperState struct {
	mu           sync.Mutex
	phase        string
	phaseRelease chan struct{}
	hookPoint    string
	hookSkip     int
	hookRelease  chan struct{}
	emitMu       sync.Mutex
	encoder      *json.Encoder
}

func (s *processHelperState) emit(message processHelperMessage) {
	s.emitMu.Lock()
	defer s.emitMu.Unlock()
	if err := s.encoder.Encode(message); err != nil {
		_, _ = fmt.Fprintf(os.Stderr, "test helper响应写入失败 id=%s event=%s: %v\n", message.ID, message.Event, err)
	}
}

func (s *processHelperState) progress(scope logcodec.Scope, phase string) error {
	s.mu.Lock()
	if s.phase != phase {
		s.mu.Unlock()
		return nil
	}
	release := s.phaseRelease
	s.phase = ""
	s.mu.Unlock()
	s.emit(processHelperMessage{Event: "phase", Phase: phase, Scope: &scope, PID: os.Getpid()})
	<-release
	return nil
}

func (s *processHelperState) hook(point storage.Point) error {
	s.mu.Lock()
	if s.hookPoint != string(point) {
		s.mu.Unlock()
		return nil
	}
	if s.hookSkip > 0 {
		s.hookSkip--
		s.mu.Unlock()
		return nil
	}
	release := s.hookRelease
	s.hookPoint = ""
	s.mu.Unlock()
	s.emit(processHelperMessage{Event: "install-hook", Phase: string(point), PID: os.Getpid()})
	<-release
	return nil
}

func TestM2CProcessHelper(t *testing.T) {
	if os.Getenv("RIVETMQ_M2C_PROCESS_HELPER") != "1" {
		return
	}
	decoder, encoder := json.NewDecoder(os.Stdin), json.NewEncoder(os.Stdout)
	var start processHelperMessage
	if err := decoder.Decode(&start); err != nil || start.Start == nil {
		t.Fatalf("读取process启动消息失败: %v", err)
	}
	options, err := start.Start.options()
	if err != nil {
		t.Fatalf("test helper options无效: %v", err)
	}
	hooks := &processHelperState{encoder: encoder}
	snapshotProgress = hooks.progress
	originalOpen := openPartition
	openPartition = func(partitionOptions partition.Options) (*partition.Runner, error) {
		previous := partitionOptions.Hook
		partitionOptions.Hook = func(point storage.Point) error {
			if previous != nil {
				if err := previous(point); err != nil {
					return err
				}
			}
			return hooks.hook(point)
		}
		return partition.Open(partitionOptions)
	}
	defer func() { openPartition, snapshotProgress = originalOpen, nil }()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	runtime, err := Open(ctx, options)
	if err != nil {
		_, _ = fmt.Fprintf(os.Stderr, "test helper启动Runtime失败: %v\n", err)
		t.Fatalf("test helper启动Runtime失败: %v", err)
	}
	hooks.emit(processHelperMessage{Event: "ready", PID: os.Getpid(), BootID: runtime.BootID()})
	for {
		var request processHelperMessage
		if err := decoder.Decode(&request); err != nil {
			if !errors.Is(err, io.EOF) {
				t.Errorf("读取helper请求失败: %v", err)
			}
			return
		}
		if request.Op == "close" {
			closeCtx, closeCancel := context.WithTimeout(context.Background(), 30*time.Second)
			closeErr := runtime.Close(closeCtx)
			closeCancel()
			response := processHelperMessage{ID: request.ID}
			if closeErr != nil {
				response.Error = closeErr.Error()
			}
			hooks.emit(response)
			return
		}
		go handleProcessHelperRequest(runtime, hooks, request)
	}
}

func handleProcessHelperRequest(runtime *Runtime, hooks *processHelperState, request processHelperMessage) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	response := processHelperMessage{ID: request.ID}
	switch request.Op {
	case "status":
		status := runtime.MetaStatus()
		response.MetaStatus = &status
		if request.Scope != nil {
			if dataStatus, ok := runtime.DataStatus(*request.Scope); ok {
				response.DataStatus = &dataStatus
				response.DataServing = processDataTargetReady(runtime, *request.Scope)
			}
			if route, ok := runtime.routes.resolve(groupRouteScope(*request.Scope)); ok {
				response.Route = &route
				response.RouteFound = true
			}
		}
	case "authenticate":
		_, err := runtime.AuthenticateAPIKey(request.APIKey)
		response.Error = errorString(err)
	case "meta-propose":
		if request.MetaCommand == nil {
			response.Error = "meta command missing"
			break
		}
		var proposal metaraft.Proposal
		var err error
		if request.APIKey == "" {
			proposal, err = runtime.ProposeMeta(ctx, *request.MetaCommand)
		} else {
			session, authErr := runtime.AuthenticateAPIKey(request.APIKey)
			if authErr != nil {
				response.Error = authErr.Error()
				break
			}
			proposal, err = runtime.ProposeMetaAuthorized(ctx, session, *request.MetaCommand)
		}
		if err != nil {
			response.Error = err.Error()
			break
		}
		select {
		case outcome := <-proposal.Done:
			if outcome.Err != nil {
				response.Error = outcome.Err.Error()
			} else {
				response.Value, _ = json.Marshal(outcome.Result)
			}
		case <-ctx.Done():
			response.Error = ctx.Err().Error()
		}
	case "meta-read":
		if request.Query == nil {
			response.Error = "query missing"
			break
		}
		proof, err := runtime.ReadMeta(ctx, *request.Query)
		if err != nil {
			response.Error = err.Error()
		} else {
			response.Value, _ = json.Marshal(proof)
		}
	case "meta-format-support":
		value, err := runtime.observeMetaFormatSupport(ctx)
		if err != nil {
			response.Error = err.Error()
		} else {
			response.Value, _ = json.Marshal(value)
		}
	case "meta-local-read":
		metaRunner := runtime.meta.Load()
		if request.Query == nil || metaRunner == nil {
			response.Error = "query or meta runner missing"
			break
		}
		read, err := metaRunner.ReadLocal(ctx, *request.Query)
		if err != nil {
			response.Error = err.Error()
		} else {
			response.Value, _ = json.Marshal(read)
		}
	case "creation-proof":
		if request.Scope == nil {
			response.Error = "creation proof scope missing"
			break
		}
		group := runtime.group(*request.Scope)
		if group == nil || group.gate == nil {
			response.Error = "managed group or creation gate missing"
			break
		}
		group.gate.mu.Lock()
		proof := struct {
			Valid   bool
			Started time.Time
			Closed  bool
		}{Valid: group.gate.valid, Started: group.gate.started, Closed: group.gate.closed}
		group.gate.mu.Unlock()
		response.Value, _ = json.Marshal(proof)
	case "init-probe":
		if request.CommandLine == "" {
			response.Error = "target node missing"
			break
		}
		var nonce [16]byte
		if _, err := rand.Read(nonce[:]); err != nil {
			response.Error = err.Error()
			break
		}
		control, err := runtime.replicaControl(ctx, meta.NodeUID(request.CommandLine), raftplane.ControlRequest{Kind: raftplane.ControlInitProbe, Nonce: nonce})
		if err != nil {
			response.Error = err.Error()
		} else {
			response.Value, _ = json.Marshal(control)
		}
	case "reconcile":
		if request.CommandLine == "" {
			response.Error = "queue uid missing"
			break
		}
		if err := runtime.ReconcileQueue(ctx, queue.QueueUID(request.CommandLine)); err != nil {
			response.Error = err.Error()
		}
	case "propose":
		if request.Scope == nil || request.QueueCommand == nil {
			response.Error = "scope or queue command missing"
			break
		}
		var proposal partition.Proposal
		var err error
		if request.APIKey == "" {
			proposal, err = runtime.Propose(ctx, *request.Scope, *request.QueueCommand)
		} else {
			session, authErr := runtime.AuthenticateAPIKeyForUse(request.APIKey, meta.AuthorityData)
			if authErr != nil {
				response.Error = authErr.Error()
				break
			}
			proposal, err = runtime.ProposeAuthorized(ctx, session, *request.Scope, *request.QueueCommand)
		}
		if err != nil {
			response.Error = err.Error()
			break
		}
		select {
		case outcome := <-proposal.Done:
			if outcome.Err != nil {
				response.Error = outcome.Err.Error()
			} else {
				response.Value, _ = json.Marshal(outcome.Result)
			}
		case <-ctx.Done():
			response.Error = ctx.Err().Error()
		}
	case "read-body":
		if request.Scope == nil {
			response.Error = "scope missing"
			break
		}
		body, err := runtime.ReadBody(ctx, *request.Scope, request.EntryID)
		if err != nil {
			response.Error = err.Error()
		} else {
			response.Body = body
		}
	case "snapshot":
		if request.Scope == nil {
			response.Error = "scope missing"
			break
		}
		manifest, err := runtime.CreateSnapshot(ctx, *request.Scope)
		if err != nil {
			response.Error = err.Error()
		} else {
			response.Snapshot = &manifest
		}
	case "snapshot-diagnostics":
		buffer := make([]byte, 192<<10)
		used := goruntime.Stack(buffer, true)
		var traces []string
		for _, trace := range strings.Split(string(buffer[:used]), "\n\n") {
			if strings.Contains(trace, ".CreateSnapshot(") || strings.Contains(trace, ".snapshotBuild") || strings.Contains(trace, ".publishLocked(") || strings.Contains(trace, ".compactPublishedSnapshot(") || strings.Contains(trace, "/bbolt.") {
				traces = append(traces, trace)
			}
			if len(traces) == 12 {
				break
			}
		}
		response.Value, _ = json.Marshal(strings.Join(traces, "\n\n"))
	case "arm-phase":
		hooks.mu.Lock()
		hooks.phase, hooks.phaseRelease = request.Phase, make(chan struct{})
		hooks.mu.Unlock()
	case "release-phase":
		hooks.mu.Lock()
		release := hooks.phaseRelease
		hooks.phaseRelease = nil
		hooks.phase = ""
		hooks.mu.Unlock()
		if release != nil {
			close(release)
		}
	case "arm-install-hook":
		if request.HookSkip < 0 || request.HookSkip > 4 {
			response.Error = "hook skip无效"
			break
		}
		hooks.mu.Lock()
		hooks.hookPoint, hooks.hookRelease = request.HookPoint, make(chan struct{})
		hooks.hookSkip = request.HookSkip
		hooks.mu.Unlock()
	case "release-install-hook":
		hooks.mu.Lock()
		release := hooks.hookRelease
		hooks.hookRelease = nil
		hooks.hookPoint = ""
		hooks.mu.Unlock()
		if release != nil {
			close(release)
		}
	default:
		response.Error = "unknown helper operation"
	}
	hooks.emit(response)
}

type processNetwork struct {
	root    string
	ca      []byte
	leaves  []processLeaf
	peers   []raftplane.Peer
	listen  []string
	proxies []*tcpProcessProxy
}

type tcpProcessProxy struct {
	listener  net.Listener
	backend   string
	mu        sync.RWMutex
	blocked   bool
	conns     map[net.Conn]struct{}
	closed    chan struct{}
	closeOnce sync.Once
}

func newProcessNetwork(t *testing.T, nodes int) *processNetwork {
	t.Helper()
	// 深层安装与耐久临时文件仍须小于260 UTF-16单元，使用系统Temp中的短私有根。
	root, err := os.MkdirTemp(os.TempDir(), "m-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if !filepath.IsAbs(root) || filepath.Clean(filepath.Dir(root)) != filepath.Clean(os.TempDir()) {
			t.Error("测试根目录归属不符，保留")
			return
		}
		if err := os.RemoveAll(root); err != nil {
			t.Errorf("清理自己已退出的测试根失败: %v", err)
		}
	})
	network := &processNetwork{root: root, leaves: make([]processLeaf, nodes), peers: make([]raftplane.Peer, nodes), listen: make([]string, nodes), proxies: make([]*tcpProcessProxy, nodes)}
	caKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	caTemplate := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "RivetMQ process test CA"}, NotBefore: time.Now().Add(-time.Minute), NotAfter: time.Now().Add(2 * time.Hour), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageCRLSign | x509.KeyUsageDigitalSignature}
	caDER, err := x509.CreateCertificate(rand.Reader, caTemplate, caTemplate, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	network.ca = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})
	nodesUID := make([]string, nodes)
	for i := range nodesUID {
		nodesUID[i] = fmt.Sprintf("m2c-node-%d", i+1)
	}
	cluster := "m2c-process-cluster"
	for i, nodeUID := range nodesUID {
		leafKey, keyErr := rsa.GenerateKey(rand.Reader, 2048)
		if keyErr != nil {
			t.Fatal(keyErr)
		}
		uriText := "urn:rivetmq:node:" + base64.RawURLEncoding.EncodeToString([]byte(cluster)) + ":" + base64.RawURLEncoding.EncodeToString([]byte(nodeUID))
		nodeURI, parseErr := urlParse(uriText)
		if parseErr != nil {
			t.Fatal(parseErr)
		}
		leafTemplate := &x509.Certificate{SerialNumber: big.NewInt(int64(i + 2)), Subject: pkix.Name{CommonName: nodeUID}, NotBefore: time.Now().Add(-time.Minute), NotAfter: time.Now().Add(time.Hour), KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth}, IPAddresses: []net.IP{net.ParseIP("127.0.0.1")}, URIs: []*url.URL{nodeURI}}
		der, certErr := x509.CreateCertificate(rand.Reader, leafTemplate, mustParseCert(t, caDER), &leafKey.PublicKey, caKey)
		if certErr != nil {
			t.Fatal(certErr)
		}
		keyDER := x509.MarshalPKCS1PrivateKey(leafKey)
		network.leaves[i] = processLeaf{certificate: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), key: pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: keyDER})}
		fingerprint := sha256.Sum256(der)
		listenAddress := freeProcessLoopbackAddress(t)
		proxy := newTCPProcessProxy(t, listenAddress)
		network.proxies[i], network.listen[i] = proxy, listenAddress
		network.peers[i] = raftplane.Peer{NodeUID: nodeUID, Endpoint: proxy.listener.Addr().String(), SAN: "127.0.0.1", FaultDomain: "development-single-host", Fingerprint: fingerprint}
	}
	return network
}

func (n *processNetwork) startJSON(index int) processStartJSON {
	nodeUID := n.peers[index].NodeUID
	metaPeers := make([]processMetaPeerJSON, len(n.peers))
	peers := make([]processPeerJSON, len(n.peers))
	for i, peer := range n.peers {
		metaPeers[i] = processMetaPeerJSON{NodeUID: peer.NodeUID, ReplicaID: uint64(i + 1)}
		peers[i] = processPeerJSON{NodeUID: peer.NodeUID, Endpoint: peer.Endpoint, SAN: peer.SAN, FaultDomain: peer.FaultDomain, Fingerprint: peer.Fingerprint}
	}
	leaf := n.leaves[index]
	return processStartJSON{ClusterUID: "m2c-process-cluster", NodeUID: nodeUID, MetaGroupUID: "m2c-process-meta", MetaPeers: metaPeers, Peers: peers, DataDir: filepath.Join(n.root, fmt.Sprint(index+1)), ListenAddress: n.listen[index], DevelopmentSingleHost: true, CA: n.ca, Certificate: leaf.certificate, Key: leaf.key}
}

func (n *processNetwork) verifyTLS13(t *testing.T, clientIndex, serverIndex int) {
	t.Helper()
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(n.ca) {
		t.Fatal("process test CA无法加载")
	}
	leaf := n.leaves[clientIndex]
	clientCert, err := tls.X509KeyPair(leaf.certificate, leaf.key)
	if err != nil {
		t.Fatal(err)
	}
	conn, err := tls.DialWithDialer(&net.Dialer{Timeout: 3 * time.Second}, "tcp", n.peers[serverIndex].Endpoint, &tls.Config{MinVersion: tls.VersionTLS13, MaxVersion: tls.VersionTLS13, RootCAs: roots, Certificates: []tls.Certificate{clientCert}, ServerName: "127.0.0.1"})
	if err != nil {
		t.Fatalf("真实进程listener未完成双向TLS握手: %v", err)
	}
	state := conn.ConnectionState()
	_ = conn.Close()
	if state.Version != tls.VersionTLS13 || len(state.PeerCertificates) != 1 || sha256.Sum256(state.PeerCertificates[0].Raw) != n.peers[serverIndex].Fingerprint {
		t.Fatalf("TLS协商或认证server leaf错误: version=%x peers=%d", state.Version, len(state.PeerCertificates))
	}
}

func startProcessNode(t *testing.T, start processStartJSON) *processNode {
	t.Helper()
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	return startProcessNodeWithBinary(t, start, executable)
}

// startProcessNodeWithBinary允许R1d混版本测试启动冻结的旧测试程序。
// stdin启动JSON与TestM2CProcessHelper的既有协议保持不变。
func startProcessNodeWithBinary(t *testing.T, start processStartJSON, executable string) *processNode {
	t.Helper()
	command := exec.Command(executable, "-test.run=^TestM2CProcessHelper$")
	command.Env = append(os.Environ(), "RIVETMQ_M2C_PROCESS_HELPER=1")
	input, err := command.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	output, err := command.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	stderr := &bytes.Buffer{}
	command.Stderr = stderr
	if err = command.Start(); err != nil {
		t.Fatal(err)
	}
	node := &processNode{cmd: command, stderr: stderr, input: json.NewEncoder(input), closeInput: input, events: make(chan processHelperMessage, 128), pending: make(map[string]chan processHelperMessage), dead: make(chan struct{}), waitDone: make(chan struct{})}
	go node.readOutput(output)
	if err = node.input.Encode(processHelperMessage{Start: &start}); err != nil {
		if cleanupErr := stopProcessAfterStartupFailure(node); cleanupErr != nil {
			t.Fatalf("发送process helper启动消息失败: %v; 回收子进程失败: %v", err, cleanupErr)
		}
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	ready, err := node.waitEvent(ctx, "ready", "")
	if err != nil {
		if cleanupErr := stopProcessAfterStartupFailure(node); cleanupErr != nil {
			t.Fatalf("process helper启动失败: %v; 回收子进程失败: %v", err, cleanupErr)
		}
		t.Fatalf("process helper启动失败: %v; stderr=%s", err, stderr.String())
	}
	if ready.PID != command.Process.Pid || ready.BootID == ([16]byte{}) {
		if cleanupErr := stopProcessAfterStartupFailure(node); cleanupErr != nil {
			t.Fatalf("helper启动身份校验失败: %+v process=%d; 回收子进程失败: %v", ready, command.Process.Pid, cleanupErr)
		}
		t.Fatalf("helper未报告真实PID/BootID: %+v process=%d", ready, command.Process.Pid)
	}
	node.bootID = ready.BootID
	t.Cleanup(func() { node.kill() })
	return node
}

func stopProcessAfterStartupFailure(node *processNode) error {
	if node == nil || node.cmd == nil || node.cmd.Process == nil {
		return errors.New("process helper尚未启动")
	}
	killErr := node.cmd.Process.Kill()
	_ = node.closeInput.Close()
	cleanupCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	waitErr := node.waitForExit(cleanupCtx)
	if waitErr != nil {
		// Kill导致的非零退出码不代表回收失败；只有Wait已完成时才接受ExitError。
		select {
		case <-node.waitDone:
			var exitErr *exec.ExitError
			if errors.As(waitErr, &exitErr) {
				waitErr = nil
			}
		default:
		}
	}
	// Wait 确认已退出时，Windows 对已结束进程的 Kill 错误没有待回收资源。
	if waitErr == nil {
		return nil
	}
	if killErr != nil && !errors.Is(killErr, os.ErrProcessDone) {
		return fmt.Errorf("终止process helper失败: %v; 等待子进程退出失败: %w", killErr, waitErr)
	}
	return waitErr
}

func (n *processNode) readOutput(reader io.Reader) {
	defer close(n.dead)
	decoder := json.NewDecoder(bufio.NewReader(reader))
	for {
		var message processHelperMessage
		if err := decoder.Decode(&message); err != nil {
			return
		}
		if message.ID != "" {
			n.mu.Lock()
			waiter := n.pending[message.ID]
			delete(n.pending, message.ID)
			n.mu.Unlock()
			if waiter != nil {
				waiter <- message
			}
			continue
		}
		select {
		case n.events <- message:
		default:
			n.eventMu.Lock()
			n.seenEvents = append(n.seenEvents, message)
			n.eventMu.Unlock()
		}
	}
}

func (n *processNode) request(ctx context.Context, request processHelperMessage) (processHelperMessage, error) {
	if ctx == nil {
		return processHelperMessage{}, errors.New("process request context不能为空")
	}
	request.ID = fmt.Sprintf("%d", n.seq.Add(1))
	waiter := make(chan processHelperMessage, 1)
	n.mu.Lock()
	n.pending[request.ID] = waiter
	n.mu.Unlock()
	n.writeMu.Lock()
	err := n.input.Encode(request)
	n.writeMu.Unlock()
	if err != nil {
		n.mu.Lock()
		delete(n.pending, request.ID)
		n.mu.Unlock()
		return processHelperMessage{}, err
	}
	select {
	case response := <-waiter:
		if response.Error != "" {
			return response, errors.New(response.Error)
		}
		return response, nil
	case <-ctx.Done():
		n.mu.Lock()
		delete(n.pending, request.ID)
		n.mu.Unlock()
		return processHelperMessage{}, ctx.Err()
	case <-n.dead:
		return processHelperMessage{}, fmt.Errorf("子进程已退出，PID=%d", n.cmd.Process.Pid)
	}
}

func (n *processNode) waitEvent(ctx context.Context, event, phase string) (processHelperMessage, error) {
	n.eventMu.Lock()
	for i, message := range n.seenEvents {
		if message.Event == event && (phase == "" || message.Phase == phase) {
			n.seenEvents = append(n.seenEvents[:i], n.seenEvents[i+1:]...)
			n.eventMu.Unlock()
			return message, nil
		}
	}
	n.eventMu.Unlock()
	for {
		select {
		case message := <-n.events:
			if message.Event == event && (phase == "" || message.Phase == phase) {
				return message, nil
			}
			n.eventMu.Lock()
			n.seenEvents = append(n.seenEvents, message)
			n.eventMu.Unlock()
		case <-ctx.Done():
			return processHelperMessage{}, ctx.Err()
		case <-n.dead:
			return processHelperMessage{}, fmt.Errorf("等待process event时进程退出 PID=%d", n.cmd.Process.Pid)
		}
	}
}

func (n *processNode) kill() {
	if n == nil || n.cmd == nil || n.cmd.Process == nil {
		return
	}
	n.killOnce.Do(func() {
		_ = n.cmd.Process.Kill()
		_ = n.closeInput.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_ = n.waitForExit(ctx)
	})
}

// waitForExit等待读取goroutine先消费完stdout，再调用os/exec.Wait；Wait返回后stderr不再被写入。
func (n *processNode) waitForExit(ctx context.Context) error {
	if ctx == nil {
		return errors.New("process wait context不能为空")
	}
	select {
	case <-n.dead:
	case <-ctx.Done():
		return ctx.Err()
	}
	n.waitOnce.Do(func() {
		go func() {
			n.waitErr = n.cmd.Wait()
			close(n.waitDone)
		}()
	})
	select {
	case <-n.waitDone:
		return n.waitErr
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (n *processNode) closeAndWait(ctx context.Context) error {
	if n == nil || n.cmd == nil || n.cmd.Process == nil {
		return errors.New("process node未启动")
	}
	select {
	case <-n.waitDone:
		return n.waitErr
	default:
	}
	if _, err := n.request(ctx, processHelperMessage{Op: "close"}); err != nil {
		return fmt.Errorf("发送Runtime关闭请求 PID=%d: %w", n.pid(), err)
	}
	if err := n.waitForExit(ctx); err != nil {
		return fmt.Errorf("等待子进程退出 PID=%d: %w", n.pid(), err)
	}
	return n.waitErr
}

func (n *processNode) pid() int { return n.cmd.Process.Pid }

func mustParseCert(t *testing.T, der []byte) *x509.Certificate {
	t.Helper()
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return cert
}

func urlParse(value string) (*url.URL, error) { return url.Parse(value) }

func freeProcessLoopbackAddress(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	return address
}

func newTCPProcessProxy(t *testing.T, backend string) *tcpProcessProxy {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	proxy := &tcpProcessProxy{listener: listener, backend: backend, conns: make(map[net.Conn]struct{}), closed: make(chan struct{})}
	go proxy.serve()
	t.Cleanup(func() { proxy.close() })
	return proxy
}

func (p *tcpProcessProxy) serve() {
	for {
		front, err := p.listener.Accept()
		if err != nil {
			return
		}
		p.mu.RLock()
		blocked := p.blocked
		p.mu.RUnlock()
		if blocked {
			_ = front.Close()
			continue
		}
		back, err := net.DialTimeout("tcp", p.backend, time.Second)
		if err != nil {
			_ = front.Close()
			continue
		}
		p.mu.Lock()
		if p.blocked {
			p.mu.Unlock()
			_ = front.Close()
			_ = back.Close()
			continue
		}
		p.conns[front] = struct{}{}
		p.conns[back] = struct{}{}
		p.mu.Unlock()
		go func() {
			relayProcessTCP(front, back)
			p.mu.Lock()
			delete(p.conns, front)
			delete(p.conns, back)
			p.mu.Unlock()
		}()
	}
}

func relayProcessTCP(front, back net.Conn) {
	done := make(chan struct{}, 2)
	go func() { _, _ = io.Copy(back, front); done <- struct{}{} }()
	go func() { _, _ = io.Copy(front, back); done <- struct{}{} }()
	<-done
	_ = front.Close()
	_ = back.Close()
	<-done
}

func (p *tcpProcessProxy) setBlocked(blocked bool) {
	p.mu.Lock()
	p.blocked = blocked
	if blocked {
		for conn := range p.conns {
			_ = conn.Close()
		}
		p.conns = make(map[net.Conn]struct{})
	}
	p.mu.Unlock()
}
func (p *tcpProcessProxy) close() {
	p.closeOnce.Do(func() {
		close(p.closed)
		_ = p.listener.Close()
		p.mu.Lock()
		for conn := range p.conns {
			_ = conn.Close()
		}
		p.conns = make(map[net.Conn]struct{})
		p.mu.Unlock()
	})
}
