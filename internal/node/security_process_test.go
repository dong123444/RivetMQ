package node

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metaraft"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/partition"
	"github.com/dong123444/RivetMQ/internal/queue"
)

type securityProcess struct {
	cmd       *exec.Cmd
	nodeUID   string
	dataDir   string
	bootID    [16]byte
	stdin     io.WriteCloser
	encoder   *json.Encoder
	writeMu   sync.Mutex
	mu        sync.Mutex
	readErr   string
	pending   map[string]chan securityProcessMessage
	sequence  atomic.Uint64
	events    chan securityProcessMessage
	dead      chan struct{}
	stderr    *securityProcessStderr
	closeOnce sync.Once
}

// securityProcessStderr 为exec.Cmd提供并发安全且有界的stderr缓存。
type securityProcessStderr struct {
	mu     sync.Mutex
	buffer bytes.Buffer
}

func (s *securityProcessStderr) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	const maxBytes = 64 << 10
	_, _ = s.buffer.Write(p)
	if s.buffer.Len() > maxBytes {
		contents := s.buffer.Bytes()
		copyOfTail := append([]byte(nil), contents[len(contents)-maxBytes:]...)
		s.buffer.Reset()
		_, _ = s.buffer.Write(copyOfTail)
	}
	return len(p), nil
}

func (s *securityProcessStderr) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buffer.String()
}

func startSecurityProcess(t *testing.T, start processStartJSON) *securityProcess {
	return startSecurityProcessWithHook(t, start, "")
}

// startSecurityProcessWithHook 可在 Open 前预置一次性测试hook；带hook时进程会在实际阶段事件处暂停，调用方负责等待事件后释放或Kill。
func startSecurityProcessWithHook(t *testing.T, start processStartJSON, hook string) *securityProcess {
	t.Helper()
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	command := exec.Command(executable, "-test.run=^TestSecurityProcessHelper$")
	command.Env = append(os.Environ(), "RIVETMQ_SECURITY_PROCESS_HELPER=1")
	input, err := command.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	output, err := command.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	stderr := &securityProcessStderr{}
	command.Stderr = stderr
	if err = command.Start(); err != nil {
		t.Fatal(err)
	}
	process := &securityProcess{cmd: command, nodeUID: start.NodeUID, dataDir: start.DataDir, stdin: input, encoder: json.NewEncoder(input), pending: make(map[string]chan securityProcessMessage), events: make(chan securityProcessMessage, 128), dead: make(chan struct{}), stderr: stderr}
	t.Logf("security-process-start node=%s pid=%d dataDir=%s hook=%q", process.nodeUID, command.Process.Pid, process.dataDir, hook)
	t.Cleanup(func() { process.close(t) })
	go process.read(output)
	if err = process.write(securityProcessMessage{Start: &start, Hook: hook}); err != nil {
		process.kill()
		t.Fatal(err)
	}
	if hook != "" {
		return process
	}
	process.waitReady(t)
	return process
}

func (p *securityProcess) waitReady(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	ready, err := p.waitEvent(ctx, "ready", "")
	if err != nil {
		p.kill()
		t.Fatalf("安全进程启动失败: %v; stderr=%s", err, p.stderr.String())
	}
	if ready.PID != p.cmd.Process.Pid || ready.BootID == ([16]byte{}) {
		p.kill()
		t.Fatalf("安全helper未报告真实PID/BootID: pid=%d event=%+v", p.cmd.Process.Pid, ready)
	}
	p.bootID = ready.BootID
}

func (p *securityProcess) read(reader io.Reader) {
	defer close(p.dead)
	decoder := json.NewDecoder(bufio.NewReader(reader))
	for {
		var message securityProcessMessage
		if decodeErr := decoder.Decode(&message); decodeErr != nil {
			p.mu.Lock()
			p.readErr = decodeErr.Error()
			p.mu.Unlock()
			return
		}
		if message.ID != "" {
			p.mu.Lock()
			waiter := p.pending[message.ID]
			delete(p.pending, message.ID)
			p.mu.Unlock()
			if waiter != nil {
				waiter <- message
			}
			continue
		}
		select {
		case p.events <- message:
		default:
		}
	}
}

func (p *securityProcess) write(message securityProcessMessage) error {
	p.writeMu.Lock()
	defer p.writeMu.Unlock()
	return p.encoder.Encode(message)
}

func (p *securityProcess) request(ctx context.Context, request securityProcessMessage) (securityProcessMessage, error) {
	request.ID = fmt.Sprintf("%d", p.sequence.Add(1))
	waiter := make(chan securityProcessMessage, 1)
	p.mu.Lock()
	p.pending[request.ID] = waiter
	p.mu.Unlock()
	if err := p.write(request); err != nil {
		p.mu.Lock()
		delete(p.pending, request.ID)
		p.mu.Unlock()
		return securityProcessMessage{}, err
	}
	select {
	case response := <-waiter:
		if response.Error != "" {
			return response, errors.New(response.Error)
		}
		return response, nil
	case <-ctx.Done():
		p.mu.Lock()
		delete(p.pending, request.ID)
		p.mu.Unlock()
		return securityProcessMessage{}, ctx.Err()
	case <-p.dead:
		return securityProcessMessage{}, fmt.Errorf("安全子进程退出 pid=%d stderr=%s", p.cmd.Process.Pid, p.stderr.String())
	}
}

func (p *securityProcess) waitEvent(ctx context.Context, event, phase string) (securityProcessMessage, error) {
	for {
		select {
		case message := <-p.events:
			if message.Event == event && (phase == "" || message.Phase == phase) {
				return message, nil
			}
		case <-ctx.Done():
			return securityProcessMessage{}, ctx.Err()
		case <-p.dead:
			p.mu.Lock()
			readErr := p.readErr
			p.mu.Unlock()
			return securityProcessMessage{}, fmt.Errorf("等待安全事件时进程退出 pid=%d stdoutDecode=%s stderr=%s", p.cmd.Process.Pid, readErr, p.stderr.String())
		}
	}
}

func (p *securityProcess) kill() {
	if p == nil || p.cmd == nil || p.cmd.Process == nil {
		return
	}
	p.closeOnce.Do(func() { _ = p.cmd.Process.Kill(); _ = p.stdin.Close(); _ = p.cmd.Wait() })
}

func killSecurityProcess(t *testing.T, window string, process *securityProcess) {
	t.Helper()
	if process == nil || process.cmd == nil || process.cmd.Process == nil {
		t.Fatalf("Kill窗口%s没有目标进程", window)
	}
	t.Logf("security-process-kill window=%s node=%s pid=%d boot=%x dataDir=%s", window, process.nodeUID, process.cmd.Process.Pid, process.bootID, process.dataDir)
	process.kill()
}

func (p *securityProcess) close(t *testing.T) {
	if p == nil || p.cmd == nil || p.cmd.Process == nil {
		return
	}
	p.closeOnce.Do(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
		defer cancel()
		_, requestErr := p.request(ctx, securityProcessMessage{Op: "close"})
		if requestErr != nil {
			_ = p.cmd.Process.Kill()
		}
		_ = p.stdin.Close()
		waitErr := p.cmd.Wait()
		if requestErr != nil {
			t.Errorf("安全helper未能正常关闭 pid=%d: %v; stderr=%s", p.cmd.Process.Pid, requestErr, p.stderr.String())
		}
		if waitErr != nil && requestErr == nil {
			t.Errorf("安全helper退出异常 pid=%d: %v; stderr=%s", p.cmd.Process.Pid, waitErr, p.stderr.String())
		}
	})
}

// TestSecurityThreeProcessesAuthenticatedDataAndRevocation验证安全路径跨真实PID、TLS和Meta/Data Raft闭环。
func TestSecurityThreeProcessesAuthenticatedDataAndRevocation(t *testing.T) {
	network := newProcessNetwork(t, 3)
	processes := make([]*securityProcess, 3)
	for i := range processes {
		processes[i] = startSecurityProcess(t, network.startJSON(i))
	}
	ctx, cancel := context.WithTimeout(context.Background(), 180*time.Second)
	defer cancel()
	for i := range processes {
		for j := range processes {
			if i != j {
				network.verifyTLS13(t, i, j)
			}
		}
	}
	leader := waitSecurityMetaLeader(t, ctx, processes)
	definition := processQueueDefinition()
	rootKey := newSecurityProcessKey(t)
	rootRoleID := meta.RoleID("root")
	rootResource := meta.Resource{Kind: meta.ResourceCluster, ClusterUID: "m2c-process-cluster"}
	queueResource := meta.Resource{Kind: meta.ResourceQueue, ClusterUID: "m2c-process-cluster", QueueUID: definition.UID}
	grants := []meta.Grant{
		{Permission: meta.PermissionAuditRead, Resource: rootResource},
		{Permission: meta.PermissionAuditRead, Resource: queueResource},
		{Permission: meta.PermissionClusterConfigure, Resource: rootResource},
		{Permission: meta.PermissionClusterInspect, Resource: rootResource},
		{Permission: meta.PermissionCredentialManage, Resource: rootResource},
		{Permission: meta.PermissionQueueConsume, Resource: queueResource},
		{Permission: meta.PermissionQueueInspect, Resource: queueResource},
		{Permission: meta.PermissionQueuePublish, Resource: queueResource},
	}
	rootRole := meta.RoleRecord{ID: rootRoleID, Revision: 1, Grants: grants}
	rootCredential := securityCredential(t, rootKey, "security-root", []meta.RoleID{rootRoleID})
	bootstrap := meta.BootstrapSecurityInput{Credential: rootCredential, Role: rootRole}
	bootstrapResult := proposeSecurity(ctx, t, processes[leader], securityProcessMessage{Op: "bootstrap", Bootstrap: &bootstrap})
	if bootstrapResult.Result.Code != meta.CodeApplied {
		t.Fatalf("首次BootstrapSecurity未APPLIED: %+v", bootstrapResult.Result)
	}
	rootHandles := authenticateAll(t, ctx, processes, rootKey.raw)

	part := meta.PartitionDefinition{UID: "m2c-process-partition", QueueUID: definition.UID, OwnerGroupUID: "m2c-process-owner", PlacementEpoch: 1, State: meta.PartitionCreating,
		Replicas: []meta.ReplicaPlacement{{NodeUID: "m2c-node-1", ReplicaID: 1}, {NodeUID: "m2c-node-2", ReplicaID: 2}, {NodeUID: "m2c-node-3", ReplicaID: 3}}}
	create := meta.Command{Kind: meta.CmdCreateQueue, ClusterUID: "m2c-process-cluster", MetaGroupUID: "m2c-process-meta", Admin: fakePrincipalAdmin("create-queue", "spoofed-principal"), CreateQueue: &meta.CreateQueueInput{Definition: definition, Partitions: []meta.PartitionDefinition{part}}}
	created := proposeSecurity(ctx, t, processes[leader], securityProcessMessage{Op: "meta-propose", Handle: rootHandles[leader], Command: &create})
	if created.Result.Code != meta.CodeApplied {
		t.Fatalf("授权CreateQueue未APPLIED: %+v", created.Result)
	}
	auditRead, err := processes[leader].request(ctx, securityProcessMessage{Op: "meta-local-read", Query: &metastore.Query{Kind: metastore.QueryAudit, AuditSequence: created.Result.AuditSequence}})
	var auditProof metaraft.LocalRead
	if err != nil || json.Unmarshal(auditRead.Value, &auditProof) != nil || auditProof.Value.Audit == nil || auditProof.Value.Audit.Context.Principal != "security-root" {
		t.Fatalf("Meta audit principal接受客户端覆盖: audit=%+v err=%v", auditProof.Value.Audit, err)
	}
	leader = waitSecurityMetaLeader(t, ctx, processes)
	waitSecurityQueueActive(t, ctx, processes, leader, definition.UID)
	dataLeader := waitSecurityDataLeader(t, ctx, processes, definition.UID)
	scope := logcodec.Scope{ClusterUID: "m2c-process-cluster", QueueUID: definition.UID, PartitionUID: "m2c-process-partition", OwnerGroupUID: "m2c-process-owner"}
	body := []byte("authorized body from an independent process")
	command := queue.Command{Kind: queue.CmdPublish, QueueUID: definition.UID, PartitionUID: scope.PartitionUID, Publish: &queue.PublishInput{Policy: definition.Policy, Envelope: queue.MessageEnvelope{Metadata: queue.EnvelopeMetadata{MessageID: "security-process-publish"}, Body: body}}}
	published := proposeSecurityQueueEventually(ctx, t, processes[dataLeader], rootHandles[dataLeader], scope, command)
	if published.Code != queue.CodeApplied || published.EntryID.Validate() != nil {
		t.Fatalf("授权Publish未落到真实data Raft: %+v", published)
	}
	var token queue.TokenHash
	token[0] = 0x7a
	claim := queue.Command{Kind: queue.CmdClaim, QueueUID: definition.UID, PartitionUID: scope.PartitionUID, EntryID: published.EntryID, Generation: published.Generation, Claim: &queue.ClaimInput{ExpectedReadySequence: published.AppliedPosition, TokenHash: token, LeaseDuration: definition.Policy.LeaseDuration}}
	claimed := proposeSecurityQueue(ctx, t, processes[dataLeader], rootHandles[dataLeader], scope, claim)
	if claimed.Code != queue.CodeApplied || claimed.EntryID != published.EntryID {
		t.Fatalf("授权Claim未成功: %+v", claimed)
	}
	settle := queue.Command{Kind: queue.CmdACK, QueueUID: definition.UID, PartitionUID: scope.PartitionUID, EntryID: published.EntryID, Generation: claimed.Generation, ACK: &queue.ACKInput{TokenHash: token}}
	settled := proposeSecurityQueue(ctx, t, processes[dataLeader], rootHandles[dataLeader], scope, settle)
	if settled.Code != queue.CodeApplied {
		t.Fatalf("授权ACK未成功: %+v", settled)
	}
	read, err := processes[dataLeader].request(ctx, securityProcessMessage{Op: "read-body", Handle: rootHandles[dataLeader], Scope: &scope, EntryID: published.EntryID})
	if err != nil || !bytes.Equal(read.Body, body) {
		t.Fatalf("授权body读取失败: err=%v body=%q", err, read.Body)
	}

	publisherKey := newSecurityProcessKey(t)
	publisherRole := meta.RoleRecord{ID: "publisher", Revision: 1, Grants: []meta.Grant{{Permission: meta.PermissionQueuePublish, Resource: queueResource}}}
	upsertPublisher := meta.Command{Kind: meta.CmdUpsertRole, ClusterUID: "m2c-process-cluster", MetaGroupUID: "m2c-process-meta", Admin: fakePrincipalAdmin("publisher-role", "spoof"), UpsertRole: &meta.UpsertRoleInput{Role: publisherRole}}
	proposeAndAdvanceSecurity(ctx, t, processes, &leader, rootKey.raw, &rootHandles, upsertPublisher)
	publisherCredential := securityCredential(t, publisherKey, "security-publisher", []meta.RoleID{"publisher"})
	publisherCredential.SecurityEpoch = 3
	createPublisher := meta.Command{Kind: meta.CmdCreateCredential, ClusterUID: "m2c-process-cluster", MetaGroupUID: "m2c-process-meta", Admin: fakePrincipalAdmin("publisher-key", "spoof"), CreateCredential: &meta.CreateCredentialInput{Credential: publisherCredential}}
	proposeAndAdvanceSecurity(ctx, t, processes, &leader, rootKey.raw, &rootHandles, createPublisher)
	noGrantKey := newSecurityProcessKey(t)
	noGrantRole := meta.RoleRecord{ID: "no-grant", Revision: 1}
	upsertNoGrant := meta.Command{Kind: meta.CmdUpsertRole, ClusterUID: "m2c-process-cluster", MetaGroupUID: "m2c-process-meta", Admin: fakePrincipalAdmin("no-grant-role", "spoof"), UpsertRole: &meta.UpsertRoleInput{Role: noGrantRole}}
	proposeAndAdvanceSecurity(ctx, t, processes, &leader, rootKey.raw, &rootHandles, upsertNoGrant)
	noGrantCredential := securityCredential(t, noGrantKey, "security-no-grant", []meta.RoleID{"no-grant"})
	noGrantCredential.SecurityEpoch = 5
	createNoGrant := meta.Command{Kind: meta.CmdCreateCredential, ClusterUID: "m2c-process-cluster", MetaGroupUID: "m2c-process-meta", Admin: fakePrincipalAdmin("no-grant-key", "spoof"), CreateCredential: &meta.CreateCredentialInput{Credential: noGrantCredential}}
	proposeAndAdvanceSecurity(ctx, t, processes, &leader, rootKey.raw, &rootHandles, createNoGrant)
	publisherHandles := authenticateAll(t, ctx, processes, publisherKey.raw)
	noGrantHandles := authenticateAll(t, ctx, processes, noGrantKey.raw)
	denied := queue.Command{Kind: queue.CmdPublish, QueueUID: definition.UID, PartitionUID: scope.PartitionUID, Publish: &queue.PublishInput{Policy: definition.Policy, Envelope: queue.MessageEnvelope{Metadata: queue.EnvelopeMetadata{MessageID: "low-denied"}, Body: []byte("denied")}}}
	dataLeader, beforeDenied := waitSecurityPublishRejection(t, ctx, processes, noGrantHandles, scope, denied, auth.ErrPermissionDenied)
	readAfterDeny, readErr := processes[dataLeader].request(ctx, securityProcessMessage{Op: "read-body", Handle: rootHandles[dataLeader], Scope: &scope, EntryID: published.EntryID})
	if readErr != nil || !bytes.Equal(readAfterDeny.Body, body) {
		t.Fatalf("无权限拒绝后的owner mailbox屏障读取失败: err=%v body=%q", readErr, readAfterDeny.Body)
	}
	assertSecurityDataLogUnchanged(t, ctx, processes[dataLeader], scope, beforeDenied, "无权限拒绝")
	metaDenied := processes[leader]
	noGrantMetaSession, err := metaDenied.request(ctx, securityProcessMessage{Op: "authenticate", Key: noGrantKey.raw})
	if err != nil {
		t.Fatalf("Meta leader无法本地认证无权限凭据: %v", err)
	}
	manageDenied := meta.Command{Kind: meta.CmdUpsertRole, ClusterUID: "m2c-process-cluster", MetaGroupUID: "m2c-process-meta", Admin: fakePrincipalAdmin("forbidden-role", "spoof"), UpsertRole: &meta.UpsertRoleInput{Role: meta.RoleRecord{ID: "forbidden", Revision: 1}}}
	if _, err = metaDenied.request(ctx, securityProcessMessage{Op: "meta-propose", Handle: noGrantMetaSession.Handle, Command: &manageDenied}); err == nil || err.Error() != "PERMISSION_DENIED" {
		t.Fatalf("无credential.manage key未被Meta授权层拒绝: %v", err)
	}
	publisherBody := []byte("publish-only principal body")
	publisherCommand := queue.Command{Kind: queue.CmdPublish, QueueUID: definition.UID, PartitionUID: scope.PartitionUID, Publish: &queue.PublishInput{Policy: definition.Policy, Envelope: queue.MessageEnvelope{Metadata: queue.EnvelopeMetadata{MessageID: "publisher-only-success"}, Body: publisherBody}}}
	publishedByPublisher := proposeSecurityQueueEventually(ctx, t, processes[dataLeader], publisherHandles[dataLeader], scope, publisherCommand)
	if publishedByPublisher.Code != queue.CodeApplied {
		t.Fatalf("publish-only key不能执行真实Publish: %+v", publishedByPublisher)
	}
	before := securityMetaStatus(t, ctx, processes[leader]).AppliedIndex
	revoke := meta.Command{Kind: meta.CmdRevokeCredential, ClusterUID: "m2c-process-cluster", MetaGroupUID: "m2c-process-meta", Admin: fakePrincipalAdmin("revoke-publisher", "spoof"), RevokeCredential: &meta.RevokeCredentialInput{KeyID: publisherCredential.ID, ExpectedRevision: 1}}
	revoked := proposeSecurity(ctx, t, processes[leader], securityProcessMessage{Op: "meta-propose", Handle: rootHandles[leader], Command: &revoke})
	if revoked.Result.Code != meta.CodeApplied {
		t.Fatalf("授权撤销凭据失败: %+v", revoked.Result)
	}
	waitSecurityEnforced(t, ctx, processes, "revoke-publisher", revoked.Result.AppliedPosition.Index, 6)
	after := securityMetaStatus(t, ctx, processes[leader]).AppliedIndex
	if after <= before {
		t.Fatalf("撤权操作未在真实Meta index提交: before=%d after=%d", before, after)
	}
	dataLeader, beforeReject := waitSecurityPublishRejection(t, ctx, processes, publisherHandles, scope, denied, auth.ErrUnauthenticated)
	currentRootSession, authErr := processes[dataLeader].request(ctx, securityProcessMessage{Op: "authenticate", Key: rootKey.raw})
	if authErr != nil {
		t.Fatalf("撤权后无法在Data leader为owner屏障重新认证仍有效的root凭据: %v", authErr)
	}
	readAfterRevoke, readErr := processes[dataLeader].request(ctx, securityProcessMessage{Op: "read-body", Handle: currentRootSession.Handle, Scope: &scope, EntryID: published.EntryID})
	if readErr != nil || !bytes.Equal(readAfterRevoke.Body, body) {
		t.Fatalf("撤权拒绝后的owner mailbox屏障读取失败: err=%v body=%q", readErr, readAfterRevoke.Body)
	}
	assertSecurityDataLogUnchanged(t, ctx, processes[dataLeader], scope, beforeReject, "撤权后旧session拒绝")
}

func waitSecurityPublishRejection(t *testing.T, ctx context.Context, processes []*securityProcess, handles []string, scope logcodec.Scope, denied queue.Command, want error) (int, partition.Status) {
	t.Helper()
	checkCtx, stop := context.WithTimeout(ctx, 15*time.Second)
	defer stop()
	var lastError error
	for {
		for i, process := range processes {
			status, err := process.request(checkCtx, securityProcessMessage{Op: "status", Scope: &scope})
			if err != nil || !status.DataServing || status.DataStatus == nil {
				continue
			}
			response, err := process.request(checkCtx, securityProcessMessage{Op: "queue-propose", Handle: handles[i], Scope: &scope, QueueCommand: &denied})
			if err != nil && err.Error() == want.Error() && response.AdmissionRejected {
				return i, *status.DataStatus
			}
			// 策略证明可能在观察与提议之间过期。只在明确未接纳时重试。
			if !retryableSecurityQueueAdmission(err, response.AdmissionRejected) {
				t.Fatalf("DATA leader未返回预期权限拒绝 %v: err=%v pre_admission=%t", want, err, response.AdmissionRejected)
			}
			lastError = err
		}
		select {
		case <-checkCtx.Done():
			t.Fatalf("没有取得DATA leader的权限拒绝 %v: %v, last=%v", want, checkCtx.Err(), lastError)
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// TestSecurityMetaLeaderIsolationExpiresExternalAuthority 验证失联Meta leader的旧proof在固定TTL后不能授权外部读。
func TestSecurityMetaLeaderIsolationExpiresExternalAuthority(t *testing.T) {
	network := newProcessNetwork(t, 3)
	processes := make([]*securityProcess, 3)
	for i := range processes {
		processes[i] = startSecurityProcess(t, network.startJSON(i))
	}
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Second)
	defer cancel()
	leader := waitSecurityMetaLeader(t, ctx, processes)
	key := newSecurityProcessKey(t)
	definition := processQueueDefinition()
	definition.Policy.LeaseDuration = 5 * time.Second
	clusterResource := meta.Resource{Kind: meta.ResourceCluster, ClusterUID: "m2c-process-cluster"}
	queueResource := meta.Resource{Kind: meta.ResourceQueue, ClusterUID: "m2c-process-cluster", QueueUID: definition.UID}
	role := meta.RoleRecord{ID: "isolation-root", Revision: 1, Grants: []meta.Grant{
		{Permission: meta.PermissionAuditRead, Resource: clusterResource},
		{Permission: meta.PermissionAuditRead, Resource: queueResource},
		{Permission: meta.PermissionClusterConfigure, Resource: clusterResource},
		{Permission: meta.PermissionClusterInspect, Resource: clusterResource},
		{Permission: meta.PermissionCredentialManage, Resource: clusterResource},
		{Permission: meta.PermissionQueueConfigure, Resource: queueResource},
		{Permission: meta.PermissionQueueConsume, Resource: queueResource},
		{Permission: meta.PermissionQueueInspect, Resource: queueResource},
		{Permission: meta.PermissionQueuePublish, Resource: queueResource},
	}}
	credential := securityCredential(t, key, "security-isolation-root", []meta.RoleID{role.ID})
	bootstrap := meta.BootstrapSecurityInput{Credential: credential, Role: role}
	if outcome := proposeSecurity(ctx, t, processes[leader], securityProcessMessage{Op: "bootstrap", Bootstrap: &bootstrap}); outcome.Result.Code != meta.CodeApplied {
		t.Fatalf("隔离场景Bootstrap未APPLIED: %+v", outcome.Result)
	}
	handles := authenticateAll(t, ctx, processes, key.raw)
	partitionDefinition := meta.PartitionDefinition{UID: "m2c-process-partition", QueueUID: definition.UID, OwnerGroupUID: "m2c-process-owner", PlacementEpoch: 1, State: meta.PartitionCreating,
		Replicas: []meta.ReplicaPlacement{{NodeUID: "m2c-node-1", ReplicaID: 1}, {NodeUID: "m2c-node-2", ReplicaID: 2}, {NodeUID: "m2c-node-3", ReplicaID: 3}}}
	create := meta.Command{Kind: meta.CmdCreateQueue, ClusterUID: "m2c-process-cluster", MetaGroupUID: "m2c-process-meta", Admin: fakePrincipalAdmin("isolation-create-queue", "spoof"), CreateQueue: &meta.CreateQueueInput{Definition: definition, Partitions: []meta.PartitionDefinition{partitionDefinition}}}
	if outcome := proposeSecurity(ctx, t, processes[leader], securityProcessMessage{Op: "meta-propose", Handle: handles[leader], Command: &create}); outcome.Result.Code != meta.CodeApplied {
		t.Fatalf("隔离场景CreateQueue未APPLIED: %+v", outcome.Result)
	}
	waitSecurityQueueActive(t, ctx, processes, leader, definition.UID)
	scope := logcodec.Scope{ClusterUID: "m2c-process-cluster", QueueUID: definition.UID, PartitionUID: partitionDefinition.UID, OwnerGroupUID: partitionDefinition.OwnerGroupUID}
	dataLeader := waitSecurityDataLeaderFor(t, ctx, processes, scope)
	handles = authenticateAll(t, ctx, processes, key.raw)
	body := []byte("live owner barrier body")
	command := queue.Command{Kind: queue.CmdPublish, QueueUID: definition.UID, PartitionUID: scope.PartitionUID, Publish: &queue.PublishInput{Policy: definition.Policy, Envelope: queue.MessageEnvelope{Metadata: queue.EnvelopeMetadata{MessageID: "isolation-authority-body"}, Body: body}}}
	published := proposeSecurityQueueEventually(ctx, t, processes[dataLeader], handles[dataLeader], scope, command)
	if published.Code != queue.CodeApplied {
		t.Fatalf("隔离前真实Publish未提交: %+v", published)
	}
	var token queue.TokenHash
	token[0] = 0x45
	claim := queue.Command{Kind: queue.CmdClaim, QueueUID: definition.UID, PartitionUID: scope.PartitionUID, EntryID: published.EntryID, Generation: published.Generation,
		Claim: &queue.ClaimInput{ExpectedReadySequence: published.AppliedPosition, TokenHash: token, LeaseDuration: definition.Policy.LeaseDuration}}
	claimed := proposeSecurityQueueEventually(ctx, t, processes[dataLeader], handles[dataLeader], scope, claim)
	if claimed.Code != queue.CodeApplied {
		t.Fatalf("隔离窗口前短frozen lease未真实Claim: %+v", claimed)
	}
	claimBarrier, err := processes[dataLeader].request(ctx, securityProcessMessage{Op: "owner-read-task", Scope: &scope, EntryID: published.EntryID})
	if err != nil || !claimBarrier.TaskFound || claimBarrier.Task == nil || claimBarrier.Task.State != queue.StateLeased || claimBarrier.Task.Policy.PolicyVersion != 1 || claimBarrier.Task.LeaseDuration != definition.Policy.LeaseDuration {
		t.Fatalf("Claim提交后的owner mailbox屏障没有读到完整冻结lease: found=%t task=%+v err=%v", claimBarrier.TaskFound, claimBarrier.Task, err)
	}
	var dataBeforeIsolation partition.Status
	applyDeadline := time.NewTimer(time.Second)
	applyTicker := time.NewTicker(10 * time.Millisecond)
	for {
		dataBeforeIsolation = securityDataStatus(t, ctx, processes[dataLeader], scope)
		if dataBeforeIsolation.Applied >= claimed.AppliedPosition.Index && dataBeforeIsolation.Leased > 0 {
			break
		}
		select {
		case <-applyDeadline.C:
			t.Fatalf("Claim owner屏障后DataStatus未发布Claim commit: claimIndex=%d status=%+v", claimed.AppliedPosition.Index, dataBeforeIsolation)
		case <-ctx.Done():
			t.Fatalf("等待Claim owner barrier/Status收敛时上下文结束: %v", ctx.Err())
		case <-applyTicker.C:
		}
	}
	if !applyDeadline.Stop() {
		select {
		case <-applyDeadline.C:
		default:
		}
	}
	applyTicker.Stop()
	leader = waitSecurityMetaLeader(t, ctx, processes)
	if _, err := processes[leader].request(ctx, securityProcessMessage{Op: "arm-hook", Hook: "install-before-ack"}); err != nil {
		t.Fatalf("无法预置真实Install-before-ACK hook: %v", err)
	}
	update := meta.Command{Kind: meta.CmdUpsertRole, ClusterUID: "m2c-process-cluster", MetaGroupUID: "m2c-process-meta",
		Admin: fakePrincipalAdmin("isolation-epoch-update", "spoof"), UpsertRole: &meta.UpsertRoleInput{Role: meta.RoleRecord{ID: "isolation-observer", Revision: 1}}}
	updated := proposeSecurity(ctx, t, processes[leader], securityProcessMessage{Op: "meta-propose", Handle: handles[leader], Command: &update})
	if updated.Result.Code != meta.CodeApplied {
		t.Fatalf("建立待确认target的epoch更新未APPLIED: %+v", updated.Result)
	}
	hook, err := processes[leader].waitEvent(ctx, "hook", "install-before-ack")
	if err != nil || hook.PID != processes[leader].cmd.Process.Pid {
		t.Fatalf("未命中Meta leader实际Install-before-ACK PID hook: event=%+v err=%v", hook, err)
	}
	workflow := readSecurityLocal(t, ctx, processes[leader], metastore.Query{Kind: metastore.QueryEnforcement, ActionID: update.Admin.ActionID})
	if !workflow.Value.Found || workflow.Value.Enforcement == nil || workflow.Value.Enforcement.Status() != meta.WorkflowPending || len(workflow.Value.Enforcement.Targets) != 3 {
		t.Fatalf("隔离前没有真实完整pending enforcement: %+v", workflow.Value.Enforcement)
	}
	oldInstance := waitSecurityCurrentInstance(t, ctx, processes[leader], processes[leader])
	missing := false
	for _, target := range workflow.Value.Enforcement.Targets {
		if target.Instance == oldInstance && target.Installation(meta.AuthorityManagement) == nil && target.Stopped == nil {
			missing = true
		}
	}
	if !missing {
		t.Fatalf("pending enforcement没有保留隔离前旧leader服务目标: instance=%+v targets=%+v", oldInstance, workflow.Value.Enforcement.Targets)
	}
	localAuth, err := processes[leader].request(ctx, securityProcessMessage{Op: "authenticate", Key: key.raw})
	if err != nil {
		t.Fatalf("Gate已真实Install但ACK前无法建立本地session: %v", err)
	}
	// 阻断旧Meta leader的全部入站Raft路径；本地Runtime与timer仍运行。
	statusBefore := securityMetaStatus(t, ctx, processes[leader])
	// 让最短合法五秒lease先运行一小段，隔离窗口将跨过完整lease期限。
	select {
	case <-time.After(500 * time.Millisecond):
	case <-ctx.Done():
		t.Fatalf("等待短lease进入隔离窗口失败: %v", ctx.Err())
	}
	network.proxies[leader].setBlocked(true)
	blocked := true
	defer func() {
		if blocked {
			network.proxies[leader].setBlocked(false)
		}
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cleanupCancel()
		_, _ = processes[leader].request(cleanupCtx, securityProcessMessage{Op: "release-hook", Hook: "install-before-ack"})
	}()
	select {
	case <-time.After(6 * time.Second):
	case <-ctx.Done():
		t.Fatalf("等待超出固定安全TTL的隔离窗口失败: %v", ctx.Err())
	}
	_, staleErr := processes[leader].request(ctx, securityProcessMessage{Op: "read-body", Handle: localAuth.Handle, Scope: &scope, EntryID: published.EntryID})
	if staleErr == nil || staleErr.Error() != auth.ErrAuthorityUnavailable.Error() && staleErr.Error() != ErrExternalNotReady.Error() {
		t.Fatalf("旧Meta leader隔离超过5秒后未因authority TTL fail-closed: err=%v", staleErr)
	}
	if _, err := processes[leader].request(ctx, securityProcessMessage{Op: "authenticate", Key: key.raw}); err == nil || err.Error() != auth.ErrAuthorityUnavailable.Error() && err.Error() != ErrExternalNotReady.Error() {
		t.Fatalf("隔离超过 TTL 的旧管理证明仍能签发 session: %v", err)
	}
	remoteLeader := waitSecurityMetaLeader(t, ctx, processes)
	remoteWorkflow := readSecurityLocal(t, ctx, processes[remoteLeader], metastore.Query{Kind: metastore.QueryEnforcement, ActionID: update.Admin.ActionID})
	if !remoteWorkflow.Value.Found || remoteWorkflow.Value.Enforcement == nil || remoteWorkflow.Value.Enforcement.Status() != meta.WorkflowPending || len(remoteWorkflow.Value.Enforcement.Targets) != 3 {
		t.Fatalf("隔离期间已提交的完整旧target pending状态丢失: %+v", remoteWorkflow.Value.Enforcement)
	}
	statusAfter := securityMetaStatus(t, ctx, processes[leader])
	if statusAfter.AppliedIndex < updated.Result.AppliedPosition.Index {
		t.Fatalf("隔离节点本地Raft apply位置倒退: status=%+v", statusAfter)
	}
	if statusAfter.Leader && statusAfter.Term <= statusBefore.Term {
		t.Fatalf("隔离期间旧Meta leader的本地Raft timer没有推进term/check-quorum状态: before=%+v after=%+v", statusBefore, statusAfter)
	}
	dataTimerDeadline := time.NewTimer(10 * time.Second)
	dataTimerTicker := time.NewTicker(100 * time.Millisecond)
	dataTimerReady := false
	for !dataTimerReady {
		healthyDataLeader := waitSecurityDataLeaderFor(t, ctx, processes, scope)
		dataAfterIsolation := securityDataStatus(t, ctx, processes[healthyDataLeader], scope)
		if dataAfterIsolation.Applied > dataBeforeIsolation.Applied && (dataAfterIsolation.Available+dataAfterIsolation.RetryPending > 0) {
			dataTimerReady = true
			break
		}
		select {
		case <-dataTimerDeadline.C:
			t.Fatalf("Meta隔离期间真实队列内部expiry/retry timer未推进frozen lease: before=%+v after=%+v", dataBeforeIsolation, dataAfterIsolation)
		case <-ctx.Done():
			t.Fatalf("等待队列内部lease timer时上下文结束: %v", ctx.Err())
		case <-dataTimerTicker.C:
		}
	}
	if !dataTimerDeadline.Stop() {
		select {
		case <-dataTimerDeadline.C:
		default:
		}
	}
	dataTimerTicker.Stop()
	network.proxies[leader].setBlocked(false)
	blocked = false
	if _, err := processes[leader].request(ctx, securityProcessMessage{Op: "release-hook", Hook: "install-before-ack"}); err != nil {
		t.Fatalf("通信恢复后无法释放实际ACK hook: %v", err)
	}
	_ = waitSecurityMetaLeader(t, ctx, processes)
	waitSecurityEnforced(t, ctx, processes, string(update.Admin.ActionID), updated.Result.AppliedPosition.Index, 2)
	currentHandles := authenticateAll(t, ctx, processes, key.raw)
	currentLeader := waitSecurityDataLeaderFor(t, ctx, processes, scope)
	read, err := processes[currentLeader].request(ctx, securityProcessMessage{Op: "read-body", Handle: currentHandles[currentLeader], Scope: &scope, EntryID: published.EntryID})
	if err != nil || !bytes.Equal(read.Body, body) {
		t.Fatalf("恢复连接后授权body读取失败: err=%v body=%q", err, read.Body)
	}
}

// TestSecurityPolicyRolloutAcrossRealPartitionLeaders 验证每个真实分区leader安装并签名同一策略rollout后才完成。
func TestSecurityPolicyRolloutAcrossRealPartitionLeaders(t *testing.T) {
	network := newProcessNetwork(t, 3)
	processes := make([]*securityProcess, 3)
	for i := range processes {
		processes[i] = startSecurityProcess(t, network.startJSON(i))
	}
	ctx, cancel := context.WithTimeout(context.Background(), 180*time.Second)
	defer cancel()
	leader := waitSecurityMetaLeader(t, ctx, processes)
	key := newSecurityProcessKey(t)
	clusterResource := meta.Resource{Kind: meta.ResourceCluster, ClusterUID: "m2c-process-cluster"}
	queueUID := queue.QueueUID("m2c-process-policy-queue")
	queueResource := meta.Resource{Kind: meta.ResourceQueue, ClusterUID: "m2c-process-cluster", QueueUID: queueUID}
	role := meta.RoleRecord{ID: "policy-admin", Revision: 1, Grants: []meta.Grant{
		{Permission: meta.PermissionAuditRead, Resource: clusterResource},
		{Permission: meta.PermissionAuditRead, Resource: queueResource},
		{Permission: meta.PermissionClusterConfigure, Resource: clusterResource},
		{Permission: meta.PermissionClusterInspect, Resource: clusterResource},
		{Permission: meta.PermissionCredentialManage, Resource: clusterResource},
		{Permission: meta.PermissionQueueConfigure, Resource: queueResource},
		{Permission: meta.PermissionQueueConsume, Resource: queueResource},
		{Permission: meta.PermissionQueueInspect, Resource: queueResource},
		{Permission: meta.PermissionQueuePublish, Resource: queueResource},
	}}
	credential := securityCredential(t, key, "policy-admin", []meta.RoleID{role.ID})
	bootstrap := meta.BootstrapSecurityInput{Credential: credential, Role: role}
	if got := proposeSecurity(ctx, t, processes[leader], securityProcessMessage{Op: "bootstrap", Bootstrap: &bootstrap}); got.Result.Code != meta.CodeApplied {
		t.Fatalf("策略场景Bootstrap未APPLIED: %+v", got.Result)
	}
	handles := authenticateAll(t, ctx, processes, key.raw)
	definition := meta.QueueDefinition{UID: queueUID, Name: "m2c-process-policy", Revision: 1, Policy: queue.DefaultTaskPolicy(1), RF: 3, LifecycleEpoch: 1,
		Mode: queue.ModeCreating, Partitions: []queue.PartitionUID{"m2c-policy-partition-a", "m2c-policy-partition-b"}}
	definition.Policy.LeaseDuration = 45 * time.Second
	partitions := []meta.PartitionDefinition{
		{UID: "m2c-policy-partition-a", QueueUID: queueUID, OwnerGroupUID: "m2c-policy-owner-a", PlacementEpoch: 1, State: meta.PartitionCreating,
			Replicas: []meta.ReplicaPlacement{{NodeUID: "m2c-node-1", ReplicaID: 1}, {NodeUID: "m2c-node-2", ReplicaID: 2}, {NodeUID: "m2c-node-3", ReplicaID: 3}}},
		{UID: "m2c-policy-partition-b", QueueUID: queueUID, OwnerGroupUID: "m2c-policy-owner-b", PlacementEpoch: 1, State: meta.PartitionCreating,
			Replicas: []meta.ReplicaPlacement{{NodeUID: "m2c-node-1", ReplicaID: 11}, {NodeUID: "m2c-node-2", ReplicaID: 12}, {NodeUID: "m2c-node-3", ReplicaID: 13}}},
	}
	create := meta.Command{Kind: meta.CmdCreateQueue, ClusterUID: "m2c-process-cluster", MetaGroupUID: "m2c-process-meta",
		Admin: fakePrincipalAdmin("create-policy-queue", "client-supplied"), CreateQueue: &meta.CreateQueueInput{Definition: definition, Partitions: partitions}}
	if got := proposeSecurity(ctx, t, processes[leader], securityProcessMessage{Op: "meta-propose", Handle: handles[leader], Command: &create}); got.Result.Code != meta.CodeApplied {
		t.Fatalf("创建双分区队列未APPLIED: %+v", got.Result)
	}
	waitSecurityQueueActive(t, ctx, processes, leader, queueUID)
	scopes := []logcodec.Scope{
		{ClusterUID: "m2c-process-cluster", QueueUID: queueUID, PartitionUID: "m2c-policy-partition-a", OwnerGroupUID: "m2c-policy-owner-a"},
		{ClusterUID: "m2c-process-cluster", QueueUID: queueUID, PartitionUID: "m2c-policy-partition-b", OwnerGroupUID: "m2c-policy-owner-b"},
	}
	partitionLeaders := []int{
		waitSecurityDataLeaderFor(t, ctx, processes, scopes[0]),
		waitSecurityDataLeaderFor(t, ctx, processes, scopes[1]),
	}
	if partitionLeaders[0] == -1 || partitionLeaders[1] == -1 {
		t.Fatal("未发现两个真实分区owner leader")
	}
	// 队列物化会触发 Meta leader 切换和 auth snapshot 刷新；更新前重新绑定真实 leader 的本地 session。
	leader = waitSecurityMetaLeader(t, ctx, processes)
	handles = authenticateAll(t, ctx, processes, key.raw)
	// groups按partition UID升序处理；把排序靠后的真实目标阻塞，确保即使两个leader同PID，前一个目标也能先签名。
	blockedScope := scopes[1]
	blockedIndex := partitionLeaders[1]
	blockedProcess := processes[blockedIndex]
	oldTaskBody := []byte("frozen v1 policy task")
	oldTaskPublish := queue.Command{Kind: queue.CmdPublish, QueueUID: queueUID, PartitionUID: blockedScope.PartitionUID,
		Publish: &queue.PublishInput{Policy: definition.Policy, Envelope: queue.MessageEnvelope{Metadata: queue.EnvelopeMetadata{MessageID: "frozen-v1-task"}, Body: oldTaskBody}}}
	oldTaskPublished := proposeSecurityQueueEventually(ctx, t, blockedProcess, handles[blockedIndex], blockedScope, oldTaskPublish)
	if oldTaskPublished.Code != queue.CodeApplied {
		t.Fatalf("v1策略旧任务Publish未提交: %+v", oldTaskPublished)
	}
	var oldTaskToken queue.TokenHash
	oldTaskToken[0] = 0x33
	oldTaskClaim := queue.Command{Kind: queue.CmdClaim, QueueUID: queueUID, PartitionUID: blockedScope.PartitionUID, EntryID: oldTaskPublished.EntryID, Generation: oldTaskPublished.Generation,
		Claim: &queue.ClaimInput{ExpectedReadySequence: oldTaskPublished.AppliedPosition, TokenHash: oldTaskToken, LeaseDuration: definition.Policy.LeaseDuration}}
	oldTaskClaimed := proposeSecurityQueueEventually(ctx, t, blockedProcess, handles[blockedIndex], blockedScope, oldTaskClaim)
	if oldTaskClaimed.Code != queue.CodeApplied {
		t.Fatalf("v1策略旧任务Claim未提交: %+v", oldTaskClaimed)
	}
	oldTaskRead, err := blockedProcess.request(ctx, securityProcessMessage{Op: "owner-read-task", Scope: &blockedScope, EntryID: oldTaskPublished.EntryID})
	if err != nil || !oldTaskRead.TaskFound || oldTaskRead.Task == nil || oldTaskRead.Task.State != queue.StateLeased || oldTaskRead.Task.Policy.PolicyVersion != 1 || oldTaskRead.Task.LeaseDuration != 45*time.Second || oldTaskRead.Task.Policy.LeaseDuration != 45*time.Second {
		t.Fatalf("无法从真实owner view读取frozen v1 lease: found=%t task=%+v err=%v", oldTaskRead.TaskFound, oldTaskRead.Task, err)
	}
	oldTaskSnapshot := oldTaskRead.Task.Clone()
	if _, err := blockedProcess.request(ctx, securityProcessMessage{Op: "arm-hook", Hook: "policy-observation", HookPartition: blockedScope.PartitionUID, HookAction: "policy-rollout-two-partitions"}); err != nil {
		t.Fatalf("无法在真实分区leader安装策略观察阻塞点: %v", err)
	}
	policy := queue.DefaultTaskPolicy(2)
	policy.LeaseDuration = 60 * time.Second
	beforeTopology := readSecurityLocal(t, ctx, processes[leader], metastore.Query{Kind: metastore.QueryQueueTopology, QueueUID: queueUID})
	if !beforeTopology.Value.Found || beforeTopology.Value.Topology == nil || beforeTopology.Value.Topology.Definition.Mode != queue.ModeActive || beforeTopology.Value.Topology.Definition.Revision < 2 || beforeTopology.Value.Topology.Definition.Policy.PolicyVersion != 1 {
		t.Fatalf("策略更新前队列不处于预期ACTIVE/PolicyVersion=1: %+v", beforeTopology.Value.Topology)
	}
	activeRevision := beforeTopology.Value.Topology.Definition.Revision
	update := meta.Command{Kind: meta.CmdUpdateQueuePolicyRollout, ClusterUID: "m2c-process-cluster", MetaGroupUID: "m2c-process-meta",
		Admin:                    fakePrincipalAdmin("policy-rollout-two-partitions", "client-supplied"),
		UpdateQueuePolicyRollout: &meta.UpdateQueuePolicyRolloutInput{QueueUID: queueUID, ExpectedRevision: activeRevision, Policy: policy}}
	updateResponse, updateErr := processes[leader].request(ctx, securityProcessMessage{Op: "meta-propose", Handle: handles[leader], Command: &update})
	if updateErr != nil {
		rolloutState, rolloutErr := processes[leader].request(ctx, securityProcessMessage{Op: "meta-local-read", Query: &metastore.Query{Kind: metastore.QueryPolicyRollout, ActionID: "policy-rollout-two-partitions"}})
		topologyState, topologyErr := processes[leader].request(ctx, securityProcessMessage{Op: "meta-local-read", Query: &metastore.Query{Kind: metastore.QueryQueueTopology, QueueUID: queueUID}})
		t.Fatalf("真实策略rollout命令失败且不重试UNKNOWN: err=%v diagnostic=%s metaStatus=%+v beforeTopology=%+v afterTopology=%s topologyErr=%v rollout=%s rolloutErr=%v policyVersion=%d",
			updateErr, updateResponse.Diagnostic, updateResponse.MetaStatus, beforeTopology.Value.Topology, topologyState.Value, topologyErr, rolloutState.Value, rolloutErr, policy.PolicyVersion)
	}
	var updateOutcome metaraft.Outcome
	if err := json.Unmarshal(updateResponse.Value, &updateOutcome); err != nil {
		t.Fatalf("解析策略rollout outcome失败: %v", err)
	}
	updated := securityProposalResult{Result: updateOutcome.Result}
	if updated.Result.Code != meta.CodeApplied {
		t.Fatalf("授权策略更新未APPLIED: %+v", updated.Result)
	}
	hook, err := blockedProcess.waitEvent(ctx, "hook", "policy-observation")
	if err != nil {
		t.Fatalf("未命中实际策略观察签名前hook: %v", err)
	}
	if hook.PID != blockedProcess.cmd.Process.Pid {
		t.Fatalf("策略观察hook不是目标Data leader PID: event=%+v pid=%d", hook, blockedProcess.cmd.Process.Pid)
	}
	var observed struct {
		Queue     queue.QueueUID     `json:"Queue"`
		Partition queue.PartitionUID `json:"Partition"`
		Action    meta.ActionID      `json:"Action"`
	}
	if err := json.Unmarshal(hook.Value, &observed); err != nil || observed.Queue != queueUID || observed.Partition != blockedScope.PartitionUID || observed.Action != "policy-rollout-two-partitions" {
		t.Fatalf("hook对应错误rollout: observed=%+v err=%v", observed, err)
	}
	rolloutQuery := metastore.Query{Kind: metastore.QueryPolicyRollout, ActionID: observed.Action}
	rolloutTicker := time.NewTicker(50 * time.Millisecond)
	defer rolloutTicker.Stop()
	var local metaraft.LocalRead
	for {
		local = readSecurityLocal(t, ctx, processes[leader], rolloutQuery)
		if !local.Value.Found || local.Value.PolicyRollout == nil || local.Value.PolicyRollout.Status() != meta.WorkflowPending || len(local.Value.PolicyRollout.Targets) != 2 {
			t.Fatalf("实际目标被阻塞时rollout未保持pending: %+v", local.Value.PolicyRollout)
		}
		blockedFound := false
		unblockedObservationReady := false
		seenTargets := make(map[queue.PartitionUID]struct{}, len(local.Value.PolicyRollout.Targets))
		for _, target := range local.Value.PolicyRollout.Targets {
			if _, exists := seenTargets[target.PartitionUID]; exists {
				t.Fatalf("rollout重复包含partition目标: hook=%+v target=%+v", observed, target)
			}
			seenTargets[target.PartitionUID] = struct{}{}
			if target.PartitionUID == observed.Partition {
				blockedFound = true
				if target.Observation != nil {
					t.Fatalf("实际阻塞的partition在Release前已被错误确认: target=%+v", target)
				}
				continue
			}
			if target.Observation == nil {
				continue
			}
			if meta.VerifyPolicyObservation(*target.Observation) != nil || target.Observation.PolicyDigest != local.Value.PolicyRollout.PolicyDigest || target.Observation.DefinitionRevision != local.Value.PolicyRollout.DefinitionRevision || target.Observation.MetaReadIndex < local.Value.PolicyRollout.CommitPosition.Index {
				t.Fatalf("未阻塞partition的真实签名观察无效: blocked=%s target=%+v workflow=%+v", observed.Partition, target, local.Value.PolicyRollout)
			}
			unblockedObservationReady = true
		}
		if !blockedFound {
			t.Fatalf("rollout缺少实际阻塞的目标: hook=%+v targets=%+v", observed, local.Value.PolicyRollout.Targets)
		}
		missing := local.Value.PolicyRollout.MissingPartitions()
		if unblockedObservationReady && len(missing) == 1 && slices.Contains(missing, observed.Partition) {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatalf("等待未阻塞partition的真实策略观察及精确missing视图超时: hook=%+v missing=%v rollout=%+v: %v", observed, missing, local.Value.PolicyRollout, ctx.Err())
		case <-rolloutTicker.C:
		}
	}
	oldDataStatus := securityDataStatus(t, ctx, blockedProcess, blockedScope)
	oldBootID := blockedProcess.bootID
	killSecurityProcess(t, "policy observation blocked leader", blockedProcess)
	processes[blockedIndex] = startSecurityProcess(t, network.startJSON(blockedIndex))
	leader = waitSecurityMetaLeader(t, ctx, processes)
	newID := waitSecurityCurrentInstance(t, ctx, processes[leader], processes[blockedIndex])
	if newID.BootID == oldBootID {
		t.Fatal("切主恢复后service boot未变化")
	}
	waitSecurityServiceRegistered(t, ctx, processes[leader], newID)
	handles = authenticateAll(t, ctx, processes, key.raw)
	newDataLeader := waitSecurityDataLeaderFor(t, ctx, processes, blockedScope)
	newDataStatus := securityDataStatus(t, ctx, processes[newDataLeader], blockedScope)
	if !newDataStatus.Ready || !newDataStatus.Leader || (newDataLeader == blockedIndex && newDataStatus.RunID == oldDataStatus.RunID && newDataStatus.LeaderSession == oldDataStatus.LeaderSession) {
		t.Fatalf("被Kill的旧partition leader没有形成真实新run/session: old=%+v new=%+v", oldDataStatus, newDataStatus)
	}
	waitSecurityPolicyConverged(t, ctx, processes, observed.Action, 2)
	converged := readSecurityLocal(t, ctx, processes[leader], metastore.Query{Kind: metastore.QueryPolicyRollout, ActionID: observed.Action})
	var newLeaderObservation *meta.PolicyObservation
	for _, target := range converged.Value.PolicyRollout.Targets {
		if target.PartitionUID == blockedScope.PartitionUID {
			newLeaderObservation = target.Observation
		}
	}
	expectedNode := meta.NodeUID(fmt.Sprintf("m2c-node-%d", newDataLeader+1))
	var expectedReplica uint64
	for _, placement := range partitions[1].Replicas {
		if placement.NodeUID == expectedNode {
			expectedReplica = placement.ReplicaID
		}
	}
	if newLeaderObservation == nil || meta.VerifyPolicyObservation(*newLeaderObservation) != nil || newLeaderObservation.BootID == oldBootID || newLeaderObservation.NodeUID != expectedNode || newLeaderObservation.ReplicaID != expectedReplica || newLeaderObservation.RunID != newDataStatus.RunID || newLeaderObservation.LeaderSession != newDataStatus.LeaderSession || newLeaderObservation.PolicyDigest != converged.Value.PolicyRollout.PolicyDigest || newLeaderObservation.DefinitionRevision != converged.Value.PolicyRollout.DefinitionRevision {
		t.Fatalf("切主后partition没有由新boot签出完整观察: observation=%+v rollout=%+v", newLeaderObservation, converged.Value.PolicyRollout)
	}
	newDataLeader = waitSecurityDataLeaderFor(t, ctx, processes, blockedScope)
	oldTaskAfter, err := processes[newDataLeader].request(ctx, securityProcessMessage{Op: "owner-read-task", Scope: &blockedScope, EntryID: oldTaskPublished.EntryID})
	if err != nil || !oldTaskAfter.TaskFound || oldTaskAfter.Task == nil || !reflect.DeepEqual(oldTaskSnapshot, *oldTaskAfter.Task) {
		t.Fatalf("policy v2安装/leader恢复重写了已租v1任务: found=%t err=%v unchanged=%t", oldTaskAfter.TaskFound, err, oldTaskAfter.Task != nil && reflect.DeepEqual(oldTaskSnapshot, *oldTaskAfter.Task))
	}
	newTaskBody := []byte("new v2 policy task")
	newTaskPublish := queue.Command{Kind: queue.CmdPublish, QueueUID: queueUID, PartitionUID: blockedScope.PartitionUID,
		Publish: &queue.PublishInput{Policy: policy, Envelope: queue.MessageEnvelope{Metadata: queue.EnvelopeMetadata{MessageID: "new-v2-task"}, Body: newTaskBody}}}
	newTaskPublished := proposeSecurityQueueEventually(ctx, t, processes[newDataLeader], handles[newDataLeader], blockedScope, newTaskPublish)
	if newTaskPublished.Code != queue.CodeApplied {
		t.Fatalf("切主恢复后v2策略新任务Publish未提交: %+v", newTaskPublished)
	}
	var newTaskToken queue.TokenHash
	newTaskToken[0] = 0x44
	newTaskClaim := queue.Command{Kind: queue.CmdClaim, QueueUID: queueUID, PartitionUID: blockedScope.PartitionUID, EntryID: newTaskPublished.EntryID, Generation: newTaskPublished.Generation,
		Claim: &queue.ClaimInput{ExpectedReadySequence: newTaskPublished.AppliedPosition, TokenHash: newTaskToken, LeaseDuration: policy.LeaseDuration}}
	if result := proposeSecurityQueueEventually(ctx, t, processes[newDataLeader], handles[newDataLeader], blockedScope, newTaskClaim); result.Code != queue.CodeApplied {
		t.Fatalf("真实v2策略新任务Claim未提交: %+v", result)
	}
	newTaskRead, err := processes[newDataLeader].request(ctx, securityProcessMessage{Op: "owner-read-task", Scope: &blockedScope, EntryID: newTaskPublished.EntryID})
	if err != nil || !newTaskRead.TaskFound || newTaskRead.Task == nil || newTaskRead.Task.State != queue.StateLeased || newTaskRead.Task.Policy.PolicyVersion != 2 || newTaskRead.Task.LeaseDuration != 60*time.Second || newTaskRead.Task.Policy.LeaseDuration != 60*time.Second {
		t.Fatalf("新任务未冻结实际v2策略/租约: found=%t task=%+v err=%v", newTaskRead.TaskFound, newTaskRead.Task, err)
	}
}

type securityGeneratedKey struct {
	raw  string
	id   meta.KeyID
	hash [32]byte
}

func newSecurityProcessKey(t *testing.T) securityGeneratedKey {
	t.Helper()
	generated, err := auth.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	id := meta.KeyID(generated.ID())
	hash := generated.Hash()
	raw := generated.Reveal()
	if raw == "" {
		t.Fatal("生成key未返回一次性secret")
	}
	return securityGeneratedKey{raw: raw, id: id, hash: hash}
}

func securityCredential(t *testing.T, key securityGeneratedKey, principal string, roles []meta.RoleID) meta.CredentialRecord {
	t.Helper()
	return meta.CredentialRecord{ID: key.id, SecretHash: key.hash, Principal: principal, Roles: roles, Status: meta.CredentialActive, Revision: 1, SecurityEpoch: 1}
}

func fakePrincipalAdmin(action, principal string) *meta.AdminContext {
	return &meta.AdminContext{ActionID: meta.ActionID(action), Principal: principal, Reason: "真实安全子进程验收", Source: "authorized-api"}
}

type securityProposalResult struct {
	Result meta.Result
	Audit  *meta.AuditRecord
}

func proposeSecurity(ctx context.Context, t *testing.T, process *securityProcess, request securityProcessMessage) securityProposalResult {
	t.Helper()
	response, err := process.request(ctx, request)
	if err != nil {
		t.Fatalf("安全Meta提议失败: op=%s err=%v", request.Op, err)
	}
	var outcome metaraft.Outcome
	if err := json.Unmarshal(response.Value, &outcome); err != nil {
		t.Fatalf("解析Meta outcome失败: %v", err)
	}
	return securityProposalResult{Result: outcome.Result}
}

func proposeSecurityQueue(ctx context.Context, t *testing.T, process *securityProcess, handle string, scope logcodec.Scope, command queue.Command) queue.Result {
	t.Helper()
	response, err := process.request(ctx, securityProcessMessage{Op: "queue-propose", Handle: handle, Scope: &scope, QueueCommand: &command})
	if err != nil {
		t.Fatalf("授权队列提议失败 %s: %v", command.Kind, err)
	}
	var result queue.Result
	if err := json.Unmarshal(response.Value, &result); err != nil {
		t.Fatalf("解析Queue result失败: %v", err)
	}
	return result
}

func proposeSecurityQueueEventually(ctx context.Context, t *testing.T, process *securityProcess, handle string, scope logcodec.Scope, command queue.Command) queue.Result {
	t.Helper()
	for {
		response, err := process.request(ctx, securityProcessMessage{Op: "queue-propose", Handle: handle, Scope: &scope, QueueCommand: &command})
		if err == nil {
			var result queue.Result
			if decodeErr := json.Unmarshal(response.Value, &result); decodeErr != nil {
				t.Fatalf("解析Queue result失败: %v", decodeErr)
			}
			return result
		}
		// 只有明确发生在提议接纳前的拒绝可以安全重试；已接纳结果与UNKNOWN绝不重放。
		if !retryableSecurityQueueAdmission(err, response.AdmissionRejected) {
			t.Fatalf("真实queue请求发生非可重试错误 %s: %v", command.Kind, err)
		}
		select {
		case <-ctx.Done():
			t.Fatalf("queue完整授权metadata未在deadline内可用: %v", ctx.Err())
		case <-time.After(250 * time.Millisecond):
		}
	}
}

func retryableSecurityQueueAdmission(err error, admissionRejected bool) bool {
	if err == nil || !admissionRejected {
		return false
	}
	switch err.Error() {
	case "METADATA_UNAVAILABLE", "AUTHORITY_UNAVAILABLE: 服务实例未完成登记和完整 authority proof 安装", ErrCreationProof.Error(), auth.ErrResourceLimit.Error():
		return true
	default:
		return false
	}
}

func TestSecurityQueueRetryDecision(t *testing.T) {
	tests := []struct {
		name              string
		err               error
		admissionRejected bool
		wantRetry         bool
	}{
		{name: "未接纳ResourceLimit", err: auth.ErrResourceLimit, admissionRejected: true, wantRetry: true},
		{name: "已接纳后ResourceLimit", err: auth.ErrResourceLimit, wantRetry: false},
		{name: "UNKNOWN不重放", err: errors.New("UNKNOWN"), admissionRejected: true, wantRetry: false},
		{name: "权限拒绝不重放", err: auth.ErrPermissionDenied, admissionRejected: true, wantRetry: false},
		{name: "Unauthenticated不重放", err: auth.ErrUnauthenticated, admissionRejected: true, wantRetry: false},
		{name: "未接纳CreationProof", err: ErrCreationProof, admissionRejected: true, wantRetry: true},
		{name: "未标记CreationProof不重放", err: ErrCreationProof, wantRetry: false},
		{name: "未接纳MetadataUnavailable", err: errors.New("METADATA_UNAVAILABLE"), admissionRejected: true, wantRetry: true},
		{name: "未标记MetadataUnavailable不重放", err: errors.New("METADATA_UNAVAILABLE"), wantRetry: false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := retryableSecurityQueueAdmission(test.err, test.admissionRejected); got != test.wantRetry {
				t.Fatalf("retryableSecurityQueueAdmission(%v, admissionRejected=%t)=%t，期望%t", test.err, test.admissionRejected, got, test.wantRetry)
			}
		})
	}
}

func proposeAndAdvanceSecurity(ctx context.Context, t *testing.T, processes []*securityProcess, leader *int, rawKey string, handles *[]string, command meta.Command) {
	t.Helper()
	action := string(command.Admin.ActionID)
	result := proposeSecurity(ctx, t, processes[*leader], securityProcessMessage{Op: "meta-propose", Handle: (*handles)[*leader], Command: &command})
	if result.Result.Code != meta.CodeApplied {
		t.Fatalf("安全epoch命令未APPLIED action=%s: %+v", action, result.Result)
	}
	current := securityMetaStatus(t, ctx, processes[*leader]).AppliedIndex
	_ = current
	// 初始epoch为1，每个独立Role/Credential写入都递增一次；按已提交序号计数保持期望值明确。
	local := readSecurityLocal(t, ctx, processes[*leader], metastore.Query{Kind: metastore.QueryEnforcement, ActionID: meta.ActionID(action)})
	if !local.Value.Found || local.Value.Enforcement == nil {
		t.Fatalf("epoch action=%s缺少typed enforcement: %+v", action, local.Value)
	}
	waitSecurityEnforced(t, ctx, processes, action, result.Result.AppliedPosition.Index, local.Value.Enforcement.SecurityEpoch)
	*leader = waitSecurityMetaLeader(t, ctx, processes)
	*handles = authenticateAll(t, ctx, processes, rawKey)
}

func waitSecurityMetaLeader(t *testing.T, ctx context.Context, processes []*securityProcess) int {
	t.Helper()
	for {
		leader := -1
		count := 0
		ready := true
		for i, process := range processes {
			status := securityMetaStatus(t, ctx, process)
			if !status.Ready || !status.Enabled || status.Fault != nil {
				ready = false
			}
			if status.Leader {
				leader = i
				count++
			}
		}
		if ready && count == 1 {
			return leader
		}
		select {
		case <-ctx.Done():
			t.Fatalf("等待Meta三副本leader超时: %v", ctx.Err())
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func securityMetaStatus(t *testing.T, ctx context.Context, process *securityProcess) metaraft.Status {
	t.Helper()
	response, err := process.request(ctx, securityProcessMessage{Op: "status"})
	if err != nil || response.MetaStatus == nil {
		t.Fatalf("读取Meta状态失败: %v", err)
	}
	return *response.MetaStatus
}

func securityDataStatus(t *testing.T, ctx context.Context, process *securityProcess, scope logcodec.Scope) partition.Status {
	t.Helper()
	response, err := process.request(ctx, securityProcessMessage{Op: "status", Scope: &scope})
	if err != nil || response.DataStatus == nil {
		t.Fatalf("读取目标data副本status失败: %v", err)
	}
	return *response.DataStatus
}

func authenticateAll(t *testing.T, ctx context.Context, processes []*securityProcess, raw string) []string {
	t.Helper()
	handles := make([]string, len(processes))
	for i, process := range processes {
		var lastErr error
		for {
			requestCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
			response, err := process.request(requestCtx, securityProcessMessage{Op: "authenticate", Key: raw})
			cancel()
			if err == nil {
				handles[i] = response.Handle
				break
			}
			lastErr = err
			if !strings.Contains(err.Error(), "AUTHORITY_UNAVAILABLE") && !strings.Contains(err.Error(), "服务实例未完成登记") && !strings.Contains(err.Error(), "EXTERNAL_NOT_READY") {
				t.Fatalf("node%d authenticate出现非就绪错误: %v", i, err)
			}
			select {
			case <-ctx.Done():
				t.Fatalf("node%d真实Authenticate未就绪: %v (last error: %v)", i, ctx.Err(), lastErr)
			case <-time.After(100 * time.Millisecond):
			}
		}
	}
	return handles
}

func waitSecurityQueueActive(t *testing.T, ctx context.Context, processes []*securityProcess, leader int, uid queue.QueueUID) {
	t.Helper()
	scope := logcodec.Scope{ClusterUID: "m2c-process-cluster", QueueUID: uid}
	for {
		_, _ = processes[leader].request(ctx, securityProcessMessage{Op: "reconcile", Scope: &scope})
		query := metastore.Query{Kind: metastore.QueryQueueTopology, QueueUID: uid}
		response, err := processes[leader].request(ctx, securityProcessMessage{Op: "meta-local-read", Query: &query})
		var read metaraft.LocalRead
		if err == nil && json.Unmarshal(response.Value, &read) == nil && read.Value.Found && read.Value.Topology != nil && read.Value.Topology.Definition.Mode == queue.ModeActive {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("Queue无法进入ACTIVE: %v", ctx.Err())
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func waitSecurityDataLeader(t *testing.T, ctx context.Context, processes []*securityProcess, uid queue.QueueUID) int {
	t.Helper()
	scope := logcodec.Scope{ClusterUID: "m2c-process-cluster", QueueUID: uid, PartitionUID: "m2c-process-partition", OwnerGroupUID: "m2c-process-owner"}
	for {
		leader := -1
		for i, process := range processes {
			response, err := process.request(ctx, securityProcessMessage{Op: "status", Scope: &scope})
			if err == nil && response.DataStatus != nil && response.DataStatus.Leader && response.DataStatus.Ready {
				leader = i
			}
		}
		if leader >= 0 {
			return leader
		}
		select {
		case <-ctx.Done():
			t.Fatalf("data leader未ready: %v", ctx.Err())
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func waitSecurityDataLeaderFor(t *testing.T, ctx context.Context, processes []*securityProcess, scope logcodec.Scope) int {
	t.Helper()
	for {
		leader := -1
		for i, process := range processes {
			response, err := process.request(ctx, securityProcessMessage{Op: "status", Scope: &scope})
			if err == nil && response.DataStatus != nil && response.DataStatus.Leader && response.DataStatus.Ready {
				if leader >= 0 {
					t.Fatalf("scope出现多个真实leader: partition=%s leaders=%d,%d", scope.PartitionUID, leader, i)
				}
				leader = i
			}
		}
		if leader >= 0 {
			return leader
		}
		select {
		case <-ctx.Done():
			t.Fatalf("partition %s无ready data leader: %v", scope.PartitionUID, ctx.Err())
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func waitSecurityPolicyConverged(t *testing.T, ctx context.Context, processes []*securityProcess, action meta.ActionID, targets int) {
	t.Helper()
	deadline := time.NewTimer(30 * time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		complete := true
		for _, process := range processes {
			read := readSecurityLocal(t, ctx, process, metastore.Query{Kind: metastore.QueryPolicyRollout, ActionID: action})
			rollout := read.Value.PolicyRollout
			if !read.Value.Found || rollout == nil || len(rollout.Targets) != targets || rollout.Status() != meta.WorkflowConverged || rollout.Validate() != nil {
				complete = false
				continue
			}
			for _, target := range rollout.Targets {
				if target.Observation == nil || meta.VerifyPolicyObservation(*target.Observation) != nil || target.Observation.PolicyDigest != rollout.PolicyDigest || target.Observation.DefinitionRevision != rollout.DefinitionRevision || target.Observation.MetaReadIndex < rollout.CommitPosition.Index {
					complete = false
				}
			}
		}
		if complete {
			return
		}
		select {
		case <-deadline.C:
			securityPolicyRolloutDiagnostics(t, ctx, processes, action)
			t.Fatalf("真实多分区policy rollout在30秒内未收敛: action=%s，逐节点typed状态见前置日志", action)
		case <-ctx.Done():
			securityPolicyRolloutDiagnostics(t, context.Background(), processes, action)
			t.Fatalf("真实多分区policy rollout等待上下文结束: action=%s err=%v，逐节点typed状态见前置日志", action, ctx.Err())
		case <-ticker.C:
		}
	}
}

func securityPolicyRolloutDiagnostics(t *testing.T, ctx context.Context, processes []*securityProcess, action meta.ActionID) string {
	t.Helper()
	for i, process := range processes {
		requestCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		query := metastore.Query{Kind: metastore.QueryPolicyRollout, ActionID: action}
		response, err := process.request(requestCtx, securityProcessMessage{Op: "meta-local-read", Query: &query})
		var read metaraft.LocalRead
		if err == nil {
			err = json.Unmarshal(response.Value, &read)
		}
		statusResponse, statusErr := process.request(requestCtx, securityProcessMessage{Op: "status"})
		pendingQuery := metastore.Query{Kind: metastore.QueryPendingPolicyRollouts}
		pendingResponse, pendingErr := process.request(requestCtx, securityProcessMessage{Op: "meta-local-read", Query: &pendingQuery})
		var pending metaraft.LocalRead
		if pendingErr == nil {
			pendingErr = json.Unmarshal(pendingResponse.Value, &pending)
		}
		var pendingSummary []string
		for _, record := range pending.Value.PendingPolicyRollouts {
			pendingSummary = append(pendingSummary, fmt.Sprintf("%s/rev%d/q%s/defrev%d/targets%d/missing%v", record.ActionID, record.Revision, record.QueueUID, record.DefinitionRevision, len(record.Targets), record.MissingPartitions()))
		}
		var topology metaraft.LocalRead
		if read.Value.PolicyRollout != nil {
			topologyQuery := metastore.Query{Kind: metastore.QueryQueueTopology, QueueUID: read.Value.PolicyRollout.QueueUID}
			topologyResponse, topologyErr := process.request(requestCtx, securityProcessMessage{Op: "meta-local-read", Query: &topologyQuery})
			if topologyErr == nil {
				_ = json.Unmarshal(topologyResponse.Value, &topology)
			}
		}
		var targets strings.Builder
		if record := read.Value.PolicyRollout; record != nil {
			for _, target := range record.Targets {
				if target.Observation == nil {
					fmt.Fprintf(&targets, "[%s/%s obs=nil]", target.PartitionUID, target.OwnerGroupUID)
					continue
				}
				observation := target.Observation
				fmt.Fprintf(&targets, "[%s/%s node=%s replica=%d session=%d read=%d digestMatch=%t defrev=%d verify=%v]", target.PartitionUID, target.OwnerGroupUID, observation.NodeUID, observation.ReplicaID, observation.LeaderSession, observation.MetaReadIndex, observation.PolicyDigest == record.PolicyDigest, observation.DefinitionRevision, meta.VerifyPolicyObservation(*observation))
			}
		}
		status := statusResponse.MetaStatus
		if status == nil {
			t.Logf("policy-node=%d status=nil statusErr=%v statusCause=%s", i, statusErr, statusResponse.Diagnostic)
		} else {
			faultNil := status.Fault == nil
			var faultCode metastore.FaultCode
			var trustedIndex uint64
			var faultCause string
			if status.Fault != nil {
				faultCode = status.Fault.Code
				trustedIndex = status.Fault.LastTrustedIndex
				faultCause = securityFaultCauseChain(status.Fault)
			}
			t.Logf("policy-node=%d leader=%t leaderID=%d enabled=%t ready=%t faultNil=%t faultCode=%s lastTrusted=%d cause=%s commit=%d applied=%d term=%d epoch=%d session=%d", i, status.Leader, status.LeaderID, status.Enabled, status.Ready, faultNil, faultCode, trustedIndex, faultCause, status.CommitIndex, status.AppliedIndex, status.Term, status.Epoch, status.LeaderSession)
		}
		if read.Value.PolicyRollout != nil {
			record := read.Value.PolicyRollout
			version := uint64(0)
			definitionRevision := uint64(0)
			if topology.Value.Topology != nil {
				version = topology.Value.Topology.Definition.Policy.PolicyVersion
				definitionRevision = topology.Value.Topology.Definition.Revision
			}
			t.Logf("policy-node=%d action=%s rev=%d queue=%s workflowDefrev=%d currentDefrev=%d currentVersion=%d digest=%x commit=%d targetCount=%d workflowStatus=%s validate=%v targetDetails=%s", i, record.ActionID, record.Revision, record.QueueUID, record.DefinitionRevision, definitionRevision, version, record.PolicyDigest, record.CommitPosition.Index, len(record.Targets), record.Status(), record.Validate(), targets.String())
		} else {
			t.Logf("policy-node=%d rollout=missing found=%t readErr=%v cause=%s", i, read.Value.Found, err, response.Diagnostic)
		}
		t.Logf("policy-node=%d pendingCount=%d pending=%v pendingErr=%v", i, len(pending.Value.PendingPolicyRollouts), pendingSummary, pendingErr)
		diagnosticCtx, diagnosticCancel := context.WithTimeout(ctx, 3*time.Second)
		diagnosticResponse, diagnosticErr := process.request(diagnosticCtx, securityProcessMessage{Op: "reconcile-policy"})
		t.Logf("policy-node=%d reconcilePolicyDiagnostic=%s err=%v", i, diagnosticResponse.Value, diagnosticErr)
		diagnosticCancel()
		cancel()
	}
	return ""
}

func assertSecurityDataLogUnchanged(t *testing.T, ctx context.Context, process *securityProcess, scope logcodec.Scope, before partition.Status, reason string) {
	t.Helper()
	after := securityDataStatus(t, ctx, process, scope)
	if after.PersistedIndex != before.PersistedIndex || after.Commit != before.Commit || after.Applied != before.Applied {
		t.Fatalf("%s后Data日志状态变化: before(commit=%d applied=%d persisted=%d) after(commit=%d applied=%d persisted=%d)", reason, before.Commit, before.Applied, before.PersistedIndex, after.Commit, after.Applied, after.PersistedIndex)
	}
}

func waitSecurityEnforced(t *testing.T, ctx context.Context, processes []*securityProcess, action string, index, epoch uint64) {
	t.Helper()
	expected := make(map[meta.ServiceInstanceID]struct{}, len(processes))
	for _, process := range processes {
		id := waitSecurityCurrentInstance(t, ctx, processes[0], process)
		expected[id] = struct{}{}
	}
	deadline := time.NewTimer(15 * time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		ready := true
		for _, process := range processes {
			status := securityMetaStatus(t, ctx, process)
			query := metastore.Query{Kind: metastore.QueryEnforcement, ActionID: meta.ActionID(action)}
			response, err := process.request(ctx, securityProcessMessage{Op: "meta-local-read", Query: &query})
			var read metaraft.LocalRead
			if status.AppliedIndex < index || err != nil || json.Unmarshal(response.Value, &read) != nil || !read.Value.Found || read.Value.Enforcement == nil {
				ready = false
				continue
			}
			record := read.Value.Enforcement
			if err := record.Validate(); err != nil || record.ActionID != meta.ActionID(action) || record.SecurityEpoch != epoch || record.CommitPosition.Index != index || record.Status() != meta.WorkflowEnforced || len(record.Targets) != len(processes) {
				ready = false
				continue
			}
			seen := make(map[meta.ServiceInstanceID]struct{}, len(expected))
			for _, target := range record.Targets {
				if _, ok := expected[target.Instance]; !ok {
					ready = false
					break
				}
				seen[target.Instance] = struct{}{}
				if target.Installation(meta.AuthorityManagement) != nil && (target.Installation(meta.AuthorityManagement).SecurityEpoch < epoch || target.Installation(meta.AuthorityManagement).ReadIndex < record.CommitPosition.Index) {
					ready = false
				}
				if target.Stopped != nil && target.Stopped.ReadIndex == 0 {
					ready = false
				}
			}
			if len(seen) != len(expected) {
				ready = false
			}
		}
		if ready {
			return
		}
		select {
		case <-ctx.Done():
			securityEnforcementDiagnostics(t, context.Background(), processes, meta.ActionID(action))
			t.Fatalf("安全enforcement未收敛: %v，逐节点typed状态见前置日志", ctx.Err())
		case <-deadline.C:
			securityEnforcementDiagnostics(t, ctx, processes, meta.ActionID(action))
			t.Fatalf("action=%s安全enforcement未在所有节点达到epoch=%d/index=%d，逐节点typed状态见前置日志", action, epoch, index)
		case <-ticker.C:
		}
	}
}

func securityEnforcementDiagnostics(t *testing.T, ctx context.Context, processes []*securityProcess, action meta.ActionID) {
	t.Helper()
	for i, process := range processes {
		diagnosticCtx, stop := context.WithTimeout(ctx, 4*time.Second)
		diagnostic, diagnosticErr := process.request(diagnosticCtx, securityProcessMessage{Op: "enforcement_diagnostics"})
		stop()
		t.Logf("ENFORCEMENT_DIAG action=%s %s err=%v", action, diagnostic.Diagnostic, diagnosticErr)
		requestCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		statusResponse, statusErr := process.request(requestCtx, securityProcessMessage{Op: "status"})
		query := metastore.Query{Kind: metastore.QueryEnforcement, ActionID: action}
		readResponse, readErr := process.request(requestCtx, securityProcessMessage{Op: "meta-local-read", Query: &query})
		var read metaraft.LocalRead
		if readErr == nil {
			readErr = json.Unmarshal(readResponse.Value, &read)
		}
		status := statusResponse.MetaStatus
		if status == nil {
			t.Logf("enforcement-node=%d status=nil statusErr=%v cause=%s", i, statusErr, statusResponse.Diagnostic)
		} else {
			faultNil := status.Fault == nil
			var faultCode metastore.FaultCode
			var cause string
			var trusted uint64
			if status.Fault != nil {
				faultCode, trusted, cause = status.Fault.Code, status.Fault.LastTrustedIndex, securityFaultCauseChain(status.Fault)
			}
			t.Logf("enforcement-node=%d leader=%t leaderID=%d enabled=%t ready=%t faultNil=%t faultCode=%s trusted=%d cause=%s term=%d commit=%d applied=%d", i, status.Leader, status.LeaderID, status.Enabled, status.Ready, faultNil, faultCode, trusted, cause, status.Term, status.CommitIndex, status.AppliedIndex)
		}
		if read.Value.Enforcement == nil {
			t.Logf("enforcement-node=%d found=%t readErr=%v cause=%s record=nil", i, read.Value.Found, readErr, readResponse.Diagnostic)
		} else {
			record := read.Value.Enforcement
			t.Logf("enforcement-node=%d action=%s rev=%d epoch=%d digest=%x commit=%d status=%s validate=%v targets=%+v", i, record.ActionID, record.Revision, record.SecurityEpoch, record.SecurityDigest, record.CommitPosition.Index, record.Status(), record.Validate(), record.Targets)
		}
		cancel()
	}
}
