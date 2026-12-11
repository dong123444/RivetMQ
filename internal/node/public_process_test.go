package node

import (
	"bufio"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"reflect"
	goruntime "runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"github.com/dong123444/RivetMQ/client"
	"github.com/dong123444/RivetMQ/internal/apicontract"
	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metaraft"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/raftplane"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const publicProcessHelperEnv = "RIVETMQ_PUBLIC_PROCESS_HELPER"

type publicProcessStart struct {
	Base   processStartJSON `json:"base"`
	Public PublicOptions    `json:"public"`
}

type publicProcessMessage struct {
	ID           string                             `json:"id,omitempty"`
	Op           string                             `json:"op,omitempty"`
	Event        string                             `json:"event,omitempty"`
	Error        string                             `json:"error,omitempty"`
	PID          int                                `json:"pid,omitempty"`
	BootID       [16]byte                           `json:"boot_id,omitempty"`
	Start        *publicProcessStart                `json:"start,omitempty"`
	Bootstrap    *meta.BootstrapSecurityInput       `json:"bootstrap,omitempty"`
	Scope        logcodec.Scope                     `json:"scope,omitempty"`
	TransferTo   uint64                             `json:"transfer_to,omitempty"`
	TransferFrom uint64                             `json:"transfer_from,omitempty"`
	TransferTerm uint64                             `json:"transfer_term,omitempty"`
	Result       *meta.Result                       `json:"result,omitempty"`
	MetaStatus   *metaraft.Status                   `json:"meta_status,omitempty"`
	DataStatus   *publicProcessDataStatus           `json:"data_status,omitempty"`
	Service      *publicProcessServiceStatus        `json:"service,omitempty"`
	Subject      meta.ServiceInstanceID             `json:"subject,omitempty"`
	Retirement   *metastore.ServiceRetirementStatus `json:"retirement,omitempty"`
	Diagnostic   string                             `json:"diagnostic,omitempty"`
}

type publicProcessServiceStatus struct {
	Claim              meta.ServiceClaim
	OwnedFingerprint   [32]byte
	PendingAction      meta.ActionID
	PendingFingerprint [32]byte
	ExpectedEpoch      uint64
	ExpectedBoot       [16]byte
}

type publicProcessDataStatus struct {
	ReplicaID uint64   `json:"replica_id"`
	RunID     [16]byte `json:"run_id"`
	Term      uint64   `json:"term"`
	Applied   uint64   `json:"applied"`
	Commit    uint64   `json:"commit"`
	Persisted uint64   `json:"persisted"`
	Enabled   bool     `json:"enabled"`
	Leader    bool     `json:"leader"`
	Ready     bool     `json:"ready"`
	Fault     string   `json:"fault"`
}

type publicProcessHandlerEvent struct {
	kind          string
	deliveryCount uint32
	leaseRevision uint64
	elapsed       time.Duration
	ctxErr        string
}

// TestPublicProcessHelper 在独立 OS 进程内启动真实 Runtime 和公共 TLS listeners。
func TestPublicProcessHelper(t *testing.T) {
	if os.Getenv(publicProcessHelperEnv) != "1" {
		return
	}
	decoder, encoder := json.NewDecoder(bufio.NewReader(os.Stdin)), json.NewEncoder(os.Stdout)
	var first publicProcessMessage
	if err := decoder.Decode(&first); err != nil || first.Start == nil {
		t.Fatalf("读取 public-process 启动输入失败: %v", err)
	}
	options, err := first.Start.Base.options()
	if err != nil {
		t.Fatalf("public-process Node Options 无效: %v", err)
	}
	options.Public = &first.Start.Public
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	runtime, err := Open(ctx, options)
	if err != nil {
		t.Fatalf("public-process Runtime 启动失败: %v", err)
	}
	if err := encoder.Encode(publicProcessMessage{Event: "ready", PID: os.Getpid(), BootID: runtime.BootID()}); err != nil {
		t.Fatalf("发送 public-process ready 失败: %v", err)
	}
	var startHeld bool
	defer func() {
		if startHeld {
			runtime.serviceStartMu.Unlock()
		}
	}()
	for {
		var request publicProcessMessage
		if err := decoder.Decode(&request); err != nil {
			if !errors.Is(err, io.EOF) {
				t.Errorf("读取 public-process 控制消息失败: %v", err)
			}
			return
		}
		response := publicProcessMessage{ID: request.ID}
		switch request.Op {
		case "status":
			status := runtime.MetaStatus()
			response.MetaStatus = &status
		case "enforcement_diagnostics":
			response.Diagnostic = publicProcessEnforcementDiagnostics(ctx, runtime)
		case "hold_service_start":
			if startHeld || runtime.meta.Load() != nil {
				response.Error = "只允许暂停纯 DATA 进程的一次启动"
				break
			}
			runtime.serviceStartMu.Lock()
			startHeld = true
		case "save_service_start":
			if !startHeld {
				response.Error = "启动任务尚未暂停"
				break
			}
			callCtx, stop := context.WithTimeout(ctx, 12*time.Second)
			err := freezePublicProcessServiceStart(callCtx, runtime)
			stop()
			if err != nil {
				response.Error = err.Error()
			}
		case "resume_service_start":
			if !startHeld {
				response.Error = "启动任务尚未暂停"
				break
			}
			runtime.serviceStartMu.Unlock()
			startHeld = false
		case "service_status":
			intent, pending, owned, found, err := runtime.nodeState.ReadCurrent()
			if err != nil {
				response.Error = err.Error()
				break
			}
			response.Service = &publicProcessServiceStatus{}
			if claim := runtime.serviceClaim.Load(); found && claim != nil && *claim == owned.Claim {
				response.Service.Claim = owned.Claim
				response.Service.OwnedFingerprint = owned.ActionFingerprint
			}
			if pending {
				response.Service.PendingAction = intent.Admin.ActionID
				response.Service.PendingFingerprint = intent.Fingerprint
				response.Service.ExpectedEpoch = intent.Command.ExpectedEpoch
				response.Service.ExpectedBoot = intent.Command.ExpectedBootID
			}
		case "service_retirement":
			callCtx, stop := context.WithTimeout(ctx, 3*time.Second)
			proof, err := runtime.readMetaWithID(callCtx, metastore.Query{Kind: metastore.QueryServiceRetirement, Instance: request.Subject}, randomNonce())
			stop()
			if err != nil {
				response.Error = err.Error()
				break
			}
			response.Retirement = proof.Value.ServiceRetirement
		case "data_status":
			group := runtime.group(request.Scope)
			if group == nil {
				response.Error = "目标 partition scope 不存在"
				break
			}
			state := group.runner.Status()
			response.DataStatus = &publicProcessDataStatus{ReplicaID: group.plan.identity.ReplicaID, RunID: state.RunID, Term: state.Term, Applied: state.Applied, Commit: state.Commit, Persisted: state.PersistedIndex, Enabled: state.Enabled, Leader: state.Leader, Ready: state.Ready, Fault: string(state.Fault)}
		case "campaign_data_leader":
			group := runtime.group(request.Scope)
			if group == nil {
				response.Error = "目标 partition scope 不存在"
				break
			}
			state := group.runner.Status()
			localID := group.plan.identity.ReplicaID
			if !state.Enabled || state.Fault != "" || state.Leader || state.Term == 0 || state.Term != request.TransferTerm || state.Applied == 0 || state.Commit < state.Applied || state.PersistedIndex < state.Commit {
				response.Error = "目标 partition follower 状态与观测到的旧 leader term 不一致"
				break
			}
			if request.TransferTo == 0 || request.TransferTo != localID || request.TransferFrom == 0 || request.TransferFrom == localID {
				response.Error = "本地测试选举控制的 From/To replica 无效"
				break
			}
			var isLocalVoter, isSourceVoter bool
			for _, voter := range state.ConfState.Voters {
				if voter == request.TransferTo {
					isLocalVoter = true
				}
				if voter == request.TransferFrom {
					isSourceVoter = true
				}
			}
			if !isLocalVoter || !isSourceVoter {
				response.Error = "本地测试选举控制的 From/To 不在当前 ConfState voters 中"
				break
			}
			campaignCtx, stopCampaign := context.WithTimeout(ctx, 10*time.Second)
			campaignErr := group.runner.Step(campaignCtx, raftpb.Message{Type: raftpb.MsgTimeoutNow, From: request.TransferFrom, To: localID, Term: request.TransferTerm})
			stopCampaign()
			if campaignErr != nil {
				response.Error = campaignErr.Error()
			}
		case "bootstrap":
			if request.Bootstrap == nil {
				response.Error = "BootstrapSecurity 输入缺失"
			} else {
				callCtx, stop := context.WithTimeout(context.Background(), 45*time.Second)
				proposal, proposeErr := runtime.BootstrapSecurity(callCtx, *request.Bootstrap)
				if proposeErr != nil {
					response.Error = proposeErr.Error()
				} else {
					select {
					case outcome, ok := <-proposal.Done:
						if !ok || outcome.Err != nil {
							response.Error = "BootstrapSecurity 提案结果未知"
						} else {
							response.Result = &outcome.Result
						}
					case <-callCtx.Done():
						response.Error = callCtx.Err().Error()
					}
				}
				stop()
			}
		case "close":
			if startHeld {
				runtime.serviceStartMu.Unlock()
				startHeld = false
			}
			closeCtx, stop := context.WithTimeout(context.Background(), 30*time.Second)
			if closeErr := runtime.Close(closeCtx); closeErr != nil {
				response.Error = closeErr.Error()
			}
			stop()
			_ = encoder.Encode(response)
			return
		default:
			response.Error = "未知 public-process 控制操作"
		}
		if err := encoder.Encode(response); err != nil {
			return
		}
	}
}

func freezePublicProcessServiceStart(ctx context.Context, runtime *Runtime) error {
	_, pending, predecessor, found, err := runtime.nodeState.ReadCurrent()
	if err != nil {
		return err
	}
	if pending || !found || predecessor.Claim.Instance.BootID == runtime.bootID {
		return errors.New("缺少唯一的本机持久前代或已有待办启动")
	}
	previous := predecessor.Claim.Instance
	admin := meta.AdminContext{ActionID: securityAction("service-start", meta.ServiceInstanceID{NodeUID: runtime.options.NodeUID, BootID: runtime.bootID}), Principal: "node:" + string(runtime.options.NodeUID), Reason: "统一服务启动"}
	input, err := runtime.PrepareServiceStart(ctx, admin, previous.ServiceEpoch, previous.BootID)
	if err != nil {
		return err
	}
	fingerprint, err := meta.AdminFingerprint(meta.Command{Kind: meta.CmdBeginServiceTakeover, ClusterUID: runtime.options.ClusterUID, MetaGroupUID: runtime.options.MetaGroupUID, Admin: &admin, BeginServiceTakeover: &input})
	if err != nil {
		return err
	}
	return runtime.nodeState.SaveStartIntent(serviceStartIntent{Boot: input.Start.Identity, Command: input, Admin: admin, Fingerprint: fingerprint})
}

type publicProcess struct {
	cmd     *exec.Cmd
	stdin   io.WriteCloser
	encoder *json.Encoder
	writeMu sync.Mutex
	mu      sync.Mutex
	seq     atomic.Uint64
	pending map[string]chan publicProcessMessage
	dead    chan struct{}
	ready   chan publicProcessMessage
	stderr  *securityProcessStderr
	pid     int
	bootID  [16]byte
}

func startPublicProcess(t *testing.T, start publicProcessStart) *publicProcess {
	t.Helper()
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	command := exec.Command(executable, "-test.run=^TestPublicProcessHelper$")
	command.Env = append(os.Environ(), publicProcessHelperEnv+"=1")
	stdin, err := command.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	stdout, err := command.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	stderr := &securityProcessStderr{}
	command.Stderr = stderr
	if err := command.Start(); err != nil {
		t.Fatal(err)
	}
	p := &publicProcess{cmd: command, stdin: stdin, encoder: json.NewEncoder(stdin), pending: make(map[string]chan publicProcessMessage), dead: make(chan struct{}), ready: make(chan publicProcessMessage, 1), stderr: stderr, pid: command.Process.Pid}
	t.Logf("public-process started node=%s pid=%d", start.Base.NodeUID, p.pid)
	go p.read(stdout)
	if err := p.write(publicProcessMessage{Start: &start}); err != nil {
		p.kill(t, "启动消息发送失败")
		t.Fatal(err)
	}
	select {
	case event := <-p.ready:
		if event.Event != "ready" || event.PID != p.pid || event.BootID == ([16]byte{}) {
			p.kill(t, "ready身份无效")
			t.Fatalf("public-process ready 无效: %+v", event)
		}
		p.bootID = event.BootID
	case <-p.dead:
		_ = p.cmd.Wait()
		t.Fatalf("public-process 启动期间退出 pid=%d stderr=%s", p.pid, p.stderr.String())
	case <-time.After(40 * time.Second):
		p.kill(t, "等待 Runtime ready 超时")
		t.Fatalf("public-process Runtime ready 超时 pid=%d stderr=%s", p.pid, p.stderr.String())
	}
	t.Cleanup(func() {
		if p.cmd.ProcessState == nil {
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			_, _ = p.request(ctx, publicProcessMessage{Op: "close"})
			_ = p.stdin.Close()
			_ = p.cmd.Wait()
		}
	})
	return p
}

func (p *publicProcess) read(reader io.Reader) {
	defer close(p.dead)
	decoder := json.NewDecoder(bufio.NewReader(reader))
	for {
		var message publicProcessMessage
		if decoder.Decode(&message) != nil {
			return
		}
		if message.Event == "ready" {
			p.ready <- message
			continue
		}
		p.mu.Lock()
		waiter := p.pending[message.ID]
		delete(p.pending, message.ID)
		p.mu.Unlock()
		if waiter != nil {
			waiter <- message
		}
	}
}

func (p *publicProcess) write(message publicProcessMessage) error {
	p.writeMu.Lock()
	defer p.writeMu.Unlock()
	return p.encoder.Encode(message)
}

func (p *publicProcess) request(ctx context.Context, message publicProcessMessage) (publicProcessMessage, error) {
	if message.ID == "" {
		message.ID = fmt.Sprintf("%d", p.seq.Add(1))
	}
	waiter := make(chan publicProcessMessage, 1)
	p.mu.Lock()
	p.pending[message.ID] = waiter
	p.mu.Unlock()
	if err := p.write(message); err != nil {
		return publicProcessMessage{}, err
	}
	select {
	case response := <-waiter:
		if response.Error != "" {
			return response, errors.New(response.Error)
		}
		return response, nil
	case <-ctx.Done():
		p.mu.Lock()
		delete(p.pending, message.ID)
		p.mu.Unlock()
		return publicProcessMessage{}, ctx.Err()
	case <-p.dead:
		return publicProcessMessage{}, fmt.Errorf("public-process pid=%d 已退出: %s", p.pid, p.stderr.String())
	}
}

func (p *publicProcess) kill(t *testing.T, reason string) {
	t.Helper()
	if p.cmd.ProcessState != nil {
		_ = p.stdin.Close()
		state := p.cmd.ProcessState
		t.Logf("public-process kill not performed reason=%s pid=%d alreadyExited=true exitCode=%d exited=%t", reason, p.pid, state.ExitCode(), state.Exited())
		t.Fatalf("public-process 子进程在显式故障终止前已退出，不能认定本次 Kill 成功: pid=%d", p.pid)
	}
	killErr := p.cmd.Process.Kill()
	_ = p.stdin.Close()
	waitErr := p.cmd.Wait()
	state := p.cmd.ProcessState
	exitCode := -1
	exited := false
	var signal syscall.Signal
	if state != nil {
		exitCode = state.ExitCode()
		exited = state.Exited()
		if status, ok := state.Sys().(syscall.WaitStatus); ok && status.Signaled() {
			signal = status.Signal()
		}
	}
	killErrClass := "none"
	if killErr != nil {
		killErrClass = "other"
		if errors.Is(killErr, os.ErrProcessDone) {
			killErrClass = "already_done"
		}
	}
	waitErrClass := "none"
	if waitErr != nil {
		waitErrClass = "other"
		var exitErr *exec.ExitError
		if errors.As(waitErr, &exitErr) {
			waitErrClass = "exit_error"
		}
	}
	// POSIX 上被信号终止的进程没有正常退出状态，Windows 的 Kill 则产生非零退出码。
	killed := signal == syscall.SIGKILL || goruntime.GOOS == "windows" && exited && exitCode != 0
	if killErr != nil || waitErrClass != "exit_error" || !killed {
		t.Logf("public-process kill unconfirmed reason=%s pid=%d killErrorClass=%s waitErrorClass=%s exitCode=%d exited=%t signal=%s", reason, p.pid, killErrClass, waitErrClass, exitCode, exited, signal)
		t.Fatalf("public-process 无法确认子进程由本次 Kill 终止: pid=%d", p.pid)
	}
	t.Logf("public-process killed reason=%s pid=%d exitCode=%d exited=%t signal=%s", reason, p.pid, exitCode, exited, signal)
}

func TestPublicProcessThreeNodeSDKRecovery(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	network := newProcessNetwork(t, 3)
	public := make([]PublicOptions, 3)
	for i := range public {
		addresses := []string{freeProcessLoopbackAddress(t), freeProcessLoopbackAddress(t), freeProcessLoopbackAddress(t)}
		listener := func(index int) PublicListenerOptions {
			return PublicListenerOptions{ListenAddress: addresses[index], AdvertiseEndpoint: "https://" + addresses[index]}
		}
		public[i] = PublicOptions{Client: listener(0), Admin: listener(1), HTTP: listener(2), Observability: &ObservationOptions{Environment: "m3-process"}}
	}
	starts := make([]publicProcessStart, 3)
	processes := make([]*publicProcess, 3)
	for i := range starts {
		starts[i] = publicProcessStart{Base: network.startJSON(i), Public: public[i]}
		processes[i] = startPublicProcess(t, starts[i])
	}
	waitPublicProcessMetaLeader(t, ctx, processes)
	rootKey, err := auth.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(rootKey.Discard)
	cluster := meta.ClusterUID(starts[0].Base.ClusterUID)
	rootResource := meta.Resource{Kind: meta.ResourceCluster, ClusterUID: cluster}
	queueResource := meta.Resource{Kind: meta.ResourceQueue, ClusterUID: cluster, QueueUID: "public-process-queue"}
	role := meta.RoleRecord{ID: "public-process-root", Revision: 1, Grants: []meta.Grant{
		{Permission: meta.PermissionClusterInspect, Resource: rootResource},
		{Permission: meta.PermissionClusterConfigure, Resource: rootResource},
		{Permission: meta.PermissionCredentialManage, Resource: rootResource},
		{Permission: meta.PermissionAuditRead, Resource: rootResource},
		{Permission: meta.PermissionQueueConfigure, Resource: queueResource},
		{Permission: meta.PermissionQueueInspect, Resource: queueResource},
		{Permission: meta.PermissionQueuePublish, Resource: queueResource},
		{Permission: meta.PermissionQueueConsume, Resource: queueResource},
		{Permission: meta.PermissionQueueRedrive, Resource: queueResource},
		{Permission: meta.PermissionQueueRedriveForce, Resource: queueResource},
		{Permission: meta.PermissionQueueDiscard, Resource: queueResource},
		{Permission: meta.PermissionAuditRead, Resource: queueResource},
	}}
	sort.Slice(role.Grants, func(i, j int) bool {
		left, right := role.Grants[i], role.Grants[j]
		if left.Permission != right.Permission {
			return left.Permission < right.Permission
		}
		if left.Resource.Kind != right.Resource.Kind {
			return left.Resource.Kind < right.Resource.Kind
		}
		if left.Resource.ClusterUID != right.Resource.ClusterUID {
			return left.Resource.ClusterUID < right.Resource.ClusterUID
		}
		return left.Resource.QueueUID < right.Resource.QueueUID
	})
	bootstrap := meta.BootstrapSecurityInput{Credential: meta.CredentialRecord{ID: meta.KeyID(rootKey.ID()), SecretHash: rootKey.Hash(), Principal: "public-process-root", Roles: []meta.RoleID{role.ID}, Status: meta.CredentialActive, Revision: 1, SecurityEpoch: 1}, Role: role}
	leader := publicProcessMetaLeader(t, ctx, processes)
	boot, err := processes[leader].request(ctx, publicProcessMessage{Op: "bootstrap", Bootstrap: &bootstrap})
	if err != nil || boot.Result == nil || boot.Result.Code != meta.CodeApplied {
		t.Fatalf("真实进程 BootstrapSecurity 未提交: result=%+v err=%v", boot.Result, err)
	}
	rawRootKey := rootKey.Reveal()
	admin := newPublicProcessClient(t, starts, rawRootKey)
	defer closePublicProcessClient(t, admin)
	rootAdmin := admin.Admin()
	for {
		if _, describeErr := rootAdmin.DescribeCluster(ctx); describeErr == nil {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("集群经过真实进程 bootstrap 后公共 Admin 未就绪")
		case <-time.After(50 * time.Millisecond):
		}
	}
	waitPublicProcessAuthentication(t, ctx, starts, processes, rawRootKey)
	partitions := make([]client.QueuePartitionPlan, 3)
	for i := range partitions {
		partitions[i] = client.QueuePartitionPlan{PartitionUID: fmt.Sprintf("public-process-p-%d", i), OwnerGroupUID: fmt.Sprintf("public-process-g-%d", i)}
		for offset := range network.peers {
			nodeIndex := (offset + i) % len(network.peers)
			peer := network.peers[nodeIndex]
			partitions[i].Replicas = append(partitions[i].Replicas, client.ReplicaPlacement{NodeUID: peer.NodeUID, ReplicaID: uint64(i*len(network.peers) + offset + 1)})
		}
	}
	basePolicy := queue.DefaultTaskPolicy(1)
	created, createErr := rootAdmin.CreateQueue(ctx, client.CreateQueueInput{QueueUID: "public-process-queue", Name: "public-process-queue", RF: 3, Policy: client.QueuePolicy{MaxDeliveryAttempts: basePolicy.MaxDeliveryAttempts, LeaseDurationNanos: uint64(basePolicy.LeaseDuration), RetryAlgorithm: string(basePolicy.RetryAlgorithm), RetryBaseDelayNanos: uint64(basePolicy.RetryBaseDelay), RetryMultiplier: basePolicy.RetryMultiplier, RetryMaxDelayNanos: uint64(basePolicy.RetryMaxDelay), TerminalResultRetentionNanos: uint64(basePolicy.TerminalResultRetention), RedriveCooldownNanos: uint64(basePolicy.RedriveCooldown), MaxMessageBytes: basePolicy.MaxMessageBytes, PolicyVersion: 1}, Partitions: partitions, ActionID: "public-process-create", Reason: "三 PID SDK 恢复验收"})
	if createErr != nil || created.Outcome != client.OutcomeKnownApplied {
		logPublicProcessWriteDiagnostics(t, ctx, processes, starts, rawRootKey, rootAdmin, "public-process-create")
		t.Fatalf("SDK CreateQueue 未提交: result=%+v err=%v", created, createErr)
	}
	ref := client.QueueRef{UID: "public-process-queue"}
	var description client.QueueDescription
	for {
		description, err = rootAdmin.DescribeQueue(ctx, ref)
		if err == nil && len(description.Partitions) == len(partitions) {
			allReady := true
			for _, route := range description.Partitions {
				allReady = allReady && route.Ready
			}
			if allReady {
				break
			}
		}
		select {
		case <-ctx.Done():
			t.Fatalf("queue 未 ready: %+v err=%v", description, err)
		case <-time.After(75 * time.Millisecond):
		}
	}
	metaLeaderIndex := publicProcessMetaLeader(t, ctx, processes)
	metaLeaderUID := starts[metaLeaderIndex].Base.NodeUID
	// 目标由固定 placement 决定，并避开 Meta leader 与当前 Data leader。
	targetPartition := partitions[0]
	firstRoute := routeForPartition(description, targetPartition.PartitionUID)
	if !firstRoute.Ready || firstRoute.LeaderNodeUID == "" || firstRoute.LeaderTerm == 0 {
		t.Fatalf("本地测试选举控制前第一个 partition route 未就绪: route=%+v", firstRoute)
	}
	var sourceReplica client.ReplicaPlacement
	var targetReplica client.ReplicaPlacement
	for _, replica := range targetPartition.Replicas {
		if replica.NodeUID == firstRoute.LeaderNodeUID {
			sourceReplica = replica
		}
		if replica.NodeUID != metaLeaderUID && replica.NodeUID != firstRoute.LeaderNodeUID {
			targetReplica = replica
		}
	}
	if sourceReplica.NodeUID == "" || sourceReplica.ReplicaID == 0 || targetReplica.NodeUID == "" || targetReplica.ReplicaID == 0 {
		t.Fatalf("RF3 placement 未能确定与 Meta/Data leader 均不同的目标: meta=%s route=%+v replicas=%+v", metaLeaderUID, firstRoute, targetPartition.Replicas)
	}
	sourceIndex, targetIndex := -1, -1
	for i := range starts {
		if starts[i].Base.NodeUID == sourceReplica.NodeUID {
			sourceIndex = i
		}
		if starts[i].Base.NodeUID == targetReplica.NodeUID {
			targetIndex = i
		}
	}
	if sourceIndex < 0 || targetIndex < 0 {
		t.Fatalf("无法将固定 Data leader/source 与选举目标映射到子进程: source=%+v target=%+v", sourceReplica, targetReplica)
	}
	scope := logcodec.Scope{ClusterUID: string(cluster), QueueUID: queue.QueueUID(ref.UID), OwnerGroupUID: queue.OwnerGroupUID(targetPartition.OwnerGroupUID), PartitionUID: queue.PartitionUID(targetPartition.PartitionUID)}
	readDataStatus := func(index int) publicProcessDataStatus {
		statusCtx, cancelStatus := context.WithTimeout(ctx, 2*time.Second)
		defer cancelStatus()
		response, statusErr := processes[index].request(statusCtx, publicProcessMessage{Op: "data_status", Scope: scope})
		if statusErr != nil || response.Error != "" || response.DataStatus == nil {
			t.Fatalf("读取 public-process Data Raft status 失败: node=%s error=%v helperError=%s", starts[index].Base.NodeUID, statusErr, response.Error)
		}
		return *response.DataStatus
	}
	var sourceStatus, targetStatus publicProcessDataStatus
	for {
		sourceStatus = readDataStatus(sourceIndex)
		targetStatus = readDataStatus(targetIndex)
		sourceValid := sourceStatus.ReplicaID == sourceReplica.ReplicaID && sourceStatus.Enabled && sourceStatus.Fault == "" && sourceStatus.Leader && sourceStatus.Ready && sourceStatus.Term == firstRoute.LeaderTerm && sourceStatus.Applied > 0 && sourceStatus.Commit >= sourceStatus.Applied && sourceStatus.Persisted >= sourceStatus.Commit
		targetCaughtUp := targetStatus.ReplicaID == targetReplica.ReplicaID && targetStatus.Enabled && targetStatus.Fault == "" && !targetStatus.Leader && targetStatus.Term == sourceStatus.Term && targetStatus.Applied > 0 && targetStatus.Commit >= sourceStatus.Commit && targetStatus.Applied >= sourceStatus.Applied && targetStatus.Persisted >= sourceStatus.Commit
		if sourceValid && targetCaughtUp {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatalf("本地 MsgTimeoutNow 选举触发前 source/target 状态未满足同 term 与追平条件: route=%+v source=%+v target=%+v", firstRoute, sourceStatus, targetStatus)
		case <-time.After(50 * time.Millisecond):
		}
	}
	// 这里只触发测试中的真实 Raft 选举；MsgTimeoutNow 不代表生产支持 LeaderTransfer。
	t.Logf("public-process test election control partition=%s sourceNode=%s sourceReplica=%d term=%d targetNode=%s targetReplica=%d targetCaughtUp=true productionTransfer=false", targetPartition.PartitionUID, sourceReplica.NodeUID, sourceReplica.ReplicaID, sourceStatus.Term, targetReplica.NodeUID, targetReplica.ReplicaID)
	timeoutNowCtx, cancelTimeoutNow := context.WithTimeout(ctx, 10*time.Second)
	timeoutNowResponse, timeoutNowErr := processes[targetIndex].request(timeoutNowCtx, publicProcessMessage{Op: "campaign_data_leader", Scope: scope, TransferFrom: sourceReplica.ReplicaID, TransferTo: targetReplica.ReplicaID, TransferTerm: sourceStatus.Term})
	cancelTimeoutNow()
	if timeoutNowErr != nil || timeoutNowResponse.Error != "" {
		t.Fatalf("向固定目标提交一次本地 MsgTimeoutNow 测试选举控制失败: source=%+v target=%+v error=%v helperError=%s", sourceStatus, targetStatus, timeoutNowErr, timeoutNowResponse.Error)
	}
	for {
		updated, describeErr := rootAdmin.DescribeQueue(ctx, ref)
		if describeErr == nil {
			updatedRoute := routeForPartition(updated, targetPartition.PartitionUID)
			if updatedRoute.Ready && updatedRoute.LeaderNodeUID == targetReplica.NodeUID && updatedRoute.LeaderTerm > firstRoute.LeaderTerm {
				description = updated
				break
			}
		}
		select {
		case <-ctx.Done():
			t.Fatalf("一次本地 MsgTimeoutNow 后第一个 partition 未由指定副本以新 term 接任: source=%+v target=%+v route=%+v err=%v", sourceStatus, targetStatus, routeForPartition(updated, targetPartition.PartitionUID), describeErr)
		case <-time.After(50 * time.Millisecond):
		}
	}
	followerIndex := (metaLeaderIndex + 1) % len(starts)
	followerEndpoint := client.Endpoint{Client: starts[followerIndex].Public.Client.AdvertiseEndpoint, Admin: starts[followerIndex].Public.Admin.AdvertiseEndpoint}
	followerClient := newPublicProcessClientWithEndpoints(t, starts[followerIndex].Base.CA, []client.Endpoint{followerEndpoint}, starts[followerIndex].Base.ClusterUID, rawRootKey, 5*time.Second)
	followerCluster, followerClusterErr := followerClient.Admin().DescribeCluster(ctx)
	if followerClusterErr != nil {
		t.Fatalf("只配置 Meta follower seed 的 DescribeCluster 失败: %v", followerClusterErr)
	}
	if followerCluster.ClusterUID != starts[0].Base.ClusterUID || followerCluster.MetaLeaderNodeUID != metaLeaderUID || followerCluster.Observation.SourceNodeUID != metaLeaderUID || followerCluster.Observation.ReadIndex == 0 || followerCluster.Observation.AppliedIndex < followerCluster.Observation.ReadIndex {
		t.Fatalf("follower DescribeCluster 未返回真实 Meta leader ReadProof: %+v wantLeader=%s", followerCluster, metaLeaderUID)
	}
	followerQueue, followerQueueErr := followerClient.Admin().DescribeQueue(ctx, ref)
	if followerQueueErr != nil {
		t.Fatalf("只配置 Meta follower seed 的 DescribeQueue 失败: %v", followerQueueErr)
	}
	if len(followerQueue.Partitions) != len(partitions) {
		t.Fatalf("follower DescribeQueue 未返回完整拓扑: %+v", followerQueue)
	}
	followerQueueWire, followerQueueWireErr := rawPublicDescribeQueue(ctx, starts[followerIndex].Public.Admin.AdvertiseEndpoint, starts[followerIndex].Base.CA, starts[followerIndex].Base.ClusterUID, rawRootKey, ref.UID)
	if followerQueueWireErr != nil {
		t.Fatalf("follower seed 的真实 wire DescribeQueue 失败: %v", followerQueueWireErr)
	}
	if followerQueueWire.GetObservation().GetSourceNodeUid() != metaLeaderUID || followerQueueWire.GetObservation().GetReadIndex() == 0 || followerQueueWire.GetObservation().GetAppliedIndex() < followerQueueWire.GetObservation().GetReadIndex() {
		t.Fatalf("follower DescribeQueue 未返回真实 Meta topology proof: %+v wantLeader=%s", followerQueueWire.GetObservation(), metaLeaderUID)
	}
	leaderStatusResponse, leaderStatusErr := processes[metaLeaderIndex].request(ctx, publicProcessMessage{Op: "status"})
	if leaderStatusErr != nil || leaderStatusResponse.MetaStatus == nil || followerCluster.Observation.ObservedTerm != leaderStatusResponse.MetaStatus.Term || followerQueueWire.GetObservation().GetObservedTerm() != leaderStatusResponse.MetaStatus.Term || followerCluster.Observation.CommitIndex < followerCluster.Observation.ReadIndex || followerQueueWire.GetObservation().GetCommitIndex() < followerQueueWire.GetObservation().GetReadIndex() {
		t.Fatalf("follower discovery proof 与真实 Meta leader term/commit 不匹配: clusterObs=%+v queueObs=%+v leaderStatus=%+v err=%v", followerCluster.Observation, followerQueueWire.GetObservation(), leaderStatusResponse.MetaStatus, leaderStatusErr)
	}
	var selectedRoute client.PartitionRoute
	for _, route := range description.Partitions {
		if route.LeaderNodeUID != "" && route.LeaderNodeUID != metaLeaderUID {
			selectedRoute = route
			break
		}
	}
	if selectedRoute.PartitionUID == "" {
		t.Fatalf("测试网络未产生与 Meta leader 不同的 Data leader: meta=%s routes=%+v", metaLeaderUID, description.Partitions)
	}
	if followerQueueWire.GetObservation().GetSourceNodeUid() != metaLeaderUID || selectedRoute.LeaderNodeUID == metaLeaderUID {
		t.Fatalf("目标路径未满足 Meta/Data leader 分离: meta=%s route=%+v", metaLeaderUID, selectedRoute)
	}
	var dataLeaderStart *publicProcessStart
	for i := range starts {
		if starts[i].Base.NodeUID == selectedRoute.LeaderNodeUID {
			if dataLeaderStart != nil {
				t.Fatalf("Data leader node UID 重复: %s", selectedRoute.LeaderNodeUID)
			}
			dataLeaderStart = &starts[i]
		}
	}
	if dataLeaderStart == nil || dataLeaderStart.Public.Admin.AdvertiseEndpoint == "" || dataLeaderStart.Public.Admin.AdvertiseEndpoint == dataLeaderStart.Public.Client.AdvertiseEndpoint {
		t.Fatalf("无法由权威 LeaderNodeUID 找到独立 Admin TLS endpoint: node=%s start=%+v", selectedRoute.LeaderNodeUID, dataLeaderStart)
	}
	dataLeaderWire, dataLeaderErr := rawPublicDescribeQueue(ctx, dataLeaderStart.Public.Admin.AdvertiseEndpoint, dataLeaderStart.Base.CA, dataLeaderStart.Base.ClusterUID, rawRootKey, ref.UID)
	if dataLeaderErr != nil {
		t.Fatalf("Data leader != Meta leader 时 DescribeQueue topology read 失败: %v", dataLeaderErr)
	}
	if dataLeaderWire.GetObservation().GetSourceNodeUid() != metaLeaderUID || dataLeaderWire.GetObservation().GetReadIndex() == 0 || dataLeaderWire.GetObservation().GetCommitIndex() < dataLeaderWire.GetObservation().GetReadIndex() {
		t.Fatalf("Data leader response 未保留 Meta read proof 来源: %+v wantMetaLeader=%s", dataLeaderWire.GetObservation(), metaLeaderUID)
	}
	var localDataObservation *apiv1.Observation
	for _, part := range dataLeaderWire.GetPartitions() {
		if part.GetPartitionUid() == selectedRoute.PartitionUID {
			localDataObservation = part.GetObservation()
			break
		}
	}
	if localDataObservation == nil || localDataObservation.GetSourceNodeUid() != selectedRoute.LeaderNodeUID || localDataObservation.GetOwnerGroupUid() != selectedRoute.OwnerGroupUID || localDataObservation.GetConsistency() != apiv1.Consistency_CONSISTENCY_EVENTUAL || localDataObservation.GetObservedTerm() != selectedRoute.LeaderTerm {
		t.Fatalf("Data leader partition observation 未证明真实本地 group term/source: observation=%+v route=%+v", localDataObservation, selectedRoute)
	}
	// 仅有 queue.publish 的主体不能借 follower ReadMeta 得到 cluster 或 queue 的敏感拓扑。
	limitedRole, limitedRoleErr := rootAdmin.UpsertRole(ctx, client.UpsertRoleInput{RoleID: "public-process-no-inspect", ExpectedRevision: 0,
		Grants: []client.RoleGrant{{Permission: apiv1.AdminPermission_ADMIN_PERMISSION_QUEUE_PUBLISH, ResourceKind: apiv1.AdminResourceKind_ADMIN_RESOURCE_KIND_QUEUE, ResourceUID: ref.UID}}, ActionID: "public-process-no-inspect-role", Reason: "验证只读拓扑权限边界"})
	if limitedRoleErr != nil || limitedRole.Outcome != client.OutcomeKnownApplied {
		t.Fatalf("创建无 inspect 角色失败: result=%+v err=%v", limitedRole, limitedRoleErr)
	}
	waitPublicProcessEnforced(t, ctx, rootAdmin, "public-process-no-inspect-role", processes)
	limitedCredential, limitedCredentialErr := rootAdmin.CreateCredential(ctx, client.CreateCredentialInput{KeyID: "44444444444444444444444444444444", Principal: "public-process-no-inspect", Roles: []string{"public-process-no-inspect"}, ActionID: "public-process-no-inspect-key", Reason: "验证只读拓扑权限边界"})
	if limitedCredentialErr != nil || limitedCredential.Result.Outcome != client.OutcomeKnownApplied {
		t.Fatalf("创建无 inspect 凭据失败: result=%+v err=%v", limitedCredential.Result, limitedCredentialErr)
	}
	waitPublicProcessEnforced(t, ctx, rootAdmin, "public-process-no-inspect-key", processes)
	_, clusterDenied := rawPublicDescribeCluster(ctx, starts[followerIndex].Public.Admin.AdvertiseEndpoint, starts[followerIndex].Base.CA, starts[followerIndex].Base.ClusterUID, limitedCredential.RevealAPIKey())
	if status.Code(clusterDenied) != codes.PermissionDenied {
		t.Fatalf("无 cluster.inspect 权限仍能/不能正确拒绝 DescribeCluster: code=%s err=%v", status.Code(clusterDenied), clusterDenied)
	}
	_, queueDenied := rawPublicDescribeQueue(ctx, starts[followerIndex].Public.Admin.AdvertiseEndpoint, starts[followerIndex].Base.CA, starts[followerIndex].Base.ClusterUID, limitedCredential.RevealAPIKey(), ref.UID)
	if status.Code(queueDenied) != codes.PermissionDenied {
		t.Fatalf("无 queue.inspect 权限仍能/不能正确拒绝 DescribeQueue: code=%s err=%v", status.Code(queueDenied), queueDenied)
	}
	t.Cleanup(func() { closePublicProcessClient(t, followerClient) })
	messages := make([]client.Message, 33)
	partitionByIndex := make(map[uint32]string, len(description.Partitions))
	for _, route := range description.Partitions {
		partitionByIndex[route.Index] = route.PartitionUID
	}
	for i := range messages {
		id := fmt.Sprintf("public-process-message-%02d", i)
		wantIndex := uint32(i % len(description.Partitions))
		if i == 0 {
			wantIndex = selectedRoute.Index
		}
		var routingKey string
		for candidate := uint64(0); ; candidate++ {
			routingKey = fmt.Sprintf("public-process-route-%d", candidate)
			index, indexErr := apicontract.PartitionIndex(id, routingKey, uint32(len(description.Partitions)))
			if indexErr != nil {
				t.Fatalf("计算固定 routing key 分区失败: %v", indexErr)
			}
			if index == wantIndex {
				break
			}
		}
		messages[i] = client.Message{ID: id, RoutingKey: routingKey, Body: []byte(fmt.Sprintf("payload-%02d", i))}
	}
	published, publishErr := admin.Producer().PublishBatch(ctx, ref, messages)
	if publishErr != nil || len(published) != len(messages) {
		t.Fatalf("SDK 33-message batch 未返回完整结果映射: count=%d err=%v", len(published), publishErr)
	}
	seen := make(map[int]bool)
	for i, item := range published {
		if item.InputIndex != i || item.Result.Outcome != client.OutcomeKnownApplied {
			t.Fatalf("batch 输入 ordinal/result 不匹配: index=%d item=%+v", i, item)
		}
		seen[partitionIndex(description, item.Result.Target.PartitionUID)] = true
	}
	if len(seen) < 2 {
		t.Fatalf("消息没有跨真实分区路由: %v", seen)
	}
	for i, item := range published {
		index, indexErr := apicontract.PartitionIndex(messages[i].ID, messages[i].RoutingKey, uint32(len(description.Partitions)))
		if indexErr != nil || item.Result.Target.PartitionUID != partitionByIndex[index] {
			t.Fatalf("消息没有按固定 routingKey 路由: input=%d route=%q expectedPartition=%q actual=%q err=%v", i, messages[i].RoutingKey, partitionByIndex[index], item.Result.Target.PartitionUID, indexErr)
		}
	}
	// 修改队列策略使用权威 definition revision 做 CAS，并验证真实 rollout 与 Meta audit。
	updatedPolicy := client.QueuePolicy{MaxDeliveryAttempts: basePolicy.MaxDeliveryAttempts, LeaseDurationNanos: uint64(basePolicy.LeaseDuration), RetryAlgorithm: string(basePolicy.RetryAlgorithm), RetryBaseDelayNanos: uint64(basePolicy.RetryBaseDelay) + uint64(time.Millisecond), RetryMultiplier: basePolicy.RetryMultiplier, RetryMaxDelayNanos: uint64(basePolicy.RetryMaxDelay), TerminalResultRetentionNanos: uint64(basePolicy.TerminalResultRetention), RedriveCooldownNanos: uint64(basePolicy.RedriveCooldown), MaxMessageBytes: basePolicy.MaxMessageBytes, PolicyVersion: 2}
	policyResult, _, policyErr := rootAdmin.UpdateQueuePolicy(ctx, client.UpdateQueuePolicyInput{Queue: ref, ExpectedRevision: description.DefinitionRevision, Policy: updatedPolicy, ActionID: "public-process-policy-v2", Reason: "三 PID 策略 rollout 验收"})
	if policyErr != nil || policyResult.Outcome != client.OutcomeKnownApplied || policyResult.AuditSequence == 0 {
		t.Fatalf("SDK UpdateQueuePolicy 未提交真实审计: result=%+v err=%v", policyResult, policyErr)
	}
	for {
		rollout, rolloutErr := rootAdmin.GetPolicyRolloutStatus(ctx, ref, "public-process-policy-v2", client.ConsistencyLinearizable, client.PageRequest{Limit: 32})
		if rolloutErr == nil && rollout.Outcome == apiv1.QueryOutcome_QUERY_OUTCOME_OK && rollout.Status.ActionID == "public-process-policy-v2" && rollout.Status.Code == apiv1.AdminWorkflowCode_ADMIN_WORKFLOW_CODE_CONVERGED && rollout.TargetCount == uint32(len(partitions)) && rollout.MissingCount == 0 && len(rollout.PendingPartitionUIDs) == 0 && rollout.CommitPosition.Index != 0 && rollout.DefinitionRevision > description.DefinitionRevision {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatalf("policy rollout 未到 CONVERGED: status=%+v err=%v", rollout, rolloutErr)
		case <-time.After(100 * time.Millisecond):
		}
	}
	policyAudit, auditErr := rootAdmin.GetMetaAudit(ctx, policyResult.AuditSequence, client.ConsistencyLinearizable)
	if auditErr != nil || policyAudit.Audit.ActionID != "public-process-policy-v2" || policyAudit.Audit.Principal != "public-process-root" || policyAudit.Audit.Reason != "三 PID 策略 rollout 验收" || policyAudit.Result.Outcome != client.OutcomeKnownApplied || policyAudit.Position != policyResult.AppliedPosition {
		t.Fatalf("策略 Meta audit 不匹配实际提交: audit=%+v err=%v", policyAudit, auditErr)
	}
	// 撤销独立服务凭据并等待真实 Enforcement 后确认其不能再认证；root fixture 保留运行权限。
	revocable, credentialErr := rootAdmin.CreateCredential(ctx, client.CreateCredentialInput{KeyID: "33333333333333333333333333333333", Principal: "public-process-revoked", Roles: []string{"public-process-root"}, ActionID: "public-process-create-revocable", Reason: "三 PID 凭据撤销验收"})
	if credentialErr != nil || revocable.Result.Outcome != client.OutcomeKnownApplied || revocable.RevealAPIKey() == "" {
		t.Fatalf("创建可撤销服务凭据失败: result=%+v err=%v", revocable.Result, credentialErr)
	}
	// APPLIED 仅证明安全变更提交；下一次写须等三个已登记实例安装对应权限。
	createdEnforcement := waitPublicProcessEnforced(t, ctx, rootAdmin, "public-process-create-revocable", processes)
	if createdEnforcement.TargetCount != uint32(len(processes)) || createdEnforcement.MissingCount != 0 {
		t.Fatalf("创建凭据的安装确认未覆盖三个服务实例: targets=%d missing=%d", createdEnforcement.TargetCount, createdEnforcement.MissingCount)
	}
	revoked, revokeErr := rootAdmin.RevokeCredential(ctx, client.CredentialAdminInput{KeyID: revocable.KeyID, ExpectedRevision: 1, ActionID: "public-process-revoke-service", Reason: "三 PID 凭据撤销验收"})
	if revokeErr != nil || revoked.Outcome != client.OutcomeKnownApplied || revoked.AuditSequence == 0 {
		diagnosticCtx, diagnosticCancel := context.WithTimeout(ctx, 2*time.Second)
		action, actionErr := rootAdmin.GetMetaAction(diagnosticCtx, "public-process-revoke-service", client.ConsistencyLinearizable)
		diagnosticCancel()
		t.Logf("撤销失败后的只读诊断: queryCode=%s outcome=%d code=%s auditSequence=%d appliedIndex=%d", status.Code(actionErr), action.Outcome, action.Result.Code, action.Result.AuditSequence, action.Result.AppliedPosition.Index)
		t.Fatalf("SDK RevokeCredential 未提交: result=%+v err=%v", revoked, revokeErr)
	}
	for {
		workflow, workflowErr := rootAdmin.GetEnforcementStatus(ctx, "public-process-revoke-service", client.ConsistencyLinearizable, client.PageRequest{Limit: 32})
		if workflowErr == nil && workflow.Outcome == apiv1.QueryOutcome_QUERY_OUTCOME_OK && workflow.Status.Code == apiv1.AdminWorkflowCode_ADMIN_WORKFLOW_CODE_ENFORCED && workflow.Status.AppliedIndex != 0 {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatalf("credential revoke 未到 ENFORCED: status=%+v err=%v", workflow, workflowErr)
		case <-time.After(100 * time.Millisecond):
		}
	}
	revokeAudit, revokeAuditErr := rootAdmin.GetMetaAudit(ctx, revoked.AuditSequence, client.ConsistencyLinearizable)
	if revokeAuditErr != nil || revokeAudit.Audit.ActionID != "public-process-revoke-service" || revokeAudit.Audit.Principal != "public-process-root" || revokeAudit.Audit.Reason != "三 PID 凭据撤销验收" || revokeAudit.Result.Outcome != client.OutcomeKnownApplied || revokeAudit.Position != revoked.AppliedPosition {
		t.Fatalf("credential revoke Meta audit 不匹配实际提交: audit=%+v err=%v", revokeAudit, revokeAuditErr)
	}
	revokedClient := newPublicProcessClient(t, starts, revocable.RevealAPIKey())
	if _, authErr := revokedClient.Admin().DescribeCluster(ctx); authErr == nil {
		t.Fatal("已 ENFORCED 撤销的服务凭据仍能认证")
	}
	closePublicProcessClient(t, revokedClient)
	observer := newPublicProcessClient(t, starts, rawRootKey)
	t.Cleanup(func() { closePublicProcessClient(t, observer) })
	// 一个 Delivery 经真实 NACK 增加投递次数但保持 generation 后被 handler 持有；终止其 Data leader，
	// 等 Raft 选出新 leader 后仍使用原 lease token ACK，再验证三节点重启后的终态读取。
	consumer := admin.Consumer()
	t.Logf("public-process consumer starting remaining_ms=%d", time.Until(publicProcessDeadline(ctx)).Milliseconds())
	hold := make(chan *client.Delivery, 1)
	release := make(chan struct{})
	var attempts atomic.Int32
	handlerEvents := make(chan publicProcessHandlerEvent, 4)
	consumerCtx, stopConsumer := context.WithCancel(ctx)
	runDone := make(chan error, 1)
	go func() {
		runDone <- consumer.Run(consumerCtx, ref, func(handlerCtx context.Context, delivery *client.Delivery) error {
			if delivery.Message().ID == messages[0].ID {
				t.Logf("public-process target handler deliveries=%d generation=%d revision=%d ctxDone=%t", delivery.DeliveryCount(), delivery.Generation(), delivery.LeaseRevision(), handlerCtx.Err() != nil)
			}
			if delivery.Message().ID == messages[0].ID && delivery.DeliveryCount() == 1 {
				attempts.Add(1)
				return errors.New("三 PID 验收触发一次可重试 NACK")
			}
			if delivery.Message().ID == messages[0].ID {
				select {
				case hold <- delivery:
				case <-handlerCtx.Done():
					recordPublicProcessHandlerEvent(handlerEvents, "ctx_done_before_hold", delivery, handlerCtx.Err(), time.Time{})
					return handlerCtx.Err()
				}
				heldAt := time.Now()
				select {
				case <-release:
					recordPublicProcessHandlerEvent(handlerEvents, "release", delivery, handlerCtx.Err(), heldAt)
					return nil
				case <-handlerCtx.Done():
					recordPublicProcessHandlerEvent(handlerEvents, "ctx_done_while_held", delivery, handlerCtx.Err(), heldAt)
					return handlerCtx.Err()
				}
			}
			return nil
		})
	}()
	var held *client.Delivery
	select {
	case held = <-hold:
	case runErr := <-runDone:
		t.Logf("public-process consumer returned before hold errorType=%T code=%s attempts=%d", runErr, status.Code(runErr), attempts.Load())
		logPublicProcessConsumerWaitFailure(t, processes, starts, observer.Admin(), published[0])
		t.Fatal("Consumer 在目标重新投递前返回")
	case <-ctx.Done():
		t.Logf("public-process consumer hold timeout attempts=%d", attempts.Load())
		logPublicProcessConsumerWaitFailure(t, processes, starts, observer.Admin(), published[0])
		t.Fatal("Consumer 未在真实 NACK 后重新领取目标消息")
	}
	if held.Generation() != 0 || held.DeliveryCount() != 2 || attempts.Load() != 1 || held.EntryID() != published[0].Result.Entry {
		t.Fatalf("Retryable NACK 后必须保留 entry/generation 并增加投递次数: entry=%+v generation=%d deliveries=%d attempts=%d", held.EntryID(), held.Generation(), held.DeliveryCount(), attempts.Load())
	}
	initialLeaseRevision := held.LeaseRevision()
	for held.LeaseRevision() <= initialLeaseRevision {
		select {
		case <-ctx.Done():
			t.Fatalf("Consumer handler 持有期间没有真实 Renew 推进 lease revision: initial=%d current=%d", initialLeaseRevision, held.LeaseRevision())
		case <-time.After(50 * time.Millisecond):
		}
	}
	var oldRoute client.PartitionRoute
	for {
		observed, discoverErr := observer.Admin().DescribeQueue(ctx, ref)
		if discoverErr == nil {
			candidate := routeForPartition(observed, held.EntryID().PartitionUID)
			if candidate.Ready && candidate.LeaderNodeUID != "" && candidate.LeaderTerm != 0 {
				oldRoute = candidate
				break
			}
		}
		select {
		case <-ctx.Done():
			t.Fatalf("独立 observer 未能在 Renew 后发现目标 DataLeader: route=%+v err=%v", oldRoute, discoverErr)
		case <-time.After(100 * time.Millisecond):
		}
	}
	select {
	case event := <-handlerEvents:
		logPublicProcessHandlerEvent(t, "before-leader-kill", event)
		logPublicProcessObservationEvents(t, processes, starts, held.EntryID().PartitionUID)
		t.Fatalf("Consumer held handler 已在 Data leader 故障前退出，不能再验证旧 lease token ACK: kind=%s ctxErr=%s", event.kind, event.ctxErr)
	default:
	}
	killed := false
	killedIndex := -1
	waitPublicProcessPreFailoverStatus(t, ctx, processes, starts)
	for index, start := range starts {
		if start.Base.NodeUID == oldRoute.LeaderNodeUID {
			logPublicProcessMetaSnapshot(t, "before-data-leader-kill", ctx, processes, starts, observer.Admin(), oldRoute)
			killStarted := time.Now()
			processes[index].kill(t, "Consumer handler 活跃期间终止 Data leader")
			killed = true
			killedIndex = index
			for {
				fresh, discoverErr := observer.Admin().DescribeQueue(ctx, ref)
				if discoverErr == nil {
					freshRoute := routeForPartition(fresh, held.EntryID().PartitionUID)
					if freshRoute.Ready && freshRoute.LeaderNodeUID != oldRoute.LeaderNodeUID {
						t.Logf("public-process data failover oldNode=%s oldTerm=%d newNode=%s newTerm=%d elapsed=%s", oldRoute.LeaderNodeUID, oldRoute.LeaderTerm, freshRoute.LeaderNodeUID, freshRoute.LeaderTerm, time.Since(killStarted))
						logPublicProcessMetaSnapshot(t, "after-data-leader-failover", ctx, processes, starts, observer.Admin(), freshRoute)
						break
					}
				}
				select {
				case <-ctx.Done():
					t.Fatalf("Data leader 未在存活副本上恢复: %v", discoverErr)
				case <-time.After(100 * time.Millisecond):
				}
			}
			break
		}
	}
	if !killed {
		t.Fatalf("找不到目标 Data leader 子进程 %s", oldRoute.LeaderNodeUID)
	}
	close(release)
	select {
	case event := <-handlerEvents:
		logPublicProcessHandlerEvent(t, "after-release", event)
		if event.kind == "ctx_done_before_hold" || event.kind == "ctx_done_while_held" || event.ctxErr != "" {
			logPublicProcessObservationEvents(t, processes, starts, held.EntryID().PartitionUID)
			t.Fatalf("Consumer held handler 已被取消或 release 时上下文已结束，自动 ACK 分支不成立: kind=%s ctxErr=%s deliveryCount=%d leaseRevision=%d elapsed=%s", event.kind, event.ctxErr, event.deliveryCount, event.leaseRevision, event.elapsed)
		}
	case <-ctx.Done():
		t.Fatalf("等待 Consumer held handler 生命周期事件超时: %v", ctx.Err())
	}
	entry := held.EntryID()
	if entry.PartitionUID == "" || held.Generation() != 0 || held.DeliveryCount() != 2 {
		t.Fatalf("重启前 Delivery identity 无效: %+v", held)
	}
	for {
		query, queryErr := observer.Admin().GetTask(ctx, client.QueueTarget{ClusterUID: string(cluster), QueueUID: ref.UID, PartitionUID: entry.PartitionUID, PlacementEpoch: 1}, client.ConsistencyLinearizable, entry)
		if queryErr == nil && query.Task != nil && query.Task.State == apiv1.TaskState_TASK_STATE_COMPLETED {
			break
		}
		select {
		case <-ctx.Done():
			logPublicProcessObservationEvents(t, processes, starts, entry.PartitionUID)
			t.Fatalf("leader failover 后旧 lease token 未能 ACK: task=%+v err=%v", query.Task, queryErr)
		case <-time.After(100 * time.Millisecond):
		}
	}
	taskBaseline := waitPublicProcessBatchCompleted(t, ctx, observer.Admin(), published, messages, nil, "重启前")
	stopConsumer()
	if runErr := <-runDone; !errors.Is(runErr, context.Canceled) {
		t.Fatalf("Consumer.Run 停止结果不符合调用方取消语义: %v", runErr)
	}
	closePublicProcessClient(t, admin)
	oldBootIDs := make([][16]byte, len(processes))
	for i, process := range processes {
		oldBootIDs[i] = process.bootID
	}
	for i, process := range processes {
		if i == killedIndex {
			continue
		}
		ctxClose, cancelClose := context.WithTimeout(context.Background(), 20*time.Second)
		_, closeErr := process.request(ctxClose, publicProcessMessage{Op: "close"})
		cancelClose()
		if closeErr != nil {
			t.Fatalf("优雅关闭 Node %s 失败: %v", starts[i].Base.NodeUID, closeErr)
		}
		_ = process.stdin.Close()
		if err := process.cmd.Wait(); err != nil {
			t.Fatalf("Node %s 退出失败: %v", starts[i].Base.NodeUID, err)
		}
	}
	for i := range starts {
		processes[i] = startPublicProcess(t, starts[i])
		if processes[i].bootID == oldBootIDs[i] {
			t.Fatalf("Node %s 重启后复用了旧 BootID", starts[i].Base.NodeUID)
		}
	}
	postRestartCtx, cancelPostRestart := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancelPostRestart()
	waitPublicProcessBatchCompleted(t, postRestartCtx, observer.Admin(), published, messages, taskBaseline, "三节点重启后持久状态核对")
}

func recordPublicProcessHandlerEvent(events chan<- publicProcessHandlerEvent, kind string, delivery *client.Delivery, ctxErr error, started time.Time) {
	if delivery == nil {
		return
	}
	event := publicProcessHandlerEvent{kind: kind, deliveryCount: delivery.DeliveryCount(), leaseRevision: delivery.LeaseRevision()}
	if !started.IsZero() {
		event.elapsed = time.Since(started)
	}
	if ctxErr != nil {
		event.ctxErr = ctxErr.Error()
	}
	select {
	case events <- event:
	default:
	}
}

func logPublicProcessHandlerEvent(t *testing.T, phase string, event publicProcessHandlerEvent) {
	t.Helper()
	t.Logf("public-process held handler phase=%s kind=%s deliveryCount=%d leaseRevision=%d elapsed=%s ctxErr=%s", phase, event.kind, event.deliveryCount, event.leaseRevision, event.elapsed, event.ctxErr)
}

func waitPublicProcessPreFailoverStatus(t *testing.T, ctx context.Context, processes []*publicProcess, starts []publicProcessStart) {
	t.Helper()
	if len(processes) != len(starts) {
		t.Fatal("故障注入前的进程与启动描述数量不一致")
	}
	for index, process := range processes {
		if process == nil {
			t.Fatalf("故障注入前节点进程缺失: node=%s", starts[index].Base.NodeUID)
		}
		var ready, enabled, requestFailed bool
		fail := func(reason string) {
			stderr := process.stderr.String()
			t.Fatalf("故障注入前节点未就绪: node=%s pid=%d reason=%s ready=%v enabled=%v requestFailed=%v sanitizerFailure=%v dataRace=%v panic=%v", starts[index].Base.NodeUID, process.pid, reason, ready, enabled, requestFailed, strings.Contains(stderr, "ThreadSanitizer:") || strings.Contains(stderr, "failed to restore address"), strings.Contains(stderr, "WARNING: DATA RACE"), strings.Contains(stderr, "panic:") || strings.Contains(stderr, "fatal error:"))
		}
		for {
			select {
			case <-process.dead:
				fail("process_exited")
			default:
			}
			statusCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
			response, err := process.request(statusCtx, publicProcessMessage{Op: "status"})
			cancel()
			requestFailed = err != nil
			ready = response.MetaStatus != nil && response.MetaStatus.Ready
			enabled = response.MetaStatus != nil && response.MetaStatus.Enabled
			if !requestFailed && ready && enabled {
				break
			}
			select {
			case <-ctx.Done():
				fail("deadline")
			case <-time.After(100 * time.Millisecond):
			}
		}
	}
}

func logPublicProcessMetaSnapshot(t *testing.T, phase string, ctx context.Context, processes []*publicProcess, starts []publicProcessStart, admin *client.Admin, route client.PartitionRoute) {
	t.Helper()
	t.Logf("public-process route phase=%s partition=%s node=%s term=%d", phase, route.PartitionUID, route.LeaderNodeUID, route.LeaderTerm)
	for i, process := range processes {
		statusCtx, cancel := context.WithTimeout(ctx, time.Second)
		response, err := process.request(statusCtx, publicProcessMessage{Op: "status"})
		cancel()
		if response.MetaStatus == nil {
			t.Logf("public-process meta status phase=%s node=%s pid=%d statusUnavailable=true errorPresent=%t", phase, starts[i].Base.NodeUID, process.pid, err != nil)
			continue
		}
		state := response.MetaStatus
		t.Logf("public-process meta status phase=%s node=%s pid=%d leader=%t term=%d ready=%t enabled=%t errorPresent=%t", phase, starts[i].Base.NodeUID, process.pid, state.Leader, state.Term, state.Ready, state.Enabled, err != nil)
	}
	clusterCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	description, err := admin.DescribeCluster(clusterCtx)
	cancel()
	if err != nil {
		t.Logf("public-process meta discovery phase=%s unavailable=true errorPresent=true", phase)
		return
	}
	t.Logf("public-process meta discovery phase=%s leader=%s term=%d proofSource=%s proofTerm=%d readIndex=%d targetIsMetaLeader=%t", phase, description.MetaLeaderNodeUID, description.MetaLeaderTerm, description.Observation.SourceNodeUID, description.Observation.ObservedTerm, description.Observation.ReadIndex, description.MetaLeaderNodeUID == route.LeaderNodeUID)
}

func publicProcessDeadline(ctx context.Context) time.Time {
	deadline, _ := ctx.Deadline()
	return deadline
}

func logPublicProcessConsumerWaitFailure(t *testing.T, processes []*publicProcess, starts []publicProcessStart, admin *client.Admin, item client.PublishItemResult) {
	t.Helper()
	// 超时后只用两秒只读诊断；原等待期限及失败判定不变，不输出任务元数据或 token。
	diagnosticCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	query, err := admin.GetTask(diagnosticCtx, item.Result.Target, client.ConsistencyLinearizable, item.Result.Entry)
	t.Logf("public-process target query errorType=%T code=%s outcome=%d taskPresent=%t observedTerm=%d applied=%d commit=%d read=%d", err, status.Code(err), query.Outcome, query.Task != nil, query.Observation.ObservedTerm, query.Observation.AppliedIndex, query.Observation.CommitIndex, query.Observation.ReadIndex)
	if query.Task != nil {
		t.Logf("public-process target state=%d generation=%d deliveries=%d revision=%d retryGeneration=%d retryDelayNs=%d", query.Task.State, query.Task.Generation, query.Task.DeliveryCount, query.Task.LeaseRevision, query.Task.RetryGeneration, query.Task.RetryDelayNanos)
	}
	logPublicProcessObservationEvents(t, processes, starts, item.Result.Target.PartitionUID)
}

func logPublicProcessObservationEvents(t *testing.T, processes []*publicProcess, starts []publicProcessStart, partitionUID string) {
	t.Helper()
	type safeEvent struct {
		Timestamp string `json:"timestamp"`
		NodeUID   string `json:"node_uid"`
		Partition string `json:"partition_uid"`
		Position  struct {
			Index   uint64 `json:"index"`
			Ordinal uint32 `json:"ordinal"`
		} `json:"position"`
		Term       uint64 `json:"term"`
		Operation  string `json:"operation"`
		Result     string `json:"result"`
		DurationNS int64  `json:"duration_ns"`
	}
	allowedOperations := map[string]bool{"claim": true, "claim_batch": true, "renew": true, "ack": true, "nack": true, "raft_apply": true}
	allowedResults := map[string]bool{"applied": true, "rejected": true, "unknown": true, "failed": true, "accepted": true, "not_leader": true, "node_overloaded": true, "apply_backpressure": true, "too_many_waiters": true, "rate_limited": true}
	for i, process := range processes {
		var recent []safeEvent
		scanner := bufio.NewScanner(strings.NewReader(process.stderr.String()))
		for scanner.Scan() {
			var event safeEvent
			if err := json.Unmarshal(scanner.Bytes(), &event); err != nil || event.NodeUID != starts[i].Base.NodeUID || event.Partition != partitionUID || !allowedOperations[event.Operation] || !allowedResults[event.Result] {
				continue
			}
			if len(event.Timestamp) > 64 {
				continue
			}
			recent = append(recent, event)
			if len(recent) > 16 {
				recent = recent[1:]
			}
		}
		for _, event := range recent {
			t.Logf("public-process safe observation timestamp=%q node=%s partition=%s position=%d/%d term=%d operation=%s result=%s duration_ns=%d", event.Timestamp, starts[i].Base.NodeUID, event.Partition, event.Position.Index, event.Position.Ordinal, event.Term, event.Operation, event.Result, event.DurationNS)
		}
	}
}

func waitPublicProcessBatchCompleted(t *testing.T, ctx context.Context, admin *client.Admin, published []client.PublishItemResult, messages []client.Message, baseline []client.TaskView, phase string) []client.TaskView {
	t.Helper()
	for {
		complete := true
		var pending int
		var representativeFailure string
		snapshots := make([]client.TaskView, len(published))
		for i, item := range published {
			query, err := admin.GetTask(ctx, item.Result.Target, client.ConsistencyLinearizable, item.Result.Entry)
			if err != nil || query.Task == nil || query.Task.State != apiv1.TaskState_TASK_STATE_COMPLETED {
				complete = false
				pending++
				if representativeFailure == "" {
					state := "<missing>"
					if query.Task != nil {
						state = query.Task.State.String()
					}
					representativeFailure = fmt.Sprintf("input=%d state=%s entry=%+v err=%v", i, state, item.Result.Entry, err)
				}
				continue
			}
			wantDeliveryCount := uint32(1)
			if i == 0 {
				wantDeliveryCount = 2
			}
			if query.Task.Entry != item.Result.Entry || query.Task.Generation != 0 || (i == 0 && query.Task.DeliveryCount != wantDeliveryCount) || (i != 0 && query.Task.DeliveryCount < wantDeliveryCount) || query.Task.Metadata.MessageID != messages[i].ID || query.Task.Metadata.RoutingKey != messages[i].RoutingKey {
				t.Fatalf("任务持久状态与 Publish/Retry identity 不一致: input=%d task=%+v entry=%+v", i, query.Task, item.Result.Entry)
			}
			snapshots[i] = *query.Task
			snapshots[i].Metadata.Headers = append([]client.Header(nil), query.Task.Metadata.Headers...)
		}
		if complete {
			if baseline != nil {
				if len(baseline) != len(snapshots) {
					t.Fatalf("重启前后 Task baseline 数量变化: before=%d after=%d", len(baseline), len(snapshots))
				}
				for i := range snapshots {
					if !reflect.DeepEqual(snapshots[i], baseline[i]) {
						t.Fatalf("重启改变了已完成 Task 持久状态: input=%d before=%+v after=%+v", i, baseline[i], snapshots[i])
					}
				}
			}
			return snapshots
		}
		select {
		case <-ctx.Done():
			t.Fatalf("阶段 %q：33 个消息任务未全部持久化为 COMPLETED，ctxErr=%v checked=%d remaining=%d representativeFailure={%s}", phase, ctx.Err(), len(published)-pending, pending, representativeFailure)
		case <-time.After(150 * time.Millisecond):
		}
	}
}

func newPublicProcessClient(t *testing.T, starts []publicProcessStart, key string) *client.Client {
	t.Helper()
	seeds := make([]client.Endpoint, len(starts))
	for i, start := range starts {
		seeds[i] = client.Endpoint{Client: start.Public.Client.AdvertiseEndpoint, Admin: start.Public.Admin.AdvertiseEndpoint}
	}
	return newPublicProcessClientWithEndpoints(t, starts[0].Base.CA, seeds, starts[0].Base.ClusterUID, key, 5*time.Second)
}

func newPublicProcessClientWithEndpoints(t *testing.T, caPEM []byte, seeds []client.Endpoint, clusterUID, key string, rpcTimeout time.Duration) *client.Client {
	t.Helper()
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(caPEM) {
		t.Fatal("无法加载自有测试 CA")
	}
	created, err := client.New(client.Config{Seeds: seeds, ClusterUID: clusterUID, APIKey: key, TLS: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS13}, MaxInflight: 32, ClaimSlots: 2, ExecutionSlots: 8, RPCTimeout: rpcTimeout, DiscoveryTimeout: 20 * time.Second, ResolveTimeout: 10 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	return created
}

func waitPublicProcessAuthentication(t *testing.T, ctx context.Context, starts []publicProcessStart, processes []*publicProcess, key string) {
	t.Helper()
	for {
		ready := true
		for i, start := range starts {
			statusCtx, statusCancel := context.WithTimeout(ctx, time.Second)
			statusResponse, statusErr := processes[i].request(statusCtx, publicProcessMessage{Op: "status"})
			statusCancel()
			if statusErr != nil || statusResponse.MetaStatus == nil {
				ready = false
				continue
			}
			metricsCtx, metricsCancel := context.WithTimeout(ctx, time.Second)
			err := rawPublicMetricsReady(metricsCtx, start.Public.HTTP.AdvertiseEndpoint, start.Base.CA, key)
			metricsCancel()
			if err != nil {
				ready = false
			}
		}
		if ready {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("root bootstrap 尚未在每个 public Admin endpoint 安装并认证: %v", ctx.Err())
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func rawPublicMetricsReady(ctx context.Context, endpoint string, caPEM []byte, key string) error {
	parsed, err := url.Parse(endpoint)
	if err != nil || parsed.Scheme != "https" || parsed.Host == "" {
		return fmt.Errorf("invalid metrics TLS endpoint")
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(caPEM) {
		return fmt.Errorf("invalid test CA")
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint+"/metrics", nil)
	if err != nil {
		return err
	}
	request.Header.Set("Authorization", "Bearer "+key)
	transport := &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS13}}
	defer transport.CloseIdleConnections()
	response, err := (&http.Client{Transport: transport, Timeout: time.Second}).Do(request)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	body, err := io.ReadAll(io.LimitReader(response.Body, 64*1024+1))
	if err != nil {
		return err
	}
	if len(body) > 64*1024 {
		return fmt.Errorf("metrics body exceeds test limit")
	}
	if response.StatusCode != http.StatusOK {
		return fmt.Errorf("metrics status %d", response.StatusCode)
	}
	return nil
}

func rawPublicDescribeCluster(ctx context.Context, endpoint string, caPEM []byte, clusterUID, key string) (*apiv1.DescribeClusterResponse, error) {
	var response *apiv1.DescribeClusterResponse
	err := rawPublicAdminCall(ctx, endpoint, caPEM, key, func(callCtx context.Context, stub apiv1.AdminClient) error {
		var callErr error
		response, callErr = stub.DescribeCluster(callCtx, &apiv1.DescribeClusterRequest{ClusterUid: clusterUID})
		return callErr
	})
	return response, err
}

func rawPublicDescribeQueue(ctx context.Context, endpoint string, caPEM []byte, clusterUID, key, queueUID string) (*apiv1.DescribeQueueResponse, error) {
	var response *apiv1.DescribeQueueResponse
	err := rawPublicAdminCall(ctx, endpoint, caPEM, key, func(callCtx context.Context, stub apiv1.AdminClient) error {
		var callErr error
		response, callErr = stub.DescribeQueue(callCtx, &apiv1.DescribeQueueRequest{ClusterUid: clusterUID, QueueUid: queueUID})
		return callErr
	})
	return response, err
}

func rawPublicAdminCall(ctx context.Context, endpoint string, caPEM []byte, key string, call func(context.Context, apiv1.AdminClient) error) error {
	parsed, err := url.Parse(endpoint)
	if err != nil || parsed.Scheme != "https" || parsed.Host == "" {
		return fmt.Errorf("invalid TLS endpoint")
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(caPEM) {
		return fmt.Errorf("invalid test CA")
	}
	connection, err := grpc.NewClient(parsed.Host, grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS13})))
	if err != nil {
		return err
	}
	defer connection.Close()
	callCtx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	callCtx = metadata.AppendToOutgoingContext(callCtx, "authorization", "Bearer "+key)
	return call(callCtx, apiv1.NewAdminClient(connection))
}

func publicProcessEnforcementDiagnostics(ctx context.Context, r *Runtime) string {
	var result strings.Builder
	status := r.MetaStatus()
	fmt.Fprintf(&result, "node=%s meta_enabled=%t meta_ready=%t meta_leader=%d meta_applied=%d registered=%t management=%t data=%t", r.options.NodeUID, status.Enabled, status.Ready, status.LeaderID, status.AppliedIndex, r.registered.Load(), r.authInstalled.Load(), r.dataAuthorityInstalled.Load())
	if status.Fault != nil {
		for cause := error(status.Fault); cause != nil; cause = errors.Unwrap(cause) {
			fmt.Fprintf(&result, " fault=%v", cause)
		}
	}
	claim := r.serviceClaim.Load()
	if claim == nil {
		return result.String()
	}
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	service, err := r.readMetaWithID(ctx, metastore.Query{Kind: metastore.QueryService, Instance: claim.Instance}, randomNonce())
	if instance := service.Value.Service; instance != nil {
		fmt.Fprintf(&result, " registration_at=%d management_confirmed=%t data_confirmed=%t", instance.RegisteredPosition.Index, instance.Installation(meta.AuthorityManagement) != nil, instance.Installation(meta.AuthorityData) != nil)
	} else {
		fmt.Fprintf(&result, " registration_found=false registration_err=%v", err)
	}
	var action meta.ActionID
	var requestErr error
	select {
	case r.ownDataGrantSlot <- struct{}{}:
		if pending := r.pendingOwnDataGrant; pending != nil {
			action = pending.Admin.ActionID
			requestErr = pending.Error
		}
		<-r.ownDataGrantSlot
	default:
		fmt.Fprint(&result, " grant_worker_busy=true")
	}
	if action != "" {
		proof, err := r.readMetaWithID(ctx, metastore.Query{Kind: metastore.QueryAction, ActionID: action}, randomNonce())
		fmt.Fprintf(&result, " original_grant_action=%s original_grant_found=%t original_grant_err=%v request_err=%v", action, proof.Value.Found, err, requestErr)
	}
	proof, err := r.readAuthority(ctx, randomNonce(), raftplane.AuthorityRequest{Claim: *claim, Use: meta.AuthorityManagement, Instance: claim.Instance, PublicKey: claim.PublicKey})
	var plan *metastore.ServiceDataPlan
	if proof.Value.AuthSnapshot != nil {
		plan = proof.Value.AuthSnapshot.DataPlan
	}
	if plan != nil && plan.Grant != nil {
		fmt.Fprintf(&result, " active_grant_epoch=%d targets=%d observed_positions=%v", plan.Grant.SecurityEpoch, len(plan.Ledger.Targets), plan.Ledger.ObservedPositions)
	} else {
		fmt.Fprintf(&result, " active_grant_missing=true plan_err=%v", err)
	}
	return result.String()
}

func waitPublicProcessEnforced(t *testing.T, ctx context.Context, admin *client.Admin, actionID string, processes []*publicProcess) client.EnforcementStatus {
	t.Helper()
	for {
		workflow, err := admin.GetEnforcementStatus(ctx, actionID, client.ConsistencyLinearizable, client.PageRequest{Limit: 32})
		if err == nil && workflow.Outcome == apiv1.QueryOutcome_QUERY_OUTCOME_OK && workflow.Status.ActionID == actionID && workflow.Status.Code == apiv1.AdminWorkflowCode_ADMIN_WORKFLOW_CODE_ENFORCED && workflow.Status.AppliedIndex != 0 {
			return workflow
		}
		select {
		case <-ctx.Done():
			for _, process := range processes {
				diag, stop := context.WithTimeout(context.Background(), 4*time.Second)
				response, diagErr := process.request(diag, publicProcessMessage{Op: "enforcement_diagnostics"})
				stop()
				t.Logf("ENFORCEMENT_DIAG action=%s pid=%d %s err=%v", actionID, process.pid, response.Diagnostic, diagErr)
			}
			t.Fatalf("action %s 的权限尚未安装: status=%+v err=%v", actionID, workflow, err)
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func logPublicProcessWriteDiagnostics(t *testing.T, ctx context.Context, processes []*publicProcess, starts []publicProcessStart, key string, admin *client.Admin, actionID string) {
	t.Helper()
	for i, process := range processes {
		statusCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		response, statusErr := process.request(statusCtx, publicProcessMessage{Op: "status"})
		cancel()
		var state any
		if response.MetaStatus != nil {
			state = *response.MetaStatus
		}
		t.Logf("安全诊断 node=%s pid=%d publicAdmin=%s metaStatus=%+v statusErr=%v", starts[i].Base.NodeUID, process.pid, starts[i].Public.Admin.AdvertiseEndpoint, state, statusErr)
		seed := client.Endpoint{Client: starts[i].Public.Client.AdvertiseEndpoint, Admin: starts[i].Public.Admin.AdvertiseEndpoint}
		direct := newPublicProcessClientWithEndpoints(t, starts[i].Base.CA, []client.Endpoint{seed}, starts[i].Base.ClusterUID, key, 2*time.Second)
		description, describeErr := direct.Admin().DescribeCluster(ctx)
		closePublicProcessClient(t, direct)
		t.Logf("安全诊断 node=%s DescribeCluster cluster=%s metaLeader=%s term=%d err=%v", starts[i].Base.NodeUID, description.ClusterUID, description.MetaLeaderNodeUID, description.MetaLeaderTerm, describeErr)
	}
	action, actionErr := admin.GetMetaAction(ctx, actionID, client.ConsistencyLinearizable)
	t.Logf("失败写入权威 action 查询 action=%s outcome=%d code=%d sequence=%d applied=%+v err=%v", actionID, action.Outcome, action.Result.Code, action.Result.AuditSequence, action.Result.AppliedPosition, actionErr)
	if actionErr == nil && action.Result.AuditSequence != 0 {
		audit, auditErr := admin.GetMetaAudit(ctx, action.Result.AuditSequence, client.ConsistencyLinearizable)
		t.Logf("失败写入权威 audit 查询 action=%s sequence=%d principal=%s reason=%s operation=%s position=%+v err=%v", audit.Audit.ActionID, audit.Audit.Sequence, audit.Audit.Principal, audit.Audit.Reason, audit.Audit.Operation, audit.Position, auditErr)
	}
}

func closePublicProcessClient(t *testing.T, c *client.Client) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := c.Close(ctx); err != nil {
		t.Errorf("关闭 SDK 失败: %v", err)
	}
}

func waitPublicProcessMetaLeader(t *testing.T, ctx context.Context, processes []*publicProcess) int {
	t.Helper()
	for {
		for i, process := range processes {
			response, err := process.request(ctx, publicProcessMessage{Op: "status"})
			if err == nil && response.MetaStatus != nil && response.MetaStatus.Leader && response.MetaStatus.Ready && response.MetaStatus.Enabled {
				return i
			}
		}
		select {
		case <-ctx.Done():
			t.Fatal("三 PID 集群没有选出 Meta leader")
		case <-time.After(50 * time.Millisecond):
		}
	}
}

func publicProcessMetaLeader(t *testing.T, ctx context.Context, processes []*publicProcess) int {
	return waitPublicProcessMetaLeader(t, ctx, processes)
}

func partitionIndex(description client.QueueDescription, uid string) int {
	for _, route := range description.Partitions {
		if route.PartitionUID == uid {
			return int(route.Index)
		}
	}
	return -1
}

func routeForPartition(description client.QueueDescription, uid string) client.PartitionRoute {
	for _, route := range description.Partitions {
		if route.PartitionUID == uid {
			return route
		}
	}
	return client.PartitionRoute{}
}
