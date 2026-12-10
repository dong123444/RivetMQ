package node

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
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
	"github.com/dong123444/RivetMQ/internal/storage"
)

const batchProcessHelperEnv = "RIVETMQ_BATCH_PROCESS_HELPER"

// batchProcessMessage 是批次真实进程测试自己的扩展协议，不改动旧安全进程协议。
type batchProcessMessage struct {
	ID                string                  `json:"id,omitempty"`
	Op                string                  `json:"op,omitempty"`
	Event             string                  `json:"event,omitempty"`
	Error             string                  `json:"error,omitempty"`
	Start             *processStartJSON       `json:"start,omitempty"`
	Security          *securityProcessMessage `json:"security,omitempty"`
	Batch             *queue.BatchCommand     `json:"batch,omitempty"`
	Handle            string                  `json:"handle,omitempty"`
	MessageID         string                  `json:"message_id,omitempty"`
	EntryID           queue.EntryID           `json:"entry_id,omitempty"`
	Scope             *logcodec.Scope         `json:"scope,omitempty"`
	Enabled           *bool                   `json:"enabled,omitempty"`
	Value             json.RawMessage         `json:"value,omitempty"`
	PID               int                     `json:"pid,omitempty"`
	BootID            [16]byte                `json:"boot_id,omitempty"`
	SecurityResponse  *securityProcessMessage `json:"security_response,omitempty"`
	AdmissionError    string                  `json:"admission_error,omitempty"`
	AdmissionRejected bool                    `json:"admission_rejected,omitempty"`
	PolicyReady       bool                    `json:"policy_ready,omitempty"`
	DataServing       bool                    `json:"data_serving,omitempty"`
	BatchOutcome      *batchProcessOutcome    `json:"batch_outcome,omitempty"`
	ReplicaFacts      *partition.ReplicaFacts `json:"replica_facts,omitempty"`
	ReplicaFactsRetry bool                    `json:"replica_facts_retry,omitempty"`
	Phase             string                  `json:"phase,omitempty"`
}

type batchProcessOutcome struct {
	Result queue.BatchResult `json:"result"`
	Err    string            `json:"err,omitempty"`
}

type batchProcessRequestResult struct {
	response batchProcessMessage
	err      error
}

type batchProcess struct {
	cmd      *exec.Cmd
	stdin    io.WriteCloser
	encoder  *json.Encoder
	writeMu  sync.Mutex
	mu       sync.Mutex
	sequence atomic.Uint64
	pending  map[string]chan batchProcessMessage
	events   chan batchProcessMessage
	dead     chan struct{}
	stderr   *securityProcessStderr
	waitOnce sync.Once
	waitErr  error
	finished bool
	exitCode int
	nodeUID  string
}

type batchArmCreationGate struct {
	original partition.CreationGate
	armed    *atomic.Bool
	holdIO   *atomic.Bool
}

func (g batchArmCreationGate) Admit(admission partition.CreationAdmission, appendEntry func() error) error {
	return g.original.Admit(admission, func() error {
		if err := appendEntry(); err != nil {
			return err
		}
		if g.armed.CompareAndSwap(true, false) {
			g.holdIO.Store(true)
		}
		return nil
	})
}

// TestBatchProcessHelper 在独立真实 PID 中启动一个节点并处理私有批次协议。
func TestBatchProcessHelper(t *testing.T) {
	if os.Getenv(batchProcessHelperEnv) != "1" {
		return
	}
	decoder := json.NewDecoder(bufio.NewReader(os.Stdin))
	encoder := json.NewEncoder(os.Stdout)
	var start batchProcessMessage
	if err := decoder.Decode(&start); err != nil || start.Start == nil {
		t.Fatalf("批次 helper 启动消息无效：%v", err)
	}
	options, err := start.Start.options()
	if err != nil {
		t.Fatalf("批次 helper Options 无效：%v", err)
	}
	var holdIO atomic.Bool
	var armIO atomic.Bool
	var ioReleaseOnce sync.Once
	ioRelease := make(chan struct{})
	var outputMu sync.Mutex
	write := func(message batchProcessMessage) {
		outputMu.Lock()
		defer outputMu.Unlock()
		_ = encoder.Encode(message)
	}
	previousOpenPartition := openPartition
	openPartition = func(partitionOptions partition.Options) (*partition.Runner, error) {
		previousHook := partitionOptions.Hook
		if partitionOptions.CreationGate != nil {
			partitionOptions.CreationGate = batchArmCreationGate{original: partitionOptions.CreationGate, armed: &armIO, holdIO: &holdIO}
		}
		partitionOptions.ManualTicks = true
		partitionOptions.Hook = func(point storage.Point) error {
			if point == storage.BeforeDBCommit && holdIO.CompareAndSwap(true, false) {
				write(batchProcessMessage{Event: "native-io-entered", PID: os.Getpid()})
				<-ioRelease
			}
			if previousHook != nil {
				return previousHook(point)
			}
			return nil
		}
		return previousOpenPartition(partitionOptions)
	}
	runtime, err := Open(context.Background(), options)
	if err != nil {
		t.Fatalf("批次 helper Runtime.Open 失败：%v", err)
	}
	tickCtx, stopTicks := context.WithCancel(context.Background())
	var ticksEnabled atomic.Bool
	ticksEnabled.Store(true)
	var tickMu sync.Mutex
	var tickWG sync.WaitGroup
	tickWG.Add(1)
	go func() {
		defer tickWG.Done()
		ticker := time.NewTicker(35 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-tickCtx.Done():
				return
			case <-ticker.C:
				tickMu.Lock()
				if ticksEnabled.Load() {
					runtime.groupsMu.RLock()
					groups := make([]*managedGroup, 0, len(runtime.groups))
					for _, group := range runtime.groups {
						if !group.closed {
							groups = append(groups, group)
						}
					}
					runtime.groupsMu.RUnlock()
					for _, group := range groups {
						tickCtx, tickCancel := context.WithTimeout(tickCtx, 250*time.Millisecond)
						_ = group.runner.Tick(tickCtx)
						tickCancel()
					}
				}
				tickMu.Unlock()
			}
		}
	}()
	defer func() {
		stopTicks()
		tickWG.Wait()
		closeCtx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		_ = runtime.Close(closeCtx)
	}()
	write(batchProcessMessage{Event: "ready", PID: os.Getpid(), BootID: runtime.BootID()})
	hooks := &securityProcessHooks{armed: make(map[string]securityProcessHookArm), waiting: make(map[string][]chan struct{}), encoder: json.NewEncoder(batchProcessJSONWriter{write: write})}
	sessions := make(map[string]auth.Session)
	var sessionsMu sync.Mutex
	var sequence uint64
	var workers sync.WaitGroup
	for {
		var request batchProcessMessage
		if err := decoder.Decode(&request); err != nil {
			if !errors.Is(err, io.EOF) {
				t.Errorf("读取批次 helper 命令失败：%v", err)
			}
			return
		}
		switch request.Op {
		case "close":
			go func(request batchProcessMessage) {
				closeCtx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
				defer cancel()
				closeErr := runtime.Close(closeCtx)
				workers.Wait()
				stopTicks()
				tickWG.Wait()
				response := batchProcessMessage{ID: request.ID, PID: os.Getpid()}
				if closeErr != nil {
					response.Error = closeErr.Error()
				}
				write(response)
			}(request)
			// Close 期间继续读取release-io等控制，等待真正完成后由 stdin EOF 退出。
		case "release-io":
			ioReleaseOnce.Do(func() { close(ioRelease) })
			write(batchProcessMessage{ID: request.ID})
		case "arm-io":
			armIO.Store(true)
			write(batchProcessMessage{ID: request.ID})
		case "manual-ticks":
			tickMu.Lock()
			ticksEnabled.Store(request.Enabled != nil && *request.Enabled)
			tickMu.Unlock()
			write(batchProcessMessage{ID: request.ID})
		case "replica-facts":
			response := batchProcessMessage{ID: request.ID, PID: os.Getpid()}
			if request.Scope == nil {
				response.Error = "读取ReplicaFacts需要真实scope"
				write(response)
				continue
			}
			group := runtime.group(*request.Scope)
			if !runtime.isGroupOpen(group) {
				response.Error = "目标owner group未管理"
				write(response)
				continue
			}
			factsCtx, factsCancel := context.WithTimeout(context.Background(), 5*time.Second)
			facts, factsErr := group.runner.ReplicaFacts(factsCtx)
			factsCancel()
			status := group.runner.Status()
			response.SecurityResponse = &securityProcessMessage{DataStatus: &status}
			if factsErr != nil {
				response.Error = factsErr.Error()
				response.ReplicaFactsRetry = errors.Is(factsErr, partition.ErrNotReady) || errors.Is(factsErr, context.DeadlineExceeded)
			} else {
				response.ReplicaFacts = &facts
			}
			write(response)
		case "owner-find-task":
			response := batchProcessMessage{ID: request.ID, PID: os.Getpid()}
			if request.Scope == nil || request.MessageID == "" {
				response.Error = "查找任务需要真实 scope 和 MessageID"
				write(response)
				continue
			}
			group := runtime.group(*request.Scope)
			if !runtime.isGroupOpen(group) {
				response.Error = "目标 owner group 未管理"
				write(response)
				continue
			}
			applied := group.runner.Status().Applied
			if applied > 4096 {
				response.Error = fmt.Sprintf("批次测试位置扫描超过夹具上界：%d", applied)
				write(response)
				continue
			}
			found := 0
			var match securityProcessMessage
			readCtx, readCancel := context.WithTimeout(context.Background(), 5*time.Second)
			readErr := group.runner.Read(readCtx, func(view queue.ReadView) error {
				for index := uint64(1); index <= applied; index++ {
					for ordinal := uint32(0); ordinal < 32; ordinal++ {
						id := queue.EntryID{PartitionUID: request.Scope.PartitionUID, Position: queue.Position{Index: index, Ordinal: ordinal}}
						task, exists := view.Task(id)
						if !exists || task.Metadata.MessageID != request.MessageID {
							continue
						}
						found++
						task = task.Clone()
						match.EntryID, match.TaskFound, match.Task = id, true, &task
					}
				}
				return nil
			})
			readCancel()
			if readErr != nil {
				response.Error = readErr.Error()
			} else if found > 1 {
				response.Error = "MessageID 在 owner 视图中对应多个任务"
			} else {
				response.SecurityResponse = &match
			}
			write(response)
		case "data-serving":
			response := batchProcessMessage{ID: request.ID, PID: os.Getpid()}
			if request.Scope != nil {
				response.DataServing = processDataTargetReady(runtime, *request.Scope)
			}
			write(response)
		case "owner-read-body":
			response := batchProcessMessage{ID: request.ID, PID: os.Getpid()}
			if request.Scope == nil || request.EntryID.PartitionUID != request.Scope.PartitionUID {
				response.Error = "本地正文校验缺少准确分区"
			} else if group := runtime.group(*request.Scope); !runtime.isGroupOpen(group) {
				response.Error = "本地分区未打开"
			} else {
				readCtx, readCancel := context.WithTimeout(context.Background(), 5*time.Second)
				body, readErr := group.runner.ReadBody(readCtx, request.EntryID)
				readCancel()
				response.Error = errorString(readErr)
				response.SecurityResponse = &securityProcessMessage{Body: body}
			}
			write(response)
		case "prepare-policy":
			workers.Add(1)
			go func(request batchProcessMessage) {
				defer workers.Done()
				response := batchProcessMessage{ID: request.ID, PID: os.Getpid()}
				session, ok := securityProcessSession(sessions, &sessionsMu, request.Handle)
				if !ok || request.Scope == nil {
					response.Error = auth.ErrUnauthenticated.Error()
					write(response)
					return
				}
				prepareCtx, prepareCancel := context.WithTimeout(context.Background(), 90*time.Second)
				defer prepareCancel()
				if err := prepareClaimProcessPolicy(prepareCtx, runtime, session, *request.Scope); err != nil {
					response.Error = err.Error()
				} else {
					response.PolicyReady = true
				}
				write(response)
			}(request)
		case "batch-propose":
			workers.Add(1)
			go func(request batchProcessMessage) {
				defer workers.Done()
				response := batchProcessMessage{ID: request.ID, PID: os.Getpid()}
				session, ok := securityProcessSession(sessions, &sessionsMu, request.Handle)
				if !ok || request.Scope == nil || request.Batch == nil {
					response.Error = auth.ErrUnauthenticated.Error()
					write(response)
					return
				}
				ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
				defer cancel()
				proposal, proposeErr := runtime.ProposeBatchAuthorized(ctx, session, *request.Scope, *request.Batch)
				if proposeErr != nil && proposal.Done == nil {
					response.Error = proposeErr.Error()
					response.AdmissionRejected = true
					write(response)
					return
				}
				if proposeErr != nil {
					response.AdmissionError = proposeErr.Error()
				}
				write(batchProcessMessage{ID: request.ID, Event: "batch-admitted", AdmissionError: response.AdmissionError, PID: os.Getpid()})
				outcome, open := <-proposal.Done
				if !open {
					response.Error = "批次 completion channel 提前关闭"
				} else {
					value := batchProcessOutcome{Result: outcome.Result}
					if outcome.Err != nil {
						value.Err = outcome.Err.Error()
					}
					response.BatchOutcome = &value
				}
				write(response)
			}(request)
		default:
			workers.Add(1)
			go func(request batchProcessMessage) {
				defer workers.Done()
				response := batchProcessMessage{ID: request.ID, PID: os.Getpid()}
				if request.Security == nil {
					response.Error = "批次 helper 缺少安全命令"
					write(response)
					return
				}
				securityResponse := runSecurityProcessCommand(runtime, hooks, sessions, &sessionsMu, &sequence, *request.Security)
				response.SecurityResponse = &securityResponse
				response.Error = securityResponse.Error
				response.Value = append(json.RawMessage(nil), securityResponse.Value...)
				write(response)
			}(request)
		}
	}
}

// batchProcessJSONWriter 将既有安全 hook 编码结果转到批次 helper 的串行协议 writer。
type batchProcessJSONWriter struct{ write func(batchProcessMessage) }

func (w batchProcessJSONWriter) Write(data []byte) (int, error) {
	var message securityProcessMessage
	if err := json.Unmarshal(bytes.TrimSpace(data), &message); err != nil {
		return 0, err
	}
	w.write(batchProcessMessage{Event: message.Event, Phase: message.Phase, Value: message.Value, PID: message.PID})
	return len(data), nil
}

func startBatchProcess(t *testing.T, start processStartJSON) *batchProcess {
	t.Helper()
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	command := exec.Command(executable, "-test.run=^TestBatchProcessHelper$")
	command.Env = append(os.Environ(), batchProcessHelperEnv+"=1")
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
	process := &batchProcess{cmd: command, stdin: stdin, encoder: json.NewEncoder(stdin), pending: make(map[string]chan batchProcessMessage), events: make(chan batchProcessMessage, 128), dead: make(chan struct{}), stderr: stderr, exitCode: -1, nodeUID: start.NodeUID}
	t.Logf("batch-process-start node=%s pid=%d dataDir=%s", start.NodeUID, command.Process.Pid, start.DataDir)
	go process.read(stdout)
	if err := process.write(batchProcessMessage{Start: &start}); err != nil {
		process.kill(t, "启动消息写入失败")
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	ready, err := process.waitEvent(ctx, "ready", "")
	if err != nil {
		process.kill(t, "等待 ready 失败")
		t.Fatalf("批次真实 helper 启动失败：%v; stderr=%s", err, stderr.String())
	}
	if ready.PID != command.Process.Pid || ready.BootID == ([16]byte{}) {
		process.kill(t, "PID/BootID 不符")
		t.Fatalf("批次 helper 未报告真实 PID/BootID：process=%d event=%+v", command.Process.Pid, ready)
	}
	return process
}

func (p *batchProcess) read(reader io.Reader) {
	defer close(p.dead)
	decoder := json.NewDecoder(bufio.NewReader(reader))
	for {
		var message batchProcessMessage
		if err := decoder.Decode(&message); err != nil {
			return
		}
		if message.Event != "" {
			select {
			case p.events <- message:
			default:
			}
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

func (p *batchProcess) write(message batchProcessMessage) error {
	p.writeMu.Lock()
	defer p.writeMu.Unlock()
	return p.encoder.Encode(message)
}

func (p *batchProcess) request(ctx context.Context, request batchProcessMessage) (batchProcessMessage, error) {
	if request.ID == "" {
		request.ID = fmt.Sprintf("%d", p.sequence.Add(1))
	}
	waiter := make(chan batchProcessMessage, 1)
	p.mu.Lock()
	p.pending[request.ID] = waiter
	p.mu.Unlock()
	if err := p.write(request); err != nil {
		p.mu.Lock()
		delete(p.pending, request.ID)
		p.mu.Unlock()
		return batchProcessMessage{}, err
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
		return batchProcessMessage{}, ctx.Err()
	case <-p.dead:
		return batchProcessMessage{}, fmt.Errorf("批次子进程退出 pid=%d stderr=%s", p.cmd.Process.Pid, p.stderr.String())
	}
}

func (p *batchProcess) security(ctx context.Context, message securityProcessMessage) (batchProcessMessage, error) {
	response, err := p.request(ctx, batchProcessMessage{Security: &message})
	if err != nil {
		return response, err
	}
	if response.SecurityResponse == nil {
		return response, errors.New("批次 helper 缺少安全命令响应")
	}
	return response, nil
}

func (p *batchProcess) waitEvent(ctx context.Context, event, id string) (batchProcessMessage, error) {
	for {
		select {
		case message := <-p.events:
			if message.Event == event && (id == "" || message.ID == id) {
				return message, nil
			}
		case <-ctx.Done():
			return batchProcessMessage{}, ctx.Err()
		case <-p.dead:
			return batchProcessMessage{}, fmt.Errorf("等待批次进程事件时进程退出 pid=%d stderr=%s", p.cmd.Process.Pid, p.stderr.String())
		}
	}
}

func (p *batchProcess) close(t *testing.T, ctx context.Context) error {
	t.Helper()
	p.mu.Lock()
	if p.finished {
		p.mu.Unlock()
		return nil
	}
	p.mu.Unlock()
	_, requestErr := p.request(ctx, batchProcessMessage{Op: "close"})
	if requestErr != nil {
		p.kill(t, "优雅关闭失败")
		return requestErr
	}
	if err := p.stdin.Close(); err != nil {
		return err
	}
	waitErr := p.wait()
	p.mu.Lock()
	code := p.exitCode
	p.mu.Unlock()
	t.Logf("batch-process-exit node=%s pid=%d exitCode=%d waitErr=%v", p.nodeUID, p.cmd.Process.Pid, code, waitErr)
	if waitErr != nil || code != 0 {
		return fmt.Errorf("批次 helper 异常退出 pid=%d exit=%d wait=%v stderr=%s", p.cmd.Process.Pid, code, waitErr, p.stderr.String())
	}
	return nil
}

// kill 仅用于夹具失败后的尽力清理，不作为切主验收证据。
func (p *batchProcess) kill(t *testing.T, reason string) int {
	t.Helper()
	p.mu.Lock()
	if p.finished {
		code := p.exitCode
		p.mu.Unlock()
		return code
	}
	p.mu.Unlock()
	_ = p.cmd.Process.Kill()
	_ = p.stdin.Close()
	_ = p.wait()
	p.mu.Lock()
	code := p.exitCode
	p.mu.Unlock()
	t.Logf("batch-process-kill reason=%s pid=%d exitCode=%d", reason, p.cmd.Process.Pid, code)
	return code
}

func (p *batchProcess) wait() error {
	p.waitOnce.Do(func() {
		waitErr := p.cmd.Wait()
		p.mu.Lock()
		p.waitErr = waitErr
		if p.cmd.ProcessState != nil {
			p.exitCode = p.cmd.ProcessState.ExitCode()
		}
		p.finished = true
		p.mu.Unlock()
	})
	return p.waitErr
}

// killForFailover 验证切主来自真实 PID 终止，而不是静默退出或夹具超时。
func (p *batchProcess) killForFailover(t *testing.T, reason string) int {
	t.Helper()
	p.mu.Lock()
	if p.finished {
		p.mu.Unlock()
		t.Fatalf("切主前真实 PID 已提前结束：node=%s pid=%d", p.nodeUID, p.cmd.Process.Pid)
	}
	p.mu.Unlock()
	killErr := p.cmd.Process.Kill()
	_ = p.stdin.Close()
	waitErr := p.wait()
	if p.cmd.ProcessState == nil {
		t.Fatalf("真实切主 PID 没有 ProcessState：node=%s pid=%d killErr=%v waitErr=%v", p.nodeUID, p.cmd.Process.Pid, killErr, waitErr)
	}
	p.mu.Lock()
	code := p.exitCode
	p.mu.Unlock()
	t.Logf("batch-process-failover-kill reason=%s node=%s pid=%d killErr=%v waitErr=%v exitCode=%d", reason, p.nodeUID, p.cmd.Process.Pid, killErr, waitErr, code)
	if killErr != nil || waitErr == nil || code == 0 {
		t.Fatalf("真实切主 PID 未被成功终止：node=%s pid=%d killErr=%v waitErr=%v exitCode=%d", p.nodeUID, p.cmd.Process.Pid, killErr, waitErr, code)
	}
	return code
}

func TestBatchThreeProcessBatchDurabilityAndExternalJoin(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 240*time.Second)
	defer cancel()
	network := newProcessNetwork(t, 3)
	processes := make([]*batchProcess, 3)
	for i := range processes {
		processes[i] = startBatchProcess(t, network.startJSON(i))
	}
	var inFlightCloseDone chan error
	defer func() {
		if inFlightCloseDone != nil {
			<-inFlightCloseDone
		}
		for _, process := range processes {
			if process != nil {
				closeCtx, closeCancel := context.WithTimeout(context.Background(), 25*time.Second)
				if err := process.close(t, closeCtx); err != nil {
					t.Errorf("清理批次真实进程失败：%v", err)
				}
				closeCancel()
			}
		}
	}()
	metaLeader := waitBatchProcessMetaLeader(t, ctx, processes)
	key := newSecurityProcessKey(t)
	definition := processQueueDefinition()
	definition.UID = "m3b1-batch-process-queue"
	definition.Name = "m3b1-batch-process-queue"
	definition.DevelopmentSingleNode = false
	queueResource := meta.Resource{Kind: meta.ResourceQueue, ClusterUID: "m2c-process-cluster", QueueUID: definition.UID}
	clusterResource := meta.Resource{Kind: meta.ResourceCluster, ClusterUID: "m2c-process-cluster"}
	role := meta.RoleRecord{ID: "batch-root", Revision: 1, Grants: []meta.Grant{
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
	bootstrap := meta.BootstrapSecurityInput{Credential: securityCredential(t, key, "batch-root", []meta.RoleID{role.ID}), Role: role}
	bootResponse, err := processes[metaLeader].security(ctx, securityProcessMessage{Op: "bootstrap", Bootstrap: &bootstrap})
	if err != nil {
		t.Fatalf("真实三 PID Bootstrap 失败：%v", err)
	}
	var bootOutcome metaraft.Outcome
	if err := json.Unmarshal(bootResponse.Value, &bootOutcome); err != nil || bootOutcome.Err != nil || bootOutcome.Result.Code != meta.CodeApplied {
		t.Fatalf("三 PID Bootstrap 未 APPLIED：outcome=%+v decodeErr=%v", bootOutcome, err)
	}
	handles := batchAuthenticateAll(t, ctx, processes, key.raw)
	part := meta.PartitionDefinition{UID: definition.Partitions[0], QueueUID: definition.UID, OwnerGroupUID: "m3b1-batch-process-owner", PlacementEpoch: 1, State: meta.PartitionCreating,
		Replicas: []meta.ReplicaPlacement{{NodeUID: meta.NodeUID(network.peers[0].NodeUID), ReplicaID: 1}, {NodeUID: meta.NodeUID(network.peers[1].NodeUID), ReplicaID: 2}, {NodeUID: meta.NodeUID(network.peers[2].NodeUID), ReplicaID: 3}}}
	create := meta.Command{Kind: meta.CmdCreateQueue, ClusterUID: "m2c-process-cluster", MetaGroupUID: "m2c-process-meta", Admin: fakePrincipalAdmin("m3b1-batch-create", "ignored"), CreateQueue: &meta.CreateQueueInput{Definition: definition, Partitions: []meta.PartitionDefinition{part}}}
	createdResponse, err := processes[metaLeader].security(ctx, securityProcessMessage{Op: "meta-propose", Handle: handles[metaLeader], Command: &create})
	if err != nil {
		t.Fatalf("三 PID Meta CreateQueue 请求失败：%v", err)
	}
	var created metaraft.Outcome
	if err := json.Unmarshal(createdResponse.Value, &created); err != nil || created.Err != nil || created.Result.Code != meta.CodeApplied {
		t.Fatalf("三 PID CreateQueue 未 APPLIED：outcome=%+v decodeErr=%v", created, err)
	}
	queueUID, partitionUID := definition.UID, definition.Partitions[0]
	scope := logcodec.Scope{ClusterUID: "m2c-process-cluster", QueueUID: queueUID, PartitionUID: partitionUID, OwnerGroupUID: part.OwnerGroupUID}
	waitBatchProcessQueueActive(t, ctx, processes, metaLeader, queueUID)
	dataLeader := waitBatchProcessDataLeader(t, ctx, processes, scope)
	handles = batchAuthenticateAll(t, ctx, processes, key.raw)

	publish := queue.BatchCommand{Kind: queue.CmdPublishBatch, QueueUID: queueUID, PartitionUID: partitionUID,
		Publish: &queue.PublishBatchInput{Policy: queue.DefaultTaskPolicy(definition.Policy.PolicyVersion + 55), Envelopes: []queue.MessageEnvelope{
			{Metadata: queue.EnvelopeMetadata{MessageID: "m3b1-process-one"}, Body: []byte("durable batch one")},
			{Metadata: queue.EnvelopeMetadata{MessageID: "m3b1-process-two"}, Body: []byte("durable batch two")},
			{Metadata: queue.EnvelopeMetadata{MessageID: "m3b1-process-three"}, Body: []byte("durable batch three")},
		}}}
	published := batchProposeEventually(ctx, t, processes[dataLeader], handles[dataLeader], scope, publish)
	if published.Err != "" || len(published.Result.Items) != 3 || published.Result.Items[0].Code != queue.CodeApplied || published.Result.Items[1].Code != queue.CodeApplied || published.Result.Items[2].Code != queue.CodeApplied {
		t.Fatalf("三 PID PublishBatch 未整体 APPLIED：%+v", published)
	}
	if published.Result.Items[0].EntryID.Position.Index == 0 || published.Result.Items[0].EntryID.Position.Index != published.Result.Items[1].EntryID.Position.Index || published.Result.Items[0].EntryID.Position.Index != published.Result.Items[2].EntryID.Position.Index {
		t.Fatalf("三项 PublishBatch 没有共用一个真实 Raft index：%+v", published.Result.Items)
	}
	tokens := make([]queue.TokenHash, len(published.Result.Items))
	claimed := make([]queue.Result, len(published.Result.Items))
	for i, item := range published.Result.Items {
		tokens[i] = queue.TokenHash(sha256.Sum256([]byte(fmt.Sprintf("m3b1-token-%d", i))))
		claim := queue.Command{Kind: queue.CmdClaim, QueueUID: queueUID, PartitionUID: partitionUID, EntryID: item.EntryID, Generation: item.Generation,
			Claim: &queue.ClaimInput{ExpectedReadySequence: item.AppliedPosition, TokenHash: tokens[i], LeaseDuration: definition.Policy.LeaseDuration}}
		claimed[i] = batchQueueProposeEventually(ctx, t, processes[dataLeader], handles[dataLeader], scope, claim)
		if claimed[i].Code != queue.CodeApplied {
			t.Fatalf("真实单项 Claim[%d] 未 APPLIED：%+v", i, claimed[i])
		}
	}
	renew := queue.BatchCommand{Kind: queue.CmdRenewBatch, QueueUID: queueUID, PartitionUID: partitionUID, Renew: &queue.RenewBatchInput{Items: make([]queue.RenewBatchItem, len(claimed))}}
	for i, result := range claimed {
		renew.Renew.Items[i] = queue.RenewBatchItem{EntryID: result.EntryID, Generation: result.Generation, Input: queue.RenewInput{TokenHash: tokens[i], ExpectedRevision: 1, LeaseDuration: definition.Policy.LeaseDuration}}
	}
	renewed := batchProposeEventually(ctx, t, processes[dataLeader], handles[dataLeader], scope, renew)
	if renewed.Err != "" || len(renewed.Result.Items) != 3 || renewed.Result.Items[0].Code != queue.CodeApplied || renewed.Result.Items[1].Code != queue.CodeApplied || renewed.Result.Items[2].Code != queue.CodeApplied {
		t.Fatalf("三项 RenewBatch 未整体逐项 APPLIED：%+v", renewed)
	}
	ack := queue.BatchCommand{Kind: queue.CmdACKBatch, QueueUID: queueUID, PartitionUID: partitionUID, ACK: &queue.ACKBatchInput{Items: []queue.ACKBatchItem{{EntryID: claimed[0].EntryID, Generation: claimed[0].Generation, TokenHash: tokens[0]}}}}
	acked := batchProposeEventually(ctx, t, processes[dataLeader], handles[dataLeader], scope, ack)
	if acked.Err != "" || len(acked.Result.Items) != 1 || acked.Result.Items[0].Code != queue.CodeApplied {
		t.Fatalf("真实 ACKBatch 未 APPLIED：%+v", acked)
	}
	nack := queue.BatchCommand{Kind: queue.CmdNACKBatch, QueueUID: queueUID, PartitionUID: partitionUID, NACK: &queue.NACKBatchInput{Items: []queue.NACKBatchItem{
		{EntryID: claimed[1].EntryID, Generation: claimed[1].Generation, Permanent: true, Input: queue.NACKInput{TokenHash: tokens[1], ExpectedRevision: 2, Reason: "batch permanent"}},
		{EntryID: claimed[2].EntryID, Generation: claimed[2].Generation, Input: queue.NACKInput{TokenHash: tokens[2], ExpectedRevision: 2, RetryDelay: time.Minute, NextRetryGeneration: 1, Reason: "batch retry"}},
	}}}
	nacked := batchProposeEventually(ctx, t, processes[dataLeader], handles[dataLeader], scope, nack)
	if nacked.Err != "" || len(nacked.Result.Items) != 2 || nacked.Result.Items[0].Code != queue.CodeApplied || nacked.Result.Items[1].Code != queue.CodeApplied {
		t.Fatalf("两项 NACKBatch 未逐项 APPLIED：%+v", nacked)
	}
	requiredBatchIndex := nacked.Result.Items[0].AppliedPosition.Index
	for _, result := range nacked.Result.Items[1:] {
		if result.AppliedPosition.Index > requiredBatchIndex {
			requiredBatchIndex = result.AppliedPosition.Index
		}
	}
	if requiredBatchIndex == 0 {
		t.Fatal("最新已确认 NACKBatch 没有有效 Applied index")
	}

	// 切掉当前 Data leader，确认剩余 RF3 副本能接管，再将所有真实 PID 完整重启。
	oldLeader := dataLeader
	processes[oldLeader].killForFailover(t, "切换真实 Data leader")
	processes[oldLeader] = nil
	waitBatchProcessDataLeader(t, ctx, processes, scope)
	for i, process := range processes {
		if process != nil {
			closeCtx, closeCancel := context.WithTimeout(ctx, 25*time.Second)
			if err := process.close(t, closeCtx); err != nil {
				closeCancel()
				t.Fatalf("切主后正常关闭 node%d 失败：%v", i, err)
			}
			closeCancel()
			processes[i] = nil
		}
	}
	for i := range processes {
		processes[i] = startBatchProcess(t, network.startJSON(i))
	}
	batchAuthenticateAll(t, ctx, processes, key.raw)
	metaLeader = waitBatchProcessMetaLeader(t, ctx, processes)
	waitBatchProcessQueueActive(t, ctx, processes, metaLeader, queueUID)
	dataLeader = waitBatchProcessDataLeader(t, ctx, processes, scope)
	handles = batchAuthenticateAll(t, ctx, processes, key.raw)
	waitBatchProcessReplicaFactsCaughtUp(t, ctx, processes, scope, requiredBatchIndex)
	wantStates := []queue.TaskState{queue.StateCompleted, queue.StateDLQ, queue.StateRetryPending}
	batchAssertTasksOnEveryReplica(t, ctx, processes, handles, scope,
		[]string{"m3b1-process-one", "m3b1-process-two", "m3b1-process-three"}, wantStates, definition.Policy,
		[][]byte{[]byte("durable batch one"), []byte("durable batch two"), []byte("durable batch three")})
	t.Logf("batch-recovery-asserted nodes=3 leader=%d indices=%d/%d/%d states=%v", dataLeader,
		published.Result.Items[0].AppliedPosition.Index, renewed.Result.Items[0].AppliedPosition.Index, nacked.Result.Items[0].AppliedPosition.Index, wantStates)

	// 在真实 DB 提交钩子内阻塞；Close 必须等待 owner 到达可确认的安全点。
	dataLeader = waitBatchProcessDataLeader(t, ctx, processes, scope)
	batchPreparePolicy(t, ctx, processes[dataLeader], handles[dataLeader], scope)
	if _, err := processes[dataLeader].request(ctx, batchProcessMessage{Op: "arm-io"}); err != nil {
		t.Fatalf("安装真实 BeforeDBCommit 阻塞点失败：%v", err)
	}
	ioBatch := queue.BatchCommand{Kind: queue.CmdPublishBatch, QueueUID: queueUID, PartitionUID: partitionUID, Publish: &queue.PublishBatchInput{Policy: definition.Policy, Envelopes: []queue.MessageEnvelope{
		{Metadata: queue.EnvelopeMetadata{MessageID: "m3b1-close-io-a"}, Body: []byte("close waits for real DB point")},
	}}}
	ioBatchID := fmt.Sprintf("io-%d", time.Now().UnixNano())
	ioDone := make(chan batchProcessRequestResult, 1)
	go func() {
		response, requestErr := processes[dataLeader].request(ctx, batchProcessMessage{ID: ioBatchID, Op: "batch-propose", Handle: handles[dataLeader], Scope: &scope, Batch: &ioBatch})
		ioDone <- batchProcessRequestResult{response: response, err: requestErr}
	}()
	ioDoneWait := (<-chan batchProcessRequestResult)(ioDone)
	var earlyIODone *batchProcessRequestResult
	batchAdmitted, nativeIOEntered := false, false
	for !batchAdmitted || !nativeIOEntered {
		select {
		case event := <-processes[dataLeader].events:
			if event.Event == "batch-admitted" && event.ID == ioBatchID {
				batchAdmitted = true
			}
			if event.Event == "native-io-entered" {
				nativeIOEntered = true
			}
		case result := <-ioDoneWait:
			if result.response.Error == "" && result.err != nil {
				result.response.Error = result.err.Error()
			}
			if result.response.Error != "" || result.response.AdmissionRejected || result.err != nil {
				t.Fatalf("I/O batch 在真实 DB 安全点前失败：error=%q admissionRejected=%t pid=%d requestErr=%v", result.response.Error, result.response.AdmissionRejected, result.response.PID, result.err)
			}
			earlyIODone = &result
			ioDoneWait = nil
		case <-ctx.Done():
			if earlyIODone != nil {
				t.Fatalf("I/O batch 已完成但缺少 admission/真实 DB 事件：response=%+v requestErr=%v ctxErr=%v", earlyIODone.response, earlyIODone.err, ctx.Err())
			}
			t.Fatalf("I/O batch 未到达 admission/真实 DB 安全点：%v", ctx.Err())
		}
	}
	if earlyIODone != nil {
		ioDone <- *earlyIODone
	}
	closeDone := make(chan error, 1)
	inFlightCloseDone = closeDone
	closingProcess := processes[dataLeader]
	go func() {
		closeCtx, closeCancel := context.WithTimeout(ctx, 30*time.Second)
		defer closeCancel()
		closeDone <- closingProcess.close(t, closeCtx)
	}()
	select {
	case closeErr := <-closeDone:
		inFlightCloseDone = nil
		t.Fatalf("owner 仍在真实 native DB hook 时 Close 不应提前完成：%v", closeErr)
	case <-time.After(200 * time.Millisecond):
	}
	if _, err := closingProcess.request(ctx, batchProcessMessage{Op: "release-io"}); err != nil {
		t.Fatalf("释放真实 DB hook 失败：%v", err)
	}
	var ioResponse batchProcessMessage
	select {
	case result := <-ioDone:
		response := result.response
		if response.Error == "" && result.err != nil {
			response.Error = result.err.Error()
		}
		if response.Error != "" || response.BatchOutcome == nil {
			t.Fatalf("释放 native DB hook 后批次没有通过真实 Done 完成：response=%+v requestErr=%v", response, result.err)
		}
		if response.BatchOutcome.Err == "" && (len(response.BatchOutcome.Result.Items) != 1 || response.BatchOutcome.Result.Items[0].Code != queue.CodeApplied) {
			t.Fatalf("真实 DB hook 完成结果结构无效：%+v", response.BatchOutcome)
		}
		ioResponse = response
	case <-ctx.Done():
		t.Fatalf("native DB hook 释放后批次未完成：%v", ctx.Err())
	}
	select {
	case closeErr := <-closeDone:
		inFlightCloseDone = nil
		if closeErr != nil {
			t.Fatalf("等待真实 DB 安全点后的 Runtime.Close 失败：%v", closeErr)
		}
	case <-ctx.Done():
		t.Fatalf("Runtime.Close 未在 native DB 安全点后完成：%v", ctx.Err())
	}
	closedIOIndex := dataLeader
	processes[closedIOIndex] = nil
	processes[closedIOIndex] = startBatchProcess(t, network.startJSON(closedIOIndex))
	metaLeader = waitBatchProcessMetaLeader(t, ctx, processes)
	waitBatchProcessQueueActive(t, ctx, processes, metaLeader, queueUID)
	dataLeader = waitBatchProcessDataLeader(t, ctx, processes, scope)
	handles = batchAuthenticateAll(t, ctx, processes, key.raw)
	waitBatchProcessReplicaFactsCaughtUp(t, ctx, processes, scope, requiredBatchIndex)
	if ioResponse.BatchOutcome.Err != "" && ioResponse.BatchOutcome.Err != partition.ErrUnknown.Error() {
		t.Fatalf("Close 窗口返回了非预期批次完成错误：%s", ioResponse.BatchOutcome.Err)
	}
	batchAssertTasksOnEveryReplica(t, ctx, processes, handles, scope,
		[]string{"m3b1-close-io-a"}, []queue.TaskState{queue.StateAvailable}, definition.Policy,
		[][]byte{[]byte("close waits for real DB point")})

	// 无 quorum 时暂停手动 Data ticks，发出已接纳 batch 后封口；Close 要依赖 owner 的真实 UNKNOWN Done 退出。
	dataLeader = waitBatchProcessDataLeader(t, ctx, processes, scope)
	if _, err := processes[dataLeader].request(ctx, batchProcessMessage{Op: "manual-ticks", Enabled: boolPointer(false)}); err != nil {
		t.Fatalf("暂停无 quorum 场景的手动 Data ticks 失败：%v", err)
	}
	batchPreparePolicy(t, ctx, processes[dataLeader], handles[dataLeader], scope)
	for i, proxy := range network.proxies {
		if i != dataLeader {
			proxy.setBlocked(true)
		}
	}
	unknownBatch := queue.BatchCommand{Kind: queue.CmdPublishBatch, QueueUID: queueUID, PartitionUID: partitionUID, Publish: &queue.PublishBatchInput{Policy: definition.Policy, Envelopes: []queue.MessageEnvelope{{Metadata: queue.EnvelopeMetadata{MessageID: "m3b1-noquorum-close"}, Body: []byte("unknown result")}}}}
	unknownID := fmt.Sprintf("unknown-%d", time.Now().UnixNano())
	unknownDone := make(chan batchProcessRequestResult, 1)
	go func() {
		response, requestErr := processes[dataLeader].request(ctx, batchProcessMessage{ID: unknownID, Op: "batch-propose", Handle: handles[dataLeader], Scope: &scope, Batch: &unknownBatch})
		unknownDone <- batchProcessRequestResult{response: response, err: requestErr}
	}()
	var earlyDone *batchProcessRequestResult
	unknownDoneWait := (<-chan batchProcessRequestResult)(unknownDone)
	for {
		select {
		case event := <-processes[dataLeader].events:
			if event.Event != "batch-admitted" || event.ID != unknownID {
				continue
			}
			if earlyDone != nil {
				unknownDone <- *earlyDone
			}
			goto unknownBatchAdmitted
		case result := <-unknownDoneWait:
			if result.response.Error == "" && result.err != nil {
				result.response.Error = result.err.Error()
			}
			if result.response.Error != "" || result.response.AdmissionRejected || result.err != nil {
				diagnostic := result.response.Error
				t.Fatalf("无 quorum batch 在 owner admission 前返回：error=%q admissionRejected=%t pid=%d requestErr=%v", diagnostic, result.response.AdmissionRejected, result.response.PID, result.err)
			}
			earlyDone = &result
			unknownDoneWait = nil
		case <-ctx.Done():
			if earlyDone != nil {
				t.Fatalf("无 quorum 批次已返回但未观察到真实 owner admission：response=%+v requestErr=%v ctxErr=%v", earlyDone.response, earlyDone.err, ctx.Err())
			}
			t.Fatalf("无 quorum 批次未到达真实 owner admission：%v", ctx.Err())
		}
	}

unknownBatchAdmitted:
	closeUnknown := make(chan error, 1)
	unknownProcess := processes[dataLeader]
	inFlightCloseDone = closeUnknown
	go func() {
		closeCtx, closeCancel := context.WithTimeout(ctx, 20*time.Second)
		defer closeCancel()
		closeUnknown <- unknownProcess.close(t, closeCtx)
	}()
	select {
	case result := <-unknownDone:
		response := result.response
		if response.Error == "" && result.err != nil {
			response.Error = result.err.Error()
		}
		if response.Error != "" || response.BatchOutcome == nil || response.BatchOutcome.Err != partition.ErrUnknown.Error() {
			t.Fatalf("无 quorum batch 未通过真实 completion 返回 UNKNOWN：response=%+v requestErr=%v", response, result.err)
		}
	case <-ctx.Done():
		t.Fatalf("Close 封口后无 quorum 未决 batch 未完成：%v", ctx.Err())
	}
	select {
	case closeErr := <-closeUnknown:
		inFlightCloseDone = nil
		if closeErr != nil {
			t.Fatalf("无 quorum batch 完成后 Runtime.Close 失败：%v", closeErr)
		}
	case <-ctx.Done():
		t.Fatalf("无 quorum batch 的真实 Done 后 Close 仍未完成：%v", ctx.Err())
	}
	processes[dataLeader] = nil
	for _, proxy := range network.proxies {
		proxy.setBlocked(false)
	}
	processes[dataLeader] = startBatchProcess(t, network.startJSON(dataLeader))
	metaLeader = waitBatchProcessMetaLeader(t, ctx, processes)
	waitBatchProcessQueueActive(t, ctx, processes, metaLeader, queueUID)
	dataLeader = waitBatchProcessDataLeader(t, ctx, processes, scope)
	handles = batchAuthenticateAll(t, ctx, processes, key.raw)
	waitBatchProcessReplicaFactsCaughtUp(t, ctx, processes, scope, requiredBatchIndex)
	batchAssertTasksOnEveryReplica(t, ctx, processes, handles, scope,
		[]string{"m3b1-process-one", "m3b1-process-two", "m3b1-process-three"}, wantStates, definition.Policy,
		[][]byte{[]byte("durable batch one"), []byte("durable batch two"), []byte("durable batch three")})
}

func boolPointer(value bool) *bool { return &value }

func batchAuthenticateAll(t *testing.T, ctx context.Context, processes []*batchProcess, raw string) []string {
	t.Helper()
	handles := make([]string, len(processes))
	for i, process := range processes {
		if process == nil {
			continue
		}
		for {
			response, err := process.security(ctx, securityProcessMessage{Op: "authenticate", Key: raw})
			if err == nil && response.SecurityResponse.Handle != "" {
				handles[i] = response.SecurityResponse.Handle
				break
			}
			if err != nil && !errors.Is(err, auth.ErrAuthorityUnavailable) && !errors.Is(err, ErrExternalNotReady) && !strings.Contains(err.Error(), "EXTERNAL_NOT_READY") && !strings.Contains(err.Error(), "AUTHORITY_UNAVAILABLE") {
				t.Fatalf("node%d 真实认证失败：%v", i, err)
			}
			select {
			case <-ctx.Done():
				t.Fatalf("node%d 真实认证等待超时：%v", i, ctx.Err())
			case <-time.After(100 * time.Millisecond):
			}
		}
	}
	return handles
}

func waitBatchProcessMetaLeader(t *testing.T, ctx context.Context, processes []*batchProcess) int {
	t.Helper()
	for {
		leader, count, ready := -1, 0, true
		for i, process := range processes {
			if process == nil {
				ready = false
				continue
			}
			response, err := process.security(ctx, securityProcessMessage{Op: "status"})
			if err != nil || response.SecurityResponse == nil || response.SecurityResponse.MetaStatus == nil || !response.SecurityResponse.MetaStatus.Ready || !response.SecurityResponse.MetaStatus.Enabled || response.SecurityResponse.MetaStatus.Fault != nil {
				ready = false
				continue
			}
			if response.SecurityResponse.MetaStatus.Leader {
				leader, count = i, count+1
			}
		}
		if ready && count == 1 {
			return leader
		}
		select {
		case <-ctx.Done():
			t.Fatalf("三 PID Meta 未收敛到唯一 ready leader：%v", ctx.Err())
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func waitBatchProcessQueueActive(t *testing.T, ctx context.Context, processes []*batchProcess, metaLeader int, uid queue.QueueUID) {
	t.Helper()
	query := metastore.Query{Kind: metastore.QueryQueueTopology, QueueUID: uid}
	for {
		for _, process := range processes {
			if process == nil {
				continue
			}
			_, _ = process.security(ctx, securityProcessMessage{Op: "reconcile", Scope: &logcodec.Scope{ClusterUID: "m2c-process-cluster", QueueUID: uid}})
			response, err := process.security(ctx, securityProcessMessage{Op: "meta-local-read", Query: &query})
			if err != nil || response.Value == nil {
				continue
			}
			var read metaraft.LocalRead
			if json.Unmarshal(response.Value, &read) == nil && read.Value.Found && read.Value.Topology != nil && read.Value.Topology.Definition.Mode == queue.ModeActive {
				return
			}
		}
		select {
		case <-ctx.Done():
			t.Fatalf("三 PID 队列未收敛到 ACTIVE（metaLeader=%d）：%v", metaLeader, ctx.Err())
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func waitBatchProcessDataLeader(t *testing.T, ctx context.Context, processes []*batchProcess, scope logcodec.Scope) int {
	t.Helper()
	for {
		leader := -1
		for i, process := range processes {
			if process == nil {
				continue
			}
			response, err := process.security(ctx, securityProcessMessage{Op: "status", Scope: &scope})
			if err == nil && response.SecurityResponse != nil && response.SecurityResponse.DataStatus != nil && response.SecurityResponse.DataStatus.Leader && response.SecurityResponse.DataStatus.Ready && response.SecurityResponse.DataStatus.Fault == "" {
				if leader >= 0 {
					t.Fatalf("同一 partition 出现多个真实 ready leader：%d 和 %d", leader, i)
				}
				leader = i
			}
		}
		if leader >= 0 {
			return leader
		}
		select {
		case <-ctx.Done():
			t.Fatalf("三 PID Data partition 未出现 ready leader：%v", ctx.Err())
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func waitBatchProcessReplicaFactsCaughtUp(t *testing.T, ctx context.Context, processes []*batchProcess, scope logcodec.Scope, requiredIndex uint64) {
	t.Helper()
	if requiredIndex == 0 {
		t.Fatal("ReplicaFacts追平目标index必须大于0")
	}
	for {
		ready := true
		for _, process := range processes {
			if process == nil {
				ready = false
				continue
			}
			response, err := process.request(ctx, batchProcessMessage{Op: "replica-facts", Scope: &scope})
			status := response.SecurityResponse
			if status != nil && status.DataStatus != nil && status.DataStatus.Fault != "" {
				t.Fatalf("node%s Data owner fault=%s", process.nodeUID, status.DataStatus.Fault)
			}
			if status == nil || status.DataStatus == nil || !status.DataStatus.Enabled {
				ready = false
				continue
			}
			if err != nil {
				if response.ReplicaFactsRetry {
					ready = false
					continue
				}
				t.Fatalf("node%s 读取真实 ReplicaFacts 失败：%v", process.nodeUID, err)
			}
			facts := response.ReplicaFacts
			if facts == nil || !facts.Enabled || !facts.RebuildComplete || facts.RunID == ([16]byte{}) || facts.GenesisPosition.Index == 0 || facts.GenesisDigest == ([32]byte{}) || facts.AppliedTerm == 0 || facts.AppliedIndex < facts.GenesisPosition.Index || facts.AppliedIndex < requiredIndex || facts.CommitIndex < requiredIndex || facts.PersistedIndex < requiredIndex || facts.CommitIndex < facts.AppliedIndex || facts.PersistedIndex < facts.AppliedIndex || !batchHasRF3ReplicaFacts(facts) {
				ready = false
			}
		}
		if ready {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("三 PID ReplicaFacts 未追平到已确认批次 index=%d：%v", requiredIndex, ctx.Err())
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func batchHasRF3ReplicaFacts(facts *partition.ReplicaFacts) bool {
	if facts == nil {
		return false
	}
	conf := facts.ConfState
	if len(conf.Voters) != 3 || len(conf.Learners) != 0 || len(conf.VotersOutgoing) != 0 || len(conf.LearnersNext) != 0 || conf.AutoLeave {
		return false
	}
	for expected := uint64(1); expected <= 3; expected++ {
		found := false
		for _, voter := range conf.Voters {
			if voter == expected {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	return true
}

// batchAssertTasksOnEveryReplica 逐 PID 查找消息并核验任务事实和正文。
func batchAssertTasksOnEveryReplica(t *testing.T, ctx context.Context, processes []*batchProcess, handles []string, scope logcodec.Scope, messageIDs []string, states []queue.TaskState, policy queue.TaskPolicySnapshot, bodies [][]byte) {
	t.Helper()
	if len(messageIDs) != len(states) || len(messageIDs) != len(bodies) || len(processes) != len(handles) {
		t.Fatal("三 PID 恢复断言夹具长度不一致")
	}
	for {
		allFound := true
		entries := make([][]queue.EntryID, len(processes))
		for nodeIndex, process := range processes {
			if process == nil {
				allFound = false
				continue
			}
			entries[nodeIndex] = make([]queue.EntryID, len(messageIDs))
			for itemIndex, messageID := range messageIDs {
				found, err := process.request(ctx, batchProcessMessage{Op: "owner-find-task", Scope: &scope, MessageID: messageID})
				if err != nil {
					t.Fatalf("node%d owner 按 MessageID 查找任务失败：%v", nodeIndex, err)
				}
				taskRead := found.SecurityResponse
				if taskRead == nil || !taskRead.TaskFound || taskRead.Task == nil {
					allFound = false
					continue
				}
				if taskRead.Task.Metadata.MessageID != messageID {
					t.Fatalf("node%d MessageID 查找结果身份不符", nodeIndex)
				}
				if taskRead.Task.Policy != policy {
					t.Fatalf("node%d 恢复任务策略不符 messageID=%q", nodeIndex, messageID)
				}
				if taskRead.Task.State != states[itemIndex] {
					allFound = false
					continue
				}
				entries[nodeIndex][itemIndex] = taskRead.EntryID
			}
		}
		if allFound {
			// 每个恢复副本验证本地正文。外部数据读取只由真实就绪的 leader 提供。
			leader := waitBatchProcessDataLeader(t, ctx, processes, scope)
			serving, serveErr := processes[leader].request(ctx, batchProcessMessage{Op: "data-serving", Scope: &scope})
			if serveErr == nil && serving.DataServing {
				for itemIndex, id := range entries[leader] {
					bodyRead, err := processes[leader].security(ctx, securityProcessMessage{Op: "read-body", Handle: handles[leader], Scope: &scope, EntryID: id})
					if err != nil || bodyRead.SecurityResponse == nil || !bytes.Equal(bodyRead.SecurityResponse.Body, bodies[itemIndex]) {
						t.Fatalf("leader%d 授权恢复正文不符 messageID=%q err=%v", leader, messageIDs[itemIndex], err)
					}
				}
				for nodeIndex, process := range processes {
					for itemIndex, id := range entries[nodeIndex] {
						bodyRead, err := process.request(ctx, batchProcessMessage{Op: "owner-read-body", Scope: &scope, EntryID: id})
						if err != nil || bodyRead.SecurityResponse == nil || !bytes.Equal(bodyRead.SecurityResponse.Body, bodies[itemIndex]) {
							t.Fatalf("node%d 本地恢复正文不符 messageID=%q err=%v", nodeIndex, messageIDs[itemIndex], err)
						}
					}
				}
				return
			}
		}
		select {
		case <-ctx.Done():
			t.Fatalf("三 PID 恢复事实在 deadline 内未收敛：%v", ctx.Err())
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func batchPreparePolicy(t *testing.T, ctx context.Context, process *batchProcess, handle string, scope logcodec.Scope) {
	t.Helper()
	response, err := process.request(ctx, batchProcessMessage{Op: "prepare-policy", Handle: handle, Scope: &scope})
	if err != nil || !response.PolicyReady {
		t.Fatalf("真实 Batch 创建/策略 proof 准备失败：response=%+v err=%v", response, err)
	}
}

func batchQueueProposeEventually(ctx context.Context, t *testing.T, process *batchProcess, handle string, scope logcodec.Scope, command queue.Command) queue.Result {
	t.Helper()
	for {
		response, err := process.security(ctx, securityProcessMessage{Op: "queue-propose", Handle: handle, Scope: &scope, QueueCommand: &command})
		if err == nil {
			var result queue.Result
			if err := json.Unmarshal(response.Value, &result); err != nil {
				t.Fatalf("解码真实 Queue 结果失败：%v", err)
			}
			return result
		}
		security := response.SecurityResponse
		admissionRejected := security != nil && security.AdmissionRejected
		if !retryableSecurityQueueAdmission(err, admissionRejected) {
			t.Fatalf("真实单项 Queue 提议错误 %s：%v", command.Kind, err)
		}
		select {
		case <-ctx.Done():
			t.Fatalf("真实单项 Queue 元数据未就绪：%v", ctx.Err())
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func batchProposeEventually(ctx context.Context, t *testing.T, process *batchProcess, handle string, scope logcodec.Scope, command queue.BatchCommand) batchProcessOutcome {
	t.Helper()
	for {
		response, err := process.request(ctx, batchProcessMessage{Op: "batch-propose", Handle: handle, Scope: &scope, Batch: &command})
		if err == nil && response.BatchOutcome != nil {
			return *response.BatchOutcome
		}
		if err != nil && batchRetryableNotAdmitted(response.Error, response.AdmissionRejected) {
			select {
			case <-ctx.Done():
				t.Fatalf("批次完整 authority 未就绪：%v", ctx.Err())
			case <-time.After(100 * time.Millisecond):
			}
			continue
		}
		if err == nil {
			t.Fatalf("批次 helper 缺少完成结果：%+v", response)
		}
		t.Fatalf("真实批次提议失败：%v", err)
	}
}

// batchRetryableNotAdmitted 只允许带明确接纳前拒绝标记的 readiness 错误重试。
func batchRetryableNotAdmitted(message string, admissionRejected bool) bool {
	if !admissionRejected {
		return false
	}
	switch message {
	case partition.ErrMetadataUnavailable.Error(), auth.ErrAuthorityUnavailable.Error(), ErrExternalNotReady.Error(), ErrCreationProof.Error():
		return true
	default:
		return false
	}
}
