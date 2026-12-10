package node

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
	"os/exec"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/dataquery"
	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metaraft"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/partition"
	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/raftplane"
	"github.com/dong123444/RivetMQ/internal/storage"
)

const dataReadProcessHelperEnv = "RIVETMQ_DATA_READ_PROCESS_HELPER"

type dataReadProcessMessage struct {
	ID                     string                  `json:"id,omitempty"`
	Op                     string                  `json:"op,omitempty"`
	Event                  string                  `json:"event,omitempty"`
	Error                  string                  `json:"error,omitempty"`
	ErrorCategory          string                  `json:"error_category,omitempty"`
	OwnerErrorCategory     string                  `json:"owner_error_category,omitempty"`
	OwnerErrorType         string                  `json:"owner_error_type,omitempty"`
	OwnerHTTPStatus        int                     `json:"owner_http_status,omitempty"`
	OwnerNetworkTargetNode string                  `json:"owner_network_target_node,omitempty"`
	Rejected               bool                    `json:"rejected,omitempty"`
	Start                  *processStartJSON       `json:"start,omitempty"`
	Security               *securityProcessMessage `json:"security,omitempty"`
	Handle                 string                  `json:"handle,omitempty"`
	Scope                  *logcodec.Scope         `json:"scope,omitempty"`
	Batch                  *queue.BatchCommand     `json:"batch,omitempty"`
	Command                *queue.Command          `json:"command,omitempty"`
	Query                  *dataReadQueryWire      `json:"query,omitempty"`
	EntryID                queue.EntryID           `json:"entry_id,omitempty"`
	Generation             uint64                  `json:"generation,omitempty"`
	Token                  []byte                  `json:"token,omitempty"`
	Proof                  *dataReadProofWire      `json:"proof,omitempty"`
	BatchOutcome           *dataReadBatchOutcome   `json:"batch_outcome,omitempty"`
	Result                 *queue.Result           `json:"result,omitempty"`
	MetaStatus             *metaraft.Status        `json:"meta_status,omitempty"`
	DataStatus             *partition.Status       `json:"data_status,omitempty"`
	DataServing            bool                    `json:"data_serving,omitempty"`
	ReplicaFacts           *partition.ReplicaFacts `json:"replica_facts,omitempty"`
	PID                    int                     `json:"pid,omitempty"`
	BootID                 [16]byte                `json:"boot_id,omitempty"`
}

// dataReadQueryWire只序列化generic查询的白名单字段，不携带Delivery能力摘要。
type dataReadQueryWire struct {
	Kind          dataquery.Kind          `json:"kind"`
	Consistency   dataquery.Consistency   `json:"consistency"`
	EntryID       queue.EntryID           `json:"entry_id,omitempty"`
	Generation    uint64                  `json:"generation,omitempty"`
	MessageID     string                  `json:"message_id,omitempty"`
	ActionID      queue.ActionID          `json:"action_id,omitempty"`
	AfterSequence queue.RetentionSequence `json:"after_sequence,omitempty"`
	Limit         uint32                  `json:"limit,omitempty"`
	Cursor        []byte                  `json:"cursor,omitempty"`
}

func (q dataReadQueryWire) query() dataquery.Query {
	return dataquery.Query{Kind: q.Kind, Consistency: q.Consistency, EntryID: q.EntryID, Generation: q.Generation, MessageID: q.MessageID,
		ActionID: q.ActionID, AfterSequence: q.AfterSequence, Limit: q.Limit, Cursor: append([]byte(nil), q.Cursor...)}
}

// dataReadProofWire只导出这项集成测试验证所需的公开摘要字段。
type dataReadProofWire struct {
	Scope        logcodec.Scope          `json:"scope"`
	Consistency  dataquery.Consistency   `json:"consistency"`
	ReadIndex    uint64                  `json:"read_index"`
	CommitIndex  uint64                  `json:"commit_index"`
	AppliedIndex uint64                  `json:"applied_index"`
	Task         *dataReadTaskWire       `json:"task,omitempty"`
	Tasks        []dataReadTaskWire      `json:"tasks,omitempty"`
	Delivery     *dataquery.DeliveryView `json:"delivery,omitempty"`
}

type dataReadProcessDiagnostic struct {
	PID           int    `json:"pid"`
	ResponseError string `json:"response_error,omitempty"`
	ErrorCategory string `json:"error_category,omitempty"`
	// OwnerErrorCategory记录节点读取链路的脱敏前原始错误，来源不一定是partition owner。
	OwnerErrorCategory     string                  `json:"owner_error_category,omitempty"`
	OwnerErrorType         string                  `json:"owner_error_type,omitempty"`
	OwnerHTTPStatus        int                     `json:"owner_http_status,omitempty"`
	OwnerNetworkTargetNode string                  `json:"owner_network_target_node,omitempty"`
	Status                 *dataReadNodeStatusWire `json:"status,omitempty"`
	StatusErrorCategory    string                  `json:"status_error_category,omitempty"`
}

type dataReadOwnerErrorInfo struct {
	Category          string
	GoType            string
	HTTPStatus        int
	NetworkTargetNode string
}

type dataReadNodeStatusWire struct {
	MetaEnabled   bool     `json:"meta_enabled"`
	MetaLeader    bool     `json:"meta_leader"`
	MetaLeaderID  uint64   `json:"meta_leader_id"`
	MetaReady     bool     `json:"meta_ready"`
	MetaRunID     [16]byte `json:"meta_run_id"`
	MetaEpoch     uint64   `json:"meta_epoch"`
	MetaSession   uint64   `json:"meta_session"`
	MetaTerm      uint64   `json:"meta_term"`
	MetaCommit    uint64   `json:"meta_commit"`
	MetaApplied   uint64   `json:"meta_applied"`
	MetaFaultCode string   `json:"meta_fault_code,omitempty"`
	DataEnabled   bool     `json:"data_enabled"`
	DataLeader    bool     `json:"data_leader"`
	DataReady     bool     `json:"data_ready"`
	DataRunID     [16]byte `json:"data_run_id"`
	DataEpoch     uint64   `json:"data_epoch"`
	DataSession   uint64   `json:"data_session"`
	DataTerm      uint64   `json:"data_term"`
	DataCommit    uint64   `json:"data_commit"`
	DataApplied   uint64   `json:"data_applied"`
	DataFaultCode string   `json:"data_fault_code,omitempty"`
}

type dataReadTaskWire struct {
	EntryID    queue.EntryID   `json:"entry_id"`
	MessageID  string          `json:"message_id"`
	Headers    []queue.Header  `json:"headers,omitempty"`
	BodySize   uint64          `json:"body_size"`
	Generation uint64          `json:"generation"`
	State      queue.TaskState `json:"state"`
}

func dataReadProofToWire(proof partition.DataReadProof) *dataReadProofWire {
	wire := &dataReadProofWire{Scope: proof.Scope, Consistency: proof.Consistency, ReadIndex: proof.ReadIndex, CommitIndex: proof.CommitIndex, AppliedIndex: proof.AppliedIndex}
	if proof.Value.Task != nil {
		wire.Task = &dataReadTaskWire{EntryID: proof.Value.Task.EntryID, MessageID: proof.Value.Task.Metadata.MessageID,
			Headers: append([]queue.Header(nil), proof.Value.Task.Metadata.Headers...), BodySize: proof.Value.Task.BodySize,
			Generation: proof.Value.Task.Generation, State: proof.Value.Task.State}
	}
	if proof.Value.Messages != nil {
		wire.Tasks = make([]dataReadTaskWire, len(proof.Value.Messages))
		for index, task := range proof.Value.Messages {
			wire.Tasks[index] = dataReadTaskWire{EntryID: task.EntryID, MessageID: task.Metadata.MessageID,
				Headers: append([]queue.Header(nil), task.Metadata.Headers...), BodySize: task.BodySize,
				Generation: task.Generation, State: task.State}
		}
	}
	if proof.Value.Delivery != nil {
		clone := proof.Value.Clone()
		wire.Delivery = clone.Delivery
	}
	return wire
}

type dataReadBatchOutcome struct {
	Result queue.BatchResult `json:"result"`
	Err    string            `json:"err,omitempty"`
}

// TestDataReadProcessHelper 是 Data 读取真实多进程测试的专用入口。
func TestDataReadProcessHelper(t *testing.T) {
	if os.Getenv(dataReadProcessHelperEnv) != "1" {
		return
	}
	decoder := json.NewDecoder(bufio.NewReader(os.Stdin))
	encoder := json.NewEncoder(os.Stdout)
	var start dataReadProcessMessage
	if err := decoder.Decode(&start); err != nil || start.Start == nil {
		t.Fatalf("Data 查询 helper 启动消息无效：%v", err)
	}
	options, err := start.Start.options()
	if err != nil {
		t.Fatalf("Data 查询 helper Options 无效：%v", err)
	}
	var ownerErrorInfo atomic.Pointer[dataReadOwnerErrorInfo]
	setDeliveryReadErrorObserver(func(err error) {
		ownerErrorInfo.Store(dataReadOwnerErrorDetails(err, options.Peers))
	})
	previousOpenPartition := openPartition
	openPartition = func(partitionOptions partition.Options) (*partition.Runner, error) {
		partitionOptions.ManualTicks = true
		return previousOpenPartition(partitionOptions)
	}
	runtime, err := Open(context.Background(), options)
	if err != nil {
		t.Fatalf("Data 查询 helper Runtime.Open 失败：%v", err)
	}
	writeMu := &sync.Mutex{}
	write := func(message dataReadProcessMessage) {
		writeMu.Lock()
		defer writeMu.Unlock()
		_ = encoder.Encode(message)
	}
	tickCtx, stopTicks := context.WithCancel(context.Background())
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
				runtime.groupsMu.RLock()
				groups := make([]*managedGroup, 0, len(runtime.groups))
				for _, group := range runtime.groups {
					if !group.closed {
						groups = append(groups, group)
					}
				}
				runtime.groupsMu.RUnlock()
				for _, group := range groups {
					ctx, cancel := context.WithTimeout(tickCtx, 250*time.Millisecond)
					_ = group.runner.Tick(ctx)
					cancel()
				}
			}
		}
	}()
	defer func() {
		stopTicks()
		tickWG.Wait()
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		_ = runtime.Close(ctx)
	}()
	write(dataReadProcessMessage{Event: "ready", PID: os.Getpid(), BootID: runtime.BootID()})
	hooks := &securityProcessHooks{armed: make(map[string]securityProcessHookArm), waiting: make(map[string][]chan struct{}), encoder: json.NewEncoder(dataReadProcessJSONWriter{write: write})}
	sessions := make(map[string]auth.Session)
	var sessionsMu sync.Mutex
	var sequence uint64
	for {
		var request dataReadProcessMessage
		if err := decoder.Decode(&request); err != nil {
			if !errors.Is(err, io.EOF) {
				t.Errorf("Data 查询 helper 请求读取失败：%v", err)
			}
			return
		}
		response := dataReadProcessMessage{ID: request.ID, PID: os.Getpid()}
		switch request.Op {
		case "close":
			ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
			response.Error = errorString(runtime.Close(ctx))
			cancel()
			write(response)
			return
		case "status":
			status := runtime.MetaStatus()
			response.MetaStatus = &status
			if request.Scope != nil {
				if data, ok := runtime.DataStatus(*request.Scope); ok {
					response.DataStatus = &data
					response.DataServing = processDataTargetReady(runtime, *request.Scope)
				}
			}
		case "facts":
			if request.Scope == nil {
				response.Error = "ReplicaFacts缺少真实scope"
				break
			}
			group := runtime.group(*request.Scope)
			if !runtime.isGroupOpen(group) {
				response.Error = "目标owner尚未管理"
				break
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			facts, factsErr := group.runner.ReplicaFacts(ctx)
			cancel()
			if factsErr != nil {
				response.Error = factsErr.Error()
			} else {
				response.ReplicaFacts = &facts
			}
		case "security":
			if request.Security == nil {
				response.Error = "安全命令缺失"
				break
			}
			securityResponse := runSecurityProcessCommand(runtime, hooks, sessions, &sessionsMu, &sequence, *request.Security)
			response.Security = &securityResponse
			response.Error = securityResponse.Error
		case "batch":
			session, ok := securityProcessSession(sessions, &sessionsMu, request.Handle)
			if !ok || request.Scope == nil || request.Batch == nil {
				response.Error = auth.ErrUnauthenticated.Error()
				break
			}
			ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
			proposal, proposeErr := runtime.ProposeBatchAuthorized(ctx, session, *request.Scope, *request.Batch)
			if proposeErr != nil && proposal.Done == nil {
				response.Rejected, response.Error = true, proposeErr.Error()
				cancel()
				break
			}
			outcome, open := <-proposal.Done
			cancel()
			if !open {
				response.Error = "PublishBatch completion channel 提前关闭"
			} else {
				value := dataReadBatchOutcome{Result: outcome.Result}
				if outcome.Err != nil {
					value.Err = outcome.Err.Error()
				}
				response.BatchOutcome = &value
			}
		case "queue":
			session, ok := securityProcessSession(sessions, &sessionsMu, request.Handle)
			if !ok || request.Scope == nil || request.Command == nil {
				response.Error = auth.ErrUnauthenticated.Error()
				break
			}
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			proposal, proposeErr := runtime.ProposeAuthorized(ctx, session, *request.Scope, *request.Command)
			if proposeErr != nil && proposal.Done == nil {
				response.Rejected, response.Error = true, proposeErr.Error()
				cancel()
				break
			}
			outcome, open := <-proposal.Done
			cancel()
			if !open {
				response.Error = "queue completion channel 提前关闭"
			} else if outcome.Err != nil {
				response.Error = outcome.Err.Error()
			} else {
				value := outcome.Result
				response.Result = &value
			}
		case "read":
			session, ok := securityProcessSession(sessions, &sessionsMu, request.Handle)
			if !ok || request.Scope == nil || request.Query == nil {
				response.Error = auth.ErrUnauthenticated.Error()
				break
			}
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			proof, readErr := runtime.ReadDataAuthorized(ctx, session, *request.Scope, request.Query.query())
			cancel()
			if readErr != nil {
				response.Error = readErr.Error()
				response.ErrorCategory = dataReadErrorCategory(readErr)
			} else {
				response.Proof = dataReadProofToWire(proof)
			}
		case "delivery":
			session, ok := securityProcessSession(sessions, &sessionsMu, request.Handle)
			if !ok || request.Scope == nil {
				response.Error = auth.ErrUnauthenticated.Error()
				break
			}
			capability, capErr := dataquery.NewDeliveryRequest(request.EntryID, request.Generation, request.Token)
			if capErr != nil {
				response.Error = capErr.Error()
				break
			}
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			ownerErrorInfo.Store(nil)
			proof, readErr := runtime.GetDeliveryStatusAuthorized(ctx, session, *request.Scope, capability)
			cancel()
			if readErr != nil {
				response.Error = readErr.Error()
				response.ErrorCategory = dataReadErrorCategory(readErr)
				if info := ownerErrorInfo.Load(); info != nil {
					response.OwnerErrorCategory = info.Category
					response.OwnerErrorType = info.GoType
					response.OwnerHTTPStatus = info.HTTPStatus
					response.OwnerNetworkTargetNode = info.NetworkTargetNode
				}
			} else {
				response.Proof = dataReadProofToWire(proof)
			}
		default:
			response.Error = "未知 Data 查询 helper 操作"
		}
		write(response)
	}
}

func dataReadErrorCategory(err error) string {
	switch {
	case err == nil:
		return "none"
	case errors.Is(err, auth.ErrUnauthenticated):
		return "unauthenticated"
	case errors.Is(err, auth.ErrPermissionDenied):
		return "permission_denied"
	case errors.Is(err, auth.ErrAuthorityUnavailable):
		return "authority_unavailable"
	case errors.Is(err, auth.ErrResourceLimit):
		return "auth_resource_limit"
	case errors.Is(err, auth.ErrServiceSealed), errors.Is(err, ErrExternalSealed):
		return "service_sealed"
	case errors.Is(err, ErrExternalNotReady):
		return "external_not_ready"
	case errors.Is(err, errNodeDataReadCapacity):
		return "node_read_capacity"
	case errors.Is(err, partition.ErrNotLeader):
		return "not_leader"
	case errors.Is(err, partition.ErrNotAdmitted):
		return "owner_not_admitted"
	case errors.Is(err, partition.ErrNotReady):
		return "owner_not_ready"
	case errors.Is(err, partition.ErrUnknown):
		return "owner_result_unknown"
	case errors.Is(err, metaraft.ErrNotLeader):
		return "meta_not_leader"
	case errors.Is(err, metaraft.ErrClosed):
		return "meta_closed"
	case errors.Is(err, partition.ErrStopped):
		return "owner_stopped"
	case errors.Is(err, partition.ErrMetadataUnavailable):
		return "metadata_unavailable"
	case errors.Is(err, context.Canceled):
		return "context_canceled"
	case errors.Is(err, context.DeadlineExceeded):
		return "deadline_exceeded"
	case errors.Is(err, syscall.ECONNREFUSED):
		return "connection_refused"
	case errors.Is(err, syscall.ECONNRESET):
		return "connection_reset"
	}
	var urlErr *url.Error
	if errors.As(err, &urlErr) {
		return "network_url_error"
	}
	var netErr *net.OpError
	if errors.As(err, &netErr) {
		return "network_op_error"
	}
	if _, ok := dataReadRaftPlaneHTTPStatus(err); ok {
		return "raftplane_http_error"
	}
	var fault *storage.Fault
	if errors.As(err, &fault) {
		switch fault.Code {
		case storage.FaultIO:
			return "io_error"
		case storage.FaultCorrupt:
			return "owner_state_corrupt"
		}
	}
	if errors.Is(err, dataquery.ErrQueryUnavailable) {
		return "query_unavailable"
	}
	if errors.Is(err, dataquery.ErrBudgetExceeded) {
		return "query_budget_exceeded"
	}
	return "owner_read_error"
}

func dataReadOwnerErrorDetails(err error, peers []raftplane.Peer) *dataReadOwnerErrorInfo {
	if err == nil {
		return nil
	}
	httpStatus, _ := dataReadRaftPlaneHTTPStatus(err)
	return &dataReadOwnerErrorInfo{Category: dataReadErrorCategory(err), GoType: fmt.Sprintf("%T", err), HTTPStatus: httpStatus,
		NetworkTargetNode: dataReadNetworkTargetNode(err, peers)}
}

func dataReadNetworkTargetNode(err error, peers []raftplane.Peer) string {
	var urlErr *url.Error
	if !errors.As(err, &urlErr) {
		return ""
	}
	requestURL, parseErr := url.Parse(urlErr.URL)
	if parseErr != nil || requestURL.Host == "" {
		return ""
	}
	for _, peer := range peers {
		endpoint := peer.Endpoint
		if !strings.Contains(endpoint, "://") {
			endpoint = "https://" + endpoint
		}
		parsed, parseErr := url.Parse(endpoint)
		if parseErr == nil && parsed.Host == requestURL.Host {
			return peer.NodeUID
		}
	}
	return ""
}

func dataReadSafeErrorLabel(category string) string {
	switch category {
	case "unauthenticated":
		return "unauthenticated"
	case "permission_denied":
		return "permission denied"
	case "authority_unavailable":
		return "authority unavailable"
	case "service_sealed":
		return "service sealed"
	case "external_not_ready":
		return "external service not ready"
	case "node_read_capacity":
		return "node read capacity reached"
	case "not_leader":
		return "partition not leader"
	case "owner_not_admitted":
		return "owner read not admitted"
	case "owner_not_ready":
		return "owner not ready"
	case "owner_result_unknown":
		return "owner read result unknown"
	case "meta_not_leader":
		return "metadata raft not leader"
	case "meta_closed":
		return "metadata raft closed"
	case "owner_stopped":
		return "owner stopped"
	case "metadata_unavailable":
		return "metadata unavailable"
	case "context_canceled":
		return "request canceled"
	case "deadline_exceeded":
		return "request deadline exceeded"
	case "connection_refused":
		return "connection refused"
	case "connection_reset":
		return "connection reset"
	case "io_error":
		return "storage I/O fault"
	case "owner_state_corrupt":
		return "owner state corrupt"
	case "query_unavailable":
		return "query unavailable"
	case "query_budget_exceeded":
		return "query budget exceeded"
	case "network_url_error":
		return "network URL error"
	case "network_op_error":
		return "network operation error"
	case "raftplane_http_error":
		return "RaftPlane HTTP error"
	case "auth_resource_limit":
		return "authentication resource limit"
	case "empty_response":
		return "helper returned no proof"
	default:
		return "read request failed"
	}
}

func dataReadRaftPlaneHTTPStatus(err error) (int, bool) {
	if err == nil {
		return 0, false
	}
	const prefix = "RaftPlane HTTP "
	message := err.Error()
	if !strings.HasPrefix(message, prefix) {
		return 0, false
	}
	statusText, _, ok := strings.Cut(strings.TrimPrefix(message, prefix), ":")
	if !ok {
		return 0, false
	}
	status, parseErr := strconv.Atoi(statusText)
	if parseErr != nil || status < 100 || status > 599 {
		return 0, false
	}
	return status, true
}

func errorString(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

type dataReadProcessJSONWriter struct{ write func(dataReadProcessMessage) }

func (w dataReadProcessJSONWriter) Write(data []byte) (int, error) {
	var message securityProcessMessage
	if err := json.Unmarshal(data, &message); err != nil {
		return 0, err
	}
	w.write(dataReadProcessMessage{Event: message.Event, PID: message.PID})
	return len(data), nil
}

type dataReadProcess struct {
	cmd     *exec.Cmd
	stdin   io.WriteCloser
	encoder *json.Encoder
	writeMu sync.Mutex
	mu      sync.Mutex
	seq     atomic.Uint64
	pending map[string]chan dataReadProcessMessage
	events  chan dataReadProcessMessage
	dead    chan struct{}
	stderr  *securityProcessStderr
}

func startDataReadProcess(t *testing.T, start processStartJSON) *dataReadProcess {
	t.Helper()
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	command := exec.Command(executable, "-test.run=^TestDataReadProcessHelper$")
	command.Env = append(os.Environ(), dataReadProcessHelperEnv+"=1")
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
	process := &dataReadProcess{cmd: command, stdin: stdin, encoder: json.NewEncoder(stdin), pending: make(map[string]chan dataReadProcessMessage), events: make(chan dataReadProcessMessage, 16), dead: make(chan struct{}), stderr: stderr}
	t.Logf("Data-read helper started node=%s pid=%d datadir=%s", start.NodeUID, command.Process.Pid, start.DataDir)
	go process.read(stdout)
	if err := process.write(dataReadProcessMessage{Start: &start}); err != nil {
		process.kill(t, "启动消息写入失败")
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	select {
	case ready := <-process.events:
		if ready.Event != "ready" || ready.PID != command.Process.Pid || ready.BootID == ([16]byte{}) {
			process.kill(t, "PID/BootID 启动事实无效")
			t.Fatalf("Data-read helper 未报告真实PID/BootID：%+v", ready)
		}
	case <-ctx.Done():
		process.kill(t, "等待真实ready超时")
		t.Fatalf("Data-read helper 启动超时：%v", ctx.Err())
	case <-process.dead:
		t.Fatalf("Data-read helper 提前退出：%s", stderr.String())
	}
	return process
}

func (p *dataReadProcess) read(reader io.Reader) {
	defer close(p.dead)
	decoder := json.NewDecoder(bufio.NewReader(reader))
	for {
		var message dataReadProcessMessage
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
		if message.ID == "" {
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

func (p *dataReadProcess) write(message dataReadProcessMessage) error {
	p.writeMu.Lock()
	defer p.writeMu.Unlock()
	return p.encoder.Encode(message)
}

func (p *dataReadProcess) request(ctx context.Context, request dataReadProcessMessage) (dataReadProcessMessage, error) {
	if request.ID == "" {
		request.ID = fmt.Sprintf("%d", p.seq.Add(1))
	}
	waiter := make(chan dataReadProcessMessage, 1)
	p.mu.Lock()
	p.pending[request.ID] = waiter
	p.mu.Unlock()
	if err := p.write(request); err != nil {
		return dataReadProcessMessage{}, err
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
		return dataReadProcessMessage{}, ctx.Err()
	case <-p.dead:
		return dataReadProcessMessage{}, fmt.Errorf("Data-read 子进程退出 pid=%d stderr=%s", p.cmd.Process.Pid, p.stderr.String())
	}
}

func (p *dataReadProcess) security(ctx context.Context, message securityProcessMessage) (securityProcessMessage, error) {
	response, err := p.request(ctx, dataReadProcessMessage{Op: "security", Security: &message})
	securityResponse := response.SecurityResponse()
	if err != nil && securityResponse.Error == "" {
		securityResponse.Error = err.Error()
	}
	return securityResponse, err
}

func (m dataReadProcessMessage) SecurityResponse() securityProcessMessage {
	if m.Security != nil {
		return *m.Security
	}
	return securityProcessMessage{Error: m.Error, Value: nil}
}

func (p *dataReadProcess) kill(t *testing.T, reason string) int {
	t.Helper()
	if p.cmd.Process == nil {
		return -1
	}
	_ = p.cmd.Process.Kill()
	_ = p.stdin.Close()
	waitErr := p.cmd.Wait()
	if p.cmd.ProcessState == nil {
		t.Fatalf("被杀 Data-read helper 没有真实退出状态：%s", reason)
	}
	code := p.cmd.ProcessState.ExitCode()
	t.Logf("Data-read helper killed reason=%s pid=%d exit=%d wait=%v", reason, p.cmd.Process.Pid, code, waitErr)
	if waitErr == nil || code == 0 {
		t.Fatalf("Data-read helper 未被真实终止：reason=%s exit=%d", reason, code)
	}
	return code
}

func (p *dataReadProcess) close(t *testing.T, ctx context.Context) error {
	t.Helper()
	if p == nil || p.cmd.ProcessState != nil {
		return nil
	}
	_, requestErr := p.request(ctx, dataReadProcessMessage{Op: "close"})
	if requestErr != nil {
		select {
		case <-p.dead:
		case <-time.After(500 * time.Millisecond):
			_ = p.cmd.Process.Kill()
		}
		_ = p.stdin.Close()
		waitErr := p.cmd.Wait()
		return fmt.Errorf("Data-read helper未能正常关闭；清理时已等待退出 pid=%d request=%v wait=%v stderr=%s", p.cmd.Process.Pid, requestErr, waitErr, p.stderr.String())
	}
	_ = p.stdin.Close()
	if waitErr := p.cmd.Wait(); waitErr != nil {
		return fmt.Errorf("Data-read helper正常关闭后Wait失败 pid=%d wait=%v stderr=%s", p.cmd.Process.Pid, waitErr, p.stderr.String())
	}
	return nil
}

func TestDataReadThreeProcessDeliveryReceiptSurvivesLeaderKillAndRestart(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 360*time.Second)
	defer cancel()
	network := newProcessNetwork(t, 3)
	processes := make([]*dataReadProcess, 3)
	startAll := func() {
		for index := range processes {
			processes[index] = startDataReadProcess(t, network.startJSON(index))
		}
	}
	closeAll := func() {
		for index, process := range processes {
			if process == nil || process.cmd.ProcessState != nil {
				continue
			}
			closeCtx, closeCancel := context.WithTimeout(context.Background(), 25*time.Second)
			if err := process.close(t, closeCtx); err != nil {
				t.Errorf("关闭 Data-read node%d 失败：%v", index, err)
			}
			closeCancel()
			processes[index] = nil
		}
	}
	defer closeAll()
	startAll()
	metaLeader := waitDataReadMetaLeader(t, ctx, processes)
	t.Logf("初始Meta Leader node%d pid=%d", metaLeader, processes[metaLeader].cmd.Process.Pid)
	key := newSecurityProcessKey(t)
	definition := processQueueDefinition()
	definition.UID = "m3b2a-read-process-queue"
	definition.Name = "m3b2a-read-process-queue"
	definition.DevelopmentSingleNode = false
	queueResource := meta.Resource{Kind: meta.ResourceQueue, ClusterUID: "m2c-process-cluster", QueueUID: definition.UID}
	clusterResource := meta.Resource{Kind: meta.ResourceCluster, ClusterUID: "m2c-process-cluster"}
	role := meta.RoleRecord{ID: "data-read-root", Revision: 1, Grants: []meta.Grant{
		{Permission: meta.PermissionAuditRead, Resource: queueResource},
		{Permission: meta.PermissionClusterConfigure, Resource: clusterResource},
		{Permission: meta.PermissionCredentialManage, Resource: clusterResource},
		{Permission: meta.PermissionQueueConfigure, Resource: queueResource},
		{Permission: meta.PermissionQueueConsume, Resource: queueResource},
		{Permission: meta.PermissionQueueInspect, Resource: queueResource},
		{Permission: meta.PermissionQueuePublish, Resource: queueResource},
	}}
	bootstrap := meta.BootstrapSecurityInput{Credential: securityCredential(t, key, "data-read-root", []meta.RoleID{role.ID}), Role: role}
	boot, err := processes[metaLeader].security(ctx, securityProcessMessage{Op: "bootstrap", Bootstrap: &bootstrap})
	if err != nil {
		t.Fatalf("真实三 PID Bootstrap 失败：%v", err)
	}
	var bootOutcome metaraft.Outcome
	if err := json.Unmarshal(boot.Value, &bootOutcome); err != nil || bootOutcome.Err != nil || bootOutcome.Result.Code != meta.CodeApplied {
		t.Fatalf("三 PID Bootstrap 未 APPLIED：outcome=%+v decodeErr=%v", bootOutcome, err)
	}
	handles := dataReadAuthenticateAll(t, ctx, processes, key.raw)
	part := meta.PartitionDefinition{UID: definition.Partitions[0], QueueUID: definition.UID, OwnerGroupUID: "m3b2a-read-process-owner", PlacementEpoch: 1, State: meta.PartitionCreating,
		Replicas: []meta.ReplicaPlacement{{NodeUID: meta.NodeUID(network.peers[0].NodeUID), ReplicaID: 1}, {NodeUID: meta.NodeUID(network.peers[1].NodeUID), ReplicaID: 2}, {NodeUID: meta.NodeUID(network.peers[2].NodeUID), ReplicaID: 3}}}
	create := meta.Command{Kind: meta.CmdCreateQueue, ClusterUID: "m2c-process-cluster", MetaGroupUID: "m2c-process-meta", Admin: fakePrincipalAdmin("m3b2a-read-create", "read process test"), CreateQueue: &meta.CreateQueueInput{Definition: definition, Partitions: []meta.PartitionDefinition{part}}}
	created, err := processes[metaLeader].security(ctx, securityProcessMessage{Op: "meta-propose", Handle: handles[metaLeader], Command: &create})
	if err != nil {
		t.Fatalf("三 PID CreateQueue 请求失败：%v", err)
	}
	var createOutcome metaraft.Outcome
	if err := json.Unmarshal(created.Value, &createOutcome); err != nil || createOutcome.Err != nil || createOutcome.Result.Code != meta.CodeApplied {
		t.Fatalf("三 PID CreateQueue 未 APPLIED：outcome=%+v decodeErr=%v", createOutcome, err)
	}
	scope := logcodec.Scope{ClusterUID: "m2c-process-cluster", QueueUID: definition.UID, PartitionUID: definition.Partitions[0], OwnerGroupUID: part.OwnerGroupUID}
	waitDataReadQueueActive(t, ctx, processes, handles, definition.UID)
	dataLeader := waitDataReadLeader(t, ctx, processes, &scope)
	t.Logf("初始Data Leader node%d pid=%d", dataLeader, processes[dataLeader].cmd.Process.Pid)
	handles = dataReadAuthenticateAll(t, ctx, processes, key.raw)
	body := []byte("delivery receipt survives restart")
	publish := queue.BatchCommand{Kind: queue.CmdPublishBatch, QueueUID: scope.QueueUID, PartitionUID: scope.PartitionUID,
		Publish: &queue.PublishBatchInput{Policy: definition.Policy, Envelopes: []queue.MessageEnvelope{{Metadata: queue.EnvelopeMetadata{MessageID: "m3b2a-read-process-message", Headers: []queue.Header{{Key: "source", Value: "process"}}}, Body: body}}}}
	var published dataReadBatchOutcome
	for {
		response, callErr := processes[dataLeader].request(ctx, dataReadProcessMessage{Op: "batch", Handle: handles[dataLeader], Scope: &scope, Batch: &publish})
		if callErr != nil && response.Rejected {
			if strings.Contains(response.Error, ErrCreationProof.Error()) || strings.Contains(response.Error, partition.ErrMetadataUnavailable.Error()) {
				dataLeader = waitDataReadLeader(t, ctx, processes, &scope)
				continue
			}
			t.Fatalf("真实 PublishBatch 在owner接纳前被非预期拒绝：%v", callErr)
		}
		if callErr != nil || response.BatchOutcome == nil {
			t.Fatalf("真实 PublishBatch 未完成：response=%+v err=%v", response, callErr)
		}
		published = *response.BatchOutcome
		break
	}
	if published.Err != "" || len(published.Result.Items) != 1 || published.Result.Items[0].Code != queue.CodeApplied {
		t.Fatalf("三 PID PublishBatch 未 APPLIED：%+v", published)
	}
	entryID := published.Result.Items[0].EntryID
	getTask := dataReadQueryWire{Kind: dataquery.KindTask, Consistency: dataquery.ConsistencyLinearizable, EntryID: entryID}
	taskResponse, taskErr := processes[dataLeader].request(ctx, dataReadProcessMessage{Op: "read", Handle: handles[dataLeader], Scope: &scope, Query: &getTask})
	if taskErr != nil || taskResponse.Proof == nil || taskResponse.Proof.Task == nil {
		t.Fatalf("真实GetTask线性读取失败：proof=%+v err=%v", taskResponse.Proof, taskErr)
	}
	task := taskResponse.Proof.Task
	if taskResponse.Proof.Scope != scope || taskResponse.Proof.Consistency != dataquery.ConsistencyLinearizable || taskResponse.Proof.ReadIndex == 0 || taskResponse.Proof.AppliedIndex < published.Result.Items[0].AppliedPosition.Index ||
		task.EntryID != entryID || task.MessageID != "m3b2a-read-process-message" || task.BodySize != uint64(len(body)) || task.Generation != 0 || task.State != queue.StateAvailable || len(task.Headers) != 1 || task.Headers[0] != (queue.Header{Key: "source", Value: "process"}) {
		t.Fatalf("GetTask摘要缺少真实身份、metadata、正文长度或generation-0事实：proof=%+v", taskResponse.Proof)
	}
	lookup := dataReadQueryWire{Kind: dataquery.KindMessageIDs, Consistency: dataquery.ConsistencyLinearizable, MessageID: "m3b2a-read-process-message", Limit: 1}
	lookupResponse, lookupErr := processes[dataLeader].request(ctx, dataReadProcessMessage{Op: "read", Handle: handles[dataLeader], Scope: &scope, Query: &lookup})
	if lookupErr != nil || lookupResponse.Proof == nil || len(lookupResponse.Proof.Tasks) != 1 || !reflect.DeepEqual(lookupResponse.Proof.Tasks[0], *task) {
		t.Fatalf("真实LookupMessageIDs未返回匹配的白名单摘要：proof=%+v err=%v", lookupResponse.Proof, lookupErr)
	}
	token := []byte("0123456789abcdef0123456789abcdef")
	tokenHash := queue.TokenHash(sha256.Sum256(token))
	claim := queue.Command{Kind: queue.CmdClaim, QueueUID: scope.QueueUID, PartitionUID: scope.PartitionUID, EntryID: entryID, Generation: published.Result.Items[0].Generation,
		Claim: &queue.ClaimInput{ExpectedReadySequence: published.Result.Items[0].AppliedPosition, TokenHash: tokenHash, LeaseDuration: definition.Policy.LeaseDuration}}
	claimed := dataReadQueueProposeEventually(t, ctx, processes, &dataLeader, handles, scope, claim)
	if claimed.Code != queue.CodeApplied {
		t.Fatalf("真实 Claim 未 APPLIED：%+v", claimed)
	}
	delivery, err := processes[dataLeader].request(ctx, dataReadProcessMessage{Op: "delivery", Handle: handles[dataLeader], Scope: &scope, EntryID: entryID, Generation: claimed.Generation, Token: token})
	if err != nil || delivery.Proof == nil || delivery.Proof.Delivery == nil || delivery.Proof.Delivery.State != dataquery.DeliveryActive {
		t.Fatalf("真实 ACTIVE Delivery 查询失败：proof=%+v err=%v", delivery.Proof, err)
	}
	ack := queue.Command{Kind: queue.CmdACK, QueueUID: scope.QueueUID, PartitionUID: scope.PartitionUID, EntryID: entryID, Generation: claimed.Generation, ACK: &queue.ACKInput{TokenHash: tokenHash}}
	acked := dataReadQueueProposeEventually(t, ctx, processes, &dataLeader, handles, scope, ack)
	if acked.Code != queue.CodeApplied {
		t.Fatalf("真实 ACK 未 APPLIED：%+v", acked)
	}
	requiredIndex := acked.AppliedPosition.Index
	queryDelivery := func(index int) (*dataReadProofWire, dataReadProcessDiagnostic) {
		process := processes[index]
		diagnostic := dataReadProcessDiagnostic{PID: process.cmd.Process.Pid}
		response, readErr := processes[index].request(ctx, dataReadProcessMessage{Op: "delivery", Handle: handles[index], Scope: &scope, EntryID: entryID, Generation: claimed.Generation, Token: token})
		if readErr != nil {
			diagnostic.ErrorCategory = response.ErrorCategory
			if diagnostic.ErrorCategory == "" {
				diagnostic.ErrorCategory = dataReadErrorCategory(readErr)
			}
			diagnostic.ResponseError = dataReadSafeErrorLabel(diagnostic.ErrorCategory)
			diagnostic.OwnerErrorCategory = response.OwnerErrorCategory
			diagnostic.OwnerErrorType = response.OwnerErrorType
			diagnostic.OwnerHTTPStatus = response.OwnerHTTPStatus
			diagnostic.OwnerNetworkTargetNode = response.OwnerNetworkTargetNode
			status, statusErr := process.request(ctx, dataReadProcessMessage{Op: "status", Scope: &scope})
			if statusErr != nil {
				diagnostic.StatusErrorCategory = dataReadErrorCategory(statusErr)
			} else {
				diagnostic.Status = dataReadStatusProjection(status.MetaStatus, status.DataStatus)
			}
			return nil, diagnostic
		}
		if response.Proof == nil {
			diagnostic.ResponseError = "helper returned no proof"
			diagnostic.ErrorCategory = "empty_response"
		}
		return response.Proof, diagnostic
	}
	assertCompletionReceipt := func(label string, proof *dataReadProofWire, diagnostic dataReadProcessDiagnostic) {
		t.Helper()
		if proof == nil || proof.Scope != scope || proof.Consistency != dataquery.ConsistencyLinearizable || proof.Delivery == nil || proof.Delivery.State != dataquery.DeliveryInactiveOrResultNotRetained || proof.Delivery.Receipts.Completion == nil || proof.ReadIndex == 0 || proof.AppliedIndex < requiredIndex || proof.CommitIndex < proof.AppliedIndex {
			diagnosticJSON, marshalErr := json.Marshal(diagnostic)
			if marshalErr != nil {
				t.Fatalf("%s没有返回同token ACK首次回执的线性证明：proof=%+v readDiagnostic=<json marshal failed>", label, proof)
			}
			t.Fatalf("%s没有返回同token ACK首次回执的线性证明：proof=%+v readDiagnostic=%s", label, proof, diagnosticJSON)
		}
	}
	proof, diagnostic := queryDelivery(dataLeader)
	assertCompletionReceipt("切主前", proof, diagnostic)
	oldLeader := dataLeader
	processes[oldLeader].kill(t, "kill旧Data Leader并等待真实PID退出")
	processes[oldLeader] = nil
	dataLeader = waitDataReadLeader(t, ctx, processes, &scope)
	handles = dataReadAuthenticateAll(t, ctx, processes, key.raw)
	proof, diagnostic = queryDelivery(dataLeader)
	assertCompletionReceipt("切主后新Leader", proof, diagnostic)
	closeAll()
	startAll()
	handles = dataReadAuthenticateAll(t, ctx, processes, key.raw)
	dataLeader = waitDataReadLeader(t, ctx, processes, &scope)
	proof, diagnostic = queryDelivery(dataLeader)
	assertCompletionReceipt("全部重启后的新Leader", proof, diagnostic)
	deadline := time.NewTimer(30 * time.Second)
	defer deadline.Stop()
	for {
		allCaughtUp := true
		for index, process := range processes {
			response, factsErr := process.request(ctx, dataReadProcessMessage{Op: "facts", Scope: &scope})
			facts := response.ReplicaFacts
			if factsErr != nil || facts == nil || facts.AppliedIndex < requiredIndex || facts.CommitIndex < requiredIndex || facts.PersistedIndex < requiredIndex {
				allCaughtUp = false
				if ctx.Err() != nil {
					t.Fatalf("重启后node%d真实ReplicaFacts未覆盖ACK index=%d：facts=%+v err=%v", index, requiredIndex, facts, factsErr)
				}
			}
		}
		if allCaughtUp {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatalf("等待三副本追平ACK事实超时：%v", ctx.Err())
		case <-deadline.C:
			t.Fatalf("重启后所有副本未能在30秒内追平ACK index=%d", requiredIndex)
		case <-time.After(50 * time.Millisecond):
		}
	}
}

func dataReadStatusProjection(metaStatus *metaraft.Status, dataStatus *partition.Status) *dataReadNodeStatusWire {
	status := &dataReadNodeStatusWire{}
	if metaStatus != nil {
		status.MetaEnabled = metaStatus.Enabled
		status.MetaLeader = metaStatus.Leader
		status.MetaLeaderID = metaStatus.LeaderID
		status.MetaReady = metaStatus.Ready
		status.MetaRunID = metaStatus.RunID
		status.MetaEpoch = metaStatus.Epoch
		status.MetaSession = metaStatus.LeaderSession
		status.MetaTerm = metaStatus.Term
		status.MetaCommit = metaStatus.CommitIndex
		status.MetaApplied = metaStatus.AppliedIndex
		if metaStatus.Fault != nil {
			status.MetaFaultCode = string(metaStatus.Fault.Code)
		}
	}
	if dataStatus != nil {
		status.DataEnabled = dataStatus.Enabled
		status.DataLeader = dataStatus.Leader
		status.DataReady = dataStatus.Ready
		status.DataRunID = dataStatus.RunID
		status.DataEpoch = dataStatus.Epoch
		status.DataSession = dataStatus.LeaderSession
		status.DataTerm = dataStatus.Term
		status.DataCommit = dataStatus.Commit
		status.DataApplied = dataStatus.Applied
		status.DataFaultCode = string(dataStatus.Fault)
	}
	return status
}

func dataReadAuthenticateAll(t *testing.T, ctx context.Context, processes []*dataReadProcess, raw string) []string {
	t.Helper()
	handles := make([]string, len(processes))
	for index, process := range processes {
		if process == nil {
			continue
		}
		for {
			response, err := process.security(ctx, securityProcessMessage{Op: "authenticate", Key: raw})
			if err == nil && response.Handle != "" {
				handles[index] = response.Handle
				break
			}
			select {
			case <-ctx.Done():
				t.Fatalf("node%d API key认证未就绪：response=%+v err=%v ctx=%v", index, response, err, ctx.Err())
			case <-time.After(25 * time.Millisecond):
			}
		}
	}
	return handles
}

func waitDataReadMetaLeader(t *testing.T, ctx context.Context, processes []*dataReadProcess) int {
	t.Helper()
	for {
		for index, process := range processes {
			if process == nil {
				continue
			}
			response, err := process.request(ctx, dataReadProcessMessage{Op: "status"})
			if err == nil && response.MetaStatus != nil && response.MetaStatus.Leader && response.MetaStatus.Enabled && response.MetaStatus.Ready && response.MetaStatus.Fault == nil {
				return index
			}
		}
		select {
		case <-ctx.Done():
			t.Fatalf("三 PID Meta leader 未就绪：%v", ctx.Err())
		case <-time.After(30 * time.Millisecond):
		}
	}
}

// processDataTargetReady 观察该进程当前授权安装、目标和策略均就绪。
func processDataTargetReady(runtime *Runtime, scope logcodec.Scope) bool {
	if runtime.externalReadyForUse(meta.AuthorityData) != nil {
		return false
	}
	group := runtime.group(scope)
	if !runtime.isGroupOpen(group) {
		return false
	}
	status := group.runner.Status()
	return status.Ready && status.Leader && group.runner.PolicyReady() && runtime.dataGate.Load().DataTargetReady(status.DataTarget)
}

func waitDataReadLeader(t *testing.T, ctx context.Context, processes []*dataReadProcess, scope *logcodec.Scope) int {
	t.Helper()
	// 杀掉同节点上的Data与Meta双Leader后，Data新Leader必须先观察到当前已就绪的Meta领导状态。
	for {
		statuses := make([]dataReadProcessMessage, len(processes))
		metaLeaders := make([]int, 0, 1)
		dataLeaders := make([]int, 0, 1)
		for index, process := range processes {
			if process == nil {
				continue
			}
			response, err := process.request(ctx, dataReadProcessMessage{Op: "status", Scope: scope})
			if err != nil {
				continue
			}
			statuses[index] = response
			if response.MetaStatus != nil && response.MetaStatus.Enabled && response.MetaStatus.Ready && response.MetaStatus.Leader && response.MetaStatus.Fault == nil {
				metaLeaders = append(metaLeaders, index)
			}
			if response.DataStatus != nil && response.DataStatus.Enabled && response.DataStatus.Ready && response.DataStatus.Leader && response.DataStatus.Fault == "" {
				dataLeaders = append(dataLeaders, index)
			}
		}
		if len(metaLeaders) == 1 && len(dataLeaders) == 1 {
			metaStatus := statuses[metaLeaders[0]].MetaStatus
			dataLeaderIndex := dataLeaders[0]
			localMetaStatus := statuses[dataLeaderIndex].MetaStatus
			if statuses[dataLeaderIndex].DataServing && localMetaStatus != nil && localMetaStatus.Enabled && localMetaStatus.Ready && localMetaStatus.Fault == nil &&
				localMetaStatus.LeaderID == metaStatus.LeaderID && localMetaStatus.Term == metaStatus.Term {
				return dataLeaderIndex
			}
		}
		select {
		case <-ctx.Done():
			t.Fatalf("三 PID Data leader 未就绪：%v", ctx.Err())
		case <-time.After(30 * time.Millisecond):
		}
	}
}

func waitDataReadQueueActive(t *testing.T, ctx context.Context, processes []*dataReadProcess, handles []string, uid queue.QueueUID) {
	t.Helper()
	query := metastore.Query{Kind: metastore.QueryQueueTopology, QueueUID: uid}
	for {
		for index, process := range processes {
			response, err := process.security(ctx, securityProcessMessage{Op: "meta-read", Handle: handles[index], Query: &query})
			if err != nil {
				continue
			}
			var proof metaraft.ReadProof
			if json.Unmarshal(response.Value, &proof) == nil && proof.Value.Topology != nil && proof.Value.Topology.Definition.Mode == queue.ModeActive {
				return
			}
		}
		select {
		case <-ctx.Done():
			t.Fatalf("真实队列未进入ACTIVE：%v", ctx.Err())
		case <-time.After(50 * time.Millisecond):
		}
	}
}

func dataReadQueueProposeEventually(t *testing.T, ctx context.Context, processes []*dataReadProcess, leader *int, handles []string, scope logcodec.Scope, command queue.Command) queue.Result {
	t.Helper()
	for {
		response, err := processes[*leader].request(ctx, dataReadProcessMessage{Op: "queue", Handle: handles[*leader], Scope: &scope, Command: &command})
		if err == nil && response.Result != nil {
			return *response.Result
		}
		if err != nil && response.Rejected && (strings.Contains(response.Error, ErrCreationProof.Error()) || strings.Contains(response.Error, partition.ErrMetadataUnavailable.Error())) {
			*leader = waitDataReadLeader(t, ctx, processes, &scope)
			continue
		}
		t.Fatalf("真实Queue命令未完成：response=%+v err=%v", response, err)
	}
}
