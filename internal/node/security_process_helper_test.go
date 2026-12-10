package node

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metaraft"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/partition"
	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/raftplane"
)

// securityProcessMessage 是安全进程测试专用协议；opaque session 从不离开子进程。
type securityProcessMessage struct {
	ID                string                       `json:"id,omitempty"`
	Op                string                       `json:"op,omitempty"`
	Event             string                       `json:"event,omitempty"`
	Phase             string                       `json:"phase,omitempty"`
	Error             string                       `json:"error,omitempty"`
	AdmissionRejected bool                         `json:"admission_rejected,omitempty"`
	DataServing       bool                         `json:"data_serving,omitempty"`
	Diagnostic        string                       `json:"diagnostic,omitempty"`
	Start             *processStartJSON            `json:"start,omitempty"`
	Key               string                       `json:"key,omitempty"`
	Handle            string                       `json:"handle,omitempty"`
	Hook              string                       `json:"hook,omitempty"`
	HookPartition     queue.PartitionUID           `json:"hook_partition,omitempty"`
	HookAction        meta.ActionID                `json:"hook_action,omitempty"`
	Command           *meta.Command                `json:"command,omitempty"`
	Bootstrap         *meta.BootstrapSecurityInput `json:"bootstrap,omitempty"`
	Query             *metastore.Query             `json:"query,omitempty"`
	Scope             *logcodec.Scope              `json:"scope,omitempty"`
	QueueCommand      *queue.Command               `json:"queue_command,omitempty"`
	EntryID           queue.EntryID                `json:"entry_id,omitempty"`
	Value             json.RawMessage              `json:"value,omitempty"`
	Body              []byte                       `json:"body,omitempty"`
	PID               int                          `json:"pid,omitempty"`
	BootID            [16]byte                     `json:"boot_id,omitempty"`
	MetaStatus        *metaraft.Status             `json:"meta_status,omitempty"`
	DataStatus        *partition.Status            `json:"data_status,omitempty"`
	TaskFound         bool                         `json:"task_found,omitempty"`
	Task              *queue.TaskRecord            `json:"task,omitempty"`
}

type securityProcessHooks struct {
	mu       sync.Mutex
	armed    map[string]securityProcessHookArm
	waiting  map[string][]chan struct{}
	encoder  *json.Encoder
	encodeMu sync.Mutex
}

type securityProcessHookArm struct {
	release   chan struct{}
	partition queue.PartitionUID
	action    meta.ActionID
}

type securityPolicyHookEvent struct {
	Queue     queue.QueueUID     `json:"Queue"`
	Partition queue.PartitionUID `json:"Partition"`
	Action    meta.ActionID      `json:"Action"`
}

func (h *securityProcessHooks) emit(message securityProcessMessage) {
	h.encodeMu.Lock()
	defer h.encodeMu.Unlock()
	_ = h.encoder.Encode(message)
}

func (h *securityProcessHooks) wait(phase string, identity any) {
	h.mu.Lock()
	arm, ok := h.armed[phase]
	if ok && phase == "policy-observation" {
		if event, valid := identity.(securityPolicyHookEvent); valid &&
			((arm.partition != "" && arm.partition != event.Partition) || (arm.action != "" && arm.action != event.Action)) {
			h.mu.Unlock()
			return
		}
	}
	if ok {
		delete(h.armed, phase)
		h.waiting[phase] = append(h.waiting[phase], arm.release)
	}
	h.mu.Unlock()
	if !ok {
		return
	}
	h.emit(securityProcessMessage{Event: "hook", Phase: phase, Value: mustSecurityJSON(identity), PID: os.Getpid()})
	<-arm.release
}

func mustSecurityJSON(value any) json.RawMessage {
	encoded, _ := json.Marshal(value)
	return encoded
}

// TestSecurityProcessHelper 仅由新安全进程测试通过环境标记启动。
func TestSecurityProcessHelper(t *testing.T) {
	if os.Getenv("RIVETMQ_SECURITY_PROCESS_HELPER") != "1" {
		return
	}
	decoder := json.NewDecoder(bufio.NewReader(os.Stdin))
	encoder := json.NewEncoder(os.Stdout)
	var start securityProcessMessage
	if err := decoder.Decode(&start); err != nil || start.Start == nil {
		t.Fatalf("读取安全helper启动消息失败: %v", err)
	}
	options, err := start.Start.options()
	if err != nil {
		t.Fatalf("安全helper Options无效: %v", err)
	}
	hooks := &securityProcessHooks{armed: make(map[string]securityProcessHookArm), waiting: make(map[string][]chan struct{}), encoder: encoder}
	if start.Hook != "" {
		hooks.armed[start.Hook] = securityProcessHookArm{release: make(chan struct{})}
	}
	securityTestHooks.AfterServiceRegistration = func(instance meta.ServiceInstanceID) { hooks.wait("registration", instance) }
	securityTestHooks.AfterGateInstallBeforeAck = func(epoch uint64, digest [32]byte) {
		hooks.wait("install-before-ack", struct {
			Epoch  uint64
			Digest [32]byte
		}{epoch, digest})
	}
	securityTestHooks.AfterInstallAck = func(receipt meta.ServiceInstallReceipt) { hooks.wait("install-ack", receipt) }
	securityTestHooks.BeforePolicyObservation = func(queueUID queue.QueueUID, partitionUID queue.PartitionUID, action meta.ActionID) {
		hooks.wait("policy-observation", securityPolicyHookEvent{Queue: queueUID, Partition: partitionUID, Action: action})
	}
	securityTestHooks.AfterExternalSealJoinBeforeStopSign = func(instance meta.ServiceInstanceID) { hooks.wait("seal-before-stop-sign", instance) }
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	runtime, err := Open(ctx, options)
	if err != nil {
		t.Fatalf("安全helper启动Runtime失败: %v", err)
	}
	defer func() {
		closeCtx, closeCancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer closeCancel()
		if closeErr := runtime.Close(closeCtx); closeErr != nil {
			t.Errorf("安全helper Runtime.Close失败: %v", closeErr)
		}
	}()
	writeSecurityProcessMessage(encoder, hooks, securityProcessMessage{Event: "ready", PID: os.Getpid(), BootID: runtime.BootID()})
	sessions := make(map[string]auth.Session)
	var sessionsMu sync.Mutex
	var sequence uint64
	for {
		var request securityProcessMessage
		if err := decoder.Decode(&request); err != nil {
			if !errors.Is(err, io.EOF) {
				t.Errorf("读取安全helper命令失败: %v", err)
			}
			return
		}
		if request.Op == "close" {
			writeSecurityProcessMessage(encoder, hooks, securityProcessMessage{ID: request.ID})
			return
		}
		go func(request securityProcessMessage) {
			response := runSecurityProcessCommand(runtime, hooks, sessions, &sessionsMu, &sequence, request)
			writeSecurityProcessMessage(encoder, hooks, response)
		}(request)
	}
}

func writeSecurityProcessMessage(encoder *json.Encoder, hooks *securityProcessHooks, message securityProcessMessage) {
	hooks.encodeMu.Lock()
	defer hooks.encodeMu.Unlock()
	_ = encoder.Encode(message)
}

func runSecurityProcessCommand(runtime *Runtime, hooks *securityProcessHooks, sessions map[string]auth.Session, sessionsMu *sync.Mutex, sequence *uint64, request securityProcessMessage) securityProcessMessage {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	response := securityProcessMessage{ID: request.ID}
	switch request.Op {
	case "enforcement_diagnostics":
		response.Diagnostic = publicProcessEnforcementDiagnostics(ctx, runtime)
	case "status":
		status := runtime.MetaStatus()
		response.MetaStatus = &status
		if status.Fault != nil {
			response.Diagnostic = securityFaultCauseChain(status.Fault)
		}
		if request.Scope != nil {
			if data, ok := runtime.DataStatus(*request.Scope); ok {
				response.DataStatus = &data
				response.DataServing = processDataTargetReady(runtime, *request.Scope)
			}
		}
	case "bootstrap":
		if request.Bootstrap == nil {
			response.Error = "bootstrap输入缺失"
			break
		}
		proposal, err := runtime.BootstrapSecurity(ctx, *request.Bootstrap)
		if err != nil {
			response.Error = err.Error()
			break
		}
		outcome, err := awaitSecurityMeta(ctx, proposal.Done)
		if err != nil {
			response.Error = err.Error()
		} else {
			response.Value = mustSecurityJSON(outcome)
		}
	case "authenticate":
		session, err := runtime.AuthenticateAPIKey(request.Key)
		if err != nil {
			response.Error = err.Error()
			break
		}
		sessionsMu.Lock()
		*sequence++
		handle := fmt.Sprintf("s-%d", *sequence)
		sessions[handle] = session
		sessionsMu.Unlock()
		response.Handle = handle
	case "meta-propose":
		session, ok := securityProcessSession(sessions, sessionsMu, request.Handle)
		if !ok || request.Command == nil {
			response.Error = "session或Meta命令缺失"
			break
		}
		proposal, err := runtime.ProposeMetaAuthorized(ctx, session, *request.Command)
		if err != nil {
			response.Error = err.Error()
			break
		}
		outcome, err := awaitSecurityMeta(ctx, proposal.Done)
		if err != nil {
			response.Error = err.Error()
		} else {
			response.Value = mustSecurityJSON(outcome)
		}
	case "meta-read":
		session, ok := securityProcessSession(sessions, sessionsMu, request.Handle)
		if !ok || request.Query == nil {
			response.Error = "session或查询缺失"
			break
		}
		proof, err := runtime.ReadMetaAuthorized(ctx, session, *request.Query)
		if err != nil {
			response.Error = err.Error()
		} else {
			response.Value = mustSecurityJSON(proof)
		}
	case "meta-local-read":
		if request.Query == nil {
			response.Error = "查询缺失"
			break
		}
		read, err := runtime.meta.Load().ReadLocal(ctx, *request.Query)
		if err != nil {
			response.Error = err.Error()
		} else {
			response.Value = mustSecurityJSON(read)
		}
	case "queue-propose":
		session, ok := securityProcessSession(sessions, sessionsMu, request.Handle)
		if !ok || request.Scope == nil || request.QueueCommand == nil {
			response.Error = "session或队列命令缺失"
			break
		}
		proposal, err := runtime.ProposeAuthorized(ctx, session, *request.Scope, *request.QueueCommand)
		if err != nil {
			response.Error = err.Error()
			response.AdmissionRejected = true
			break
		}
		select {
		case outcome, open := <-proposal.Done:
			if !open {
				response.Error = "queue proposal已关闭"
			} else if outcome.Err != nil {
				response.Error = outcome.Err.Error()
			} else {
				response.Value = mustSecurityJSON(outcome.Result)
			}
		case <-ctx.Done():
			response.Error = ctx.Err().Error()
		}
	case "read-body":
		session, ok := securityProcessSession(sessions, sessionsMu, request.Handle)
		if !ok || request.Scope == nil {
			response.Error = "session或scope缺失"
			break
		}
		body, err := runtime.ReadBodyAuthorized(ctx, session, *request.Scope, request.EntryID)
		if err != nil {
			response.Error = err.Error()
		} else {
			response.Body = body
		}
	case "owner-read-task":
		if request.Scope == nil {
			response.Error = "scope缺失"
			break
		}
		group := runtime.group(*request.Scope)
		if !runtime.isGroupOpen(group) {
			response.Error = "目标owner group未管理"
			break
		}
		if err := group.runner.Read(ctx, func(view queue.ReadView) error {
			task, found := view.Task(request.EntryID)
			response.TaskFound = found
			if found {
				task = task.Clone()
				response.Task = &task
			}
			return nil
		}); err != nil {
			response.Error = err.Error()
		}
	case "reconcile":
		if request.Scope == nil {
			response.Error = "scope缺失"
			break
		}
		if err := runtime.ReconcileQueue(ctx, request.Scope.QueueUID); err != nil {
			response.Error = err.Error()
		}
	case "reconcile-policy":
		// 仅测试诊断：调用真实协调器并回报缓存的每个签名控制提议结果。
		diagnostic := struct {
			ReconcileError string `json:"reconcile_error,omitempty"`
			Pending        int    `json:"pending_commands"`
			Results        []struct {
				QueueUID     queue.QueueUID     `json:"queue_uid"`
				PartitionUID queue.PartitionUID `json:"partition_uid"`
				ActionID     meta.ActionID      `json:"action_id"`
				Code         meta.ResultCode    `json:"code,omitempty"`
				Index        uint64             `json:"index,omitempty"`
				Error        string             `json:"error,omitempty"`
			} `json:"results,omitempty"`
		}{}
		if reconcileErr := runtime.reconcilePolicyRollouts(ctx); reconcileErr != nil {
			diagnostic.ReconcileError = reconcileErr.Error()
		}
		runtime.resourceMu.Lock()
		keys := make([]string, 0, len(runtime.pendingPolicyCommands))
		commands := make(map[string]meta.Command, len(runtime.pendingPolicyCommands))
		for key, command := range runtime.pendingPolicyCommands {
			keys = append(keys, key)
			commands[key] = command.Clone()
		}
		runtime.resourceMu.Unlock()
		slices.Sort(keys)
		diagnostic.Pending = len(keys)
		for _, key := range keys {
			command := commands[key]
			if command.RecordPolicyObservation == nil {
				continue
			}
			input := command.RecordPolicyObservation
			observation := input.Observation
			result, proposeErr := runtime.proposeTypedControl(ctx, raftplane.ControlRecordPolicyObservation,
				raftplane.ControlRequest{Nonce: policyControlNonce(observation), Observation: input})
			item := struct {
				QueueUID     queue.QueueUID     `json:"queue_uid"`
				PartitionUID queue.PartitionUID `json:"partition_uid"`
				ActionID     meta.ActionID      `json:"action_id"`
				Code         meta.ResultCode    `json:"code,omitempty"`
				Index        uint64             `json:"index,omitempty"`
				Error        string             `json:"error,omitempty"`
			}{QueueUID: observation.QueueUID, PartitionUID: observation.PartitionUID, ActionID: input.ActionID, Code: result.Code, Index: result.AppliedPosition.Index}
			if proposeErr != nil {
				item.Error = proposeErr.Error()
			}
			diagnostic.Results = append(diagnostic.Results, item)
		}
		response.Value = mustSecurityJSON(diagnostic)
	case "stop":
		if err := runtime.StopExternalService(ctx); err != nil {
			response.Error = err.Error()
		}
	case "arm-hook":
		hooks.mu.Lock()
		if old, ok := hooks.armed[request.Hook]; ok {
			close(old.release)
		}
		hooks.armed[request.Hook] = securityProcessHookArm{release: make(chan struct{}), partition: request.HookPartition, action: request.HookAction}
		hooks.mu.Unlock()
	case "release-hook":
		hooks.mu.Lock()
		waiting := hooks.waiting[request.Hook]
		delete(hooks.waiting, request.Hook)
		armed, armedOK := hooks.armed[request.Hook]
		delete(hooks.armed, request.Hook)
		for _, release := range waiting {
			close(release)
		}
		if armedOK {
			close(armed.release)
		}
		hooks.mu.Unlock()
	default:
		response.Error = "未知安全helper操作"
	}
	if response.Error != "" {
		status := runtime.MetaStatus()
		response.MetaStatus = &status
		if status.Fault != nil {
			response.Diagnostic = securityFaultCauseChain(status.Fault)
		}
	}
	return response
}

func securityFaultCauseChain(err error) string {
	var parts []string
	for depth := 0; err != nil && depth < 16; depth++ {
		parts = append(parts, fmt.Sprintf("%T: %v", err, err))
		err = errors.Unwrap(err)
	}
	return strings.Join(parts, " <- ")
}

func securityProcessSession(sessions map[string]auth.Session, mu *sync.Mutex, handle string) (auth.Session, bool) {
	mu.Lock()
	defer mu.Unlock()
	session, ok := sessions[handle]
	return session, ok
}

func awaitSecurityMeta(ctx context.Context, done <-chan metaraft.Outcome) (metaraft.Outcome, error) {
	select {
	case outcome, ok := <-done:
		if !ok {
			return metaraft.Outcome{}, errors.New("Meta proposal已关闭")
		}
		if outcome.Err != nil {
			return outcome, outcome.Err
		}
		return outcome, nil
	case <-ctx.Done():
		return metaraft.Outcome{}, ctx.Err()
	}
}

func TestSecurityProcessHookReleaseUnblocksWait(t *testing.T) {
	reader, writer := io.Pipe()
	defer reader.Close()
	hooks := &securityProcessHooks{armed: map[string]securityProcessHookArm{"phase": {release: make(chan struct{})}}, waiting: make(map[string][]chan struct{}), encoder: json.NewEncoder(writer)}
	done := make(chan struct{})
	go func() {
		defer close(done)
		hooks.wait("phase", "identity")
	}()
	var event securityProcessMessage
	if err := json.NewDecoder(reader).Decode(&event); err != nil {
		t.Fatalf("读取hook命中事件失败: %v", err)
	}
	if event.Event != "hook" || event.Phase != "phase" {
		t.Fatalf("hook命中事件不匹配: %+v", event)
	}
	response := runSecurityProcessCommand(nil, hooks, map[string]auth.Session{}, &sync.Mutex{}, new(uint64), securityProcessMessage{Op: "release-hook", Hook: "phase"})
	if response.Error != "" {
		t.Fatalf("release-hook返回错误: %s", response.Error)
	}
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("release-hook后hook等待未解除")
	}
}
