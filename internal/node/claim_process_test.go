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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"github.com/dong123444/RivetMQ/internal/apicontract"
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
	"google.golang.org/protobuf/proto"
)

const claimProcessHelperEnv = "RIVETMQ_M3B2B_CLAIM_PROCESS_HELPER"

type claimProcessMessage struct {
	ID                   string                   `json:"id,omitempty"`
	Event                string                   `json:"event,omitempty"`
	Op                   string                   `json:"op,omitempty"`
	Error                string                   `json:"error,omitempty"`
	Value                json.RawMessage          `json:"value,omitempty"`
	Start                *processStartJSON        `json:"start,omitempty"`
	PID                  int                      `json:"pid,omitempty"`
	Key                  string                   `json:"key,omitempty"`
	Handle               string                   `json:"handle,omitempty"`
	Scope                *logcodec.Scope          `json:"scope,omitempty"`
	MetaCommand          *meta.Command            `json:"meta_command,omitempty"`
	Batch                *queue.BatchCommand      `json:"batch,omitempty"`
	ClaimRequest         []byte                   `json:"claim_request,omitempty"`
	ClaimResponse        []byte                   `json:"claim_response,omitempty"`
	MetaStatus           *metaraft.Status         `json:"meta_status,omitempty"`
	DataStatus           *partition.Status        `json:"data_status,omitempty"`
	Topology             *metastore.QueueTopology `json:"topology,omitempty"`
	ReplicaFacts         *partition.ReplicaFacts  `json:"replica_facts,omitempty"`
	Route                *raftplane.Route         `json:"route,omitempty"`
	RouteFound           bool                     `json:"route_found,omitempty"`
	PolicyReady          bool                     `json:"policy_ready,omitempty"`
	Result               *queue.Result            `json:"result,omitempty"`
	Delivery             *dataquery.DeliveryView  `json:"delivery,omitempty"`
	DeliveryReadCategory string                   `json:"delivery_read_category,omitempty"`
	EntryID              queue.EntryID            `json:"entry_id,omitempty"`
	Generation           uint64                   `json:"generation,omitempty"`
	DeliveryProto        []byte                   `json:"delivery_proto,omitempty"`
}

type claimProcess struct {
	cmd      *exec.Cmd
	stdin    io.WriteCloser
	encoder  *json.Encoder
	writeMu  sync.Mutex
	mu       sync.Mutex
	sequence atomic.Uint64
	pending  map[string]chan claimProcessMessage
	events   chan claimProcessMessage
	dead     chan struct{}
	stderr   *claimProcessStderr
	finished bool
	exitCode int
	nodeUID  string
}

type claimProcessStderr struct {
	mu     sync.Mutex
	buffer bytes.Buffer
}

func (s *claimProcessStderr) Write(value []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buffer.Write(value)
}

func (s *claimProcessStderr) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buffer.String()
}

func TestClaimProcessHelper(t *testing.T) {
	if os.Getenv(claimProcessHelperEnv) != "1" {
		return
	}
	decoder := json.NewDecoder(bufio.NewReader(os.Stdin))
	var start claimProcessMessage
	if err := decoder.Decode(&start); err != nil || start.Start == nil {
		t.Fatalf("领取 helper 启动消息无效：%v", err)
	}
	options, err := start.Start.options()
	if err != nil {
		t.Fatalf("领取 helper Options 无效：%v", err)
	}
	var outputMu sync.Mutex
	encoder := json.NewEncoder(os.Stdout)
	write := func(message claimProcessMessage) {
		outputMu.Lock()
		defer outputMu.Unlock()
		_ = encoder.Encode(message)
	}
	runtime, err := Open(context.Background(), options)
	if err != nil {
		t.Fatalf("领取 helper Runtime.Open 失败：%v", err)
	}
	var deliveryReadCategory atomic.Pointer[dataReadOwnerErrorInfo]
	var deliveryReadMu sync.Mutex
	setDeliveryReadErrorObserver(func(readErr error) {
		category := ""
		var fault *storage.Fault
		if errors.As(readErr, &fault) {
			// 存储故障优先于joined中的NotReady/NotLeader，绝不进入就绪重试。
			category = "storage_fault"
		} else {
			category = dataReadErrorCategory(readErr)
		}
		deliveryReadCategory.Store(&dataReadOwnerErrorInfo{Category: category})
	})
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		_ = runtime.Close(closeCtx)
	}()
	write(claimProcessMessage{Event: "ready", PID: os.Getpid(), RouteFound: true})
	sessions := make(map[string]auth.Session)
	var sessionsMu sync.Mutex
	var sequence atomic.Uint64
	var workers sync.WaitGroup
	for {
		var request claimProcessMessage
		if err := decoder.Decode(&request); err != nil {
			if !errors.Is(err, io.EOF) {
				t.Errorf("读取领取 helper 命令失败：%v", err)
			}
			workers.Wait()
			return
		}
		workers.Add(1)
		go func(request claimProcessMessage) {
			defer workers.Done()
			response := claimProcessMessage{ID: request.ID, PID: os.Getpid()}
			ctx, cancel := context.WithTimeout(context.Background(), 180*time.Second)
			defer cancel()
			session := func() (auth.Session, bool) {
				sessionsMu.Lock()
				defer sessionsMu.Unlock()
				value, ok := sessions[request.Handle]
				return value, ok
			}
			switch request.Op {
			case "status":
				status := runtime.MetaStatus()
				response.MetaStatus = &status
				if request.Scope != nil {
					if dataStatus, ok := runtime.DataStatus(*request.Scope); ok {
						response.DataStatus = &dataStatus
					}
					route, found := runtime.routes.resolve(groupRouteScope(*request.Scope))
					response.Route, response.RouteFound = &route, found
				}
			case "authenticate":
				authenticated, authErr := runtime.AuthenticateAPIKey(request.Key)
				if authErr != nil {
					response.Error = authErr.Error()
					break
				}
				response.Handle = fmt.Sprintf("claim-session-%d", sequence.Add(1))
				sessionsMu.Lock()
				sessions[response.Handle] = authenticated
				sessionsMu.Unlock()
			case "meta-propose":
				if request.MetaCommand == nil {
					response.Error = "缺少Meta command"
					break
				}
				proposal, proposeErr := runtime.ProposeMeta(ctx, *request.MetaCommand)
				if proposeErr != nil {
					response.Error = proposeErr.Error()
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
			case "topology":
				if request.Scope == nil {
					response.Error = "读取队列拓扑需要scope"
					break
				}
				proof, readErr := runtime.ReadMeta(ctx, metastore.Query{Kind: metastore.QueryQueueTopology, QueueUID: request.Scope.QueueUID})
				if readErr != nil {
					response.Error = readErr.Error()
				} else if proof.Value.Topology != nil {
					response.Topology = proof.Value.Topology
				}
			case "prepare-policy":
				if request.Scope == nil {
					response.Error = "准备队列策略 proof 需要scope"
					break
				}
				current, ok := session()
				if !ok {
					response.Error = "prepare-policy/session-handle: " + auth.ErrUnauthenticated.Error()
					break
				}
				if err := prepareClaimProcessPolicy(ctx, runtime, current, *request.Scope); err != nil {
					response.Error = err.Error()
				} else {
					response.PolicyReady = true
				}
			case "publish":
				current, ok := session()
				if !ok || request.Scope == nil || request.Batch == nil {
					response.Error = auth.ErrUnauthenticated.Error()
					break
				}
				proposal, proposeErr := runtime.ProposeBatchAuthorized(ctx, current, *request.Scope, *request.Batch)
				if proposeErr != nil {
					response.Error = proposeErr.Error()
					break
				}
				select {
				case outcome, open := <-proposal.Done:
					if !open {
						response.Error = "PublishBatch completion 提前关闭"
					} else if outcome.Err != nil {
						response.Error = outcome.Err.Error()
					} else {
						response.Value, _ = json.Marshal(outcome.Result)
					}
				case <-ctx.Done():
					response.Error = ctx.Err().Error()
				}
			case "claim":
				current, ok := session()
				if !ok || request.Scope == nil {
					response.Error = auth.ErrUnauthenticated.Error()
					break
				}
				wireRequest := new(apiv1.ClaimRequest)
				if err := proto.Unmarshal(request.ClaimRequest, wireRequest); err != nil {
					response.Error = "ClaimRequest protobuf 无效"
					break
				}
				normalized, err := apicontract.NormalizeClaim(wireRequest)
				if err != nil {
					response.Error = err.Error()
					break
				}
				outcome, claimErr := runtime.ClaimAuthorized(ctx, current, *request.Scope, normalized)
				if claimErr != nil {
					response.Error = claimErr.Error()
					break
				}
				mapped, mapErr := apicontract.MapClaimOutcome(normalized.Target(), outcome)
				if mapErr != nil {
					response.Error = mapErr.Error()
					break
				}
				response.ClaimResponse, _ = proto.Marshal(mapped)
			case "delivery-status":
				current, ok := session()
				if !ok || request.Scope == nil {
					response.Error = auth.ErrUnauthenticated.Error()
					break
				}
				wireDelivery, err := decodeClaimDelivery(request.DeliveryProto, request.EntryID, request.Generation)
				if err != nil {
					response.Error = "DeliveryStatus IPC credential 无效"
					break
				}
				deliveryRequest, err := dataquery.NewDeliveryRequest(request.EntryID, request.Generation, wireDelivery.GetRawToken())
				if err != nil {
					response.Error = err.Error()
					break
				}
				// 同一helper内串行化status查询，使observer记录准确绑定本次读取。
				deliveryReadMu.Lock()
				deliveryReadCategory.Store(nil)
				proof, readErr := runtime.GetDeliveryStatusAuthorized(ctx, current, *request.Scope, deliveryRequest)
				if readErr != nil {
					response.Error = readErr.Error()
					if observed := deliveryReadCategory.Load(); observed != nil {
						response.DeliveryReadCategory = observed.Category
					}
				} else {
					response.Delivery = proof.Value.Delivery
				}
				deliveryReadMu.Unlock()
			case "ack":
				current, ok := session()
				if !ok || request.Scope == nil {
					response.Error = auth.ErrUnauthenticated.Error()
					break
				}
				wireDelivery, err := decodeClaimDelivery(request.DeliveryProto, request.EntryID, request.Generation)
				if err != nil {
					response.Error = "ACK IPC credential 无效"
					break
				}
				hash := sha256.Sum256(wireDelivery.GetRawToken())
				command := queue.Command{Kind: queue.CmdACK, QueueUID: request.Scope.QueueUID, PartitionUID: request.Scope.PartitionUID, EntryID: request.EntryID, Generation: request.Generation, ACK: &queue.ACKInput{TokenHash: queue.TokenHash(hash)}}
				proposal, proposeErr := runtime.ProposeAuthorized(ctx, current, *request.Scope, command)
				if proposeErr != nil {
					response.Error = proposeErr.Error()
					break
				}
				select {
				case outcome, open := <-proposal.Done:
					if !open {
						response.Error = "ACK completion 提前关闭"
					} else if outcome.Err != nil {
						response.Error = outcome.Err.Error()
					} else {
						response.Result = &outcome.Result
					}
				case <-ctx.Done():
					response.Error = ctx.Err().Error()
				}
			case "replica-facts":
				if request.Scope == nil {
					response.Error = "读取副本事实需要scope"
					break
				}
				group := runtime.group(*request.Scope)
				if !runtime.isGroupOpen(group) {
					response.Error = auth.ErrAuthorityUnavailable.Error()
					break
				}
				facts, factsErr := group.runner.ReplicaFacts(ctx)
				if factsErr != nil {
					response.Error = factsErr.Error()
				} else {
					response.ReplicaFacts = &facts
				}
			case "close":
				closeErr := runtime.Close(ctx)
				if closeErr != nil {
					response.Error = closeErr.Error()
				}
			default:
				response.Error = "未知领取 helper 操作"
			}
			write(response)
		}(request)
	}
}

const (
	claimPolicyPreparationWait     = 2 * auth.MaxTTL
	claimPolicyPreparationInterval = 250 * time.Millisecond
)

func prepareClaimProcessPolicy(ctx context.Context, runtime *Runtime, current auth.Session, scope logcodec.Scope) error {
	prepareCtx, prepareCancel := context.WithTimeout(ctx, claimPolicyPreparationWait)
	defer prepareCancel()
	if err := runtime.authGate.Load().CheckSession(current); err != nil && !errors.Is(err, auth.ErrAuthorityUnavailable) {
		return claimPolicyPreparationError("session-check", err)
	}
	if scope.ClusterUID != string(runtime.options.ClusterUID) {
		return claimPolicyPreparationError("managed-group", auth.ErrPermissionDenied)
	}
	runtime.groupsMu.RLock()
	group := runtime.groups[scope]
	closed := group == nil || group.closed
	runtime.groupsMu.RUnlock()
	if closed {
		return claimPolicyPreparationError("managed-group", auth.ErrAuthorityUnavailable)
	}
	if err := waitClaimPolicyAuthority(prepareCtx, runtime, current, group); err != nil {
		return err
	}
	if _, err := runtime.externalGroup(scope); err != nil {
		return claimPolicyPreparationError("runtime-readiness", err)
	}

	status := group.runner.Status()
	if err := validateClaimPreparationLeaderStatus(status, partition.Status{}); err != nil {
		return claimPolicyPreparationError("data-leader-status", err)
	}

	for {
		if err := checkClaimPreparationLeaderStatus(runtime, group, status); err != nil {
			return claimPolicyPreparationError("policy-data-leader-status", err)
		}
		creation, err := waitClaimInstalledCreationGate(prepareCtx, runtime, current, group, status)
		if err != nil {
			return err
		}
		request, err := group.runner.BeginPolicy()
		if err != nil {
			return claimPolicyPreparationError("policy-begin", err)
		}
		if request.RunID() != status.RunID || request.Term() != status.Term || request.LeaderSession() != status.LeaderSession {
			return claimPolicyPreparationError("policy-begin-generation", partition.ErrMetadataUnavailable)
		}
		proof, err := runtime.readMetaWithID(prepareCtx, metastore.Query{Kind: metastore.QueryQueueTopology, QueueUID: scope.QueueUID}, randomNonce())
		if err != nil {
			return claimPolicyPreparationError("policy-proof-read", err)
		}
		if err := checkClaimPreparationLeaderStatus(runtime, group, status); err != nil {
			return claimPolicyPreparationError("policy-proof-generation", err)
		}
		topology := proof.Value.Topology
		if !proof.Value.Found || topology == nil || topology.Definition.Mode != queue.ModeActive || validateTopologyMembers(*topology) != nil {
			return claimPolicyPreparationError("policy-proof-validate", partition.ErrMetadataUnavailable)
		}
		part := findPartition(topology.Partitions, scope.PartitionUID)
		if part == nil || part.State != meta.PartitionActive || part.OwnerGroupUID != scope.OwnerGroupUID || !hasPlacement(part.Replicas, runtime.options.NodeUID) {
			return claimPolicyPreparationError("policy-proof-placement", partition.ErrMetadataUnavailable)
		}
		if proof.ReadIndex == 0 || proof.ReadIndex < creation.readIndex || topology.Definition.LifecycleEpoch != creation.lifecycle {
			return claimPolicyPreparationError("policy-proof-generation", partition.ErrMetadataUnavailable)
		}
		policyProof := partition.PolicyProof{Scope: scope, DefinitionRevision: topology.Definition.Revision, Policy: topology.Definition.Policy,
			MetaIndex: proof.ReadIndex, RunID: request.RunID(), Term: request.Term(), LeaderSession: request.LeaderSession()}
		if err := group.runner.InstallPolicy(prepareCtx, request, policyProof); err != nil {
			if !errors.Is(err, partition.ErrMetadataUnavailable) || prepareCtx.Err() != nil {
				return claimPolicyPreparationError("policy-proof-install", err)
			}
			var fault *storage.Fault
			if errors.As(err, &fault) && (fault.Code == storage.FaultIO || fault.Code == storage.FaultCorrupt) {
				return claimPolicyPreparationError("policy-proof-install", err)
			}
			if errors.Is(err, auth.ErrPermissionDenied) || errors.Is(err, auth.ErrUnauthenticated) || errors.Is(err, auth.ErrServiceSealed) {
				return claimPolicyPreparationError("policy-proof-install", err)
			}
			if statusErr := checkClaimPreparationLeaderStatus(runtime, group, status); statusErr != nil {
				return claimPolicyPreparationError("policy-install-generation", errors.Join(err, statusErr))
			}
			if err := runtime.authGate.Load().CheckSession(current); err != nil && !errors.Is(err, auth.ErrAuthorityUnavailable) {
				return claimPolicyPreparationError("policy-install-session", err)
			}
			select {
			case <-prepareCtx.Done():
				return claimPolicyPreparationError("policy-proof-install", errors.Join(err, prepareCtx.Err()))
			case <-time.After(50 * time.Millisecond):
			}
			continue
		}
		finalCreation, err := waitClaimInstalledCreationGate(prepareCtx, runtime, current, group, status)
		if err != nil {
			return err
		}
		if finalCreation.lifecycle != topology.Definition.LifecycleEpoch {
			return claimPolicyPreparationError("creation-gate-generation", partition.ErrMetadataUnavailable)
		}
		return nil
	}
}

type claimInstalledCreationGate struct {
	lifecycle uint64
	readIndex uint64
}

func waitClaimInstalledCreationGate(ctx context.Context, runtime *Runtime, current auth.Session, group *managedGroup, baseline partition.Status) (claimInstalledCreationGate, error) {
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	stage := "creation-gate-install"
	var lastErr error
	for {
		if err := ctx.Err(); err != nil {
			return claimInstalledCreationGate{}, claimPolicyPreparationError(stage, errors.Join(lastErr, err))
		}
		if err := runtime.externalReady(); err != nil {
			return claimInstalledCreationGate{}, claimPolicyPreparationError("runtime-readiness", err)
		}
		if err := runtime.authGate.Load().CheckSession(current); err != nil {
			if !errors.Is(err, auth.ErrAuthorityUnavailable) {
				return claimInstalledCreationGate{}, claimPolicyPreparationError("session-authority", err)
			}
			stage, lastErr = "session-authority", err
		} else if runtime.dataGroupNeedsAuthorityRefresh(group) {
			if err := waitClaimPolicyAuthority(ctx, runtime, current, group); err != nil {
				return claimInstalledCreationGate{}, err
			}
			stage, lastErr = "queue-authority-projection", auth.ErrAuthorityUnavailable
		} else {
			if err := checkClaimPreparationLeaderStatus(runtime, group, baseline); err != nil {
				return claimInstalledCreationGate{}, claimPolicyPreparationError("data-leader-status", err)
			}
			runtime.groupsMu.RLock()
			stillManaged := runtime.groups[group.plan.scope] == group && !group.closed
			runtime.groupsMu.RUnlock()
			if !stillManaged {
				return claimInstalledCreationGate{}, claimPolicyPreparationError("managed-group", auth.ErrAuthorityUnavailable)
			}
			gate := group.gate
			if gate == nil {
				return claimInstalledCreationGate{}, claimPolicyPreparationError("creation-gate", ErrCreationProof)
			}
			gate.mu.Lock()
			closed, valid := gate.closed, gate.valid
			runID, epoch := gate.runID, gate.epoch
			lifecycle, readIndex := gate.lifecycle, gate.readIndex
			age := gate.now().Sub(gate.started)
			gate.mu.Unlock()
			if closed {
				return claimInstalledCreationGate{}, claimPolicyPreparationError("creation-gate-closed", ErrCreationProof)
			}
			if valid && runID == baseline.RunID && epoch == baseline.Epoch && lifecycle != 0 && readIndex != 0 && age >= 0 && age < creationProofTTL {
				return claimInstalledCreationGate{lifecycle: lifecycle, readIndex: readIndex}, nil
			}
			stage, lastErr = "creation-gate-install", ErrCreationProof
		}
		select {
		case <-ctx.Done():
			return claimInstalledCreationGate{}, claimPolicyPreparationError(stage, errors.Join(lastErr, context.DeadlineExceeded))
		case <-ticker.C:
		}
	}
}

func validateClaimPreparationLeaderStatus(status, baseline partition.Status) error {
	if !status.Enabled || !status.Ready || !status.Leader || status.Fault != "" || status.RunID == ([16]byte{}) || status.Epoch == 0 || status.Term == 0 || status.LeaderSession == 0 {
		return partition.ErrMetadataUnavailable
	}
	if baseline.RunID != ([16]byte{}) && (status.RunID != baseline.RunID || status.Epoch != baseline.Epoch || status.Term != baseline.Term || status.LeaderSession != baseline.LeaderSession) {
		return partition.ErrMetadataUnavailable
	}
	return nil
}

func checkClaimPreparationLeaderStatus(runtime *Runtime, group *managedGroup, baseline partition.Status) error {
	if runtime == nil {
		return ErrExternalNotReady
	}
	if err := runtime.externalReady(); err != nil {
		return err
	}
	return validateClaimPreparationLeaderStatus(group.runner.Status(), baseline)
}

func waitClaimPolicyAuthority(ctx context.Context, runtime *Runtime, current auth.Session, group *managedGroup) error {
	waitCtx, cancel := context.WithTimeout(ctx, claimPolicyPreparationWait)
	defer cancel()
	ticker := time.NewTicker(claimPolicyPreparationInterval)
	defer ticker.Stop()
	stage := "session-authority"
	var lastErr error
	for {
		sessionErr := runtime.authGate.Load().CheckSession(current)
		if sessionErr != nil && !errors.Is(sessionErr, auth.ErrAuthorityUnavailable) {
			return claimPolicyPreparationError(stage, sessionErr)
		}
		if sessionErr != nil {
			stage, lastErr = "session-authority", sessionErr
		} else if runtime.dataGroupNeedsAuthorityRefresh(group) {
			runtime.resourceMu.Lock()
			projection, exists := runtime.authorityProjection[group.queueUID]
			readIndex := runtime.authorityReadIndex
			runtime.resourceMu.Unlock()
			if exists && readIndex != 0 && projection.tombstone {
				return claimPolicyPreparationError("queue-authority-projection", auth.ErrAuthorityUnavailable)
			}
			if exists && readIndex != 0 && projection.found && projection.mode == queue.ModeActive {
				owner, ok := projection.bindings[group.plan.scope.PartitionUID]
				if !ok || owner != group.plan.scope.OwnerGroupUID {
					return claimPolicyPreparationError("queue-authority-projection", auth.ErrAuthorityUnavailable)
				}
			}
			stage, lastErr = "queue-authority-projection", auth.ErrAuthorityUnavailable
		} else {
			return nil
		}
		select {
		case <-waitCtx.Done():
			if ctx.Err() != nil {
				return claimPolicyPreparationError(stage, errors.Join(lastErr, ctx.Err()))
			}
			return fmt.Errorf("prepare-policy %s 等待 authority/projection 超过 %s: %w", stage, claimPolicyPreparationWait, errors.Join(lastErr, context.DeadlineExceeded))
		case <-ticker.C:
		}
	}
}

func claimPolicyPreparationError(stage string, err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("prepare-policy %s: %w", stage, err)
}

func decodeClaimDelivery(encoded []byte, entryID queue.EntryID, generation uint64) (*apiv1.Delivery, error) {
	if len(encoded) == 0 {
		return nil, errors.New("missing protobuf delivery credential")
	}
	delivery := new(apiv1.Delivery)
	if err := proto.Unmarshal(encoded, delivery); err != nil {
		return nil, err
	}
	id := delivery.GetEntryId()
	position := id.GetPosition()
	if id.GetPartitionUid() != string(entryID.PartitionUID) || position.GetIndex() != entryID.Position.Index || position.GetOrdinal() != entryID.Position.Ordinal || delivery.GetGeneration() != generation || len(delivery.GetRawToken()) != 32 {
		return nil, errors.New("protobuf delivery credential does not match target")
	}
	return delivery, nil
}

func startClaimProcess(t *testing.T, start processStartJSON) *claimProcess {
	t.Helper()
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	command := exec.Command(executable, "-test.run=^TestClaimProcessHelper$")
	command.Env = append(os.Environ(), claimProcessHelperEnv+"=1")
	stdin, err := command.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	stdout, err := command.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	stderr := &claimProcessStderr{}
	command.Stderr = stderr
	if err := command.Start(); err != nil {
		t.Fatal(err)
	}
	process := &claimProcess{cmd: command, stdin: stdin, encoder: json.NewEncoder(stdin), pending: make(map[string]chan claimProcessMessage), events: make(chan claimProcessMessage, 128), dead: make(chan struct{}), stderr: stderr, exitCode: -1, nodeUID: start.NodeUID}
	go process.read(stdout)
	if err := process.write(claimProcessMessage{Start: &start}); err != nil {
		process.kill(t, "启动消息写入失败")
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	ready, err := process.waitEvent(ctx, "ready")
	if err != nil || ready.PID != command.Process.Pid {
		process.kill(t, "等待ready失败")
		t.Fatalf("领取 helper 未报告真实PID：event=%+v err=%v stderr=%s", ready, err, stderr.String())
	}
	t.Cleanup(func() {
		if process.alive() {
			process.kill(t, "测试清理")
		}
	})
	return process
}

func (p *claimProcess) read(reader io.Reader) {
	defer close(p.dead)
	decoder := json.NewDecoder(bufio.NewReader(reader))
	for {
		var message claimProcessMessage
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

func (p *claimProcess) write(message claimProcessMessage) error {
	p.writeMu.Lock()
	defer p.writeMu.Unlock()
	return p.encoder.Encode(message)
}

func (p *claimProcess) request(ctx context.Context, request claimProcessMessage) (claimProcessMessage, error) {
	if request.ID == "" {
		request.ID = fmt.Sprintf("%d", p.sequence.Add(1))
	}
	waiter := make(chan claimProcessMessage, 1)
	p.mu.Lock()
	p.pending[request.ID] = waiter
	p.mu.Unlock()
	if err := p.write(request); err != nil {
		p.mu.Lock()
		delete(p.pending, request.ID)
		p.mu.Unlock()
		return claimProcessMessage{}, err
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
		return claimProcessMessage{}, ctx.Err()
	case <-p.dead:
		return claimProcessMessage{}, fmt.Errorf("领取子进程退出 pid=%d stderr=%s", p.cmd.Process.Pid, p.stderr.String())
	}
}

func (p *claimProcess) waitEvent(ctx context.Context, event string) (claimProcessMessage, error) {
	for {
		select {
		case message := <-p.events:
			if message.Event == event {
				return message, nil
			}
		case <-ctx.Done():
			return claimProcessMessage{}, ctx.Err()
		case <-p.dead:
			return claimProcessMessage{}, fmt.Errorf("等待领取进程事件时进程退出 pid=%d stderr=%s", p.cmd.Process.Pid, p.stderr.String())
		}
	}
}

func (p *claimProcess) alive() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return !p.finished
}

func (p *claimProcess) kill(t *testing.T, reason string) int {
	t.Helper()
	p.mu.Lock()
	if p.finished {
		code := p.exitCode
		p.mu.Unlock()
		return code
	}
	p.finished = true
	p.mu.Unlock()
	_ = p.cmd.Process.Kill()
	_ = p.stdin.Close()
	_ = p.cmd.Wait()
	code := p.cmd.ProcessState.ExitCode()
	p.mu.Lock()
	p.exitCode = code
	p.mu.Unlock()
	t.Logf("claim process kill reason=%s node=%s pid=%d exit=%d", reason, p.nodeUID, p.cmd.Process.Pid, code)
	return code
}

func (p *claimProcess) killForFailover(t *testing.T) int {
	t.Helper()
	p.mu.Lock()
	if p.finished {
		p.mu.Unlock()
		t.Fatalf("切主前领取 helper 已退出：node=%s", p.nodeUID)
	}
	p.mu.Unlock()
	killErr := p.cmd.Process.Kill()
	_ = p.stdin.Close()
	waitErr := p.cmd.Wait()
	if p.cmd.ProcessState == nil || killErr != nil || waitErr == nil || p.cmd.ProcessState.ExitCode() == 0 {
		t.Fatalf("真实 Claim Data leader PID 未被 Kill：node=%s kill=%v wait=%v state=%v", p.nodeUID, killErr, waitErr, p.cmd.ProcessState)
	}
	code := p.cmd.ProcessState.ExitCode()
	p.mu.Lock()
	p.finished, p.exitCode = true, code
	p.mu.Unlock()
	t.Logf("claim process failover kill node=%s pid=%d exit=%d", p.nodeUID, p.cmd.Process.Pid, code)
	return code
}

func (p *claimProcess) close(t *testing.T, ctx context.Context) error {
	t.Helper()
	p.mu.Lock()
	if p.finished {
		p.mu.Unlock()
		return nil
	}
	p.mu.Unlock()
	if _, err := p.request(ctx, claimProcessMessage{Op: "close"}); err != nil {
		return err
	}
	_ = p.stdin.Close()
	waitErr := p.cmd.Wait()
	code := p.cmd.ProcessState.ExitCode()
	p.mu.Lock()
	p.finished, p.exitCode = true, code
	p.mu.Unlock()
	if waitErr != nil || code != 0 {
		return fmt.Errorf("领取 helper 异常退出 node=%s exit=%d wait=%v stderr=%s", p.nodeUID, code, waitErr, p.stderr.String())
	}
	return nil
}

func TestClaimThreeProcessFailoverAndRestart(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Second)
	defer cancel()
	network := newProcessNetwork(t, 3)
	processes := make([]*claimProcess, 3)
	for i := range processes {
		processes[i] = startClaimProcess(t, network.startJSON(i))
	}
	defer func() {
		for _, process := range processes {
			if process != nil && process.alive() {
				closeCtx, closeCancel := context.WithTimeout(context.Background(), 25*time.Second)
				if err := process.close(t, closeCtx); err != nil {
					t.Errorf("清理 Claim 进程失败：%v", err)
					process.kill(t, "优雅关闭失败")
				}
				closeCancel()
			}
		}
	}()
	metaLeader := waitClaimMetaLeader(t, ctx, processes)
	key := newSecurityProcessKey(t)
	definition := processQueueDefinition()
	definition.UID = "m3b2b-claim-process-queue"
	definition.Name = "m3b2b-claim-process-queue"
	queueResource := meta.Resource{Kind: meta.ResourceQueue, ClusterUID: "m2c-process-cluster", QueueUID: definition.UID}
	clusterResource := meta.Resource{Kind: meta.ResourceCluster, ClusterUID: "m2c-process-cluster"}
	role := meta.RoleRecord{ID: "claim-process-root", Revision: 1, Grants: []meta.Grant{
		{Permission: meta.PermissionClusterConfigure, Resource: clusterResource},
		{Permission: meta.PermissionCredentialManage, Resource: clusterResource},
		{Permission: meta.PermissionQueueConfigure, Resource: queueResource},
		{Permission: meta.PermissionQueueConsume, Resource: queueResource},
		{Permission: meta.PermissionQueueInspect, Resource: queueResource},
		{Permission: meta.PermissionQueuePublish, Resource: queueResource},
	}}
	bootstrap := meta.Command{Kind: meta.CmdBootstrapSecurity, ClusterUID: "m2c-process-cluster", MetaGroupUID: "m2c-process-meta", Admin: fakePrincipalAdmin("claim-process-bootstrap", "system:bootstrap"), BootstrapSecurity: &meta.BootstrapSecurityInput{Credential: securityCredential(t, key, "claim-process-root", []meta.RoleID{role.ID}), Role: role}}
	if _, err := processes[metaLeader].request(ctx, claimProcessMessage{Op: "meta-propose", MetaCommand: &bootstrap}); err != nil {
		t.Fatalf("真实三 PID Claim security Bootstrap 失败：%v", err)
	}
	handles := waitClaimProcessSessions(t, ctx, processes, key.raw)
	part := meta.PartitionDefinition{UID: definition.Partitions[0], QueueUID: definition.UID, OwnerGroupUID: "m3b2b-claim-process-owner", PlacementEpoch: 1, State: meta.PartitionCreating,
		Replicas: []meta.ReplicaPlacement{{NodeUID: meta.NodeUID(network.peers[0].NodeUID), ReplicaID: 1}, {NodeUID: meta.NodeUID(network.peers[1].NodeUID), ReplicaID: 2}, {NodeUID: meta.NodeUID(network.peers[2].NodeUID), ReplicaID: 3}}}
	create := meta.Command{Kind: meta.CmdCreateQueue, ClusterUID: "m2c-process-cluster", MetaGroupUID: "m2c-process-meta", Admin: fakePrincipalAdmin("claim-process-create", "claim-process-root"), CreateQueue: &meta.CreateQueueInput{Definition: definition, Partitions: []meta.PartitionDefinition{part}}}
	if _, err := processes[metaLeader].request(ctx, claimProcessMessage{Op: "meta-propose", MetaCommand: &create}); err != nil {
		t.Fatalf("真实三 PID CreateQueue 失败：%v", err)
	}
	queueUID, partitionUID := definition.UID, part.UID
	scope := logcodec.Scope{ClusterUID: "m2c-process-cluster", QueueUID: queueUID, PartitionUID: partitionUID, OwnerGroupUID: part.OwnerGroupUID}
	waitClaimQueueActive(t, ctx, processes, scope)
	dataLeader := waitClaimDataLeader(t, ctx, processes, scope)
	handles = waitClaimProcessSessions(t, ctx, processes, key.raw)
	policyReady, err := processes[dataLeader].request(ctx, claimProcessMessage{Op: "prepare-policy", Handle: handles[dataLeader], Scope: &scope})
	if err != nil || !policyReady.PolicyReady {
		t.Fatalf("Publish 前未能准备并确认当前真实 creation/policy proof：ready=%t err=%v", policyReady.PolicyReady, err)
	}
	envelopes := make([]queue.MessageEnvelope, 32)
	for i := range envelopes {
		envelopes[i] = queue.MessageEnvelope{Metadata: queue.EnvelopeMetadata{MessageID: fmt.Sprintf("claim-process-%02d", i)}, Body: []byte(fmt.Sprintf("claim process body %02d", i))}
	}
	batch := queue.BatchCommand{Kind: queue.CmdPublishBatch, QueueUID: queueUID, PartitionUID: partitionUID, Publish: &queue.PublishBatchInput{Policy: definition.Policy, Envelopes: envelopes}}
	response, err := processes[dataLeader].request(ctx, claimProcessMessage{Op: "publish", Handle: handles[dataLeader], Scope: &scope, Batch: &batch})
	if err != nil {
		t.Fatalf("真实 RF3 PublishBatch 失败：%v", err)
	}
	var published queue.BatchResult
	if err := json.Unmarshal(response.Value, &published); err != nil || len(published.Items) != 32 {
		t.Fatalf("发布32项结果解码错误：items=%d err=%v", len(published.Items), err)
	}
	for i, result := range published.Items {
		if result.Code != queue.CodeApplied || result.AppliedPosition.Ordinal != uint32(i) || result.AppliedPosition.Index != published.Items[0].AppliedPosition.Index {
			t.Fatalf("发布项%d不是同一真实批次：%+v", i, result)
		}
	}
	// 先观测原批次确实在三个副本应用，再以一次有界的正常 Claim 取得故障恢复样本。
	waitClaimReplicas(t, ctx, processes, scope, published.Items[0].AppliedPosition.Index)
	dataLeader = waitClaimDataLeader(t, ctx, processes, scope)
	claimWire, err := proto.Marshal(&apiv1.ClaimRequest{
		Target:      &apiv1.QueueTarget{ClusterUid: scope.ClusterUID, QueueUid: string(queueUID), PartitionUid: string(partitionUID), PlacementEpoch: part.PlacementEpoch},
		MaxMessages: 32, MaxResponseBytes: apicontract.MaxClaimResponseBytes, WaitTimeoutMs: 2000,
	})
	if err != nil {
		t.Fatal(err)
	}
	claimResult, err := processes[dataLeader].request(ctx, claimProcessMessage{Op: "claim", Handle: handles[dataLeader], Scope: &scope, ClaimRequest: claimWire})
	if err != nil {
		diag, stop := context.WithTimeout(context.Background(), 2*time.Second)
		for index, process := range processes {
			status, statusErr := process.request(diag, claimProcessMessage{Op: "status", Scope: &scope})
			t.Logf("Claim32 失败后只读观测 node=%d selected=%t meta=%+v data=%+v err=%v", index, index == dataLeader, status.MetaStatus, status.DataStatus, statusErr)
		}
		stop()
		t.Fatalf("真实 RF3 Claim32 失败：%v", err)
	}
	claimResponse := new(apiv1.ClaimResponse)
	if err := proto.Unmarshal(claimResult.ClaimResponse, claimResponse); err != nil || len(claimResponse.Deliveries) != 32 || claimResponse.GetResult().GetCode() != apiv1.ResultCode_RESULT_CODE_APPLIED {
		t.Fatalf("真实 Claim32 wire 结果无效：deliveries=%d code=%s err=%v", len(claimResponse.Deliveries), claimResponse.GetResult().GetCode(), err)
	}
	first := claimResponse.Deliveries[0]
	entryID := queue.EntryID{PartitionUID: queue.PartitionUID(first.GetEntryId().GetPartitionUid()), Position: queue.Position{Index: first.GetEntryId().GetPosition().GetIndex(), Ordinal: first.GetEntryId().GetPosition().GetOrdinal()}}
	firstToken := bytes.Clone(first.GetRawToken())
	if len(firstToken) != 32 {
		t.Fatalf("Claim wire 未返回固定长度 token：%d", len(firstToken))
	}
	firstDeliveryProto, err := proto.Marshal(first)
	if err != nil {
		t.Fatal(err)
	}
	requiredIndex := claimResponse.GetResult().GetAppliedPosition().GetIndex()
	waitClaimReplicas(t, ctx, processes, scope, requiredIndex)
	oldLeader := dataLeader
	processes[oldLeader].killForFailover(t)
	processes[oldLeader] = nil
	dataLeader = waitClaimDataLeader(t, ctx, processes, scope)
	handles = waitClaimProcessSessions(t, ctx, processes, key.raw)
	assertClaimRoute(t, ctx, processes[dataLeader], scope, network)
	status := waitClaimDeliveryStatus(t, ctx, processes[dataLeader], claimProcessMessage{Op: "delivery-status", Handle: handles[dataLeader], Scope: &scope, EntryID: entryID, Generation: first.GetGeneration(), DeliveryProto: firstDeliveryProto})
	if status.Delivery == nil || status.Delivery.State != dataquery.DeliveryActive || status.Delivery.DeliveryCount != 1 {
		t.Fatalf("新 leader 未在本地路由对齐后恢复原 DeliveryStatus：view=%+v", status.Delivery)
	}
	acked, err := processes[dataLeader].request(ctx, claimProcessMessage{Op: "ack", Handle: handles[dataLeader], Scope: &scope, EntryID: entryID, Generation: first.GetGeneration(), DeliveryProto: firstDeliveryProto})
	if err != nil || acked.Result == nil || acked.Result.Code != queue.CodeApplied {
		t.Fatalf("新 leader 使用原 Claim token ACK 失败：result=%+v err=%v", acked.Result, err)
	}
	ackIndex := acked.Result.AppliedPosition.Index
	waitClaimReplicas(t, ctx, processes, scope, ackIndex)

	for i, process := range processes {
		if process == nil {
			continue
		}
		closeCtx, closeCancel := context.WithTimeout(ctx, 25*time.Second)
		if err := process.close(t, closeCtx); err != nil {
			closeCancel()
			t.Fatalf("重启前正常关闭 node%d 失败：%v", i, err)
		}
		closeCancel()
		processes[i] = nil
	}
	for i := range processes {
		processes[i] = startClaimProcess(t, network.startJSON(i))
	}
	metaLeader = waitClaimMetaLeader(t, ctx, processes)
	waitClaimQueueActive(t, ctx, processes, scope)
	dataLeader = waitClaimDataLeader(t, ctx, processes, scope)
	handles = waitClaimProcessSessions(t, ctx, processes, key.raw)
	waitClaimReplicas(t, ctx, processes, scope, ackIndex)
	assertClaimRoute(t, ctx, processes[dataLeader], scope, network)
	status = waitClaimDeliveryStatus(t, ctx, processes[dataLeader], claimProcessMessage{Op: "delivery-status", Handle: handles[dataLeader], Scope: &scope, EntryID: entryID, Generation: first.GetGeneration(), DeliveryProto: firstDeliveryProto})
	if status.Delivery == nil || status.Delivery.State != dataquery.DeliveryInactiveOrResultNotRetained || status.Delivery.Receipts.Completion == nil || status.Delivery.Receipts.Completion.Code != queue.CodeApplied {
		t.Fatalf("全节点重启未恢复ACK后的终态 receipt：view=%+v", status.Delivery)
	}
	_ = metaLeader
}

func waitClaimDeliveryStatus(t *testing.T, ctx context.Context, process *claimProcess, request claimProcessMessage) claimProcessMessage {
	t.Helper()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	lastCategory := ""
	for {
		response, err := process.request(ctx, request)
		if err == nil {
			return response
		}
		lastCategory = response.DeliveryReadCategory
		switch lastCategory {
		case "owner_not_ready", "not_leader", "external_not_ready", "meta_not_leader":
			// 仅重试可恢复的只读前置状态；不重放任何Claim或settlement写。
		default:
			if lastCategory == "" {
				lastCategory = "unclassified"
			}
			t.Fatalf("DeliveryStatus读取失败且不可安全重试：category=%s", lastCategory)
		}
		select {
		case <-ctx.Done():
			t.Fatalf("DeliveryStatus只读就绪轮询超时：category=%s", lastCategory)
		case <-ticker.C:
		}
	}
}

func waitClaimProcessSessions(t *testing.T, ctx context.Context, processes []*claimProcess, rawKey string) []string {
	t.Helper()
	handles := make([]string, len(processes))
	live := 0
	for i, process := range processes {
		if process == nil {
			continue
		}
		live++
		for {
			response, err := process.request(ctx, claimProcessMessage{Op: "authenticate", Key: rawKey})
			if err == nil && response.Handle != "" {
				handles[i] = response.Handle
				break
			}
			select {
			case <-ctx.Done():
				t.Fatalf("node%d 真实 Claim session 未就绪：%v", i, ctx.Err())
			case <-time.After(50 * time.Millisecond):
			}
		}
	}
	if live == 0 {
		t.Fatal("Claim session 等待器没有存活进程")
	}
	return handles
}

func waitClaimMetaLeader(t *testing.T, ctx context.Context, processes []*claimProcess) int {
	t.Helper()
	for {
		leader, count, live := -1, 0, 0
		ready := true
		for i, process := range processes {
			if process == nil {
				continue
			}
			live++
			response, err := process.request(ctx, claimProcessMessage{Op: "status"})
			if err != nil || response.MetaStatus == nil || !response.MetaStatus.Enabled || !response.MetaStatus.Ready || response.MetaStatus.LeaderID == 0 || response.MetaStatus.Fault != nil {
				ready = false
				continue
			}
			if response.MetaStatus.Leader {
				leader, count = i, count+1
			}
		}
		if live > 0 && ready && count == 1 {
			return leader
		}
		select {
		case <-ctx.Done():
			t.Fatalf("Claim 三 PID Meta 未收敛到唯一 ready leader：%v", ctx.Err())
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func waitClaimQueueActive(t *testing.T, ctx context.Context, processes []*claimProcess, scope logcodec.Scope) {
	t.Helper()
	for {
		metaLeader := waitClaimMetaLeader(t, ctx, processes)
		response, err := processes[metaLeader].request(ctx, claimProcessMessage{Op: "topology", Scope: &scope})
		if err == nil && response.Topology != nil && response.Topology.Definition.Mode == queue.ModeActive {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("Claim 三 PID 队列未进入 ACTIVE：%v", ctx.Err())
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func waitClaimDataLeader(t *testing.T, ctx context.Context, processes []*claimProcess, scope logcodec.Scope) int {
	t.Helper()
	for {
		statuses := make([]claimProcessMessage, len(processes))
		metaLeaders := make([]int, 0, 1)
		dataLeaders := make([]int, 0, 1)
		allHealthy, live := true, 0
		for i, process := range processes {
			if process == nil {
				continue
			}
			live++
			response, err := process.request(ctx, claimProcessMessage{Op: "status", Scope: &scope})
			if err != nil {
				allHealthy = false
				continue
			}
			statuses[i] = response
			if response.MetaStatus != nil && response.MetaStatus.Enabled && response.MetaStatus.Ready && response.MetaStatus.Leader && response.MetaStatus.LeaderID != 0 && response.MetaStatus.Fault == nil {
				metaLeaders = append(metaLeaders, i)
			}
			if response.DataStatus != nil && response.DataStatus.Enabled && response.DataStatus.Ready && response.DataStatus.Leader && response.DataStatus.Fault == "" {
				dataLeaders = append(dataLeaders, i)
			}
			if response.MetaStatus == nil || !response.MetaStatus.Enabled || !response.MetaStatus.Ready || response.MetaStatus.Fault != nil ||
				response.MetaStatus.LeaderID == 0 || response.DataStatus == nil || !response.DataStatus.Enabled ||
				response.DataStatus.Term == 0 || response.DataStatus.Fault != "" {
				allHealthy = false
			}
		}
		if live > 0 && allHealthy && len(metaLeaders) == 1 && len(dataLeaders) == 1 {
			metaStatus := statuses[metaLeaders[0]].MetaStatus
			dataLeader := dataLeaders[0]
			localMetaStatus := statuses[dataLeader].MetaStatus
			if localMetaStatus != nil && localMetaStatus.Enabled && localMetaStatus.Ready && localMetaStatus.Fault == nil &&
				localMetaStatus.LeaderID == metaStatus.LeaderID && localMetaStatus.Term == metaStatus.Term {
				return dataLeader
			}
		}
		select {
		case <-ctx.Done():
			t.Fatalf("Claim 三 PID Data partition 未出现 ready leader：%v", ctx.Err())
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func waitClaimReplicas(t *testing.T, ctx context.Context, processes []*claimProcess, scope logcodec.Scope, index uint64) {
	t.Helper()
	for {
		all, live := true, 0
		for _, process := range processes {
			if process == nil {
				continue
			}
			live++
			response, err := process.request(ctx, claimProcessMessage{Op: "replica-facts", Scope: &scope})
			facts := response.ReplicaFacts
			if err != nil || facts == nil || !facts.Enabled || !facts.RebuildComplete || facts.CommitIndex < index || facts.AppliedIndex < index || facts.PersistedIndex < index || len(facts.ConfState.Voters) != 3 {
				all = false
			}
		}
		if live > 0 && all {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("Claim RF3 replicas 未追平 index=%d：%v", index, ctx.Err())
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func assertClaimRoute(t *testing.T, ctx context.Context, process *claimProcess, scope logcodec.Scope, network *processNetwork) {
	t.Helper()
	response, err := process.request(ctx, claimProcessMessage{Op: "status", Scope: &scope})
	if err != nil || !response.RouteFound || response.Route == nil || response.Route.Scope != groupRouteScope(scope) {
		t.Fatalf("新 Data leader 的本地 Meta/peer route 缺失或 scope 错误：route=%+v found=%t err=%v", response.Route, response.RouteFound, err)
	}
	if len(response.Route.Bindings) != len(network.peers) {
		t.Fatalf("新 Data leader 本地 route peer 数不符：%+v", response.Route.Bindings)
	}
	for i, peer := range network.peers {
		if response.Route.Bindings[uint64(i+1)] != peer.NodeUID {
			t.Fatalf("新 Data leader 本地 route 未与真实 Meta placement 对齐：replica=%d got=%q want=%q", i+1, response.Route.Bindings[uint64(i+1)], peer.NodeUID)
		}
	}
}
